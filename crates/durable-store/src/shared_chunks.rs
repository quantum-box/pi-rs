//! Store large fork snapshots and observer events once per distinct part.
//!
//! Both repeat the whole conversation on every write, so the database grew with
//! the square of its length. Such a value is split at boundaries chosen by its
//! content, each part is stored once under its SHA-256, and the entry holds the
//! list of parts. Reads rebuild the exact bytes. Entries written before this
//! format stay as they are. Parts are never removed when an entry is deleted.

use crate::{Entry, Error};
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

/// No plain value starts with this: both kinds of value are JSON.
const MAGIC: &[u8] = b"\0PIDPARTS1";
const HEADER: usize = MAGIC.len() + 1 + 8;
const PREFIXES: [&[u8]; 2] = [b"runtime/fork/", b"durable/observer/"];
/// Smaller values are stored as they are.
const SHARE_FROM: usize = 8 * 1024;
/// A list of parts longer than this is itself split into parts.
const LIST_LIMIT: usize = 4 * 1024;
const MIN_PART: usize = 512;
const MAX_PART: usize = 8 * 1024;
/// A boundary follows about one byte in 2 KiB.
const BOUNDARY: u64 = 0x7ff << 48;
const DIGEST: usize = 32;

pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS durable_value_parts (hash BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL) WITHOUT ROWID;";

fn applies(key: &[u8]) -> bool {
    PREFIXES.iter().any(|prefix| key.starts_with(prefix))
}

/// A fixed pseudo-random number for each byte value (SplitMix64).
const fn gear() -> [u64; 256] {
    let mut table = [0; 256];
    let mut state = 0u64;
    let mut index = 0;
    while index < 256 {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = state;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        table[index] = value ^ (value >> 31);
        index += 1;
    }
    table
}

const GEAR: [u64; 256] = gear();

/// Boundaries depend only on the bytes just before them, so parts that two
/// values share are found again wherever they sit.
fn split(mut bytes: &[u8]) -> Vec<&[u8]> {
    let mut parts = Vec::new();
    while !bytes.is_empty() {
        let limit = bytes.len().min(MAX_PART);
        let mut hash = 0u64;
        let mut end = limit;
        for (index, byte) in bytes[..limit].iter().enumerate() {
            hash = (hash << 1).wrapping_add(GEAR[*byte as usize]);
            if index + 1 >= MIN_PART && hash & BOUNDARY == 0 {
                end = index + 1;
                break;
            }
        }
        let (part, rest) = bytes.split_at(end);
        parts.push(part);
        bytes = rest;
    }
    parts
}

/// Write the parts of a value in the caller's transaction and return the bytes
/// to store for its entry, or `None` to store the value itself.
pub(crate) fn share(conn: &Connection, key: &[u8], value: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    if value.len() < SHARE_FROM || !applies(key) {
        return Ok(None);
    }
    let mut insert =
        conn.prepare_cached("INSERT OR IGNORE INTO durable_value_parts(hash,value) VALUES(?1,?2)")?;
    let mut list = Vec::new();
    let mut level = value.to_vec();
    let mut depth = 0u8;
    while depth == 0 || level.len() > LIST_LIMIT {
        list.clear();
        for part in split(&level) {
            let hash = Sha256::digest(part);
            insert.execute(params![hash.as_slice(), part])?;
            list.extend_from_slice(&hash);
        }
        std::mem::swap(&mut level, &mut list);
        depth += 1;
    }
    let mut stored = Vec::with_capacity(HEADER + level.len());
    stored.extend_from_slice(MAGIC);
    stored.push(depth);
    stored.extend_from_slice(&(value.len() as u64).to_be_bytes());
    stored.extend_from_slice(&level);
    Ok(Some(stored))
}

/// Rebuild a shared value. `limit` bounds the rebuilt size, as it does for a
/// value stored whole.
pub(crate) fn restore(
    conn: &Connection,
    key: &[u8],
    mut entry: Entry,
    limit: Option<usize>,
) -> Result<Entry, Error> {
    if !entry.value.starts_with(MAGIC) || !applies(key) {
        return Ok(entry);
    }
    let header = entry.value.get(..HEADER).ok_or(Error::InvalidSnapshot)?;
    let depth = header[MAGIC.len()];
    let length = u64::from_be_bytes(
        header[MAGIC.len() + 1..]
            .try_into()
            .map_err(|_| Error::InvalidSnapshot)?,
    );
    let length = usize::try_from(length).map_err(|_| Error::InvalidSnapshot)?;
    if limit.is_some_and(|limit| length > limit) {
        return Err(Error::DocumentFrameTooLarge);
    }
    if !(1..=4).contains(&depth) {
        return Err(Error::InvalidSnapshot);
    }
    let mut select = conn.prepare_cached("SELECT value FROM durable_value_parts WHERE hash=?1")?;
    let mut level = entry.value.split_off(HEADER);
    for _ in 0..depth {
        if level.len() % DIGEST != 0 {
            return Err(Error::InvalidSnapshot);
        }
        let mut next = Vec::new();
        for hash in level.chunks_exact(DIGEST) {
            let part: Vec<u8> = select
                .query_row([hash], |row| row.get(0))
                .optional()?
                .ok_or(Error::InvalidSnapshot)?;
            if Sha256::digest(&part).as_slice() != hash || next.len() + part.len() > length {
                return Err(Error::InvalidSnapshot);
            }
            next.extend_from_slice(&part);
        }
        level = next;
    }
    if level.len() != length {
        return Err(Error::InvalidSnapshot);
    }
    entry.value = level;
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Mutation, Store};

    /// Text without repetition, so that only real sharing saves space.
    fn text(seed: u64, length: usize) -> Vec<u8> {
        let mut state = seed;
        (0..length)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                b'a' + (state >> 59) as u8
            })
            .collect()
    }

    fn stored_bytes(path: &std::path::Path) -> usize {
        let conn = Connection::open(path).unwrap();
        conn.query_row(
            "SELECT (SELECT sum(length(value)) FROM durable_value_parts)
                  + (SELECT sum(length(value)) FROM durable_store_entries)",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn a_growing_conversation_is_stored_once_and_read_back_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let store = Store::open(&path).unwrap();
        let mut value = Vec::new();
        let mut written = Vec::new();
        for turn in 0..40u64 {
            value.extend(text(turn + 1, 8000));
            // A changing field before the unchanged conversation.
            let record = [format!("{{\"turn\":{turn},").into_bytes(), value.clone()].concat();
            let key = format!("runtime/fork/a/{turn:020}").into_bytes();
            let put = Mutation::Put {
                key: key.clone(),
                value: record.clone(),
            };
            store.commit(&[], &[put]).unwrap();
            written.push((key, record));
        }
        let logical: usize = written.iter().map(|(_, value)| value.len()).sum();
        assert!(logical > 6_000_000);
        assert!(
            stored_bytes(&path) < logical / 10,
            "{}",
            stored_bytes(&path)
        );

        drop(store);
        let store = Store::open(&path).unwrap();
        for (key, value) in &written {
            assert_eq!(&store.get(key).unwrap().unwrap().value, value);
            assert!(store.get_bounded(key, value.len()).is_ok());
            assert!(matches!(
                store.get_bounded(key, value.len() - 1),
                Err(Error::DocumentFrameTooLarge)
            ));
        }
        let listed = store.list(b"runtime/fork/a/").unwrap();
        assert_eq!(listed.len(), written.len());
        assert!(listed
            .iter()
            .zip(&written)
            .all(|((_, entry), (_, value))| &entry.value == value));
        let mut visited = 0;
        store
            .with_read_snapshot(|snapshot| {
                snapshot.visit_prefixes_bounded(
                    &[(b"runtime/fork/a/", 64, 1 << 20)],
                    |key, entry| -> Result<(), Error> {
                        assert_eq!(entry.value, written[visited].1, "{key:?}");
                        visited += 1;
                        Ok(())
                    },
                )
            })
            .unwrap();
        assert_eq!(visited, written.len());
    }

    #[test]
    fn a_missing_or_changed_part_fails_and_other_keys_are_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let store = Store::open(&path).unwrap();
        let value = text(7, 20_000);
        let put = |key: &[u8]| Mutation::Put {
            key: key.to_vec(),
            value: value.clone(),
        };
        store
            .commit(&[], &[put(b"durable/observer/a"), put(b"durable/other/a")])
            .unwrap();
        let conn = Connection::open(&path).unwrap();
        let other: usize = conn
            .query_row(
                "SELECT length(value) FROM durable_store_entries WHERE key=?1",
                [b"durable/other/a".as_slice()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(other, value.len());
        conn.execute("UPDATE durable_value_parts SET value=X'00'", [])
            .unwrap();
        assert!(matches!(
            store.get(b"durable/observer/a"),
            Err(Error::InvalidSnapshot)
        ));
    }
}
