//! Optional lossless packing of the runtime's immutable transcript entries.
//! Heads, entry IDs and commit metadata are outside this representation change.

use std::io::{Read, Write};

use flate2::{bufread::ZlibDecoder, write::ZlibEncoder, Compression};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{prefix_end, read_limit, Check, Entry, Error, Expected, Mutation, Store};

const PREFIX: &[u8] = b"durable/transcript/entry/";
pub(crate) const MAGIC: &[u8] = b"\x89PI-TRANSCRIPT\0\x01";
pub(crate) const HEADER: usize = MAGIC.len() + 4 + 32;
const MIN_BYTES: usize = 1024;
const MAX_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_LIMIT: usize = 64;
const WINDOW: &[u8] = b"runtime/transcript-packing/window/v1";
const SWEEP: &[u8] = b"runtime/transcript-packing/sweep/v1";

/// A finite database-local pass. The boundary excludes writes after capture.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackingCursor {
    through_version: u64,
    after: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    position: Option<PackingPosition>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PackingPosition {
    pub(crate) version: u64,
    // None denotes one oversized key; duplicate versions fail closed.
    pub(crate) key: Option<Vec<u8>>,
}

type PackingCandidate = (Option<Vec<u8>>, u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackingPage {
    /// Number of transcript keys visited, including skipped entries.
    pub examined: usize,
    pub packed: usize,
    pub reclaimed_bytes: usize,
    /// Continue the same pass, or start a new one to include later writes.
    pub next: Option<PackingCursor>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Sweep {
    completed: u64,
    cursor: Option<PackingCursor>,
}

#[cfg(test)]
fn key_for(id: Uuid) -> Vec<u8> {
    [PREFIX, id.as_bytes()].concat()
}

fn entry_id(key: &[u8]) -> Result<Uuid, Error> {
    let suffix = key.strip_prefix(PREFIX).ok_or(Error::InvalidSnapshot)?;
    Uuid::from_slice(suffix).map_err(|_| Error::InvalidSnapshot)
}

fn packed_bytes(value: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    if !(MIN_BYTES..=MAX_BYTES).contains(&value.len()) || value.starts_with(MAGIC) {
        return Ok(None);
    }
    let mut encoded = Vec::with_capacity(HEADER);
    encoded.extend_from_slice(MAGIC);
    encoded.extend_from_slice(&(value.len() as u32).to_be_bytes());
    encoded.extend_from_slice(&Sha256::digest(value));
    let mut encoder = ZlibEncoder::new(encoded, Compression::fast());
    encoder
        .write_all(value)
        .map_err(|_| Error::InvalidSnapshot)?;
    let packed = encoder.finish().map_err(|_| Error::InvalidSnapshot)?;
    Ok((packed.len() + 32 <= value.len()).then_some(packed))
}

pub(crate) fn unpack(value: Vec<u8>, max_bytes: Option<usize>) -> Result<Vec<u8>, Error> {
    if !value.starts_with(MAGIC) {
        return Ok(value);
    }
    let body = value.get(HEADER..).ok_or(Error::InvalidSnapshot)?;
    let (size, expected_digest) = value[MAGIC.len()..HEADER].split_at(4);
    let size = u32::from_be_bytes(size.try_into().map_err(|_| Error::InvalidSnapshot)?) as usize;
    if !(MIN_BYTES..=MAX_BYTES).contains(&size) || max_bytes.is_some_and(|limit| size > limit) {
        return Err(Error::InvalidSnapshot);
    }
    let mut decoded = Vec::with_capacity(size);
    let mut reader = ZlibDecoder::new(body);
    (&mut reader)
        .take(size as u64 + 1)
        .read_to_end(&mut decoded)
        .map_err(|_| Error::InvalidSnapshot)?;
    if decoded.len() != size
        || reader.total_in() != body.len() as u64
        || Sha256::digest(&decoded).as_slice() != expected_digest
    {
        return Err(Error::InvalidSnapshot);
    }
    Ok(decoded)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    eligible: u64,
    pending: u64,
    observed_ms: u64,
}

pub(crate) fn eligible_packing_boundary(value: &[u8]) -> Result<u64, Error> {
    let window: Window = serde_json::from_slice(value).map_err(|_| Error::InvalidSnapshot)?;
    Ok(window.eligible)
}

impl Store {
    pub(crate) fn aged_packing_boundary(
        &self,
        key: &[u8],
        now_ms: u64,
        retain_ms: u64,
    ) -> Result<u64, Error> {
        if retain_ms == 0 {
            return Err(Error::InvalidSnapshot);
        }
        loop {
            let previous = self.get_bounded(key, 256)?;
            let boundary = self.put_version()?;
            let mut window = if let Some(entry) = &previous {
                let window: Window =
                    serde_json::from_slice(&entry.value).map_err(|_| Error::InvalidSnapshot)?;
                if window.eligible > window.pending || window.pending > boundary {
                    return Err(Error::InvalidSnapshot);
                }
                if now_ms.saturating_sub(window.observed_ms) < retain_ms {
                    return Ok(window.eligible);
                }
                window
            } else {
                Window {
                    eligible: 0,
                    pending: 0,
                    observed_ms: now_ms,
                }
            };
            window.eligible = window.pending;
            window.pending = boundary;
            window.observed_ms = now_ms;
            let value = serde_json::to_vec(&window).map_err(|_| Error::InvalidSnapshot)?;
            match self.commit(
                &[Check {
                    key: key.to_vec(),
                    expected: previous
                        .as_ref()
                        .map_or(Expected::Missing, |entry| Expected::Version(entry.version)),
                }],
                &[Mutation::Put {
                    key: key.to_vec(),
                    value,
                }],
            ) {
                Ok(()) => return Ok(window.eligible),
                Err(Error::Conflict { .. }) => continue,
                Err(error) => return Err(error),
            }
        }
    }

    /// Read the logical bytes of one transcript entry, including packed entries.
    /// Apply the same byte ceiling to the original representation.
    pub fn get_transcript_entry(
        &self,
        key: &[u8],
        max_bytes: Option<usize>,
    ) -> Result<Option<Entry>, Error> {
        entry_id(key)?;
        let max_bytes = max_bytes.into_iter().chain(read_limit(key)).min();
        let stored = match max_bytes {
            Some(limit) => self.get_bounded(key, limit)?,
            None => self.get(key)?,
        };
        stored
            .map(|entry| {
                Ok(Entry {
                    value: unpack(entry.value, max_bytes)?,
                    version: entry.version,
                })
            })
            .transpose()
    }

    pub fn transcript_packing_start(&self) -> Result<PackingCursor, Error> {
        Ok(PackingCursor {
            through_version: self.put_version()?,
            after: None,
            position: None,
        })
    }

    /// Reclaim storage used by eligible immutable entries while retaining their
    /// exact logical bytes and transaction evidence. This explicitly opts into
    /// the packed format, which requires a compatible runtime to read.
    pub fn pack_transcript_history(
        &self,
        cursor: &PackingCursor,
        limit: usize,
    ) -> Result<PackingPage, Error> {
        self.pack_transcript_page(cursor, None, limit)
    }

    /// Pack one page of entries that have aged past the persisted boundary.
    /// A page interrupted before its checkpoint can be packed again safely.
    pub fn sweep_transcript_history(
        &self,
        now_ms: u64,
        retain_ms: u64,
        limit: usize,
    ) -> Result<(), Error> {
        if retain_ms == 0 || !(1..=MAX_LIMIT).contains(&limit) {
            return Err(Error::InvalidSnapshot);
        }
        let checkpoint = self.get_bounded(SWEEP, 1024)?;
        let mut sweep: Sweep = checkpoint
            .as_ref()
            .map(|entry| serde_json::from_slice(&entry.value))
            .transpose()
            .map_err(|_| Error::InvalidSnapshot)?
            .unwrap_or_default();
        let through = self.aged_packing_boundary(WINDOW, now_ms, retain_ms)?;
        if sweep.completed > through {
            return Err(Error::InvalidSnapshot);
        }
        let cursor = match sweep.cursor.take() {
            Some(cursor)
                if cursor.through_version > sweep.completed
                    && cursor.through_version <= through =>
            {
                cursor
            }
            Some(_) => return Err(Error::InvalidSnapshot),
            None if through == sweep.completed => return Ok(()),
            None => PackingCursor {
                through_version: through,
                after: None,
                position: None,
            },
        };
        let page = self.pack_transcript_page(&cursor, Some(sweep.completed), limit)?;
        sweep.cursor = page.next;
        if sweep.cursor.is_none() {
            sweep.completed = cursor.through_version;
        }
        let value = serde_json::to_vec(&sweep).map_err(|_| Error::InvalidSnapshot)?;
        match self.commit(
            &[Check {
                key: SWEEP.to_vec(),
                expected: checkpoint
                    .map_or(Expected::Missing, |entry| Expected::Version(entry.version)),
            }],
            &[Mutation::Put {
                key: SWEEP.to_vec(),
                value,
            }],
        ) {
            Ok(()) | Err(Error::Conflict { .. }) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn pack_transcript_page(
        &self,
        cursor: &PackingCursor,
        since_version: Option<u64>,
        limit: usize,
    ) -> Result<PackingPage, Error> {
        if !(1..=MAX_LIMIT).contains(&limit) || cursor.through_version > self.put_version()? {
            return Err(Error::InvalidSnapshot);
        }
        // Legacy key-order cursors restart the same fixed version range. Packing
        // is idempotent, so no previously captured entry can be omitted.
        let since = since_version.unwrap_or(0);
        let page = self.packing_candidates(
            PREFIX,
            since,
            cursor.through_version,
            cursor.position.as_ref(),
            limit,
        )?;
        let next = page
            .last()
            .filter(|_| page.len() == limit)
            .map(|(key, version)| PackingCursor {
                through_version: cursor.through_version,
                after: None,
                position: Some(PackingPosition {
                    version: *version,
                    key: key.clone(),
                }),
            });
        let mut packed = 0;
        let mut reclaimed_bytes = 0;
        for (key, version) in &page {
            let Some(key) = key else {
                if since_version.is_none() {
                    return Err(Error::InvalidSnapshot);
                }
                continue;
            };
            if entry_id(key).is_err() {
                if since_version.is_none() {
                    return Err(Error::InvalidSnapshot);
                }
                continue;
            }
            if let Some(saved) = self.pack_stored_entry(key, *version)? {
                packed += 1;
                reclaimed_bytes += saved;
            }
        }
        Ok(PackingPage {
            examined: page.len(),
            packed,
            reclaimed_bytes,
            next,
        })
    }

    // Opt-in only: include legacy, untracked Store rows in the same finite
    // version-ordered index. SQLite updates this index for old Store writers too.
    pub(crate) fn packing_candidates(
        &self,
        prefix: &[u8],
        since: u64,
        through: u64,
        position: Option<&PackingPosition>,
        limit: usize,
    ) -> Result<Vec<PackingCandidate>, Error> {
        if position.is_some_and(|p| {
            p.version <= since
                || p.version > through
                || p.key
                    .as_ref()
                    .is_some_and(|key| key.len() > 4096 || !key.starts_with(prefix))
        }) {
            return Err(Error::InvalidSnapshot);
        }
        if position.is_some_and(|p| p.key.is_none() && p.version == through) {
            return Ok(Vec::new());
        }
        let end = prefix_end(prefix).ok_or(Error::InvalidSnapshot)?;
        let hex = |bytes: &[u8]| {
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        let (name, predicate) = if prefix == b"durable/transcript/entry/" {
            (
                "pi_transcript_packing_version_v1",
                format!("key>X'{}' AND key<X'{}'", hex(prefix), hex(&end)),
            )
        } else if prefix == b"runtime/fork/" {
            (
                "pi_fork_packing_version_v1",
                format!("key>X'{}' AND key<X'{}'", hex(prefix), hex(&end)),
            )
        } else {
            return Err(Error::InvalidSnapshot);
        };
        let definition =
            format!("CREATE INDEX {name} ON durable_store_entries(version,key) WHERE {predicate}");
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        // Existing indexes are checked and read within one SQLite snapshot.
        // Only the first explicit packing call acquires a writer transaction.
        let tx = {
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Deferred,
            )?;
            let existing: Option<String> = tx
                .query_row(
                    "SELECT sql FROM sqlite_schema WHERE type='index' AND name=?1",
                    [name],
                    |r| r.get(0),
                )
                .optional()?;
            match existing {
                Some(sql) if sql == definition => tx,
                Some(_) => return Err(Error::InvalidSnapshot),
                None => {
                    tx.commit()?;
                    let tx = rusqlite::Transaction::new_unchecked(
                        &conn,
                        rusqlite::TransactionBehavior::Immediate,
                    )?;
                    let existing: Option<String> = tx
                        .query_row(
                            "SELECT sql FROM sqlite_schema WHERE type='index' AND name=?1",
                            [name],
                            |r| r.get(0),
                        )
                        .optional()?;
                    match existing {
                        Some(sql) if sql == definition => (),
                        Some(_) => return Err(Error::InvalidSnapshot),
                        None => {
                            tx.execute_batch(&definition)?;
                            #[cfg(all(test, unix))]
                            if let Some(path) = std::env::var_os("PI_INDEX_KILL_READY") {
                                use std::io::Read;
                                let path = std::path::PathBuf::from(path);
                                let pending = path.with_extension("pending");
                                std::fs::write(&pending, name).unwrap();
                                std::fs::rename(pending, path).unwrap();
                                let mut input = [0];
                                let _ = std::io::stdin().read_exact(&mut input);
                            }
                        }
                    }
                    tx
                }
            }
        };
        let (version, key) = match position {
            Some(PackingPosition {
                version,
                key: Some(key),
            }) => (*version, key.clone()),
            Some(PackingPosition { version, key: None }) => (
                version.checked_add(1).ok_or(Error::InvalidSnapshot)?,
                Vec::new(),
            ),
            None => (since, vec![0xff]),
        };
        let key_length = if prefix == PREFIX {
            PREFIX.len() + 16
        } else {
            crate::fork_snapshot_packing::FORK_KEY_BYTES
        };
        let sql = format!(
            "SELECT CASE WHEN length(key)={key_length} THEN key END,version FROM durable_store_entries INDEXED BY {name} WHERE {predicate} AND version<=?1 AND (version,key)>(?2,?3) ORDER BY version,key LIMIT ?4"
        );
        let mut stmt = tx.prepare(&sql)?;
        let rows = stmt.query_map(params![through, version, key, limit as i64], |row| {
            Ok((row.get::<_, Option<Vec<u8>>>(0)?, row.get::<_, u64>(1)?))
        })?;
        let page = rows.collect::<Result<Vec<_>, _>>()?;
        if let Some((None, version)) = page.last() {
            let sql = format!(
                "SELECT count(*) FROM (SELECT 1 FROM durable_store_entries INDEXED BY {name} WHERE {predicate} AND version=?1 LIMIT 2)"
            );
            let count: u64 = tx.query_row(&sql, [version], |r| r.get(0))?;
            if count != 1 {
                return Err(Error::InvalidSnapshot);
            }
        }
        drop(stmt);
        tx.commit()?;
        Ok(page)
    }

    pub(crate) fn pack_stored_entry(
        &self,
        key: &[u8],
        version: u64,
    ) -> Result<Option<usize>, Error> {
        let raw: Option<Vec<u8>> = {
            let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
            conn.query_row(
                "SELECT value FROM durable_store_entries
                 WHERE key=?1 AND version=?2 AND length(value) BETWEEN ?3 AND ?4
                   AND substr(value, 1, ?5)<>?6",
                params![key, version, MIN_BYTES, MAX_BYTES, MAGIC.len(), MAGIC],
                |row| row.get(0),
            )
            .optional()?
        };
        let Some(raw) = raw else { return Ok(None) };
        let Some(representation) = packed_bytes(&raw)? else {
            return Ok(None);
        };
        if unpack(representation.clone(), Some(raw.len()))? != raw {
            return Err(Error::InvalidSnapshot);
        }
        // Another worker can pack this same logical version after our read.
        let saved = raw.len() - representation.len();
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        #[cfg(feature = "experimental-graph-revision")]
        let _protocol = Self::graph_protocol_write_scope(&self.graph_protocol_active);
        let updated = conn.execute(
            "UPDATE durable_store_entries SET value=?1
             WHERE key=?2 AND version=?3 AND value=?4",
            params![representation, key, version, raw],
        )?;
        Ok((updated == 1).then_some(saved))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    #[ignore = "child fixture: parent kills the open index transaction"]
    fn index_kill_child() {
        let path = std::env::var_os("PI_INDEX_KILL_DB").unwrap();
        let scope = std::env::var("PI_INDEX_KILL_SCOPE").unwrap();
        let store = Store::open(path).unwrap();
        if scope == "transcript" {
            let cursor = store.transcript_packing_start().unwrap();
            store.pack_transcript_history(&cursor, 1).unwrap();
        } else {
            let cursor = store.fork_snapshot_packing_due(120, 20).unwrap().unwrap();
            store.pack_fork_snapshot_history(&cursor, 1).unwrap();
        }
        panic!("parent did not kill during the index transaction");
    }

    #[cfg(unix)]
    #[test]
    fn killed_initial_index_creation_reopens_and_preserves_history() {
        use std::{
            os::unix::process::ExitStatusExt,
            process::{Command, Stdio},
            thread,
            time::{Duration, Instant},
        };
        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let deadline = Instant::now() + Duration::from_secs(2);
                while Instant::now() < deadline {
                    match self.0.try_wait() {
                        Ok(None) => thread::sleep(Duration::from_millis(10)),
                        _ => break,
                    }
                }
            }
        }
        for scope in ["transcript", "fork"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("store.sqlite");
            let ready = dir.path().join("index-ready");
            let transcript = key_for(Uuid::from_u128(1));
            let fork = format!("runtime/fork/{}/{:020}", Uuid::from_u128(2), 1).into_bytes();
            let bytes = vec![b'x'; 8192];
            let store = Store::open(&path).unwrap();
            store
                .commit(
                    &[],
                    &[
                        Mutation::Put {
                            key: transcript.clone(),
                            value: bytes.clone(),
                        },
                        Mutation::Put {
                            key: fork.clone(),
                            value: bytes.clone(),
                        },
                    ],
                )
                .unwrap();
            let before_transcript = store
                .get_transcript_entry(&transcript, None)
                .unwrap()
                .unwrap();
            let before_fork = store.get(&fork).unwrap().unwrap();
            let transcript_commit = store
                .commit_for_version(&transcript, before_transcript.version)
                .unwrap();
            let fork_commit = store
                .commit_for_version(&fork, before_fork.version)
                .unwrap();
            let fork_cut = store
                .document_cut_for_version(&fork, before_fork.version)
                .unwrap();
            assert!(fork_cut.is_some());
            assert!(store.fork_snapshot_packing_due(100, 20).unwrap().is_none());
            assert!(store.fork_snapshot_packing_due(120, 20).unwrap().is_some());
            drop(store);
            let mut child = ChildGuard(
                Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "transcript_packing::tests::index_kill_child",
                        "--ignored",
                        "--nocapture",
                    ])
                    .env("PI_INDEX_KILL_DB", &path)
                    .env("PI_INDEX_KILL_READY", &ready)
                    .env("PI_INDEX_KILL_SCOPE", scope)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            let deadline = Instant::now() + Duration::from_secs(15);
            while !ready.exists() {
                assert!(
                    child.0.try_wait().unwrap().is_none(),
                    "child exited before index boundary"
                );
                assert!(
                    Instant::now() < deadline,
                    "child never reached index boundary"
                );
                thread::sleep(Duration::from_millis(10));
            }
            let index = if scope == "transcript" {
                "pi_transcript_packing_version_v1"
            } else {
                "pi_fork_packing_version_v1"
            };
            assert_eq!(std::fs::read_to_string(&ready).unwrap(), index);
            let contender = rusqlite::Connection::open(&path).unwrap();
            contender.busy_timeout(Duration::ZERO).unwrap();
            let lock_error = contender.execute_batch("BEGIN IMMEDIATE").unwrap_err();
            assert_eq!(
                lock_error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            drop(contender);
            child.0.kill().unwrap();
            let deadline = Instant::now() + Duration::from_secs(15);
            loop {
                if let Some(status) = child.0.try_wait().unwrap() {
                    assert_eq!(status.signal(), Some(libc::SIGKILL));
                    break;
                }
                assert!(Instant::now() < deadline, "killed child did not exit");
                thread::sleep(Duration::from_millis(10));
            }
            let raw = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(
                raw.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name=?1",
                    [index],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                0
            );
            assert_eq!(
                raw.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                    .unwrap(),
                "ok"
            );
            drop(raw);
            let store = Store::open(&path).unwrap();
            if scope == "transcript" {
                let cursor = store.transcript_packing_start().unwrap();
                assert_eq!(store.pack_transcript_history(&cursor, 8).unwrap().packed, 1);
            } else {
                let cursor = store.fork_snapshot_packing_due(120, 20).unwrap().unwrap();
                assert_eq!(
                    store.pack_fork_snapshot_history(&cursor, 8).unwrap().packed,
                    1
                );
            }
            assert_eq!(
                store
                    .get_transcript_entry(&transcript, None)
                    .unwrap()
                    .unwrap(),
                before_transcript
            );
            assert_eq!(store.get(&fork).unwrap().unwrap(), before_fork);
            assert_eq!(
                store
                    .commit_for_version(&transcript, before_transcript.version)
                    .unwrap(),
                transcript_commit
            );
            assert_eq!(
                store
                    .commit_for_version(&fork, before_fork.version)
                    .unwrap(),
                fork_commit
            );
            assert_eq!(
                store
                    .document_cut_for_version(&fork, before_fork.version)
                    .unwrap(),
                fork_cut
            );
            drop(store);
            let reopened = Store::open(&path).unwrap();
            assert_eq!(
                reopened
                    .get_transcript_entry(&transcript, None)
                    .unwrap()
                    .unwrap(),
                before_transcript
            );
            assert_eq!(reopened.get(&fork).unwrap().unwrap(), before_fork);
            assert_eq!(
                reopened
                    .document_cut_for_version(&fork, before_fork.version)
                    .unwrap(),
                fork_cut
            );
            let conn = reopened.connection.lock().unwrap();
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name=?1",
                    [index],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                1
            );
        }
    }

    #[test]
    fn indexed_scan_is_bounded_and_includes_untracked_rows() {
        use rusqlite::StatementStatus;
        let store = Store::memory().unwrap();
        let first = key_for(Uuid::from_u128(20_000));
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: first.clone(),
                    value: vec![1],
                }],
            )
            .unwrap();
        let through = store.put_version().unwrap();
        // Simulate a legacy row: the entries table is authoritative even if
        // the later commit-versions index has no record of this put.
        {
            let conn = store.connection.lock().unwrap();
            conn.execute("DELETE FROM durable_commit_versions WHERE key=?1", [&first])
                .unwrap();
        }
        let later = (2..10002)
            .map(|i| Mutation::Put {
                key: key_for(Uuid::from_u128(i)),
                value: vec![1],
            })
            .collect::<Vec<_>>();
        store.commit(&[], &later).unwrap();
        let latest = store.put_version().unwrap();
        let cursor = key_for(Uuid::from_u128(9_500));
        let cursor_version = store.get(&cursor).unwrap().unwrap().version;
        assert_eq!(
            store
                .packing_candidates(PREFIX, 0, through, None, 1)
                .unwrap(),
            vec![(Some(first.clone()), through)]
        );
        let conn = store.connection.lock().unwrap();
        let end = prefix_end(PREFIX).unwrap();
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let predicate = format!("key>X'{}' AND key<X'{}'", hex(PREFIX), hex(&end));
        let sql = format!("SELECT key FROM durable_store_entries INDEXED BY pi_transcript_packing_version_v1 WHERE {predicate} AND version>0 AND version<={through} ORDER BY version,key LIMIT 1");
        let plan: String = conn
            .query_row(&format!("EXPLAIN QUERY PLAN {sql}"), [], |row| row.get(3))
            .unwrap();
        assert!(plan.contains("pi_transcript_packing_version_v1"), "{plan}");
        let mut indexed = conn.prepare(&sql).unwrap();
        let found: Vec<u8> = indexed.query_row([], |row| row.get(0)).unwrap();
        assert_eq!(found, first);
        let indexed_steps = indexed.get_status(StatementStatus::VmStep);
        let baseline = format!("SELECT key FROM durable_store_entries NOT INDEXED WHERE {predicate} AND version>0 AND version<={through} ORDER BY key LIMIT 1");
        let mut full = conn.prepare(&baseline).unwrap();
        let _: Vec<u8> = full.query_row([], |row| row.get(0)).unwrap();
        let full_steps = full.get_status(StatementStatus::VmStep);
        assert!(
            indexed_steps < 1000 && full_steps > indexed_steps * 100,
            "indexed={indexed_steps} full={full_steps}"
        );
        let deep_sql = format!("SELECT key FROM durable_store_entries INDEXED BY pi_transcript_packing_version_v1 WHERE {predicate} AND version<=?1 AND (version,key)>(?2,?3) ORDER BY version,key LIMIT 1");
        let mut deep = conn.prepare(&deep_sql).unwrap();
        let found: Vec<u8> = deep
            .query_row(params![latest, cursor_version, &cursor], |r| r.get(0))
            .unwrap();
        assert_eq!(found, key_for(Uuid::from_u128(9501)));
        let deep_steps = deep.get_status(StatementStatus::VmStep);
        let slow_sql = format!("SELECT key FROM durable_store_entries INDEXED BY pi_transcript_packing_version_v1 WHERE {predicate} AND version>0 AND version<=?1 AND (version,key)>(?2,?3) ORDER BY version,key LIMIT 1");
        let mut slow = conn.prepare(&slow_sql).unwrap();
        let slow_found: Vec<u8> = slow
            .query_row(params![latest, cursor_version, &cursor], |r| r.get(0))
            .unwrap();
        assert_eq!(slow_found, found);
        let slow_steps = slow.get_status(StatementStatus::VmStep);
        assert!(
            deep_steps < 1000 && slow_steps > deep_steps * 100,
            "deep={deep_steps} slow={slow_steps}"
        );
    }

    #[test]
    fn old_cursor_reader_restarts_new_position_and_max_version_terminates() {
        #[derive(Deserialize)]
        struct LegacyCursor {
            through_version: u64,
            after: Option<Uuid>,
        }
        let store = Store::memory().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: key_for(Uuid::from_u128(1)),
                    value: vec![1],
                }],
            )
            .unwrap();
        let cursor = store.transcript_packing_start().unwrap();
        let next = store
            .pack_transcript_history(&cursor, 1)
            .unwrap()
            .next
            .unwrap();
        let encoded = serde_json::to_vec(&next).unwrap();
        assert!(encoded.len() < 1024);
        let legacy: LegacyCursor = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(legacy.through_version, cursor.through_version);
        assert!(legacy.after.is_none());
        let end = PackingPosition {
            version: i64::MAX as u64,
            key: None,
        };
        assert!(store
            .packing_candidates(PREFIX, 0, i64::MAX as u64, Some(&end), 1)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn explicit_scan_ignores_bare_prefix() {
        let store = Store::memory().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: PREFIX.to_vec(),
                    value: vec![1],
                }],
            )
            .unwrap();
        let cursor = store.transcript_packing_start().unwrap();
        let page = store.pack_transcript_history(&cursor, 1).unwrap();
        assert_eq!(page.examined, 0);
        assert!(page.next.is_none());
    }

    #[test]
    fn legacy_cursor_restart_skips_updates_beyond_cut_without_losing_other_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-cursor.sqlite");
        let store = Store::open(&path).unwrap();
        let first = key_for(Uuid::from_u128(1));
        let second = key_for(Uuid::from_u128(2));
        for key in [&first, &second] {
            store
                .commit(
                    &[],
                    &[Mutation::Put {
                        key: key.clone(),
                        value: vec![b'x'; 8192],
                    }],
                )
                .unwrap();
        }
        let through = store.put_version().unwrap();
        let legacy: PackingCursor = serde_json::from_value(
            serde_json::json!({"through_version": through, "after": Uuid::from_u128(1)}),
        )
        .unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: first.clone(),
                    value: vec![b'y'; 8192],
                }],
            )
            .unwrap();
        drop(store);
        let store = Store::open(&path).unwrap();
        let page = store.pack_transcript_history(&legacy, 1).unwrap();
        assert_eq!(page.examined, 1);
        assert_eq!(page.packed, 1);
        assert_eq!(
            store
                .get_transcript_entry(&first, None)
                .unwrap()
                .unwrap()
                .value,
            vec![b'y'; 8192]
        );
        assert_eq!(
            store
                .get_transcript_entry(&second, None)
                .unwrap()
                .unwrap()
                .value,
            vec![b'x'; 8192]
        );
        assert_eq!(
            store
                .pack_transcript_history(&page.next.unwrap(), 1)
                .unwrap()
                .examined,
            0
        );
    }

    #[test]
    fn packing_index_is_opt_in_and_failure_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.sqlite");
        let store = Store::open(&path).unwrap();
        let cursor = store.transcript_packing_start().unwrap();
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(store.pack_transcript_history(&cursor, 1).is_err());
        lock.execute_batch("ROLLBACK").unwrap();
        drop(store);
        let store = Store::open(&path).unwrap();
        store.pack_transcript_history(&cursor, 1).unwrap();
        // Once installed, an existing writer does not block the read-only page.
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        store.pack_transcript_history(&cursor, 1).unwrap();
        lock.execute_batch("ROLLBACK").unwrap();
        let conn = store.connection.lock().unwrap();
        let count: u64 = conn.query_row("SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='pi_transcript_packing_version_v1'", [], |row| row.get(0)).unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn full_database_during_index_creation_preserves_packing_cursor_and_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("full.sqlite");
        let store = Store::open(&path).unwrap();
        let key = key_for(Uuid::from_u128(1));
        let value = b"saved transcript entry".repeat(512);
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value,
                }],
            )
            .unwrap();
        let before = store.get(&key).unwrap().unwrap();
        let sequence = store
            .commit_for_version(&key, before.version)
            .unwrap()
            .unwrap();
        let cursor = store.transcript_packing_start().unwrap();

        // Cap only this connection. Building the first index needs a new page,
        // so SQLite must return SQLITE_FULL without filling the host disk.
        {
            let conn = store.connection.lock().unwrap();
            conn.execute_batch("VACUUM").unwrap();
            let pages: u64 = conn
                .query_row("PRAGMA page_count", [], |row| row.get(0))
                .unwrap();
            let limit: u64 = conn
                .query_row(&format!("PRAGMA max_page_count={pages}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(limit, pages);
        }
        assert!(matches!(
            store.pack_transcript_history(&cursor, 1),
            Err(Error::Storage(rusqlite::Error::SqliteFailure(code, _)))
                if code.code == rusqlite::ErrorCode::DiskFull
        ));
        drop(store);

        let store = Store::open(&path).unwrap();
        assert_eq!(store.get(&key).unwrap().unwrap(), before);
        assert_eq!(store.transcript_packing_start().unwrap(), cursor);
        let page = store.pack_transcript_history(&cursor, 1).unwrap();
        assert_eq!(page.packed, 1);
        assert_eq!(
            store.get_transcript_entry(&key, None).unwrap().unwrap(),
            before
        );
        assert_eq!(
            store.commit_for_version(&key, before.version).unwrap(),
            Some(sequence)
        );
    }

    #[test]
    fn aged_transcript_sweep_resumes_and_preserves_logical_entries() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("transcript.sqlite");
        let text = b"transcript content".repeat(512);
        let key = |id| key_for(Uuid::from_u128(id));
        let put = |store: &Store, id| {
            store
                .commit(
                    &[],
                    &[Mutation::Put {
                        key: key(id),
                        value: text.clone(),
                    }],
                )
                .unwrap();
        };
        let stored = |store: &Store, id| store.get(&key(id)).unwrap().unwrap();
        let checkpoint = |store: &Store| -> Sweep {
            serde_json::from_slice(&store.get(SWEEP).unwrap().unwrap().value).unwrap()
        };
        let store = Store::open(&path).unwrap();
        put(&store, 2);
        put(&store, 3);
        let through = store.put_version().unwrap();
        let before = stored(&store, 3);
        let sequence = store.commit_for_version(&key(3), before.version).unwrap();
        store.sweep_transcript_history(100, 20, 1).unwrap();
        put(&store, 1);
        store.sweep_transcript_history(99, 20, 1).unwrap();
        store.sweep_transcript_history(119, 20, 1).unwrap();
        assert_eq!(stored(&store, 2).value, text);
        store.sweep_transcript_history(120, 20, 1).unwrap();
        assert!(stored(&store, 2).value.starts_with(MAGIC));
        let saved = checkpoint(&store).cursor.unwrap();
        assert_eq!(saved.position.as_ref().unwrap().key, Some(key(2)));
        assert_eq!(saved.through_version, through);
        assert_eq!(stored(&store, 3), before);
        assert_eq!(stored(&store, 1).value, text);
        // The row may be packed before the page checkpoint is committed.
        assert_eq!(
            store
                .pack_transcript_page(&saved, Some(0), 1)
                .unwrap()
                .packed,
            1
        );
        drop(store);

        let store = Store::open(&path).unwrap();
        store.sweep_transcript_history(121, 20, 1).unwrap();
        assert_eq!(
            checkpoint(&store).cursor.unwrap().position.unwrap().key,
            Some(key(3))
        );
        assert_eq!(
            store.get_transcript_entry(&key(3), None).unwrap().unwrap(),
            before
        );
        assert_eq!(
            store.commit_for_version(&key(3), before.version).unwrap(),
            sequence
        );
        store.sweep_transcript_history(122, 20, 1).unwrap();
        assert_eq!(checkpoint(&store).completed, through);
        assert!(checkpoint(&store).cursor.is_none());
        assert_eq!(stored(&store, 1).value, text);
        store.sweep_transcript_history(140, 20, 1).unwrap();
        assert!(stored(&store, 1).value.starts_with(MAGIC));
    }

    #[test]
    fn packing_page_advances_past_ineligible_keys_and_later_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("packing.sqlite")).unwrap();
        let text = b"transcript fixture".repeat(400);
        let put = |id, value| crate::Mutation::Put {
            key: key_for(Uuid::from_u128(id)),
            value,
        };
        store
            .commit(
                &[],
                &[
                    put(1, b"too short".to_vec()),
                    put(2, packed_bytes(&text).unwrap().unwrap()),
                    put(3, text.clone()),
                ],
            )
            .unwrap();
        let mut cursor = store.transcript_packing_start().unwrap();
        store.commit(&[], &[put(4, text)]).unwrap();

        for (id, packed) in [(1, 0), (2, 0), (3, 1)] {
            let page = store.pack_transcript_history(&cursor, 1).unwrap();
            assert_eq!((page.examined, page.packed), (1, packed));
            cursor = page.next.unwrap();
            assert_eq!(
                cursor.position.as_ref().unwrap().key,
                Some(key_for(Uuid::from_u128(id)))
            );
        }
        let end = store.pack_transcript_history(&cursor, 1).unwrap();
        assert_eq!(end.examined, 0);
        assert!(end.next.is_none());
        assert!(!store
            .get(&key_for(Uuid::from_u128(4)))
            .unwrap()
            .unwrap()
            .value
            .starts_with(MAGIC));
        let mut next = store.transcript_packing_start().unwrap();
        let mut packed = 0;
        loop {
            let page = store.pack_transcript_history(&next, 1).unwrap();
            packed += page.packed;
            match page.next {
                Some(cursor) => next = cursor,
                None => break,
            }
        }
        assert_eq!(packed, 1, "a new pass includes the later entry");
        assert!(store
            .get(&key_for(Uuid::from_u128(4)))
            .unwrap()
            .unwrap()
            .value
            .starts_with(MAGIC));
    }

    #[test]
    fn explicit_pass_ignores_new_keys_between_captured_keys_and_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("finite-pass.sqlite")).unwrap();
        let text = b"captured transcript".repeat(200);
        let put = |id| Mutation::Put {
            key: key_for(Uuid::from_u128(id)),
            value: text.clone(),
        };
        store.commit(&[], &[put(10), put(20)]).unwrap();
        let mut cursor = store.transcript_packing_start().unwrap();
        store.commit(&[], &[put(5), put(15), put(25)]).unwrap();
        for id in [10, 20] {
            let page = store.pack_transcript_history(&cursor, 1).unwrap();
            assert_eq!((page.examined, page.packed), (1, 1));
            cursor = page.next.expect("a full page has a continuation");
            assert_eq!(
                cursor.position.as_ref().unwrap().key,
                Some(key_for(Uuid::from_u128(id)))
            );
        }
        let end = store.pack_transcript_history(&cursor, 1).unwrap();
        assert_eq!((end.examined, end.packed), (0, 0));
        assert!(end.next.is_none());
        for id in [5, 15, 25] {
            assert_eq!(
                store
                    .get(&key_for(Uuid::from_u128(id)))
                    .unwrap()
                    .unwrap()
                    .value,
                text
            );
        }
        let mut next = store.transcript_packing_start().unwrap();
        let mut packed = 0;
        loop {
            let page = store.pack_transcript_history(&next, 1).unwrap();
            packed += page.packed;
            match page.next {
                Some(cursor) => next = cursor,
                None => break,
            }
        }
        assert_eq!(packed, 3, "a new pass picks up all later entries");
        for id in [5, 15, 25] {
            assert!(store
                .get(&key_for(Uuid::from_u128(id)))
                .unwrap()
                .unwrap()
                .value
                .starts_with(MAGIC));
        }
    }

    #[test]
    fn empty_captured_pass_finishes_despite_later_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("empty-pass.sqlite")).unwrap();
        let captured = store.transcript_packing_start().unwrap();
        let text = b"future transcript".repeat(200);
        let writes: Vec<_> = (1..=32)
            .map(|id| Mutation::Put {
                key: key_for(Uuid::from_u128(id)),
                value: text.clone(),
            })
            .collect();
        store.commit(&[], &writes).unwrap();
        let page = store.pack_transcript_history(&captured, 1).unwrap();
        assert_eq!((page.examined, page.packed), (0, 0));
        assert!(page.next.is_none());
        let mut cursor = store.transcript_packing_start().unwrap();
        let mut packed = 0;
        loop {
            let page = store.pack_transcript_history(&cursor, 1).unwrap();
            packed += page.packed;
            match page.next {
                Some(next) => cursor = next,
                None => break,
            }
        }
        assert_eq!(packed, 32, "a later pass includes all new entries");
    }

    #[test]
    fn explicit_pass_still_rejects_malformed_captured_keys() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("malformed-pass.sqlite")).unwrap();
        let malformed = [PREFIX, &[0_u8]].concat();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: malformed,
                    value: b"bad".to_vec(),
                }],
            )
            .unwrap();
        let cursor = store.transcript_packing_start().unwrap();
        assert!(matches!(
            store.pack_transcript_history(&cursor, 1),
            Err(Error::InvalidSnapshot)
        ));
    }

    #[cfg(all(feature = "experimental-graph-revision", unix))]
    #[test]
    fn packing_preserves_v4_write_guard_and_commit_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("packed-v4.sqlite");
        let store = Store::open(&path).unwrap();
        let key = key_for(Uuid::from_u128(1));
        let value = b"transcript fixture".repeat(400);
        store
            .commit(
                &[],
                &[crate::Mutation::Put {
                    key: key.clone(),
                    value: value.clone(),
                }],
            )
            .unwrap();
        let version = store.get(&key).unwrap().unwrap().version;
        let commit = store.commit_for_version(&key, version).unwrap();
        let cursor = store.transcript_packing_start().unwrap();
        assert_eq!(store.pack_transcript_history(&cursor, 1).unwrap().packed, 1);
        let logical = store.get_transcript_entry(&key, None).unwrap().unwrap();
        assert_eq!(logical, Entry { value, version });
        assert_eq!(store.commit_for_version(&key, version).unwrap(), commit);
        let connection = rusqlite::Connection::open(path).unwrap();
        assert!(connection
            .execute(
                "UPDATE durable_store_entries SET value=X'00' WHERE key=?1",
                [&key]
            )
            .is_err());
    }

    #[test]
    fn packed_transcript_enforces_declared_length_and_checks_digest() {
        let raw = b"stored transcript".repeat(400);
        let packed = packed_bytes(&raw).unwrap().unwrap();
        assert_eq!(unpack(packed.clone(), Some(raw.len())).unwrap(), raw);
        assert!(unpack(packed.clone(), Some(raw.len() - 1)).is_err());

        let mut digest_corrupted = packed.clone();
        digest_corrupted[MAGIC.len() + 4] ^= 1;
        assert!(unpack(digest_corrupted, None).is_err());

        let mut trailing = packed;
        trailing.push(0);
        assert!(unpack(trailing, None).is_err());
    }
}
