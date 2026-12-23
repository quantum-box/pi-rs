//! Parsed records kept between opens of the same journal file.
//!
//! A run opens its journal again for every turn. Parsing the whole file each
//! time grows with the conversation, so a closed session hands its parsed
//! records back here. The next open reuses them only after comparing the file's
//! bytes with the bytes they were parsed from, and parses what follows. The
//! result is the same as a full parse, however the file was changed.

use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
    sync::Mutex,
};

use super::{CompleteRecords, Record, read_records_into};
use crate::Result;

/// A run can hold a read-only snapshot and the writer of one journal at once.
const ENTRIES: usize = 2;

struct Entry {
    prefix: LoadedPrefix,
    records: Vec<Record>,
    metadata: BTreeMap<u64, serde_json::Value>,
}

static CACHE: Mutex<Vec<Entry>> = Mutex::new(Vec::new());

/// The file bytes that a session's first records were parsed from.
#[doc(hidden)]
pub struct LoadedPrefix {
    path: PathBuf,
    bytes: Vec<u8>,
    records: usize,
}

/// Like `read_complete_records`, reusing an earlier parse of the same prefix.
/// The path only selects a candidate; the bytes decide whether it is used.
pub(super) fn read(path: &Path, mut reader: impl Read) -> Result<(CompleteRecords, LoadedPrefix)> {
    let candidate = CACHE.lock().ok().and_then(|mut cache| {
        let index = cache.iter().position(|entry| entry.prefix.path == path)?;
        Some(cache.remove(index))
    });
    let mut bytes = Vec::new();
    let (mut records, mut metadata) = Default::default();
    if let Some(entry) = candidate {
        (&mut reader)
            .take(entry.prefix.bytes.len() as u64)
            .read_to_end(&mut bytes)?;
        if bytes == entry.prefix.bytes {
            (records, metadata) = (entry.records, entry.metadata);
        }
    }
    // A changed file is parsed again from the bytes already read.
    let unmatched = if records.is_empty() {
        std::mem::take(&mut bytes)
    } else {
        Vec::new()
    };
    let loaded = read_records_into(
        unmatched.as_slice().chain(reader),
        records,
        metadata,
        &mut bytes,
    )?;
    let prefix = LoadedPrefix {
        path: path.into(),
        bytes,
        records: loaded.0.len(),
    };
    Ok((loaded, prefix))
}

/// Keep the records that were parsed from the file. Records appended later are
/// dropped, so that the next open parses what was actually written.
pub(super) fn put(
    prefix: LoadedPrefix,
    mut records: Vec<Record>,
    mut metadata: BTreeMap<u64, serde_json::Value>,
) {
    if prefix.records == 0 || records.len() < prefix.records {
        return;
    }
    records.truncate(prefix.records);
    let last = records.last().map_or(0, |record| record.id);
    metadata.split_off(&(last + 1));
    if let Ok(mut cache) = CACHE.lock() {
        cache.retain(|entry| entry.prefix.path != prefix.path);
        if cache.len() == ENTRIES {
            cache.remove(0);
        }
        cache.push(Entry {
            prefix,
            records,
            metadata,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Event, PARSED_RECORDS, Session};

    fn parsed(path: &std::path::Path) -> (usize, Vec<String>) {
        PARSED_RECORDS.set(0);
        let session = Session::open(path).unwrap();
        let records = session.records().iter();
        (
            PARSED_RECORDS.get(),
            records
                .map(|record| serde_json::to_string(record).unwrap())
                .collect(),
        )
    }

    #[test]
    fn a_reopen_parses_only_what_was_added() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let mut session = Session::open(&path).unwrap();
        for _ in 0..20 {
            session
                .append(Event::SourceEntry {
                    format: "one".into(),
                    entry: serde_json::json!({}),
                })
                .unwrap();
        }
        drop(session);
        let (_, all) = parsed(&path);
        assert_eq!(parsed(&path), (0, all.clone()));

        let mut session = Session::open(&path).unwrap();
        session
            .append(Event::SourceEntry {
                format: "two".into(),
                entry: serde_json::json!({}),
            })
            .unwrap();
        drop(session);
        let (count, added) = parsed(&path);
        assert_eq!((count, added.len()), (1, all.len() + 1));

        // Another writer replaced the content in place: nothing is reused.
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.replace("\"one\"", "\"six\"")).unwrap();
        let (count, changed) = parsed(&path);
        assert_eq!(count, added.len());
        assert_ne!(changed, added);
    }
}
