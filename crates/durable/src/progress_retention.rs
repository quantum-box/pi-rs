//! Expiry for attempt-local tool checkpoints. Published history is not eligible.
use durable_store::{Check, Entry, Expected, Mutation, Store};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    async_task_tool::{
        CHECKPOINTABLE_PROGRESS_PREFIX, MAX_CHECKPOINTABLE_PROGRESS_BYTES, durable_progress_key,
    },
    runtime::Error,
    task_store::{TaskStore, key as task_key},
};

const PAGE_ROWS: usize = 16;
const MARKER_BYTES: usize = 256;

#[derive(Deserialize, Serialize)]
pub(crate) struct TerminalObservation {
    pub task_version: u64,
    pub progress_version: u64,
    pub observed_ms: u64,
}

// Do not delete future or malformed marker formats just because the target is
// absent: another runtime may assign their extra fields additional meaning.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrphanObservation {
    task_version: u64,
    progress_version: u64,
    observed_ms: u64,
}

fn parse_progress_key(key: &[u8]) -> Result<(Uuid, Uuid), Error> {
    let failure = || Error::Invalid("invalid checkpointable progress key".into());
    let (task, attempt) = key
        .strip_prefix(CHECKPOINTABLE_PROGRESS_PREFIX.as_bytes())
        .and_then(|suffix| std::str::from_utf8(suffix).ok())
        .and_then(|suffix| suffix.split_once('/'))
        .ok_or_else(failure)?;
    let task = Uuid::parse_str(task).map_err(|_| failure())?;
    let attempt = Uuid::parse_str(attempt).map_err(|_| failure())?;
    if durable_progress_key(task, attempt) != key {
        return Err(failure());
    }
    Ok((task, attempt))
}

pub(crate) fn observation_key(progress_key: &[u8]) -> Vec<u8> {
    [b"runtime/retention/".as_slice(), progress_key].concat()
}

pub(crate) fn sweep(
    store: &Store,
    after: &mut Vec<u8>,
    now_ms: u64,
    retain_ms: u64,
) -> Result<(), Error> {
    let prefix = CHECKPOINTABLE_PROGRESS_PREFIX.as_bytes();
    let page = store.prefix_page_bounded(
        prefix,
        after,
        PAGE_ROWS,
        prefix.len() + 73,
        MAX_CHECKPOINTABLE_PROGRESS_BYTES,
    )?;
    let next = page
        .last()
        .filter(|_| page.len() == PAGE_ROWS)
        .map(|(key, _)| key.clone());
    for (key, progress) in page {
        if let Err(error) = expire_one(store, key, progress, now_ms, retain_ms)
            && !matches!(error, Error::Storage(durable_store::Error::Conflict { .. }))
        {
            return Err(error);
        }
    }
    *after = next.unwrap_or_default();
    Ok(())
}

/// Reclaim obsolete unpublished observations left by older prune implementations.
/// Published-history expiration markers use a different namespace and are never
/// considered here. A concurrent progress recreation fences the deletion.
pub(crate) fn sweep_orphaned_observations(
    store: &Store,
    after: &mut Vec<u8>,
    now_ms: u64,
    retain_ms: u64,
) -> Result<(), Error> {
    let prefix = [
        b"runtime/retention/".as_slice(),
        CHECKPOINTABLE_PROGRESS_PREFIX.as_bytes(),
    ]
    .concat();
    let page = store.prefix_page_skipping_oversized(
        &prefix,
        after,
        PAGE_ROWS,
        prefix.len() + 73,
        MARKER_BYTES,
    )?;
    let next = page
        .last()
        .filter(|_| page.len() == PAGE_ROWS)
        .map(|(key, _)| key.clone());
    for (marker, entry) in page {
        if let Some((checks, mutation)) =
            prepare_orphan_observation(&marker, &entry, now_ms, retain_ms)?
        {
            let progress = marker
                .strip_prefix(b"runtime/retention/")
                .expect("validated marker prefix");
            if store.contains_key(progress)? {
                continue;
            }
            match store.commit(&checks, &[mutation]) {
                Ok(()) | Err(durable_store::Error::Conflict { .. }) => (),
                Err(error) => return Err(error.into()),
            }
        }
    }
    *after = next.unwrap_or_default();
    Ok(())
}

fn prepare_orphan_observation(
    marker: &[u8],
    entry: &Entry,
    now_ms: u64,
    retain_ms: u64,
) -> Result<Option<(Vec<Check>, Mutation)>, Error> {
    let progress = marker
        .strip_prefix(b"runtime/retention/")
        .ok_or_else(|| Error::Invalid("invalid retention observation key".into()))?;
    if parse_progress_key(progress).is_err() {
        return Ok(None);
    }
    let Ok(observation) = serde_json::from_slice::<OrphanObservation>(&entry.value) else {
        return Ok(None);
    };
    if observation.task_version == 0 || observation.progress_version == 0 {
        return Ok(None);
    }
    if now_ms.saturating_sub(observation.observed_ms) < retain_ms {
        return Ok(None);
    }
    Ok(Some((
        vec![
            Check {
                key: marker.to_vec(),
                expected: Expected::Version(entry.version),
            },
            Check {
                key: progress.to_vec(),
                expected: Expected::Missing,
            },
        ],
        Mutation::Delete {
            key: marker.to_vec(),
        },
    )))
}

fn expire_one(
    store: &Store,
    key: Vec<u8>,
    progress: Entry,
    now_ms: u64,
    retain_ms: u64,
) -> Result<(), Error> {
    let (id, _) = parse_progress_key(&key)?;
    expire_report(
        store,
        id,
        ReportExpiry {
            key,
            payload: progress,
            checks: Vec::new(),
            mutations: Vec::new(),
        },
        now_ms,
        retain_ms,
    )
}

pub(crate) struct ReportExpiry {
    pub key: Vec<u8>,
    pub payload: Entry,
    pub checks: Vec<Check>,
    pub mutations: Vec<Mutation>,
}

pub(crate) fn expire_report(
    store: &Store,
    id: Uuid,
    expiry: ReportExpiry,
    now_ms: u64,
    retain_ms: u64,
) -> Result<(), Error> {
    let Some(task) = TaskStore::new(store)
        .load(id)
        .map_err(crate::task_scheduler::Error::from)?
        .filter(|task| task.task.is_task_tool() && task.task.is_terminal())
    else {
        return Ok(());
    };
    expire_after_terminal(store, task_key(id), task.version, expiry, now_ms, retain_ms)
}

pub(crate) fn expire_after_terminal(
    store: &Store,
    terminal_key: Vec<u8>,
    terminal_version: u64,
    expiry: ReportExpiry,
    now_ms: u64,
    retain_ms: u64,
) -> Result<(), Error> {
    let ReportExpiry {
        key,
        payload: progress,
        mut checks,
        mut mutations,
    } = expiry;
    let marker = observation_key(&key);
    let prior = store.get_bounded(&marker, MARKER_BYTES)?;
    let observation = prior
        .as_ref()
        .map(|entry| serde_json::from_slice::<TerminalObservation>(&entry.value))
        .transpose()?;
    checks.extend([
        Check {
            key: terminal_key,
            expected: Expected::Version(terminal_version),
        },
        Check {
            key: key.clone(),
            expected: Expected::Version(progress.version),
        },
        Check {
            key: marker.clone(),
            expected: prior
                .as_ref()
                .map_or(Expected::Missing, |e| Expected::Version(e.version)),
        },
    ]);
    if let Some(observation) = observation.filter(|entry| {
        entry.task_version == terminal_version && entry.progress_version == progress.version
    }) {
        if now_ms.saturating_sub(observation.observed_ms) >= retain_ms {
            mutations.push(Mutation::Delete { key });
            mutations.push(Mutation::Delete { key: marker });
            store.commit(&checks, &mutations)?;
        }
    } else {
        let value = serde_json::to_vec(&TerminalObservation {
            task_version: terminal_version,
            progress_version: progress.version,
            observed_ms: now_ms,
        })?;
        store.commit(&checks, &[Mutation::Put { key: marker, value }])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::{Checkpoint, Task, TaskOwner};

    #[test]
    fn old_prune_orphan_cleanup_is_fenced_and_preserves_saved_history_and_forks() {
        use std::num::NonZeroUsize;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let source = Uuid::new_v4();
        let child = Uuid::new_v4();
        let task = Uuid::new_v4();
        let progress = durable_progress_key(task, Uuid::new_v4());
        let marker = observation_key(&progress);
        let expired = b"runtime/expired-progress-payload/unrelated".to_vec();
        let transcript = crate::transcript::Transcript::new(&store, source);
        let create = transcript.prepare_create().unwrap();
        store.commit(&create.checks, &create.mutations).unwrap();
        let append = transcript
            .prepare_append(&serde_json::json!({"history":"keep"}))
            .unwrap();
        store.commit(&append.checks, &append.mutations).unwrap();
        let cursor = transcript.snapshot().unwrap();
        let fork = transcript.prepare_fork(child).unwrap();
        store.commit(&fork.checks, &fork.mutations).unwrap();
        let observer = crate::observer::Observer::new(&store, source);
        let event = observer
            .prepare_append(&serde_json::json!({"event":"keep"}))
            .unwrap();
        store.commit(&event.checks, &event.mutations).unwrap();
        let mut root = Task::new(
            task,
            TaskOwner::Conversation(source),
            Checkpoint {
                phase: "fixture".into(),
                data: serde_json::Value::Null,
            },
            3,
        )
        .unwrap()
        .into_task_tool();
        root.start().unwrap();
        root.succeed(serde_json::Value::Null).unwrap();
        let put = |key: Vec<u8>, value: Vec<u8>| Mutation::Put { key, value };
        store
            .commit(
                &[],
                &[
                    put(task_key(task), serde_json::to_vec(&root).unwrap()),
                    put(progress.clone(), b"partial".to_vec()),
                    put(expired.clone(), b"digest".to_vec()),
                ],
            )
            .unwrap();
        sweep(&store, &mut Vec::new(), 100, 10).unwrap();
        let observation = store.get(&marker).unwrap().unwrap();
        let unknown = Entry {
            version: observation.version,
            value: br#"{"task_version":1,"progress_version":1,"observed_ms":1,"future":true}"#
                .to_vec(),
        };
        assert!(
            prepare_orphan_observation(&marker, &unknown, 110, 10)
                .unwrap()
                .is_none()
        );
        assert!(
            prepare_orphan_observation(&marker, &observation, 99, 10)
                .unwrap()
                .is_none()
        );
        // Historical prune only removed the unpublished progress value.
        store
            .commit(
                &[],
                &[Mutation::Delete {
                    key: progress.clone(),
                }],
            )
            .unwrap();
        assert!(
            prepare_orphan_observation(&marker, &observation, 109, 10)
                .unwrap()
                .is_none()
        );
        let (checks, deletion) = prepare_orphan_observation(&marker, &observation, 110, 10)
            .unwrap()
            .unwrap();
        store
            .commit(&[], &[put(progress.clone(), b"recreated".to_vec())])
            .unwrap();
        assert!(matches!(
            store.commit(&checks, &[deletion]),
            Err(durable_store::Error::Conflict { .. })
        ));
        sweep_orphaned_observations(&store, &mut Vec::new(), 110, 10).unwrap();
        assert!(store.get(&marker).unwrap().is_some());
        store
            .commit(&[], &[Mutation::Delete { key: progress }])
            .unwrap();
        sweep_orphaned_observations(&store, &mut Vec::new(), 110, 10).unwrap();
        assert!(store.get(&marker).unwrap().is_none());
        assert_eq!(store.get(&expired).unwrap().unwrap().value, b"digest");
        drop(store);
        let store = Store::open(&path).unwrap();
        let transcript = crate::transcript::Transcript::new(&store, source);
        assert_eq!(
            transcript.read(&cursor, NonZeroUsize::MIN).unwrap().records[0].value,
            serde_json::json!({"history":"keep"})
        );
        assert_eq!(
            crate::transcript::Transcript::new(&store, child)
                .read(
                    &crate::transcript::Transcript::new(&store, child)
                        .snapshot()
                        .unwrap(),
                    NonZeroUsize::MIN
                )
                .unwrap()
                .records[0]
                .value,
            serde_json::json!({"history":"keep"})
        );
        let fork = transcript.prepare_fork(Uuid::new_v4()).unwrap();
        store.commit(&fork.checks, &fork.mutations).unwrap();
        assert_eq!(
            crate::observer::Observer::new(&store, source)
                .read(crate::observer::Cursor(0), NonZeroUsize::MIN)
                .unwrap()
                .records[0]
                .value,
            serde_json::json!({"event":"keep"})
        );
        assert_eq!(store.get(&expired).unwrap().unwrap().value, b"digest");
    }

    #[test]
    fn oversized_observations_do_not_block_retention_or_later_orphans() {
        for (bad_key, bad_value) in [(true, false), (false, true), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(dir.path().join("durable.db")).unwrap();
            let key_for = |n| durable_progress_key(Uuid::from_u128(n), Uuid::from_u128(1));
            let mut oversized_key = observation_key(&key_for(0));
            oversized_key.extend_from_slice(&[b'x'; 128]);
            let oversized_value = observation_key(&key_for(1));
            let orphan = observation_key(&key_for(2));
            let live_id = Uuid::from_u128(3);
            let progress = key_for(3);
            let mut task = Task::new(
                live_id,
                TaskOwner::Conversation(Uuid::new_v4()),
                Checkpoint {
                    phase: "fixture".into(),
                    data: serde_json::Value::Null,
                },
                3,
            )
            .unwrap()
            .into_task_tool();
            task.start().unwrap();
            task.succeed(serde_json::Value::Null).unwrap();
            let put = |key, value| Mutation::Put { key, value };
            let mut mutations = vec![];
            if bad_key {
                mutations.push(put(oversized_key.clone(), b"unknown".to_vec()));
            }
            if bad_value {
                mutations.push(put(oversized_value.clone(), vec![b'x'; MARKER_BYTES + 1]));
            }
            mutations.extend([
                put(
                    orphan.clone(),
                    br#"{"task_version":1,"progress_version":1,"observed_ms":1}"#.to_vec(),
                ),
                put(task_key(live_id), serde_json::to_vec(&task).unwrap()),
                put(progress.clone(), b"partial".to_vec()),
            ]);
            store.commit(&[], &mutations).unwrap();
            assert!(oversized_key < oversized_value && oversized_value < orphan);
            let mut after = Vec::new();
            let mut after_orphans = Vec::new();
            sweep(&store, &mut after, 100, 10).unwrap();
            sweep_orphaned_observations(&store, &mut after_orphans, 100, 10).unwrap();
            assert!(store.get(&orphan).unwrap().is_none());
            assert!(store.get(&progress).unwrap().is_some());
            sweep(&store, &mut after, 110, 10).unwrap();
            sweep_orphaned_observations(&store, &mut after_orphans, 110, 10).unwrap();
            assert!(store.get(&progress).unwrap().is_none());
            assert_eq!(store.contains_key(&oversized_key).unwrap(), bad_key);
            assert_eq!(store.contains_key(&oversized_value).unwrap(), bad_value);
            if bad_value {
                assert!(matches!(
                    store.get_bounded(&oversized_value, MARKER_BYTES),
                    Err(durable_store::Error::DocumentFrameTooLarge)
                ));
            }
        }
    }

    #[test]
    fn expiry_is_persistent_and_fenced_to_the_observed_versions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("durable.db");
        let id = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        let progress = durable_progress_key(id, attempt);
        let publication = b"durable/progress-history/published".to_vec();
        let mut task = Task::new(
            id,
            TaskOwner::Conversation(Uuid::new_v4()),
            Checkpoint {
                phase: "fixture".into(),
                data: serde_json::Value::Null,
            },
            3,
        )
        .unwrap()
        .into_task_tool();
        let task_key = task_key(id);
        let store = Store::open(&path).unwrap();
        let put = |store: &Store, key: &[u8], value: Vec<u8>| {
            store
                .commit(
                    &[],
                    &[Mutation::Put {
                        key: key.to_vec(),
                        value,
                    }],
                )
                .unwrap();
        };
        put(&store, &task_key, serde_json::to_vec(&task).unwrap());
        put(&store, &progress, b"running output".to_vec());
        put(&store, &publication, b"published output".to_vec());
        let mut after = Vec::new();
        sweep(&store, &mut after, 0, 10).unwrap();
        assert!(store.get(&observation_key(&progress)).unwrap().is_none());
        task.start().unwrap();
        task.succeed(serde_json::Value::Null).unwrap();
        put(&store, &task_key, serde_json::to_vec(&task).unwrap());
        sweep(&store, &mut after, 100, 10).unwrap();
        drop(store);

        let store = Store::open(&path).unwrap();
        sweep(&store, &mut after, 109, 10).unwrap();
        assert!(store.get(&progress).unwrap().is_some());
        put(&store, &progress, b"newer output".to_vec());
        sweep(&store, &mut after, 110, 10).unwrap();
        assert!(store.get(&progress).unwrap().is_some());
        sweep(&store, &mut after, 120, 10).unwrap();
        assert!(store.get(&progress).unwrap().is_none());
        assert!(store.get(&observation_key(&progress)).unwrap().is_none());
        assert!(store.get(&task_key).unwrap().is_some());
        assert_eq!(
            store.get(&publication).unwrap().unwrap().value,
            b"published output"
        );
    }
}
