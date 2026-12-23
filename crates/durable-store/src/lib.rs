//! Atomic, versioned byte-key storage for durable runtimes.
//!
//! Both backends serialize checks and writes in one transaction. SQLite uses
//! WAL and FULL synchronization; memory storage is intentionally ephemeral.
//! Versions are unique within a database, including across delete/recreate.
//! A storage error during commit can leave its outcome unknown: reopen and read
//! the database before deciding whether to retry a non-idempotent operation.

pub mod controls;
mod document_lifecycle;
pub mod fork_snapshot_packing;
#[cfg(feature = "experimental-graph-revision")]
pub mod graph_revision;
pub mod owner;
mod shared_chunks;
pub mod transcript_packing;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::{
    fmt,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub value: Vec<u8>,
    pub version: u64,
}
pub type KeyedEntry = (Vec<u8>, Entry);
pub type MetadataPage = (Option<Entry>, Vec<KeyedEntry>);
pub type DocumentChange = (Vec<u8>, Option<Entry>);
pub type DocumentCommit = (u64, Vec<DocumentChange>);
pub type ScopedDocumentCommit = (u64, u64, Vec<DocumentChange>);
pub const MAX_SCOPED_DOCUMENT_FRAME_BYTES: usize = 8 * 1024 * 1024;
type BoundedHistoryRow = (Option<Vec<u8>>, Option<u64>, Option<u64>);
type BoundedChangeRow = (u64, Option<Vec<u8>>, Option<u64>, Option<u64>);
type ReadLimit = (std::rc::Rc<()>, Vec<Vec<u8>>, usize);

struct InlineProgressExpiry<'a> {
    key: &'a [u8],
    frame: &'a Entry,
    terminal_key: Vec<u8>,
    terminal: &'a Entry,
    replacement: Option<Vec<u8>>,
}

enum InlineProgressClass {
    Generation,
    Tool,
}

fn progress_checkpoint_finished(value: &[u8]) -> Result<bool, Error> {
    let state: serde_json::Value =
        serde_json::from_slice(value).map_err(|_| Error::InvalidSnapshot)?;
    Ok(matches!(
        state["state"].as_str(),
        Some("completed" | "aborted")
    ))
}

thread_local! {
    static READ_LIMITS: std::cell::RefCell<Vec<ReadLimit>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Synchronously limit individual values read from selected namespaces.
/// Nested scopes use the smallest applicable limit and are restored on drop.
pub struct BoundedReadScope(std::rc::Rc<()>);
impl BoundedReadScope {
    pub fn enter(prefixes: &[&[u8]], max_bytes: usize) -> Self {
        let token = std::rc::Rc::new(());
        READ_LIMITS.with(|limits| {
            limits.borrow_mut().push((
                token.clone(),
                prefixes.iter().map(|prefix| prefix.to_vec()).collect(),
                max_bytes,
            ))
        });
        Self(token)
    }
}
impl Drop for BoundedReadScope {
    fn drop(&mut self) {
        READ_LIMITS.with(|limits| {
            limits
                .borrow_mut()
                .retain(|(token, _, _)| !std::rc::Rc::ptr_eq(token, &self.0));
        });
    }
}
fn read_limit(key: &[u8]) -> Option<usize> {
    READ_LIMITS.with(|limits| {
        limits
            .borrow()
            .iter()
            .filter(|(_, prefixes, _)| prefixes.iter().any(|prefix| key.starts_with(prefix)))
            .map(|(_, _, limit)| *limit)
            .min()
    })
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Check {
    pub key: Vec<u8>,
    pub expected: Expected,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expected {
    Missing,
    /// Key remains absent and has not been put since this global version.
    MissingUnchangedSince(u64),
    /// The same absence history fence with a monotonic deadline.
    MissingUnchangedSinceBefore(u64, Instant),
    /// Key must remain absent and the monotonic deadline must not elapse.
    MissingBefore(Instant),
    /// No put under this byte prefix after the observed database put version.
    /// Pair this with checks on observed keys to fence deletion.
    PrefixUnchangedSince(u64),
    /// No insertion, update, or deletion under the tracked prefix since this mutation revision.
    #[cfg(test)]
    PrefixMutationsUnchangedSince(u64),
    /// Experimental scope-aware check, not enabled in production.
    #[cfg(any(test, feature = "experimental-graph-scope"))]
    GraphUnchangedSince {
        revision: u64,
        root: uuid::Uuid,
    },
    Version(u64),
    /// Version must match and the monotonic deadline must not have elapsed.
    VersionBefore(u64, Instant),
    /// Document key has no mutations after this history boundary.
    DocumentUnchangedSince(u64),
    /// The database-wide document revision is still exactly this boundary.
    DocumentRevision(u64),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug)]
pub enum Error {
    Conflict {
        key: Vec<u8>,
    },
    Storage(rusqlite::Error),
    /// The writer was unavailable before a transaction began.
    WriteLockBusy(rusqlite::Error),
    /// The guarded transaction was cancelled and rolled back before commit.
    CommitCancelled,
    LockPoisoned,
    VersionExhausted,
    InvalidSnapshot,
    IncompatibleGraphProtocol,
    MigrationOwnerUnavailable(String),
    DocumentFrameTooLarge,
    InvalidDocumentLifecycle,
}
impl Error {
    /// A callback panicked while SQLite was executing a guarded operation.
    pub fn is_callback_panic(&self) -> bool {
        matches!(self, Self::Storage(rusqlite::Error::UnwindingPanic))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict { key } => write!(f, "condition failed for key {key:?}"),
            Self::Storage(e) => write!(f, "storage error: {e}"),
            Self::WriteLockBusy(e) => write!(f, "writer lock unavailable before transaction: {e}"),
            Self::CommitCancelled => write!(f, "commit cancelled before persistence"),
            Self::LockPoisoned => write!(f, "store lock poisoned"),
            Self::VersionExhausted => write!(f, "store version exhausted"),
            Self::MigrationOwnerUnavailable(reason) => write!(
                f,
                "graph protocol migration requires exclusive ownership: {reason}"
            ),
            Self::IncompatibleGraphProtocol => write!(
                f,
                "durable graph protocol is incompatible with this runtime"
            ),
            Self::InvalidSnapshot => write!(
                f,
                "snapshot is newer than document history or lacks tracking evidence"
            ),
            Self::DocumentFrameTooLarge => write!(f, "document commit exceeds merged watch limits"),
            Self::InvalidDocumentLifecycle => {
                write!(
                    f,
                    "defined document and its policy must keep a consistent incarnation"
                )
            }
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(e) | Self::WriteLockBusy(e) => Some(e),
            _ => None,
        }
    }
}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Storage(e)
    }
}

/// Stages at which a guarded commit can roll back before persistence.
#[derive(Clone, Copy)]
pub enum CommitPhase {
    /// SQLite granted the writer lock. Store checks and mutations are pending.
    WriterLocked,
    /// The store completed its checks and applied the uncommitted mutations.
    BeforeCommit,
}

/// A synchronous check that runs inside the SQLite transaction.
pub type CommitValidator<'a> = dyn FnMut(CommitPhase) -> Result<(), Error> + 'a;

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

enum CommitValidation<'check, 'callback> {
    Cancellation(&'check dyn Fn() -> bool),
    TryCancellation(&'check dyn Fn() -> bool),
    Callback(&'check mut CommitValidator<'callback>),
}

/// Explicit acquisition of an exact document key in the same transaction as
/// ordinary checked mutations. This is not a key in the generic store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskDocumentAcquisition {
    pub document_key: Vec<u8>,
    pub owner: uuid::Uuid,
}

// The same persisted declarations are expanded in `pi-rs-durable::task`.
// Keep schema validation independent of the runtime crate and its executors.
#[allow(dead_code)]
mod task_record {
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    use uuid::Uuid;

    durable_task_schema::declare_signal_key!();
    durable_task_schema::declare_task_schema!(SignalKey);

    pub(super) fn terminal(value: &[u8], owner: &[u8]) -> Option<bool> {
        let task: Task = serde_json::from_slice(value).ok()?;
        if task.id.as_bytes().as_slice() != owner {
            return None;
        }
        Some(task.state.is_terminal_state())
    }

    pub(super) fn conversation(
        conn: &rusqlite::Connection,
        mut id: Uuid,
    ) -> rusqlite::Result<Option<Uuid>> {
        use rusqlite::OptionalExtension;

        let mut visited = std::collections::HashSet::new();
        while visited.insert(id) {
            let key = [b"durable/task/".as_slice(), id.as_bytes()].concat();
            let value: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT value FROM durable_store_entries WHERE key=?1",
                    [&key],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(task) = value
                .as_deref()
                .and_then(|value| serde_json::from_slice::<Task>(value).ok())
                .filter(|task| task.id == id)
            else {
                break;
            };
            match task.owner {
                TaskOwner::Conversation(conversation) => return Ok(Some(conversation)),
                TaskOwner::Task(parent) => id = parent,
            }
        }
        Ok(None)
    }

    pub(super) fn terminal_task_tool(value: &[u8], id: Uuid) -> bool {
        serde_json::from_slice::<Task>(value)
            .is_ok_and(|task| task.id == id && task.task_tool && task.state.is_terminal_state())
    }

    #[cfg(feature = "experimental-graph-revision")]
    pub(super) fn is_owned_reservation(
        before: &[u8],
        after: &[u8],
        id: Uuid,
        interrupted: Uuid,
    ) -> bool {
        let Ok(mut old) = serde_json::from_slice::<Task>(before) else {
            return false;
        };
        let Ok(new) = serde_json::from_slice::<Task>(after) else {
            return false;
        };
        if old.id != id
            || old.state != TaskState::Ready
            || !old.abort_requested
            || old.woken_interrupted_attempt != Some(interrupted)
            || old.restarts > 0 && old.restarts >= old.restart_limit
            || new.attempt_id.is_none_or(|id| id.is_nil())
        {
            return false;
        }
        old.state = TaskState::Running;
        old.attempt_id = new.attempt_id;
        old.retired_attempt_id = None;
        old == new
    }

    #[cfg(feature = "experimental-graph-revision")]
    pub(super) fn is_owned_child_reservation(before: &[u8], after: &[u8], id: Uuid) -> bool {
        let Ok(mut old) = serde_json::from_slice::<Task>(before) else {
            return false;
        };
        let Ok(new) = serde_json::from_slice::<Task>(after) else {
            return false;
        };
        if old.id != id
            || old.state != TaskState::Ready
            || !old.abort_requested
            || old.restarts > 0 && old.restarts >= old.restart_limit
            || new.attempt_id.is_none_or(|id| id.is_nil())
        {
            return false;
        }
        old.state = TaskState::Running;
        old.attempt_id = new.attempt_id;
        old.retired_attempt_id = None;
        old == new
    }

    #[cfg(feature = "experimental-graph-revision")]
    pub(super) fn is_owned_graph_root(value: &[u8], id: Uuid, interrupted: Uuid) -> bool {
        let Ok(task) = serde_json::from_slice::<Task>(value) else {
            return false;
        };
        !interrupted.is_nil()
            && task.id == id
            && task.state == TaskState::Ready
            && task.abort_requested
            && task.woken_interrupted_attempt == Some(interrupted)
    }
}

// A single direct owned-conversation child; this validates only the reservation,
// never selection, callback dispatch, or receipt authorization.
#[cfg(feature = "experimental-graph-revision")]
fn marked_owned_child_matches(marked: &serde_json::Value, current: &serde_json::Value) -> bool {
    [
        "id",
        "owner",
        "kind",
        "definition_version",
        "input",
        "checkpoint",
        "replay_safe",
        "background",
        "task_tool",
        "retain_task_children_on_success",
        "interrupted_dispatch_attempt",
        "woken_interrupted_attempt",
    ]
    .iter()
    .all(|field| marked.get(*field) == current.get(*field))
}

#[cfg(feature = "experimental-graph-revision")]
fn validate_owned_child_reservation(
    tx: &rusqlite::Transaction<'_>,
    mutations: &[Mutation],
) -> Result<(), Error> {
    const PREFIX: &[u8] = b"runtime/woken-owned-child-reservation/v1/";
    let Some((key, bytes)) = mutations.iter().find_map(|m| match m {
        Mutation::Put { key, value } if key.starts_with(PREFIX) => Some((key, value)),
        _ => None,
    }) else {
        return Err(Error::InvalidSnapshot);
    };
    let fail = || Error::Conflict { key: key.clone() };
    if mutations.len() != 2 {
        return Err(fail());
    }
    let suffix = std::str::from_utf8(&key[PREFIX.len()..]).map_err(|_| fail())?;
    let Some((root_text, child_text)) = suffix.split_once('/') else {
        return Err(fail());
    };
    let root = uuid::Uuid::parse_str(root_text).map_err(|_| fail())?;
    let child = uuid::Uuid::parse_str(child_text).map_err(|_| fail())?;
    if suffix != format!("{root}/{child}") || root == child {
        return Err(fail());
    }
    let marker: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| fail())?;
    if marker.as_object().is_none_or(|object| object.len() != 6)
        || marker["version"] != 1
        || marker["root"] != root.to_string()
        || marker["child"] != child.to_string()
    {
        return Err(fail());
    }
    let child_key = [b"durable/task/".as_slice(), child.as_bytes()].concat();
    let after = mutations
        .iter()
        .find_map(|m| match m {
            Mutation::Put { key, value } if key == &child_key => Some(value),
            _ => None,
        })
        .ok_or_else(fail)?;
    let (before, child_version): (Vec<u8>, u64) = tx
        .query_row(
            "SELECT value,version FROM durable_store_entries WHERE key=?1",
            [&child_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(fail)?;
    let current: serde_json::Value = serde_json::from_slice(&before).map_err(|_| fail())?;
    if current["background"] == true
        || marker["ready_version"].as_u64() != Some(child_version)
        || marker["running"]
            != serde_json::from_slice::<serde_json::Value>(after).map_err(|_| fail())?
        || !task_record::is_owned_child_reservation(&before, after, child)
    {
        return Err(fail());
    }
    let conversation = current["owner"]["Conversation"]
        .as_str()
        .and_then(|v| uuid::Uuid::parse_str(v).ok())
        .ok_or_else(fail)?;
    let graph_key = format!("runtime/woken-owned-graph/v1/{root}").into_bytes();
    let (graph_bytes, graph_version): (Vec<u8>, u64) = tx
        .query_row(
            "SELECT value,version FROM durable_store_entries WHERE key=?1",
            [&graph_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(fail)?;
    let graph: serde_json::Value = serde_json::from_slice(&graph_bytes).map_err(|_| fail())?;
    if graph["version"] != 1
        || graph["root"] != root.to_string()
        || marker["graph_version"].as_u64() != Some(graph_version)
    {
        return Err(fail());
    }
    let root_key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
    let (root_bytes, root_version): (Vec<u8>, u64) = tx
        .query_row(
            "SELECT value,version FROM durable_store_entries WHERE key=?1",
            [&root_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(fail)?;
    let root_task: serde_json::Value = serde_json::from_slice(&root_bytes).map_err(|_| fail())?;
    let interrupted = graph["interrupted_attempt"]
        .as_str()
        .and_then(|v| uuid::Uuid::parse_str(v).ok())
        .ok_or_else(fail)?;
    let same_commit: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_commit_versions a JOIN durable_commit_versions b ON a.sequence=b.sequence WHERE a.key=?1 AND a.version=?2 AND b.key=?3 AND b.version=?4)", rusqlite::params![&root_key,root_version,&graph_key,graph_version], |r| r.get(0))?;
    if !same_commit || !task_record::is_owned_graph_root(&root_bytes, root, interrupted) {
        return Err(fail());
    }
    let marked = graph["tasks"]
        .as_array()
        .and_then(|tasks| {
            let mut matches = tasks.iter().filter(|task| task["id"] == child.to_string());
            let task = matches.next()?;
            matches.next().is_none().then_some(task)
        })
        .ok_or_else(fail)?;
    if !marked_owned_child_matches(marked, &current) {
        return Err(fail());
    }
    let new_attempt = &marker["running"]["attempt_id"];
    for previous in [
        &current["attempt_id"],
        &current["retired_attempt_id"],
        &marked["attempt_id"],
        &marked["retired_attempt_id"],
        &marked["interrupted_dispatch_attempt"],
        &marked["woken_interrupted_attempt"],
    ] {
        if !previous.is_null() && previous == new_attempt {
            return Err(fail());
        }
    }
    let edge = graph["edges"]
        .as_array()
        .and_then(|edges| {
            let mut matches = edges
                .iter()
                .filter(|edge| edge["edge"]["child"] == conversation.to_string());
            let edge = matches.next()?;
            matches.next().is_none().then_some(edge)
        })
        .ok_or_else(fail)?;
    if edge["edge"]["task"] != root.to_string()
        || edge["edge"]["mode"] != "Foreground"
        || edge["edge"]["task_owner"] != root_task["owner"]
    {
        return Err(fail());
    }
    let edge_key = [
        b"durable/conversation-owner/".as_slice(),
        conversation.as_bytes(),
    ]
    .concat();
    let (edge_bytes, edge_version): (Vec<u8>, u64) = tx
        .query_row(
            "SELECT value,version FROM durable_store_entries WHERE key=?1",
            [&edge_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(fail)?;
    if edge["edge_version"].as_u64() != Some(edge_version)
        || edge["edge"]
            != serde_json::from_slice::<serde_json::Value>(&edge_bytes).map_err(|_| fail())?
    {
        return Err(fail());
    }
    let marker_exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?1)",
        [key],
        |r| r.get(0),
    )?;
    if marker_exists {
        return Err(fail());
    }
    let boundary = graph["structure"]["boundary"].as_u64().ok_or_else(fail)?;
    let (current_version, legacy): (u64,u64) = tx.query_row("SELECT s.version,c.legacy_version FROM durable_store_meta s JOIN durable_commit_meta c ON s.id=c.id WHERE s.id=1", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
    if boundary < legacy || boundary > current_version {
        return Err(fail());
    }
    for (revision_key, field) in [
        (
            graph_revision::task_structure_revision(root),
            "root_revision",
        ),
        (
            graph_revision::global_structure_revision(),
            "global_revision",
        ),
    ] {
        let expected = &graph["structure"][field];
        let version: Option<u64> = tx
            .query_row(
                "SELECT version FROM durable_store_entries WHERE key=?1",
                [&revision_key],
                |r| r.get(0),
            )
            .optional()?;
        if expected.as_u64() != version || (!expected.is_null() && expected.as_u64().is_none()) {
            return Err(fail());
        }
        if version.is_none() {
            let changed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_commit_versions WHERE key=?1 AND version>?2)",
                rusqlite::params![&revision_key, boundary],
                |r| r.get(0),
            )?;
            if changed {
                return Err(fail());
            }
        }
    }
    Ok(())
}

// Protocol v4 validates the entire reservation write set under the SQLite
// write lock and prevents older writers from bypassing this validation.
#[cfg(feature = "experimental-graph-revision")]
fn validate_owned_reservation(
    tx: &rusqlite::Transaction<'_>,
    mutations: &[Mutation],
) -> Result<(), Error> {
    const PREFIX: &[u8] = b"runtime/woken-owned-reservation/v1/";
    const CHILD_PREFIX: &[u8] = b"runtime/woken-owned-child-reservation/";
    if let Some(key) = mutations.iter().find_map(|mutation| match mutation {
        Mutation::Put { key, .. } | Mutation::Delete { key } if key.starts_with(CHILD_PREFIX) => {
            Some(key)
        }
        _ => None,
    }) {
        let _ = key;
        return validate_owned_child_reservation(tx, mutations);
    }
    let markers: Vec<_> = mutations
        .iter()
        .filter_map(|m| match m {
            Mutation::Put { key, value } if key.starts_with(PREFIX) => Some((key, value)),
            Mutation::Delete { key } if key.starts_with(PREFIX) => Some((key, key)),
            _ => None,
        })
        .collect();
    if markers.is_empty() {
        return Ok(());
    }
    let fail = || Error::Conflict {
        key: markers[0].0.clone(),
    };
    if markers.len() != 1 || mutations.len() != 2 {
        return Err(fail());
    }
    let (marker_key, marker_bytes) = markers[0];
    let id = std::str::from_utf8(&marker_key[PREFIX.len()..])
        .ok()
        .and_then(|s| uuid::Uuid::parse_str(s).ok())
        .ok_or_else(fail)?;
    if marker_key != format!("runtime/woken-owned-reservation/v1/{id}").as_bytes() {
        return Err(fail());
    }
    let marker: serde_json::Value = serde_json::from_slice(marker_bytes).map_err(|_| fail())?;
    if marker.as_object().is_none_or(|v| v.len() != 4) || marker["version"] != 1 {
        return Err(fail());
    }
    let task_key = [b"durable/task/".as_slice(), id.as_bytes()].concat();
    let after = mutations
        .iter()
        .find_map(|m| match m {
            Mutation::Put { key, value } if key == &task_key => Some(value),
            _ => None,
        })
        .ok_or_else(fail)?;
    let (before, ready_version): (Vec<u8>, u64) = tx
        .query_row(
            "SELECT value,version FROM durable_store_entries WHERE key=?1",
            [&task_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(fail)?;
    let graph_key = format!("runtime/woken-owned-graph/v1/{id}").into_bytes();
    let (graph_bytes, graph_version): (Vec<u8>, u64) = tx
        .query_row(
            "SELECT value,version FROM durable_store_entries WHERE key=?1",
            [&graph_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(fail)?;
    let graph: serde_json::Value = serde_json::from_slice(&graph_bytes).map_err(|_| fail())?;
    let same_commit: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_commit_versions a JOIN durable_commit_versions b ON a.sequence=b.sequence WHERE a.key=?1 AND a.version=?2 AND b.key=?3 AND b.version=?4)", rusqlite::params![&task_key, ready_version, &graph_key, graph_version], |r| r.get(0))?;
    let interrupted = graph["interrupted_attempt"]
        .as_str()
        .and_then(|v| uuid::Uuid::parse_str(v).ok())
        .ok_or_else(fail)?;
    if !same_commit
        || graph["version"] != 1
        || graph["root"] != id.to_string()
        || marker["graph_version"].as_u64() != Some(graph_version)
        || marker["ready_version"].as_u64() != Some(ready_version)
        || marker["running"]
            != serde_json::from_slice::<serde_json::Value>(after).map_err(|_| fail())?
        || !task_record::is_owned_reservation(&before, after, id, interrupted)
    {
        return Err(fail());
    }
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?1)",
        [marker_key],
        |r| r.get(0),
    )?;
    if exists {
        return Err(fail());
    }
    let boundary = graph["structure"]["boundary"].as_u64().ok_or_else(fail)?;
    let current: u64 = tx.query_row(
        "SELECT version FROM durable_store_meta WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    let legacy: u64 = tx.query_row(
        "SELECT legacy_version FROM durable_commit_meta WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if boundary < legacy || boundary > current {
        return Err(fail());
    }
    for (key, field) in [
        (graph_revision::task_structure_revision(id), "root_revision"),
        (
            graph_revision::global_structure_revision(),
            "global_revision",
        ),
    ] {
        let expected = &graph["structure"][field];
        let version: Option<u64> = tx
            .query_row(
                "SELECT version FROM durable_store_entries WHERE key=?1",
                [&key],
                |r| r.get(0),
            )
            .optional()?;
        if expected.as_u64() != version || (!expected.is_null() && expected.as_u64().is_none()) {
            return Err(fail());
        }
        if version.is_none() {
            let changed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_commit_versions WHERE key=?1 AND version>?2)",
                rusqlite::params![&key, boundary],
                |r| r.get(0),
            )?;
            if changed {
                return Err(fail());
            }
        }
    }
    Ok(())
}

#[cfg(all(test, feature = "experimental-graph-revision"))]
mod owned_reservation_validation_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn child_checkpoint_cannot_be_substituted() {
        let marked = json!({"id":"child","checkpoint":{"phase":"parked","data":{"nonce":1}}});
        let mut changed = marked.clone();
        changed["checkpoint"]["data"]["nonce"] = json!(2);
        assert!(marked_owned_child_matches(&marked, &marked));
        assert!(!marked_owned_child_matches(&marked, &changed));
    }

    #[test]
    fn direct_owned_child_reservation_checks_graph_and_entire_write_set() {
        let store = Store::memory().unwrap();
        let root = uuid::Uuid::from_u128(10);
        let child = uuid::Uuid::from_u128(11);
        let outer = uuid::Uuid::from_u128(12);
        let conversation = uuid::Uuid::from_u128(13);
        let interrupted = uuid::Uuid::from_u128(14);
        let root_key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
        let child_key = [b"durable/task/".as_slice(), child.as_bytes()].concat();
        let edge_key = [
            b"durable/conversation-owner/".as_slice(),
            conversation.as_bytes(),
        ]
        .concat();
        let graph_key = format!("runtime/woken-owned-graph/v1/{root}").into_bytes();
        let marker_key =
            format!("runtime/woken-owned-child-reservation/v1/{root}/{child}").into_bytes();
        let mut root_task = json!({"id":root,"owner":{"Conversation":outer},"checkpoint":{"phase":"wait","data":null},"state":"Running","restarts":0,"restart_limit":4,"abort_requested":false,"woken_interrupted_attempt":interrupted});
        let mut child_task = json!({"id":child,"owner":{"Conversation":conversation},"checkpoint":{"phase":"parked","data":null},"state":"Ready","restarts":0,"restart_limit":4,"abort_requested":true,"kind":"unsafe-child","replay_safe":false,"retired_attempt_id":uuid::Uuid::from_u128(15)});
        let edge = json!({"task":root,"task_owner":{"Conversation":outer},"child":conversation,"mode":"Foreground"});
        store
            .commit(
                &[],
                &[
                    Mutation::Put {
                        key: root_key.clone(),
                        value: serde_json::to_vec(&root_task).unwrap(),
                    },
                    Mutation::Put {
                        key: child_key.clone(),
                        value: serde_json::to_vec(&child_task).unwrap(),
                    },
                    Mutation::Put {
                        key: edge_key.clone(),
                        value: serde_json::to_vec(&edge).unwrap(),
                    },
                ],
            )
            .unwrap();
        let root_before = store.get(&root_key).unwrap().unwrap();
        let mut child_before = store.get(&child_key).unwrap().unwrap();
        let edge_version = store.get(&edge_key).unwrap().unwrap().version;
        let root_revision = store
            .get(&graph_revision::task_structure_revision(root))
            .unwrap()
            .map(|entry| entry.version);
        let global_revision = store
            .get(&graph_revision::global_structure_revision())
            .unwrap()
            .map(|entry| entry.version);
        let boundary = store.put_version().unwrap();
        let graph = json!({"version":1,"root":root,"interrupted_attempt":interrupted,"tasks":[root_task,child_task],"edges":[{"edge":edge,"edge_version":edge_version}],"structure":{"boundary":boundary,"root_revision":root_revision,"global_revision":global_revision}});
        root_task["state"] = json!("Ready");
        root_task["abort_requested"] = json!(true);
        store
            .commit(
                &[Check {
                    key: root_key.clone(),
                    expected: Expected::Version(root_before.version),
                }],
                &[
                    Mutation::Put {
                        key: root_key,
                        value: serde_json::to_vec(&root_task).unwrap(),
                    },
                    Mutation::Put {
                        key: graph_key.clone(),
                        value: serde_json::to_vec(&graph).unwrap(),
                    },
                ],
            )
            .unwrap();
        let graph_version = store.get(&graph_key).unwrap().unwrap().version;
        let mut changed_checkpoint = child_task.clone();
        changed_checkpoint["checkpoint"]["data"] = json!({"substituted":true});
        store
            .commit(
                &[Check {
                    key: child_key.clone(),
                    expected: Expected::Version(child_before.version),
                }],
                &[Mutation::Put {
                    key: child_key.clone(),
                    value: serde_json::to_vec(&changed_checkpoint).unwrap(),
                }],
            )
            .unwrap();
        let changed_entry = store.get(&child_key).unwrap().unwrap();
        let mut bad_running = changed_checkpoint;
        bad_running["state"] = json!("Running");
        bad_running["attempt_id"] = json!(uuid::Uuid::from_u128(16));
        bad_running
            .as_object_mut()
            .unwrap()
            .remove("retired_attempt_id");
        let bad_marker = json!({"version":1,"root":root,"child":child,"graph_version":graph_version,"ready_version":changed_entry.version,"running":bad_running});
        assert!(matches!(
            store.commit(
                &[],
                &[
                    Mutation::Put {
                        key: child_key.clone(),
                        value: serde_json::to_vec(&bad_running).unwrap()
                    },
                    Mutation::Put {
                        key: marker_key.clone(),
                        value: serde_json::to_vec(&bad_marker).unwrap()
                    },
                ]
            ),
            Err(Error::Conflict { .. })
        ));
        assert!(store.get(&marker_key).unwrap().is_none());
        store
            .commit(
                &[Check {
                    key: child_key.clone(),
                    expected: Expected::Version(changed_entry.version),
                }],
                &[Mutation::Put {
                    key: child_key.clone(),
                    value: serde_json::to_vec(&child_task).unwrap(),
                }],
            )
            .unwrap();
        child_before = store.get(&child_key).unwrap().unwrap();
        child_task["state"] = json!("Running");
        child_task["attempt_id"] = json!(uuid::Uuid::from_u128(16));
        child_task
            .as_object_mut()
            .unwrap()
            .remove("retired_attempt_id");
        let marker = json!({"version":1,"root":root,"child":child,"graph_version":graph_version,"ready_version":child_before.version,"running":child_task});
        let mut writes = vec![
            Mutation::Put {
                key: child_key.clone(),
                value: serde_json::to_vec(&child_task).unwrap(),
            },
            Mutation::Put {
                key: marker_key,
                value: serde_json::to_vec(&marker).unwrap(),
            },
        ];
        let mut connection = store.connection.lock().unwrap();
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        assert!(validate_owned_child_reservation(&tx, &writes).is_ok());
        let mut reused = child_task.clone();
        reused["attempt_id"] = json!(uuid::Uuid::from_u128(15));
        let mut reused_marker = marker.clone();
        reused_marker["running"] = reused.clone();
        let reused_key = match &writes[1] {
            Mutation::Put { key, .. } => key.clone(),
            _ => unreachable!(),
        };
        writes[0] = Mutation::Put {
            key: child_key.clone(),
            value: serde_json::to_vec(&reused).unwrap(),
        };
        writes[1] = Mutation::Put {
            key: reused_key.clone(),
            value: serde_json::to_vec(&reused_marker).unwrap(),
        };
        assert!(validate_owned_child_reservation(&tx, &writes).is_err());
        writes[1] = Mutation::Put {
            key: reused_key,
            value: serde_json::to_vec(&marker).unwrap(),
        };
        let mut altered = child_task.clone();
        altered["abort_requested"] = json!(false);
        writes[0] = Mutation::Put {
            key: child_key.clone(),
            value: serde_json::to_vec(&altered).unwrap(),
        };
        assert!(validate_owned_child_reservation(&tx, &writes).is_err());
        let mut forged_marker = marker.clone();
        forged_marker["running"] = altered;
        let marker_key = match &writes[1] {
            Mutation::Put { key, .. } => key.clone(),
            _ => unreachable!(),
        };
        writes[1] = Mutation::Put {
            key: marker_key.clone(),
            value: serde_json::to_vec(&forged_marker).unwrap(),
        };
        assert!(validate_owned_child_reservation(&tx, &writes).is_err());
        writes[1] = Mutation::Put {
            key: marker_key,
            value: serde_json::to_vec(&marker).unwrap(),
        };
        writes[0] = Mutation::Put {
            key: child_key,
            value: serde_json::to_vec(&child_task).unwrap(),
        };
        writes.push(Mutation::Delete {
            key: edge_key.clone(),
        });
        assert!(validate_owned_child_reservation(&tx, &writes).is_err());
        writes.pop();
        drop(tx);
        drop(connection);
        let mut forged = writes.clone();
        let forged_key = match &forged[0] {
            Mutation::Put { key, .. } => key.clone(),
            _ => unreachable!(),
        };
        let forged_marker_key = match &forged[1] {
            Mutation::Put { key, .. } => key.clone(),
            _ => unreachable!(),
        };
        forged[0] = Mutation::Put {
            key: forged_key.clone(),
            value: serde_json::to_vec(&forged_marker["running"]).unwrap(),
        };
        forged[1] = Mutation::Put {
            key: forged_marker_key.clone(),
            value: serde_json::to_vec(&forged_marker).unwrap(),
        };
        assert!(matches!(
            store.commit(&[], &forged),
            Err(Error::Conflict { .. })
        ));
        assert!(store.get(&forged_marker_key).unwrap().is_none());
        assert_eq!(
            store.get(&forged_key).unwrap().unwrap().version,
            child_before.version
        );
        let edge_entry = store.get(&edge_key).unwrap().unwrap();
        store
            .commit(
                &[Check {
                    key: edge_key.clone(),
                    expected: Expected::Version(edge_entry.version),
                }],
                &[Mutation::Put {
                    key: edge_key,
                    value: edge_entry.value,
                }],
            )
            .unwrap();
        let mut connection = store.connection.lock().unwrap();
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        assert!(validate_owned_child_reservation(&tx, &writes).is_err());
    }

    #[test]
    fn reservation_rejects_wrong_task_and_mixed_graph_mutation() {
        let store = Store::memory().unwrap();
        assert!(matches!(
            store.commit(
                &[],
                &[Mutation::Put {
                    key: b"runtime/woken-owned-child-reservation/v1/forged".to_vec(),
                    value: b"forged".to_vec(),
                }]
            ),
            Err(Error::Conflict { .. })
        ));
        let id = uuid::Uuid::from_u128(1);
        let interrupted = uuid::Uuid::from_u128(2);
        let task_key = [b"durable/task/".as_slice(), id.as_bytes()].concat();
        let graph_key = format!("runtime/woken-owned-graph/v1/{id}").into_bytes();
        let marker_key = format!("runtime/woken-owned-reservation/v1/{id}").into_bytes();
        let mut task = json!({"id": id, "owner": {"Conversation": uuid::Uuid::from_u128(3)}, "checkpoint": {"phase":"wait", "data":null}, "state":"Running", "restarts":0, "restart_limit":4, "abort_requested":false, "woken_interrupted_attempt":interrupted});
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: task_key.clone(),
                    value: serde_json::to_vec(&task).unwrap(),
                }],
            )
            .unwrap();
        let task_entry = store.get(&task_key).unwrap().unwrap();
        let root_revision = store
            .get(&graph_revision::task_structure_revision(id))
            .unwrap()
            .map(|e| e.version);
        let global_revision = store
            .get(&graph_revision::global_structure_revision())
            .unwrap()
            .map(|e| e.version);
        let boundary = store.put_version().unwrap();
        let graph = json!({"version":1, "root":id, "interrupted_attempt":interrupted, "structure":{"boundary":boundary,"root_revision":root_revision,"global_revision":global_revision}});
        task["state"] = json!("Ready");
        task["abort_requested"] = json!(true);
        store
            .commit(
                &[Check {
                    key: task_key.clone(),
                    expected: Expected::Version(task_entry.version),
                }],
                &[
                    Mutation::Put {
                        key: task_key.clone(),
                        value: serde_json::to_vec(&task).unwrap(),
                    },
                    Mutation::Put {
                        key: graph_key.clone(),
                        value: serde_json::to_vec(&graph).unwrap(),
                    },
                ],
            )
            .unwrap();
        let ready_version = store.get(&task_key).unwrap().unwrap().version;
        let graph_version = store.get(&graph_key).unwrap().unwrap().version;
        task["state"] = json!("Running");
        task["attempt_id"] = json!(uuid::Uuid::from_u128(4));
        let marker = json!({"version":1,"graph_version":graph_version,"ready_version":ready_version,"running":task});
        let mut writes = vec![
            Mutation::Put {
                key: task_key.clone(),
                value: serde_json::to_vec(&task).unwrap(),
            },
            Mutation::Put {
                key: marker_key,
                value: serde_json::to_vec(&marker).unwrap(),
            },
        ];
        let mut connection = store.connection.lock().unwrap();
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        assert!(validate_owned_reservation(&tx, &writes).is_ok());
        let mut bad = task.clone();
        bad["abort_requested"] = json!(false);
        writes[0] = Mutation::Put {
            key: task_key.clone(),
            value: serde_json::to_vec(&bad).unwrap(),
        };
        assert!(validate_owned_reservation(&tx, &writes).is_err());
        let mut forged_marker = marker.clone();
        forged_marker["running"] = bad;
        let marker_key = match &writes[1] {
            Mutation::Put { key, .. } => key.clone(),
            _ => unreachable!(),
        };
        writes[1] = Mutation::Put {
            key: marker_key.clone(),
            value: serde_json::to_vec(&forged_marker).unwrap(),
        };
        assert!(validate_owned_reservation(&tx, &writes).is_err());
        writes[0] = Mutation::Put {
            key: task_key.clone(),
            value: serde_json::to_vec(&task).unwrap(),
        };
        writes[1] = Mutation::Put {
            key: marker_key,
            value: serde_json::to_vec(&marker).unwrap(),
        };
        writes.push(Mutation::Delete {
            key: b"durable/task/other".to_vec(),
        });
        assert!(validate_owned_reservation(&tx, &writes).is_err());
        writes.pop();
        drop(tx);
        drop(connection);
        let mut mixed = writes.clone();
        mixed.push(Mutation::Delete {
            key: b"durable/task/other".to_vec(),
        });
        assert!(matches!(
            store.commit(&[], &mixed),
            Err(Error::Conflict { .. })
        ));
        assert_eq!(
            store.get(&task_key).unwrap().unwrap().version,
            ready_version
        );
        let mut forged = writes.clone();
        forged[0] = Mutation::Put {
            key: task_key.clone(),
            value: serde_json::to_vec(&forged_marker["running"]).unwrap(),
        };
        let marker_key = match &forged[1] {
            Mutation::Put { key, .. } => key.clone(),
            _ => unreachable!(),
        };
        forged[1] = Mutation::Put {
            key: marker_key.clone(),
            value: serde_json::to_vec(&forged_marker).unwrap(),
        };
        assert!(matches!(
            store.commit(&[], &forged),
            Err(Error::Conflict { .. })
        ));
        assert!(store.get(&marker_key).unwrap().is_none());
        assert_eq!(
            store.get(&task_key).unwrap().unwrap().version,
            ready_version
        );
        let child = uuid::Uuid::from_u128(5);
        let child_key = [b"durable/task/".as_slice(), child.as_bytes()].concat();
        let child_value = json!({"id":child,"owner":{"Task":id},"checkpoint":{"phase":"initial","data":null},"state":"Ready","restarts":0,"restart_limit":4});
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: child_key.clone(),
                    value: serde_json::to_vec(&child_value).unwrap(),
                }],
            )
            .unwrap();
        let child_entry = store.get(&child_key).unwrap().unwrap();
        store
            .commit(
                &[Check {
                    key: child_key.clone(),
                    expected: Expected::Version(child_entry.version),
                }],
                &[Mutation::Delete { key: child_key }],
            )
            .unwrap();
        let mut connection = store.connection.lock().unwrap();
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        assert!(validate_owned_reservation(&tx, &writes).is_err());
    }
}

struct OwnedWriter {
    connection: Mutex<Connection>,
    #[cfg(feature = "experimental-graph-revision")]
    graph_protocol_active: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

/// A thread-safe store. Connections opening the same database coordinate
/// through SQLite's write lock.
pub struct Store {
    connection: Mutex<Connection>,
    writer: Option<OwnedWriter>,
    #[cfg(feature = "experimental-graph-revision")]
    graph_protocol_active: std::sync::Arc<std::sync::atomic::AtomicBool>,
    commits: tokio::sync::watch::Sender<u64>,
}

/// Coalesced commit notifications from one Store instance.
pub struct CommitUpdates {
    receiver: tokio::sync::watch::Receiver<u64>,
}
impl CommitUpdates {
    /// Return the latest observed commit sequence and mark it observed.
    pub fn current(&mut self) -> u64 {
        *self.receiver.borrow_and_update()
    }

    /// Wait for a later local commit. Intermediate commits can coalesce.
    pub async fn changed(&mut self) -> Result<u64, tokio::sync::watch::error::RecvError> {
        self.receiver.changed().await?;
        Ok(self.current())
    }
}
#[cfg(feature = "experimental-graph-revision")]
fn validate_graph_protocol_guard(conn: &Connection, version: i64) -> Result<(), Error> {
    let guard_name = match version {
        1 => "pi_graph_protocol() != 1",
        2 => "pi_graph_protocol_v2() != 1",
        3 => "pi_graph_protocol_v3() != 1",
        4 => "pi_graph_protocol_v4() != 1",
        _ => return Err(Error::IncompatibleGraphProtocol),
    };
    for (name, action) in [
        ("durable_graph_protocol_insert", "INSERT"),
        ("durable_graph_protocol_update", "UPDATE"),
        ("durable_graph_protocol_delete", "DELETE"),
    ] {
        let sql: Option<String> = conn.query_row("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1 AND tbl_name='durable_store_entries'", [name], |row| row.get(0)).optional()?;
        let expected = format!("BEFORE {action} ON durable_store_entries");
        if !sql.as_deref().is_some_and(|sql| {
            sql.contains(&expected)
                && sql.contains(guard_name)
                && sql.contains("RAISE(ABORT, 'graph protocol required')")
        }) {
            return Err(Error::IncompatibleGraphProtocol);
        }
    }
    Ok(())
}

/// A read-only view bound to a single SQLite transaction. Methods cannot
/// mutate the database or expose the underlying connection.
pub struct ReadSnapshot<'a> {
    conn: &'a Connection,
}

impl ReadSnapshot<'_> {
    /// Read an entry and the commit of its version from this snapshot. A
    /// missing sequence means the entry predates commit tracking.
    pub fn get_with_commit(&self, key: &[u8]) -> Result<Option<(Entry, Option<u64>)>, Error> {
        let entry = self
            .conn
            .query_row(
                "SELECT e.value,e.version,c.sequence FROM durable_store_entries e
                 LEFT JOIN durable_commit_versions c ON c.key=e.key AND c.version=e.version
                 WHERE e.key=?1",
                [key],
                |row| {
                    Ok((
                        Entry {
                            value: row.get(0)?,
                            version: row.get(1)?,
                        },
                        row.get(2)?,
                    ))
                },
            )
            .optional()?;
        entry
            .map(|(entry, commit)| {
                Ok((
                    fork_snapshot_packing::unpack_entry(self.conn, key, entry, None)?,
                    commit,
                ))
            })
            .transpose()
    }

    /// Return the database put version from this same read snapshot.
    pub fn put_version(&self) -> Result<u64, Error> {
        Ok(self.conn.query_row(
            "SELECT version FROM durable_store_meta WHERE id=1",
            [],
            |row| row.get(0),
        )?)
    }

    /// Read only the version for a fixed key from this snapshot.
    pub fn key_version(&self, key: &[u8]) -> Result<Option<u64>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT version FROM durable_store_entries WHERE key=?1",
                [key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Read a fixed key, checking the value length before allocation.
    pub fn get_bounded(&self, key: &[u8], max_bytes: usize) -> Result<Option<Entry>, Error> {
        let cap = i64::try_from(max_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let row: Option<(Option<Vec<u8>>, u64)> = self.conn.query_row(
            "SELECT CASE WHEN length(value)<=?2 THEN value END,version FROM durable_store_entries WHERE key=?1",
            params![key, cap], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        row.map(|(value, version)| {
            let value = value.ok_or(Error::InvalidSnapshot)?;
            fork_snapshot_packing::unpack_entry(
                self.conn,
                key,
                Entry { value, version },
                Some(max_bytes),
            )
        })
        .transpose()
    }

    /// Visit bounded values from each prefix in the same snapshot.
    pub fn visit_prefixes_bounded<E>(
        &self,
        prefixes: &[(&[u8], usize, usize)],
        mut visit: impl FnMut(Vec<u8>, Entry) -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<Error>,
    {
        for &(prefix, max_key_bytes, max_value_bytes) in prefixes {
            if prefix.is_empty() || max_key_bytes < prefix.len() || max_value_bytes == 0 {
                return Err(Error::InvalidSnapshot.into());
            }
            let key_cap =
                i64::try_from(max_key_bytes).map_err(|_| E::from(Error::InvalidSnapshot))?;
            let value_cap =
                i64::try_from(max_value_bytes).map_err(|_| E::from(Error::InvalidSnapshot))?;
            let end = prefix_end(prefix);
            let sql = if end.is_some() {
                "SELECT CASE WHEN length(key)<=?3 THEN key END, CASE WHEN length(value)<=?4 THEN value END, version FROM durable_store_entries WHERE key>=?1 AND key<?2 ORDER BY key"
            } else {
                "SELECT CASE WHEN length(key)<=?3 THEN key END, CASE WHEN length(value)<=?4 THEN value END, version FROM durable_store_entries WHERE key>=?1 AND ?2 IS NULL ORDER BY key"
            };
            let mut stmt = self
                .conn
                .prepare(sql)
                .map_err(|e| E::from(Error::from(e)))?;
            let mut rows = stmt
                .query(params![prefix, end, key_cap, value_cap])
                .map_err(|e| E::from(Error::from(e)))?;
            while let Some(row) = rows.next().map_err(|e| E::from(Error::from(e)))? {
                let key = row
                    .get::<_, Option<Vec<u8>>>(0)
                    .map_err(|e| E::from(Error::from(e)))?
                    .ok_or_else(|| E::from(Error::InvalidSnapshot))?;
                let value = row
                    .get::<_, Option<Vec<u8>>>(1)
                    .map_err(|e| E::from(Error::from(e)))?
                    .ok_or_else(|| E::from(Error::InvalidSnapshot))?;
                let version = row.get(2).map_err(|e| E::from(Error::from(e)))?;
                let entry = shared_chunks::restore(
                    self.conn,
                    &key,
                    Entry { value, version },
                    Some(max_value_bytes),
                )?;
                visit(key, entry)?;
            }
        }
        Ok(())
    }

    /// Return `None` without invoking the callback when put history has a gap.
    /// This detects puts, not deletes. Caller must check previously live keys.
    /// Stage callback results until the enclosing snapshot succeeds. A boundary
    /// must come from a fully validated earlier snapshot. Writes bypassing the
    /// Store version protocol are outside this check's guarantees.
    pub fn visit_current_prefix_puts_bounded<E>(
        &self,
        prefix: &[u8],
        boundary: u64,
        max_key_bytes: usize,
        max_value_bytes: usize,
        mut visit: impl FnMut(Vec<u8>, Entry) -> Result<(), E>,
    ) -> Result<Option<u64>, E>
    where
        E: From<Error>,
    {
        if prefix.is_empty() || max_key_bytes < prefix.len() || max_value_bytes == 0 {
            return Err(Error::InvalidSnapshot.into());
        }
        let key_cap = i64::try_from(max_key_bytes).map_err(|_| E::from(Error::InvalidSnapshot))?;
        let value_cap =
            i64::try_from(max_value_bytes).map_err(|_| E::from(Error::InvalidSnapshot))?;
        let (current, legacy): (u64, u64) = self.conn.query_row(
            "SELECT s.version,c.legacy_version FROM durable_store_meta s CROSS JOIN durable_commit_meta c WHERE s.id=1 AND c.id=1", [], |r| Ok((r.get(0)?, r.get(1)?))
        ).map_err(|e| E::from(Error::from(e)))?;
        if boundary > current || boundary < legacy {
            return Ok(None);
        }
        let count: u64 = self.conn.query_row(
            "SELECT count(DISTINCT version) FROM durable_commit_versions INDEXED BY durable_commit_versions_by_version WHERE version>?1 AND version<=?2",
            params![boundary, current], |r| r.get(0),
        ).map_err(|e| E::from(Error::from(e)))?;
        if count != current - boundary {
            return Ok(None);
        }
        let end = prefix_end(prefix);
        {
            let sql = "SELECT CASE WHEN length(e.key)<=?5 THEN e.key END, CASE WHEN length(e.value)<=?6 THEN e.value END, e.version FROM durable_commit_versions v INDEXED BY durable_commit_versions_by_version JOIN durable_store_entries e ON e.key=v.key AND e.version=v.version WHERE v.version>?1 AND v.version<=?2 AND v.key>=?3 AND (?4 IS NULL OR v.key<?4) ORDER BY v.version";
            let mut stmt = self
                .conn
                .prepare(sql)
                .map_err(|e| E::from(Error::from(e)))?;
            let mut rows = stmt
                .query(params![boundary, current, prefix, end, key_cap, value_cap])
                .map_err(|e| E::from(Error::from(e)))?;
            while let Some(row) = rows.next().map_err(|e| E::from(Error::from(e)))? {
                let key = row
                    .get::<_, Option<Vec<u8>>>(0)
                    .map_err(|e| E::from(Error::from(e)))?
                    .ok_or_else(|| E::from(Error::InvalidSnapshot))?;
                let value = row
                    .get::<_, Option<Vec<u8>>>(1)
                    .map_err(|e| E::from(Error::from(e)))?
                    .ok_or_else(|| E::from(Error::InvalidSnapshot))?;
                let version = row.get(2).map_err(|e| E::from(Error::from(e)))?;
                let entry = shared_chunks::restore(
                    self.conn,
                    &key,
                    Entry { value, version },
                    Some(max_value_bytes),
                )?;
                visit(key, entry)?;
            }
        }
        Ok(Some(current))
    }
}

impl Store {
    pub fn memory() -> Result<Self, Error> {
        Self::initialize(Connection::open_in_memory()?, false, true)
    }
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        #[cfg(all(feature = "experimental-graph-revision", unix))]
        {
            let version = if path.exists() {
                let conn =
                    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                let protected: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='durable_graph_protocol')", [], |row| row.get(0))?;
                if protected {
                    conn.query_row(
                        "SELECT version FROM durable_graph_protocol WHERE id=1",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()?
                } else {
                    None
                }
            } else {
                None
            };
            if version.is_none() || matches!(version, Some(1..=3)) {
                let (db, _lock) = owner::acquire_owner_lock(path)
                    .map_err(|error| Error::MigrationOwnerUnavailable(error.to_string()))?;
                return Self::initialize(Connection::open(db)?, true, true);
            }
        }
        Self::initialize(Connection::open(path)?, true, false)
    }
    #[cfg(unix)]
    pub(crate) fn open_owned(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        let mut store = Self::initialize(Connection::open(path)?, true, true)?;
        // Serialize writes on a dedicated connection so readers can proceed
        // even when a writer is waiting for SQLite or validating a commit.
        let connection = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        connection.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
        connection.execute_batch("PRAGMA synchronous=FULL;")?;
        #[cfg(feature = "experimental-graph-revision")]
        let graph_protocol_active = Self::install_graph_protocol_function(&connection)?;
        store.writer = Some(OwnedWriter {
            connection: Mutex::new(connection),
            #[cfg(feature = "experimental-graph-revision")]
            graph_protocol_active,
        });
        Ok(store)
    }

    #[cfg(feature = "experimental-graph-revision")]
    fn install_graph_protocol_function(
        conn: &Connection,
    ) -> Result<std::sync::Arc<std::sync::atomic::AtomicBool>, Error> {
        let active = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = active.clone();
        conn.create_scalar_function(
            "pi_graph_protocol_v4",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |_| Ok(i64::from(flag.load(std::sync::atomic::Ordering::Acquire))),
        )?;
        Ok(active)
    }

    fn initialize(
        conn: Connection,
        disk: bool,
        _migration_authorized: bool,
    ) -> Result<Self, Error> {
        #[cfg(feature = "experimental-graph-revision")]
        let graph_protocol_active = Self::install_graph_protocol_function(&conn)?;
        conn.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
        let protected: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='durable_graph_protocol')", [], |row| row.get(0))?;
        #[cfg(not(feature = "experimental-graph-revision"))]
        if protected {
            return Err(Error::IncompatibleGraphProtocol);
        }
        #[cfg(feature = "experimental-graph-revision")]
        if disk && !protected && !_migration_authorized {
            return Err(Error::IncompatibleGraphProtocol);
        }
        #[cfg(feature = "experimental-graph-revision")]
        let mut migrate_old = false;
        #[cfg(feature = "experimental-graph-revision")]
        let mut old_version = None;
        #[cfg(feature = "experimental-graph-revision")]
        if protected {
            let version: Option<i64> = conn
                .query_row(
                    "SELECT version FROM durable_graph_protocol WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if !matches!(version, Some(1..=4))
                || (matches!(version, Some(1..=3)) && disk && !_migration_authorized)
            {
                return Err(Error::IncompatibleGraphProtocol);
            }
            migrate_old = matches!(version, Some(1..=3));
            old_version = version;
            validate_graph_protocol_guard(&conn, version.ok_or(Error::IncompatibleGraphProtocol)?)?;
        }
        if disk {
            let mode: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(Error::Storage(rusqlite::Error::InvalidQuery));
            }
        }
        conn.execute_batch("PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS durable_store_meta (id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version>=0));
            INSERT OR IGNORE INTO durable_store_meta(id, version) VALUES(1, 0);
            CREATE TABLE IF NOT EXISTS durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;")?;
        conn.execute_batch(shared_chunks::SCHEMA)?;
        #[cfg(test)]
        {
            // Triggers cover writes from already-open older Store connections as well.
            // History is append-only and its SQLite rowid survives reopen.
            conn.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS durable_graph_mutation_history (revision INTEGER PRIMARY KEY AUTOINCREMENT, key BLOB NOT NULL);
            CREATE INDEX IF NOT EXISTS durable_graph_mutation_history_key ON durable_graph_mutation_history(key, revision);
            CREATE TRIGGER IF NOT EXISTS durable_graph_mutation_insert AFTER INSERT ON durable_store_entries WHEN substr(NEW.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(NEW.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(NEW.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_mutation_history(key) VALUES(NEW.key); END;
            CREATE TRIGGER IF NOT EXISTS durable_graph_mutation_update AFTER UPDATE ON durable_store_entries WHEN substr(NEW.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(NEW.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(NEW.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_mutation_history(key) VALUES(NEW.key); END;
            CREATE TRIGGER IF NOT EXISTS durable_graph_mutation_delete AFTER DELETE ON durable_store_entries WHEN substr(OLD.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(OLD.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(OLD.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_mutation_history(key) VALUES(OLD.key); END;
            ")?;
            // A pre-existing table or trigger with this name must implement the exact fence.
            let history_schema: Option<String> = conn.query_row("SELECT sql FROM sqlite_master WHERE type='table' AND name='durable_graph_mutation_history'", [], |row| row.get(0)).optional()?;
            if history_schema.as_deref()
                != Some(
                    "CREATE TABLE durable_graph_mutation_history (revision INTEGER PRIMARY KEY AUTOINCREMENT, key BLOB NOT NULL)",
                )
            {
                conn.execute_batch("ROLLBACK;")?;
                return Err(Error::InvalidSnapshot);
            }
            for (name, expected) in [
                (
                    "durable_graph_mutation_insert",
                    "CREATE TRIGGER durable_graph_mutation_insert AFTER INSERT ON durable_store_entries WHEN substr(NEW.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(NEW.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(NEW.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_mutation_history(key) VALUES(NEW.key); END",
                ),
                (
                    "durable_graph_mutation_update",
                    "CREATE TRIGGER durable_graph_mutation_update AFTER UPDATE ON durable_store_entries WHEN substr(NEW.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(NEW.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(NEW.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_mutation_history(key) VALUES(NEW.key); END",
                ),
                (
                    "durable_graph_mutation_delete",
                    "CREATE TRIGGER durable_graph_mutation_delete AFTER DELETE ON durable_store_entries WHEN substr(OLD.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(OLD.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(OLD.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_mutation_history(key) VALUES(OLD.key); END",
                ),
            ] {
                let actual: Option<String> = conn
                    .query_row(
                        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1",
                        [name],
                        |row| row.get(0),
                    )
                    .optional()?;
                if actual.as_deref() != Some(expected) {
                    conn.execute_batch("ROLLBACK;")?;
                    return Err(Error::InvalidSnapshot);
                }
            }
            conn.execute_batch("COMMIT;")?;
        }
        #[cfg(any(test, feature = "experimental-graph-scope"))]
        {
            conn.execute_batch("BEGIN IMMEDIATE;")?;
            let had_history: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='durable_graph_history_v2')", [], |r| r.get(0))?;
            conn.execute_batch("CREATE TABLE IF NOT EXISTS durable_graph_history_v2 (revision INTEGER PRIMARY KEY AUTOINCREMENT, key BLOB NOT NULL, before_value BLOB, after_value BLOB);
            CREATE INDEX IF NOT EXISTS durable_graph_history_v2_revision ON durable_graph_history_v2(revision);")?;
            let table: Option<String> = conn.query_row("SELECT sql FROM sqlite_master WHERE type='table' AND name='durable_graph_history_v2'", [], |r| r.get(0)).optional()?;
            if table.as_deref()
                != Some(
                    "CREATE TABLE durable_graph_history_v2 (revision INTEGER PRIMARY KEY AUTOINCREMENT, key BLOB NOT NULL, before_value BLOB, after_value BLOB)",
                )
            {
                conn.execute_batch("ROLLBACK;")?;
                return Err(Error::InvalidSnapshot);
            }
            for (name, timing, action, row, before, after) in [
                (
                    "durable_graph_history_v2_insert",
                    "BEFORE",
                    "INSERT",
                    "NEW",
                    "(SELECT value FROM durable_store_entries WHERE key=NEW.key)",
                    "NEW.value",
                ),
                (
                    "durable_graph_history_v2_update",
                    "AFTER",
                    "UPDATE",
                    "NEW",
                    "OLD.value",
                    "NEW.value",
                ),
                (
                    "durable_graph_history_v2_delete",
                    "AFTER",
                    "DELETE",
                    "OLD",
                    "OLD.value",
                    "NULL",
                ),
            ] {
                let definition = format!(
                    "CREATE TRIGGER {name} {timing} {action} ON durable_store_entries WHEN substr({row}.key,1,13)=CAST('durable/task/' AS BLOB) OR substr({row}.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr({row}.key,1,21)=CAST('runtime/conversation/' AS BLOB) BEGIN INSERT INTO durable_graph_history_v2(key,before_value,after_value) VALUES(CASE WHEN length({row}.key)>512 THEN X'' ELSE {row}.key END,CASE WHEN length({before})>16384 THEN X'' ELSE {before} END,CASE WHEN length({after})>16384 THEN X'' ELSE {after} END); END"
                );
                let existing: Option<String> = conn
                    .query_row(
                        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1",
                        [name],
                        |r| r.get(0),
                    )
                    .optional()?;
                match existing {
                    Some(existing) if !had_history || existing != definition => {
                        conn.execute_batch("ROLLBACK;")?;
                        return Err(Error::InvalidSnapshot);
                    }
                    Some(_) => (),
                    None if had_history => {
                        conn.execute_batch("ROLLBACK;")?;
                        return Err(Error::InvalidSnapshot);
                    }
                    None => conn.execute_batch(&definition)?,
                }
            }
            let prune_name = "durable_graph_history_v2_prune";
            let prune_definition = "CREATE TRIGGER durable_graph_history_v2_prune AFTER INSERT ON durable_graph_history_v2 WHEN NEW.revision > 4096 BEGIN DELETE FROM durable_graph_history_v2 WHERE revision <= NEW.revision - 4096; END";
            let existing: Option<String> = conn
                .query_row(
                    "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1",
                    [prune_name],
                    |r| r.get(0),
                )
                .optional()?;
            match existing {
                Some(existing) if !had_history || existing != prune_definition => {
                    conn.execute_batch("ROLLBACK;")?;
                    return Err(Error::InvalidSnapshot);
                }
                Some(_) => (),
                None if had_history => {
                    conn.execute_batch("ROLLBACK;")?;
                    return Err(Error::InvalidSnapshot);
                }
                None => conn.execute_batch(prune_definition)?,
            }
            let move_name = "durable_graph_history_v2_move";
            let move_definition = "CREATE TRIGGER durable_graph_history_v2_move BEFORE UPDATE OF key ON durable_store_entries WHEN OLD.key != NEW.key AND (substr(OLD.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(OLD.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(OLD.key,1,21)=CAST('runtime/conversation/' AS BLOB) OR substr(NEW.key,1,13)=CAST('durable/task/' AS BLOB) OR substr(NEW.key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(NEW.key,1,21)=CAST('runtime/conversation/' AS BLOB)) BEGIN INSERT INTO durable_graph_history_v2(key,before_value,after_value) VALUES(CASE WHEN length(OLD.key)>512 THEN X'' ELSE OLD.key END,CASE WHEN length(OLD.value)>16384 THEN X'' ELSE OLD.value END,NULL); INSERT INTO durable_graph_history_v2(key,before_value,after_value) VALUES(CASE WHEN length(NEW.key)>512 THEN X'' ELSE NEW.key END,NULL,CASE WHEN length(NEW.value)>16384 THEN X'' ELSE NEW.value END); END";
            let existing: Option<String> = conn
                .query_row(
                    "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1",
                    [move_name],
                    |r| r.get(0),
                )
                .optional()?;
            match existing {
                Some(existing) if !had_history || existing != move_definition => {
                    conn.execute_batch("ROLLBACK;")?;
                    return Err(Error::InvalidSnapshot);
                }
                Some(_) => (),
                None if had_history => {
                    conn.execute_batch("ROLLBACK;")?;
                    return Err(Error::InvalidSnapshot);
                }
                None => conn.execute_batch(move_definition)?,
            }
            conn.execute_batch("COMMIT;")?;
        }
        conn.execute_batch("CREATE TABLE IF NOT EXISTS durable_task_document_owners (document_key BLOB PRIMARY KEY NOT NULL, owner BLOB NOT NULL) WITHOUT ROWID;")?;
        // The version boundary distinguishes pre-migration writes, whose commit
        // grouping is unknowable, from all subsequently recorded puts.
        conn.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS durable_commit_meta (id INTEGER PRIMARY KEY CHECK(id=1), sequence INTEGER NOT NULL CHECK(sequence>=0), legacy_version INTEGER NOT NULL CHECK(legacy_version>=0));
            INSERT OR IGNORE INTO durable_commit_meta SELECT 1,0,version FROM durable_store_meta WHERE id=1;
            CREATE TABLE IF NOT EXISTS durable_commit_versions (key BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0), sequence INTEGER NOT NULL CHECK(sequence>0), PRIMARY KEY(key,version)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS durable_commit_versions_by_version ON durable_commit_versions(version,key);
            COMMIT;")?;
        // Seed existing live documents once. Earlier overwritten/deleted values cannot
        // be recovered. Both the seed and its marker are committed atomically.
        conn.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS durable_document_history_meta (id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL CHECK(revision>=0));
            CREATE TABLE IF NOT EXISTS durable_document_history (key BLOB NOT NULL, revision INTEGER NOT NULL, value BLOB, version INTEGER, PRIMARY KEY(key, revision)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS durable_document_history_by_revision ON durable_document_history(revision, key);
            CREATE TABLE IF NOT EXISTS durable_task_document_history_routes (
                conversation BLOB NOT NULL, revision INTEGER NOT NULL, key BLOB NOT NULL,
                PRIMARY KEY(conversation,revision,key)
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS durable_task_document_history_by_change
                ON durable_task_document_history_routes(revision,key);
            CREATE TABLE IF NOT EXISTS durable_document_cuts (key BLOB PRIMARY KEY NOT NULL, revision INTEGER NOT NULL) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS durable_document_cut_versions (key BLOB NOT NULL, version INTEGER NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(key,version)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS durable_document_fence_versions (key BLOB NOT NULL, version INTEGER NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(key,version)) WITHOUT ROWID;
            INSERT INTO durable_document_history(key, revision, value, version)
                SELECT key, 0, value, version FROM durable_store_entries
                WHERE substr(key, 1, 17)=CAST('durable/document/' AS BLOB)
                AND NOT EXISTS (SELECT 1 FROM durable_document_history_meta WHERE id=1);
            INSERT OR IGNORE INTO durable_document_history_meta(id, revision) VALUES(1, 0);
            COMMIT;")?;
        // Establish a boundary after all legacy cuts. Legacy live logs are seeded
        // here, but earlier states cannot be reconstructed.
        conn.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS durable_application_history_meta (id INTEGER PRIMARY KEY CHECK(id=1), first_revision INTEGER NOT NULL);
            UPDATE durable_document_history_meta SET revision=revision+1 WHERE id=1 AND NOT EXISTS (SELECT 1 FROM durable_application_history_meta WHERE id=1);
            INSERT INTO durable_document_history(key,revision,value,version)
                SELECT key,(SELECT revision FROM durable_document_history_meta WHERE id=1),value,version FROM durable_store_entries
                WHERE substr(key,1,28)=CAST('durable/application-entries/' AS BLOB)
                  AND NOT EXISTS (SELECT 1 FROM durable_application_history_meta WHERE id=1);
            INSERT OR IGNORE INTO durable_application_history_meta(id,first_revision) SELECT 1,revision FROM durable_document_history_meta WHERE id=1;
            COMMIT;")?;
        // Forward-only proof of which store transaction wrote each document
        // revision, including delete-only transactions. Do not backfill.
        conn.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS durable_document_commit_meta (id INTEGER PRIMARY KEY CHECK(id=1), boundary_revision INTEGER NOT NULL, boundary_sequence INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS durable_document_commit_sequences (revision INTEGER PRIMARY KEY, sequence INTEGER NOT NULL UNIQUE);
            INSERT OR IGNORE INTO durable_document_commit_meta SELECT 1, (SELECT revision FROM durable_document_history_meta WHERE id=1), (SELECT sequence FROM durable_commit_meta WHERE id=1);
            COMMIT;")?;
        #[cfg(feature = "experimental-graph-revision")]
        if !protected || migrate_old {
            conn.execute_batch("BEGIN IMMEDIATE;")?;
            let marker_prefix = b"runtime/woken-owned-reservation/v1/";
            let child_marker_prefix = b"runtime/woken-owned-child-reservation/";
            let old_marker: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE (?5 AND substr(key,1,?1)=?2) OR substr(key,1,?3)=?4)",
                rusqlite::params![marker_prefix.len() as i64, marker_prefix, child_marker_prefix.len() as i64, child_marker_prefix, old_version != Some(3)],
                |row| row.get(0),
            )?;
            if old_marker {
                conn.execute_batch("ROLLBACK;")?;
                return Err(Error::IncompatibleGraphProtocol);
            }
            conn.execute_batch("
            DROP TRIGGER IF EXISTS durable_graph_protocol_insert;
            DROP TRIGGER IF EXISTS durable_graph_protocol_update;
            DROP TRIGGER IF EXISTS durable_graph_protocol_delete;
            DROP TABLE IF EXISTS durable_graph_protocol;
            CREATE TABLE durable_graph_protocol (id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version=4));
            INSERT INTO durable_graph_protocol(id,version) VALUES(1,4);
            CREATE TRIGGER durable_graph_protocol_insert BEFORE INSERT ON durable_store_entries BEGIN SELECT CASE WHEN pi_graph_protocol_v4() != 1 THEN RAISE(ABORT, 'graph protocol required') END; END;
            CREATE TRIGGER durable_graph_protocol_update BEFORE UPDATE ON durable_store_entries BEGIN SELECT CASE WHEN pi_graph_protocol_v4() != 1 THEN RAISE(ABORT, 'graph protocol required') END; END;
            CREATE TRIGGER durable_graph_protocol_delete BEFORE DELETE ON durable_store_entries BEGIN SELECT CASE WHEN pi_graph_protocol_v4() != 1 THEN RAISE(ABORT, 'graph protocol required') END; END;
            COMMIT;")?;
        }
        let sequence = conn.query_row(
            "SELECT sequence FROM durable_commit_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        let (commits, _) = tokio::sync::watch::channel(sequence);
        Ok(Self {
            connection: Mutex::new(conn),
            writer: None,
            #[cfg(feature = "experimental-graph-revision")]
            graph_protocol_active,
            commits,
        })
    }
    fn writer_connection(&self) -> &Mutex<Connection> {
        self.writer
            .as_ref()
            .map_or(&self.connection, |writer| &writer.connection)
    }

    // Callers that retry can report contention before reaching SQLite.
    fn lock_writer(&self, try_lock: bool) -> Result<std::sync::MutexGuard<'_, Connection>, Error> {
        let connection = self.writer_connection();
        if try_lock {
            return connection.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    Error::WriteLockBusy(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        None,
                    ))
                }
                std::sync::TryLockError::Poisoned(_) => Error::LockPoisoned,
            });
        }
        connection.lock().map_err(|_| Error::LockPoisoned)
    }

    /// Read explicit ownership metadata; ordinary byte keys are not interpreted.
    pub fn task_document_owner(&self, document_key: &[u8]) -> Result<Option<uuid::Uuid>, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let owner: Option<Vec<u8>> = conn
            .query_row(
                "SELECT owner FROM durable_task_document_owners WHERE document_key=?1",
                [document_key],
                |r| r.get(0),
            )
            .optional()?;
        owner
            .map(|owner| uuid::Uuid::from_slice(&owner).map_err(|_| Error::InvalidSnapshot))
            .transpose()
    }
    /// Explicitly migrate caller-identified ownership records written by the
    /// experimental byte-key implementation. The caller must first stop all
    /// older writers. Ordinary lookalike keys are never migrated implicitly.
    /// All listed records migrate atomically, and their byte keys remain intact.
    pub fn migrate_legacy_task_documents(
        &self,
        acquisitions: &[TaskDocumentAcquisition],
    ) -> Result<(), Error> {
        if acquisitions.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock_writer(false)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut seen = std::collections::HashSet::new();
        for item in acquisitions {
            let doc = &item.document_key;
            if !doc.starts_with(b"durable/document/") || !seen.insert(doc.clone()) {
                return Err(Error::InvalidSnapshot);
            }
            let mut legacy = b"durable/task-document-owner/".to_vec();
            legacy.extend_from_slice(doc);
            let old: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT value FROM durable_store_entries WHERE key=?1",
                    [&legacy],
                    |r| r.get(0),
                )
                .optional()?;
            if old.as_deref() != Some(item.owner.as_bytes().as_slice()) {
                return Err(Error::Conflict { key: legacy });
            }
            let owned: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_task_document_owners WHERE document_key=?1)",
                [doc],
                |r| r.get(0),
            )?;
            if owned {
                return Err(Error::Conflict { key: doc.clone() });
            }
            let mut task_key = b"durable/task/".to_vec();
            task_key.extend_from_slice(item.owner.as_bytes());
            let task: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT value FROM durable_store_entries WHERE key=?1",
                    [&task_key],
                    |r| r.get(0),
                )
                .optional()?;
            let state = task
                .as_deref()
                .and_then(|v| task_record::terminal(v, item.owner.as_bytes()))
                .ok_or_else(|| Error::Conflict {
                    key: task_key.clone(),
                })?;
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?1)",
                [doc],
                |r| r.get(0),
            )?;
            if state && exists {
                return Err(Error::Conflict { key: doc.clone() });
            }
        }
        for item in acquisitions {
            tx.execute(
                "INSERT INTO durable_task_document_owners(document_key,owner) VALUES(?1,?2)",
                params![&item.document_key, item.owner.as_bytes().as_slice()],
            )?;
        }
        let previous: i64 = tx.query_row(
            "SELECT sequence FROM durable_commit_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        let sequence = previous.checked_add(1).ok_or(Error::VersionExhausted)?;
        tx.execute(
            "UPDATE durable_commit_meta SET sequence=?1 WHERE id=1",
            [sequence],
        )?;
        tx.commit()?;
        self.publish_commit(sequence as u64);
        Ok(())
    }

    /// Subscribe at a store sequence without racing a commit on this instance.
    /// Writes through another Store instance do not publish notifications here.
    pub fn subscribe_commits(&self) -> Result<CommitUpdates, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let sequence = conn.query_row(
            "SELECT sequence FROM durable_commit_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        self.publish_commit(sequence);
        Ok(CommitUpdates {
            receiver: self.commits.subscribe(),
        })
    }
    fn publish_commit(&self, sequence: u64) {
        // A subscriber can read the committed sequence before the writer publishes it.
        self.commits.send_if_modified(|latest| {
            if sequence <= *latest {
                return false;
            }
            *latest = sequence;
            true
        });
    }

    /// Current store-wide sequence. Zero is the migration boundary; only
    /// successful commits containing mutations advance it, once per batch.
    pub fn commit_sequence(&self) -> Result<u64, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT sequence FROM durable_commit_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?)
    }

    /// Current append-only graph mutation revision (including deletes).
    #[cfg(test)]
    pub fn graph_mutation_revision(&self) -> Result<u64, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT COALESCE(MAX(revision),0) FROM durable_graph_mutation_history",
            [],
            |r| r.get(0),
        )?)
    }

    /// Sequence of graph history v2; older key-only revisions cannot be reused.
    #[cfg(any(test, feature = "experimental-graph-scope"))]
    pub fn graph_history_v2_revision(&self) -> Result<u64, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT COALESCE(MAX(revision),0) FROM durable_graph_history_v2",
            [],
            |r| r.get(0),
        )?)
    }

    /// Current database-wide put version, including versions before commit tracking.
    pub fn put_version(&self) -> Result<u64, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT version FROM durable_store_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?)
    }

    /// Highest per-put version allocated before commit tracking was installed.
    /// Its historical commit grouping cannot be reconstructed.
    pub fn legacy_version_boundary(&self) -> Result<u64, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT legacy_version FROM durable_commit_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?)
    }

    /// Migration boundary after which document revision/commit links are recorded.
    pub fn document_commit_boundary(&self) -> Result<(u64, u64), Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row("SELECT boundary_revision,boundary_sequence FROM durable_document_commit_meta WHERE id=1", [], |r| Ok((r.get(0)?, r.get(1)?)))?)
    }
    /// Commit recorded for a document revision, including deletion-only revisions.
    pub fn document_commit_sequence(&self, revision: u64) -> Result<Option<u64>, Error> {
        if revision > i64::MAX as u64 {
            return Ok(None);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT sequence FROM durable_document_commit_sequences WHERE revision=?1",
                [revision],
                |r| r.get(0),
            )
            .optional()?)
    }
    /// Document revision written by a tracked store transaction, if any.
    pub fn document_revision_for_commit(&self, sequence: u64) -> Result<Option<u64>, Error> {
        if sequence > i64::MAX as u64 {
            return Ok(None);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT revision FROM durable_document_commit_sequences WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .optional()?)
    }
    /// Revision of the latest retained history row at a given boundary.
    pub fn document_last_revision(&self, key: &[u8], through: u64) -> Result<Option<u64>, Error> {
        if !key.starts_with(b"durable/document/") || through > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT MAX(revision) FROM durable_document_history WHERE key=?1 AND revision<=?2",
            params![key, through],
            |r| r.get(0),
        )?)
    }
    /// Next complete scoped document revision after a forward-only cursor.
    /// Missing tracking for a matching revision is an error, not a gap.
    pub fn next_scoped_document_commit(
        &self,
        prefix: &[u8],
        after: u64,
    ) -> Result<Option<ScopedDocumentCommit>, Error> {
        self.next_conversation_document_commit(prefix, None, after)
    }

    /// Include task document changes attributed to this conversation at commit time.
    pub fn next_conversation_document_commit(
        &self,
        prefix: &[u8],
        conversation: Option<uuid::Uuid>,
        after: u64,
    ) -> Result<Option<ScopedDocumentCommit>, Error> {
        if !prefix.starts_with(b"durable/document/") || after > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if after > current {
            return Err(Error::InvalidSnapshot);
        }
        let end = prefix_end(prefix).ok_or(Error::InvalidSnapshot)?;
        let revision: Option<u64> = conn.query_row(
            "SELECT MIN(revision) FROM (
                SELECT MIN(revision) AS revision FROM durable_document_history h
                WHERE key >= ?1 AND key < ?2 AND revision > ?3
                AND (?4 IS NULL OR NOT EXISTS (
                    SELECT 1 FROM durable_task_document_history_routes t
                    WHERE t.revision = h.revision AND t.key = h.key
                ))
                UNION ALL
                SELECT MIN(revision) FROM durable_task_document_history_routes
                WHERE conversation = ?4 AND revision > ?3
            )",
            params![
                prefix,
                end,
                after,
                conversation.as_ref().map(|id| id.as_bytes())
            ],
            |r| r.get(0),
        )?;
        let Some(revision) = revision else {
            return Ok(None);
        };
        let sequence: u64 = conn
            .query_row(
                "SELECT sequence FROM durable_document_commit_sequences WHERE revision=?1",
                [revision],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Error::InvalidSnapshot)?;
        let changes =
            Self::scoped_document_changes(&conn, prefix, conversation, revision, sequence)?;
        Ok(Some((revision, sequence, changes)))
    }

    /// Locate scoped document revisions in a captured store commit range.
    /// The sequence boundary excludes legacy revisions without commit tracking.
    pub fn scoped_document_commit_positions(
        &self,
        prefix: &[u8],
        after: u64,
        through: u64,
        limit: usize,
    ) -> Result<Vec<(u64, u64)>, Error> {
        self.conversation_document_commit_positions(prefix, None, after, through, limit)
    }

    /// Locate complete document commits, including the optional task document stream.
    pub fn conversation_document_commit_positions(
        &self,
        prefix: &[u8],
        conversation: Option<uuid::Uuid>,
        after: u64,
        through: u64,
        limit: usize,
    ) -> Result<Vec<(u64, u64)>, Error> {
        if !prefix.starts_with(b"durable/document/")
            || limit == 0
            || limit > 256
            || after > through
            || through > i64::MAX as u64
        {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT sequence FROM durable_commit_meta WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        if through > current {
            return Err(Error::InvalidSnapshot);
        }
        let end = prefix_end(prefix).ok_or(Error::InvalidSnapshot)?;
        let mut stmt = conn.prepare(
            "SELECT s.sequence, s.revision FROM durable_document_commit_sequences s
             WHERE s.sequence > ?1 AND s.sequence <= ?2
             AND (
                 EXISTS (
                     SELECT 1 FROM durable_document_history h
                     WHERE h.revision = s.revision AND h.key >= ?3 AND h.key < ?4
                     AND (?6 IS NULL OR NOT EXISTS (
                         SELECT 1 FROM durable_task_document_history_routes t
                         WHERE t.revision = h.revision AND t.key = h.key
                     ))
                 ) OR EXISTS (
                     SELECT 1 FROM durable_task_document_history_routes t
                     WHERE t.conversation = ?6 AND t.revision = s.revision
                 )
             ) ORDER BY s.sequence LIMIT ?5",
        )?;
        let mut rows = stmt.query(params![
            after,
            through,
            prefix,
            end,
            limit as i64,
            conversation.as_ref().map(|id| id.as_bytes()),
        ])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            result.push((row.get(0)?, row.get(1)?));
        }
        Ok(result)
    }

    /// Locate commits with puts under a prefix without loading their keys.
    pub fn scoped_put_commit_positions(
        &self,
        prefix: &[u8],
        after: u64,
        through: u64,
        limit: usize,
    ) -> Result<Vec<u64>, Error> {
        if prefix.is_empty() || limit == 0 || limit > 256 || after > through {
            return Err(Error::InvalidSnapshot);
        }
        let end = prefix_end(prefix).ok_or(Error::InvalidSnapshot)?;
        if through > self.commit_sequence()? {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT sequence FROM durable_commit_versions
             WHERE key >= ?1 AND key < ?2 AND sequence > ?3 AND sequence <= ?4
             ORDER BY sequence LIMIT ?5",
        )?;
        let rows = stmt.query_map(params![prefix, end, after, through, limit], |row| {
            row.get(0)
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Read one complete key-only frame from the immutable put index. Payloads
    /// need not be retained, and an oversized frame does not affect earlier ones.
    pub fn scoped_put_keys_at_commit(
        &self,
        prefix: &[u8],
        sequence: u64,
    ) -> Result<Vec<Vec<u8>>, Error> {
        if prefix.is_empty() || sequence == 0 || sequence > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let end = prefix_end(prefix).ok_or(Error::InvalidSnapshot)?;
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let mut stmt = conn.prepare(
            "SELECT key, length(key) FROM durable_commit_versions
             WHERE key >= ?1 AND key < ?2 AND sequence = ?3 ORDER BY key LIMIT 257",
        )?;
        let mut rows = stmt.query(params![prefix, end, sequence])?;
        let mut keys = Vec::new();
        let mut bytes = 0usize;
        while let Some(row) = rows.next()? {
            bytes = bytes.saturating_add(row.get::<_, usize>(1)?);
            if keys.len() >= 256 || bytes > MAX_SCOPED_DOCUMENT_FRAME_BYTES {
                return Err(Error::DocumentFrameTooLarge);
            }
            keys.push(row.get(0)?);
        }
        if keys.is_empty() {
            return Err(Error::InvalidSnapshot);
        }
        Ok(keys)
    }

    /// Read one complete immutable scoped revision selected for a history page.
    pub fn scoped_document_changes_at_commit(
        &self,
        prefix: &[u8],
        revision: u64,
        sequence: u64,
    ) -> Result<Vec<DocumentChange>, Error> {
        self.conversation_document_changes_at_commit(prefix, None, revision, sequence)
    }

    pub fn conversation_document_changes_at_commit(
        &self,
        prefix: &[u8],
        conversation: Option<uuid::Uuid>,
        revision: u64,
        sequence: u64,
    ) -> Result<Vec<DocumentChange>, Error> {
        if !prefix.starts_with(b"durable/document/") || revision > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let recorded = conn
            .query_row(
                "SELECT sequence FROM durable_document_commit_sequences WHERE revision=?1",
                [revision],
                |row| row.get::<_, u64>(0),
            )
            .optional()?;
        if recorded != Some(sequence) {
            return Err(Error::InvalidSnapshot);
        }
        let changes =
            Self::scoped_document_changes(&conn, prefix, conversation, revision, sequence)?;
        if changes.is_empty() {
            return Err(Error::InvalidSnapshot);
        }
        Ok(changes)
    }

    fn scoped_document_changes(
        conn: &Connection,
        prefix: &[u8],
        conversation: Option<uuid::Uuid>,
        revision: u64,
        sequence: u64,
    ) -> Result<Vec<DocumentChange>, Error> {
        let end = prefix_end(prefix).ok_or(Error::InvalidSnapshot)?;
        let mut stmt = conn.prepare(
            "SELECT key, value, version, length(key), coalesce(length(value), 0)
             FROM durable_document_history h
             WHERE revision = ?1 AND (
                 (key >= ?2 AND key < ?3 AND (?4 IS NULL OR NOT EXISTS (
                     SELECT 1 FROM durable_task_document_history_routes t
                     WHERE t.revision = h.revision AND t.key = h.key
                 ))) OR EXISTS (
                     SELECT 1 FROM durable_task_document_history_routes t
                     WHERE t.conversation = ?4 AND t.revision = h.revision AND t.key = h.key
                 )
             ) ORDER BY key LIMIT 257",
        )?;
        let mut rows = stmt.query(params![
            revision,
            prefix,
            end,
            conversation.as_ref().map(|id| id.as_bytes()),
        ])?;
        let mut changes = Vec::new();
        let mut bytes = 0usize;
        while let Some(row) = rows.next()? {
            if changes.len() == 256 {
                return Err(Error::DocumentFrameTooLarge);
            }
            let key_bytes: usize = row.get(3)?;
            let value_bytes: usize = row.get(4)?;
            bytes = bytes
                .checked_add(key_bytes)
                .and_then(|n| n.checked_add(value_bytes))
                .ok_or(Error::DocumentFrameTooLarge)?;
            if bytes > MAX_SCOPED_DOCUMENT_FRAME_BYTES {
                return Err(Error::DocumentFrameTooLarge);
            }
            let entry = match (
                row.get::<_, Option<Vec<u8>>>(1)?,
                row.get::<_, Option<u64>>(2)?,
            ) {
                (Some(value), Some(version)) => Some(Entry { value, version }),
                (None, None) => None,
                _ => return Err(Error::InvalidSnapshot),
            };
            let key: Vec<u8> = row.get(0)?;
            if let Some(entry) = &entry {
                let committed: Option<u64> = conn
                    .query_row(
                        "SELECT sequence FROM durable_commit_versions WHERE key=?1 AND version=?2",
                        params![&key, entry.version],
                        |r| r.get(0),
                    )
                    .optional()?;
                if committed != Some(sequence) {
                    return Err(Error::InvalidSnapshot);
                }
            }
            changes.push((key, entry));
        }
        Ok(changes)
    }

    /// Commit containing this put, including puts later overwritten or deleted.
    /// None means the key/version is unknown or predates commit tracking.
    pub fn commit_for_version(&self, key: &[u8], version: u64) -> Result<Option<u64>, Error> {
        // SQLite versions are signed 64-bit integers; larger values cannot
        // have been allocated and must not fail parameter conversion.
        if version > i64::MAX as u64 {
            return Ok(None);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT sequence FROM durable_commit_versions WHERE key=?1 AND version=?2",
                params![key, version],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Read relevant immutable observer records and application-log snapshots
    /// in complete store commit frames. The namespace contract forbids raw
    /// mutation or deletion of these records.
    pub fn conversation_commits(
        &self,
        observer_prefix: &[u8],
        application_key: &[u8],
        after: u64,
        through: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<KeyedEntry>)>, Error> {
        self.conversation_commits_including_progress(
            observer_prefix,
            None,
            application_key,
            after,
            through,
            limit,
        )
    }

    /// Read observer, progress and application records in database commit order.
    pub fn conversation_commits_including_progress(
        &self,
        observer_prefix: &[u8],
        progress_prefix: Option<&[u8]>,
        application_key: &[u8],
        after: u64,
        through: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<KeyedEntry>)>, Error> {
        if limit == 0 || limit > 256 || after > through || through > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let mut conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let current: u64 = tx.query_row(
            "SELECT sequence FROM durable_commit_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if through > current {
            return Err(Error::InvalidSnapshot);
        }
        let sql = "WITH records AS (
            SELECT c.sequence,e.key,e.value,e.version FROM durable_store_entries e
            JOIN durable_commit_versions c ON c.key=e.key AND c.version=e.version
            WHERE substr(e.key,1,?1)=?2 OR (?7 IS NOT NULL AND substr(e.key,1,?8)=?7)
            UNION ALL
            SELECT c.sequence,h.key,h.value,h.version FROM durable_document_history h
            JOIN durable_commit_versions c ON c.key=h.key AND c.version=h.version
            WHERE h.key=?3 AND h.value IS NOT NULL
        ), chosen AS (SELECT DISTINCT sequence FROM records WHERE sequence>?4 AND sequence<=?5 ORDER BY sequence LIMIT ?6)
        SELECT sequence,key,value,version FROM records WHERE sequence IN chosen ORDER BY sequence,key";
        let mut stmt = tx.prepare(sql)?;
        let mut rows = stmt.query(params![
            observer_prefix.len() as i64,
            observer_prefix,
            application_key,
            after,
            through,
            limit as i64,
            progress_prefix,
            progress_prefix.map(|prefix| prefix.len() as i64)
        ])?;
        let mut result: Vec<(u64, Vec<KeyedEntry>)> = Vec::new();
        while let Some(row) = rows.next()? {
            let sequence = row.get(0)?;
            if result.last().is_none_or(|frame| frame.0 != sequence) {
                result.push((sequence, Vec::new()));
            }
            result
                .last_mut()
                .unwrap()
                .1
                .push(fork_snapshot_packing::unpack_keyed_entry(
                    &tx,
                    (
                        row.get(1)?,
                        Entry {
                            value: row.get(2)?,
                            version: row.get(3)?,
                        },
                    ),
                    None,
                )?);
        }
        Ok(result)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Entry>, Error> {
        if let Some(limit) = read_limit(key) {
            return self.get_bounded(key, limit);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let entry = conn
            .query_row(
                "SELECT value, version FROM durable_store_entries WHERE key=?1",
                [key],
                |r| {
                    Ok(Entry {
                        value: r.get(0)?,
                        version: r.get(1)?,
                    })
                },
            )
            .optional()?;
        entry
            .map(|entry| fork_snapshot_packing::unpack_entry(&conn, key, entry, None))
            .transpose()
    }
    /// Read an entry without materializing a value above `max_bytes`.
    pub fn get_bounded(&self, key: &[u8], max_bytes: usize) -> Result<Option<Entry>, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let cap = i64::try_from(max_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let row: Option<(Option<Vec<u8>>, u64, u64)> = conn.query_row(
            "SELECT CASE WHEN length(value)<=?2 THEN value ELSE NULL END,version,length(value) FROM durable_store_entries WHERE key=?1",
            params![key, cap], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).optional()?;
        match row {
            None => Ok(None),
            Some((Some(value), version, _)) => fork_snapshot_packing::unpack_entry(
                &conn,
                key,
                Entry { value, version },
                Some(max_bytes),
            )
            .map(Some),
            Some(_) => Err(Error::DocumentFrameTooLarge),
        }
    }
    /// Returns a consistent snapshot in lexicographic byte order.
    pub fn list(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Entry)>, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let mut stmt = conn.prepare("SELECT key, value, version FROM durable_store_entries WHERE substr(key, 1, ?1)=?2 ORDER BY key")?;
        let rows = stmt.query_map(params![prefix.len() as i64, prefix], |r| {
            Ok((
                r.get(0)?,
                Entry {
                    value: r.get(1)?,
                    version: r.get(2)?,
                },
            ))
        })?;
        let entries = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        entries
            .into_iter()
            .map(|entry| fork_snapshot_packing::unpack_keyed_entry(&conn, entry, None))
            .collect()
    }

    /// Check a key without allocating its value. This does not fence a later write.
    pub fn contains_key(&self, key: &[u8]) -> Result<bool, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?1)",
            [key],
            |row| row.get(0),
        )?)
    }

    /// Read at most `limit` keys without allocating their values. Oversized
    /// keys fail closed instead of being copied out of SQLite.
    pub fn prefix_keys_bounded(
        &self,
        prefix: &[u8],
        limit: usize,
        max_key_bytes: usize,
    ) -> Result<Vec<Vec<u8>>, Error> {
        if limit == 0 || limit > 256 || max_key_bytes < prefix.len() {
            return Err(Error::InvalidSnapshot);
        }
        let limit = i64::try_from(limit).map_err(|_| Error::InvalidSnapshot)?;
        let cap = i64::try_from(max_key_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let mut stmt = conn.prepare("SELECT CASE WHEN length(key)<=?3 THEN key ELSE NULL END FROM durable_store_entries WHERE substr(key,1,?1)=?2 ORDER BY key LIMIT ?4")?;
        let rows = stmt.query_map(params![prefix.len() as i64, prefix, cap, limit], |r| {
            r.get::<_, Option<Vec<u8>>>(0)
        })?;
        rows.map(|row| row?.ok_or(Error::InvalidSnapshot)).collect()
    }
    /// Read a bounded lexicographic page without allocating oversized keys or values.
    /// `after` is exclusive. A full page may require a final empty read.
    pub fn prefix_page_bounded(
        &self,
        prefix: &[u8],
        after: &[u8],
        limit: usize,
        max_key_bytes: usize,
        max_value_bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Entry)>, Error> {
        if limit == 0 || limit > 256 || max_key_bytes < prefix.len() || max_value_bytes == 0 {
            return Err(Error::InvalidSnapshot);
        }
        let limit = i64::try_from(limit).map_err(|_| Error::InvalidSnapshot)?;
        let key_cap = i64::try_from(max_key_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let value_cap = i64::try_from(max_value_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let end = prefix_end(prefix);
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let query = if end.is_some() {
            "SELECT CASE WHEN length(key)<=?5 THEN key END, CASE WHEN length(value)<=?6 THEN value END, version FROM durable_store_entries WHERE key>=?1 AND key>?2 AND key<?3 ORDER BY key LIMIT ?4"
        } else {
            "SELECT CASE WHEN length(key)<=?5 THEN key END, CASE WHEN length(value)<=?6 THEN value END, version FROM durable_store_entries WHERE key>=?1 AND key>?2 AND ?3 IS NULL ORDER BY key LIMIT ?4"
        };
        let mut stmt = conn.prepare(query)?;
        let rows = stmt.query_map(
            params![prefix, after, end, limit, key_cap, value_cap],
            |r| {
                Ok((
                    r.get::<_, Option<Vec<u8>>>(0)?,
                    r.get::<_, Option<Vec<u8>>>(1)?,
                    r.get::<_, u64>(2)?,
                ))
            },
        )?;
        let entries = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        entries
            .into_iter()
            .map(|(key, value, version)| {
                fork_snapshot_packing::unpack_keyed_entry(
                    &conn,
                    (
                        key.ok_or(Error::InvalidSnapshot)?,
                        Entry {
                            value: value.ok_or(Error::InvalidSnapshot)?,
                            version,
                        },
                    ),
                    Some(max_value_bytes),
                )
                .map_err(|error| match error {
                    Error::DocumentFrameTooLarge => Error::InvalidSnapshot,
                    other => other,
                })
            })
            .collect()
    }

    /// Read an ordered page, excluding rows whose key or value exceeds the
    /// respective bound before applying the page limit. Excluded rows are not
    /// returned or modified; storage errors still propagate to the caller.
    pub fn prefix_page_skipping_oversized(
        &self,
        prefix: &[u8],
        after: &[u8],
        limit: usize,
        max_key_bytes: usize,
        max_value_bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Entry)>, Error> {
        if limit == 0 || limit > 256 || max_key_bytes < prefix.len() || max_value_bytes == 0 {
            return Err(Error::InvalidSnapshot);
        }
        let limit = i64::try_from(limit).map_err(|_| Error::InvalidSnapshot)?;
        let key_cap = i64::try_from(max_key_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let value_cap = i64::try_from(max_value_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let end = prefix_end(prefix);
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let query = if end.is_some() {
            "SELECT key,value,version FROM durable_store_entries WHERE key>=?1 AND key>?2 AND key<?3 AND length(key)<=?5 AND length(value)<=?6 ORDER BY key LIMIT ?4"
        } else {
            "SELECT key,value,version FROM durable_store_entries WHERE key>=?1 AND key>?2 AND ?3 IS NULL AND length(key)<=?5 AND length(value)<=?6 ORDER BY key LIMIT ?4"
        };
        let mut stmt = conn.prepare(query)?;
        let rows = stmt.query_map(
            params![prefix, after, end, limit, key_cap, value_cap],
            |r| {
                Ok((
                    r.get(0)?,
                    Entry {
                        value: r.get(1)?,
                        version: r.get(2)?,
                    },
                ))
            },
        )?;
        let mut page = Vec::new();
        for row in rows {
            let (key, entry): (Vec<u8>, Entry) = row?;
            // A shared value's full size is known only from its own header.
            match fork_snapshot_packing::unpack_entry(&conn, &key, entry, Some(max_value_bytes)) {
                Ok(entry) => page.push((key, entry)),
                Err(Error::DocumentFrameTooLarge) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(page)
    }

    /// Execute read-only operations on one SQLite snapshot. Do not re-enter
    /// this Store from the callback. Return staged results from the callback
    /// and publish them only if this method succeeds; an error discards them.
    pub fn with_read_snapshot<R, E>(
        &self,
        read: impl FnOnce(&ReadSnapshot<'_>) -> Result<R, E>,
    ) -> Result<R, E>
    where
        E: From<Error>,
    {
        let mut conn = self
            .connection
            .lock()
            .map_err(|_| E::from(Error::LockPoisoned))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(|e| E::from(Error::from(e)))?;
        let result = read(&ReadSnapshot { conn: &tx })?;
        tx.commit().map_err(|e| E::from(Error::from(e)))?;
        Ok(result)
    }

    /// Visit each prefix in key order under one read snapshot.
    pub fn visit_prefixes_bounded<E>(
        &self,
        prefixes: &[(&[u8], usize, usize)],
        visit: impl FnMut(Vec<u8>, Entry) -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<Error>,
    {
        self.with_read_snapshot(|snapshot| snapshot.visit_prefixes_bounded(prefixes, visit))
    }

    #[cfg(test)]
    fn visit_current_prefix_puts_bounded<E>(
        &self,
        prefix: &[u8],
        boundary: u64,
        max_key_bytes: usize,
        max_value_bytes: usize,
        visit: impl FnMut(Vec<u8>, Entry) -> Result<(), E>,
    ) -> Result<Option<u64>, E>
    where
        E: From<Error>,
    {
        self.with_read_snapshot(|snapshot| {
            snapshot.visit_current_prefix_puts_bounded(
                prefix,
                boundary,
                max_key_bytes,
                max_value_bytes,
                visit,
            )
        })
    }

    /// Read multiple key ranges from one SQLite snapshot.
    pub fn list_prefixes(&self, prefixes: &[&[u8]]) -> Result<Vec<(Vec<u8>, Entry)>, Error> {
        let mut conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut result = Vec::new();
        for prefix in prefixes {
            let mut stmt = tx.prepare("SELECT key, value, version FROM durable_store_entries WHERE substr(key, 1, ?1)=?2 ORDER BY key")?;
            let rows = stmt.query_map(params![prefix.len() as i64, prefix], |r| {
                Ok((
                    r.get(0)?,
                    Entry {
                        value: r.get(1)?,
                        version: r.get(2)?,
                    },
                ))
            })?;
            result.extend(rows.collect::<Result<Vec<_>, _>>()?);
        }
        tx.commit()?;
        result
            .into_iter()
            .map(|entry| fork_snapshot_packing::unpack_keyed_entry(&conn, entry, None))
            .collect()
    }
    /// Read a metadata key and a bounded, ordered page from one SQLite snapshot.
    /// `after` is exclusive and must be a key in or before the prefix range.
    /// Pages across calls may observe newer commits.
    pub fn page_with_metadata(
        &self,
        metadata_key: &[u8],
        prefix: &[u8],
        after: &[u8],
        limit: usize,
    ) -> Result<MetadataPage, Error> {
        let value_limit = read_limit(prefix);
        let metadata_limit = read_limit(metadata_key);
        let mut conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let metadata: Option<(Option<Vec<u8>>, u64)> = tx
            .query_row(
                "SELECT CASE WHEN ?2 IS NULL OR length(value)<=?2 THEN value ELSE NULL END, version FROM durable_store_entries WHERE key=?1",
                params![metadata_key, metadata_limit.map(|v| i64::try_from(v).unwrap_or(i64::MAX))],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let metadata = metadata
            .map(|(value, version)| {
                fork_snapshot_packing::unpack_entry(
                    &tx,
                    metadata_key,
                    Entry {
                        value: value.ok_or(Error::DocumentFrameTooLarge)?,
                        version,
                    },
                    metadata_limit,
                )
            })
            .transpose()?;
        let end = prefix_end(prefix);
        let rows = {
            let query = if end.is_some() {
                "SELECT CASE WHEN ?5 IS NULL OR length(key)<=?5 THEN key ELSE NULL END, CASE WHEN ?5 IS NULL OR length(value)<=?5 THEN value ELSE NULL END, version FROM durable_store_entries WHERE key>=?1 AND key>?2 AND key<?3 ORDER BY key LIMIT ?4"
            } else {
                "SELECT CASE WHEN ?5 IS NULL OR length(key)<=?5 THEN key ELSE NULL END, CASE WHEN ?5 IS NULL OR length(value)<=?5 THEN value ELSE NULL END, version FROM durable_store_entries WHERE key>=?1 AND key>?2 AND ?3 IS NULL ORDER BY key LIMIT ?4"
            };
            let mut stmt = tx.prepare(query)?;
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let cap = value_limit.map(|v| i64::try_from(v).unwrap_or(i64::MAX));
            let rows = stmt.query_map(params![prefix, after, end, limit, cap], |r| {
                Ok((
                    r.get::<_, Option<Vec<u8>>>(0)?,
                    r.get::<_, Option<Vec<u8>>>(1)?,
                    r.get(2)?,
                ))
            })?;
            rows.map(|row| {
                let (key, value, version) = row?;
                fork_snapshot_packing::unpack_keyed_entry(
                    &tx,
                    (
                        key.ok_or(Error::DocumentFrameTooLarge)?,
                        Entry {
                            value: value.ok_or(Error::DocumentFrameTooLarge)?,
                            version,
                        },
                    ),
                    value_limit,
                )
            })
            .collect::<Result<Vec<_>, Error>>()?
        };
        tx.commit()?;
        Ok((metadata, rows))
    }
    /// Capture a document history boundary. Every document mutation in one
    /// commit shares a boundary; subsequent reads at it are immutable.
    pub fn document_snapshot(&self) -> Result<u64, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?)
    }

    /// Read a document as of a captured history boundary. This does not accept
    /// arbitrary store keys and does not promise history from before migration.
    pub fn document_at(&self, key: &[u8], revision: u64) -> Result<Option<Entry>, Error> {
        if !key.starts_with(b"durable/document/") && !key.starts_with(b"durable/document-policy/") {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if revision > current {
            return Err(Error::InvalidSnapshot);
        }
        let row: Option<(Option<Vec<u8>>, Option<u64>)> = conn.query_row(
            "SELECT value, version FROM durable_document_history WHERE key=?1 AND revision<=?2 ORDER BY revision DESC LIMIT 1",
            params![key, revision], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        match row {
            Some((Some(value), Some(version))) => Ok(Some(Entry { value, version })),
            Some((None, None)) | None => Ok(None),
            _ => Err(Error::Storage(rusqlite::Error::InvalidQuery)),
        }
    }

    /// Read an immutable document snapshot without allocating an oversized blob.
    pub fn document_at_bounded(
        &self,
        key: &[u8],
        revision: u64,
        max_bytes: usize,
    ) -> Result<Option<Entry>, Error> {
        if !key.starts_with(b"durable/document/") {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if revision > current {
            return Err(Error::InvalidSnapshot);
        }
        let cap = i64::try_from(max_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let row: Option<BoundedHistoryRow> = conn.query_row(
            "SELECT CASE WHEN length(value)<=?3 THEN value ELSE NULL END,version,length(value) FROM durable_document_history WHERE key=?1 AND revision<=?2 ORDER BY revision DESC LIMIT 1",
            params![key,revision,cap], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?;
        match row {
            None | Some((None, None, None)) => Ok(None),
            Some((Some(value), Some(version), Some(_))) => Ok(Some(Entry { value, version })),
            Some((None, Some(_), Some(_))) => Err(Error::DocumentFrameTooLarge),
            _ => Err(Error::InvalidSnapshot),
        }
    }

    /// Fetch at most one document change, checking its size inside SQLite.
    pub fn next_document_change_bounded(
        &self,
        key: &[u8],
        after: u64,
        max_bytes: usize,
    ) -> Result<Option<(u64, Option<Entry>)>, Error> {
        if !key.starts_with(b"durable/document/") {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if after > current {
            return Err(Error::InvalidSnapshot);
        }
        let cap = i64::try_from(max_bytes).map_err(|_| Error::InvalidSnapshot)?;
        let row: Option<BoundedChangeRow> = conn.query_row(
            "SELECT revision,CASE WHEN length(value)<=?3 THEN value ELSE NULL END,version,length(value) FROM durable_document_history WHERE key=?1 AND revision>?2 ORDER BY revision LIMIT 1",
            params![key,after,cap], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        ).optional()?;
        match row {
            None => Ok(None),
            Some((rev, None, None, None)) => Ok(Some((rev, None))),
            Some((rev, Some(value), Some(version), Some(_))) => {
                Ok(Some((rev, Some(Entry { value, version }))))
            }
            Some((_, None, Some(_), Some(_))) => Err(Error::DocumentFrameTooLarge),
            _ => Err(Error::InvalidSnapshot),
        }
    }

    /// Ordered committed states for one document after a database-local revision.
    /// A delete is represented by None. The page contains at most 256 states.
    pub fn document_changes(
        &self,
        key: &[u8],
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Option<Entry>)>, Error> {
        if !key.starts_with(b"durable/document/") || limit == 0 || limit > 256 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if after > current {
            return Err(Error::InvalidSnapshot);
        }
        let mut stmt = conn.prepare("SELECT revision,value,version FROM durable_document_history WHERE key=?1 AND revision>?2 ORDER BY revision LIMIT ?3")?;
        let rows = stmt.query_map(params![key, after, limit as i64], |r| {
            Ok((
                r.get::<_, u64>(0)?,
                r.get::<_, Option<Vec<u8>>>(1)?,
                r.get::<_, Option<u64>>(2)?,
            ))
        })?;
        let mut result = Vec::new();
        for row in rows {
            let (revision, value, version) = row?;
            let entry = match (value, version) {
                (Some(value), Some(version)) => Some(Entry { value, version }),
                (None, None) => None,
                _ => return Err(Error::Storage(rusqlite::Error::InvalidQuery)),
            };
            result.push((revision, entry));
        }
        Ok(result)
    }

    /// Complete document commits after a revision, bounded by commit count.
    /// Each frame contains every changed document, ordered by storage key.
    pub fn document_commits(&self, after: u64, limit: usize) -> Result<Vec<DocumentCommit>, Error> {
        if limit == 0 || limit > 256 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if after > current {
            return Err(Error::InvalidSnapshot);
        }
        let mut stmt = conn.prepare("SELECT revision,key,value,version FROM durable_document_history WHERE substr(key,1,17)=CAST('durable/document/' AS BLOB) AND revision IN (SELECT DISTINCT revision FROM durable_document_history WHERE substr(key,1,17)=CAST('durable/document/' AS BLOB) AND revision>?1 ORDER BY revision LIMIT ?2) ORDER BY revision,key")?;
        let mut rows = stmt.query(params![after, limit as i64])?;
        let mut commits: Vec<DocumentCommit> = Vec::new();
        while let Some(row) = rows.next()? {
            let revision: u64 = row.get(0)?;
            let key = row.get(1)?;
            let entry = match (
                row.get::<_, Option<Vec<u8>>>(2)?,
                row.get::<_, Option<u64>>(3)?,
            ) {
                (Some(value), Some(version)) => Some(Entry { value, version }),
                (None, None) => None,
                _ => return Err(Error::Storage(rusqlite::Error::InvalidQuery)),
            };
            if commits.last().is_none_or(|frame| frame.0 != revision) {
                commits.push((revision, Vec::new()));
            }
            commits.last_mut().unwrap().1.push((key, entry));
        }
        Ok(commits)
    }

    /// Document revision recorded atomically with a conversation fork record.
    pub fn document_cut(&self, key: &[u8]) -> Result<Option<u64>, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT revision FROM durable_document_cuts WHERE key=?1",
                [key],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Document cut captured for this exact snapshot version. Evidence is
    /// forward-only; older snapshots are not assigned inferred versions.
    pub fn document_cut_for_version(&self, key: &[u8], version: u64) -> Result<Option<u64>, Error> {
        if version > i64::MAX as u64 {
            return Ok(None);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT revision FROM durable_document_cut_versions WHERE key=?1 AND version=?2",
                params![key, version],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// The document revision explicitly checked by the snapshot's commit.
    /// Absence means no tracked fence; legacy records are not backfilled.
    pub fn document_fence_for_version(
        &self,
        key: &[u8],
        version: u64,
    ) -> Result<Option<u64>, Error> {
        if version > i64::MAX as u64 {
            return Ok(None);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT revision FROM durable_document_fence_versions WHERE key=?1 AND version=?2",
                params![key, version],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Bounded, immutable application snapshots in commit order. Missing commit
    /// metadata (including migration seeds) is returned as `None` and must not
    /// be treated as a reconstructible entry boundary.
    pub fn application_history(
        &self,
        key: &[u8],
        limit: usize,
    ) -> Result<Vec<(u64, Option<u64>, Entry)>, Error> {
        if !key.starts_with(b"durable/application-entries/") || limit == 0 || limit > 257 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let mut stmt = conn.prepare("SELECT h.revision,c.sequence,h.value,h.version FROM durable_document_history h LEFT JOIN durable_commit_versions c ON c.key=h.key AND c.version=h.version WHERE h.key=?1 ORDER BY h.revision LIMIT ?2")?;
        let mut rows = stmt.query(params![key, limit as i64])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            let value: Option<Vec<u8>> = row.get(2)?;
            let version: Option<u64> = row.get(3)?;
            let (Some(value), Some(version)) = (value, version) else {
                return Err(Error::InvalidSnapshot);
            };
            result.push((row.get(0)?, row.get(1)?, Entry { value, version }));
        }
        Ok(result)
    }

    /// First tracked put of a key, used to prove a copied log was installed
    /// atomically with conversation creation.
    pub fn first_commit_for_key(&self, key: &[u8]) -> Result<Option<u64>, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT MIN(sequence) FROM durable_commit_versions WHERE key=?1",
            [key],
            |r| r.get(0),
        )?)
    }

    /// First tracked put of a key strictly after a store commit sequence.
    pub fn next_commit_for_key(&self, key: &[u8], after: u64) -> Result<Option<u64>, Error> {
        if after > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT MIN(sequence) FROM durable_commit_versions WHERE key=?1 AND sequence>?2",
            params![key, after],
            |r| r.get(0),
        )?)
    }

    /// Last tracked put of a key strictly before a store commit sequence.
    pub fn previous_commit_for_key(&self, key: &[u8], before: u64) -> Result<Option<u64>, Error> {
        if before > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn
            .query_row(
                "SELECT sequence FROM durable_commit_versions WHERE key=?1 AND sequence<?2 ORDER BY version DESC LIMIT 1",
                params![key, before],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Find the immutable fork snapshot from the last tracked runtime write at
    /// or before `sequence`. A write lacking a matching snapshot fails closed.
    pub fn runtime_snapshot_at(
        &self,
        runtime_key: &[u8],
        snapshot_prefix: &[u8],
        sequence: u64,
    ) -> Result<Option<(u64, Vec<u8>)>, Error> {
        if sequence > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let runtime_sequence: Option<u64> = conn.query_row(
            "SELECT MAX(sequence) FROM durable_commit_versions WHERE key=?1 AND sequence<=?2",
            params![runtime_key, sequence],
            |r| r.get(0),
        )?;
        let Some(runtime_sequence) = runtime_sequence else {
            return Ok(None);
        };
        let mut stmt = conn.prepare("SELECT e.key FROM durable_store_entries e JOIN durable_commit_versions c ON c.key=e.key AND c.version=e.version WHERE substr(e.key,1,?1)=?2 AND c.sequence=?3 LIMIT 2")?;
        let keys = stmt
            .query_map(
                params![
                    snapshot_prefix.len() as i64,
                    snapshot_prefix,
                    runtime_sequence
                ],
                |r| r.get::<_, Vec<u8>>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        if keys.len() != 1 {
            return Ok(None);
        }
        Ok(keys.into_iter().next().map(|key| (runtime_sequence, key)))
    }

    /// Find a unique canonical, twenty-digit snapshot key written with the
    /// specified runtime root commit. Other same-commit snapshot keys are
    /// ignored. The caller must authenticate the matching observer and payload.
    pub fn runtime_canonical_snapshot_at(
        &self,
        runtime_key: &[u8],
        snapshot_prefix: &[u8],
        sequence: u64,
    ) -> Result<Option<Vec<u8>>, Error> {
        if sequence == 0 || sequence > i64::MAX as u64 || snapshot_prefix.is_empty() {
            return Ok(None);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let mut stmt = conn.prepare("SELECT e.key FROM durable_store_entries e JOIN durable_commit_versions c ON c.key=e.key AND c.version=e.version JOIN durable_commit_versions r ON r.key=?1 AND r.sequence=c.sequence WHERE c.sequence=?2 AND substr(e.key,1,?3)=?4 AND length(e.key)=?5")?;
        let rows = stmt.query_map(
            params![
                runtime_key,
                sequence,
                snapshot_prefix.len() as i64,
                snapshot_prefix,
                snapshot_prefix.len() as i64 + 20
            ],
            |row| row.get::<_, Vec<u8>>(0),
        )?;
        let mut found = None;
        for row in rows {
            let key = row?;
            let suffix = &key[snapshot_prefix.len()..];
            let Ok(text) = std::str::from_utf8(suffix) else {
                continue;
            };
            let Ok(observation) = text.parse::<u64>() else {
                continue;
            };
            if observation == 0 || format!("{observation:020}").as_bytes() != suffix {
                continue;
            }
            if found.replace(key).is_some() {
                return Ok(None);
            }
        }
        Ok(found)
    }

    /// Verify that an explicitly selected, currently retained snapshot and a
    /// runtime root were put in the same tracked commit. This does not prove
    /// that the snapshot is authorized by a manifest or that its contents are
    /// correct; the caller must verify those relationships separately. Later
    /// root updates are allowed, but rewriting the selected snapshot invalidates
    /// the proof. The prefix must be the caller's trusted snapshot namespace.
    pub fn runtime_snapshot_exact_at(
        &self,
        runtime_key: &[u8],
        snapshot_prefix: &[u8],
        snapshot_key: &[u8],
        sequence: u64,
    ) -> Result<bool, Error> {
        if sequence > i64::MAX as u64 {
            return Err(Error::InvalidSnapshot);
        }
        if sequence == 0
            || runtime_key.is_empty()
            || snapshot_prefix.is_empty()
            || snapshot_key == runtime_key
            || !snapshot_key.starts_with(snapshot_prefix)
        {
            return Ok(false);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM durable_commit_versions r JOIN durable_store_entries s ON s.key=?2 JOIN durable_commit_versions c ON c.key=s.key AND c.version=s.version WHERE r.key=?1 AND r.sequence=?3 AND c.sequence=r.sequence)",
            params![runtime_key, snapshot_key, sequence],
            |row| row.get(0),
        )?)
    }

    /// Read an application log at a proven history boundary. Older cuts are
    /// rejected because pre-migration log changes were not recorded.
    pub fn application_entries_at(
        &self,
        key: &[u8],
        revision: u64,
    ) -> Result<Option<Entry>, Error> {
        if !key.starts_with(b"durable/application-entries/") {
            return Err(Error::InvalidSnapshot);
        }
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let first: u64 = conn.query_row(
            "SELECT first_revision FROM durable_application_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if revision < first || revision > current {
            return Err(Error::InvalidSnapshot);
        }
        let cap = read_limit(key).map(|v| i64::try_from(v).unwrap_or(i64::MAX));
        let row: Option<(Option<Vec<u8>>, Option<u64>)> = conn.query_row(
            "SELECT CASE WHEN ?3 IS NULL OR length(value)<=?3 THEN value ELSE NULL END,version FROM durable_document_history WHERE key=?1 AND revision<=?2 ORDER BY revision DESC LIMIT 1",
            params![key, revision, cap], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        match row {
            Some((Some(value), Some(version))) => Ok(Some(Entry { value, version })),
            Some((None, None)) | None => Ok(None),
            Some((None, Some(_))) if cap.is_some() => Err(Error::DocumentFrameTooLarge),
            _ => Err(Error::Storage(rusqlite::Error::InvalidQuery)),
        }
    }

    /// Enumerate live document entries at an immutable revision.
    pub fn documents_at(&self, revision: u64) -> Result<Vec<KeyedEntry>, Error> {
        self.entries_at_prefix(revision, b"durable/document/")
    }

    /// Enumerate live fork policies at an immutable revision, including policies
    /// whose document is absent.
    pub fn document_policies_at(&self, revision: u64) -> Result<Vec<KeyedEntry>, Error> {
        self.entries_at_prefix(revision, b"durable/document-policy/")
    }

    /// Enumerate a specific document or fork-policy key prefix at a revision.
    pub fn scoped_documents_at(
        &self,
        revision: u64,
        prefix: &[u8],
    ) -> Result<Vec<KeyedEntry>, Error> {
        if !prefix.starts_with(b"durable/document/")
            && !prefix.starts_with(b"durable/document-policy/")
        {
            return Err(Error::InvalidSnapshot);
        }
        self.entries_at_prefix(revision, prefix)
    }

    fn entries_at_prefix(&self, revision: u64, prefix: &[u8]) -> Result<Vec<KeyedEntry>, Error> {
        let conn = self.connection.lock().map_err(|_| Error::LockPoisoned)?;
        let current: u64 = conn.query_row(
            "SELECT revision FROM durable_document_history_meta WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if revision > current {
            return Err(Error::InvalidSnapshot);
        }
        let cap = read_limit(prefix);
        let sql_cap = cap.map(|v| i64::try_from(v).unwrap_or(i64::MAX));
        let mut stmt = conn.prepare("SELECT CASE WHEN ?3 IS NULL OR length(h.key)<=?3 THEN h.key ELSE NULL END,CASE WHEN ?3 IS NULL OR length(h.value)<=?3 THEN h.value ELSE NULL END,h.version FROM durable_document_history h WHERE substr(h.key,1,length(?2))=?2 AND h.revision=(SELECT max(x.revision) FROM durable_document_history x WHERE x.key=h.key AND x.revision<=?1) AND h.value IS NOT NULL ORDER BY h.key")?;
        let rows = stmt.query_map(params![revision, prefix, sql_cap], |r| {
            Ok((
                r.get::<_, Option<Vec<u8>>>(0)?,
                r.get::<_, Option<Vec<u8>>>(1)?,
                r.get(2)?,
            ))
        })?;
        let mut total = 0usize;
        let mut result = Vec::new();
        for row in rows {
            let (key, value, version) = row?;
            let key = key.ok_or(Error::DocumentFrameTooLarge)?;
            let value = value.ok_or(Error::DocumentFrameTooLarge)?;
            total = total.saturating_add(key.len()).saturating_add(value.len());
            if cap.is_some_and(|cap| total > cap) {
                return Err(Error::DocumentFrameTooLarge);
            }
            result.push((key, Entry { value, version }));
        }
        Ok(result)
    }

    /// All checks are evaluated against the pre-commit state; mutations apply
    /// in order. A failed check rolls back the complete batch.
    pub fn commit(&self, checks: &[Check], mutations: &[Mutation]) -> Result<(), Error> {
        self.commit_with_cancel_check(checks, mutations, None)
    }

    /// The cancellation check must be nonblocking and must not call into the store.
    /// It runs under the connection lock after BEGIN IMMEDIATE and before COMMIT.
    pub fn commit_with_cancel_check(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        is_cancelled: Option<&dyn Fn() -> bool>,
    ) -> Result<(), Error> {
        self.commit_inner(
            checks,
            mutations,
            &[],
            None,
            None,
            is_cancelled.map(CommitValidation::Cancellation),
        )
    }

    /// Replace an eligible inline running model partial with its expiration
    /// record. The original frame version and commit remain the cursor anchor.
    /// The caller owns the clock policy and must supply its observed expiry row.
    pub fn expire_inline_generation_progress(
        &self,
        key: &[u8],
        frame: &Entry,
        terminal: &Entry,
        observation_version: u64,
    ) -> Result<(), Error> {
        self.change_inline_progress(
            key,
            frame,
            terminal,
            Expected::Version(observation_version),
            None,
            InlineProgressClass::Generation,
        )
    }

    /// Persist the first observation of a terminal request for this inline
    /// partial. The raw-frame fence also detects a concurrent retirement that
    /// preserved the frame's original store version.
    pub fn observe_inline_generation_progress(
        &self,
        key: &[u8],
        frame: &Entry,
        terminal: &Entry,
        previous_observation: Option<u64>,
        observed_ms: u64,
    ) -> Result<(), Error> {
        self.change_inline_progress(
            key,
            frame,
            terminal,
            previous_observation.map_or(Expected::Missing, Expected::Version),
            Some(observed_ms),
            InlineProgressClass::Generation,
        )
    }

    /// Expire a previously observed inline running ordinary report or
    /// checkpointable tool report at its original commit position.
    pub fn expire_inline_tool_progress(
        &self,
        key: &[u8],
        frame: &Entry,
        terminal: &Entry,
        observation_version: u64,
    ) -> Result<(), Error> {
        self.change_inline_progress(
            key,
            frame,
            terminal,
            Expected::Version(observation_version),
            None,
            InlineProgressClass::Tool,
        )
    }

    /// Observe terminal evidence for an inline tool report, fenced to the
    /// original bytes even when a concurrent expiry preserves its version.
    pub fn observe_inline_tool_progress(
        &self,
        key: &[u8],
        frame: &Entry,
        terminal: &Entry,
        previous_observation: Option<u64>,
        observed_ms: u64,
    ) -> Result<(), Error> {
        self.change_inline_progress(
            key,
            frame,
            terminal,
            previous_observation.map_or(Expected::Missing, Expected::Version),
            Some(observed_ms),
            InlineProgressClass::Tool,
        )
    }

    fn change_inline_progress(
        &self,
        key: &[u8],
        frame: &Entry,
        terminal: &Entry,
        expected_observation: Expected,
        observed_ms: Option<u64>,
        class: InlineProgressClass,
    ) -> Result<(), Error> {
        let attempt_stream = key.strip_prefix(b"durable/tool-progress-events/");
        let suffix = attempt_stream
            .or_else(|| key.strip_prefix(b"durable/progress-history/"))
            .filter(|suffix| suffix.len() == 26 && suffix[16..18] == *b"/r")
            .ok_or(Error::InvalidSnapshot)?;
        let stream = uuid::Uuid::from_slice(&suffix[..16]).map_err(|_| Error::InvalidSnapshot)?;
        if stream.is_nil() || suffix[18..].iter().all(|byte| *byte == 0) {
            return Err(Error::InvalidSnapshot);
        }
        let original: serde_json::Value =
            serde_json::from_slice(&frame.value).map_err(|_| Error::InvalidSnapshot)?;
        let id = |value: &serde_json::Value| {
            value
                .as_str()
                .and_then(|id| uuid::Uuid::parse_str(id).ok())
                .filter(|id| !id.is_nil())
                .ok_or(Error::InvalidSnapshot)
        };
        let change = if attempt_stream.is_some() {
            if !matches!(class, InlineProgressClass::Tool)
                || !original["expired"].is_null()
                || !original["kind"].is_null()
                || id(&original["attempt"]["attempt_id"])? != stream
                || original["state"]["state"] != "running"
            {
                return Err(Error::InvalidSnapshot);
            }
            &original
        } else {
            if original["version"] != 1
                || original["conversation"] != stream.to_string()
                || !original["generation"].is_null()
                || !original["checkpointable"].is_null()
            {
                return Err(Error::InvalidSnapshot);
            }
            original["changes"]
                .as_array()
                .filter(|changes| changes.len() == 1)
                .map(|changes| &changes[0])
                .ok_or(Error::InvalidSnapshot)?
        };
        let (terminal_key, expiry, settled) = match (class, change["kind"].as_str()) {
            (InlineProgressClass::Tool, None) if attempt_stream.is_some() => {
                let operation = id(&change["attempt"]["operation_id"])?;
                let conversation = id(&change["conversation_id"])?;
                (
                    format!("durable/tool-progress/{stream}").into_bytes(),
                    serde_json::json!({
                        "conversation_id":conversation,
                        "attempt":{"attempt_id":stream,"operation_id":operation},
                        "state":{"state":"running","partial":null},
                        "partial_is_null":false,
                        "expired":true
                    }),
                    progress_checkpoint_finished(&terminal.value)?,
                )
            }
            (InlineProgressClass::Generation, Some("generation"))
                if change["state"]["state"] == "running" =>
            {
                let request = id(&change["request_id"])?;
                (
                    format!("durable/generation-progress/{request}").into_bytes(),
                    serde_json::json!({"kind":"expired_generation", "request_id":request}),
                    progress_checkpoint_finished(&terminal.value)?,
                )
            }
            (InlineProgressClass::Tool, Some("tool")) if change["state"]["state"] == "running" => {
                let attempt = id(&change["attempt"]["attempt_id"])?;
                let operation = id(&change["attempt"]["operation_id"])?;
                (
                    format!("durable/tool-progress/{attempt}").into_bytes(),
                    serde_json::json!({"kind":"expired_tool","attempt":{
                        "attempt_id":attempt,"operation_id":operation
                    }}),
                    progress_checkpoint_finished(&terminal.value)?,
                )
            }
            (InlineProgressClass::Tool, Some("checkpointable_tool")) => {
                let task = id(&change["task"])?;
                let attempt = id(&change["attempt"])?;
                (
                    [b"durable/task/".as_slice(), task.as_bytes()].concat(),
                    serde_json::json!({"kind":"expired_checkpointable_tool","task":task,"attempt":attempt}),
                    task_record::terminal_task_tool(&terminal.value, task),
                )
            }
            _ => return Err(Error::InvalidSnapshot),
        };
        let original_commit = self
            .commit_for_version(key, frame.version)?
            .ok_or(Error::InvalidSnapshot)?;
        if !settled
            || self
                .commit_for_version(&terminal_key, terminal.version)?
                .is_none_or(|commit| commit <= original_commit)
        {
            return Err(Error::InvalidSnapshot);
        }
        let marker = [b"runtime/retention/".as_slice(), key].concat();
        let checks = [
            Check {
                key: key.to_vec(),
                expected: Expected::Version(frame.version),
            },
            Check {
                key: terminal_key.clone(),
                expected: Expected::Version(terminal.version),
            },
            Check {
                key: marker.clone(),
                expected: expected_observation,
            },
        ];
        let (mutation, replacement) = if let Some(observed_ms) = observed_ms {
            let value = serde_json::to_vec(&serde_json::json!({
                "task_version": terminal.version,
                "progress_version": frame.version,
                "observed_ms": observed_ms,
            }))
            .map_err(|_| Error::InvalidSnapshot)?;
            (Mutation::Put { key: marker, value }, None)
        } else {
            let expiration = if attempt_stream.is_some() {
                expiry
            } else {
                serde_json::json!({"version":4,"conversation":stream,"changes":[expiry]})
            };
            let expiration = serde_json::to_vec(&expiration).map_err(|_| Error::InvalidSnapshot)?;
            (Mutation::Delete { key: marker }, Some(expiration))
        };
        self.commit_inner(
            &checks,
            &[mutation],
            &[],
            None,
            Some(InlineProgressExpiry {
                key,
                frame,
                terminal_key,
                terminal,
                replacement,
            }),
            None,
        )
    }

    /// Commit the original atomic batch only if no put under the supplied
    /// prefixes occurred after `boundary`. Deletes alone are not tracked.
    /// The boundary must be obtained from `put_version` after migration.
    pub fn commit_with_prefix_put_fence(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        prefixes: &[&[u8]],
        boundary: u64,
    ) -> Result<(), Error> {
        self.commit_inner(
            checks,
            mutations,
            &[],
            Some((prefixes, boundary)),
            None,
            None,
        )
    }

    /// Commit explicit document acquisitions with ordinary checked mutations.
    pub fn commit_with_task_documents(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        acquisitions: &[TaskDocumentAcquisition],
    ) -> Result<(), Error> {
        self.commit_inner(checks, mutations, acquisitions, None, None, None)
    }

    /// Attempt a checked write without waiting for the writer mutex or SQLite's
    /// writer lock. Check cancellation after acquiring the lock and before commit.
    pub fn try_commit_with_cancel_check(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        is_cancelled: &dyn Fn() -> bool,
    ) -> Result<(), Error> {
        self.commit_inner(
            checks,
            mutations,
            &[],
            None,
            None,
            Some(CommitValidation::TryCancellation(is_cancelled)),
        )
    }

    /// As above, with a graph put fence for scheduler finalization.
    pub fn commit_task_documents_with_prefix_put_fence(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        acquisitions: &[TaskDocumentAcquisition],
        prefixes: &[&[u8]],
        boundary: u64,
    ) -> Result<(), Error> {
        self.commit_task_documents_with_cancel_check(
            checks,
            mutations,
            acquisitions,
            prefixes,
            boundary,
            None,
        )
    }

    /// Check cancellation after SQLite grants the writer lock and again
    /// immediately before COMMIT. The callback runs under the connection lock
    /// and must not call back into the store.
    pub fn commit_task_documents_with_cancel_check(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        acquisitions: &[TaskDocumentAcquisition],
        prefixes: &[&[u8]],
        boundary: u64,
        is_cancelled: Option<&dyn Fn() -> bool>,
    ) -> Result<(), Error> {
        self.commit_inner(
            checks,
            mutations,
            acquisitions,
            Some((prefixes, boundary)),
            None,
            is_cancelled.map(CommitValidation::Cancellation),
        )
    }

    /// Validate immediately after BEGIN IMMEDIATE and again before COMMIT.
    /// Checked deadlines must also hold after the final validation.
    /// An error or panic rolls back the transaction. A caught panic returns
    /// `Error::Storage(rusqlite::Error::UnwindingPanic)`. On an owned store,
    /// the validator can read committed state through the main connection.
    /// Other stores use their single connection and require a non-reentrant
    /// validator. Validators must not write or wait for the active writer.
    pub fn commit_task_documents_with_validation(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        acquisitions: &[TaskDocumentAcquisition],
        prefixes: &[&[u8]],
        boundary: u64,
        validate: Option<&mut CommitValidator<'_>>,
    ) -> Result<(), Error> {
        self.commit_inner(
            checks,
            mutations,
            acquisitions,
            Some((prefixes, boundary)),
            None,
            validate.map(CommitValidation::Callback),
        )
    }

    // Use only while holding the writer connection mutex.
    #[cfg(feature = "experimental-graph-revision")]
    fn graph_protocol_write_scope(&self) -> impl Drop + '_ {
        let active = self
            .writer
            .as_ref()
            .map_or(self.graph_protocol_active.as_ref(), |writer| {
                writer.graph_protocol_active.as_ref()
            });
        struct Reset<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.store(false, std::sync::atomic::Ordering::Release);
            }
        }
        active.store(true, std::sync::atomic::Ordering::Release);
        Reset(active)
    }

    fn commit_inner(
        &self,
        checks: &[Check],
        mutations: &[Mutation],
        acquisitions: &[TaskDocumentAcquisition],
        prefix_fence: Option<(&[&[u8]], u64)>,
        inline_progress_expiry: Option<InlineProgressExpiry<'_>>,
        mut validate: Option<CommitValidation<'_, '_>>,
    ) -> Result<(), Error> {
        let has_validator = validate.is_some();
        let no_wait = matches!(validate, Some(CommitValidation::TryCancellation(_)));
        let try_writer = no_wait
            || (self.writer.is_some() && matches!(validate, Some(CommitValidation::Callback(_))));
        let conn = self.lock_writer(try_writer)?;
        #[cfg(feature = "experimental-graph-revision")]
        let protocol = self.graph_protocol_write_scope();
        // The writer mutex is held across both timeout changes. Restore the
        // ordinary policy even when BEGIN IMMEDIATE returned SQLITE_BUSY.
        if no_wait {
            conn.busy_timeout(Duration::ZERO)?;
        }
        let tx = rusqlite::Transaction::new_unchecked(&conn, TransactionBehavior::Immediate);
        if no_wait {
            conn.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
        }
        let tx = tx.map_err(|error| match &error {
            rusqlite::Error::SqliteFailure(code, _)
                if matches!(
                    code.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                ) =>
            {
                Error::WriteLockBusy(error)
            }
            _ => Error::Storage(error),
        })?;
        let mut panic_payload = None;
        let mut check = |phase| match validate.as_mut() {
            Some(
                CommitValidation::Cancellation(cancel) | CommitValidation::TryCancellation(cancel),
            ) if cancel() => Err(Error::CommitCancelled),
            Some(CommitValidation::Callback(callback)) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(phase))) {
                    Ok(result) => result,
                    Err(payload) => {
                        panic_payload = Some(payload);
                        Err(Error::Storage(rusqlite::Error::UnwindingPanic))
                    }
                }
            }
            _ => Ok(()),
        };
        let result = Self::commit_transaction(
            tx,
            checks,
            mutations,
            acquisitions,
            prefix_fence,
            inline_progress_expiry,
            has_validator.then_some(&mut check as &mut CommitValidator<'_>),
        );
        if let Ok(Some(sequence)) = result {
            self.publish_commit(sequence);
        }
        #[cfg(feature = "experimental-graph-revision")]
        drop(protocol);
        drop(conn);

        // A custom panic payload can run host code when dropped. Run it only
        // after rollback and after releasing the connection.
        if let Some(payload) = panic_payload {
            if let Err(secondary) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
            {
                std::mem::forget(secondary);
            }
        }
        result.map(|_| ())
    }

    fn commit_transaction(
        tx: rusqlite::Transaction<'_>,
        checks: &[Check],
        mutations: &[Mutation],
        acquisitions: &[TaskDocumentAcquisition],
        prefix_fence: Option<(&[&[u8]], u64)>,
        inline_progress_expiry: Option<InlineProgressExpiry<'_>>,
        mut validate: Option<&mut CommitValidator<'_>>,
    ) -> Result<Option<u64>, Error> {
        if let Err(error) = validate
            .as_mut()
            .map_or(Ok(()), |check| check(CommitPhase::WriterLocked))
        {
            tx.rollback()?;
            return Err(error);
        }
        #[cfg(feature = "experimental-graph-revision")]
        validate_owned_reservation(&tx, mutations)?;
        if let Some((prefixes, boundary)) = prefix_fence {
            let current: u64 = tx.query_row(
                "SELECT version FROM durable_store_meta WHERE id=1",
                [],
                |r| r.get(0),
            )?;
            let legacy: u64 = tx.query_row(
                "SELECT legacy_version FROM durable_commit_meta WHERE id=1",
                [],
                |r| r.get(0),
            )?;
            if boundary > current || boundary < legacy {
                return Err(Error::InvalidSnapshot);
            }
            for prefix in prefixes {
                let changed: bool = if let Some(end) = prefix_end(prefix) {
                    tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM durable_commit_versions INDEXED BY durable_commit_versions_by_version WHERE key>=?1 AND key<?2 AND version>?3)",
                        params![prefix, end, boundary], |r| r.get(0),
                    )?
                } else {
                    tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM durable_commit_versions INDEXED BY durable_commit_versions_by_version WHERE key>=?1 AND version>?2)",
                        params![prefix, boundary], |r| r.get(0),
                    )?
                };
                if changed {
                    return Err(Error::Conflict {
                        key: prefix.to_vec(),
                    });
                }
            }
        }
        for check in checks {
            let version: Option<u64> = tx
                .query_row(
                    "SELECT version FROM durable_store_entries WHERE key=?1",
                    [&check.key],
                    |r| r.get(0),
                )
                .optional()?;
            let matches = match check.expected {
                Expected::Missing => version.is_none(),
                Expected::MissingUnchangedSince(boundary)
                | Expected::MissingUnchangedSinceBefore(boundary, _) => {
                    let current: u64 = tx.query_row(
                        "SELECT version FROM durable_store_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    let legacy: u64 = tx.query_row(
                        "SELECT legacy_version FROM durable_commit_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    if boundary > current || boundary < legacy {
                        return Err(Error::InvalidSnapshot);
                    }
                    let changed: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM durable_commit_versions WHERE key=?1 AND version>?2)",
                        params![check.key, boundary],
                        |r| r.get(0),
                    )?;
                    let before = match check.expected {
                        Expected::MissingUnchangedSinceBefore(_, deadline) => {
                            Instant::now() < deadline
                        }
                        _ => true,
                    };
                    version.is_none() && !changed && before
                }
                Expected::MissingBefore(deadline) => version.is_none() && Instant::now() < deadline,
                Expected::PrefixUnchangedSince(boundary) => {
                    let current: u64 = tx.query_row(
                        "SELECT version FROM durable_store_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    let legacy: u64 = tx.query_row(
                        "SELECT legacy_version FROM durable_commit_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    if boundary > current || boundary < legacy {
                        return Err(Error::InvalidSnapshot);
                    }
                    let changed: bool = if let Some(end) = prefix_end(&check.key) {
                        tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_commit_versions INDEXED BY durable_commit_versions_by_version WHERE key>=?1 AND key<?2 AND version>?3)", params![check.key, end, boundary], |r| r.get(0))?
                    } else {
                        tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_commit_versions INDEXED BY durable_commit_versions_by_version WHERE key>=?1 AND version>?2)", params![check.key, boundary], |r| r.get(0))?
                    };
                    !changed
                }
                #[cfg(test)]
                Expected::PrefixMutationsUnchangedSince(boundary) => {
                    if ![
                        b"durable/task/".as_slice(),
                        b"durable/conversation-owner/".as_slice(),
                        b"runtime/conversation/".as_slice(),
                    ]
                    .contains(&check.key.as_slice())
                    {
                        return Err(Error::InvalidSnapshot);
                    }
                    let current: u64 = tx.query_row(
                        "SELECT COALESCE(MAX(revision),0) FROM durable_graph_mutation_history",
                        [],
                        |r| r.get(0),
                    )?;
                    if boundary > current {
                        return Err(Error::InvalidSnapshot);
                    }
                    let changed: bool = if let Some(end) = prefix_end(&check.key) {
                        tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_graph_mutation_history WHERE key>=?1 AND key<?2 AND revision>?3)", params![check.key,end,boundary], |r| r.get(0))?
                    } else {
                        tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_graph_mutation_history WHERE key>=?1 AND revision>?2)", params![check.key,boundary], |r| r.get(0))?
                    };
                    !changed
                }
                #[cfg(any(test, feature = "experimental-graph-scope"))]
                Expected::GraphUnchangedSince { revision, root } => {
                    let current_revision: u64 = tx.query_row(
                        "SELECT COALESCE(MAX(revision),0) FROM durable_graph_history_v2",
                        [],
                        |r| r.get(0),
                    )?;
                    if revision > current_revision {
                        return Err(Error::InvalidSnapshot);
                    }
                    let earliest: Option<u64> = tx.query_row(
                        "SELECT MIN(revision) FROM durable_graph_history_v2",
                        [],
                        |r| r.get(0),
                    )?;
                    if earliest.is_some_and(|first| revision < first.saturating_sub(1)) {
                        return Err(Error::Conflict {
                            key: check.key.clone(),
                        });
                    }
                    // Check row and byte budgets while SQLite holds the same
                    // transaction; never allocate the graph before this check.
                    let (current_count, current_bytes): (u64, u64) = tx.query_row("SELECT COUNT(*),COALESCE(SUM(length(key)+length(value)),0) FROM durable_store_entries WHERE substr(key,1,13)=CAST('durable/task/' AS BLOB) OR substr(key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(key,1,21)=CAST('runtime/conversation/' AS BLOB)", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
                    let (history_count, history_bytes): (u64, u64) = tx.query_row("SELECT COUNT(*),COALESCE(SUM(length(key)+COALESCE(length(before_value),0)+COALESCE(length(after_value),0)),0) FROM durable_graph_history_v2 WHERE revision>?1", [revision], |r| Ok((r.get(0)?,r.get(1)?)))?;
                    if current_count.saturating_add(history_count) > 100_000
                        || current_bytes.saturating_add(history_bytes) > 16 * 1024 * 1024
                    {
                        return Err(Error::Conflict {
                            key: check.key.clone(),
                        });
                    }
                    let mut statement = tx.prepare("SELECT key,value FROM durable_store_entries WHERE substr(key,1,13)=CAST('durable/task/' AS BLOB) OR substr(key,1,27)=CAST('durable/conversation-owner/' AS BLOB) OR substr(key,1,21)=CAST('runtime/conversation/' AS BLOB)")?;
                    let current: Vec<(Vec<u8>, Vec<u8>)> = statement
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<Result<_, _>>()?;
                    let mut statement = tx.prepare("SELECT key,before_value,after_value FROM durable_graph_history_v2 WHERE revision>?1 ORDER BY revision")?;
                    let changes: Vec<graph_scope_prototype::Change> = statement
                        .query_map([revision], |r| {
                            Ok(graph_scope_prototype::Change {
                                key: r.get(0)?,
                                before: r.get(1)?,
                                after: r.get(2)?,
                            })
                        })?
                        .collect::<Result<_, _>>()?;
                    !graph_scope_prototype::changed_scope(root, &current, &changes)
                        .map_err(|_| Error::InvalidSnapshot)?
                }
                Expected::Version(v) => version == Some(v),
                Expected::DocumentRevision(revision) => {
                    let current: u64 = tx.query_row(
                        "SELECT revision FROM durable_document_history_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    current == revision
                }
                Expected::VersionBefore(v, deadline) => {
                    version == Some(v) && Instant::now() < deadline
                }
                Expected::DocumentUnchangedSince(revision) => {
                    if !check.key.starts_with(b"durable/document/")
                        && !check.key.starts_with(b"durable/document-policy/")
                    {
                        return Err(Error::InvalidSnapshot);
                    }
                    let current: u64 = tx.query_row(
                        "SELECT revision FROM durable_document_history_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    if revision > current {
                        return Err(Error::InvalidSnapshot);
                    }
                    let changed: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM durable_document_history WHERE key=?1 AND revision>?2)",
                        params![check.key, revision], |r| r.get(0),
                    )?;
                    !changed
                }
            };
            if !matches {
                return Err(Error::Conflict {
                    key: check.key.clone(),
                });
            }
        }
        document_lifecycle::validate(&tx, mutations)?;
        // Ownership is explicit metadata keyed by the exact document key. No
        // existing scope string is interpreted as a task scope. All validation,
        // candidate resolution, and retirement happen under this write lock.
        let mut owners = std::collections::HashMap::<Vec<u8>, Vec<u8>>::new();
        {
            let mut stmt =
                tx.prepare("SELECT document_key,owner FROM durable_task_document_owners")?;
            let rows = stmt.query_map([], |r| {
                Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Vec<u8>>(1)?))
            })?;
            for row in rows {
                let (doc, owner) = row?;
                if !doc.starts_with(b"durable/document/") || owner.len() != 16 {
                    return Err(Error::InvalidSnapshot);
                }
                owners.insert(doc, owner);
            }
        }
        for acquisition in acquisitions {
            let doc = &acquisition.document_key;
            if !doc.starts_with(b"durable/document/") {
                return Err(Error::InvalidSnapshot);
            }
            if owners.contains_key(doc) {
                return Err(Error::Conflict { key: doc.clone() });
            }
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?1)",
                [doc],
                |r| r.get(0),
            )?;
            if exists {
                return Err(Error::Conflict { key: doc.clone() });
            }
            owners.insert(doc.clone(), acquisition.owner.as_bytes().to_vec());
        }
        let mut task_candidates = std::collections::HashMap::<Vec<u8>, Option<Vec<u8>>>::new();
        for mutation in mutations {
            let (key, value) = match mutation {
                Mutation::Put { key, value } => (key, Some(value.clone())),
                Mutation::Delete { key } => (key, None),
            };
            if let Some(id) = key.strip_prefix(b"durable/task/") {
                if id.len() == 16 && owners.values().any(|owner| owner.as_slice() == id) {
                    task_candidates.insert(id.to_vec(), value);
                }
            }
        }
        // Only touched owners can affect this commit. A corrupt, unrelated
        // legacy task must not prevent independent store operations.
        let mut affected = std::collections::HashSet::<Vec<u8>>::new();
        affected.extend(
            acquisitions
                .iter()
                .map(|item| item.owner.as_bytes().to_vec()),
        );
        affected.extend(task_candidates.keys().cloned());
        for mutation in mutations {
            let key = match mutation {
                Mutation::Put { key, .. } | Mutation::Delete { key } => key,
            };
            let policy_document = key.strip_prefix(b"durable/document-policy/").map(|suffix| {
                let mut document = b"durable/document/".to_vec();
                document.extend_from_slice(suffix);
                document
            });
            if let Some(owner) = owners
                .get(key)
                .or_else(|| policy_document.as_ref().and_then(|doc| owners.get(doc)))
            {
                affected.insert(owner.clone());
            }
        }
        let mut states = std::collections::HashMap::<Vec<u8>, bool>::new();
        for owner in &affected {
            let mut key = b"durable/task/".to_vec();
            key.extend_from_slice(owner);
            let value = match task_candidates.get(owner) {
                Some(value) => value.clone(),
                None => tx
                    .query_row(
                        "SELECT value FROM durable_store_entries WHERE key=?1",
                        [&key],
                        |r| r.get(0),
                    )
                    .optional()?,
            };
            let state = value
                .as_deref()
                .and_then(|value| task_record::terminal(value, owner))
                .ok_or_else(|| Error::Conflict { key: key.clone() })?;
            states.insert(owner.clone(), state);
        }
        // Once a task with acquired documents is terminal, a raw task write
        // cannot resurrect it and thereby reopen its document addresses.
        let mut settling = std::collections::HashSet::new();
        for (owner, candidate) in &task_candidates {
            let mut task_key = b"durable/task/".to_vec();
            task_key.extend_from_slice(owner);
            let previous: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT value FROM durable_store_entries WHERE key=?1",
                    [&task_key],
                    |r| r.get(0),
                )
                .optional()?;
            let previous_terminal =
                match previous.as_deref() {
                    Some(value) => Some(task_record::terminal(value, owner).ok_or_else(|| {
                        Error::Conflict {
                            key: task_key.clone(),
                        }
                    })?),
                    None => None,
                };
            if candidate
                .as_deref()
                .and_then(|value| task_record::terminal(value, owner))
                == Some(true)
                && (previous.is_none() || previous_terminal == Some(false))
            {
                settling.insert(owner.clone());
            }
            if previous_terminal == Some(true)
                && candidate
                    .as_deref()
                    .and_then(|value| task_record::terminal(value, owner))
                    != Some(true)
            {
                return Err(Error::Conflict { key: task_key });
            }
        }
        for acquisition in acquisitions {
            let owner = acquisition.owner.as_bytes().as_slice();
            if states[owner] && !settling.contains(owner) {
                return Err(Error::Conflict {
                    key: acquisition.document_key.clone(),
                });
            }
        }
        let mut effective = Vec::with_capacity(mutations.len());
        let mut owned_policy_writes = std::collections::HashMap::new();
        for mutation in mutations {
            let key = match mutation {
                Mutation::Put { key, .. } | Mutation::Delete { key } => key,
            };
            let policy_document = key.strip_prefix(b"durable/document-policy/").map(|suffix| {
                let mut document = b"durable/document/".to_vec();
                document.extend_from_slice(suffix);
                document
            });
            if let Some(owner) = owners
                .get(key)
                .or_else(|| policy_document.as_ref().and_then(|doc| owners.get(doc)))
            {
                if states[owner] && !settling.contains(owner) {
                    return Err(Error::Conflict { key: key.clone() });
                }
                if policy_document.is_some() {
                    owned_policy_writes.insert(key.as_slice(), effective.len());
                }
                // Keep the mutation in order; a retirement appended below
                // makes the final document state absent in this transaction.
            }
            effective.push(mutation.clone());
        }
        let mut auto_retired = false;
        for (doc, owner) in &owners {
            if task_candidates.contains_key(owner) && states.get(owner) == Some(&true) {
                let exists: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?1)",
                    [doc],
                    |r| r.get(0),
                )?;
                if exists
                    || mutations
                        .iter()
                        .any(|mutation| matches!(mutation, Mutation::Put { key, .. } if key == doc))
                {
                    effective.push(Mutation::Delete { key: doc.clone() });
                    auto_retired = true;
                }
                let policy_key = [
                    b"durable/document-policy/".as_slice(),
                    doc.strip_prefix(b"durable/document/")
                        .ok_or(Error::InvalidSnapshot)?,
                ]
                .concat();
                let staged = owned_policy_writes.get(policy_key.as_slice()).copied();
                if let Some(retired) = document_lifecycle::retirement_policy(
                    &tx,
                    policy_key,
                    staged.map(|index| &effective[index]),
                )? {
                    if let Some(index) = staged {
                        effective[index] = retired;
                    } else {
                        effective.push(retired);
                    }
                    auto_retired = true;
                }
            }
        }
        if auto_retired {
            document_lifecycle::validate(&tx, &effective)?;
        }
        #[cfg(feature = "experimental-graph-revision")]
        {
            let revisions = graph_revision::affected(&tx, &effective)?;
            effective.extend(revisions.into_iter().map(|key| Mutation::Put {
                key,
                value: vec![1],
            }));
        }
        let mutations = effective.as_slice();
        for acquisition in acquisitions {
            tx.execute(
                "INSERT INTO durable_task_document_owners(document_key,owner) VALUES(?1,?2)",
                params![
                    &acquisition.document_key,
                    acquisition.owner.as_bytes().as_slice()
                ],
            )?;
        }
        let sequence = if mutations.is_empty() && acquisitions.is_empty() {
            None
        } else {
            let previous: i64 = tx.query_row(
                "SELECT sequence FROM durable_commit_meta WHERE id=1",
                [],
                |r| r.get(0),
            )?;
            let next = previous.checked_add(1).ok_or(Error::VersionExhausted)?;
            tx.execute(
                "UPDATE durable_commit_meta SET sequence=?1 WHERE id=1",
                [next],
            )?;
            Some(next)
        };
        let document_changed = mutations.iter().any(|mutation| match mutation {
            Mutation::Put { key, .. } | Mutation::Delete { key } => {
                key.starts_with(b"durable/document/")
                    || key.starts_with(b"durable/document-policy/")
                    || key.starts_with(b"durable/application-entries/")
            }
        });
        let revision = if document_changed {
            let previous: i64 = tx.query_row(
                "SELECT revision FROM durable_document_history_meta WHERE id=1",
                [],
                |r| r.get(0),
            )?;
            let next = previous.checked_add(1).ok_or(Error::VersionExhausted)?;
            tx.execute(
                "UPDATE durable_document_history_meta SET revision=?1 WHERE id=1",
                [next],
            )?;
            Some(next)
        } else {
            None
        };
        if let (Some(revision), Some(sequence)) = (revision, sequence) {
            tx.execute(
                "INSERT INTO durable_document_commit_sequences(revision,sequence) VALUES(?1,?2)",
                params![revision, sequence],
            )?;
        }
        for mutation in mutations {
            match mutation {
                Mutation::Put { key, value } => {
                    let version: i64 = tx.query_row(
                        "SELECT version FROM durable_store_meta WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    let version = version.checked_add(1).ok_or(Error::VersionExhausted)?;
                    tx.execute(
                        "UPDATE durable_store_meta SET version=?1 WHERE id=1",
                        [version],
                    )?;
                    let shared = shared_chunks::share(&tx, key, value)?;
                    let value = shared.as_ref().unwrap_or(value);
                    tx.execute("INSERT INTO durable_store_entries(key,value,version) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET value=excluded.value,version=excluded.version", params![key, value, version])?;
                    tx.execute("INSERT INTO durable_commit_versions(key,version,sequence) VALUES(?1,?2,?3)", params![key, version, sequence])?;
                }
                Mutation::Delete { key } => {
                    tx.execute("DELETE FROM durable_store_entries WHERE key=?1", [key])?;
                }
            }
            let key = match mutation {
                Mutation::Put { key, .. } | Mutation::Delete { key } => key,
            };
            if key.starts_with(b"durable/document/")
                || key.starts_with(b"durable/document-policy/")
                || key.starts_with(b"durable/application-entries/")
            {
                // Upsert accommodates raw batches that mutate the same key more
                // than once: the snapshot represents the final committed state.
                tx.execute("INSERT INTO durable_document_history(key,revision,value,version) VALUES(?1,?2,(SELECT value FROM durable_store_entries WHERE key=?1),(SELECT version FROM durable_store_entries WHERE key=?1)) ON CONFLICT(key,revision) DO UPDATE SET value=excluded.value,version=excluded.version", params![key, revision])?;
            }
        }
        if let Some(revision) = revision {
            // A task's final state and all of its ancestors' writes are visible
            // here, even when creation and the first document share one commit.
            let mut conversations = std::collections::HashMap::new();
            for mutation in mutations {
                let key = match mutation {
                    Mutation::Put { key, .. } | Mutation::Delete { key } => key,
                };
                let Some(owner) = owners.get(key) else {
                    continue;
                };
                let conversation = match conversations.entry(owner) {
                    std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let id =
                            uuid::Uuid::from_slice(owner).map_err(|_| Error::InvalidSnapshot)?;
                        *entry.insert(task_record::conversation(&tx, id)?)
                    }
                };
                if let Some(conversation) = conversation {
                    tx.execute(
                        "INSERT OR IGNORE INTO durable_task_document_history_routes(conversation,revision,key)
                         VALUES(?1,?2,?3)",
                        params![conversation.as_bytes(), revision, key],
                    )?;
                }
            }
        }
        // Capture the post-mutation revision in the same transaction as every
        // conversation snapshot, even when the document batch is appended later.
        let document_fence = checks.iter().find_map(|check| match check.expected {
            Expected::DocumentRevision(revision) => Some(revision),
            _ => None,
        });
        for mutation in mutations {
            if let Mutation::Put { key, .. } = mutation {
                if key.starts_with(b"runtime/fork/") {
                    tx.execute("INSERT OR IGNORE INTO durable_document_cuts(key,revision) SELECT ?1,revision FROM durable_document_history_meta WHERE id=1", [key])?;
                    tx.execute("INSERT OR IGNORE INTO durable_document_cut_versions(key,version,revision) SELECT ?1,e.version,m.revision FROM durable_store_entries e CROSS JOIN durable_document_history_meta m WHERE e.key=?1 AND m.id=1", [key])?;
                    if let Some(revision) = document_fence {
                        tx.execute("INSERT OR IGNORE INTO durable_document_fence_versions(key,version,revision) SELECT ?1,version,?2 FROM durable_store_entries WHERE key=?1", params![key, revision])?;
                    }
                }
            }
        }
        if let Some(expiry) = inline_progress_expiry {
            let current: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM durable_store_entries
                 WHERE key=?1 AND version=?2 AND value=?3)
                 AND EXISTS(SELECT 1 FROM durable_store_entries WHERE key=?4 AND version=?5 AND value=?6)",
                params![
                    expiry.key, expiry.frame.version, expiry.frame.value,
                    expiry.terminal_key, expiry.terminal.version, expiry.terminal.value,
                ],
                |row| row.get(0),
            )?;
            if !current {
                return Err(Error::Conflict {
                    key: expiry.key.to_vec(),
                });
            }
            if let Some(replacement) = expiry.replacement {
                tx.execute(
                    "UPDATE durable_store_entries SET value=?1 WHERE key=?2",
                    params![replacement, expiry.key],
                )?;
            }
        }
        // Recheck time after assembling writes, while still holding the write lock.
        // A failure drops the transaction and rolls back every mutation.
        // Scan the batch before the final cancellation check. After it
        // succeeds, the only remaining check before COMMIT is one clock read.
        let deadline_checks = || {
            checks.iter().filter_map(|check| match check.expected {
                Expected::VersionBefore(_, deadline)
                | Expected::MissingBefore(deadline)
                | Expected::MissingUnchangedSinceBefore(_, deadline) => {
                    Some((deadline, &check.key))
                }
                _ => None,
            })
        };
        let earliest_deadline = deadline_checks().min_by_key(|(deadline, _)| *deadline);
        let check_deadlines = || {
            let Some((deadline, earliest_key)) = earliest_deadline else {
                return Ok(());
            };
            let now = Instant::now();
            if now < deadline {
                return Ok(());
            }
            // Keep reporting the first failed check in batch order.
            let key = deadline_checks()
                .find_map(|(deadline, key)| (now >= deadline).then_some(key))
                .unwrap_or(earliest_key);
            Err(Error::Conflict { key: key.clone() })
        };
        check_deadlines()?;
        if let Some(check) = validate {
            if let Err(error) = check(CommitPhase::BeforeCommit) {
                tx.rollback()?;
                return Err(error);
            }
            check_deadlines()?;
        }
        tx.commit()?;
        Ok(sequence.map(|sequence| sequence as u64))
    }
}

fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(byte) = end.pop() {
        if byte != u8::MAX {
            end.push(byte + 1);
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod document_history_tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn owned_commit_validator_can_read_committed_state_under_writer_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let owner = owner::OwnedStore::open(&path).unwrap();
        let store = owner.store();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"guarded/profile".to_vec(),
                    value: b"committed".to_vec(),
                }],
            )
            .unwrap();
        let before = store.put_version().unwrap();
        let mut updates = store.subscribe_commits().unwrap();
        let sequence = updates.current();
        let contender = Connection::open(&path).unwrap();
        contender.busy_timeout(Duration::ZERO).unwrap();
        let mut phases = Vec::new();
        let mut validate = |phase| {
            assert!(matches!(
                contender.execute_batch("BEGIN IMMEDIATE"),
                Err(rusqlite::Error::SqliteFailure(code, _))
                    if code.code == rusqlite::ErrorCode::DatabaseBusy
            ));
            // Check before the blocking read so the regression fails without hanging.
            assert!(store.connection.try_lock().is_ok());
            assert_eq!(store.get(b"guarded/profile")?.unwrap().value, b"committed");
            assert!(store.get(b"guarded/candidate")?.is_none());
            phases.push(phase);
            Ok(())
        };
        store
            .commit_task_documents_with_validation(
                &[],
                &[Mutation::Put {
                    key: b"guarded/candidate".to_vec(),
                    value: b"value".to_vec(),
                }],
                &[],
                &[b"guarded/"],
                before,
                Some(&mut validate),
            )
            .unwrap();
        assert!(matches!(
            phases.as_slice(),
            [CommitPhase::WriterLocked, CommitPhase::BeforeCommit]
        ));
        assert_eq!(
            store.get(b"guarded/candidate").unwrap().unwrap().value,
            b"value"
        );
        assert_eq!(updates.current(), sequence + 1);
    }

    #[cfg(unix)]
    #[test]
    fn owned_writers_wait_for_sqlite_without_blocking_reads() {
        use std::cell::RefCell;
        use std::sync::mpsc;

        const WAIT_LIMIT: Duration = Duration::from_secs(5);
        type WriterWait = (mpsc::Sender<()>, mpsc::Receiver<()>);
        thread_local! {
            static WRITER_WAIT: RefCell<Option<WriterWait>> = const { RefCell::new(None) };
        }

        fn wait_for_release(_: i32) -> bool {
            WRITER_WAIT.with(|state| {
                state.borrow_mut().take().is_some_and(|(entered, release)| {
                    entered.send(()).is_ok() && release.recv_timeout(WAIT_LIMIT).is_ok()
                })
            })
        }

        fn check_writer(write: impl FnOnce(&Store) -> Result<(), Error> + Send) {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let owner = owner::OwnedStore::open(&path).unwrap();
            let store = owner.store();
            store
                .commit(
                    &[],
                    &[Mutation::Put {
                        key: b"guarded/profile".to_vec(),
                        value: b"committed".to_vec(),
                    }],
                )
                .unwrap();
            let before = store.put_version().unwrap();
            let external_writer = Connection::open(&path).unwrap();
            external_writer.execute_batch("BEGIN IMMEDIATE").unwrap();
            store
                .lock_writer(false)
                .unwrap()
                .busy_handler(Some(wait_for_release))
                .unwrap();

            std::thread::scope(|scope| {
                let (waiting, entered) = mpsc::channel();
                let (release, released) = mpsc::channel();
                let writer = scope.spawn(move || {
                    WRITER_WAIT.with(|state| *state.borrow_mut() = Some((waiting, released)));
                    write(store)
                });

                // The writer is inside SQLite's busy handler with its connection locked.
                entered.recv_timeout(WAIT_LIMIT).unwrap();
                assert!(store.connection.try_lock().is_ok());
                assert_eq!(
                    store.get(b"guarded/profile").unwrap().unwrap().value,
                    b"committed"
                );
                let mut validated = false;
                let mut validate = |_| {
                    validated = true;
                    Ok(())
                };
                assert!(matches!(
                    store.commit_task_documents_with_validation(
                        &[],
                        &[],
                        &[],
                        &[b"guarded/"],
                        before,
                        Some(&mut validate),
                    ),
                    Err(Error::WriteLockBusy(_))
                ));
                assert!(!validated);

                external_writer.execute_batch("ROLLBACK").unwrap();
                release.send(()).unwrap();
                writer.join().unwrap().unwrap();
            });
        }

        check_writer(|store| {
            store.commit(
                &[],
                &[Mutation::Put {
                    key: b"guarded/other".to_vec(),
                    value: b"written".to_vec(),
                }],
            )?;
            assert!(store.get(b"guarded/other")?.is_some());
            Ok(())
        });
        check_writer(|store| {
            let candidates = store.packing_candidates(
                b"durable/transcript/entry/",
                0,
                store.put_version()?,
                None,
                1,
            )?;
            assert!(candidates.is_empty());
            Ok(())
        });
    }

    #[test]
    fn missing_before_deadline_is_checked_after_commit_validator() {
        let store = Store::memory().unwrap();
        let before = store.put_version().unwrap();
        let mut updates = store.subscribe_commits().unwrap();
        let sequence = updates.current();
        let key = b"guarded/candidate".to_vec();
        let deadline = Instant::now() + Duration::from_millis(500);
        let mut reached_before_commit = false;
        let mut validate = |phase| {
            if matches!(phase, CommitPhase::BeforeCommit) {
                assert!(Instant::now() < deadline);
                reached_before_commit = true;
                std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
            }
            Ok(())
        };
        // The earliest deadline need not be the first or last check.
        let later = deadline + Duration::from_secs(60);
        let result = store.commit_task_documents_with_validation(
            &[
                Check {
                    key: b"guarded/earlier".to_vec(),
                    expected: Expected::MissingBefore(later),
                },
                Check {
                    key: key.clone(),
                    expected: Expected::MissingBefore(deadline),
                },
                Check {
                    key: b"guarded/later".to_vec(),
                    expected: Expected::MissingBefore(later),
                },
            ],
            &[Mutation::Put {
                key: key.clone(),
                value: b"value".to_vec(),
            }],
            &[],
            &[b"guarded/"],
            before,
            Some(&mut validate),
        );

        assert!(reached_before_commit);
        assert!(matches!(result, Err(Error::Conflict { key: conflict }) if conflict == key));
        assert_eq!(store.put_version().unwrap(), before);
        assert_eq!(updates.current(), sequence);
        assert!(store.get(&key).unwrap().is_none());
    }

    #[test]
    fn expired_commit_deadlines_report_first_failed_check_in_batch_order() {
        let store = Store::memory().unwrap();
        let before = store.put_version().unwrap();
        let mut updates = store.subscribe_commits().unwrap();
        let sequence = updates.current();
        let first_key = b"guarded/first".to_vec();
        let earlier_deadline = Instant::now() + Duration::from_millis(500);
        let later_deadline = earlier_deadline + Duration::from_millis(10);
        let mut reached_before_commit = false;
        let mut validate = |phase| {
            if matches!(phase, CommitPhase::BeforeCommit) {
                assert!(Instant::now() < earlier_deadline);
                reached_before_commit = true;
                std::thread::sleep(later_deadline.saturating_duration_since(Instant::now()));
            }
            Ok(())
        };

        let result = store.commit_task_documents_with_validation(
            &[
                Check {
                    key: first_key.clone(),
                    expected: Expected::MissingBefore(later_deadline),
                },
                Check {
                    key: b"guarded/second".to_vec(),
                    expected: Expected::MissingUnchangedSinceBefore(before, earlier_deadline),
                },
            ],
            &[Mutation::Put {
                key: first_key.clone(),
                value: b"value".to_vec(),
            }],
            &[],
            &[b"guarded/"],
            before,
            Some(&mut validate),
        );

        assert!(reached_before_commit);
        assert!(matches!(result, Err(Error::Conflict { key }) if key == first_key));
        assert_eq!(store.put_version().unwrap(), before);
        assert_eq!(updates.current(), sequence);
        assert!(store.get(&first_key).unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn owned_commit_validator_panic_rolls_back_and_leaves_both_connections_usable() {
        let dir = tempfile::tempdir().unwrap();
        let owner = owner::OwnedStore::open(dir.path().join("db")).unwrap();
        let store = owner.store();
        let before = store.put_version().unwrap();
        let mut updates = store.subscribe_commits().unwrap();
        let sequence = updates.current();
        let mutation = Mutation::Put {
            key: b"guarded/candidate".to_vec(),
            value: b"value".to_vec(),
        };
        let mut validate = |phase| {
            if matches!(phase, CommitPhase::BeforeCommit) {
                panic!("injected validator panic after staging mutations");
            }
            Ok(())
        };
        assert!(matches!(
            store.commit_task_documents_with_validation(
                &[],
                std::slice::from_ref(&mutation),
                &[],
                &[b"guarded/"],
                before,
                Some(&mut validate),
            ),
            Err(Error::Storage(rusqlite::Error::UnwindingPanic))
        ));
        assert_eq!(store.put_version().unwrap(), before);
        assert_eq!(updates.current(), sequence);
        assert!(store.get(b"guarded/candidate").unwrap().is_none());

        store
            .commit_task_documents_with_validation(
                &[],
                &[mutation],
                &[],
                &[b"guarded/"],
                before,
                Some(&mut |_| Ok(())),
            )
            .unwrap();
        assert_eq!(
            store.get(b"guarded/candidate").unwrap().unwrap().value,
            b"value"
        );
        assert_eq!(updates.current(), sequence + 1);
    }

    #[test]
    fn cancellation_during_sqlite_writer_wait_prevents_commit() {
        // SQLite calls this on the thread inside BEGIN IMMEDIATE. Releasing the
        // competing writer here makes the original BEGIN succeed after waiting.
        thread_local! {
            static WRITER: std::cell::RefCell<Option<Connection>> =
                const { std::cell::RefCell::new(None) };
        }
        fn release_writer(_: i32) -> bool {
            WRITER.with(|writer| {
                writer
                    .borrow_mut()
                    .take()
                    .is_some_and(|connection| connection.execute_batch("ROLLBACK").is_ok())
            })
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let before = store.put_version().unwrap();
        let writer = Connection::open(&path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        WRITER.with(|slot| *slot.borrow_mut() = Some(writer));
        store
            .connection
            .lock()
            .unwrap()
            .busy_handler(Some(release_writer))
            .unwrap();
        let is_cancelled = || WRITER.with(|writer| writer.borrow().is_none());
        assert!(!is_cancelled());
        assert!(matches!(
            store.commit_with_cancel_check(
                &[],
                &[Mutation::Put {
                    key: b"cancelled".to_vec(),
                    value: b"value".to_vec(),
                }],
                Some(&is_cancelled),
            ),
            Err(Error::CommitCancelled)
        ));
        assert!(is_cancelled());
        assert_eq!(store.put_version().unwrap(), before);
        assert!(store.get(b"cancelled").unwrap().is_none());
    }

    #[test]
    fn cancellation_before_commit_rolls_back_writes_and_version() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("db")).unwrap();
        let before = store.put_version().unwrap();
        let mutation = Mutation::Put {
            key: b"cancelled".to_vec(),
            value: b"value".to_vec(),
        };
        let checks = std::cell::Cell::new(0);
        let cancel_at_commit = || {
            checks.set(checks.get() + 1);
            checks.get() == 2
        };
        assert!(matches!(
            store.commit_task_documents_with_cancel_check(
                &[],
                std::slice::from_ref(&mutation),
                &[],
                &[b"cancelled"],
                before,
                Some(&cancel_at_commit),
            ),
            Err(Error::CommitCancelled)
        ));
        assert_eq!(checks.get(), 2);
        assert_eq!(store.put_version().unwrap(), before);
        assert!(store.get(b"cancelled").unwrap().is_none());
        store.commit(&[], &[mutation]).unwrap();
        assert_eq!(store.get(b"cancelled").unwrap().unwrap().value, b"value");
    }

    #[test]
    fn snapshot_stages_results_and_reads_live_key_at_same_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let other = Store::open(&path).unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"live".to_vec(),
                    value: b"old".to_vec(),
                }],
            )
            .unwrap();
        let boundary = store.put_version().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"p/a".to_vec(),
                    value: b"first".to_vec(),
                }],
            )
            .unwrap();
        let staged = store
            .with_read_snapshot(|snapshot| -> Result<_, Error> {
                let mut changes = Vec::new();
                let next = snapshot.visit_current_prefix_puts_bounded(
                    b"p/",
                    boundary,
                    32,
                    32,
                    |key, entry| -> Result<(), Error> {
                        other.commit(
                            &[],
                            &[
                                Mutation::Delete {
                                    key: b"live".to_vec(),
                                },
                                Mutation::Put {
                                    key: b"p/a".to_vec(),
                                    value: b"later".to_vec(),
                                },
                            ],
                        )?;
                        changes.push((key, entry.value));
                        Ok(())
                    },
                )?;
                let live = snapshot.get_bounded(b"live", 32)?.unwrap().value;
                let mut full = Vec::new();
                snapshot.visit_prefixes_bounded(
                    &[(b"p/", 32, 32)],
                    |_, entry| -> Result<(), Error> {
                        full.push(entry.value);
                        Ok(())
                    },
                )?;
                Ok((next, changes, live, full))
            })
            .unwrap();
        assert_eq!(staged.1, vec![(b"p/a".to_vec(), b"first".to_vec())]);
        assert_eq!(staged.2, b"old");
        assert_eq!(staged.3, vec![b"first".to_vec()]);
        assert!(store.get(b"live").unwrap().is_none());
        let mut cache = vec![b"prior".to_vec()];
        let result = store.with_read_snapshot(|snapshot| -> Result<Vec<Vec<u8>>, Error> {
            let mut staged = Vec::new();
            snapshot.visit_prefixes_bounded(
                &[(b"p/", 32, 32)],
                |_, entry| -> Result<(), Error> {
                    staged.push(entry.value);
                    Ok(())
                },
            )?;
            snapshot.get_bounded(b"p/a", 1)?;
            Ok(staged)
        });
        if let Ok(staged) = result {
            cache = staged;
        }
        assert_eq!(cache, vec![b"prior".to_vec()]);
    }

    #[test]
    fn indexed_current_puts_share_snapshot_and_handle_recreation_and_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let other = Store::open(&path).unwrap();
        let put = |s: &Store, key: &[u8], value: &[u8]| {
            s.commit(
                &[],
                &[Mutation::Put {
                    key: key.to_vec(),
                    value: value.to_vec(),
                }],
            )
            .unwrap()
        };
        put(&store, b"p/a", b"first");
        let boundary = store.put_version().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Delete {
                    key: b"p/a".to_vec(),
                }],
            )
            .unwrap();
        put(&store, b"p/a", b"recreated");
        put(&store, b"p/b", b"before");
        put(&store, b"other", b"ignored");
        let mut seen = Vec::new();
        let next = store
            .visit_current_prefix_puts_bounded(
                b"p/",
                boundary,
                32,
                32,
                |key, entry| -> Result<(), Error> {
                    if key == b"p/a" {
                        put(&other, b"p/b", b"after");
                    }
                    seen.push((key, entry.value));
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            seen,
            vec![
                (b"p/a".to_vec(), b"recreated".to_vec()),
                (b"p/b".to_vec(), b"before".to_vec())
            ]
        );
        seen.clear();
        store
            .visit_current_prefix_puts_bounded(
                b"p/",
                next,
                32,
                32,
                |key, entry| -> Result<(), Error> {
                    seen.push((key, entry.value));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(seen, vec![(b"p/b".to_vec(), b"after".to_vec())]);
        let before_gap = store.put_version().unwrap();
        put(&other, b"unrelated", b"value");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "DELETE FROM durable_commit_versions WHERE version=?1",
            [before_gap + 1],
        )
        .unwrap();
        let mut called = false;
        assert_eq!(
            store
                .visit_current_prefix_puts_bounded(
                    b"p/",
                    before_gap,
                    32,
                    32,
                    |_, _| -> Result<(), Error> {
                        called = true;
                        Ok(())
                    }
                )
                .unwrap(),
            None
        );
        assert!(!called);
        let fallback = store
            .with_read_snapshot(|snapshot| -> Result<_, Error> {
                let mut rows = Vec::new();
                let changes = snapshot.visit_current_prefix_puts_bounded(
                    b"p/",
                    before_gap,
                    32,
                    32,
                    |_, _| -> Result<(), Error> { panic!("gap must be detected before callbacks") },
                )?;
                if changes.is_none() {
                    snapshot.visit_prefixes_bounded(
                        &[(b"p/", 32, 32)],
                        |key, entry| -> Result<(), Error> {
                            rows.push((key, entry.value));
                            Ok(())
                        },
                    )?;
                }
                Ok((snapshot.put_version()?, rows))
            })
            .unwrap();
        assert_eq!(fallback.0, before_gap + 1);
        assert_eq!(
            fallback.1,
            vec![
                (b"p/a".to_vec(), b"recreated".to_vec()),
                (b"p/b".to_vec(), b"after".to_vec())
            ]
        );
    }

    #[test]
    fn indexed_current_puts_apply_bounds_and_do_not_report_deletes() {
        let store = Store::memory().unwrap();
        let boundary = store.put_version().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"p/a".to_vec(),
                    value: vec![0; 64],
                }],
            )
            .unwrap();
        let err = store
            .visit_current_prefix_puts_bounded(
                b"p/",
                boundary,
                32,
                16,
                |_, _| -> Result<(), Error> { panic!("oversized value was delivered") },
            )
            .unwrap_err();
        assert!(matches!(err, Error::InvalidSnapshot));
        let after_put = store.put_version().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Delete {
                    key: b"p/a".to_vec(),
                }],
            )
            .unwrap();
        let mut called = false;
        assert_eq!(
            store
                .visit_current_prefix_puts_bounded(
                    b"p/",
                    after_put,
                    32,
                    16,
                    |_, _| -> Result<(), Error> {
                        called = true;
                        Ok(())
                    }
                )
                .unwrap(),
            Some(after_put)
        );
        assert!(!called);
    }

    #[test]
    fn streaming_prefixes_share_snapshot_during_concurrent_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let other = Store::open(&path).unwrap();
        store
            .commit(
                &[],
                &[
                    Mutation::Put {
                        key: b"a/one".to_vec(),
                        value: b"old-a".to_vec(),
                    },
                    Mutation::Put {
                        key: b"b/two".to_vec(),
                        value: b"old-b".to_vec(),
                    },
                ],
            )
            .unwrap();
        let mut seen = Vec::new();
        store
            .visit_prefixes_bounded(
                &[(b"a/", 64, 64), (b"b/", 64, 64)],
                |key, entry| -> Result<(), Error> {
                    if key == b"a/one" {
                        other.commit(
                            &[],
                            &[Mutation::Put {
                                key: b"b/two".to_vec(),
                                value: b"new-b".to_vec(),
                            }],
                        )?;
                    }
                    seen.push((key, entry.value));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            seen,
            vec![
                (b"a/one".to_vec(), b"old-a".to_vec()),
                (b"b/two".to_vec(), b"old-b".to_vec())
            ]
        );
        assert_eq!(store.get(b"b/two").unwrap().unwrap().value, b"new-b");
    }

    #[test]
    fn scoped_read_limits_cover_pages_and_restore_out_of_order() {
        let db = Store::memory().unwrap();
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: b"test/head".to_vec(),
                    value: b"1234".to_vec(),
                },
                Mutation::Put {
                    key: b"test/record".to_vec(),
                    value: b"12345".to_vec(),
                },
            ],
        )
        .unwrap();
        let outer = BoundedReadScope::enter(&[b"test/"], 6);
        let inner = BoundedReadScope::enter(&[b"test/"], 4);
        drop(outer);
        assert!(matches!(
            db.get(b"test/record"),
            Err(Error::DocumentFrameTooLarge)
        ));
        assert!(matches!(
            db.page_with_metadata(b"test/head", b"test/r", b"test/", 2),
            Err(Error::DocumentFrameTooLarge)
        ));
        drop(inner);
        assert_eq!(db.get(b"test/record").unwrap().unwrap().value, b"12345");
        assert_eq!(
            db.page_with_metadata(b"test/head", b"test/r", b"test/", 2)
                .unwrap()
                .1
                .len(),
            1
        );
    }

    #[test]
    fn missing_unchanged_since_detects_exact_key_aba_and_deadline() {
        let db = Store::memory().unwrap();
        let boundary = db.put_version().unwrap();
        let key = b"durable/task/observed".to_vec();
        let other = b"durable/task/other".to_vec();
        let check = Check {
            key: key.clone(),
            expected: Expected::MissingUnchangedSince(boundary),
        };
        db.commit(
            &[],
            &[Mutation::Put {
                key: other,
                value: vec![1],
            }],
        )
        .unwrap();
        db.commit(std::slice::from_ref(&check), &[]).unwrap();
        db.commit(
            &[],
            &[Mutation::Put {
                key: key.clone(),
                value: vec![1],
            }],
        )
        .unwrap();
        db.commit(&[], &[Mutation::Delete { key: key.clone() }])
            .unwrap();
        assert!(matches!(
            db.commit(std::slice::from_ref(&check), &[]),
            Err(Error::Conflict { .. })
        ));
        let current = db.put_version().unwrap();
        let expired = Check {
            key: key.clone(),
            expected: Expected::MissingUnchangedSinceBefore(current, Instant::now()),
        };
        assert!(matches!(
            db.commit(&[expired], &[]),
            Err(Error::Conflict { .. })
        ));
        let future = Check {
            key,
            expected: Expected::MissingUnchangedSince(current + 1),
        };
        assert!(matches!(
            db.commit(&[future], &[]),
            Err(Error::InvalidSnapshot)
        ));
    }

    #[test]
    fn missing_unchanged_check_detects_same_commit_aba() {
        let db = Store::memory().unwrap();
        let key = vec![0, 255, 0];
        let boundary = db.put_version().unwrap();
        db.commit(
            &[],
            &[Mutation::Put {
                key: b"other".to_vec(),
                value: vec![],
            }],
        )
        .unwrap();
        let check = Check {
            key: key.clone(),
            expected: Expected::MissingUnchangedSince(boundary),
        };
        db.commit(std::slice::from_ref(&check), &[]).unwrap();
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: key.clone(),
                    value: vec![1],
                },
                Mutation::Delete { key: key.clone() },
            ],
        )
        .unwrap();
        assert!(matches!(db.commit(&[check], &[]), Err(Error::Conflict { key: k }) if k == key));
    }

    #[test]
    fn next_key_commit_skips_unrelated_writes_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let put = |key: &[u8]| Mutation::Put {
            key: key.to_vec(),
            value: vec![1],
        };
        store.commit(&[], &[put(b"root")]).unwrap();
        let first = store
            .commit_for_version(b"root", store.get(b"root").unwrap().unwrap().version)
            .unwrap()
            .unwrap();
        store.commit(&[], &[put(b"other")]).unwrap();
        store.commit(&[], &[put(b"root")]).unwrap();
        let second = store
            .commit_for_version(b"root", store.get(b"root").unwrap().unwrap().version)
            .unwrap()
            .unwrap();
        assert_eq!(
            store.next_commit_for_key(b"root", first).unwrap(),
            Some(second)
        );
        assert_eq!(store.next_commit_for_key(b"root", second).unwrap(), None);
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(
            reopened.next_commit_for_key(b"root", first).unwrap(),
            Some(second)
        );
        assert!(matches!(
            reopened.next_commit_for_key(b"root", u64::MAX),
            Err(Error::InvalidSnapshot)
        ));
    }

    #[cfg(not(feature = "experimental-graph-revision"))]
    #[test]
    fn disabled_runtime_rejects_protected_database_before_migration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("protected.sqlite");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE durable_graph_protocol(id INTEGER PRIMARY KEY, version INTEGER NOT NULL); INSERT INTO durable_graph_protocol VALUES(1,1);").unwrap();
        drop(conn);
        assert!(matches!(
            Store::open(&path),
            Err(Error::IncompatibleGraphProtocol)
        ));
        let conn = rusqlite::Connection::open(&path).unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='durable_store_entries'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0, "incompatible open must not migrate the database");
    }

    #[test]
    fn prefix_put_fence_is_atomic_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        let boundary = store.put_version().unwrap();
        let prefixes: &[&[u8]] = &[b"tasks/"];
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"other/key".to_vec(),
                    value: vec![1],
                }],
            )
            .unwrap();
        store
            .commit_with_prefix_put_fence(&[], &[], prefixes, boundary)
            .unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"tasks/child".to_vec(),
                    value: vec![2],
                }],
            )
            .unwrap();
        store
            .commit(
                &[],
                &[Mutation::Delete {
                    key: b"tasks/child".to_vec(),
                }],
            )
            .unwrap();
        assert!(matches!(
            store.commit_with_prefix_put_fence(
                &[],
                &[Mutation::Put {
                    key: b"unrelated".to_vec(),
                    value: vec![3]
                }],
                prefixes,
                boundary
            ),
            Err(Error::Conflict { .. })
        ));
        assert!(store.get(b"unrelated").unwrap().is_none());
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert!(matches!(
            reopened.commit_with_prefix_put_fence(&[], &[], prefixes, boundary),
            Err(Error::Conflict { .. })
        ));
        assert!(matches!(
            reopened.commit_with_prefix_put_fence(&[], &[], prefixes, u64::MAX),
            Err(Error::InvalidSnapshot)
        ));
    }

    #[test]
    fn document_commit_tracking_fences_missing_delete_evidence() {
        let store = Store::memory().unwrap();
        let (boundary, _) = store.document_commit_boundary().unwrap();
        let key = b"durable/document/example".to_vec();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value: b"{}".to_vec(),
                }],
            )
            .unwrap();
        let (revision, sequence, puts) = store
            .next_scoped_document_commit(&key, boundary)
            .unwrap()
            .unwrap();
        assert_eq!(puts.len(), 1);
        assert_eq!(
            store.document_commit_sequence(revision).unwrap(),
            Some(sequence)
        );
        store
            .commit(&[], &[Mutation::Delete { key: key.clone() }])
            .unwrap();
        let (deleted, delete_sequence, changes) = store
            .next_scoped_document_commit(&key, revision)
            .unwrap()
            .unwrap();
        assert!(delete_sequence > sequence);
        assert_eq!(changes, vec![(key.clone(), None)]);
        store
            .connection
            .lock()
            .unwrap()
            .execute(
                "DELETE FROM durable_document_commit_sequences WHERE revision=?1",
                [deleted],
            )
            .unwrap();
        assert!(matches!(
            store.next_scoped_document_commit(&key, revision),
            Err(Error::InvalidSnapshot)
        ));
    }

    #[test]
    fn oversized_document_commit_fails_without_partial_frame() {
        let store = Store::memory().unwrap();
        let (boundary, _) = store.document_commit_boundary().unwrap();
        let writes: Vec<_> = (0..257)
            .map(|i| Mutation::Put {
                key: format!("durable/document/{i:03}").into_bytes(),
                value: b"{}".to_vec(),
            })
            .collect();
        store.commit(&[], &writes).unwrap();
        assert!(matches!(
            store.next_scoped_document_commit(b"durable/document/", boundary),
            Err(Error::DocumentFrameTooLarge)
        ));
        let store = Store::memory().unwrap();
        let (boundary, _) = store.document_commit_boundary().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"durable/document/large".to_vec(),
                    value: vec![b'x'; 8 * 1024 * 1024],
                }],
            )
            .unwrap();
        assert!(matches!(
            store.next_scoped_document_commit(b"durable/document/", boundary),
            Err(Error::DocumentFrameTooLarge)
        ));
    }

    #[cfg(unix)]
    fn kill_snapshot(name: &str) -> Vec<u8> {
        (0..2000)
            .map(|line| format!("{name} line {line}\n"))
            .collect::<String>()
            .into_bytes()
    }

    #[cfg(unix)]
    #[test]
    fn exact_snapshot_kill_child() {
        use std::io::Write;
        let Ok(path) = std::env::var("PI_EXACT_SNAPSHOT_KILL_DB") else {
            return;
        };
        let db = Store::open(path).unwrap();
        let root = b"runtime/conversation/kill".to_vec();
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: root.clone(),
                    value: b"root".to_vec(),
                },
                Mutation::Put {
                    key: b"runtime/fork/kill/first".to_vec(),
                    // Large enough to be stored as shared parts.
                    value: kill_snapshot("first"),
                },
                Mutation::Put {
                    key: b"runtime/fork/kill/second".to_vec(),
                    value: kill_snapshot("second"),
                },
            ],
        )
        .unwrap();
        let version = db.get(&root).unwrap().unwrap().version;
        let sequence = db.commit_for_version(&root, version).unwrap().unwrap();
        println!("EXACT_SNAPSHOT_COMMITTED {sequence}");
        std::io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }

    #[cfg(unix)]
    #[test]
    fn explicit_runtime_snapshots_survive_process_kill() {
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "document_history_tests::exact_snapshot_kill_child",
                "--nocapture",
            ])
            .env("PI_EXACT_SNAPSHOT_KILL_DB", &path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some((_, sequence)) = line.split_once("EXACT_SNAPSHOT_COMMITTED ") {
                    let _ = tx.send(sequence.to_string());
                    break;
                }
            }
        });
        let sequence = rx.recv_timeout(Duration::from_secs(20));
        child.kill().unwrap();
        child.wait().unwrap();
        let sequence = sequence.unwrap().parse::<u64>().unwrap();
        let db = Store::open(&path).unwrap();
        for (key, name) in [
            (b"runtime/fork/kill/first".as_slice(), "first"),
            (b"runtime/fork/kill/second".as_slice(), "second"),
        ] {
            assert_eq!(db.get(key).unwrap().unwrap().value, kill_snapshot(name));
            assert!(db
                .runtime_snapshot_exact_at(
                    b"runtime/conversation/kill",
                    b"runtime/fork/kill/",
                    key,
                    sequence
                )
                .unwrap());
        }
    }

    #[test]
    fn canonical_runtime_snapshot_selects_only_one_exact_commit_key() {
        let dir = tempfile::tempdir().unwrap();
        let db = Store::open(dir.path().join("db")).unwrap();
        let root = b"runtime/conversation/a";
        let prefix = b"runtime/fork/a/";
        let canonical = b"runtime/fork/a/00000000000000000007";
        let other = b"runtime/fork/a/intermediate";
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: root.to_vec(),
                    value: vec![],
                },
                Mutation::Put {
                    key: canonical.to_vec(),
                    value: vec![],
                },
                Mutation::Put {
                    key: other.to_vec(),
                    value: vec![],
                },
            ],
        )
        .unwrap();
        let v = db.get(root).unwrap().unwrap().version;
        let sequence = db.commit_for_version(root, v).unwrap().unwrap();
        assert_eq!(
            db.runtime_canonical_snapshot_at(root, prefix, sequence)
                .unwrap(),
            Some(canonical.to_vec())
        );
        let duplicate = b"runtime/fork/a/00000000000000000008";
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: root.to_vec(),
                    value: vec![],
                },
                Mutation::Put {
                    key: canonical.to_vec(),
                    value: vec![],
                },
                Mutation::Put {
                    key: duplicate.to_vec(),
                    value: vec![],
                },
            ],
        )
        .unwrap();
        let new_version = db.get(root).unwrap().unwrap().version;
        let ambiguous = db.commit_for_version(root, new_version).unwrap().unwrap();
        assert_eq!(
            db.runtime_canonical_snapshot_at(root, prefix, ambiguous)
                .unwrap(),
            None
        );
        db.commit(
            &[],
            &[Mutation::Put {
                key: canonical.to_vec(),
                value: b"tampered".to_vec(),
            }],
        )
        .unwrap();
        assert_eq!(
            db.runtime_canonical_snapshot_at(root, prefix, sequence)
                .unwrap(),
            None
        );
    }

    #[test]
    fn explicit_runtime_snapshot_requires_the_same_tracked_root_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let root = b"runtime/conversation/example".to_vec();
        let other_root = b"runtime/conversation/other".to_vec();
        let prefix = b"runtime/fork/example/";
        let first = b"runtime/fork/example/first".to_vec();
        let second = b"runtime/fork/example/second".to_vec();
        let doc = b"durable/document/example".to_vec();
        let db = Store::open(&path).unwrap();
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: root.clone(),
                    value: b"root".to_vec(),
                },
                Mutation::Put {
                    key: first.clone(),
                    value: b"first".to_vec(),
                },
                Mutation::Put {
                    key: second.clone(),
                    value: b"second".to_vec(),
                },
                Mutation::Put {
                    key: doc.clone(),
                    value: b"before".to_vec(),
                },
            ],
        )
        .unwrap();
        let root_version = db.get(&root).unwrap().unwrap().version;
        let sequence = db.commit_for_version(&root, root_version).unwrap().unwrap();
        assert!(db
            .runtime_snapshot_at(&root, prefix, sequence)
            .unwrap()
            .is_none());
        assert!(db
            .runtime_snapshot_exact_at(&root, prefix, &first, sequence)
            .unwrap());
        assert!(db
            .runtime_snapshot_exact_at(&root, prefix, &second, sequence)
            .unwrap());
        assert!(!db
            .runtime_snapshot_exact_at(&other_root, prefix, &first, sequence)
            .unwrap());
        assert!(!db
            .runtime_snapshot_exact_at(&root, b"other/", &first, sequence)
            .unwrap());
        assert!(!db
            .runtime_snapshot_exact_at(&root, prefix, &first, 0)
            .unwrap());
        let revision = db.document_cut(&first).unwrap().unwrap();
        assert_eq!(db.document_cut(&second).unwrap(), Some(revision));
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: root.clone(),
                    value: b"later".to_vec(),
                },
                Mutation::Put {
                    key: doc.clone(),
                    value: b"after".to_vec(),
                },
            ],
        )
        .unwrap();
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(db
            .runtime_snapshot_exact_at(&root, prefix, &first, sequence)
            .unwrap());
        assert_eq!(
            db.document_at(&doc, revision).unwrap().unwrap().value,
            b"before"
        );
        db.commit(
            &[],
            &[Mutation::Put {
                key: first.clone(),
                value: b"first".to_vec(),
            }],
        )
        .unwrap();
        assert!(!db
            .runtime_snapshot_exact_at(&root, prefix, &first, sequence)
            .unwrap());
        assert!(db
            .runtime_snapshot_exact_at(&root, prefix, &second, sequence)
            .unwrap());
        db.commit(
            &[],
            &[Mutation::Delete {
                key: second.clone(),
            }],
        )
        .unwrap();
        assert!(!db
            .runtime_snapshot_exact_at(&root, prefix, &second, sequence)
            .unwrap());
    }

    #[test]
    fn application_revisions_preserve_document_watches_and_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.db");
        let reader = Store::open(&path).unwrap();
        let writer = Store::open(&path).unwrap();
        let doc = b"durable/document/example".to_vec();
        let log = b"durable/application-entries/example".to_vec();
        let cut = b"runtime/fork/example/1".to_vec();
        let start = reader.document_snapshot().unwrap();
        writer
            .commit(
                &[],
                &[Mutation::Put {
                    key: log.clone(),
                    value: b"one".to_vec(),
                }],
            )
            .unwrap();
        let gap = reader.document_snapshot().unwrap();
        assert!(gap > start);
        assert!(reader.document_commits(start, 1).unwrap().is_empty());
        writer
            .commit(
                &[Check {
                    key: doc.clone(),
                    expected: Expected::DocumentUnchangedSince(start),
                }],
                &[
                    Mutation::Put {
                        key: cut.clone(),
                        value: vec![],
                    },
                    Mutation::Put {
                        key: log.clone(),
                        value: b"two".to_vec(),
                    },
                    Mutation::Put {
                        key: doc.clone(),
                        value: b"document".to_vec(),
                    },
                ],
            )
            .unwrap();
        let revision = reader.document_cut(&cut).unwrap().unwrap();
        assert_eq!(
            reader
                .application_entries_at(&log, gap)
                .unwrap()
                .unwrap()
                .value,
            b"one"
        );
        assert_eq!(
            reader
                .application_entries_at(&log, revision)
                .unwrap()
                .unwrap()
                .value,
            b"two"
        );
        assert_eq!(
            reader.document_at(&doc, revision).unwrap().unwrap().value,
            b"document"
        );
        let commits = reader.document_commits(start, 1).unwrap();
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].0, revision);
        assert_eq!(commits[0].1.len(), 1);
        assert_eq!(commits[0].1[0].0, doc);
        assert!(matches!(
            reader.commit(
                &[Check {
                    key: doc,
                    expected: Expected::DocumentUnchangedSince(gap)
                }],
                &[]
            ),
            Err(Error::Conflict { .. })
        ));
    }

    #[test]
    fn migrates_existing_live_documents_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        let key = b"durable/document/legacy";
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE durable_store_meta (id INTEGER PRIMARY KEY, version INTEGER NOT NULL); INSERT INTO durable_store_meta VALUES(1, 7); CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL) WITHOUT ROWID;").unwrap();
            conn.execute(
                "INSERT INTO durable_store_entries VALUES (?1, ?2, 7)",
                params![key, b"legacy".as_slice()],
            )
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        assert_eq!(db.put_version().unwrap(), 7);
        assert!(matches!(
            db.commit_with_prefix_put_fence(&[], &[], &[b"tasks/"], 6),
            Err(Error::InvalidSnapshot)
        ));
        db.commit_with_prefix_put_fence(&[], &[], &[b"tasks/"], 7)
            .unwrap();
        assert_eq!(db.document_snapshot().unwrap(), 1);
        assert_eq!(db.document_at(key, 0).unwrap().unwrap().version, 7);
        db.commit(
            &[Check {
                key: key.to_vec(),
                expected: Expected::Version(7),
            }],
            &[Mutation::Delete { key: key.to_vec() }],
        )
        .unwrap();
        drop(db);
        let db = Store::open(&path).unwrap();
        assert_eq!(db.document_at(key, 0).unwrap().unwrap().value, b"legacy");
        assert!(db.document_at(key, 2).unwrap().is_none());
    }
    #[test]
    fn legacy_application_cuts_fail_closed_and_live_log_is_seeded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        let key = b"durable/application-entries/example";
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE durable_store_meta (id INTEGER PRIMARY KEY, version INTEGER NOT NULL); INSERT INTO durable_store_meta VALUES(1, 7); CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL) WITHOUT ROWID;").unwrap();
            conn.execute(
                "INSERT INTO durable_store_entries VALUES (?1, ?2, 7)",
                params![key, b"legacy".as_slice()],
            )
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        assert!(matches!(
            db.application_entries_at(key, 0),
            Err(Error::InvalidSnapshot)
        ));
        assert_eq!(
            db.application_entries_at(key, 1).unwrap().unwrap().value,
            b"legacy"
        );
        drop(db);
        let db = Store::open(&path).unwrap();
        assert_eq!(
            db.application_entries_at(key, 1).unwrap().unwrap().value,
            b"legacy"
        );
    }
    #[test]
    fn bounded_document_and_entry_reads_enforce_exact_size_and_retirement() {
        let db = Store::memory().unwrap();
        let key = b"durable/document/test".to_vec();
        let marker = b"marker".to_vec();
        db.commit(
            &[],
            &[
                Mutation::Put {
                    key: key.clone(),
                    value: b"12345".to_vec(),
                },
                Mutation::Put {
                    key: marker.clone(),
                    value: b"12345".to_vec(),
                },
            ],
        )
        .unwrap();
        let rev = db.document_snapshot().unwrap();
        assert!(matches!(
            db.get_bounded(&marker, 4),
            Err(Error::DocumentFrameTooLarge)
        ));
        assert_eq!(db.get_bounded(&marker, 5).unwrap().unwrap().value, b"12345");
        assert!(matches!(
            db.document_at_bounded(&key, rev, 4),
            Err(Error::DocumentFrameTooLarge)
        ));
        assert_eq!(
            db.document_at_bounded(&key, rev, 5).unwrap().unwrap().value,
            b"12345"
        );
        assert!(matches!(
            db.next_document_change_bounded(&key, 0, 4),
            Err(Error::DocumentFrameTooLarge)
        ));
        assert_eq!(
            db.next_document_change_bounded(&key, 0, 5)
                .unwrap()
                .unwrap()
                .0,
            rev
        );
        db.commit(&[], &[Mutation::Delete { key: key.clone() }])
            .unwrap();
        let (deleted, value) = db
            .next_document_change_bounded(&key, rev, 0)
            .unwrap()
            .unwrap();
        assert!(value.is_none());
        assert!(db.document_at_bounded(&key, deleted, 0).unwrap().is_none());
    }
}

#[cfg(test)]
mod graph_mutation_revision_tests {
    use super::*;

    #[test]
    fn experimental_reopen_rejects_old_retention_trigger_without_rewriting_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old-retention.sqlite");
        drop(Store::open(&path).unwrap());
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("DROP TRIGGER durable_graph_history_v2_prune; CREATE TRIGGER durable_graph_history_v2_prune AFTER INSERT ON durable_graph_history_v2 WHEN NEW.revision > 100000 BEGIN DELETE FROM durable_graph_history_v2 WHERE revision <= NEW.revision - 100000; END;").unwrap();
        assert!(matches!(Store::open(&path), Err(Error::InvalidSnapshot)));
        let definition: String = old
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name='durable_graph_history_v2_prune'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(definition.contains("100000"));
    }

    #[test]
    fn experimental_reopen_rejects_missing_v2_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing-v2.sqlite");
        drop(Store::open(&path).unwrap());
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("DROP TRIGGER durable_graph_history_v2_delete;")
            .unwrap();
        drop(conn);
        assert!(matches!(Store::open(&path), Err(Error::InvalidSnapshot)));
    }

    #[test]
    fn experimental_migration_rejects_forged_v2_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("forged-v2.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID; CREATE TRIGGER durable_graph_history_v2_delete AFTER DELETE ON durable_store_entries BEGIN SELECT 1; END;").unwrap();
        drop(old);
        assert!(matches!(Store::open(&path), Err(Error::InvalidSnapshot)));
        let probe = rusqlite::Connection::open(&path).unwrap();
        let installed: bool = probe
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='durable_graph_history_v2')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!installed);
    }

    #[test]
    fn experimental_scope_rejects_large_history_before_allocation() {
        use serde_json::json;
        let store = Store::memory().unwrap();
        let root = uuid::Uuid::from_u128(1);
        let conv = uuid::Uuid::from_u128(2);
        let key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
        let value = serde_json::to_vec(&json!({"id":root,"owner":{"Conversation":conv}})).unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value: value.clone(),
                }],
            )
            .unwrap();
        let boundary = store.graph_history_v2_revision().unwrap();
        {
            let conn = store.connection.lock().unwrap();
            conn.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<4096) INSERT INTO durable_graph_history_v2(key,before_value,after_value) SELECT ?1,NULL,zeroblob(5000) FROM n",rusqlite::params![&key]).unwrap();
        }
        assert!(matches!(
            store.commit(
                &[Check {
                    key,
                    expected: Expected::GraphUnchangedSince {
                        revision: boundary,
                        root
                    }
                }],
                &[]
            ),
            Err(Error::Conflict { .. })
        ));
    }

    #[test]
    fn experimental_scope_enforces_byte_budget_before_allocation() {
        use serde_json::json;
        const LIMIT: usize = 16 * 1024 * 1024;
        let store = Store::memory().unwrap();
        let root = uuid::Uuid::from_u128(1);
        let conv = uuid::Uuid::from_u128(2);
        let other = uuid::Uuid::from_u128(3);
        let root_key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
        let root_value =
            serde_json::to_vec(&json!({"id":root,"owner":{"Conversation":conv}})).unwrap();
        let other_key = format!("runtime/conversation/{other}").into_bytes();
        let prefix = format!("{{\"id\":\"{other}\",\"payload\":\"");
        let suffix = "\"}";
        let padding = LIMIT
            - root_key.len()
            - root_value.len()
            - other_key.len()
            - prefix.len()
            - suffix.len();
        let value = format!("{prefix}{}{suffix}", "x".repeat(padding)).into_bytes();
        store
            .commit(
                &[],
                &[
                    Mutation::Put {
                        key: root_key.clone(),
                        value: root_value,
                    },
                    Mutation::Put {
                        key: other_key.clone(),
                        value: value.clone(),
                    },
                ],
            )
            .unwrap();
        let boundary = store.graph_history_v2_revision().unwrap();
        let check = Check {
            key: root_key,
            expected: Expected::GraphUnchangedSince {
                revision: boundary,
                root,
            },
        };
        assert!(store.commit(std::slice::from_ref(&check), &[]).is_ok());
        let mut larger = value;
        larger.insert(larger.len() - 2, b'x');
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: other_key,
                    value: larger,
                }],
            )
            .unwrap();
        let boundary = store.graph_history_v2_revision().unwrap();
        let check = Check {
            expected: Expected::GraphUnchangedSince {
                revision: boundary,
                root,
            },
            ..check
        };
        assert!(matches!(
            store.commit(&[check], &[]),
            Err(Error::Conflict { .. })
        ));
    }

    #[test]
    fn experimental_scope_counts_current_rows_and_history_together() {
        use serde_json::json;
        use uuid::Uuid;

        // Seed a legacy database before installing history triggers. The small
        // conversation records keep even 100,001 rows well below the byte cap.
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            r#"CREATE TABLE durable_store_meta (
                id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version>=0));
            INSERT INTO durable_store_meta VALUES(1, 99997);
            CREATE TABLE durable_store_entries (
                key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL,
                version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;
            WITH RECURSIVE numbers(n) AS (
                VALUES(2) UNION ALL SELECT n+1 FROM numbers WHERE n<99998
            ), conversations(id, version) AS (
                SELECT printf('00000000-0000-0000-0000-%012x',n), n-1 FROM numbers
            )
            INSERT INTO durable_store_entries
            SELECT CAST('runtime/conversation/' || id AS BLOB),
                   CAST('{"id":"' || id || '"}' AS BLOB), version FROM conversations;"#,
        )
        .unwrap();
        let store = Store::initialize(db, false, true).unwrap();
        let root = Uuid::from_u128(1);
        let key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
        let task = json!({"id":root,"owner":{"Conversation":Uuid::from_u128(2)}});
        let put = |key, value| Mutation::Put { key, value };
        store
            .commit(&[], &[put(key.clone(), serde_json::to_vec(&task).unwrap())])
            .unwrap();

        let probe = |revision, marker: &[u8], allowed| {
            let check = Check {
                key: key.clone(),
                expected: Expected::GraphUnchangedSince { root, revision },
            };
            let result = store.commit(&[check], &[put(marker.to_vec(), vec![1])]);
            if allowed {
                result.unwrap();
            } else {
                assert!(matches!(result, Err(Error::Conflict { key: k }) if k == key));
            }
            assert_eq!(store.get(marker).unwrap().is_some(), allowed);
        };

        // Every insertion adds one unrelated conversation and one history row.
        // Probe both sides of the limit with and without that history row.
        for n in 99_999..=100_001 {
            let before = store.graph_history_v2_revision().unwrap();
            let id = Uuid::from_u128(n);
            let name = format!("runtime/conversation/{id}").into_bytes();
            let value = serde_json::to_vec(&json!({"id":id})).unwrap();
            store.commit(&[], &[put(name, value)]).unwrap();
            let after = store.graph_history_v2_revision().unwrap();
            assert_eq!(after, before + 1);
            if n < 100_001 {
                probe(before, format!("history/{n}").as_bytes(), n == 99_999);
            }
            if n > 99_999 {
                probe(after, format!("current/{n}").as_bytes(), n == 100_000);
            }
        }

        store
            .commit(&[], &[put(b"plain".to_vec(), vec![2])])
            .unwrap();
        assert_eq!(store.get(b"plain").unwrap().unwrap().value, [2]);
    }

    #[test]
    fn experimental_history_pruning_rejects_old_boundaries() {
        use serde_json::json;
        let store = Store::memory().unwrap();
        let root = uuid::Uuid::from_u128(1);
        let conv = uuid::Uuid::from_u128(2);
        let key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
        let value = serde_json::to_vec(&json!({"id":root,"owner":{"Conversation":conv}})).unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value: value.clone(),
                }],
            )
            .unwrap();
        let old = store.graph_history_v2_revision().unwrap();
        {
            let conn = store.connection.lock().unwrap();
            conn.execute("INSERT INTO durable_graph_history_v2(revision,key,before_value,after_value) VALUES(4098,?1,NULL,?2)",rusqlite::params![&key,&value]).unwrap();
        }
        assert!(matches!(
            store.commit(
                &[Check {
                    key,
                    expected: Expected::GraphUnchangedSince {
                        revision: old,
                        root
                    }
                }],
                &[]
            ),
            Err(Error::Conflict { .. })
        ));
    }

    // Protocol v4 deliberately blocks legacy raw SQLite writers.
    #[cfg(not(feature = "experimental-graph-revision"))]
    #[test]
    fn experimental_graph_history_tracks_legacy_insert_delete_and_reparent() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph-v2.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;").unwrap();
        let store = Store::open(&path).unwrap();
        let root = uuid::Uuid::from_u128(1);
        let other = uuid::Uuid::from_u128(2);
        let child = uuid::Uuid::from_u128(3);
        let conv = uuid::Uuid::from_u128(4);
        let root_key = [b"durable/task/".as_slice(), root.as_bytes()].concat();
        let child_key = [b"durable/task/".as_slice(), child.as_bytes()].concat();
        let record = |id, owner| serde_json::to_vec(&json!({"id":id,"owner":owner})).unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: root_key.clone(),
                    value: record(root, json!({"Conversation":conv})),
                }],
            )
            .unwrap();
        let check = |revision| Check {
            key: root_key.clone(),
            expected: Expected::GraphUnchangedSince { revision, root },
        };
        let boundary = store.graph_history_v2_revision().unwrap();
        let outside = record(child, json!({"Task":other}));
        old.execute(
            "INSERT INTO durable_store_entries(key,value,version) VALUES(?1,?2,9)",
            rusqlite::params![&child_key, &outside],
        )
        .unwrap();
        assert!(store.commit(&[check(boundary)], &[]).is_ok());
        let owned = record(child, json!({"Task":root}));
        old.execute(
            "UPDATE durable_store_entries SET value=?2 WHERE key=?1",
            rusqlite::params![&child_key, &owned],
        )
        .unwrap();
        old.execute(
            "UPDATE durable_store_entries SET value=?2 WHERE key=?1",
            rusqlite::params![&child_key, &outside],
        )
        .unwrap();
        assert!(matches!(
            store.commit(&[check(boundary)], &[]),
            Err(Error::Conflict { .. })
        ));
        let boundary = store.graph_history_v2_revision().unwrap();
        old.execute(
            "UPDATE durable_store_entries SET value=?2 WHERE key=?1",
            rusqlite::params![&child_key, &owned],
        )
        .unwrap();
        old.execute(
            "DELETE FROM durable_store_entries WHERE key=?1",
            [&child_key],
        )
        .unwrap();
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert!(matches!(
            reopened.commit(&[check(boundary)], &[]),
            Err(Error::Conflict { .. })
        ));
        old.execute(
            "INSERT INTO durable_store_entries(key,value,version) VALUES(?1,?2,9)",
            rusqlite::params![&child_key, &owned],
        )
        .unwrap();
        let boundary = reopened.graph_history_v2_revision().unwrap();
        old.execute(
            "INSERT OR REPLACE INTO durable_store_entries(key,value,version) VALUES(?1,?2,10)",
            rusqlite::params![&child_key, &outside],
        )
        .unwrap();
        assert!(matches!(
            reopened.commit(&[check(boundary)], &[]),
            Err(Error::Conflict { .. })
        ));
        old.execute(
            "UPDATE durable_store_entries SET value=?2 WHERE key=?1",
            rusqlite::params![&child_key, &owned],
        )
        .unwrap();
        let boundary = reopened.graph_history_v2_revision().unwrap();
        old.execute(
            "UPDATE durable_store_entries SET key=?2 WHERE key=?1",
            rusqlite::params![&child_key, b"untracked".as_slice()],
        )
        .unwrap();
        assert!(reopened.commit(&[check(boundary)], &[]).is_err());
    }

    #[cfg(feature = "experimental-graph-revision")]
    #[test]
    fn combined_protocol_blocks_old_writer_and_tracks_store_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("combined.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;").unwrap();
        let store = Store::open(&path).unwrap();
        let key = b"durable/task/old".to_vec();
        assert!(old
            .execute(
                "INSERT INTO durable_store_entries(key,value,version) VALUES(?1,X'31',1)",
                [&key]
            )
            .is_err());
        let boundary = store.graph_mutation_revision().unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key,
                    value: b"new".to_vec(),
                }],
            )
            .unwrap();
        assert!(store.graph_mutation_revision().unwrap() > boundary);
    }

    // Protocol v4 deliberately blocks legacy raw SQLite writers.
    #[cfg(not(feature = "experimental-graph-revision"))]
    #[test]
    fn migration_tracks_writes_from_connection_opened_before_installation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;").unwrap();
        let key = b"durable/task/old".as_slice();
        old.execute(
            "INSERT INTO durable_store_entries(key,value,version) VALUES(?1,?2,1)",
            rusqlite::params![key, b"initial".as_slice()],
        )
        .unwrap();
        let store = Store::open(&path).unwrap();
        assert_eq!(store.get(key).unwrap().unwrap().value, b"initial");
        let second = Store::open(&path).unwrap();
        for sql in [
            "UPDATE durable_store_entries SET value=X'31',version=2 WHERE key=?1",
            "DELETE FROM durable_store_entries WHERE key=?1",
            "INSERT INTO durable_store_entries(key,value,version) VALUES(?1,X'32',3)",
        ] {
            let before = store.graph_mutation_revision().unwrap();
            old.execute(sql, [key]).unwrap();
            assert!(matches!(
                second.commit(
                    &[Check {
                        key: b"durable/task/".to_vec(),
                        expected: Expected::PrefixMutationsUnchangedSince(before)
                    }],
                    &[]
                ),
                Err(Error::Conflict { .. })
            ));
        }
    }

    #[test]
    fn concurrent_open_installs_one_complete_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;").unwrap();
        drop(old);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    Store::open(path)
                })
            })
            .collect();
        barrier.wait();
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert!(results.iter().any(Result::is_ok));
        for result in results {
            match result {
                Ok(_) => (),
                Err(Error::Storage(rusqlite::Error::SqliteFailure(code, _)))
                    if matches!(
                        code.code,
                        rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                    ) => {}
                #[cfg(feature = "experimental-graph-revision")]
                Err(Error::MigrationOwnerUnavailable(_)) => (),
                Err(error) => panic!("unexpected concurrent open error: {error}"),
            }
        }
        let first = Store::open(&path).unwrap();
        let second = Store::open(&path).unwrap();
        let boundary = first.graph_mutation_revision().unwrap();
        second
            .commit(
                &[],
                &[Mutation::Put {
                    key: b"durable/task/race".to_vec(),
                    value: vec![1],
                }],
            )
            .unwrap();
        assert!(matches!(
            first.commit(
                &[Check {
                    key: b"durable/task/".to_vec(),
                    expected: Expected::PrefixMutationsUnchangedSince(boundary)
                }],
                &[]
            ),
            Err(Error::Conflict { .. })
        ));
    }

    #[test]
    fn migration_fails_closed_on_read_only_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("readonly.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID;").unwrap();
        drop(old);
        let readonly = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert!(Store::initialize(readonly, true, true).is_err());
        let probe = rusqlite::Connection::open(&path).unwrap();
        let installed: bool = probe.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='durable_graph_mutation_history')", [], |r| r.get(0)).unwrap();
        assert!(!installed);
    }

    #[test]
    fn migration_rejects_forged_existing_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("forged.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch("CREATE TABLE durable_store_entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, version INTEGER NOT NULL CHECK(version>0)) WITHOUT ROWID; CREATE TRIGGER durable_graph_mutation_delete AFTER DELETE ON durable_store_entries BEGIN SELECT 1; END;").unwrap();
        drop(old);
        assert!(matches!(Store::open(&path), Err(Error::InvalidSnapshot)));
        let probe = rusqlite::Connection::open(&path).unwrap();
        let installed: bool = probe.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='durable_graph_mutation_history')", [], |r| r.get(0)).unwrap();
        assert!(!installed);
    }

    #[test]
    fn migration_rejects_incompatible_history_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("broken.sqlite");
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch(
            "CREATE VIEW durable_graph_mutation_history AS SELECT 1 AS revision, X'00' AS key;",
        )
        .unwrap();
        drop(old);
        assert!(Store::open(&path).is_err());
    }

    // Protocol v4 deliberately blocks legacy raw SQLite writers.
    #[cfg(not(feature = "experimental-graph-revision"))]
    #[test]
    fn graph_fence_detects_deletes_and_aba_across_reopen_and_old_connection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph.sqlite");
        let store = Store::open(&path).unwrap();
        let key = b"durable/task/example".to_vec();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value: b"old".to_vec(),
                }],
            )
            .unwrap();
        let boundary = store.graph_mutation_revision().unwrap();
        let old_connection = rusqlite::Connection::open(&path).unwrap();
        old_connection
            .execute("DELETE FROM durable_store_entries WHERE key=?1", [&key])
            .unwrap();
        let check = Check {
            key: b"durable/task/".to_vec(),
            expected: Expected::PrefixMutationsUnchangedSince(boundary),
        };
        assert!(matches!(
            store.commit(&[check.clone()], &[]),
            Err(Error::Conflict { .. })
        ));
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert!(matches!(
            reopened.commit(&[check], &[]),
            Err(Error::Conflict { .. })
        ));
        let before_aba = reopened.graph_mutation_revision().unwrap();
        reopened
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value: b"same".to_vec(),
                }],
            )
            .unwrap();
        reopened.commit(&[], &[Mutation::Delete { key }]).unwrap();
        assert!(matches!(
            reopened.commit(
                &[Check {
                    key: b"durable/task/".to_vec(),
                    expected: Expected::PrefixMutationsUnchangedSince(before_aba)
                }],
                &[]
            ),
            Err(Error::Conflict { .. })
        ));
    }
}

#[cfg(any(test, feature = "experimental-graph-scope"))]
mod graph_scope_prototype;
