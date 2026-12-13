//! Exclusive scheduler ownership for a local SQLite store.
//!
//! Acquire this guard before opening or recovering the database, and retain it
//! until the scheduler and every operation using the store have stopped. It is
//! independent of SQLite transactions and only coordinates cooperating owners.
//!
//! The parent directory is canonicalized, so relative paths and symlinked
//! directories share an identity. Database and lockfile symlinks and hard links
//! are rejected. The final database path may initially be absent. The adjacent
//! `<database>.scheduler.lock` file is permanent and must never be removed or
//! replaced, even while no owner is running. Database names ending in
//! `.scheduler.lock` are reserved and rejected. Neither the database nor its
//! directories may be renamed, replaced, linked, or unlinked while in use;
//! path validation cannot defend against concurrent filesystem manipulation.
//! Bind mounts, other filesystem aliases, network filesystems, noncooperating
//! writers and live database copies are unsupported. Use a local filesystem
//! with working OS locks. On process death the OS releases the lock, except
//! while a forked child still holds the same open file description. A forked
//! child must not use inherited SQLite or scheduler state before exec.
//!
//! This implementation currently supports Unix only, where hard-link counts
//! are available. Unsupported platforms fail closed.

use crate::Store;
use std::{
    collections::HashMap,
    fmt,
    fs::File,
    io,
    path::Path,
    sync::{Arc, Mutex, Weak},
};
#[cfg(unix)]
use std::{
    fs::{self, OpenOptions},
    path::PathBuf,
};
use uuid::Uuid;

#[derive(Debug)]
pub enum OwnerError {
    /// Another scheduler holds the lock.
    Busy,
    /// The path or filesystem does not meet the ownership protocol.
    InvalidPath(&'static str),
    Io(io::Error),
    Store(crate::Error),
}

impl fmt::Display for OwnerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => write!(f, "scheduler ownership is already held"),
            Self::InvalidPath(reason) => write!(f, "invalid scheduler store path: {reason}"),
            Self::Io(e) => write!(f, "scheduler ownership I/O error: {e}"),
            Self::Store(e) => write!(f, "scheduler store error: {e}"),
        }
    }
}
impl std::error::Error for OwnerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Store(e) => Some(e),
            _ => None,
        }
    }
}
impl From<io::Error> for OwnerError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<crate::Error> for OwnerError {
    fn from(e: crate::Error) -> Self {
        Self::Store(e)
    }
}

/// Owns the store and its scheduler lock. The store closes before the lock.
pub struct OwnedStore {
    store: Store,
    _lock: OwnerLock,
    task_gate: crate::controls::PollGate,
    controls: crate::controls::ConversationControls,
    summary_fences: Mutex<HashMap<Uuid, Weak<tokio::sync::Mutex<()>>>>,
}

/// SQLite page counts observed before and after owned maintenance.
#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SqliteSpaceReclamation {
    pub pages_before: u64,
    pub pages_after: u64,
    /// A pinned reader can prevent the WAL from being truncated after VACUUM.
    pub wal_truncated: bool,
}

// Dropped after `store`: explicitly unlock the shared open file description so
// a child temporarily between fork and exec cannot retain an abandoned lock.
pub(crate) struct OwnerLock {
    file: File,
    owner_pid: u32,
}

impl Drop for OwnerLock {
    fn drop(&mut self) {
        if self.owner_pid == std::process::id() {
            let _ = self.file.unlock();
        }
    }
}

/// Exclusive execution of one summary operation, including usage settlement.
/// Retains the database owner until the executor has actually stopped.
pub struct SummaryGuard {
    _guard: tokio::sync::OwnedMutexGuard<()>,
    _owner: Arc<OwnedStore>,
}

#[cfg(all(test, unix))]
type OwnerLockHook = Box<dyn FnOnce(&File, &Path)>;

#[cfg(all(test, unix))]
thread_local! {
    static AFTER_OWNER_LOCK: std::cell::RefCell<Option<OwnerLockHook>> = std::cell::RefCell::new(None);
}

#[cfg(unix)]
pub(crate) fn acquire_owner_lock(path: &Path) -> Result<(PathBuf, OwnerLock), OwnerError> {
    let name = path
        .file_name()
        .ok_or(OwnerError::InvalidPath("database needs a file name"))?;
    use std::os::unix::ffi::OsStrExt;
    if name.as_bytes().ends_with(b".scheduler.lock") {
        return Err(OwnerError::InvalidPath(
            "database name uses the reserved lockfile suffix",
        ));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let db = fs::canonicalize(parent)?.join(name);
    validate_file(&db, true)?;
    let mut lock_name = name.to_os_string();
    lock_name.push(".scheduler.lock");
    let lock_path = db.parent().unwrap().join(lock_name);
    validate_file(&lock_path, true)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)?;
    // Check both the path and the open handle before locking. Filesystem
    // replacement races are outside the supported deployment contract.
    validate_file(&lock_path, false)?;
    validate_metadata(&lock.metadata()?)?;
    match lock.try_lock() {
        Ok(()) => (),
        Err(std::fs::TryLockError::WouldBlock) => return Err(OwnerError::Busy),
        Err(std::fs::TryLockError::Error(e)) => return Err(OwnerError::Io(e)),
    }
    let lock = OwnerLock {
        file: lock,
        owner_pid: std::process::id(),
    };
    Ok((db, lock))
}

impl OwnedStore {
    /// Try to acquire ownership without waiting, then open the SQLite store.
    #[cfg(unix)]
    pub fn open(path: impl AsRef<Path>) -> Result<Self, OwnerError> {
        let (db, lock) = acquire_owner_lock(path.as_ref())?;
        #[cfg(test)]
        AFTER_OWNER_LOCK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().take() {
                hook(&lock.file, &db);
            }
        });
        validate_file(&db, true)?;
        let store = Store::open_owned(&db)?;
        validate_file(&db, false)?;
        Ok(Self {
            store,
            _lock: lock,
            task_gate: crate::controls::PollGate::default(),
            controls: crate::controls::ConversationControls::default(),
            summary_fences: Mutex::new(HashMap::new()),
        })
    }

    #[cfg(not(unix))]
    pub fn open(_path: impl AsRef<Path>) -> Result<Self, OwnerError> {
        Err(OwnerError::InvalidPath(
            "scheduler ownership is supported only on Unix",
        ))
    }

    /// Serializes task graph decisions without holding a lock during handlers.
    pub fn task_gate(&self) -> &crate::controls::PollGate {
        &self.task_gate
    }

    /// Process-local coordination shared by all users of this owner.
    pub fn conversation_controls(&self) -> &crate::controls::ConversationControls {
        &self.controls
    }

    /// Serialize all executors and recovery for an operation. Hold this guard
    /// through provider invocation, settlement, and all associated commits.
    /// Cancelling a waiter or dropping its guard releases its claim. A caller
    /// must cancel and join an executor before starting replacement work.
    /// This fence coordinates only users of this owner, not direct store writes.
    pub async fn summary_guard(self: &Arc<Self>, id: Uuid) -> SummaryGuard {
        let lock = {
            let mut entries = self
                .summary_fences
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            entries.retain(|_, entry| entry.strong_count() != 0);
            match entries.get(&id).and_then(Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    entries.insert(id, Arc::downgrade(&lock));
                    lock
                }
            }
        };
        let guard = lock.lock_owned().await;
        SummaryGuard {
            _guard: guard,
            _owner: self.clone(),
        }
    }

    /// Rebuild the database if SQLite has freed pages left by committed retention
    /// or packing, then checkpoint and truncate the WAL when readers allow it.
    ///
    /// This blocking maintenance call preserves keys, versions, commit evidence,
    /// and document revisions. Stop the scheduler and all other writers first.
    /// The owner lock coordinates cooperating schedulers. SQLite may need
    /// additional disk space. WAL truncation can be retried after pinned readers
    /// leave. An error from the checkpoint can follow a successful rebuild.
    #[cfg(unix)]
    pub fn reclaim_unused_sqlite_pages(&mut self) -> Result<SqliteSpaceReclamation, crate::Error> {
        let conn = self
            .store
            .connection
            .get_mut()
            .map_err(|_| crate::Error::LockPoisoned)?;
        reclaim_sqlite_pages(conn)
    }

    pub fn store(&self) -> &Store {
        &self.store
    }
}

/// Reclaim free pages in an existing on-disk Durable database without opening
/// a scheduler, creating a database, or running a schema migration.
///
/// Stop the scheduler and all other writers first. This uses the same owner
/// lock as the scheduler. SQLite may need additional disk space to rebuild
/// the database. Pinned readers can defer WAL truncation.
#[cfg(unix)]
pub fn reclaim_existing_sqlite_pages(
    path: impl AsRef<Path>,
) -> Result<SqliteSpaceReclamation, OwnerError> {
    fn open_and_validate(
        db: &Path,
        flags: rusqlite::OpenFlags,
    ) -> Result<rusqlite::Connection, crate::Error> {
        let conn = rusqlite::Connection::open_with_flags(db, flags)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        validate_reclamation_database(&conn)?;
        Ok(conn)
    }

    let path = path.as_ref();
    validate_file(path, false)?;
    // Reject unrelated files before creating the permanent scheduler lock.
    drop(open_and_validate(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?);

    let (db, _lock) = acquire_owner_lock(path)?;
    validate_file(&db, false)?;
    let conn = open_and_validate(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.execute_batch("PRAGMA synchronous=FULL")
        .map_err(crate::Error::from)?;
    Ok(reclaim_sqlite_pages(&conn)?)
}

#[cfg(unix)]
fn validate_reclamation_database(conn: &rusqlite::Connection) -> Result<(), crate::Error> {
    for (table, signature) in [
        (
            "durable_store_entries",
            "key:BLOB:1,value:BLOB:0,version:INTEGER:0",
        ),
        ("durable_store_meta", "id:INTEGER:1,version:INTEGER:0"),
        (
            "durable_commit_meta",
            "id:INTEGER:1,sequence:INTEGER:0,legacy_version:INTEGER:0",
        ),
        (
            "durable_document_history",
            "key:BLOB:1,revision:INTEGER:2,value:BLOB:0,version:INTEGER:0",
        ),
    ] {
        let actual: Option<String> = conn.query_row(
            "SELECT group_concat(name || ':' || upper(type) || ':' || pk)
             FROM (SELECT name, type, pk FROM pragma_table_info(?1)
                   WHERE EXISTS (SELECT 1 FROM sqlite_schema WHERE name=?1 AND type='table')
                   ORDER BY cid)",
            [table],
            |row| row.get(0),
        )?;
        if actual.as_deref() != Some(signature) {
            return Err(crate::Error::InvalidSnapshot);
        }
    }
    let durable_metadata: bool = conn.query_row(
        "SELECT
             EXISTS (SELECT 1 FROM durable_store_meta
                     WHERE id=1 AND typeof(version)='integer' AND version >= 0)
         AND EXISTS (SELECT 1 FROM durable_commit_meta WHERE id=1
                     AND typeof(sequence)='integer' AND sequence >= 0
                     AND typeof(legacy_version)='integer' AND legacy_version >= 0)
         AND (SELECT COUNT(*) FROM pragma_table_list
              WHERE schema='main' AND wr=1
              AND name IN ('durable_store_entries', 'durable_document_history')) = 2",
        [],
        |row| row.get(0),
    )?;
    if !durable_metadata {
        return Err(crate::Error::InvalidSnapshot);
    }

    let protected: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table'
         AND name='durable_graph_protocol')",
        [],
        |row| row.get(0),
    )?;
    if protected {
        #[cfg(not(feature = "experimental-graph-revision"))]
        return Err(crate::Error::IncompatibleGraphProtocol);
        #[cfg(feature = "experimental-graph-revision")]
        {
            let version: i64 = conn.query_row(
                "SELECT version FROM durable_graph_protocol WHERE id=1",
                [],
                |row| row.get(0),
            )?;
            if version != 4 {
                return Err(crate::Error::IncompatibleGraphProtocol);
            }
            crate::validate_graph_protocol_guard(conn, version)?;
        }
    }
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(crate::Error::InvalidSnapshot);
    }
    Ok(())
}

#[cfg(unix)]
fn reclaim_sqlite_pages(
    conn: &rusqlite::Connection,
) -> Result<SqliteSpaceReclamation, crate::Error> {
    let pages_before = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    let free_pages: u64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    if free_pages != 0 {
        conn.execute_batch("VACUUM")?;
    }
    let pages_after = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    let busy: u64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
    Ok(SqliteSpaceReclamation {
        pages_before,
        pages_after,
        wal_truncated: busy == 0,
    })
}

#[cfg(unix)]
fn validate_metadata(metadata: &fs::Metadata) -> Result<(), OwnerError> {
    use std::os::unix::fs::MetadataExt;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(OwnerError::InvalidPath(
            "database and lockfile must be regular files with exactly one link",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn validate_file(path: &Path, may_be_missing: bool) -> Result<(), OwnerError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => validate_metadata(&metadata),
        Err(e) if may_be_missing && e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(all(test, unix))]
mod inherited_lock_tests {
    use super::*;

    #[test]
    fn failed_open_releases_lock_while_inherited_descriptor_remains() {
        use std::{cell::RefCell, os::unix::fs::symlink, rc::Rc};
        for fail_validation in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let inherited = Rc::new(RefCell::new(None));
            let retained = inherited.clone();
            AFTER_OWNER_LOCK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move |lock, db| {
                    *retained.borrow_mut() = Some(lock.try_clone().unwrap());
                    if fail_validation {
                        symlink("/dev/null", db).unwrap();
                    } else {
                        std::fs::write(db, b"not a sqlite database").unwrap();
                    }
                }));
            });
            let result = OwnedStore::open(&path);
            if fail_validation {
                assert!(matches!(result, Err(OwnerError::InvalidPath(_))));
            } else {
                assert!(matches!(result, Err(OwnerError::Store(_))));
            }
            assert!(inherited.borrow().is_some());
            std::fs::remove_file(&path).unwrap();
            let reopened = OwnedStore::open(&path).unwrap();
            drop(reopened);
            drop(inherited);
        }
    }

    #[test]
    fn reclaiming_freed_pages_preserves_historical_versions_and_cuts() {
        use crate::Mutation;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.sqlite");
        let mut owned = OwnedStore::open(&path).unwrap();
        let id = Uuid::from_u128(1);
        let doc = format!("durable/document/{id}/profile").into_bytes();
        let root = format!("runtime/conversation/{id}").into_bytes();
        let prefix = format!("runtime/fork/{id}/").into_bytes();
        let cut = format!("runtime/fork/{id}/{:020}", 1).into_bytes();
        let expired = b"maintenance-expired-payload".to_vec();
        let put = |key: &[u8], value: &[u8]| Mutation::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };

        owned
            .store()
            .commit(&[], &[put(&doc, b"original")])
            .unwrap();
        let first_document = owned.store().get(&doc).unwrap().unwrap();
        owned
            .store()
            .commit(
                &[],
                &[
                    put(&root, br#"{"phase":"idle"}"#),
                    put(&cut, br#"{"phase":"idle"}"#),
                    put(&expired, &vec![b'x'; 1024 * 1024]),
                ],
            )
            .unwrap();
        let root_version = owned.store().get(&root).unwrap().unwrap().version;
        let recorded_cut = owned.store().get(&cut).unwrap().unwrap();
        let fork_commit = owned
            .store()
            .commit_for_version(&root, root_version)
            .unwrap()
            .unwrap();
        let cut_revision = owned.store().document_cut(&cut).unwrap().unwrap();
        owned
            .store()
            .commit(
                &[],
                &[
                    put(&doc, b"updated"),
                    Mutation::Delete {
                        key: expired.clone(),
                    },
                ],
            )
            .unwrap();
        let revision_before = owned.store().document_snapshot().unwrap();
        let sequence_before = owned.store().commit_sequence().unwrap();
        let version_before = owned.store().put_version().unwrap();
        let mut next_updates = owned.store().subscribe_commits().unwrap();
        assert_eq!(next_updates.current(), sequence_before);
        owned
            .store()
            .connection
            .lock()
            .unwrap()
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let file_before = std::fs::metadata(&path).unwrap().len();

        let stats = owned.reclaim_unused_sqlite_pages().unwrap();
        assert!(stats.pages_before > stats.pages_after, "{stats:?}");
        assert!(stats.wal_truncated, "{stats:?}");
        assert!(std::fs::metadata(&path).unwrap().len() < file_before);
        assert_eq!(next_updates.current(), sequence_before);
        drop(owned);

        let reopened = OwnedStore::open(&path).unwrap();
        let store = reopened.store();
        assert_eq!(store.get(&cut).unwrap(), Some(recorded_cut));
        assert!(store.get(&expired).unwrap().is_none());
        assert_eq!(store.document_cut(&cut).unwrap(), Some(cut_revision));
        assert_eq!(
            store.document_at(&doc, cut_revision).unwrap(),
            Some(first_document)
        );
        assert!(store
            .runtime_snapshot_exact_at(&root, &prefix, &cut, fork_commit)
            .unwrap());
        assert_eq!(store.document_snapshot().unwrap(), revision_before);
        assert_eq!(store.commit_sequence().unwrap(), sequence_before);
        assert_eq!(store.put_version().unwrap(), version_before);
        #[cfg(feature = "experimental-graph-revision")]
        {
            let legacy = rusqlite::Connection::open(&path).unwrap();
            let e = legacy
                .execute(
                    "UPDATE durable_store_entries SET value=x'00' WHERE key=?1",
                    [&root],
                )
                .unwrap_err();
            assert!(e.to_string().contains("pi_graph_protocol_v4"));
        }
        store.commit(&[], &[put(b"after-vacuum", b"ok")]).unwrap();
        assert_eq!(store.put_version().unwrap(), version_before + 1);
    }

    #[test]
    fn reclamation_reports_when_a_reader_pins_the_wal() {
        use crate::Mutation;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pinned.sqlite");
        let mut owned = OwnedStore::open(&path).unwrap();
        let key = b"maintenance-record";
        let put = |value: &[u8]| Mutation::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let expired = b"maintenance-expired-payload".to_vec();
        owned
            .store()
            .commit(
                &[],
                &[
                    put(b"before"),
                    Mutation::Put {
                        key: expired.clone(),
                        value: vec![b'x'; 1024 * 1024],
                    },
                ],
            )
            .unwrap();
        let reader = rusqlite::Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let read_value = || {
            reader
                .query_row(
                    "SELECT value FROM durable_store_entries WHERE key=?1",
                    [key],
                    |r| r.get::<_, Vec<u8>>(0),
                )
                .unwrap()
        };
        assert_eq!(read_value(), b"before");
        owned
            .store()
            .commit(&[], &[put(b"after"), Mutation::Delete { key: expired }])
            .unwrap();
        owned
            .store()
            .connection
            .lock()
            .unwrap()
            .busy_timeout(std::time::Duration::ZERO)
            .unwrap();

        let first = owned.reclaim_unused_sqlite_pages().unwrap();
        assert!(first.pages_before > first.pages_after, "{first:?}");
        assert!(!first.wal_truncated, "{first:?}");
        assert_eq!(read_value(), b"before");

        reader.execute_batch("ROLLBACK").unwrap();
        drop(reader);
        let second = owned.reclaim_unused_sqlite_pages().unwrap();
        assert!(second.wal_truncated, "{second:?}");
        assert_eq!(owned.store().get(key).unwrap().unwrap().value, b"after");
    }

    #[test]
    fn fork_child_drop_does_not_unlock_live_parent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let owner = OwnedStore::open(&path).unwrap();
        let mut inherited = OwnerLock {
            file: owner._lock.file.try_clone().unwrap(),
            owner_pid: owner._lock.owner_pid,
        };
        // In the fork child do no allocation, locking, I/O through SQLite,
        // or unwinding: just drop the copied descriptor and immediately exit.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            drop(inherited);
            unsafe { libc::_exit(0) }
        }
        let mut child_status = 0;
        assert_eq!(unsafe { libc::waitpid(pid, &mut child_status, 0) }, pid);
        assert!(libc::WIFEXITED(child_status));
        assert_eq!(libc::WEXITSTATUS(child_status), 0);
        assert!(matches!(OwnedStore::open(&path), Err(OwnerError::Busy)));
        // Drop the parent's duplicate without running the ownership wrapper;
        // the real owner retains the lock until its own shutdown.
        inherited.owner_pid = 0;
        drop(inherited);
        drop(owner);
        assert!(OwnedStore::open(&path).is_ok());
    }

    #[test]
    fn shutdown_releases_lock_even_if_an_inherited_descriptor_remains_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let owner = OwnedStore::open(&path).unwrap();
        // A duplicated descriptor models the open file description inherited
        // by a concurrent fork before close-on-exec takes effect.
        let inherited = owner._lock.file.try_clone().unwrap();
        assert!(matches!(OwnedStore::open(&path), Err(OwnerError::Busy)));
        drop(owner);
        let reopened = OwnedStore::open(&path).unwrap();
        drop(reopened);
        drop(inherited);
    }
}
