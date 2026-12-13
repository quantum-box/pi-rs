use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

fn no_uncheckpointed_wal(path: &Path) {
    let mut name: OsString = path.as_os_str().to_owned();
    name.push("-wal");
    match std::fs::metadata(PathBuf::from(name)) {
        Ok(metadata) => assert_eq!(metadata.len(), 0, "nonempty WAL: {}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => panic!("WAL metadata: {error}"),
    }
}

fn check_protocol(path: &Path, expected: Option<i64>) {
    no_uncheckpointed_wal(path);
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_graph_protocol')", [], |row| row.get(0)).unwrap();
    match expected {
        Some(version) => {
            assert!(exists, "missing graph protocol table: {}", path.display());
            let actual: i64 = conn
                .query_row(
                    "SELECT version FROM durable_graph_protocol WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(actual, version, "wrong graph protocol: {}", path.display());
        }
        None => assert!(!exists, "expected a standard database: {}", path.display()),
    }
    drop(conn);
    no_uncheckpointed_wal(path);
}

pub fn selected(directory: &Path) -> PathBuf {
    let mode =
        std::env::var("PI_GRAPH_REHEARSAL_VARIANT").expect("migrated or restored variant required");
    let (name, protocol) = match mode.as_str() {
        "migrated" => {
            assert!(
                cfg!(all(
                    feature = "experimental-graph-scope",
                    feature = "experimental-graph-revision"
                )),
                "migrated proof requires both graph features"
            );
            ("migrated-v4.sqlite", Some(4))
        }
        "restored" => {
            assert!(
                !cfg!(feature = "experimental-graph-revision"),
                "restored proof requires the standard build"
            );
            ("restored-default.sqlite", None)
        }
        _ => panic!("variant must be migrated or restored"),
    };
    check_protocol(&directory.join("backup-default.sqlite"), None);
    let selected = directory.join(name);
    check_protocol(&selected, protocol);
    selected
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_wrong_protocol_and_nonempty_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE durable_graph_protocol (id INTEGER PRIMARY KEY, version INTEGER NOT NULL); INSERT INTO durable_graph_protocol VALUES (1, 4)").unwrap();
        drop(conn);
        check_protocol(&path, Some(4));
        assert!(std::panic::catch_unwind(|| check_protocol(&path, None)).is_err());
        let mut wal = path.as_os_str().to_owned();
        wal.push("-wal");
        std::fs::write(PathBuf::from(&wal), b"pending").unwrap();
        assert!(std::panic::catch_unwind(|| check_protocol(&path, Some(4))).is_err());
    }
}
