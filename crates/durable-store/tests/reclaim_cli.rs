#![cfg(unix)]

use durable_store::{owner::OwnedStore, Mutation};
use std::{path::Path, process::Command};

fn reclaim(path: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_durable-store-reclaim"))
        .arg(path)
        .output()
        .unwrap()
}

#[test]
fn reclaims_existing_database_after_scheduler_stops() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("durable.sqlite");
    let owner = OwnedStore::open(&path).unwrap();
    owner
        .store()
        .commit(
            &[],
            &[
                Mutation::Put {
                    key: b"retained".to_vec(),
                    value: b"evidence".to_vec(),
                },
                Mutation::Put {
                    key: b"expired".to_vec(),
                    value: vec![8; 512 * 1024],
                },
            ],
        )
        .unwrap();
    let retained = owner.store().get(b"retained").unwrap();
    owner
        .store()
        .commit(
            &[],
            &[Mutation::Delete {
                key: b"expired".to_vec(),
            }],
        )
        .unwrap();
    let sequence = owner.store().commit_sequence().unwrap();

    let busy = reclaim(&path);
    assert!(!busy.status.success());
    assert!(String::from_utf8_lossy(&busy.stderr).contains("ownership is already held"));
    drop(owner);

    let output = reclaim(&path);
    assert!(output.status.success(), "{:?}", output);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(report["pages_after"].as_u64().unwrap() < report["pages_before"].as_u64().unwrap());
    assert_eq!(report["wal_truncated"], true);

    let owner = OwnedStore::open(&path).unwrap();
    assert_eq!(owner.store().get(b"retained").unwrap(), retained);
    assert_eq!(owner.store().get(b"expired").unwrap(), None);
    assert_eq!(owner.store().commit_sequence().unwrap(), sequence);
    #[cfg(feature = "experimental-graph-revision")]
    {
        let legacy = rusqlite::Connection::open(&path).unwrap();
        let error = legacy
            .execute(
                "UPDATE durable_store_entries SET value=X'00' WHERE key=X'72657461696E6564'",
                [],
            )
            .unwrap_err();
        assert!(error.to_string().contains("pi_graph_protocol_v4"));
    }
}

#[test]
fn rejects_missing_and_other_sqlite_databases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing.sqlite");
    assert!(!reclaim(&path).status.success());
    assert!(!path.exists());
    assert!(!dir.path().join("missing.sqlite.scheduler.lock").exists());

    let path = dir.path().join("other.sqlite");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE unrelated(data); INSERT INTO unrelated VALUES ('original');")
        .unwrap();
    drop(conn);
    let before = std::fs::read(&path).unwrap();
    assert!(!reclaim(&path).status.success());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(!dir.path().join("other.sqlite.scheduler.lock").exists());
}

#[test]
fn rejects_unrelated_wal_database_with_similar_table_names() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("similar.sqlite");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE durable_store_entries (data);
         CREATE TABLE durable_store_meta (data);
         CREATE TABLE durable_commit_meta (data);
         CREATE TABLE durable_document_history (data);
         INSERT INTO durable_store_entries VALUES ('unrelated');",
    )
    .unwrap();
    drop(conn);

    let before = std::fs::read(&path).unwrap();
    assert!(!reclaim(&path).status.success());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(!dir.path().join("similar.sqlite.scheduler.lock").exists());
}

#[test]
#[cfg(feature = "experimental-graph-revision")]
fn rejects_database_with_a_missing_graph_guard() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("broken.sqlite");
    drop(OwnedStore::open(&path).unwrap());
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("DROP TRIGGER durable_graph_protocol_update")
        .unwrap();
    drop(conn);

    let before = std::fs::read(&path).unwrap();
    let output = reclaim(&path);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("graph protocol"));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}
