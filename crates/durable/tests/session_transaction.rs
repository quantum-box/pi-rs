use async_trait::async_trait;
use durable_store::{Check, Expected, Mutation, Store};
use pi_rs_core::{Error as ModelError, Model, ModelRequest, ModelStream};
use pi_rs_durable::{
    document::{Address, Documents, Error as DocumentError, ForkPolicy, Transaction},
    recovery::UncertainPolicy,
    runtime::{Config, Error, Harness, Options},
};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use uuid::Uuid;

struct Unused;
#[async_trait]
impl Model for Unused {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, ModelError> {
        panic!("unexpected model")
    }
}
fn options() -> Options {
    Options {
        model: Arc::new(Unused),
        tools: vec![],
        restart_limit: 3,
        max_turns: 3,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    }
}
fn config() -> Config {
    Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    }
}
fn address() -> Address {
    Address {
        scope: "session".into(),
        name: "state".into(),
        key: "".into(),
    }
}
fn object(n: i64) -> Map<String, Value> {
    json!({"n":n}).as_object().unwrap().clone()
}

#[test]
fn mutable_drafts_share_staged_edits_and_commit_with_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let address = address();
    let entry = h
        .session_transaction(conversation, |tx| {
            let draft = tx.document_draft(&address, object(1))?;
            assert_eq!(*draft, object(1));
            draft.insert("first".into(), json!(true));
            let entry = tx.append_entry("note", Some(json!("atomic")))?;
            let draft = tx.document_draft(&address, object(99))?;
            assert_eq!(draft["first"], true);
            assert_eq!(draft["n"], 1);
            draft.insert("n".into(), json!(2));
            assert_eq!(tx.document(&address)?.unwrap()["n"], 2);
            assert_eq!(tx.document_fork_policy(&address)?, ForkPolicy::Copy);
            tx.set_document_fork_policy(&address, ForkPolicy::Current)?;
            assert_eq!(tx.document_fork_policy(&address)?, ForkPolicy::Current);
            Ok(entry)
        })
        .unwrap();
    let store = Store::open(&path).unwrap();
    let committed = Documents::new(&store).get(&address).unwrap().unwrap();
    assert_eq!(committed.value["n"], 2);
    assert_eq!(committed.value["first"], true);
    assert_eq!(
        Documents::new(&store)
            .fork_policy(&address)
            .unwrap()
            .unwrap()
            .policy,
        ForkPolicy::Current
    );
    assert_eq!(
        h.conversation(conversation).unwrap().application_writes[0].id,
        entry
    );

    h.session_transaction(conversation, |tx| {
        assert_eq!(*tx.document_draft(&address, object(99))?, committed.value);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        Documents::new(&store)
            .get(&address)
            .unwrap()
            .unwrap()
            .version,
        committed.version
    );
}

#[test]
fn current_documents_follow_session_membership_and_keep_incarnations_across_migration() {
    use pi_rs_durable::{document::SessionDocument, session_membership::SessionMembership};
    use std::num::NonZeroU32;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let root = harness.create_conversation(config()).unwrap();
    let outsider = harness.create_conversation(config()).unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let memberships = SessionMembership::new(&store);
    let session = memberships.create().unwrap();
    let separate = memberships.create().unwrap();
    memberships.enroll(session, root).unwrap();
    memberships.enroll(separate, outsider).unwrap();
    let fork = harness.fork(root).unwrap();

    let old = SessionDocument {
        kind: "prefs".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
    };
    let new = SessionDocument {
        kind: "prefs".into(),
        version: NonZeroU32::new(2).unwrap(),
        initial: object(10),
    };
    let original = harness
        .session_transaction(root, |tx| {
            tx.edit_session_document(&old, "main", |value| {
                value.insert("n".into(), json!(2));
                Ok(())
            })?;
            Ok(tx.read_session_document(&old, "main")?.unwrap())
        })
        .unwrap();
    assert_eq!(
        harness
            .session_transaction(fork, |tx| tx.read_session_document(&old, "main"))
            .unwrap(),
        Some(original.clone())
    );
    assert!(
        harness
            .session_transaction(outsider, |tx| tx.read_session_document(&old, "main"))
            .unwrap()
            .is_none()
    );

    harness
        .session_transaction(fork, |tx| {
            tx.migrate_session_document(&old, &new, "main", |mut value| {
                value.insert("migrated".into(), json!(true));
                Ok(value)
            })
        })
        .unwrap();
    assert!(
        harness
            .session_transaction(root, |tx| tx.read_session_document(&old, "main"))
            .is_err()
    );
    let migrated = harness
        .session_transaction(root, |tx| tx.read_session_document(&new, "main"))
        .unwrap()
        .unwrap();
    assert_eq!(migrated.incarnation, original.incarnation);
    assert_eq!(migrated.value["migrated"], true);
    let revision = store.document_snapshot().unwrap();

    let result = harness.session_transaction(fork, |tx| {
        tx.retire_session_document(&new, "main")?;
        memberships.revoke(session, fork).unwrap();
        memberships.enroll(separate, fork).unwrap();
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert_eq!(
        harness
            .session_transaction(root, |tx| tx.read_session_document(&new, "main"))
            .unwrap(),
        Some(migrated)
    );
    assert!(
        harness
            .session_transaction(root, |tx| tx.retire_session_document(&new, "main"))
            .unwrap()
    );
    harness
        .session_transaction(root, |tx| {
            tx.edit_session_document(&new, "main", |_| Ok(()))
        })
        .unwrap();
    assert_eq!(store.document_snapshot().unwrap(), revision);
    assert_eq!(
        store
            .list(b"durable/session-current-document/v1/")
            .unwrap()
            .len(),
        1
    );
    drop(store);
    drop(harness);

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let reopened = harness
        .session_transaction(root, |tx| tx.read_session_document(&new, "main"))
        .unwrap()
        .unwrap();
    assert_ne!(reopened.incarnation, original.incarnation);
    assert_eq!(reopened.value, new.initial);
}

#[tokio::test]
async fn shared_current_document_watch_follows_retirement_recreation_and_source_close() {
    use pi_rs_durable::{
        document::SessionDocument, runtime::ViewWatchEnd, session_membership::SessionMembership,
    };
    use std::{num::NonZeroU32, time::Duration};

    tokio::time::timeout(Duration::from_secs(5), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut harness = Harness::open_paused(&path, options()).unwrap();
        let root = harness.create_conversation(config()).unwrap();
        let sibling = harness.create_conversation(config()).unwrap();
        let store = Store::open(&path).unwrap();
        let memberships = SessionMembership::new(&store);
        let session = memberships.create().unwrap();
        memberships.enroll(session, root).unwrap();
        memberships.enroll(session, sibling).unwrap();
        let definition = SessionDocument {
            kind: "shared".into(),
            version: NonZeroU32::MIN,
            initial: object(1),
        };
        let interval = Duration::from_millis(1);
        let cancellation = pi_rs_core::CancellationToken::new();
        assert!(
            harness
                .watch_session_document(root, &definition, "", interval, cancellation.clone())
                .unwrap()
                .is_none()
        );
        harness
            .session_transaction(sibling, |tx| {
                tx.edit_session_document(&definition, "", |_| Ok(()))
            })
            .unwrap();
        let mut watch = harness
            .watch_session_document(root, &definition, "", interval, cancellation.clone())
            .unwrap()
            .unwrap();
        let initial = watch.value().clone();
        assert_eq!(initial.value, object(1));

        harness
            .session_transaction(sibling, |tx| {
                tx.edit_session_document(&definition, "", |doc| {
                    *doc = object(2);
                    Ok(())
                })
            })
            .unwrap();
        let update = watch.next().await.unwrap().unwrap();
        assert_eq!(update.value.value, object(2));
        assert!(!update.retired);
        assert_eq!(initial.value, object(1));

        harness
            .session_transaction(sibling, |tx| tx.retire_session_document(&definition, ""))
            .unwrap();
        let retirement = watch.next().await.unwrap().unwrap();
        assert!(retirement.retired);
        assert_eq!(retirement.value.incarnation, initial.incarnation);
        assert!(watch.end_reason().is_none());

        harness
            .session_transaction(sibling, |tx| {
                tx.edit_session_document(&definition, "", |_| Ok(()))
            })
            .unwrap();
        let recreation = watch.next().await.unwrap().unwrap();
        assert!(!recreation.retired);
        assert_ne!(recreation.value.incarnation, initial.incarnation);

        harness
            .session_transaction(sibling, |tx| {
                tx.retire_session_document(&definition, "")?;
                tx.edit_session_document(&definition, "", |doc| {
                    *doc = object(3);
                    Ok(())
                })
            })
            .unwrap();
        let folded = watch.next().await.unwrap().unwrap();
        assert!(folded.retired);
        assert_eq!(folded.value.value, object(3));
        assert_ne!(folded.value.incarnation, recreation.value.incarnation);

        let mut revoked = harness
            .watch_session_document(sibling, &definition, "", interval, cancellation.clone())
            .unwrap()
            .unwrap();
        memberships.revoke(session, sibling).unwrap();
        assert!(revoked.next().await.unwrap().is_none());
        assert_eq!(revoked.end_reason(), Some(&ViewWatchEnd::Ended));

        let mut aborted = harness
            .watch_session_document(root, &definition, "", interval, cancellation.clone())
            .unwrap()
            .unwrap();
        cancellation.cancel();
        assert!(aborted.next().await.unwrap().is_none());
        assert_eq!(aborted.end_reason(), Some(&ViewWatchEnd::Aborted));
        let mut closed = harness
            .watch_session_document(
                root,
                &definition,
                "",
                interval,
                pi_rs_core::CancellationToken::new(),
            )
            .unwrap()
            .unwrap();
        drop(harness);
        let _reopened = Harness::open_paused(&path, options()).unwrap();
        assert!(closed.next().await.unwrap().is_none());
        assert_eq!(closed.end_reason(), Some(&ViewWatchEnd::Ended));
    })
    .await
    .expect("session document watch must not stall");
}

#[test]
fn latest_conversation_documents_fork_current_values_without_retaining_payload_history() {
    use pi_rs_durable::{
        document::{
            ConversationDocument, DefinedDocumentFork, LatestConversationDocument,
            LatestDocumentFork,
        },
        observer::Observer,
    };
    use std::num::NonZeroU32;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let root = harness.create_conversation(config()).unwrap();
    let store = Store::open(&path).unwrap();
    let current = LatestConversationDocument {
        kind: "latest".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
        fork: LatestDocumentFork::Current,
    };
    let initial = LatestConversationDocument {
        kind: "initial".into(),
        version: NonZeroU32::MIN,
        initial: object(0),
        fork: LatestDocumentFork::Initial,
    };
    let rewindable = ConversationDocument {
        kind: current.kind.clone(),
        version: NonZeroU32::MIN,
        initial: object(1),
        fork: DefinedDocumentFork::AsOf,
    };
    let revision = store.document_snapshot().unwrap();
    harness
        .session_transaction(root, |tx| {
            tx.edit_latest_document(&current, "", |_| Ok(()))?;
            tx.edit_latest_document(&initial, "", |value| {
                *value = object(9);
                Ok(())
            })
        })
        .unwrap();
    let cut = Observer::new(&store, root).head().unwrap();
    let parent = harness
        .session_transaction(root, |tx| {
            tx.edit_latest_document(&current, "", |value| {
                *value = object(2);
                Ok(())
            })?;
            Ok(tx.read_latest_document(&current, "")?.unwrap())
        })
        .unwrap();
    assert_eq!(store.document_snapshot().unwrap(), revision);
    assert!(
        harness
            .session_transaction(root, |tx| tx.defined_document(&rewindable, ""))
            .is_err()
    );

    let child = harness.fork_at(root, cut).unwrap();
    let ancestry = harness.fork_parent(child).unwrap().unwrap();
    assert_eq!(ancestry.conversation, root);
    assert_eq!(ancestry.source, root);
    assert_eq!(ancestry.source_observation, cut.0);
    assert_eq!(
        ancestry.boundary,
        pi_rs_durable::runtime::ForkBoundary::Observation
    );
    let copied = harness
        .session_transaction(child, |tx| {
            assert!(tx.read_latest_document(&initial, "")?.is_none());
            Ok(tx.read_latest_document(&current, "")?.unwrap())
        })
        .unwrap();
    assert_eq!(copied.value, object(2));
    assert_ne!(copied.incarnation, parent.incarnation);
    harness
        .session_transaction(root, |tx| tx.retire_latest_document(&current, ""))
        .unwrap();
    let after_retirement = harness.fork(root).unwrap();
    harness
        .session_transaction(after_retirement, |tx| {
            assert!(tx.read_latest_document(&current, "")?.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        harness
            .session_transaction(child, |tx| tx.read_latest_document(&current, ""))
            .unwrap(),
        Some(copied)
    );

    let another = harness.create_conversation(config()).unwrap();
    harness
        .session_transaction(another, |tx| {
            tx.edit_defined_document(&rewindable, "", |_| Ok(()))
        })
        .unwrap();
    assert!(
        harness
            .session_transaction(another, |tx| tx
                .edit_latest_document(&current, "", |_| Ok(())))
            .is_err()
    );
}

#[tokio::test]
async fn unified_history_resumes_latest_document_invalidations_after_reopen() {
    use pi_rs_durable::document::{
        ConversationDocument, DefinedDocumentFork, LatestConversationDocument, LatestDocumentFork,
    };
    use std::{
        num::{NonZeroU32, NonZeroUsize},
        time::Duration,
    };

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let conversation = harness.create_conversation(config()).unwrap();
    let unrelated = harness.create_conversation(config()).unwrap();
    let latest = LatestConversationDocument {
        kind: "latest".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
        fork: LatestDocumentFork::Current,
    };
    let historical = ConversationDocument {
        kind: "historical".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
        fork: DefinedDocumentFork::AsOf,
    };
    let expected = Address {
        scope: conversation.to_string(),
        name: latest.kind.clone(),
        key: "left".into(),
    };
    let cursor = harness.unified_history_from_now(conversation).unwrap();
    harness
        .session_transaction(conversation, |tx| {
            tx.edit_latest_document(&latest, "left", |_| Ok(()))?;
            tx.edit_defined_document(&historical, "", |_| Ok(()))
        })
        .unwrap();
    let interval = Duration::from_millis(5);
    let limit = NonZeroUsize::MIN;
    let first = tokio::time::timeout(
        Duration::from_secs(5),
        harness.watch_unified_history(&cursor, limit, interval),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        first.commits[0].latest_document_changes,
        std::slice::from_ref(&expected)
    );
    assert_eq!(first.commits[0].documents.len(), 1);
    let resume = serde_json::to_vec(&first.next).unwrap();

    harness
        .session_transaction(unrelated, |tx| {
            tx.edit_latest_document(&latest, "unrelated", |_| Ok(()))
        })
        .unwrap();
    harness
        .session_transaction(conversation, |tx| {
            tx.edit_latest_document(&latest, "left", |value| {
                *value = object(2);
                Ok(())
            })?;
            tx.edit_latest_document(&latest, "right", |_| Ok(()))
        })
        .unwrap();
    harness
        .session_transaction(conversation, |tx| {
            tx.retire_latest_document(&latest, "left")
        })
        .unwrap();
    drop(harness);
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let cursor = serde_json::from_slice(&resume).unwrap();
    let watch = async |cursor: &pi_rs_durable::runtime::UnifiedHistoryCursor| {
        tokio::time::timeout(
            Duration::from_secs(5),
            harness.watch_unified_history(cursor, limit, interval),
        )
        .await
        .unwrap()
        .unwrap()
    };
    let updated = watch(&cursor).await;
    let right = Address {
        key: "right".into(),
        ..expected.clone()
    };
    assert!(updated.has_more);
    assert_eq!(
        updated.commits[0].latest_document_changes,
        [expected.clone(), right]
    );
    assert!(updated.commits[0].documents.is_empty());
    let retired = watch(&updated.next).await;
    assert_eq!(retired.commits[0].latest_document_changes, [expected]);
    assert!(retired.commits[0].sequence > updated.commits[0].sequence);
    assert!(
        harness
            .session_transaction(conversation, |tx| {
                tx.read_latest_document(&latest, "left")
            })
            .unwrap()
            .is_none()
    );
}

#[test]
fn unified_history_scopes_shared_documents_to_the_current_membership() {
    use pi_rs_durable::{document::SessionDocument, session_membership::SessionMembership};
    use std::num::{NonZeroU32, NonZeroUsize};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let reader = harness.create_conversation(config()).unwrap();
    let peer = harness.create_conversation(config()).unwrap();
    let store = Store::open(&path).unwrap();
    let members = SessionMembership::new(&store);
    let session = members.create().unwrap();
    members.enroll(session, peer).unwrap();
    let shared = SessionDocument {
        kind: "shared".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
    };
    let limit = NonZeroUsize::new(16).unwrap();
    let changes = |harness: &Harness| {
        let cursor = harness.unified_history_start(reader, false).unwrap();
        let page = harness.unified_history(&cursor, limit).unwrap();
        assert!(!page.has_more);
        page.commits
            .into_iter()
            .flat_map(|commit| commit.session_document_changes)
            .collect::<Vec<_>>()
    };
    harness
        .session_transaction(peer, |tx| {
            tx.edit_session_document(&shared, "before", |_| Ok(()))
        })
        .unwrap();
    members.enroll(session, reader).unwrap();
    harness
        .session_transaction(peer, |tx| {
            tx.edit_session_document(&shared, "first", |_| Ok(()))
        })
        .unwrap();
    let first = Address {
        scope: session.to_string(),
        name: shared.kind.clone(),
        key: "first".into(),
    };
    assert_eq!(changes(&harness), std::slice::from_ref(&first));

    members.revoke(session, reader).unwrap();
    assert!(changes(&harness).is_empty());
    harness
        .session_transaction(peer, |tx| {
            tx.edit_session_document(&shared, "while absent", |_| Ok(()))
        })
        .unwrap();
    members.enroll(session, reader).unwrap();
    assert!(changes(&harness).is_empty());
    harness
        .session_transaction(peer, |tx| tx.retire_session_document(&shared, "first"))
        .unwrap();
    assert_eq!(changes(&harness), [first]);
}

#[test]
fn oversized_current_document_frames_do_not_block_earlier_history_pages() {
    use pi_rs_durable::{
        document::{LatestConversationDocument, LatestDocumentFork, SessionDocument},
        session_membership::SessionMembership,
    };
    use std::num::{NonZeroU32, NonZeroUsize};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let store = Store::open(&path).unwrap();
    let members = SessionMembership::new(&store);
    let latest = LatestConversationDocument {
        kind: "latest".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
        fork: LatestDocumentFork::Current,
    };
    let shared = SessionDocument {
        kind: "shared".into(),
        version: NonZeroU32::MIN,
        initial: object(1),
    };
    for shared_only in [false, true] {
        let conversation = harness.create_conversation(config()).unwrap();
        let session = members.create().unwrap();
        members.enroll(session, conversation).unwrap();
        harness
            .session_transaction(conversation, |tx| {
                for index in 0..257 {
                    let key = index.to_string();
                    if shared_only {
                        tx.edit_session_document(&shared, &key, |_| Ok(()))?;
                    } else {
                        tx.edit_latest_document(&latest, &key, |_| Ok(()))?;
                    }
                }
                Ok(())
            })
            .unwrap();
        let cursor = harness.unified_history_start(conversation, false).unwrap();
        let page = harness.unified_history(&cursor, NonZeroUsize::MIN).unwrap();
        assert!(page.has_more);
        assert!(!page.commits[0].snapshots.is_empty());
        assert!(page.commits[0].latest_document_changes.is_empty());
        assert!(page.commits[0].session_document_changes.is_empty());
        let result = harness.unified_history(&page.next, NonZeroUsize::MIN);
        assert!(matches!(
            result,
            Err(Error::Storage(durable_store::Error::DocumentFrameTooLarge)
                | Error::Document(DocumentError::Store(
                    durable_store::Error::DocumentFrameTooLarge
                )))
        ));
    }
}

#[tokio::test]
async fn latest_conversation_watch_tracks_its_address_and_delivers_replacements() {
    use pi_rs_durable::{
        document::{LatestConversationDocument, LatestDocumentFork},
        runtime::ViewWatchEnd,
    };
    use std::{num::NonZeroU32, time::Duration};

    tokio::time::timeout(Duration::from_secs(5), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut harness = Harness::open_paused(&path, options()).unwrap();
        let parent = harness.create_conversation(config()).unwrap();
        let definition = LatestConversationDocument {
            kind: "live".into(),
            version: NonZeroU32::MIN,
            initial: object(0),
            fork: LatestDocumentFork::Current,
        };
        let cancel = pi_rs_core::CancellationToken::new();
        // With a long poll interval, local commits update via notifications.
        let interval = Duration::from_secs(60);
        assert!(
            harness
                .watch_latest_document(parent, &definition, "", interval, cancel.clone())
                .unwrap()
                .is_none()
        );
        assert!(
            harness
                .watch_latest_document(Uuid::new_v4(), &definition, "", interval, cancel.clone())
                .is_err()
        );
        harness
            .session_transaction(parent, |tx| {
                tx.edit_latest_document(&definition, "", |_| Ok(()))
            })
            .unwrap();
        let mut watch = harness
            .watch_latest_document(parent, &definition, "", interval, cancel.clone())
            .unwrap()
            .unwrap();
        let initial = watch.value().clone();
        let child = harness.fork(parent).unwrap();
        harness
            .session_transaction(child, |tx| {
                tx.edit_latest_document(&definition, "", |doc| {
                    *doc = object(99);
                    Ok(())
                })
            })
            .unwrap();

        let update = async {
            tokio::task::yield_now().await;
            harness
                .session_transaction(parent, |tx| {
                    tx.edit_latest_document(&definition, "", |doc| {
                        *doc = object(1);
                        Ok(())
                    })
                })
                .unwrap();
        };
        let (frame, ()) = tokio::join!(watch.next(), update);
        let frame = frame.unwrap().unwrap();
        assert_eq!(frame.value.value, object(1));
        assert!(!frame.retired);
        assert_eq!(frame.operations, vec![json!(["r", {"n": 1}])]);
        assert_eq!(initial.value, object(0));

        harness
            .session_transaction(parent, |tx| tx.retire_latest_document(&definition, ""))
            .unwrap();
        let retired = watch.next().await.unwrap().unwrap();
        assert!(retired.retired);
        assert_eq!(retired.value.incarnation, initial.incarnation);
        assert!(retired.operations.is_empty());
        harness
            .session_transaction(parent, |tx| {
                tx.edit_latest_document(&definition, "", |_| Ok(()))
            })
            .unwrap();
        let recreated = watch.next().await.unwrap().unwrap();
        assert_ne!(recreated.value.incarnation, initial.incarnation);
        assert_eq!(recreated.operations, vec![json!(["r", {"n": 0}])]);
        cancel.cancel();
        assert!(watch.next().await.unwrap().is_none());
        assert_eq!(watch.end_reason(), Some(&ViewWatchEnd::Aborted));
    })
    .await
    .expect("local commits should wake current document watches");
}

#[test]
fn typed_document_edits_keep_fields_and_commit_with_entries() {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Settings {
        n: i64,
        #[serde(flatten)]
        extra: Map<String, Value>,
    }
    #[derive(serde::Serialize, serde::Deserialize)]
    struct PartialSettings {
        n: i64,
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h.create_conversation(config()).unwrap();
    let address = address();
    let entry = h
        .session_transaction(id, |tx| {
            tx.edit_document(
                &address,
                || Settings {
                    n: 1,
                    extra: Map::new(),
                },
                |draft| {
                    draft.extra.insert("olderField".into(), json!("retained"));
                    Ok(())
                },
            )?;
            assert!(matches!(
                tx.edit_document(
                    &address,
                    || PartialSettings { n: 9 },
                    |_| -> Result<(), DocumentError> { panic!("losing fields must be rejected") }
                ),
                Err(DocumentError::InvalidDocument)
            ));
            let n = tx.edit_document(
                &address,
                || panic!("the draft already exists"),
                |draft: &mut Settings| {
                    draft.n += 1;
                    Ok(draft.n)
                },
            )?;
            let entry = tx.append_entry("note", Some(json!(n)))?;
            Ok(entry)
        })
        .unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let document = h.document(&address).unwrap().unwrap();
    assert_eq!(document.value["n"], 2);
    assert_eq!(document.value["olderField"], "retained");
    assert_eq!(h.conversation(id).unwrap().application_writes[0].id, entry);
}

#[test]
fn defined_document_incarnations_survive_reopen_and_fork_independently() {
    use pi_rs_durable::document::{ConversationDocument, DefinedDocumentFork};
    use std::num::NonZeroU32;

    #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct Settings {
        level: i64,
    }
    let mut definition = ConversationDocument {
        kind: "settings".into(),
        version: NonZeroU32::MIN,
        initial: Settings { level: 1 },
        fork: DefinedDocumentFork::Initial,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let root = harness.create_conversation(config()).unwrap();
    let original = harness
        .session_transaction(root, |tx| {
            assert!(tx.defined_document(&definition, "main")?.is_none());
            tx.edit_defined_document(&definition, "main", |draft| {
                draft.level = 5;
                Ok(())
            })?;
            tx.append_entry("settings.updated", Some(json!(5)))?;
            Ok(tx.defined_document(&definition, "main")?.unwrap())
        })
        .unwrap();
    assert_eq!(original.value.level, 5);
    let raw = Address {
        scope: root.to_string(),
        name: definition.kind.clone(),
        key: "main".into(),
    };
    assert!(matches!(
        harness.session_transaction(root, |tx| tx.delete_document(&raw)),
        Err(Error::Document(DocumentError::InvalidDocumentDefinition))
    ));
    let store = Store::open(&path).unwrap();
    let docs = Documents::new(&store);
    let version = docs.get(&raw).unwrap().unwrap().version;
    let policy = docs.fork_policy(&raw).unwrap().unwrap();

    let mut tx = Transaction::new();
    tx.delete(&raw, version).unwrap();
    assert!(matches!(
        tx.commit(&store),
        Err(DocumentError::Store(
            durable_store::Error::InvalidDocumentLifecycle
        ))
    ));
    let mut tx = pi_rs_durable::document::HostTransaction::new(&store);
    tx.delete(&raw, version).unwrap();
    assert!(matches!(
        tx.commit(),
        Err(DocumentError::Store(
            durable_store::Error::InvalidDocumentLifecycle
        ))
    ));
    let mut tx = Transaction::new();
    tx.set_fork_policy(&raw, Expected::Version(policy.version), &policy.policy)
        .unwrap();
    assert!(matches!(
        tx.commit(&store),
        Err(DocumentError::Store(
            durable_store::Error::InvalidDocumentLifecycle
        ))
    ));
    assert_eq!(docs.get(&raw).unwrap().unwrap().version, version);
    assert_eq!(docs.fork_policy(&raw).unwrap().unwrap(), policy);
    let fork = harness.fork(root).unwrap();
    let inherited = harness
        .session_transaction(fork, |tx| {
            Ok(tx.defined_document(&definition, "main")?.unwrap())
        })
        .unwrap();
    assert_eq!(inherited.value.level, 1);
    assert_ne!(inherited.incarnation, original.incarnation);
    assert!(
        harness
            .session_transaction(root, |tx| {
                assert!(tx.retire_defined_document(&definition, "main")?);
                assert!(tx.defined_document(&definition, "main")?.is_none());
                Err::<(), _>(DocumentError::InvalidDocumentDefinition)
            })
            .is_err()
    );
    assert_eq!(
        harness
            .session_transaction(root, |tx| tx.defined_document(&definition, "main"))
            .unwrap(),
        Some(original.clone())
    );
    harness
        .session_transaction(root, |tx| {
            assert!(tx.retire_defined_document(&definition, "main")?);
            Ok(())
        })
        .unwrap();
    drop(harness);
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let restored = harness
        .session_transaction(root, |tx| {
            assert!(tx.defined_document(&definition, "main")?.is_none());
            assert!(!tx.retire_defined_document(&definition, "main")?);
            tx.edit_defined_document(&definition, "main", |_| Ok(()))?;
            Ok(tx.defined_document(&definition, "main")?.unwrap())
        })
        .unwrap();
    assert_ne!(restored.incarnation, original.incarnation);
    assert_eq!(restored.value.level, 1);
    assert_eq!(
        harness
            .session_transaction(fork, |tx| tx.defined_document(&definition, "main"))
            .unwrap(),
        Some(inherited)
    );
    definition.version = NonZeroU32::new(2).unwrap();
    assert!(matches!(
        harness.session_transaction(root, |tx| tx.defined_document(&definition, "main")),
        Err(Error::Document(DocumentError::InvalidDocumentDefinition))
    ));
    let old = ConversationDocument {
        kind: definition.kind.clone(),
        version: NonZeroU32::MIN,
        initial: definition.initial.clone(),
        fork: definition.fork,
    };
    harness
        .session_transaction(root, |tx| {
            tx.migrate_defined_document(&old, &definition, "main", |mut draft| {
                draft.level += 10;
                Ok(draft)
            })
        })
        .unwrap();
    let migrated = harness
        .session_transaction(root, |tx| {
            Ok(tx.defined_document(&definition, "main")?.unwrap())
        })
        .unwrap();
    assert_eq!(migrated.incarnation, restored.incarnation);
    assert_eq!(migrated.value.level, 11);
}

#[test]
fn entries_and_documents_read_your_writes_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let id = h
        .session_transaction(conversation, |tx| {
            assert!(tx.document(&address())?.is_none());
            tx.put_document(&address(), object(1))?;
            let first = tx.append_entry("note", Some(json!({"body":"first"})))?;
            assert_eq!(tx.document(&address())?, Some(object(1)));
            tx.delete_document(&address())?;
            assert!(tx.document(&address())?.is_none());
            tx.put_document(&address(), object(2))?;
            let second = tx.append_entry("note", Some(json!({"body":"second"})))?;
            assert_eq!(
                tx.entries()
                    .iter()
                    .map(|entry| entry.id)
                    .collect::<Vec<_>>(),
                vec![first, second]
            );
            assert_eq!(tx.document(&address())?, Some(object(2)));
            Ok(second)
        })
        .unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let c = h.conversation(conversation).unwrap();
    assert_eq!(c.application_writes.len(), 2);
    assert_eq!(c.application_writes[1].id, id);
    assert!(
        c.application_writes
            .iter()
            .all(|entry| entry.placed && !entry.withdrawn)
    );
    let history = h
        .history(
            conversation,
            pi_rs_durable::observer::Cursor(0),
            std::num::NonZeroUsize::new(32).unwrap(),
        )
        .unwrap();
    assert_eq!(
        history.records.last().unwrap().value["application_writes"][1]["id"],
        json!(id)
    );
    let store = Store::open(&path).unwrap();
    assert_eq!(
        Documents::new(&store)
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(2)
    );
}

#[test]
fn callback_error_discards_entries_and_documents() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let result: Result<(), Error> = h.session_transaction(conversation, |tx| {
        tx.document_draft(&address(), object(1))?
            .insert("discard".into(), json!(true));
        tx.append_entry("note", Some(json!(1)))?;
        Err(DocumentError::InvalidApplicationEntry)
    });
    assert!(matches!(
        result,
        Err(Error::Document(DocumentError::InvalidApplicationEntry))
    ));
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .is_empty()
    );
    assert!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .is_none()
    );
}

#[test]
fn read_only_session_does_not_publish_a_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let head = h.history_head(conversation).unwrap();
    h.session_transaction(conversation, |tx| {
        assert!(tx.document(&address())?.is_none());
        assert!(tx.entries().is_empty());
        Ok(())
    })
    .unwrap();
    assert_eq!(h.history_head(conversation).unwrap(), head);
}

#[test]
fn document_conflict_rolls_back_entry_without_replaying_callback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let other = Store::open(&path).unwrap();
    let mut calls = 0;
    let result = h.session_transaction(conversation, |tx| {
        calls += 1;
        assert!(tx.document(&address())?.is_none());
        tx.append_entry("note", Some(json!(1)))?;
        tx.document_draft(&address(), object(1))?
            .insert("stale".into(), json!(true));
        let mut writer = Transaction::new();
        writer.put(&address(), Expected::Missing, &object(9))?;
        writer.commit(&other)?;
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert_eq!(calls, 1);
    drop(other);
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .is_empty()
    );
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(9)
    );
}

#[test]
fn document_policy_conflict_rolls_back_entry_and_draft() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h.create_conversation(config()).unwrap();
    let store = Store::open(path).unwrap();
    let address = address();
    let result = h.session_transaction(id, |tx| {
        tx.set_document_fork_policy(&address, ForkPolicy::Current)?;
        tx.document_draft(&address, object(1))?;
        tx.append_entry("note", None)?;
        let mut concurrent = Transaction::new();
        concurrent.set_fork_policy(
            &address,
            Expected::Missing,
            &ForkPolicy::Initial { value: object(9) },
        )?;
        concurrent.commit(&store)?;
        assert_eq!(tx.document_fork_policy(&address)?, ForkPolicy::Current);
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    let documents = Documents::new(&store);
    assert!(documents.get(&address).unwrap().is_none());
    assert_eq!(
        documents.fork_policy(&address).unwrap().unwrap().policy,
        ForkPolicy::Initial { value: object(9) }
    );
    assert!(h.conversation(id).unwrap().application_writes.is_empty());
}

#[test]
fn conversation_abort_conflict_rolls_back_documents_and_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let other = Store::open(&path).unwrap();
    let result = h.session_transaction(conversation, |tx| {
        tx.put_document(&address(), object(1))?;
        tx.append_entry("note", None)?;
        let key = format!("runtime/conversation/{conversation}").into_bytes();
        let entry = other.get(&key)?.unwrap();
        let mut state: Value = serde_json::from_slice(&entry.value)?;
        state["abort_requested"] = json!(true);
        other.commit(
            &[Check {
                key: key.clone(),
                expected: Expected::Version(entry.version),
            }],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&state)?,
            }],
        )?;
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    drop(other);
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .is_empty()
    );
    assert!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .is_none()
    );
}

#[test]
fn read_only_missing_document_detects_create_delete_aba() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let other = Store::open(&path).unwrap();
    let result = h.session_transaction(conversation, |tx| {
        assert!(tx.document(&address())?.is_none());
        let mut writer = Transaction::new();
        writer.put(&address(), Expected::Missing, &object(1))?;
        writer.commit(&other)?;
        let version = Documents::new(&other).get(&address())?.unwrap().version;
        let mut writer = Transaction::new();
        writer.delete(&address(), version)?;
        writer.commit(&other)?;
        tx.append_entry("note", None)?;
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .is_empty()
    );
}

#[test]
fn queued_reset_rejects_entry_without_losing_prior_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    h.submit(conversation, None, "active".into()).unwrap();
    h.reset(conversation, None).unwrap();
    let result = h.session_transaction(conversation, |tx| {
        tx.put_document(&address(), object(1))?;
        tx.append_entry("note", None)?;
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Document(DocumentError::SessionEntryBlocked))
    ));
    assert!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .is_empty()
    );
    h.session_transaction(conversation, |tx| tx.put_document(&address(), object(2)))
        .unwrap();
    assert_eq!(
        Documents::new(&Store::open(dir.path().join("db")).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(2)
    );
}

#[test]
fn reserved_entry_kinds_fail_without_writing_documents() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    for kind in ["", "pi.internal"] {
        let result = h.session_transaction(conversation, |tx| {
            tx.put_document(&address(), object(1))?;
            tx.append_entry(kind, None)?;
            Ok(())
        });
        assert!(matches!(
            result,
            Err(Error::Document(DocumentError::InvalidSessionEntry))
        ));
    }
    assert!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .is_empty()
    );
    assert!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn scheduler_commits_the_same_session_transaction() {
    use pi_rs_durable::runtime::Scheduler;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    let entry = scheduler
        .session_transaction(id, |tx| {
            tx.put_document(&address(), object(4))?;
            tx.append_entry("note", Some(json!("scheduler")))
        })
        .unwrap();
    assert_eq!(
        scheduler.conversation(id).unwrap().application_writes[0].id,
        entry
    );
    scheduler.shutdown().await.unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(id).unwrap().application_writes[0].id, entry);
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(4)
    );
}

#[cfg(unix)]
#[test]
fn session_transaction_kill_fixture() {
    use std::io::Write;
    let Ok(path) = std::env::var("PI_SESSION_TRANSACTION_KILL_DB") else {
        return;
    };
    let mut h = Harness::open_paused(path, options()).unwrap();
    let id = h.create_conversation(config()).unwrap();
    h.session_transaction(id, |tx| {
        tx.put_document(&address(), object(7))?;
        tx.append_entry("note", Some(json!("killed")))?;
        Ok(())
    })
    .unwrap();
    println!("SESSION_COMMITTED {id}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn committed_session_transaction_survives_process_kill() {
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        sync::mpsc,
        time::Duration,
    };
    struct KillOnDrop(Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "session_transaction_kill_fixture", "--nocapture"])
            .env("PI_SESSION_TRANSACTION_KILL_DB", &path)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let line = line.unwrap();
            if let Some((_, id)) = line.split_once("SESSION_COMMITTED ") {
                let _ = tx.send(id.trim().to_owned());
                break;
            }
        }
    });
    let id = Uuid::parse_str(&rx.recv_timeout(Duration::from_secs(30)).unwrap()).unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        h.conversation(id).unwrap().application_writes[0].data,
        Some(json!("killed"))
    );
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(7)
    );
}

#[test]
fn existing_submission_notification_survives_session_commit() {
    use pi_rs_durable::{
        runtime::{AdmissionOptions, SubmissionNotify, WithdrawResult, submission_settled_signal},
        task::{Checkpoint, Task, TaskOwner},
        task_store::{Save, TaskStore},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap();
    let store = Store::open(&path).unwrap();
    TaskStore::new(&store).save(&[Save::Create(&task)]).unwrap();
    h.submit(conversation, None, "active".into()).unwrap();
    let id = h
        .submit_with_notification(
            conversation,
            None,
            "queued".into(),
            AdmissionOptions::default(),
            SubmissionNotify {
                task_id: task.id(),
                key: "done".into(),
            },
        )
        .unwrap();
    h.session_transaction(conversation, |tx| {
        tx.append_entry("note", None)?;
        tx.put_document(&address(), object(5))?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        h.withdraw_submission(conversation, id).unwrap(),
        WithdrawResult::Aborted
    );
    drop(h);
    drop(store);
    let store = Store::open(&path).unwrap();
    let value = TaskStore::new(&store)
        .read_typed_signal(task.id(), &submission_settled_signal(), "done")
        .unwrap()
        .unwrap();
    assert_eq!(value["id"], json!(id));
    assert_eq!(value["reason"], "aborted");
    assert_eq!(
        Documents::new(&store)
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(5)
    );
}

#[test]
fn unrelated_document_write_does_not_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let other = Store::open(&path).unwrap();
    let unrelated = Address {
        scope: "session".into(),
        name: "other".into(),
        key: "".into(),
    };
    h.session_transaction(conversation, |tx| {
        assert!(tx.document(&address())?.is_none());
        let mut writer = Transaction::new();
        writer.put(&unrelated, Expected::Missing, &object(9))?;
        writer.commit(&other)?;
        tx.put_document(&address(), object(1))?;
        tx.append_entry("note", None)?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        h.conversation(conversation)
            .unwrap()
            .application_writes
            .len(),
        1
    );
    assert_eq!(
        Documents::new(&other)
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(1)
    );
    assert_eq!(
        Documents::new(&other)
            .get(&unrelated)
            .unwrap()
            .unwrap()
            .value,
        object(9)
    );
}

fn notification_target(path: &std::path::Path, conversation: Uuid) -> Uuid {
    use pi_rs_durable::{
        task::{Checkpoint, Task, TaskOwner},
        task_store::{Save, TaskStore},
    };
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap();
    TaskStore::new(&Store::open(path).unwrap())
        .save(&[Save::Create(&task)])
        .unwrap();
    task.id()
}
fn notification(task_id: Uuid) -> pi_rs_durable::runtime::SubmissionNotify {
    pi_rs_durable::runtime::SubmissionNotify {
        task_id,
        key: "done".into(),
    }
}
fn receipt(path: &std::path::Path, task: Uuid) -> Option<Value> {
    use pi_rs_durable::{runtime::submission_settled_signal, task_store::TaskStore};
    TaskStore::new(&Store::open(path).unwrap())
        .read_typed_signal(task, &submission_settled_signal(), "done")
        .unwrap()
}

#[test]
fn admission_write_atomically_commits_notification_document_and_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    let id = h
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(42))?;
            let id = tx.submit_write(
                Some("request".into()),
                "note".into(),
                Some(json!("submitted")),
                Some(notification(task)),
            )?;
            let entry = tx.append_entry("note", Some(json!("staged")))?;
            assert_eq!(
                tx.entries().iter().map(|e| e.id).collect::<Vec<_>>(),
                vec![id, entry]
            );
            assert_eq!(tx.document(&address())?, Some(object(42)));
            Ok(id)
        })
        .unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(c).unwrap().application_writes.len(), 2);
    assert_eq!(receipt(&path, task).unwrap()["id"], json!(id));
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(42)
    );
}

#[test]
fn admissions_deduplicate_before_validation_and_obey_table_write_boundary() {
    use pi_rs_durable::runtime::AdmissionOptions;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let original = h.submit(c, Some("same".into()), "hello".into()).unwrap();
    h.session_transaction(c, |tx| {
        tx.put_document(&address(), object(1))?;
        assert_eq!(
            tx.submit_input(
                Some("same".into()),
                "".into(),
                AdmissionOptions::default(),
                Some(notification(Uuid::new_v4()))
            )?,
            original
        );
        assert!(matches!(
            tx.submit_continue(Some("same".into()), None),
            Err(DocumentError::InvalidSessionAdmission(_))
        ));
        tx.append_entry("note", None)?;
        assert!(matches!(
            tx.submit_input(
                Some("same".into()),
                "hello".into(),
                AdmissionOptions::default(),
                None
            ),
            Err(DocumentError::ReadAfterWrite)
        ));
        Ok(())
    })
    .unwrap();
    assert_eq!(h.conversation(c).unwrap().submissions.len(), 1);
    let d = h.create_conversation(config()).unwrap();
    h.session_transaction(d, |tx| {
        tx.submit_continue(None, None)?;
        assert!(matches!(
            tx.submit_write(None, "note".into(), None, None),
            Err(DocumentError::ReadAfterWrite)
        ));
        Ok(())
    })
    .unwrap();
    assert_eq!(h.conversation(d).unwrap().submissions.len(), 1);
}

#[test]
fn admission_callback_and_document_conflicts_roll_back_signal_and_entry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    let failed: Result<(), Error> = h.session_transaction(c, |tx| {
        tx.put_document(&address(), object(1))?;
        tx.submit_write(None, "note".into(), None, Some(notification(task)))?;
        tx.append_entry("note", None)?;
        Err(DocumentError::InvalidApplicationEntry)
    });
    assert!(failed.is_err());
    let other = Store::open(&path).unwrap();
    let mut calls = 0;
    let failed = h.session_transaction(c, |tx| {
        calls += 1;
        tx.put_document(&address(), object(1))?;
        tx.submit_write(None, "note".into(), None, Some(notification(task)))?;
        tx.append_entry("note", None)?;
        let mut writer = Transaction::new();
        writer.put(&address(), Expected::Missing, &object(9))?;
        writer.commit(&other)?;
        Ok(())
    });
    assert!(matches!(
        failed,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert_eq!(calls, 1);
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert!(h.conversation(c).unwrap().application_writes.is_empty());
    assert!(receipt(&path, task).is_none());
    assert_eq!(
        Documents::new(&other)
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(9)
    );
}

#[test]
fn abort_race_rolls_back_admission_document_and_notification() {
    use pi_rs_durable::runtime::AdmissionOptions;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    let other = Store::open(&path).unwrap();
    let result = h.session_transaction(c, |tx| {
        tx.put_document(&address(), object(1))?;
        tx.submit_input(
            Some("race".into()),
            "hello".into(),
            AdmissionOptions::default(),
            Some(notification(task)),
        )?;
        tx.append_entry("note", None)?;
        let key = format!("runtime/conversation/{c}").into_bytes();
        let entry = other.get(&key)?.unwrap();
        let mut state: Value = serde_json::from_slice(&entry.value)?;
        state["abort_requested"] = json!(true);
        other.commit(
            &[Check {
                key: key.clone(),
                expected: Expected::Version(entry.version),
            }],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&state)?,
            }],
        )?;
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let state = h.conversation(c).unwrap();
    assert!(state.submissions.is_empty() && state.application_writes.is_empty());
    assert!(receipt(&path, task).is_none());
    assert!(Documents::new(&other).get(&address()).unwrap().is_none());
}

#[test]
fn queued_input_notification_survives_reopen_and_withdrawal() {
    use pi_rs_durable::runtime::{AdmissionOptions, WithdrawResult};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    h.submit(c, None, "active".into()).unwrap();
    let id = h
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(2))?;
            let id = tx.submit_input(
                Some("queued".into()),
                "queued".into(),
                AdmissionOptions::default(),
                Some(notification(task)),
            )?;
            tx.append_entry("note", None)?;
            Ok(id)
        })
        .unwrap();
    assert!(receipt(&path, task).is_none());
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let other_task = notification_target(&path, c);
    h.session_transaction(c, |tx| {
        assert_eq!(
            tx.submit_input(
                Some("queued".into()),
                "".into(),
                AdmissionOptions::default(),
                Some(notification(other_task))
            )?,
            id
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(
        h.withdraw_submission(c, id).unwrap(),
        WithdrawResult::Aborted
    );
    assert_eq!(receipt(&path, task).unwrap()["reason"], "aborted");
    assert!(receipt(&path, other_task).is_none());
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(2)
    );
}

#[tokio::test]
async fn continue_admission_settles_notification_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    let id = h
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(3))?;
            let id = tx.submit_continue(Some("continue".into()), Some(notification(task)))?;
            tx.append_entry("note", None)?;
            Ok(id)
        })
        .unwrap();
    assert!(receipt(&path, task).is_none());
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.resume_conversation(c, &pi_rs_core::CancellationToken::new())
        .await
        .unwrap();
    let receipt = receipt(&path, task).unwrap();
    assert_eq!(receipt["id"], json!(id));
    assert_eq!(receipt["reason"], "nothing_to_answer");
    assert_eq!(h.conversation(c).unwrap().application_writes.len(), 1);
}

#[cfg(unix)]
#[test]
fn session_admission_kill_fixture() {
    use std::io::Write;
    let Ok(path) = std::env::var("PI_SESSION_ADMISSION_KILL_DB") else {
        return;
    };
    let path = std::path::Path::new(&path);
    let mut h = Harness::open_paused(path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(path, c);
    let id = h
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(7))?;
            let id = tx.submit_write(
                Some("kill".into()),
                "note".into(),
                None,
                Some(notification(task)),
            )?;
            tx.append_entry("note", None)?;
            Ok(id)
        })
        .unwrap();
    println!("ADMISSION_COMMITTED {c} {task} {id}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn session_admission_survives_process_kill() {
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        sync::mpsc,
        time::Duration,
    };
    struct KillOnDrop(Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "session_admission_kill_fixture", "--nocapture"])
            .env("PI_SESSION_ADMISSION_KILL_DB", &path)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let line = line.unwrap();
            if let Some((_, ids)) = line.split_once("ADMISSION_COMMITTED ") {
                let _ = tx.send(ids.to_owned());
                break;
            }
        }
    });
    let ids = rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let ids = ids
        .split_whitespace()
        .map(|s| Uuid::parse_str(s).unwrap())
        .collect::<Vec<_>>();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(ids[0]).unwrap().application_writes.len(), 2);
    assert_eq!(receipt(&path, ids[1]).unwrap()["id"], json!(ids[2]));
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(7)
    );
}

struct Answer;
#[async_trait]
impl Model for Answer {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, ModelError> {
        use futures_util::{StreamExt, stream};
        use pi_rs_core::ModelEvent;
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("answer".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])
        .boxed())
    }
}

#[tokio::test]
async fn input_admission_completes_and_notifies_after_reopen() {
    use pi_rs_durable::runtime::AdmissionOptions;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut opts = options();
    opts.model = Arc::new(Answer);
    let mut h = Harness::open_paused(&path, opts).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    let id = h
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(8))?;
            let id = tx.submit_input(
                Some("input".into()),
                "hello".into(),
                AdmissionOptions::default(),
                Some(notification(task)),
            )?;
            tx.append_entry("note", None)?;
            Ok(id)
        })
        .unwrap();
    drop(h);
    let mut opts = options();
    opts.model = Arc::new(Answer);
    let mut h = Harness::open_paused(&path, opts).unwrap();
    h.resume_conversation(c, &pi_rs_core::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(receipt(&path, task).unwrap()["id"], json!(id));
    assert_eq!(h.conversation(c).unwrap().application_writes.len(), 1);
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(8)
    );
}

#[test]
fn transactional_queued_write_is_settled_on_withdrawal() {
    use pi_rs_durable::runtime::WithdrawResult;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    h.submit(c, None, "active".into()).unwrap();
    h.reset(c, None).unwrap();
    let id = h
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(9))?;
            let id = tx.submit_write(
                Some("queued-write".into()),
                "note".into(),
                None,
                Some(notification(task)),
            )?;
            assert!(matches!(
                tx.append_entry("note", None),
                Err(DocumentError::SessionEntryBlocked)
            ));
            Ok(id)
        })
        .unwrap();
    assert!(receipt(&path, task).is_none());
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        h.withdraw_submission(c, id).unwrap(),
        WithdrawResult::Aborted
    );
    assert_eq!(receipt(&path, task).unwrap()["reason"], "aborted");
}

#[test]
fn concurrent_duplicate_request_conflicts_without_replaying_callback() {
    use pi_rs_durable::runtime::AdmissionOptions;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    // Capture a real admission as the independently committed competing state.
    let template = h.create_conversation(config()).unwrap();
    let winner = h
        .submit(template, Some("shared".into()), "winner".into())
        .unwrap();
    let template_state = serde_json::to_value(h.conversation(template).unwrap()).unwrap();
    let mut winning_state = serde_json::to_value(h.conversation(c).unwrap()).unwrap();
    winning_state["submissions"] = template_state["submissions"].clone();
    let other = Store::open(&path).unwrap();
    let mut calls = 0;
    let result = h.session_transaction(c, |tx| {
        calls += 1;
        tx.put_document(&address(), object(1))?;
        tx.submit_input(
            Some("shared".into()),
            "first".into(),
            AdmissionOptions::default(),
            None,
        )?;
        let key = format!("runtime/conversation/{c}").into_bytes();
        let current = other.get(&key)?.unwrap();
        other.commit(
            &[Check {
                key: key.clone(),
                expected: Expected::Version(current.version),
            }],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&winning_state)?,
            }],
        )?;
        Ok(())
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert_eq!(calls, 1);
    let state = h.conversation(c).unwrap();
    assert_eq!(state.submissions.len(), 1);
    assert_eq!(state.submissions[0].id, winner);
    assert!(Documents::new(&other).get(&address()).unwrap().is_none());
}

#[test]
fn rejected_policy_does_not_modify_transaction_candidate() {
    use pi_rs_durable::{runtime::AdmissionOptions, state::AdmissionError};
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let c = h.create_conversation(config()).unwrap();
    h.session_transaction(c, |tx| {
        let options = AdmissionOptions {
            reject_when_idle: true,
            ..Default::default()
        };
        assert!(matches!(
            tx.submit_input(None, "hello".into(), options, None),
            Err(DocumentError::SessionAdmission(AdmissionError::Idle))
        ));
        tx.submit_write(None, "note".into(), None, None)?;
        Ok(())
    })
    .unwrap();
    let state = h.conversation(c).unwrap();
    assert!(state.submissions.is_empty());
    assert_eq!(state.application_writes.len(), 1);
}

#[tokio::test]
async fn scheduler_admission_commits_notification_with_document() {
    use pi_rs_durable::runtime::Scheduler;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let c = scheduler.create_conversation(config()).unwrap();
    let task = notification_target(&path, c);
    let id = scheduler
        .session_transaction(c, |tx| {
            tx.put_document(&address(), object(11))?;
            let id = tx.submit_write(None, "note".into(), None, Some(notification(task)))?;
            tx.append_entry("note", None)?;
            Ok(id)
        })
        .unwrap();
    scheduler.shutdown().await.unwrap();
    assert_eq!(receipt(&path, task).unwrap()["id"], json!(id));
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(c).unwrap().application_writes.len(), 2);
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&address())
            .unwrap()
            .unwrap()
            .value,
        object(11)
    );
}

#[test]
fn input_entry_and_document_commit_together_and_survive_reopen() {
    use pi_rs_durable::{input_entry::InputEntry, runtime::AdmissionOptions};
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h.create_conversation(config()).unwrap();
    let entry = InputEntry {
        kind: "app.invoice".into(),
        data: Some(json!({"id": 42})),
    };
    h.session_transaction(conversation, |tx| {
        tx.submit_input_with_entry(
            Some("invoice".into()),
            "review".into(),
            AdmissionOptions::default(),
            None,
            entry.clone(),
        )?;
        tx.document_draft(&address(), object(42))?;
        Ok(())
    })
    .unwrap();
    drop(h);

    let h = Harness::open_paused(&path, options()).unwrap();
    let page = h
        .session_messages(
            &h.session_messages_start(conversation).unwrap(),
            NonZeroUsize::new(16).unwrap(),
        )
        .unwrap();
    let user = page.entries.iter().find(|entry| matches!(&entry.message, pi_rs_core::Message::User { content } if content == "review")).unwrap();
    assert_eq!(user.input_entry.as_ref(), Some(&entry));
    let store = Store::open(&path).unwrap();
    assert_eq!(
        Documents::new(&store)
            .get(&address())
            .unwrap()
            .unwrap()
            .value["n"],
        42
    );
}
