use super::*;
use futures_util::{StreamExt, stream};
use pi_rs_core::{ModelEvent, ModelRequest, ModelStream};

struct ModelStub;
#[async_trait::async_trait]
impl Model for ModelStub {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, pi_rs_core::Error> {
        Ok(stream::iter(vec![Ok(ModelEvent::Complete {
            calls: vec![],
            usage: None,
        })])
        .boxed())
    }
}
fn options() -> Options {
    Options {
        model: Arc::new(ModelStub),
        tools: vec![],
        restart_limit: 3,
        max_turns: 5,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    }
}

// Model a batch prepared by a legacy writer before the stricter admission rule.
fn legacy_child_batch(
    store: &durable_store::Store,
    owner: &crate::task::TaskOwner,
    children: &[crate::task::Task],
    host: Option<(&[u8], &[u8])>,
) -> crate::task_store::OwnedBatch {
    let mut checks = vec![crate::ownership_edge::abort_fence_check(store, owner).unwrap()];
    let mut mutations = Vec::new();
    for child in children {
        let key = crate::task_store::key(child.id());
        checks.push(Check {
            key: key.clone(),
            expected: Expected::Missing,
        });
        mutations.push(Mutation::Put {
            key,
            value: serde_json::to_vec(child).unwrap(),
        });
    }
    if let Some((key, value)) = host {
        checks.push(Check {
            key: key.to_vec(),
            expected: Expected::Missing,
        });
        mutations.push(Mutation::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }
    crate::task_store::OwnedBatch { checks, mutations }
}

#[tokio::test]
async fn copyable_attempt_survives_real_pending_usage_settlement() {
    struct WaitingModel {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    #[async_trait::async_trait]
    impl Model for WaitingModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream, pi_rs_core::Error> {
            Ok(stream::iter(vec![
                Ok(ModelEvent::Text("published partial".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])
            .boxed())
        }
        async fn record_usage(
            &self,
            _: Uuid,
            _: &pi_rs_core::UsageReport,
        ) -> Result<(), pi_rs_core::Error> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let mut opts = options();
    opts.model = Arc::new(WaitingModel {
        entered: entered.clone(),
        release: release.clone(),
    });
    let mut h = Harness::open_paused(dir.path().join("db"), opts).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let submission = h.submit(id, None, "prompt".into()).unwrap();
    let owner = h.owner.clone();
    let cancel = CancellationToken::new();
    {
        let future = h.drive(id, &cancel);
        tokio::pin!(future);
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(10), entered.notified()) => result.expect("accounting did not start"),
            result = &mut future => panic!("drive finished before accounting: {result:?}"),
        }
        let entry = owner.store().get(&Harness::key(id)).unwrap().unwrap();
        let state: Conversation = serde_json::from_slice(&entry.value).unwrap();
        let Phase::Accounting { request_id, .. } = state.phase else {
            panic!("not accounting")
        };
        assert_eq!(
            state.copyable_model_request_id(submission),
            Some(request_id)
        );
        assert_eq!(state.model_request_id(submission), None);
        assert!(state.messages.is_empty());
        release.notify_one();
        future.await.unwrap();
    }
    let state = h.conversation(id).unwrap();
    assert_eq!(state.copyable_model_request_id(submission), None);
    assert!(state.messages.iter().any(|message| matches!(message, Message::Assistant { content, .. } if content == "published partial")));
}

#[test]
fn copyable_attempt_keeps_accounting_identity_and_rejects_abort_or_other_scope() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let submission = h.submit(id, None, "prompt".into()).unwrap();
    let mut state = h.conversation(id).unwrap();
    let request = Uuid::new_v4();
    state.active = Some(submission);
    state
        .submissions
        .iter_mut()
        .find(|s| s.id == submission)
        .unwrap()
        .status = Status::Running;
    state.phase = Phase::ModelRunning {
        turns: 0,
        request_id: request,
        restarts: 0,
    };
    assert_eq!(state.copyable_model_request_id(submission), Some(request));
    assert_eq!(state.copyable_model_request_id(Uuid::new_v4()), None);
    state.phase = Phase::Accounting {
        turns: 0,
        request_id: request,
        response: Box::new(CompletedGeneration {
            content: "complete".into(),
            calls: vec![],
            usage: None,
            metadata: Default::default(),
        }),
    };
    assert_eq!(state.copyable_model_request_id(submission), Some(request));
    assert_eq!(state.model_request_id(submission), None);
    state.abort_requested = true;
    assert_eq!(state.copyable_model_request_id(submission), None);
    state.abort_requested = false;
    state
        .submissions
        .iter_mut()
        .find(|s| s.id == submission)
        .unwrap()
        .status = Status::Unanswered {
        reason: "aborted".into(),
    };
    assert_eq!(state.copyable_model_request_id(submission), None);
    state
        .submissions
        .iter_mut()
        .find(|s| s.id == submission)
        .unwrap()
        .status = Status::Running;
    state.phase = Phase::Idle;
    assert_eq!(state.copyable_model_request_id(submission), None);
}

#[test]
fn display_entry_forks_use_original_commit_and_reopen() {
    use crate::document::{Address, Documents, ForkPolicy, Transaction};
    use durable_store::Store;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "old".into(),
            system_prompt: "original".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let db = Store::open(&path).unwrap();
    let address = Address {
        scope: parent.to_string(),
        name: "state".into(),
        key: String::new(),
    };
    let mut tx = Transaction::new();
    tx.put(
        &address,
        Expected::Missing,
        serde_json::json!({"n":1}).as_object().unwrap(),
    )
    .unwrap();
    let current_address = Address {
        name: "current-state".into(),
        ..address.clone()
    };
    tx.put(
        &current_address,
        Expected::Missing,
        serde_json::json!({"n":10}).as_object().unwrap(),
    )
    .unwrap();
    tx.set_fork_policy(&current_address, Expected::Missing, &ForkPolicy::Current)
        .unwrap();
    tx.commit(&db).unwrap();
    let first = h
        .submit_write(
            parent,
            None,
            "display.first".into(),
            Some(serde_json::json!(1)),
        )
        .unwrap();
    let mut tx = Transaction::new();
    tx.put(
        &address,
        Expected::Version(Documents::new(&db).get(&address).unwrap().unwrap().version),
        serde_json::json!({"n":2}).as_object().unwrap(),
    )
    .unwrap();
    tx.commit(&db).unwrap();
    let second = h
        .submit_write(
            parent,
            None,
            "display.second".into(),
            Some(serde_json::json!(2)),
        )
        .unwrap();
    h.reset(parent, Some("later".into())).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let child = h.fork_by_display_entry_id(parent, first).unwrap();
    let state = h.conversation(child).unwrap();
    assert_eq!(
        state
            .application_writes
            .iter()
            .map(|w| w.id)
            .collect::<Vec<_>>(),
        vec![first]
    );
    assert_eq!(state.config.model, "old");
    assert!(state.resets.is_empty());
    let child_address = Address {
        scope: child.to_string(),
        ..address.clone()
    };
    assert_eq!(h.document(&child_address).unwrap().unwrap().value["n"], 1);
    let child2 = h.fork_by_display_entry_id(parent, second).unwrap();
    assert_eq!(
        h.conversation(child2)
            .unwrap()
            .application_writes
            .iter()
            .map(|w| w.id)
            .collect::<Vec<_>>(),
        vec![first, second]
    );
    assert_eq!(
        h.document(&Address {
            scope: child2.to_string(),
            ..address
        })
        .unwrap()
        .unwrap()
        .value["n"],
        2
    );
    let regular_fork = h.fork(child2).unwrap();
    let regular_current = Address {
        scope: regular_fork.to_string(),
        ..current_address.clone()
    };
    let mut tx = Transaction::new();
    tx.put(
        &regular_current,
        Expected::Version(h.document(&regular_current).unwrap().unwrap().version),
        serde_json::json!({"n":77}).as_object().unwrap(),
    )
    .unwrap();
    tx.commit(&db).unwrap();
    let inherited = h.fork_by_display_entry_id(regular_fork, first).unwrap();
    let inherited_state = h.conversation(inherited).unwrap();
    assert_eq!(inherited_state.application_writes.len(), 1);
    assert_eq!(inherited_state.application_writes[0].id, first);
    assert_eq!(
        h.document(&Address {
            scope: inherited.to_string(),
            ..current_address
        })
        .unwrap()
        .unwrap()
        .value["n"],
        77
    );
    assert!(h.fork_by_display_entry_id(child, second).is_err());
    let local = h
        .submit_write(
            child,
            None,
            "display.local".into(),
            Some(serde_json::json!(3)),
        )
        .unwrap();
    h.submit_write(child, None, "display.after".into(), None)
        .unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let descendant = h.fork_by_display_entry_id(child, local).unwrap();
    let state = h.conversation(descendant).unwrap();
    assert_eq!(
        state
            .application_writes
            .iter()
            .map(|write| write.id)
            .collect::<Vec<_>>(),
        vec![first, local]
    );
    assert_eq!(state.config.model, "old");
    assert_eq!(
        h.document(&Address {
            scope: descendant.to_string(),
            ..child_address
        })
        .unwrap()
        .unwrap()
        .value["n"],
        1
    );
    let inherited = h.fork_by_display_entry_id(descendant, first).unwrap();
    let state = h.conversation(inherited).unwrap();
    assert_eq!(state.application_writes.len(), 1);
    assert_eq!(state.application_writes[0].id, first);
    assert_eq!(state.config.model, "old");
    let lineage = display_fork_origin_key(child);
    let stored = db.get(&lineage).unwrap().unwrap();
    db.commit(
        &[Check {
            key: lineage.clone(),
            expected: Expected::Version(stored.version),
        }],
        &[Mutation::Put {
            key: lineage,
            value: stored.value,
        }],
    )
    .unwrap();
    assert!(h.fork_by_display_entry_id(child, first).is_err());
}

#[test]
fn display_entry_fork_fences_races_and_authenticates_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let root = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let descendant = h.fork(root).unwrap();
    let entry = h
        .submit_write(descendant, None, "app.first".into(), None)
        .unwrap();
    let mut worker = h.worker();
    DISPLAY_FORK_BEFORE_SAVE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            worker
                .submit_write(descendant, None, "app.racing".into(), None)
                .unwrap();
        }));
    });
    assert!(matches!(
        h.fork_by_display_entry_id(descendant, entry),
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    let fork = h.fork_by_display_entry_id(descendant, entry).unwrap();
    assert_eq!(h.conversation(fork).unwrap().application_writes.len(), 1);
    assert!(h.fork_by_display_entry_id(root, entry).is_err());
    let observer = crate::observer::Observer::new(h.owner.store(), descendant);
    let page = observer
        .read(
            crate::observer::Cursor(0),
            std::num::NonZeroUsize::new(64).unwrap(),
        )
        .unwrap();
    let cursor = page
        .records
        .iter()
        .find(|r| {
            r.value["application_writes"]
                .as_array()
                .is_some_and(|writes| writes.iter().any(|w| w["id"] == serde_json::json!(entry)))
        })
        .unwrap()
        .cursor
        .0;
    let mut key = b"durable/observer/".to_vec();
    key.extend_from_slice(descendant.as_bytes());
    key.extend_from_slice(b"/r");
    key.extend_from_slice(&cursor.to_be_bytes());
    let stored = h.owner.store().get(&key).unwrap().unwrap();
    h.owner
        .store()
        .commit(
            &[Check {
                key: key.clone(),
                expected: Expected::Version(stored.version),
            }],
            &[Mutation::Put {
                key,
                value: stored.value,
            }],
        )
        .unwrap();
    assert!(h.fork_by_display_entry_id(descendant, entry).is_err());
}

#[test]
fn display_entry_fork_fences_source_transcript_rewrite() {
    for ancestor in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let root = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let (mut state, version) = h.load(root).unwrap();
        state.messages.push(Message::User {
            content: "earlier source".into(),
        });
        h.save(&state, Expected::Version(version)).unwrap();
        let (mut state, version) = h.load(root).unwrap();
        state.messages.push(Message::User {
            content: "original source".into(),
        });
        h.save(&state, Expected::Version(version)).unwrap();
        let entry = h.submit_write(root, None, "app.note".into(), None).unwrap();
        let source = h.load(root).unwrap().0.transcript.unwrap();
        let transcript = crate::transcript::Transcript::new(h.owner.store(), root);
        let position = if ancestor {
            transcript
                .read_with_blocks(&source, std::num::NonZeroUsize::MIN)
                .unwrap()
                .next
        } else {
            source
        };
        let (key, _) = transcript.entry_evidence(&position).unwrap();
        let needle = if ancestor {
            "earlier source"
        } else {
            "original source"
        };
        let owner = h.owner.clone();
        let before = owner.store().list(b"runtime/conversation/").unwrap().len();
        RESET_PROOF_BEFORE_SAVE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let record = owner.store().get(&key).unwrap().unwrap();
                let text = String::from_utf8(record.value).unwrap();
                assert!(text.contains(needle));
                let changed = text.replace(needle, "rewritten source").into_bytes();
                owner
                    .store()
                    .commit(
                        &[Check {
                            key: key.clone(),
                            expected: Expected::Version(record.version),
                        }],
                        &[Mutation::Put {
                            key,
                            value: changed,
                        }],
                    )
                    .unwrap();
            }));
        });
        assert!(matches!(
            h.fork_by_display_entry_id(root, entry),
            Err(Error::Storage(durable_store::Error::Conflict { .. }))
        ));
        assert_eq!(
            h.owner
                .store()
                .list(b"runtime/conversation/")
                .unwrap()
                .len(),
            before
        );
        // A fresh attempt must also reject the already-rewritten source.
        assert!(h.fork_by_display_entry_id(root, entry).is_err());
        drop(h);
        let mut reopened = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        assert!(reopened.fork_by_display_entry_id(root, entry).is_err());
    }
}

#[test]
fn display_entry_fork_bounds_observer_keys_and_relevant_history() {
    use crate::document::Address;
    for kind in [
        "observer-key",
        "application",
        "document",
        "unrelated-document",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let root = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let cap = crate::transcript::DISPLAY_FORK_RECORD_LIMIT;
        let key = match kind {
            "observer-key" => {
                let mut key = b"durable/observer/".to_vec();
                key.extend_from_slice(root.as_bytes());
                key.extend_from_slice(b"/r");
                key.extend_from_slice(&0u64.to_be_bytes());
                key.resize(cap + 1, b'x');
                key
            }
            "application" => crate::application_entry::key(root),
            _ => Address {
                scope: if kind == "document" {
                    root
                } else {
                    Uuid::new_v4()
                }
                .to_string(),
                name: "test".into(),
                key: "".into(),
            }
            .storage_key()
            .unwrap(),
        };
        let mut value = if kind == "application" {
            b"[]".to_vec()
        } else {
            b"{}".to_vec()
        };
        if kind != "observer-key" {
            value.resize(cap + 1, b' ');
        }
        h.owner
            .store()
            .commit(&[], &[Mutation::Put { key, value }])
            .unwrap();
        let display = h.submit_write(root, None, "app.note".into(), None).unwrap();
        let result = h.fork_by_display_entry_id(root, display);
        if kind == "unrelated-document" {
            assert!(result.is_ok(), "{kind}: {result:?}");
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(
                    error,
                    Error::Storage(durable_store::Error::DocumentFrameTooLarge)
                        | Error::Observer(crate::observer::Error::Store(
                            durable_store::Error::DocumentFrameTooLarge
                        ))
                        | Error::Document(crate::document::Error::Store(
                            durable_store::Error::DocumentFrameTooLarge
                        ))
                ),
                "{kind}: {error:?}"
            );
        }
    }
}

#[test]
fn display_entry_fork_bounds_runtime_and_observer_values_before_parsing() {
    for kind in ["root", "event", "lookahead", "fork"] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let root = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let display = h.submit_write(root, None, "app.note".into(), None).unwrap();
        let key = match kind {
            "root" => Harness::key(root),
            "fork" => format!("runtime/fork/{root}/{:020}", 1).into_bytes(),
            _ => {
                let mut key = b"durable/observer/".to_vec();
                key.extend_from_slice(root.as_bytes());
                key.extend_from_slice(b"/r");
                key.extend_from_slice(&(if kind == "event" { 1u64 } else { 2u64 }).to_be_bytes());
                key
            }
        };
        let old = h.owner.store().get(&key).unwrap().unwrap();
        let mut value = old.value;
        value.resize(crate::transcript::DISPLAY_FORK_RECORD_LIMIT + 1, b' ');
        h.owner
            .store()
            .commit(
                &[Check {
                    key: key.clone(),
                    expected: Expected::Version(old.version),
                }],
                &[Mutation::Put {
                    key: key.clone(),
                    value,
                }],
            )
            .unwrap();
        let err = h.fork_by_display_entry_id(root, display).unwrap_err();
        assert!(
            matches!(
                err,
                Error::Storage(durable_store::Error::DocumentFrameTooLarge)
                    | Error::Observer(crate::observer::Error::Store(
                        durable_store::Error::DocumentFrameTooLarge
                    ))
            ),
            "{kind}: {err:?}"
        );
        // The limit is scoped to display forks, including after an error.
        assert!(
            h.owner.store().get(&key).unwrap().unwrap().value.len()
                > crate::transcript::DISPLAY_FORK_RECORD_LIMIT
        );
    }
}

#[test]
fn display_entry_fork_bounds_transcript_before_hydration_and_proof() {
    for ancestor in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let root = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        for text in ["earlier", "latest"] {
            let (mut state, version) = h.load(root).unwrap();
            state.messages.push(Message::User {
                content: text.into(),
            });
            h.save(&state, Expected::Version(version)).unwrap();
        }
        let display = h.submit_write(root, None, "app.note".into(), None).unwrap();
        let source = h.load(root).unwrap().0.transcript.unwrap();
        let transcript = crate::transcript::Transcript::new(h.owner.store(), root);
        let position = if ancestor {
            transcript
                .read_with_blocks(&source, std::num::NonZeroUsize::MIN)
                .unwrap()
                .next
        } else {
            source.clone()
        };
        let (key, _) = transcript.entry_evidence(&position).unwrap();
        let stored = h.owner.store().get(&key).unwrap().unwrap();
        let mut oversized = stored.value;
        // Trailing whitespace preserves valid JSON while exceeding the read cap.
        oversized.resize(8 * 1024 * 1024 + 1, b' ');
        h.owner
            .store()
            .commit(
                &[Check {
                    key: key.clone(),
                    expected: Expected::Version(stored.version),
                }],
                &[Mutation::Put {
                    key,
                    value: oversized,
                }],
            )
            .unwrap();
        assert!(matches!(
            transcript.fork_source_checks(&source),
            Err(crate::transcript::Error::Store(
                durable_store::Error::DocumentFrameTooLarge
            ))
        ));
        crate::transcript::TEST_UNBOUNDED_ENTRY_READS.with(|count| count.set(0));
        crate::transcript::TEST_ENTRY_DECODES.with(|count| count.set(0));
        assert!(matches!(
            h.fork_by_display_entry_id(root, display),
            Err(Error::Transcript(crate::transcript::Error::Store(
                durable_store::Error::DocumentFrameTooLarge
            )))
        ));
        assert_eq!(
            crate::transcript::TEST_UNBOUNDED_ENTRY_READS.with(std::cell::Cell::get),
            0
        );
        assert_eq!(
            crate::transcript::TEST_ENTRY_DECODES.with(std::cell::Cell::get),
            usize::from(ancestor)
        );
        // The scoped limit does not change ordinary transcript reads.
        crate::transcript::Transcript::new(h.owner.store(), root)
            .read_with_blocks(&position, std::num::NonZeroUsize::MIN)
            .unwrap();
        assert_eq!(
            crate::transcript::TEST_UNBOUNDED_ENTRY_READS.with(std::cell::Cell::get),
            1
        );
    }
}

#[test]
fn display_entry_fork_rejects_unplaced_reset_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let root = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(root, None, "busy".into()).unwrap();
    h.reset(root, Some("reset".into())).unwrap();
    let entry = h
        .submit_write(root, None, "app.pending".into(), None)
        .unwrap();
    assert!(!h.conversation(root).unwrap().application_writes[0].placed);
    assert!(h.fork_by_display_entry_id(root, entry).is_err());
    let capture = h.session_entries_start(root).unwrap();
    let page = h
        .session_entries(&capture, std::num::NonZeroUsize::new(8).unwrap())
        .unwrap();
    assert!(page.entries.iter().all(|item| item.id() != entry));
    let settled = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let reset = h.reset(settled, Some("before entry".into())).unwrap();
    let after = h
        .submit_write(settled, None, "app.after-reset".into(), None)
        .unwrap();
    let fork = h.fork_by_display_entry_id(settled, after).unwrap();
    assert_eq!(
        h.conversation(fork).unwrap().resets.last().unwrap().id,
        reset
    );
}

#[test]
fn display_entry_fork_does_not_replay_settlement_notification() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let root = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(root),
        Checkpoint {
            phase: "start".into(),
            data: serde_json::Value::Null,
        },
        3,
    )
    .unwrap();
    TaskStore::new(h.owner.store())
        .save(&[Save::Create(&task)])
        .unwrap();
    let entry = h
        .submit_write_with_notification(
            root,
            None,
            "app.notified".into(),
            None,
            SubmissionNotify {
                task_id: task.id(),
                key: "receipt".into(),
            },
        )
        .unwrap();
    let before = TaskStore::new(h.owner.store())
        .read_typed_signal(task.id(), &submission_settled_signal(), "receipt")
        .unwrap();
    assert!(before.is_some());
    let child = h.fork_by_display_entry_id(root, entry).unwrap();
    assert!(
        TaskStore::new(h.owner.store())
            .list()
            .unwrap()
            .iter()
            .all(|record| record.task.owner() != &TaskOwner::Conversation(child))
    );
    assert!(
        h.conversation(child)
            .unwrap()
            .submission_notifications
            .is_empty()
    );
    let after = TaskStore::new(h.owner.store())
        .read_typed_signal(task.id(), &submission_settled_signal(), "receipt")
        .unwrap();
    assert_eq!(before, after);
}

#[test]
fn display_entry_fork_uses_end_of_commit_documents_for_ordered_batch() {
    use crate::document::Address;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let root = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let address = Address {
        scope: root.to_string(),
        name: "state".into(),
        key: String::new(),
    };
    let entry = h
        .session_transaction(root, |tx| {
            let id = tx.append_entry("app.single", None)?;
            tx.put_document(
                &address,
                serde_json::json!({"value":"at commit"})
                    .as_object()
                    .unwrap()
                    .clone(),
            )?;
            Ok(id)
        })
        .unwrap();
    let fork = h.fork_by_display_entry_id(root, entry).unwrap();
    let child_address = Address {
        scope: fork.to_string(),
        ..address.clone()
    };
    assert_eq!(
        h.document(&child_address).unwrap().unwrap().value["value"],
        "at commit"
    );
    let (first, second) = h
        .session_transaction(root, |tx| {
            let first = tx.append_entry("app.first", None)?;
            tx.put_document(
                &address,
                serde_json::json!({"value":"batch final"})
                    .as_object()
                    .unwrap()
                    .clone(),
            )?;
            Ok((first, tx.append_entry("app.second", None)?))
        })
        .unwrap();
    let first_fork = h.fork_by_display_entry_id(root, first).unwrap();
    let second_fork = h.fork_by_display_entry_id(root, second).unwrap();
    assert_eq!(
        h.conversation(first_fork)
            .unwrap()
            .application_writes
            .iter()
            .map(|w| w.id)
            .collect::<Vec<_>>(),
        vec![entry, first]
    );
    assert_eq!(
        h.conversation(second_fork)
            .unwrap()
            .application_writes
            .iter()
            .map(|w| w.id)
            .collect::<Vec<_>>(),
        vec![entry, first, second]
    );
    for id in [first_fork, second_fork] {
        let address = Address {
            scope: id.to_string(),
            ..address.clone()
        };
        assert_eq!(
            h.document(&address).unwrap().unwrap().value["value"],
            "batch final"
        );
    }
}

#[test]
fn checkout_inherited_display_entry_keeps_the_archived_branch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let root = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    harness
        .reset(root, Some("before the marker".into()))
        .unwrap();
    let (first, later) = harness
        .session_transaction(root, |tx| {
            Ok((
                tx.append_entry("marker.first", None)?,
                tx.append_entry("marker.later", None)?,
            ))
        })
        .unwrap();
    let (mut state, version) = harness.load(root).unwrap();
    state.messages.push(Message::User {
        content: "old branch".into(),
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    let original_tree = harness
        .session_tree(&harness.session_entries_start(root).unwrap())
        .unwrap();
    let old_leaf = original_tree.leaf_id.unwrap();
    let child = harness.fork_by_entry_id(root, old_leaf).unwrap();
    let document = crate::document::Address {
        scope: child.to_string(),
        name: "checkout".into(),
        key: "current".into(),
    };
    harness
        .session_transaction(child, |tx| {
            tx.put_document(
                &document,
                serde_json::json!({"value":"current"})
                    .as_object()
                    .unwrap()
                    .clone(),
            )
        })
        .unwrap();

    harness.checkout_session_entry(child, first).unwrap();
    drop(harness);

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        harness.document(&document).unwrap().unwrap().value["value"],
        "current"
    );
    assert_eq!(
        harness.conversation(child).unwrap().messages,
        [Message::User {
            content: "before the marker".into()
        }]
    );
    let tree = harness
        .session_tree(&harness.session_entries_start(child).unwrap())
        .unwrap();
    assert_eq!(tree.leaf_id, Some(first));
    assert!(tree.entries.iter().any(|node| node.entry.id() == later));
    assert!(tree.entries.iter().any(|node| node.entry.id() == old_leaf));
    assert_eq!(
        harness
            .session_tree(&harness.session_entries_start(root).unwrap())
            .unwrap()
            .leaf_id,
        Some(old_leaf)
    );

    let (mut state, version) = harness.load(child).unwrap();
    state.messages.push(Message::User {
        content: "new branch".into(),
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    let tree = harness
        .session_tree(&harness.session_entries_start(child).unwrap())
        .unwrap();
    let leaf = tree
        .entries
        .iter()
        .find(|node| Some(node.entry.id()) == tree.leaf_id)
        .unwrap();
    assert_eq!(leaf.parent_id, Some(first));
}

#[test]
fn custom_session_entries_survive_reopen_and_respect_display_fork_cuts() {
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let root = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (first, second) = harness
        .session_transaction(root, |tx| {
            let first =
                tx.append_entry("extension.bookmark", Some(serde_json::json!({"line": 4})))?;
            let second = tx.append_entry("extension.other", None)?;
            Ok((first, second))
        })
        .unwrap();
    let saved = harness.session_entries_start(root).unwrap();
    let mut previous_format = serde_json::to_value(&saved).unwrap();
    assert!(
        previous_format
            .as_object_mut()
            .unwrap()
            .remove("include_custom_entries")
            .is_some()
    );
    let previous_format = serde_json::from_value(previous_format).unwrap();
    let label = harness
        .set_session_label(root, first, Some("bookmark"))
        .unwrap();
    harness
        .set_session_label(root, second, Some("outside"))
        .unwrap();
    let child = harness.fork_by_entry_id(root, first).unwrap();
    drop(harness);

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    assert!(
        harness
            .session_entries(&previous_format, NonZeroUsize::MIN)
            .unwrap()
            .entries
            .is_empty()
    );
    let page = harness.session_entries(&saved, NonZeroUsize::MIN).unwrap();
    assert_eq!(page.entries[0].id(), second);
    // One commit appended both entries. Its pagination cursor would
    // otherwise expose an incomplete tree at a committed position.
    assert!(matches!(
        harness.session_tree(page.older.as_ref().unwrap()),
        Err(Error::Fork(crate::fork::Error::InvalidCursor))
    ));
    let page = harness
        .session_entries(&page.older.unwrap(), NonZeroUsize::MIN)
        .unwrap();
    assert_eq!(page.entries[0].id(), first);
    assert!(page.older.is_none());

    let capture = harness.session_entries_start(child).unwrap();
    let page = harness
        .session_entries(&capture, NonZeroUsize::new(8).unwrap())
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    assert!(matches!(
        &page.entries[1],
        SessionEntry::Custom { entry, origin, .. }
            if *origin == root && entry.id == first && entry.kind == "extension.bookmark"
                && entry.data == Some(serde_json::json!({"line": 4}))
    ));
    let labels = harness.session_labels(&capture).unwrap();
    assert_eq!(labels.len(), 1);
    assert_eq!(labels[0].target_id, first);
    assert_ne!(labels[0].id, label);
    assert!(harness.fork_by_entry_id(child, second).is_err());
    let grandchild = harness.fork_by_entry_id(child, first).unwrap();
    assert!(
        harness
            .conversation(grandchild)
            .unwrap()
            .messages
            .is_empty()
    );
    let page = harness
        .session_messages(
            &harness.session_messages_start(grandchild).unwrap(),
            NonZeroUsize::MIN,
        )
        .unwrap();
    assert!(page.entries.is_empty());
}

#[test]
fn session_tree_keeps_archived_roots_and_tracks_an_empty_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let root = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let initial = harness.set_session_name(root, "first path").unwrap();
    let custom = harness
        .session_transaction(root, |tx| tx.append_entry("extension.bookmark", None))
        .unwrap();
    harness
        .set_session_label(root, custom, Some("old"))
        .unwrap();
    let before_reset = harness.session_entries_start(root).unwrap();
    harness.reset(root, None).unwrap();
    let empty = harness.session_entries_start(root).unwrap();
    assert_eq!(harness.session_tree(&empty).unwrap().leaf_id, None);
    let new_root = harness.set_session_name(root, "next path").unwrap();
    let branch = harness.fork_by_entry_id(root, initial).unwrap();
    drop(harness);

    let harness = Harness::open_paused(&path, options()).unwrap();
    let tree = harness
        .session_tree(&harness.session_entries_start(root).unwrap())
        .unwrap();
    assert_eq!(tree.leaf_id, Some(new_root));
    assert_eq!(
        tree.entries
            .iter()
            .map(|node| (node.entry.id(), node.parent_id))
            .collect::<Vec<_>>(),
        [
            (initial, None),
            (custom, Some(initial)),
            (tree.entries[2].entry.id(), Some(custom)),
            (new_root, None),
        ]
    );
    assert_eq!(
        tree.entries[1].label.as_ref().unwrap().label.as_deref(),
        Some("old")
    );
    assert_eq!(
        harness.session_tree(&before_reset).unwrap().entries.len(),
        3
    );
    assert_eq!(harness.session_tree(&empty).unwrap().leaf_id, None);
    let forked = harness
        .session_tree(&harness.session_entries_start(branch).unwrap())
        .unwrap();
    assert_eq!(forked.leaf_id, Some(initial));
    assert_eq!(forked.entries.len(), 1);
}

#[test]
fn session_tree_keeps_writes_from_coalesced_text_resets() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    h.reset(id, Some("first reset".into())).unwrap();
    let first = h.submit_write(id, None, "app.first".into(), None).unwrap();
    h.reset(id, Some("last reset".into())).unwrap();
    let second = h.submit_write(id, None, "app.second".into(), None).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    for reset in take_reset_batch(&mut state) {
        place_reset(&mut state, reset);
    }
    h.save(&state, Expected::Version(version)).unwrap();

    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    let last_reset = tree
        .entries
        .iter()
        .find(|node| {
            matches!(&node.entry, SessionEntry::Message(entry)
            if matches!(&entry.message, Message::User { content } if content == "last reset"))
        })
        .unwrap();
    let first_write = tree
        .entries
        .iter()
        .find(|node| node.entry.id() == first)
        .unwrap();
    let second_write = tree
        .entries
        .iter()
        .find(|node| node.entry.id() == second)
        .unwrap();
    assert_eq!(first_write.parent_id, Some(last_reset.entry.id()));
    assert_eq!(second_write.parent_id, Some(first));
    assert_eq!(tree.leaf_id, Some(second));
}

#[test]
fn session_checkout_retains_both_paths_and_reopens_at_the_selected_leaf() {
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let append = |h: &mut Harness, content: &str| {
        let (mut state, version) = h.load(id).unwrap();
        state.messages.push(Message::User {
            content: content.into(),
        });
        h.save(&state, Expected::Version(version)).unwrap();
        h.session_tree(&h.session_entries_start(id).unwrap())
            .unwrap()
            .leaf_id
            .unwrap()
    };
    let shared = append(&mut h, "shared");
    let original = append(&mut h, "original");
    let before_checkout = h.session_entries_start(id).unwrap();
    h.checkout_session_entry(id, shared).unwrap();
    assert_eq!(
        h.session_tree(&h.session_entries_start(id).unwrap())
            .unwrap()
            .leaf_id,
        Some(shared)
    );
    assert_eq!(h.conversation(id).unwrap().messages.len(), 1);
    let alternate = append(&mut h, "alternate");
    h.checkout_session_entry(id, original).unwrap();
    drop(h);

    let mut h = Harness::open_paused(&path, options()).unwrap();
    let current = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(current.leaf_id, Some(original));
    assert_eq!(
        current
            .entries
            .iter()
            .map(|node| (node.entry.id(), node.parent_id))
            .collect::<Vec<_>>(),
        [
            (shared, None),
            (original, Some(shared)),
            (alternate, Some(shared))
        ]
    );
    assert_eq!(h.session_tree(&before_checkout).unwrap().entries.len(), 2);
    assert!(
        matches!(h.conversation(id).unwrap().messages.last(), Some(Message::User { content }) if content == "original")
    );
    let fork = h.fork_by_entry_id(id, alternate).unwrap();
    assert!(
        matches!(h.conversation(fork).unwrap().messages.last(), Some(Message::User { content }) if content == "alternate")
    );
    h.checkout_session_entry(fork, shared).unwrap();
    assert_eq!(h.conversation(fork).unwrap().messages.len(), 1);
    h.checkout_session_entry(id, alternate).unwrap();
    assert_eq!(
        h.session_entries(
            &h.session_entries_start(id).unwrap(),
            NonZeroUsize::new(9).unwrap()
        )
        .unwrap()
        .entries
        .len(),
        3
    );
    assert!(
        matches!(h.conversation(id).unwrap().messages.last(), Some(Message::User { content }) if content == "alternate")
    );
}

#[test]
fn session_checkout_keeps_ordered_content_blocks_and_rejects_pending_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let blocks = vec![
        serde_json::json!({"type":"text","text":"older content"}),
        serde_json::json!({"type":"text","text":"with two blocks"}),
    ];
    let (_, original) = h
        .reset_with_blocks(id, Some("older".into()), vec![blocks.clone()])
        .unwrap();
    h.reset(id, Some("next context".into())).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "text at the old block position".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let later = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap()
        .leaf_id
        .unwrap();
    h.checkout_session_entry(id, original[0]).unwrap();
    drop(h);

    let mut h = Harness::open_paused(&path, options()).unwrap();
    let state = h.conversation(id).unwrap();
    let block = state.content_blocks.values().next().unwrap();
    assert_eq!(block.message_id, original[0]);
    assert_eq!(block.blocks, blocks);
    h.checkout_session_entry(id, later).unwrap();
    let pending = h.submit(id, None, "queued".into()).unwrap();
    assert!(matches!(
        h.checkout_session_entry(id, original[0]),
        Err(Error::Fork(crate::fork::Error::Unsettled))
    ));
    let state = h.conversation(id).unwrap();
    assert!(state.submissions.iter().any(|input| input.id == pending));
}

#[test]
fn history_tool_errors_use_occurrences_and_leave_unknown_legacy_status_unbound() {
    let text = |id: u128, call: &str, with_blocks: bool| SessionMessageEntry {
        history: MessageHistory {
            id: Uuid::from_u128(id),
            commit: 2,
            origin: Uuid::nil(),
            commit_boundary: true,
        },
        message: Message::Tool {
            call_id: call.into(),
            content: String::new(),
            is_error: false,
            is_structured: None,
        },
        blocks: with_blocks.then(Vec::new),
        context_replacement: false,
        compaction: None,
        branch_summary: None,
        input_entry: None,
    };
    let earlier = serde_json::json!({"call_id":"shared","operation_id":"old","is_error":true});
    let messages = [
        text(1, "shared", false),
        text(2, "shared", true),
        text(3, "unknown", false),
        text(4, "ambiguous", false),
        text(5, "ambiguous", false),
    ];
    let current = [
        earlier.clone(),
        serde_json::json!({"call_id":"shared","operation_id":"new","is_error":false}),
        serde_json::json!({"call_id":"shared","operation_id":"block","content_block_id":Uuid::from_u128(2),"is_error":true}),
        serde_json::json!({"call_id":"ambiguous","operation_id":"unbound","is_error":true}),
    ];
    assert_eq!(
        session_observation_tool_errors(&messages, &[earlier], &current),
        HashMap::from([(Uuid::from_u128(1), false), (Uuid::from_u128(2), true)]),
    );
}

#[test]
fn session_navigation_reedits_user_input_and_keeps_the_original_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let append = |h: &mut Harness, message: Message| {
        let (mut state, version) = h.load(id).unwrap();
        state.messages.push(message);
        h.save(&state, Expected::Version(version)).unwrap();
        h.session_tree(&h.session_entries_start(id).unwrap())
            .unwrap()
            .leaf_id
            .unwrap()
    };
    let user = append(
        &mut h,
        Message::User {
            content: "first prompt".into(),
        },
    );
    let answer = append(
        &mut h,
        Message::Assistant {
            content: "answer".into(),
            calls: Vec::new(),
            replay: None,
        },
    );
    let (mut state, version) = h.load(id).unwrap();
    let blocks = vec![
        serde_json::json!({"type":"text","text":"image question"}),
        serde_json::json!({"type":"image","mimeType":"image/png","data":"aW1hZ2U="}),
    ];
    let with_image = Uuid::new_v4();
    state.content_blocks.insert(
        state.messages.len(),
        crate::transcript::MessageContentBlocks {
            message_id: with_image,
            blocks: blocks.clone(),
        },
    );
    state.messages.push(Message::User {
        content: String::new(),
    });
    h.save(&state, Expected::Version(version)).unwrap();

    let draft = h.navigate_session_entry(id, with_image).unwrap().unwrap();
    assert_eq!(draft.blocks, Some(blocks));
    assert_eq!(h.conversation(id).unwrap().messages.len(), 2);
    assert_eq!(
        h.session_tree(&h.session_entries_start(id).unwrap())
            .unwrap()
            .leaf_id,
        Some(answer)
    );

    let draft = h.navigate_session_entry(id, user).unwrap().unwrap();
    assert_eq!(
        draft.message,
        Message::User {
            content: "first prompt".into()
        }
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert!(h.conversation(id).unwrap().messages.is_empty());
    let archived = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(archived.leaf_id, None);
    assert_eq!(archived.entries.len(), 3);
    let replacement = append(
        &mut h,
        Message::User {
            content: "edited prompt".into(),
        },
    );
    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(tree.leaf_id, Some(replacement));
    assert_eq!(tree.entries[3].parent_id, None);
    h.checkout_session_entry(id, answer).unwrap();
    assert!(
        matches!(&h.conversation(id).unwrap().messages[0], Message::User { content } if content == "first prompt")
    );
}

#[test]
fn branch_summary_source_round_trips_legacy_uuid_and_root_strings() {
    use serde_json::json;

    let entry = Uuid::new_v4();
    for (stored, source) in [
        (json!(entry), SessionBranchSummarySource::Entry(entry)),
        (
            json!(Uuid::nil()),
            SessionBranchSummarySource::Entry(Uuid::nil()),
        ),
        (json!("root"), SessionBranchSummarySource::Root),
    ] {
        let mut summary_record = json!({
            "id": Uuid::new_v4(),
            "from_id": stored,
            "summary": "Saved summary",
        });
        let summary: SessionBranchSummary = serde_json::from_value(summary_record.clone()).unwrap();
        assert_eq!(summary.from_id, source);
        assert_eq!(serde_json::to_value(summary).unwrap(), summary_record);

        summary_record["usage"] = json!({"input_tokens": 19, "output_tokens": 4});
        let summary: SessionBranchSummary = serde_json::from_value(summary_record.clone()).unwrap();
        assert_eq!(summary.usage.unwrap().input_tokens, 19);
        assert!(summary.usage_metadata.is_none());
        assert_eq!(serde_json::to_value(summary).unwrap(), summary_record);
    }

    for invalid in [
        json!("ROOT"),
        json!(" root"),
        json!("not-a-uuid"),
        json!({"Entry": entry}),
        json!([entry]),
        json!(0),
        serde_json::Value::Null,
    ] {
        assert!(serde_json::from_value::<SessionBranchSummarySource>(invalid).is_err());
    }
}

#[tokio::test]
async fn branch_summary_hook_report_survives_cancelling_the_next_hook() {
    use crate::extension::{BranchSummaryRequest, Extension, Hook, Report};
    use pi_rs_core::TreeDecision;

    struct Failing;
    #[async_trait::async_trait]
    impl Hook for Failing {
        async fn before_branch_summary(
            &self,
            _: &BranchSummaryRequest<'_>,
            _: &CancellationToken,
        ) -> Result<Option<TreeDecision>, String> {
            Err("summary source unavailable".into())
        }
    }

    struct Waiting(Arc<AtomicBool>);
    #[async_trait::async_trait]
    impl Hook for Waiting {
        async fn before_branch_summary(
            &self,
            _: &BranchSummaryRequest<'_>,
            _: &CancellationToken,
        ) -> Result<Option<TreeDecision>, String> {
            self.0.store(true, Ordering::Release);
            std::future::pending().await
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "abandoned".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();

    let waiting = Arc::new(AtomicBool::new(false));
    h.install_extension(Extension {
        name: "summary-extension".into(),
        hooks: vec![Arc::new(Failing), Arc::new(Waiting(waiting.clone()))],
        ..Default::default()
    })
    .unwrap();
    h.select_extensions(id, vec!["summary-extension".into()])
        .unwrap();
    let position = h.session_entries_start(id).unwrap();
    let original = h.session_tree(&position).unwrap();
    let plan = h
        .plan_session_branch_summary(id, original.leaf_id.unwrap())
        .unwrap();
    let cancel = CancellationToken::new();
    let mut attempt = Box::pin(plan.before_summary(None, false, &cancel));
    assert!(futures_util::poll!(attempt.as_mut()).is_pending());
    assert!(waiting.load(Ordering::Acquire));
    let before_cancel = h
        .subscribe_extension_reports()
        .unwrap()
        .read(0, 10)
        .unwrap();
    assert_eq!(before_cancel.len(), 1);

    // The RPC abort drops the pending task without waiting for another poll.
    cancel.cancel();
    drop(attempt);
    drop(h);

    let h = Harness::open_paused(&path, options()).unwrap();
    let batches = h
        .subscribe_extension_reports()
        .unwrap()
        .read(0, 10)
        .unwrap();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0].batch;
    assert_eq!(batch, &before_cancel[0].batch);
    assert_eq!(batch.conversation_id, id);
    assert_eq!(batch.phase, "before_branch_summary");
    assert_eq!(
        batch.reports,
        [Report {
            extension: "summary-extension".into(),
            operation: "before_branch_summary".into(),
            error: "summary source unavailable".into(),
        }]
    );
    let reopened = h.session_entries_start(id).unwrap();
    assert_eq!(reopened, position);
    assert_eq!(h.session_tree(&reopened).unwrap(), original);
}

#[tokio::test(start_paused = true)]
async fn extension_branch_summary_fences_replacement_and_persists_label() {
    use crate::extension::{BranchSummaryRequest, Extension, Hook};
    use pi_rs_core::{TreeDecision, TreeSummary, Usage};

    fn nested_details(depth: usize, abandoned: Option<Uuid>) -> Value {
        (1..depth).fold(
            serde_json::json!({"abandoned": abandoned}),
            |value, layer| {
                if layer % 2 == 0 {
                    Value::Array(vec![value])
                } else {
                    Value::Object([("nested".into(), value)].into_iter().collect())
                }
            },
        )
    }

    struct Summarizer {
        shared: Uuid,
    }
    #[async_trait::async_trait]
    impl Hook for Summarizer {
        async fn before_branch_summary(
            &self,
            request: &BranchSummaryRequest<'_>,
            _cancel: &CancellationToken,
        ) -> Result<Option<TreeDecision>, String> {
            if request.instructions == Some("cancel") {
                return Ok(Some(TreeDecision {
                    cancel: true,
                    ..Default::default()
                }));
            }
            if request.instructions == Some("timeout") {
                return std::future::pending().await;
            }
            let depth = match request.instructions {
                Some("keep the decision") => 80,
                Some("deep details") => 8_192,
                other => panic!("unexpected instructions: {other:?}"),
            };
            assert!(!request.replace_instructions);
            assert_eq!(request.common_ancestor, Some(self.shared));
            let [target, abandoned] = request.messages else {
                panic!("expected the reedited input and the rest of the abandoned branch");
            };
            assert_eq!(target.history.id, request.target);
            assert_eq!(request.old_leaf, Some(abandoned.history.id));
            Ok(Some(TreeDecision {
                summary: Some(TreeSummary {
                    summary: "Extension chose this summary".into(),
                    details: Some(nested_details(depth, request.old_leaf)),
                    usage: Some(Usage {
                        input_tokens: 19,
                        output_tokens: 4,
                    }),
                }),
                label: Some("decision".into()),
                ..Default::default()
            }))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.extend(
        ["shared", "edit me", "abandoned"].map(|content| Message::User {
            content: content.into(),
        }),
    );
    h.save(&state, Expected::Version(version)).unwrap();

    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    let shared = tree.entries[0].entry.id();
    let target = tree.entries[1].entry.id();
    let original = tree.leaf_id.unwrap();
    let install = |h: &Harness| {
        h.install_extension(Extension {
            name: "summary-extension".into(),
            hooks: vec![Arc::new(Summarizer { shared })],
            ..Default::default()
        })
        .unwrap();
    };
    install(&h);
    h.select_extensions(id, vec!["summary-extension".into()])
        .unwrap();
    let token = CancellationToken::new();
    let plan = h.plan_session_branch_summary(id, target).unwrap();
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(plan.before_summary(None, false, &cancelled).await.is_err());
    assert!(matches!(
        plan.before_summary(Some("cancel"), false, &token).await,
        Err(reason) if reason == "Branch summary cancelled"
    ));
    assert!(matches!(
        plan.before_summary(Some("timeout"), false, &token).await,
        Err(reason) if reason == "summary-extension branch summary hook timed out"
    ));
    assert!(matches!(
        plan.before_summary(Some("deep details"), false, &token).await,
        Err(reason) if reason == "Branch summary details are too deeply nested"
    ));
    assert!(h.extension_reports().unwrap().is_empty());

    let before = h.session_entries_start(id).unwrap();
    let too_deep = TreeDecision {
        summary: Some(TreeSummary {
            summary: "Do not move the leaf".into(),
            details: Some(nested_details(81, Some(original))),
            usage: None,
        }),
        label: Some("Do not save the label".into()),
        ..Default::default()
    };
    assert!(matches!(
        h.finish_session_branch_summary_with_decision(plan, None, too_deep),
        Err(Error::Invalid(reason)) if reason == "Branch summary details are too deeply nested"
    ));
    let after = h.session_entries_start(id).unwrap();
    assert_eq!(after, before);
    assert_eq!(h.session_tree(&after).unwrap(), tree);

    let plan = h.plan_session_branch_summary(id, target).unwrap();
    let decision = plan
        .before_summary(Some("keep the decision"), false, &token)
        .await
        .unwrap();
    h.uninstall_extension("summary-extension").unwrap();
    install(&h);
    assert!(matches!(
        h.finish_session_branch_summary_with_decision(plan, None, decision),
        Err(Error::Invalid(reason)) if reason == "Extensions changed during branch summarization"
    ));
    assert_eq!(
        h.session_tree(&h.session_entries_start(id).unwrap())
            .unwrap()
            .leaf_id,
        Some(original)
    );

    let plan = h.plan_session_branch_summary(id, target).unwrap();
    let decision = plan
        .before_summary(Some("keep the decision"), false, &token)
        .await
        .unwrap();
    let draft = h
        .finish_session_branch_summary_with_decision(plan, None, decision)
        .unwrap()
        .unwrap();
    assert_eq!(draft.history.id, target);
    drop(h);

    let h = Harness::open_paused(&path, options()).unwrap();
    let history = h.session_entries_start(id).unwrap();
    let tree = h.session_tree(&history).unwrap();
    let head = tree
        .entries
        .iter()
        .find(|node| Some(node.entry.id()) == tree.leaf_id)
        .unwrap();
    let SessionEntry::Label { entry: label, .. } = &head.entry else {
        panic!("expected the extension's label after the summary");
    };
    assert_eq!(head.parent_id, Some(label.target_id));
    let summary_node = tree
        .entries
        .iter()
        .find(|node| node.entry.id() == label.target_id)
        .unwrap();
    assert_eq!(summary_node.parent_id, Some(shared));
    let SessionEntry::Message(entry) = &summary_node.entry else {
        panic!("expected the label to point to the summary message");
    };
    let summary = entry.branch_summary.as_deref().unwrap();
    assert_eq!(summary.from_id, SessionBranchSummarySource::Entry(original));
    let record = h
        .session_observation(entry.history.origin, entry.history.commit)
        .unwrap();
    assert_eq!(
        record.value["session_branch_summary"]["from_id"],
        serde_json::json!(original)
    );
    assert!(summary.from_extension);
    assert_eq!(summary.summary, "Extension chose this summary");
    assert_eq!(summary.details, Some(nested_details(80, Some(original))));
    assert_eq!(summary.usage.unwrap().output_tokens, 4);
    assert_eq!(
        h.conversation(id).unwrap().messages,
        [
            Message::User {
                content: "shared".into(),
            },
            summary.message(),
        ]
    );
    let labels = h.session_labels(&history).unwrap();
    assert_eq!(labels.len(), 1);
    assert_eq!(labels[0].target_id, summary.id);
    assert_eq!(labels[0].label.as_deref(), Some("decision"));
}

#[test]
fn interior_append_distinguishes_earlier_document_writes_from_atomic_writes() {
    for atomic in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let config = Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        };
        let id = h.create_conversation(config.clone()).unwrap();
        let other = h.create_conversation(config).unwrap();
        let address = crate::document::Address {
            scope: if atomic { id } else { other }.to_string(),
            name: "checkout".into(),
            key: "during-history".into(),
        };
        let key = address.storage_key().unwrap();
        let documents = crate::task_store::OwnedBatch {
            checks: vec![Check {
                key: key.clone(),
                expected: Expected::Missing,
            }],
            mutations: vec![Mutation::Put {
                key,
                value: br#"{"value":"separate"}"#.to_vec(),
            }],
        };
        if !atomic {
            h.owner
                .store()
                .commit(&documents.checks, &documents.mutations)
                .unwrap();
        }
        let (mut state, version) = h.load(id).unwrap();
        let retained = Uuid::new_v4();
        let discarded = Uuid::new_v4();
        for (message_id, text) in [(retained, "retained"), (discarded, "later")] {
            state.content_blocks.insert(
                state.messages.len(),
                crate::transcript::MessageContentBlocks {
                    message_id,
                    blocks: vec![serde_json::json!({"type":"text","text":text})],
                },
            );
            state.messages.push(Message::User {
                content: String::new(),
            });
        }
        h.save_composed_locked(
            &state,
            Expected::Version(version),
            None,
            &[],
            &[],
            atomic.then_some(&documents),
        )
        .unwrap();

        let fork = h.fork_by_entry_id(id, retained);
        let checkout = h.checkout_session_entry(id, retained);
        if atomic {
            assert!(matches!(
                fork,
                Err(Error::Fork(crate::fork::Error::InvalidSnapshot))
            ));
            assert!(matches!(
                checkout,
                Err(Error::Fork(crate::fork::Error::InvalidSnapshot))
            ));
            assert_eq!(h.conversation(id).unwrap().messages.len(), 2);
        } else {
            let fork = fork.unwrap();
            checkout.unwrap();
            drop(h);
            let h = Harness::open_paused(&path, options()).unwrap();
            for conversation in [id, fork] {
                let state = h.conversation(conversation).unwrap();
                assert_eq!(state.messages.len(), 1);
                assert_eq!(state.content_blocks[&0].message_id, retained);
                let entries = h.session_entries_start(conversation).unwrap();
                assert_eq!(h.session_tree(&entries).unwrap().leaf_id, Some(retained));
            }
            assert_eq!(
                h.document(&address).unwrap().unwrap().value["value"],
                "separate"
            );
        }
    }
}

#[test]
fn interior_reset_checkout_rejects_document_revision_change() {
    for write_document in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        if write_document {
            let address = crate::document::Address {
                scope: id.to_string(),
                name: "checkout".into(),
                key: "before-reset".into(),
            };
            let mut document = crate::document::Transaction::new();
            document
                .put(
                    &address,
                    Expected::Missing,
                    serde_json::json!({"version":1}).as_object().unwrap(),
                )
                .unwrap();
            document.commit(h.owner.store()).unwrap();
        }

        let (_, entries) = h
            .reset_with_blocks(
                id,
                None,
                vec![
                    vec![serde_json::json!({"type":"text","text":"first"})],
                    vec![serde_json::json!({"type":"text","text":"second"})],
                ],
            )
            .unwrap();
        let before = h.session_entries_start(id).unwrap();
        let checkout = h.checkout_session_entry(id, entries[0]);
        if write_document {
            assert!(matches!(
                checkout,
                Err(Error::Fork(crate::fork::Error::InvalidSnapshot))
            ));
            assert_eq!(h.session_entries_start(id).unwrap(), before);
        } else {
            checkout.unwrap();
            drop(h);
            let h = Harness::open_paused(&path, options()).unwrap();
            let cursor = h.session_entries_start(id).unwrap();
            assert_eq!(h.session_tree(&cursor).unwrap().leaf_id, Some(entries[0]));
        }
    }
}

#[test]
fn session_branch_summary_reopens_at_proven_interior_cut_and_fences_stale_plan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.extend(
        ["shared", "edit me", "abandoned"].map(|content| Message::User {
            content: content.into(),
        }),
    );
    h.save(&state, Expected::Version(version)).unwrap();

    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    let [shared, target, original] = tree
        .entries
        .iter()
        .map(|node| node.entry.id())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let plan = h.plan_session_branch_summary(id, target).unwrap();
    assert_eq!(
        plan.messages()
            .iter()
            .map(|message| message.history.id)
            .collect::<Vec<_>>(),
        [target, original]
    );
    let renamed = h.set_session_name(id, "new name").unwrap();
    assert!(
        h.finish_session_branch_summary(plan, Some("stale".into()))
            .is_err()
    );
    assert_eq!(h.conversation(id).unwrap().messages.len(), 3);

    let position = h.session_entries_start(id).unwrap();
    let before = h.session_tree(&position).unwrap();
    assert_eq!(before.leaf_id, Some(renamed));
    let plan = h.plan_session_branch_summary(id, target).unwrap();
    let too_large = pi_rs_core::TreeSummary {
        summary: "no partial move".into(),
        details: Some(serde_json::json!({"readFiles":["\n".repeat(132*1024)]})),
        usage: None,
    };
    assert!(matches!(
        h.finish_session_branch_summary_with_metadata(plan,Some(too_large),Default::default()),
        Err(Error::Invalid(reason)) if reason=="Branch summary details are too large"
    ));
    let after = h.session_entries_start(id).unwrap();
    assert_eq!(after, position);
    assert_eq!(h.session_tree(&after).unwrap(), before);
    let plan = h.plan_session_branch_summary(id, target).unwrap();
    let draft = h
        .finish_session_branch_summary(plan, Some("Useful details".into()))
        .unwrap()
        .unwrap();
    assert_eq!(draft.history.id, target);
    drop(h);

    let mut h = Harness::open_paused(&path, options()).unwrap();
    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    let summary_node = tree
        .entries
        .iter()
        .find(|node| Some(node.entry.id()) == tree.leaf_id)
        .unwrap();
    let SessionEntry::Message(entry) = &summary_node.entry else {
        panic!("expected a summary message");
    };
    let summary = entry.branch_summary.as_ref().unwrap();
    let summary_id = summary.id;
    assert_eq!(summary_node.parent_id, Some(shared));
    assert_eq!(summary.summary, "Useful details");
    assert_eq!(
        h.conversation(id).unwrap().messages,
        [
            Message::User {
                content: "shared".into()
            },
            summary.message(),
        ]
    );
    h.checkout_session_entry(id, original).unwrap();
    assert_eq!(h.conversation(id).unwrap().messages.len(), 3);
    let fork = h.fork_by_entry_id(id, summary_id).unwrap();
    assert_eq!(
        h.conversation(fork).unwrap().messages.last(),
        Some(&summary.message())
    );
    assert!(h.navigate_session_entry(id, summary_id).unwrap().is_none());
    assert_eq!(h.conversation(id).unwrap().messages.len(), 2);
}

#[tokio::test]
async fn session_branch_summary_from_a_user_leaf_keeps_the_parent_context() {
    use crate::extension::{BranchSummaryRequest, Extension, Hook};
    use pi_rs_core::{TreeDecision, TreeSummary};

    struct Summarizer;
    #[async_trait::async_trait]
    impl Hook for Summarizer {
        async fn before_branch_summary(
            &self,
            _request: &BranchSummaryRequest<'_>,
            _cancel: &CancellationToken,
        ) -> Result<Option<TreeDecision>, String> {
            Ok(Some(TreeDecision {
                summary: Some(TreeSummary {
                    summary: "Pending work".into(),
                    details: None,
                    usage: None,
                }),
                ..Default::default()
            }))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.install_extension(Extension {
        name: "summary-extension".into(),
        hooks: vec![Arc::new(Summarizer)],
        ..Default::default()
    })
    .unwrap();
    h.select_extensions(id, vec!["summary-extension".into()])
        .unwrap();
    let token = CancellationToken::new();
    let tree = |h: &Harness| {
        h.session_tree(&h.session_entries_start(id).unwrap())
            .unwrap()
    };
    let retained = [
        Message::User {
            content: "earlier prompt".into(),
        },
        Message::Assistant {
            content: "retained reply".into(),
            calls: Vec::new(),
            replay: None,
        },
    ];
    let (mut state, version) = h.load(id).unwrap();
    state.messages.extend(retained.clone());
    h.save(&state, Expected::Version(version)).unwrap();
    let before = tree(&h);
    let assistant = before.leaf_id.unwrap();
    let position = h.session_entries_start(id).unwrap();

    let plan = h.plan_session_branch_summary(id, assistant).unwrap();
    assert!(plan.messages().is_empty());
    let decision = plan.before_summary(None, false, &token).await.unwrap();
    assert!(decision.summary.is_none());
    let supplied = TreeDecision {
        summary: Some(TreeSummary {
            summary: "Unexpected summary".into(),
            details: None,
            usage: None,
        }),
        label: Some("Unexpected label".into()),
        ..Default::default()
    };
    assert!(
        h.finish_session_branch_summary_with_decision(plan, None, supplied)
            .unwrap()
            .is_none()
    );
    assert_eq!(h.session_entries_start(id).unwrap(), position);
    assert_eq!(tree(&h), before);
    assert_eq!(h.conversation(id).unwrap().messages, retained);

    let user = Message::User {
        content: "pending prompt".into(),
    };
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(user.clone());
    h.save(&state, Expected::Version(version)).unwrap();
    let user_id = tree(&h).leaf_id.unwrap();

    for target in [user_id, assistant] {
        h.checkout_session_entry(id, user_id).unwrap();
        assert_eq!(tree(&h).leaf_id, Some(user_id));

        let plan = h.plan_session_branch_summary(id, target).unwrap();
        let [abandoned] = plan.messages() else {
            panic!("expected the user leaf to be the only abandoned message");
        };
        assert_eq!(abandoned.history.id, user_id);
        let decision = plan.before_summary(None, false, &token).await.unwrap();
        assert_eq!(decision.summary.as_ref().unwrap().summary, "Pending work");
        let draft = h
            .finish_session_branch_summary_with_decision(plan, None, decision)
            .unwrap();
        assert_eq!(
            draft.map(|draft| draft.message),
            (target == user_id).then(|| user.clone())
        );

        let tree = tree(&h);
        let summary = tree.entries.last().unwrap();
        assert_eq!(tree.leaf_id, Some(summary.entry.id()));
        assert_eq!(summary.parent_id, Some(assistant));
        let state = h.conversation(id).unwrap();
        assert_eq!(state.messages.len(), 3);
        assert_eq!(&state.messages[..2], &retained);
    }
}

#[test]
fn interrupted_recovery_retries_racing_stream_append() {
    for initial in [None, Some("first")] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let (mut state, version) = h.load(id).unwrap();
        let operation_id = Uuid::new_v4();
        let attempt = ToolAttempt {
            operation_id,
            attempt_id: Uuid::new_v4(),
        };
        state.tool_attempt = Some(attempt);
        state.phase = Phase::ToolRunning {
            turns: 0,
            calls: vec![ToolCall {
                id: "call".into(),
                name: "tool".into(),
                arguments: "{}".into(),
            }],
            index: 0,
            operation_id,
            replay: ReplayPolicy::Unsafe,
            arguments: serde_json::json!({}),
            restarts: 0,
            replay_ready: false,
            dispatch_identity: Some(DispatchIdentity::Other),
        };
        h.save(&state, Expected::Version(version)).unwrap();
        let key = crate::streamed_output::key(attempt.attempt_id);
        if let Some(initial) = initial {
            h.owner
                .store()
                .commit(
                    &[],
                    &[Mutation::Put {
                        key: key.clone(),
                        value: initial.as_bytes().to_vec(),
                    }],
                )
                .unwrap();
        }
        let owner = h.owner.clone();
        let mut injected = false;
        h.recover_conversation_with(id, || {
            if !injected {
                injected = true;
                let entry = owner.store().get(&Harness::key(id)).unwrap().unwrap();
                owner
                    .store()
                    .commit(
                        &[Check {
                            key: Harness::key(id),
                            expected: Expected::Version(entry.version),
                        }],
                        &[Mutation::Put {
                            key: key.clone(),
                            value: b"latest".to_vec(),
                        }],
                    )
                    .unwrap();
            }
        })
        .unwrap();
        assert!(injected);
        let (recovered, _) = h.load(id).unwrap();
        assert!(
            matches!(recovered.phase, Phase::ToolFinished { ref content, .. } if content == "latest\ntool interrupted and may have partially run")
        );
    }
}

#[test]
fn interrupted_recovery_retries_racing_bounded_checkpoint() {
    use crate::output::{OutputBuffer, OutputLimits, OutputSkip, Retain};
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    let operation_id = Uuid::new_v4();
    let attempt = ToolAttempt {
        operation_id,
        attempt_id: Uuid::new_v4(),
    };
    state.tool_attempt = Some(attempt);
    state.phase = Phase::ToolRunning {
        turns: 0,
        calls: vec![ToolCall {
            id: "call".into(),
            name: "tool".into(),
            arguments: "{}".into(),
        }],
        index: 0,
        operation_id,
        replay: ReplayPolicy::Unsafe,
        arguments: serde_json::json!({}),
        restarts: 0,
        replay_ready: false,
        dispatch_identity: Some(DispatchIdentity::Other),
    };
    h.save(&state, Expected::Version(version)).unwrap();
    let output_key = crate::streamed_output::key(attempt.attempt_id);
    let checkpoint_key = crate::streamed_output::checkpoint_key(attempt.attempt_id);
    let mut buffer = OutputBuffer::new(OutputLimits {
        max_bytes: 20,
        max_lines: 1,
        retain: Retain::Tail,
    });
    buffer.push_str("a\nb\ntail");
    let first = buffer.checkpoint();
    h.owner
        .store()
        .commit(
            &[],
            &[
                Mutation::Put {
                    key: output_key,
                    value: b"tail".to_vec(),
                },
                Mutation::Put {
                    key: checkpoint_key.clone(),
                    value: serde_json::to_vec(&first).unwrap(),
                },
            ],
        )
        .unwrap();
    let owner = h.owner.clone();
    let mut injected = false;
    h.recover_conversation_with(id, || {
        if !injected {
            injected = true;
            let mut next = OutputBuffer::new(OutputLimits {
                max_bytes: 20,
                max_lines: 1,
                retain: Retain::Tail,
            });
            next.push_str_skipped(
                "a\nb\ntail",
                OutputSkip {
                    bytes: 4,
                    newlines: 1,
                    ends_with_newline: true,
                },
            )
            .unwrap();
            let entry = owner.store().get(&checkpoint_key).unwrap().unwrap();
            owner
                .store()
                .commit(
                    &[Check {
                        key: checkpoint_key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key: checkpoint_key.clone(),
                        value: serde_json::to_vec(&next.checkpoint()).unwrap(),
                    }],
                )
                .unwrap();
        }
    })
    .unwrap();
    assert!(injected);
    let (state, _) = h.load(id).unwrap();
    assert!(
        matches!(state.phase, Phase::ToolFinished { ref content, .. } if content == "tail\ntool interrupted and may have partially run")
    );
    let metadata = state.pending_tool_result.unwrap();
    assert!(
        metadata
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("truncated")
                && d.message == "Output truncated: 3 lines, 8 bytes dropped")
    );
}

#[test]
fn abort_returns_queued_inputs_across_foreground_and_background_boundaries() {
    use crate::ownership_edge::Mode;
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let owner = TaskOwner::Conversation(parent);
    let root = Task::new(
        Uuid::new_v4(),
        owner.clone(),
        Checkpoint {
            phase: "start".into(),
            data: serde_json::Value::Null,
        },
        3,
    )
    .unwrap();
    TaskStore::new(h.owner.store())
        .save(&[Save::Create(&root)])
        .unwrap();
    let foreground = h
        .ensure_task_owned_subagent(
            root.id(),
            owner.clone(),
            "fg",
            config.clone(),
            Mode::Foreground,
        )
        .unwrap()
        .child;
    let background = h
        .ensure_task_owned_subagent(root.id(), owner, "bg", config, Mode::Background)
        .unwrap()
        .child;
    for id in [parent, foreground, background] {
        h.submit(id, None, "running".into()).unwrap();
        h.submit_with_mode(id, None, "queued".into(), InputMode::Steer)
            .unwrap();
    }
    let (_, _, result) = h
        .abort_owned_graph_impl(Some(parent), None, None, false)
        .unwrap();
    assert_eq!(result.withdrawn.len(), 2);
    for id in [parent, foreground] {
        let item = result
            .withdrawn
            .iter()
            .find(|item| item.conversation_id == id)
            .unwrap();
        assert_eq!(item.mode, InputMode::Steer);
        assert_eq!(item.submission.content, "queued");
        assert_eq!(item.submission.status, Status::Queued);
        assert_eq!(
            h.conversation(id).unwrap().submissions[1].status,
            Status::Unanswered {
                reason: "aborted".into()
            }
        );
    }
    assert_eq!(
        h.conversation(background).unwrap().submissions[1].status,
        Status::Queued
    );
    let (_, _, repeat) = h
        .abort_owned_graph_impl(Some(parent), None, None, false)
        .unwrap();
    assert!(repeat.withdrawn.is_empty());
    let (_, _, include_background) = h
        .abort_owned_graph_impl(Some(parent), None, None, true)
        .unwrap();
    assert_eq!(include_background.withdrawn.len(), 1);
    assert_eq!(include_background.withdrawn[0].conversation_id, background);
    drop(h);
    let reopened = Harness::open_paused(&path, options()).unwrap();
    for id in [parent, foreground, background] {
        assert_eq!(
            reopened.conversation(id).unwrap().submissions[1].status,
            Status::Unanswered {
                reason: "aborted".into()
            }
        );
    }
}

#[test]
fn abort_result_retries_when_an_input_arrives_before_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "running".into()).unwrap();
    h.submit(id, None, "before".into()).unwrap();
    let mut other = h.worker();
    let mut injected = false;
    let (_, _, result) = h
        .abort_owned_graph_impl_with(Some(id), None, None, false, || {
            if !injected {
                injected = true;
                other.submit(id, None, "raced".into()).unwrap();
            }
        })
        .unwrap();
    assert!(injected);
    assert_eq!(
        result
            .withdrawn
            .iter()
            .map(|item| item.submission.content.as_str())
            .collect::<Vec<_>>(),
        vec!["before", "raced"]
    );
    let state = h.conversation(id).unwrap();
    assert!(state.submissions[1..].iter().all(|item| item.status
        == Status::Unanswered {
            reason: "aborted".into()
        }));
}
#[test]
fn cas_merges_admission_and_boundary_retries_instead_of_losing_steer() {
    let dir = tempfile::tempdir().unwrap();
    let mut admission = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = admission
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    admission.submit(id, None, "initial".into()).unwrap();
    let mut worker = admission.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    let steer = admission
        .submit_with_mode(id, Some("key".into()), "steer".into(), InputMode::Steer)
        .unwrap();
    stale.phase = Phase::Boundary {
        turns: 1,
        answer: Some("answer".into()),
    };
    worker.save(&stale, Expected::Version(version)).unwrap();
    let (mut boundary, version) = worker.load(id).unwrap();
    assert_eq!(boundary.input_modes.get(&steer), Some(&InputMode::Steer));
    let next = admission
        .submit_with_mode(id, Some("next".into()), "next".into(), InputMode::Steer)
        .unwrap();
    finish_answer(&mut boundary, "answer".into());
    worker.merge_admissions = false;
    assert!(matches!(
        worker.save(&boundary, Expected::Version(version)),
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    let (latest, _) = worker.load(id).unwrap();
    assert!(matches!(latest.phase, Phase::Boundary { .. }));
    assert_eq!(latest.submissions.len(), 3);
    assert_eq!(latest.input_modes.get(&next), Some(&InputMode::Steer));
}

#[test]
fn idle_queue_staging_and_withdrawal_merge_with_stale_worker_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut harness = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let conversation = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 5,
        })
        .unwrap();
    let mut worker = harness.worker();
    let (stale, version) = worker.load(conversation).unwrap();
    let staged = harness
        .submit_internal_with_options(
            conversation,
            None,
            "idle queue input".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
            true,
            &mut |_| Ok(()),
            None,
            None,
            None,
        )
        .unwrap();
    worker.save(&stale, Expected::Version(version)).unwrap();

    let (stale, version) = worker.load(conversation).unwrap();
    assert!(stale.held_inputs.contains(&staged));
    assert!(!stale.has_runnable_input());
    assert_eq!(harness.clear_input_queue(conversation).unwrap().len(), 1);
    worker.save(&stale, Expected::Version(version)).unwrap();

    let state = harness.conversation(conversation).unwrap();
    assert!(state.held_inputs.is_empty());
    assert!(
        matches!(&state.submissions[0].status, Status::Unanswered { reason } if reason == "aborted")
    );
}

#[test]
fn concurrent_duplicate_and_distinct_admissions_retry_cas() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|i| {
            // Worker handles normally merge execution changes; admissions must
            // still retry the request-ID check on a conflict.
            let mut worker = owner.worker();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let same = worker
                    .submit_with_mode(
                        id,
                        Some("same".into()),
                        format!("input-{i}"),
                        InputMode::Steer,
                    )
                    .unwrap();
                let unique = worker
                    .submit(id, Some(format!("unique-{i}")), format!("unique-{i}"))
                    .unwrap();
                (same, unique)
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(results.iter().all(|r| r.0 == results[0].0));
    let state = owner.conversation(id).unwrap();
    assert_eq!(state.submissions.len(), 9);
    for (_, unique) in results {
        assert!(state.submissions.iter().any(|s| s.id == unique));
    }
}

#[test]
fn withdrawal_is_durable_and_merges_with_worker_progress() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let sid = owner
        .submit(id, Some("request".into()), "queued".into())
        .unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    assert_eq!(
        owner.withdraw_submission(id, sid).unwrap(),
        WithdrawResult::Aborted
    );
    stale.phase = Phase::ModelReady { turns: 0 };
    worker.save(&stale, Expected::Version(version)).unwrap();
    drop(worker);
    drop(owner);
    let mut reopened = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        reopened.conversation(id).unwrap().submissions[1].status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    assert_eq!(
        reopened
            .submit(id, Some("request".into()), "duplicate".into())
            .unwrap(),
        sid
    );
    assert_eq!(
        reopened.withdraw_submission(id, sid).unwrap(),
        WithdrawResult::Settled
    );
}

#[test]
fn queued_write_withdrawal_wins_over_stale_reset_placement_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let reset = owner.reset(id, None).unwrap();
    let write = owner
        .submit_write(id, Some("write-key".into()), "app.note".into(), None)
        .unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    let marker = stale.pending_resets.remove(0);
    place_reset(&mut stale, marker);
    stale.phase = Phase::Idle;
    assert_eq!(
        owner.withdraw_submission(id, write).unwrap(),
        WithdrawResult::Aborted
    );
    worker.save(&stale, Expected::Version(version)).unwrap();
    let state = owner.conversation(id).unwrap();
    assert_eq!(state.resets.last().unwrap().id, reset);
    assert!(state.application_writes[0].withdrawn);
    assert!(!state.application_writes[0].placed);
    drop(worker);
    drop(owner);
    let mut reopened = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        reopened.withdraw_submission(id, write).unwrap(),
        WithdrawResult::Settled
    );
    assert_eq!(
        reopened
            .submit_write(id, Some("write-key".into()), "app.other".into(), None)
            .unwrap(),
        write
    );
    assert!(
        reopened
            .submit(id, Some("write-key".into()), "input".into())
            .is_err()
    );
    let state = reopened.conversation(id).unwrap();
    assert!(state.application_writes[0].withdrawn && !state.application_writes[0].placed);
}

#[test]
fn committed_write_placement_wins_over_stale_withdrawal() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    owner.reset(id, None).unwrap();
    let write = owner
        .submit_write(id, None, "app.note".into(), None)
        .unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    stale.application_writes[0].withdrawn = true;
    let (mut placed, current) = owner.load(id).unwrap();
    let marker = placed.pending_resets.remove(0);
    place_reset(&mut placed, marker);
    owner.save(&placed, Expected::Version(current)).unwrap();
    worker.merge_admissions = false;
    assert!(matches!(
        worker.save(&stale, Expected::Version(version)),
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert_eq!(
        worker.withdraw_submission(id, write).unwrap(),
        WithdrawResult::Settled
    );
    let state = owner.conversation(id).unwrap();
    assert!(state.application_writes[0].placed && !state.application_writes[0].withdrawn);
}

#[test]
fn submissions_racing_abort_are_neither_lost_nor_duplicated() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(9));
    let mut workers = Vec::new();
    for index in 0..8 {
        let mut worker = owner.worker();
        worker.merge_admissions = false;
        let barrier = barrier.clone();
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            worker
                .submit(id, Some(format!("key-{index}")), format!("input-{index}"))
                .unwrap()
        }));
    }
    let mut aborter = owner.worker();
    aborter.merge_admissions = false;
    let start = barrier.clone();
    let abort = std::thread::spawn(move || {
        start.wait();
        aborter.request_abort(id).unwrap();
    });
    let ids: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    abort.join().unwrap();
    let state = owner.conversation(id).unwrap();
    assert_eq!(state.submissions.len(), 8);
    for sid in ids {
        let item = state
            .submissions
            .iter()
            .find(|item| item.id == sid)
            .unwrap();
        assert!(
            matches!(item.status, Status::Queued | Status::Running)
                || item.status
                    == Status::Unanswered {
                        reason: "aborted".into()
                    }
        );
    }
}
#[test]
fn admission_policies_race_and_recover_with_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let idle_reject = AdmissionOptions {
        reject_when_idle: true,
        ..Default::default()
    };
    assert!(matches!(
        owner.submit_with_options(id, Some("idle".into()), "x".into(), idle_reject),
        Err(Error::Admission(AdmissionError::Idle))
    ));
    assert!(owner.conversation(id).unwrap().submissions.is_empty());

    let barrier = Arc::new(std::sync::Barrier::new(12));
    let threads: Vec<_> = (0..12)
        .map(|i| {
            let mut worker = owner.worker();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                worker.submit_with_options(
                    id,
                    Some(format!("key-{i}")),
                    "work".into(),
                    AdmissionOptions {
                        reject_when_busy: true,
                        ..Default::default()
                    },
                )
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::Admission(AdmissionError::Busy))))
            .count(),
        11
    );
    let winning_index = results.iter().position(Result::is_ok).unwrap();
    let winner = *results[winning_index].as_ref().unwrap();
    let both = AdmissionOptions {
        reject_when_busy: true,
        reject_when_idle: true,
        ..Default::default()
    };
    assert_eq!(
        owner
            .submit_with_options(
                id,
                Some(format!("key-{winning_index}")),
                "changed".into(),
                both
            )
            .unwrap(),
        winner
    );
    let queued = owner
        .submit_with_options(
            id,
            Some("idle".into()),
            "steer".into(),
            AdmissionOptions {
                mode: InputMode::Steer,
                ..idle_reject
            },
        )
        .unwrap();
    assert_ne!(winner, queued);
    drop(owner);
    let mut reopened = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(reopened.conversation(id).unwrap().submissions.len(), 2);
    assert_eq!(
        reopened
            .submit_with_options(
                id,
                Some(format!("key-{winning_index}")),
                "again".into(),
                both
            )
            .unwrap(),
        winner
    );
    assert!(matches!(
        reopened.submit_with_options(id, None, "new".into(), both),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    // Settling the active run makes idle rejection apply even with retained queued work.
    let (mut state, version) = reopened.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    reopened.save(&state, Expected::Version(version)).unwrap();
    assert_eq!(
        reopened
            .submit_with_options(id, Some("idle".into()), "retry".into(), both)
            .unwrap(),
        queued
    );
    assert!(matches!(
        reopened.submit_with_options(id, None, "new".into(), both),
        Err(Error::Admission(AdmissionError::Idle))
    ));
    assert_eq!(reopened.conversation(id).unwrap().submissions.len(), 2);
}

#[test]
fn concurrent_same_request_wins_before_busy_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(10));
    let threads: Vec<_> = (0..10)
        .map(|_| {
            let mut worker = owner.worker();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                worker
                    .submit_with_options(
                        id,
                        Some("same".into()),
                        "input".into(),
                        AdmissionOptions {
                            reject_when_busy: true,
                            ..Default::default()
                        },
                    )
                    .unwrap()
            })
        })
        .collect();
    let ids: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(ids.iter().all(|id| *id == ids[0]));
    assert_eq!(owner.conversation(id).unwrap().submissions.len(), 1);
}

#[test]
fn duplicate_input_is_returned_before_content_validation() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let original = owner
        .submit(id, Some("request".into()), "hello".into())
        .unwrap();
    assert_eq!(
        owner
            .submit(id, Some("request".into()), " ".into())
            .unwrap(),
        original
    );
    assert!(owner.submit(id, Some("new".into()), " ".into()).is_err());
}

#[test]
fn concurrent_writes_deduplicate_and_merge_with_execution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let mut writer = owner.worker();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let shared = writer
                    .submit_write(id, Some("same".into()), "app.shared".into(), None)
                    .unwrap();
                let unique = writer
                    .submit_write(
                        id,
                        Some(format!("write-{i}")),
                        "app.unique".into(),
                        Some(serde_json::json!(i)),
                    )
                    .unwrap();
                (shared, unique)
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(results.iter().all(|r| r.0 == results[0].0));
    stale.phase = Phase::Boundary {
        turns: 1,
        answer: Some("answer".into()),
    };
    worker.save(&stale, Expected::Version(version)).unwrap();
    drop(worker);
    drop(owner);
    let reopened = Harness::open_paused(&path, options()).unwrap();
    let state = reopened.conversation(id).unwrap();
    assert_eq!(state.application_writes.len(), 9);
    assert!(state.application_writes.iter().all(|w| w.placed));
    for (_, unique) in results {
        assert!(state.application_writes.iter().any(|w| w.id == unique));
    }
}

#[test]
fn input_and_write_race_reserves_request_id_across_types() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut input = owner.worker();
    let mut write = owner.worker();
    let b = barrier.clone();
    let a = std::thread::spawn(move || {
        b.wait();
        input.submit_with_options(
            id,
            Some("shared".into()),
            "input".into(),
            AdmissionOptions {
                reject_when_busy: true,
                ..Default::default()
            },
        )
    });
    let b = std::thread::spawn(move || {
        barrier.wait();
        write.submit_write(id, Some("shared".into()), "app.test".into(), None)
    });
    let (a, b) = (a.join().unwrap(), b.join().unwrap());
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    assert!(matches!(a, Err(Error::Invalid(_))) || matches!(b, Err(Error::Invalid(_))));
    let state = owner.conversation(id).unwrap();
    assert_eq!(state.submissions.len() + state.application_writes.len(), 1);
}

#[test]
fn writes_racing_abort_survive_and_stale_execution_cannot_clear_abort() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let mut stale_worker = owner.worker();
    let (mut stale, version) = stale_worker.load(id).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(9));
    let mut threads = Vec::new();
    for i in 0..8 {
        let mut writer = owner.worker();
        let barrier = barrier.clone();
        threads.push(std::thread::spawn(move || {
            barrier.wait();
            writer
                .submit_write(id, Some(format!("write-{i}")), "app.test".into(), None)
                .unwrap()
        }));
    }
    let mut aborter = owner.worker();
    let b = barrier.clone();
    let abort = std::thread::spawn(move || {
        b.wait();
        aborter.request_abort(id).unwrap();
    });
    let ids: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    abort.join().unwrap();
    stale.phase = Phase::Boundary {
        turns: 1,
        answer: Some("stale".into()),
    };
    assert!(
        stale_worker
            .save(&stale, Expected::Version(version))
            .is_err()
    );
    drop(stale_worker);
    drop(owner);
    let reopened = Harness::open_paused(&path, options()).unwrap();
    let state = reopened.conversation(id).unwrap();
    assert!(state.abort_requested);
    assert_eq!(state.application_writes.len(), 8);
    assert!(ids.iter().all(|id| {
        state
            .application_writes
            .iter()
            .any(|w| w.id == *id && w.placed)
    }));
}

#[tokio::test]
async fn conversation_abort_marks_owned_tree_atomically_and_recovers_child_first() {
    use crate::task::{Checkpoint, Task, TaskOwner, TaskState};
    use crate::task_scheduler::{Registry, Step};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("abort-tree.db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: "".into(),
        max_output_tokens: 10,
    };
    let id = h.create_conversation(config.clone()).unwrap();
    let other = h.create_conversation(config).unwrap();
    let make = |id, owner| {
        Task::new(
            id,
            owner,
            Checkpoint {
                phase: "initial".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap()
        .registered("tree".into(), true)
    };
    let root = make(Uuid::new_v4(), TaskOwner::Conversation(id));
    let child = make(Uuid::new_v4(), TaskOwner::Task(root.id()));
    let unrelated = make(Uuid::new_v4(), TaskOwner::Conversation(other));
    let ts = TaskStore::new(h.owner.store());
    ts.save(&[
        Save::Create(&root),
        Save::Create(&child),
        Save::Create(&unrelated),
    ])
    .unwrap();
    // A stale task version makes the entire composed transaction fail.
    let mut stale = h.conversation_tasks(id).unwrap();
    for record in &mut stale {
        record.task.request_abort().unwrap();
    }
    let snapshot = ts.load(root.id()).unwrap().unwrap();
    ts.update(&snapshot, |t| t.start()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.abort_requested = true;
    assert!(
        h.save_composed_locked(&state, Expected::Version(version), None, &[], &stale, None)
            .is_err()
    );
    assert!(!h.conversation(id).unwrap().abort_requested);
    assert!(
        !TaskStore::new(h.owner.store())
            .load(child.id())
            .unwrap()
            .unwrap()
            .task
            .abort_requested()
    );
    h.request_abort(id).unwrap();
    assert!(h.conversation(id).unwrap().abort_requested);
    let ts = TaskStore::new(h.owner.store());
    assert!(ts.load(root.id()).unwrap().unwrap().task.abort_requested());
    assert!(ts.load(child.id()).unwrap().unwrap().task.abort_requested());
    assert!(
        !ts.load(unrelated.id())
            .unwrap()
            .unwrap()
            .task
            .abort_requested()
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut registry = Registry::default();
    let log = calls.clone();
    registry.register_with_abort(
        "tree",
        true,
        |_: &Task| Ok(Step::Succeed(json!(null))),
        move |task: &Task| {
            log.lock().unwrap().push(task.id());
            Ok(Step::Succeed(json!(null)))
        },
    );
    let mut scheduler = h.attach_tasks(registry).unwrap();
    assert!(scheduler.tick(0).unwrap());
    assert!(scheduler.tick(0).unwrap());
    assert_eq!(*calls.lock().unwrap(), vec![child.id(), root.id()]);
    assert_eq!(
        scheduler.get(root.id()).unwrap().unwrap().state(),
        &TaskState::Cancelled
    );
    drop(scheduler);
    h.drive(id, &CancellationToken::new()).await.unwrap();
    assert!(!h.conversation(id).unwrap().abort_requested);
}

#[test]
fn abort_fences_root_and_stale_lifecycle_admissions() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_scheduler::{Registry, Step};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let make = || {
        Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(id),
            Checkpoint {
                phase: "initial".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap()
        .registered("tree".into(), true)
    };
    let mut registry = Registry::default();
    registry.register("tree", true, |_: &Task| Ok(Step::Succeed(json!(null))));
    let scheduler = h.attach_tasks(registry).unwrap();
    scheduler.submit(&make()).unwrap();
    let mut worker = h.worker();
    let (stale, version) = worker.load(id).unwrap();
    h.request_abort(id).unwrap();
    assert!(scheduler.submit(&make()).is_err());
    let late = make();
    assert!(
        worker
            .save_composed(
                &stale,
                Expected::Version(version),
                None,
                std::slice::from_ref(&late)
            )
            .is_err()
    );
    assert!(scheduler.get(late.id()).unwrap().is_none());
}

#[test]
fn low_level_creation_committing_after_scan_retries_abort_and_survives_reopen() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::Duration;
    // Already marked and terminal task owners, a direct conversation owner,
    // an atomic host checkpoint, and an independent background branch.
    for case in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let conversation = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let mut parent = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(conversation),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap();
        if case == 4 {
            parent = parent.background().unwrap();
        }
        if case == 1 {
            parent.start().unwrap();
            parent.succeed(json!(null)).unwrap();
        } else {
            parent.request_abort().unwrap();
        }
        TaskStore::new(h.subagent_store().unwrap())
            .save(&[Save::Create(&parent)])
            .unwrap();
        let parent_version = TaskStore::new(h.subagent_store().unwrap())
            .load(parent.id())
            .unwrap()
            .unwrap()
            .version;
        let owner = if case == 2 {
            TaskOwner::Conversation(conversation)
        } else {
            TaskOwner::Task(parent.id())
        };
        let make_child = || {
            Task::new(
                Uuid::new_v4(),
                owner.clone(),
                Checkpoint {
                    phase: "child".into(),
                    data: json!(null),
                },
                4,
            )
            .unwrap()
            .registered("test".into(), true)
        };
        let children = [make_child(), make_child()];
        let ids = [children[0].id(), children[1].id()];
        let (ready_tx, ready_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let writer = h.worker();
        let thread = std::thread::spawn(move || {
            ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            let store = writer.subagent_store().unwrap();
            let batch = legacy_child_batch(
                store,
                &owner,
                &children,
                (case == 3).then_some((b"host/checkpoint".as_slice(), b"atomic".as_slice())),
            );
            store.commit(&batch.checks, &batch.mutations).unwrap();
            done_tx.send(()).unwrap();
        });
        let mut attempts = 0;
        h.abort_owned_graph_impl_with(Some(conversation), None, None, false, || {
            attempts += 1;
            if attempts == 1 {
                ready_tx.send(()).unwrap();
                done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
        })
        .unwrap();
        thread.join().unwrap();
        assert_eq!(attempts, 2, "abort must rescan a newly committed child");
        let ts = TaskStore::new(h.subagent_store().unwrap());
        assert_eq!(
            ts.load(parent.id()).unwrap().unwrap().version,
            parent_version
        );
        for id in ids {
            assert_eq!(
                ts.load(id).unwrap().unwrap().task.abort_requested(),
                case != 4
            );
        }
        if case == 3 {
            assert_eq!(
                h.subagent_store()
                    .unwrap()
                    .get(b"host/checkpoint")
                    .unwrap()
                    .unwrap()
                    .value,
                b"atomic"
            );
        }
        drop(h);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        for id in ids {
            assert_eq!(
                TaskStore::new(reopened.subagent_store().unwrap())
                    .load(id)
                    .unwrap()
                    .unwrap()
                    .task
                    .abort_requested(),
                case != 4
            );
        }
        assert!(reopened.conversation(conversation).unwrap().abort_requested);
    }
}

#[test]
fn prepared_low_level_children_are_fenced_after_abort_without_rewriting_owner() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::Duration;
    // Marked and terminal task anchors, conversation root, and the checkpoint
    // composing API all retain their existing CAS conditions.
    for case in 0..4 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let conversation = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let mut anchor = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(conversation),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap();
        if case == 0 || case == 2 || case == 3 {
            anchor.request_abort().unwrap();
        }
        if case == 1 {
            anchor.start().unwrap();
            anchor.succeed(json!(null)).unwrap();
        }
        let store = h.subagent_store().unwrap();
        TaskStore::new(store)
            .save(&[Save::Create(&anchor)])
            .unwrap();
        let version = TaskStore::new(store)
            .load(anchor.id())
            .unwrap()
            .unwrap()
            .version;
        let owner = if case == 2 {
            TaskOwner::Conversation(conversation)
        } else {
            TaskOwner::Task(anchor.id())
        };
        let child = Task::new(
            Uuid::new_v4(),
            owner.clone(),
            Checkpoint {
                phase: "child".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap()
        .registered("test".into(), true);
        let child_id = child.id();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writer = h.worker();
        let thread = std::thread::spawn(move || {
            let store = writer.subagent_store().unwrap();
            let batch = legacy_child_batch(
                store,
                &owner,
                &[child],
                (case == 3).then_some((b"host/checkpoint".as_slice(), b"new".as_slice())),
            );
            ready_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            store.commit(&batch.checks, &batch.mutations)
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        h.request_abort(conversation).unwrap();
        assert_eq!(
            TaskStore::new(h.subagent_store().unwrap())
                .load(anchor.id())
                .unwrap()
                .unwrap()
                .version,
            version,
            "unchanged task reservations must not be rewritten"
        );
        release_tx.send(()).unwrap();
        assert!(matches!(
            thread.join().unwrap(),
            Err(durable_store::Error::Conflict { .. })
        ));
        assert!(
            TaskStore::new(h.subagent_store().unwrap())
                .load(child_id)
                .unwrap()
                .is_none()
        );
        assert!(
            h.subagent_store()
                .unwrap()
                .get(b"host/checkpoint")
                .unwrap()
                .is_none()
        );
        drop(h);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        assert!(
            TaskStore::new(reopened.subagent_store().unwrap())
                .load(child_id)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn prepared_ownership_fence_survives_reopen() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let conversation = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let mut parent = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap();
    parent.request_abort().unwrap();
    let child = Task::new(
        Uuid::new_v4(),
        TaskOwner::Task(parent.id()),
        Checkpoint {
            phase: "child".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap();
    let store = h.subagent_store().unwrap();
    TaskStore::new(store)
        .save(&[Save::Create(&parent)])
        .unwrap();
    let batch = legacy_child_batch(
        store,
        &TaskOwner::Task(parent.id()),
        std::slice::from_ref(&child),
        None,
    );
    h.request_abort(conversation).unwrap();
    drop(h);
    let reopened = Harness::open_paused(&path, options()).unwrap();
    let store = reopened.subagent_store().unwrap();
    assert!(matches!(
        store.commit(&batch.checks, &batch.mutations),
        Err(durable_store::Error::Conflict { .. })
    ));
    assert!(TaskStore::new(store).load(child.id()).unwrap().is_none());
}

#[test]
fn prepared_conversation_edges_keep_cas_and_background_boundaries() {
    use crate::ownership_edge::{Edge, EdgeStore, Mode};
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::Duration;
    for background in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let config = || Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        };
        let conversation = h.create_conversation(config()).unwrap();
        let child = h.create_conversation(config()).unwrap();
        let mut task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(conversation),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap();
        if background {
            task = task.background().unwrap();
        }
        TaskStore::new(h.subagent_store().unwrap())
            .save(&[Save::Create(&task)])
            .unwrap();
        let edge = Edge {
            task: task.id(),
            task_owner: TaskOwner::Conversation(conversation),
            child,
            mode: Mode::Foreground,
        };
        let writer = h.worker();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let store = writer.subagent_store().unwrap();
            let batch = EdgeStore::new(store).prepare_create(&edge).unwrap();
            ready_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            store.commit(&batch.checks, &batch.mutations)
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        h.request_abort(conversation).unwrap();
        release_tx.send(()).unwrap();
        let result = thread.join().unwrap();
        if background {
            result.unwrap();
            assert!(
                EdgeStore::new(h.subagent_store().unwrap())
                    .get(child)
                    .unwrap()
                    .is_some()
            );
        } else {
            assert!(matches!(result, Err(durable_store::Error::Conflict { .. })));
            assert!(
                EdgeStore::new(h.subagent_store().unwrap())
                    .get(child)
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[test]
fn prepared_background_owned_child_survives_ordinary_parent_abort() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let conversation = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let background = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap()
    .background()
    .unwrap();
    let child = Task::new(
        Uuid::new_v4(),
        TaskOwner::Task(background.id()),
        Checkpoint {
            phase: "child".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap();
    let store = h.subagent_store().unwrap();
    TaskStore::new(store)
        .save(&[Save::Create(&background)])
        .unwrap();
    let batch = TaskStore::new(store)
        .prepare_save(&[Save::Create(&child)])
        .unwrap();
    h.request_abort(conversation).unwrap();
    let store = h.subagent_store().unwrap();
    store.commit(&batch.checks, &batch.mutations).unwrap();
    assert!(
        !TaskStore::new(store)
            .load(child.id())
            .unwrap()
            .unwrap()
            .task
            .abort_requested()
    );
}

#[test]
fn background_inclusive_abort_fences_prepared_background_child() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let conversation = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let mut background = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap()
    .background()
    .unwrap();
    background.request_abort().unwrap();
    let store = h.subagent_store().unwrap();
    TaskStore::new(store)
        .save(&[Save::Create(&background)])
        .unwrap();
    let version = TaskStore::new(store)
        .load(background.id())
        .unwrap()
        .unwrap()
        .version;
    let child = Task::new(
        Uuid::new_v4(),
        TaskOwner::Task(background.id()),
        Checkpoint {
            phase: "child".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap();
    let child_id = child.id();
    let writer = h.worker();
    let background_id = background.id();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let store = writer.subagent_store().unwrap();
        let batch = legacy_child_batch(store, &TaskOwner::Task(background_id), &[child], None);
        ready_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        store.commit(&batch.checks, &batch.mutations)
    });
    ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    h.request_abort_with_background(conversation).unwrap();
    assert_eq!(
        TaskStore::new(h.subagent_store().unwrap())
            .load(background.id())
            .unwrap()
            .unwrap()
            .version,
        version
    );
    release_tx.send(()).unwrap();
    assert!(matches!(
        thread.join().unwrap(),
        Err(durable_store::Error::Conflict { .. })
    ));
    assert!(
        TaskStore::new(h.subagent_store().unwrap())
            .load(child_id)
            .unwrap()
            .is_none()
    );
}

#[test]
fn cyclic_abort_retries_if_unchanged_task_changes_before_commit() {
    use crate::ownership_edge::{self, Edge, Mode};
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::Duration;

    for terminal in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let conversation = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(conversation),
            Checkpoint {
                phase: "initial".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap();
        let mut old_task = task.clone();
        if terminal {
            old_task.start().unwrap();
            old_task.succeed(json!(null)).unwrap();
        } else {
            old_task.request_abort().unwrap();
        }
        let store = h.subagent_store().unwrap();
        TaskStore::new(store)
            .save(&[Save::Create(&old_task)])
            .unwrap();
        let edge = Edge {
            task: task.id(),
            task_owner: TaskOwner::Conversation(conversation),
            child: conversation,
            mode: Mode::Foreground,
        };
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: ownership_edge::edge_key(conversation),
                    value: serde_json::to_vec(&edge).unwrap(),
                }],
            )
            .unwrap();
        let parent = TaskStore::new(store).load(task.id()).unwrap().unwrap();
        let child = Task::new(
            Uuid::new_v4(),
            TaskOwner::Task(task.id()),
            Checkpoint {
                phase: "child".into(),
                data: json!(null),
            },
            4,
        )
        .unwrap();
        let child_id = child.id();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let writer = h.worker();
        let thread = std::thread::spawn(move || {
            ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            // Model an old low-level writer that publishes an ownership change
            // and advances its owner's version in the same checked commit.
            writer
                .subagent_store()
                .unwrap()
                .commit(
                    &[Check {
                        key: crate::task_store::key(parent.task.id()),
                        expected: Expected::Version(parent.version),
                    }],
                    &[
                        Mutation::Put {
                            key: crate::task_store::key(parent.task.id()),
                            value: serde_json::to_vec(&parent.task).unwrap(),
                        },
                        Mutation::Put {
                            key: crate::task_store::key(child.id()),
                            value: serde_json::to_vec(&child).unwrap(),
                        },
                    ],
                )
                .unwrap();
            let version = TaskStore::new(writer.subagent_store().unwrap())
                .load(parent.task.id())
                .unwrap()
                .unwrap()
                .version;
            done_tx.send(version).unwrap();
        });
        let mut attempts = 0;
        let mut writer_version = 0;
        h.abort_owned_graph_impl_with(Some(conversation), None, None, false, || {
            attempts += 1;
            if attempts == 1 {
                ready_tx.send(()).unwrap();
                writer_version = done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
        })
        .unwrap();
        thread.join().unwrap();
        assert_eq!(
            attempts, 2,
            "changed visited task must trigger a full traversal retry"
        );
        assert_eq!(
            TaskStore::new(h.subagent_store().unwrap())
                .load(task.id())
                .unwrap()
                .unwrap()
                .version,
            writer_version,
            "retry must not rewrite an unchanged marked or terminal task"
        );
        assert!(
            TaskStore::new(h.subagent_store().unwrap())
                .load(child_id)
                .unwrap()
                .unwrap()
                .task
                .abort_requested()
        );
        drop(h);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        assert!(reopened.conversation(conversation).unwrap().abort_requested);
        assert!(
            TaskStore::new(reopened.subagent_store().unwrap())
                .load(child_id)
                .unwrap()
                .unwrap()
                .task
                .abort_requested()
        );
    }
}

#[test]
fn conversation_abort_fences_running_task_and_its_proposed_child() {
    use crate::task::{Checkpoint, Task, TaskOwner, TaskState, WaitFor};
    use crate::task_scheduler::{Registry, Step};
    use serde_json::json;
    use std::sync::mpsc;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let root = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "initial".into(),
            data: json!(null),
        },
        4,
    )
    .unwrap()
    .registered("tree".into(), true);
    let child_id = Uuid::new_v4();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = std::sync::Mutex::new(release_rx);
    let mut registry = Registry::default();
    registry.register_with_abort(
        "tree",
        true,
        move |task: &Task| {
            started_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            let child = Task::new(
                child_id,
                TaskOwner::Task(task.id()),
                task.checkpoint().clone(),
                4,
            )
            .unwrap()
            .registered("tree".into(), true);
            Ok(Step::Wait {
                checkpoint: task.checkpoint().clone(),
                condition: WaitFor::Tasks(vec![child_id]),
                children: vec![child],
            })
        },
        |_: &Task| Ok(Step::Succeed(json!(null))),
    );
    let driver = h.start_tasks(registry).unwrap();
    driver.submit(&root).unwrap();
    started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    h.request_abort(id).unwrap();
    assert!(driver.get(root.id()).unwrap().unwrap().abort_requested());
    assert!(
        driver
            .submit(
                &Task::new(
                    Uuid::new_v4(),
                    TaskOwner::Conversation(id),
                    root.checkpoint().clone(),
                    4
                )
                .unwrap()
                .registered("tree".into(), true)
            )
            .is_err()
    );
    release_tx.send(()).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if driver.get(root.id()).unwrap().unwrap().state() == &TaskState::Cancelled {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(driver.get(child_id).unwrap().is_none());
    driver.shutdown().unwrap();
}

#[test]
fn document_admissions_compete_retry_and_reopen() {
    use crate::document::{Address, Documents};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let address = Address {
        scope: "session".into(),
        name: "counter".into(),
        key: "".into(),
    };
    let initial_snapshot = Documents::new(owner.owner.store()).snapshot().unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let attempts = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..2)
        .map(|i| {
            let mut worker = owner.worker();
            let address = address.clone();
            let barrier = barrier.clone();
            let attempts = attempts.clone();
            std::thread::spawn(move || {
                let mut first = true;
                worker
                    .submit_with_documents(
                        id,
                        Some(format!("{i}")),
                        "input".into(),
                        AdmissionOptions::default(),
                        |docs| {
                            let n = docs
                                .get(&address)?
                                .map_or(0, |d| d.value["n"].as_u64().unwrap());
                            attempts.fetch_add(1, Ordering::SeqCst);
                            if first {
                                first = false;
                                barrier.wait();
                            }
                            docs.put(
                                &address,
                                serde_json::json!({"n": n + 1}).as_object().unwrap().clone(),
                            )
                        },
                    )
                    .unwrap()
            })
        })
        .collect();
    let ids: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_ne!(ids[0], ids[1]);
    assert!(attempts.load(Ordering::SeqCst) >= 3);
    let docs = Documents::new(owner.owner.store());
    let final_snapshot = docs.snapshot().unwrap();
    assert_eq!(final_snapshot, initial_snapshot + 2);
    assert!(docs.get_at(&address, initial_snapshot).unwrap().is_none());
    assert_eq!(
        docs.get_at(&address, initial_snapshot + 1)
            .unwrap()
            .unwrap()
            .value["n"],
        1
    );
    assert_eq!(
        Documents::new(owner.owner.store())
            .get(&address)
            .unwrap()
            .unwrap()
            .value["n"],
        2
    );
    drop(owner);
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(owner.conversation(id).unwrap().submissions.len(), 2);
    assert_eq!(
        Documents::new(owner.owner.store())
            .get(&address)
            .unwrap()
            .unwrap()
            .value["n"],
        2
    );
    let same = owner
        .submit_with_documents(
            id,
            Some("0".into()),
            "different".into(),
            AdmissionOptions {
                reject_when_busy: true,
                ..Default::default()
            },
            |_| panic!("duplicate callback"),
        )
        .unwrap();
    assert_eq!(same, ids[0]);
    let rejected = owner.submit_with_documents(
        id,
        Some("new".into()),
        "input".into(),
        AdmissionOptions {
            reject_when_busy: true,
            ..Default::default()
        },
        |_| panic!("rejected callback"),
    );
    assert!(matches!(
        rejected,
        Err(Error::Admission(AdmissionError::Busy))
    ));
    assert_eq!(
        Documents::new(owner.owner.store())
            .get(&address)
            .unwrap()
            .unwrap()
            .value["n"],
        2
    );
}

#[test]
fn document_admission_read_after_write_and_callback_failure_roll_back() {
    use crate::document::{Address, Documents};
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let a = Address {
        scope: "s".into(),
        name: "a".into(),
        key: "".into(),
    };
    let b = Address {
        scope: "s".into(),
        name: "b".into(),
        key: "".into(),
    };
    let result = owner.submit_with_documents(
        id,
        None,
        "input".into(),
        AdmissionOptions::default(),
        |docs| {
            docs.get(&a)?;
            docs.put(&a, serde_json::Map::new())?;
            docs.get(&b)?;
            Ok(())
        },
    );
    assert!(matches!(
        result,
        Err(Error::Document(crate::document::Error::ReadAfterWrite))
    ));
    assert!(owner.conversation(id).unwrap().submissions.is_empty());
    assert!(
        Documents::new(owner.owner.store())
            .get(&a)
            .unwrap()
            .is_none()
    );
}

#[test]
fn document_admission_rechecks_read_only_dependencies() {
    use crate::document::{Address, Transaction};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let dependency = Address {
        scope: "s".into(),
        name: "dependency".into(),
        key: "".into(),
    };
    let output = Address {
        scope: "s".into(),
        name: "output".into(),
        key: "".into(),
    };
    let external = durable_store::Store::open(&path).unwrap();
    let mut calls = 0;
    owner
        .submit_with_documents(
            id,
            Some("request".into()),
            "input".into(),
            AdmissionOptions::default(),
            |docs| {
                let old = docs.get(&dependency)?;
                docs.get(&output)?;
                calls += 1;
                if calls == 1 {
                    let mut tx = Transaction::new();
                    tx.put(
                        &dependency,
                        Expected::Missing,
                        serde_json::json!({"n": 7}).as_object().unwrap(),
                    )?;
                    tx.commit(&external)?;
                }
                let n = old.map_or(0, |d| d.value["n"].as_u64().unwrap());
                docs.put(
                    &output,
                    serde_json::json!({"n": n}).as_object().unwrap().clone(),
                )
            },
        )
        .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(
        crate::document::Documents::new(&external)
            .get(&output)
            .unwrap()
            .unwrap()
            .value["n"],
        7
    );
}

#[test]
fn positioned_view_splits_a_single_immutable_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages = (0..5)
        .map(|n| Message::User {
            content: n.to_string(),
        })
        .collect();
    h.save(&state, Expected::Version(version)).unwrap();
    let limit = std::num::NonZeroUsize::new(2).unwrap();
    let mut page = h.view_positioned(id, limit).unwrap();
    let mut entries = Vec::new();
    loop {
        entries.extend(page.entries);
        match page.older {
            Some(next) => page = h.view_positioned_page(id, next, limit).unwrap(),
            None => break,
        }
    }
    assert_eq!(entries.len(), 5);
    for (index, entry) in entries.iter().enumerate() {
        let suffix = h
            .view_positioned_page(id, entry.position.clone(), limit)
            .unwrap();
        assert_eq!(suffix.entries[0].message, state.messages[4 - index]);
        assert_eq!(suffix.entries[0].message, entry.message);
    }
    let mut bad = entries[0].position.clone();
    bad.remaining = Some(6);
    assert!(h.view_positioned_page(id, bad, limit).is_err());
}

#[test]
fn position_fork_uses_first_complete_snapshot_and_survives_reset_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "original".into(),
            system_prompt: "old".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let other = h
        .create_conversation(Config {
            model: "other".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages = (0..3)
        .map(|n| Message::User {
            content: n.to_string(),
        })
        .collect();
    h.save(&state, Expected::Version(version)).unwrap();
    let entries = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    let position = entries[0].position.clone();
    let interior = h.fork_at_position(id, entries[1].position.clone()).unwrap();
    assert_eq!(h.conversation(interior).unwrap().messages.len(), 2);
    assert!(h.fork_at_position(other, position.clone()).is_err());
    let (mut state, version) = h.load(id).unwrap();
    state.config.model = "later".into();
    h.save(&state, Expected::Version(version)).unwrap();
    h.reset(id, Some("replacement".into())).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let child = h.fork_at_position(id, position).unwrap();
    let result = h.conversation(child).unwrap();
    assert_eq!(result.config.model, "original");
    assert_eq!(result.messages.len(), 3);
    assert!(result.resets.is_empty());
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(child).unwrap().messages, result.messages);
}

#[test]
fn position_fork_rejects_missing_or_mismatched_historical_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "one".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let position = h
        .view_positioned(id, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0)
        .position;
    let key = format!("runtime/fork/{id}/{:020}", 2).into_bytes();
    let original = h.owner.store().get(&key).unwrap().unwrap().value;
    let mut value: serde_json::Value = serde_json::from_slice(&original).unwrap();
    value["documents"]
        .as_object_mut()
        .unwrap()
        .remove("pi-rs/runtime/extensions");
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key: key.clone(),
                value: serde_json::to_vec(&value).unwrap(),
            }],
        )
        .unwrap();
    assert!(h.fork_at_position(id, position.clone()).is_err());
    let mut value: serde_json::Value = serde_json::from_slice(&original).unwrap();
    value["_transcript"] = serde_json::Value::Null;
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key: key.clone(),
                value: serde_json::to_vec(&value).unwrap(),
            }],
        )
        .unwrap();
    assert!(h.fork_at_position(id, position.clone()).is_err());
    h.owner
        .store()
        .commit(&[], &[Mutation::Delete { key }])
        .unwrap();
    assert!(h.fork_at_position(id, position).is_err());
}

#[test]
fn position_fork_uses_the_occurrence_commit_not_an_earlier_reference() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    // Reserve an earlier public observer record, then simulate it referring to
    // the later cursor. Observer payloads are not runtime authorization.
    let observer = crate::observer::Observer::new(h.owner.store(), id);
    let extra = observer.prepare_append(&serde_json::json!({})).unwrap();
    let earlier = extra.cursor.0;
    h.owner
        .store()
        .commit(&extra.checks, &extra.mutations)
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "one".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let entry = h
        .view_positioned(id, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0);
    let mut key = b"durable/observer/".to_vec();
    key.extend_from_slice(id.as_bytes());
    key.extend_from_slice(b"/r");
    key.extend_from_slice(&earlier.to_be_bytes());
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&serde_json::json!({
                    "_transcript": entry.position.cursor,
                }))
                .unwrap(),
            }],
        )
        .unwrap();
    let fork = h.fork_at_position(id, entry.position).unwrap();
    assert_eq!(h.conversation(fork).unwrap().messages, vec![entry.message]);
}

#[test]
fn session_labels_follow_visible_entries_and_current_bookmarks_at_a_historical_fork() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let append_message = |harness: &mut Harness, content: &str| {
        let (mut state, version) = harness.load(id).unwrap();
        state.messages.push(Message::User {
            content: content.into(),
        });
        harness.save(&state, Expected::Version(version)).unwrap();
        harness
            .session_entries(
                &harness.session_entries_start(id).unwrap(),
                std::num::NonZeroUsize::MIN,
            )
            .unwrap()
            .entries[0]
            .id()
    };
    let retained = append_message(&mut harness, "retained");
    let deleted = append_message(&mut harness, "label will clear");
    let first_change = harness
        .set_session_label(id, deleted, Some("temporary"))
        .unwrap();
    let historical = harness.set_session_name(id, "cut here").unwrap();
    let original_capture = harness.session_entries_start(id).unwrap();
    let outside = append_message(&mut harness, "after cut");
    harness
        .set_session_label(id, first_change, Some("label on label"))
        .unwrap();
    let parent_labels = harness
        .session_labels(&harness.session_entries_start(id).unwrap())
        .unwrap();
    assert!(
        parent_labels
            .iter()
            .any(|label| label.target_id == first_change)
    );
    harness.set_session_label(id, deleted, Some("")).unwrap();
    harness
        .set_session_label(id, retained, Some("keep me"))
        .unwrap();
    harness
        .set_session_label(id, outside, Some("outside"))
        .unwrap();
    assert!(
        harness
            .set_session_label(id, Uuid::new_v4(), Some("unknown"))
            .is_err()
    );

    // Pi accepts labels on label records but removes those records when forking,
    // so their bookmarks are not carried into the new session.
    let full_fork = harness.fork(id).unwrap();
    let full_labels = harness
        .session_labels(&harness.session_entries_start(full_fork).unwrap())
        .unwrap();
    let mut cursor = Some(harness.session_entries_start(full_fork).unwrap());
    let mut inherited_record_visible = false;
    while let Some(position) = cursor {
        let page = harness
            .session_entries(&position, std::num::NonZeroUsize::new(64).unwrap())
            .unwrap();
        inherited_record_visible |= page.entries.iter().any(|entry| entry.id() == first_change);
        cursor = page.older;
    }
    assert!(inherited_record_visible);
    let nested = harness.fork_by_entry_id(full_fork, first_change).unwrap();
    harness
        .set_session_label(full_fork, first_change, Some("label on inherited record"))
        .unwrap();
    assert!(
        harness
            .session_labels(&harness.session_entries_start(full_fork).unwrap())
            .unwrap()
            .iter()
            .any(|entry| entry.target_id == first_change)
    );
    let after_relabel = harness.fork(full_fork).unwrap();
    assert!(
        harness
            .session_labels(&harness.session_entries_start(after_relabel).unwrap())
            .unwrap()
            .iter()
            .all(|entry| entry.target_id != first_change)
    );
    assert!(
        harness
            .session_labels(&harness.session_entries_start(nested).unwrap())
            .unwrap()
            .iter()
            .all(|entry| entry.target_id != first_change)
    );
    assert!(
        !full_labels
            .iter()
            .any(|label| label.target_id == first_change)
    );
    let child = harness.fork_by_entry_id(id, historical).unwrap();
    let copied = harness
        .session_labels(&harness.session_entries_start(child).unwrap())
        .unwrap();
    assert_eq!(copied.len(), 1);
    assert_eq!(copied[0].target_id, retained);
    assert_eq!(copied[0].label.as_deref(), Some("keep me"));
    assert!(
        harness
            .set_session_label(child, outside, Some("hidden"))
            .is_err()
    );
    let via_label = harness.fork_by_entry_id(child, copied[0].id).unwrap();

    drop(harness);
    let harness = Harness::open_paused(&path, options()).unwrap();
    for branch in [child, via_label] {
        let state = harness.conversation(branch).unwrap();
        assert_eq!(state.session_name(), Some("cut here"));
        assert_eq!(state.messages.len(), 2);
        let labels = harness
            .session_labels(&harness.session_entries_start(branch).unwrap())
            .unwrap();
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].target_id, retained);
    }
    let previous = harness.session_labels(&original_capture).unwrap();
    assert_eq!(previous.len(), 1);
    assert_eq!(previous[0].id, first_change);
    assert_eq!(previous[0].label.as_deref(), Some("temporary"));
}

#[test]
fn session_label_commits_merge_with_an_inflight_worker() {
    let dir = tempfile::tempdir().unwrap();
    let mut harness = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    harness.submit(id, None, "question".into()).unwrap();
    let target = harness
        .session_entries(
            &harness.session_entries_start(id).unwrap(),
            std::num::NonZeroUsize::MIN,
        )
        .unwrap()
        .entries[0]
        .id();

    let mut worker = harness.worker();
    let (mut candidate, baseline) = worker.load(id).unwrap();
    candidate.messages.push(Message::Assistant {
        content: "answer".into(),
        calls: Vec::new(),
        replay: None,
    });
    let change = harness
        .set_session_label(id, target, Some("bookmark"))
        .unwrap();
    worker
        .save(&candidate, Expected::Version(baseline))
        .unwrap();

    let cursor = harness.session_entries_start(id).unwrap();
    let labels = harness.session_labels(&cursor).unwrap();
    assert_eq!(labels.len(), 1);
    assert_eq!(labels[0].id, change);
    let entries = harness
        .session_entries(&cursor, std::num::NonZeroUsize::new(4).unwrap())
        .unwrap();
    assert_eq!(entries.entries.len(), 3);
    assert_eq!(entries.entries[1].id(), change);
    assert_eq!(harness.conversation(id).unwrap().messages.len(), 2);
}

#[test]
fn transcript_packing_preserves_saved_labels_and_current_fork_bookmarks() {
    use std::num::NonZeroUsize;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = harness.load(id).unwrap();
    state.messages.push(Message::User {
        content: "bookmarked paragraph ".repeat(600),
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    let target = harness
        .session_entries(
            &harness.session_entries_start(id).unwrap(),
            NonZeroUsize::MIN,
        )
        .unwrap()
        .entries[0]
        .id();
    harness
        .set_session_label(id, target, Some("initial"))
        .unwrap();
    let saved = harness.session_entries_start(id).unwrap();
    let earlier = harness.fork_by_entry_id(id, target).unwrap();
    harness
        .set_session_label(id, target, Some("renamed"))
        .unwrap();
    let capture = harness.transcript_packing_start().unwrap();
    let packed = harness
        .pack_transcript_history(&capture, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(packed.packed > 0 && packed.reclaimed_bytes > 4000);
    drop(harness);
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let later = harness.fork_by_entry_id(id, target).unwrap();
    for (cursor, expected) in [
        (saved, "initial"),
        (harness.session_entries_start(earlier).unwrap(), "initial"),
        (harness.session_entries_start(id).unwrap(), "renamed"),
        (harness.session_entries_start(later).unwrap(), "renamed"),
    ] {
        let labels = harness.session_labels(&cursor).unwrap();
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].target_id, target);
        assert_eq!(labels[0].label.as_deref(), Some(expected));
    }
}

#[test]
fn packing_keeps_a_runtime_message_cut_forkable_across_reset_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sqlite");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let text = "original content ".repeat(500);
    let (mut state, version) = harness.load(id).unwrap();
    state.messages.push(Message::User {
        content: text.clone(),
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    let message = harness
        .view_positioned(id, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0);
    let history = message.history.unwrap();
    let position = message.position;
    let existing_fork = harness.fork_by_entry_id(id, history.id).unwrap();
    harness.reset(id, Some("new context".into())).unwrap();
    let saved_session = harness.session_messages_start(id).unwrap();
    let before = harness
        .session_messages(&saved_session, std::num::NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(before.older.is_none());
    let expected_session = before.entries;
    let fork_cursor = harness.session_messages_start(existing_fork).unwrap();
    let before_fork = harness
        .session_messages(&fork_cursor, std::num::NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(before_fork.older.is_none());
    let expected_fork = before_fork.entries;

    let capture = harness.transcript_packing_start().unwrap();
    let packed = harness
        .pack_transcript_history(&capture, std::num::NonZeroUsize::new(16).unwrap())
        .unwrap();
    assert!(packed.packed > 0 && packed.reclaimed_bytes > 4_000);
    drop(harness);

    let mut harness = Harness::open_paused(path, options()).unwrap();
    let from_saved = harness
        .view_positioned_page(id, position, std::num::NonZeroUsize::MIN)
        .unwrap();
    assert_eq!(from_saved.entries[0].history.as_ref(), Some(&history));
    let saved_page = harness
        .session_messages(&saved_session, std::num::NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(saved_page.older.is_none());
    assert_eq!(saved_page.entries, expected_session);
    assert_eq!(
        saved_page
            .entries
            .iter()
            .filter(|entry| entry.history == history
                && entry.message
                    == Message::User {
                        content: text.clone()
                    })
            .count(),
        1
    );
    let new_fork = harness.fork_by_entry_id(id, history.id).unwrap();
    for branch in [existing_fork, new_fork] {
        let cursor = harness.session_messages_start(branch).unwrap();
        let page = harness
            .session_messages(&cursor, std::num::NonZeroUsize::new(32).unwrap())
            .unwrap();
        assert!(page.older.is_none());
        assert_eq!(page.entries, expected_fork);
        assert_eq!(
            page.entries
                .iter()
                .filter(|entry| entry.history == history
                    && entry.message
                        == Message::User {
                            content: text.clone()
                        })
                .count(),
            1
        );
        assert_eq!(
            harness.conversation(branch).unwrap().messages,
            vec![Message::User {
                content: text.clone()
            }]
        );
    }
}

#[tokio::test]
async fn scheduler_transcript_retention_keeps_existing_and_new_forks_readable() {
    use std::{num::NonZeroUsize, time::Duration};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("aged-history.sqlite");
    let mut scheduler = Scheduler::open_paused(&path, options()).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let original = Message::User {
        content: "retained transcript ".repeat(512),
    };
    let (mut state, version) = scheduler.harness.load(id).unwrap();
    state.messages.push(original.clone());
    scheduler
        .harness
        .save(&state, Expected::Version(version))
        .unwrap();
    let row = scheduler
        .harness
        .view_positioned(id, NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0);
    let history = row.history.unwrap();
    let old_fork = scheduler.harness.fork_by_entry_id(id, history.id).unwrap();
    scheduler
        .harness
        .reset(id, Some("new context".into()))
        .unwrap();
    scheduler
        .start_transcript_packing(Duration::from_millis(10), Duration::from_millis(5))
        .unwrap();
    let raw =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let packed = raw
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM durable_store_entries
                   WHERE substr(key,1,?1)=?2 AND substr(value,1,1)=X'89')",
                    rusqlite::params![
                        b"durable/transcript/entry/".len(),
                        b"durable/transcript/entry/"
                    ],
                    |result| result.get::<_, bool>(0),
                )
                .unwrap();
            if packed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop(raw);
    scheduler.shutdown().await.unwrap();

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let page = harness
        .view_positioned_page(id, row.position, NonZeroUsize::MIN)
        .unwrap();
    assert_eq!(page.entries[0].history.as_ref(), Some(&history));
    let new_fork = harness.fork_by_entry_id(id, history.id).unwrap();
    for child in [old_fork, new_fork] {
        assert_eq!(
            harness.conversation(child).unwrap().messages,
            std::slice::from_ref(&original)
        );
    }
}

#[test]
fn aged_fork_snapshot_packing_preserves_saved_forks_and_history_across_reopen() {
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fork-history.sqlite");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    // Packing is for entries stored whole, so keep each snapshot below the size
    // at which the store splits it into shared parts.
    let system_prompt = "retained system context ".repeat(256);
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: system_prompt.clone(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = harness.load(id).unwrap();
    let message = Message::User {
        content: "archived prompt".into(),
    };
    state.messages.push(message.clone());
    harness.save(&state, Expected::Version(version)).unwrap();

    let store = harness.owner.store();
    let observation = crate::observer::Observer::new(store, id).head().unwrap();
    let prefix = format!("runtime/fork/{id}/");
    let key = format!("{prefix}{:020}", observation.0).into_bytes();
    let original = store.get(&key).unwrap().unwrap();
    let revision = store.document_cut(&key).unwrap().unwrap();
    let sequence = store
        .commit_for_version(&key, original.version)
        .unwrap()
        .unwrap();
    let first_fork = harness.fork_at(id, observation).unwrap();
    let captured = harness.session_messages_start(id).unwrap();
    let before = harness
        .session_messages(&captured, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(before.older.is_none());
    let expected_session = before.entries;
    let branch_cursor = harness.session_messages_start(first_fork).unwrap();
    let before_branch = harness
        .session_messages(&branch_cursor, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(before_branch.older.is_none());
    let expected_branch = before_branch.entries;
    let session_matches: Vec<_> = expected_session
        .iter()
        .filter(|entry| entry.message == message)
        .collect();
    let branch_matches: Vec<_> = expected_branch
        .iter()
        .filter(|entry| entry.message == message)
        .collect();
    assert_eq!(session_matches.len(), 1);
    assert_eq!(branch_matches.len(), 1);
    assert_eq!(session_matches[0].history, branch_matches[0].history);
    assert!(
        harness
            .owner
            .store()
            .fork_snapshot_packing_due(100, 20)
            .unwrap()
            .is_none()
    );
    harness.reset(id, Some("new context".into())).unwrap();
    let newer = crate::observer::Observer::new(harness.owner.store(), id)
        .head()
        .unwrap();
    let newer_key = format!("{prefix}{:020}", newer.0).into_bytes();
    drop(harness);

    let harness = Harness::open_paused(&path, options()).unwrap();
    let store = harness.owner.store();
    assert!(store.fork_snapshot_packing_due(119, 20).unwrap().is_none());
    let mut cursor = store.fork_snapshot_packing_due(120, 20).unwrap().unwrap();
    let mut reclaimed = 0;
    loop {
        let page = harness
            .pack_fork_snapshot_history(&cursor, NonZeroUsize::MIN)
            .unwrap();
        assert!(page.examined <= 1);
        reclaimed += page.reclaimed_bytes;
        let Some(next) = page.next else { break };
        cursor = next;
    }
    assert!(reclaimed > 8_000);
    assert_eq!(store.get(&key).unwrap().unwrap(), original);
    assert_eq!(store.document_cut(&key).unwrap(), Some(revision));
    assert_eq!(
        store.commit_for_version(&key, original.version).unwrap(),
        Some(sequence)
    );
    assert!(matches!(
        store.get_bounded(&key, original.value.len() - 1),
        Err(durable_store::Error::DocumentFrameTooLarge)
    ));
    assert!(
        store
            .list(prefix.as_bytes())
            .unwrap()
            .contains(&(key.clone(), original.clone()))
    );
    assert!(
        store
            .list_prefixes(&[prefix.as_bytes()])
            .unwrap()
            .contains(&(key.clone(), original.clone()))
    );
    assert!(
        store
            .prefix_page_bounded(prefix.as_bytes(), b"", 16, 128, 65_536)
            .unwrap()
            .contains(&(key.clone(), original.clone()))
    );
    assert_eq!(
        store
            .page_with_metadata(&key, prefix.as_bytes(), b"", 16)
            .unwrap()
            .0,
        Some(original)
    );

    let raw =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let is_json = |key: &[u8]| {
        raw.query_row(
            "SELECT substr(value, 1, 1)=X'7B' FROM durable_store_entries WHERE key=?1",
            [key],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(!is_json(&key));
    assert!(
        is_json(&newer_key),
        "writes after the captured version wait for the next window"
    );

    drop(raw);
    drop(harness);
    let mut harness = Harness::open_paused(path, options()).unwrap();
    let saved = harness
        .session_messages(&captured, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(saved.older.is_none());
    assert_eq!(saved.entries, expected_session);
    let replayed_fork = harness.fork_at(id, observation).unwrap();
    for fork in [first_fork, replayed_fork] {
        let cursor = harness.session_messages_start(fork).unwrap();
        let page = harness
            .session_messages(&cursor, NonZeroUsize::new(32).unwrap())
            .unwrap();
        assert!(page.older.is_none());
        assert_eq!(page.entries, expected_branch);
        let branch = harness.conversation(fork).unwrap();
        assert_eq!(branch.config.system_prompt, system_prompt);
        assert_eq!(branch.messages.as_slice(), std::slice::from_ref(&message));
    }
}

#[tokio::test]
async fn scheduler_packs_aged_fork_snapshots_and_keeps_the_cut_readable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("automatic-fork-history.sqlite");
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let system_prompt = "large context ".repeat(256);
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: system_prompt.clone(),
            max_output_tokens: 10,
        })
        .unwrap();
    scheduler
        .start_fork_snapshot_packing(
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(5),
        )
        .unwrap();
    let key = format!("runtime/fork/{id}/{:020}", 1).into_bytes();
    let raw =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let packed = raw
                .query_row(
                    "SELECT substr(value, 1, 1)=X'89' FROM durable_store_entries WHERE key=?1",
                    [&key],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap();
            if packed {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let fork = scheduler.fork_at(id, crate::observer::Cursor(1)).unwrap();
    assert_eq!(
        scheduler.conversation(id).unwrap().config.system_prompt,
        system_prompt
    );
    assert_eq!(
        scheduler.conversation(fork).unwrap().config.system_prompt,
        system_prompt
    );
    scheduler.shutdown().await.unwrap();
}

#[test]
fn session_info_is_append_only_and_forks_at_its_original_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let conversation = harness
        .create_conversation(Config {
            model: "fixture".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = harness.load(conversation).unwrap();
    state.messages.push(Message::User {
        content: "hello".into(),
    });
    harness.save(&state, Expected::Version(version)).unwrap();

    let first = harness
        .set_session_name(conversation, "  One\r\nTwo  ")
        .unwrap();
    let capture = harness.session_entries_start(conversation).unwrap();
    let cleared = harness.set_session_name(conversation, "   ").unwrap();
    assert_eq!(
        harness.conversation(conversation).unwrap().session_name(),
        None
    );

    let historical = harness.fork_by_entry_id(conversation, first).unwrap();
    let inherited = harness.fork_by_entry_id(historical, first).unwrap();
    let current = harness.fork(conversation).unwrap();
    drop(harness);

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    for fork in [historical, inherited] {
        let state = harness.conversation(fork).unwrap();
        assert_eq!(state.session_name(), Some("One Two"));
        assert_eq!(state.messages.len(), 1);
        let page = harness
            .session_entries(
                &harness.session_entries_start(fork).unwrap(),
                std::num::NonZeroUsize::new(3).unwrap(),
            )
            .unwrap();
        assert_eq!(page.entries.len(), 2);
        assert_eq!(page.entries[0].id(), first);
        assert!(matches!(&page.entries[1], SessionEntry::Message(_)));
        assert!(page.older.is_none());
    }
    assert_eq!(harness.conversation(current).unwrap().session_name(), None);
    assert!(harness.fork_by_entry_id(historical, cleared).is_err());

    let saved_page = harness
        .session_entries(&capture, std::num::NonZeroUsize::MIN)
        .unwrap();
    assert_eq!(saved_page.entries[0].id(), first);
    assert!(matches!(
        &harness
            .session_entries(&saved_page.older.unwrap(), std::num::NonZeroUsize::MIN)
            .unwrap()
            .entries[0],
        SessionEntry::Message(_)
    ));
    let latest_page = harness
        .session_entries(
            &harness.session_entries_start(conversation).unwrap(),
            std::num::NonZeroUsize::MIN,
        )
        .unwrap();
    assert_eq!(latest_page.entries[0].id(), cleared);
    assert!(
        matches!(&latest_page.entries[0], SessionEntry::SessionInfo { entry, .. } if entry.name.is_none())
    );
}

#[test]
fn session_info_uses_pi_whitespace_rules_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    harness.set_session_name(id, "\u{feff}").unwrap();
    assert_eq!(harness.conversation(id).unwrap().session_name(), None);
    harness
        .set_session_name(id, "\u{feff}\u{0085}\u{feff}")
        .unwrap();
    drop(harness);
    let harness = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        harness.conversation(id).unwrap().session_name(),
        Some("\u{0085}")
    );
}

#[test]
fn session_info_survives_an_inflight_worker_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut harness = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    harness.submit(id, None, "question".into()).unwrap();
    let mut worker = harness.worker();
    let (mut candidate, baseline) = worker.load(id).unwrap();
    candidate.messages.push(Message::Assistant {
        content: "answer".into(),
        calls: Vec::new(),
        replay: None,
    });
    let name_entry = harness.set_session_name(id, "Concurrent rename").unwrap();
    worker
        .save(&candidate, Expected::Version(baseline))
        .unwrap();

    let state = harness.conversation(id).unwrap();
    assert_eq!(state.session_name(), Some("Concurrent rename"));
    let entries = harness
        .session_entries(
            &harness.session_entries_start(id).unwrap(),
            std::num::NonZeroUsize::new(4).unwrap(),
        )
        .unwrap()
        .entries;
    assert_eq!(entries.len(), 3);
    assert!(matches!(&entries[0], SessionEntry::Message(_)));
    assert_eq!(entries[1].id(), name_entry);
    assert!(matches!(&entries[2], SessionEntry::Message(_)));
}

#[test]
fn message_history_tracks_commit_state_across_batches_reset_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "first".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "hello".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let user = h
        .view_positioned(id, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0);
    let user_history = user.history.unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.config.model = "second".into();
    state.phase = Phase::Boundary {
        turns: 1,
        answer: None,
    };
    state.tool_states.insert(
        "tool".into(),
        ExtensionState {
            version: 1,
            data: serde_json::json!({"step": 1}),
        },
    );
    state.messages.extend([
        Message::Assistant {
            content: "calling".into(),
            calls: vec![pi_rs_core::ToolCall {
                id: "call".into(),
                name: "tool".into(),
                arguments: "{}".into(),
            }],
            replay: None,
        },
        Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "call".into(),
            content: "result".into(),
        },
    ]);
    h.save(&state, Expected::Version(version)).unwrap();
    let page = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap();
    let tool = page.entries[0].history.as_ref().unwrap();
    let model = page.entries[1].history.as_ref().unwrap();
    assert_ne!(tool.id, model.id);
    assert_ne!(tool.id, user_history.id);
    assert_eq!(tool.commit, model.commit);
    assert!(tool.commit_boundary);
    assert!(!model.commit_boundary);
    assert_ne!(tool.commit, user_history.commit);
    let snapshot = |history: &MessageHistory| -> serde_json::Value {
        let key = format!("runtime/fork/{}/{:020}", history.origin, history.commit);
        serde_json::from_slice(&h.owner.store().get(key.as_bytes()).unwrap().unwrap().value)
            .unwrap()
    };
    assert_eq!(snapshot(&user_history)["config"]["model"], "first");
    let historical = snapshot(tool);
    assert_eq!(historical["config"]["model"], "second");
    assert_eq!(historical["tool_states"]["tool"]["data"]["step"], 1);
    assert!(historical["phase"].get("Boundary").is_some());
    let saved = serde_json::to_value(tool).unwrap();
    let position = page.entries[0].position.clone();
    let (mut state, version) = h.load(id).unwrap();
    state.phase = Phase::Idle;
    h.save(&state, Expected::Version(version)).unwrap();
    h.reset(id, Some("replacement".into())).unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let old = h
        .view_positioned_page(id, position, std::num::NonZeroUsize::MIN)
        .unwrap();
    assert_eq!(
        serde_json::to_value(old.entries[0].history.as_ref().unwrap()).unwrap(),
        saved
    );
}

#[test]
fn legacy_batches_are_readable_but_cannot_claim_entry_history_or_fork() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, _) = h.load(id).unwrap();
    let message = Message::User {
        content: "legacy".into(),
    };
    let transcript = crate::transcript::Transcript::new(h.owner.store(), id);
    let (batch, cursor) = transcript
        .prepare_write(
            &serde_json::to_value(TranscriptChange::Replace(vec![message])).unwrap(),
            false,
        )
        .unwrap();
    state.transcript = Some(cursor);
    state.messages.clear();
    let mut mutations = batch.mutations;
    mutations.push(Mutation::Put {
        key: Harness::key(id),
        value: serde_json::to_vec(&state).unwrap(),
    });
    h.owner.store().commit(&batch.checks, &mutations).unwrap();
    let old = h
        .view_positioned(id, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0);
    assert!(old.history.is_none());
    assert!(h.fork_at_position(id, old.position).is_err());
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "new".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let page = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap();
    assert!(page.entries[0].history.is_some());
    assert!(page.entries[1].history.is_none());
}

#[test]
fn compacted_replacement_rejects_collision_and_unproven_tail() {
    for case in 0..5 {
        let collision = case == 0;
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 10,
            })
            .unwrap();
        let (mut state, version) = h.load(id).unwrap();
        state.messages = vec![
            Message::User {
                content: "old".into(),
            },
            Message::User {
                content: "kept".into(),
            },
        ];
        h.save(&state, Expected::Version(version)).unwrap();
        let prior = h
            .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
            .unwrap();
        let used = prior.entries[0].history.as_ref().unwrap().id;
        let other = prior.entries[1].history.clone();
        let (mut state, _) = h.load(id).unwrap();
        let transcript = crate::transcript::Transcript::new(h.owner.store(), id);
        let mut observation = crate::observer::Observer::new(h.owner.store(), id)
            .prepare_append(&serde_json::json!({}))
            .unwrap();
        let summary_id = if collision { used } else { Uuid::new_v4() };
        let change = TranscriptChange::ReplaceCompacted {
            messages: vec![
                Message::User {
                    content: "summary".into(),
                },
                Message::User {
                    content: if case == 1 { "forged" } else { "kept" }.into(),
                },
            ],
            system_end: 0,
            first_kept: 1,
            summary_id,
            commit: observation.cursor.0,
            origin: id,
            histories: vec![
                Some(MessageHistory {
                    id: summary_id,
                    commit: observation.cursor.0,
                    origin: id,
                    commit_boundary: false,
                }),
                if case == 2 {
                    other
                } else {
                    prior.entries[0].history.clone()
                },
            ],
        };
        let (batch, cursor) = transcript
            .prepare_write(&serde_json::to_value(change).unwrap(), false)
            .unwrap();
        observation
            .set_value(&serde_json::json!({"_transcript": cursor}))
            .unwrap();
        let forged_snapshot = serde_json::json!({
            "conversation_id": id,
            "_transcript": if case == 4 { prior.entries[0].position.cursor.clone() } else { cursor.clone() },
        });
        state.transcript = Some(cursor);
        state.messages.clear();
        let mut mutations = batch.mutations;
        if case != 3 {
            // Exercise projection and collision checks independently of the
            // missing-runtime-snapshot rejection tested above.
            mutations.push(Mutation::Put {
                key: format!("runtime/fork/{id}/{:020}", observation.cursor.0).into_bytes(),
                value: serde_json::to_vec(&forged_snapshot).unwrap(),
            });
        }
        mutations.push(Mutation::Put {
            key: Harness::key(id),
            value: serde_json::to_vec(&state).unwrap(),
        });
        let mut checks = batch.checks;
        checks.extend(observation.checks);
        mutations.extend(observation.mutations);
        h.owner.store().commit(&checks, &mutations).unwrap();
        if case == 3 {
            // This is an otherwise valid projection, appended through the
            // public transcript and observer APIs, without a runtime commit.
            assert!(
                h.resolved_occurrences(id, state.transcript.clone().unwrap())
                    .is_err()
            );
        }
        if collision {
            assert!(
                h.view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
                    .is_err()
            );
        }
        assert!(h.conversation(id).is_err());
        let attempted = if case == 2 {
            prior.entries[1].history.as_ref().unwrap().id
        } else {
            used
        };
        assert!(h.fork_by_entry_id(id, attempted).is_err());
    }
}

#[tokio::test]
async fn compaction_missing_original_observation_fails_closed() {
    struct Summary;
    #[async_trait::async_trait]
    impl crate::extension::Hook for Summary {
        async fn before_compact(
            &self,
            _: &crate::extension::CompactionInput,
            _: &crate::extension::Context<'_>,
        ) -> Result<crate::extension::BeforeCompact, String> {
            Ok(crate::extension::BeforeCompact::Summary("summary".into()))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    h.install_extension(crate::extension::Extension {
        name: "summary".into(),
        hooks: vec![Arc::new(Summary)],
        ..Default::default()
    })
    .unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.select_extensions(id, vec!["summary".into()]).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages = vec![
        Message::User {
            content: "old".into(),
        },
        Message::User {
            content: "kept".into(),
        },
    ];
    h.save(&state, Expected::Version(version)).unwrap();
    let original = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries[0]
        .history
        .clone()
        .unwrap();
    assert!(h.request_compaction(id, 0).unwrap());
    h.resume(&CancellationToken::new()).await.unwrap();
    let mut key = b"durable/observer/".to_vec();
    key.extend_from_slice(id.as_bytes());
    key.extend_from_slice(b"/r");
    key.extend_from_slice(&original.commit.to_be_bytes());
    h.owner
        .store()
        .commit(&[], &[Mutation::Delete { key }])
        .unwrap();
    assert!(h.conversation(id).is_err());
    assert!(h.fork_by_entry_id(id, original.id).is_err());
}

#[tokio::test]
async fn identical_reset_creates_new_identity_and_legacy_target_is_conservative() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let id;
    {
        let mut h = Harness::open_paused(&path, options()).unwrap();
        id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 10,
            })
            .unwrap();
        let legacy = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 10,
            })
            .unwrap();
        let (mut old, old_version) = h.load(legacy).unwrap();
        old.messages = vec![
            Message::User {
                content: "old".into(),
            },
            Message::User {
                content: "target".into(),
            },
        ];
        old.occurrence_epoch_proven = false;
        h.save(&old, Expected::Version(old_version)).unwrap();
        h.request_manual_compaction(legacy, 0, None)
            .unwrap()
            .unwrap();
        let old = h.conversation(legacy).unwrap();
        let Phase::CompactionHook { preparation, .. } = old.phase else {
            panic!("missing legacy preparation")
        };
        let old_result = preparation
            .finish(CompletedGeneration {
                content: "summary".into(),
                calls: vec![],
                usage: None,
                metadata: Default::default(),
            })
            .unwrap();
        assert!(old_result.retained_target().is_none());
        let (mut state, version) = h.load(id).unwrap();
        state.messages = vec![Message::User {
            content: "handoff".into(),
        }];
        state.occurrence_epoch_proven = false;
        h.save(&state, Expected::Version(version)).unwrap();
        let before = h
            .view_positioned(id, std::num::NonZeroUsize::MIN)
            .unwrap()
            .entries[0]
            .history
            .clone()
            .unwrap()
            .id;
        h.reset(id, Some("handoff".into())).unwrap();
        let after = h
            .view_positioned(id, std::num::NonZeroUsize::MIN)
            .unwrap()
            .entries[0]
            .history
            .clone()
            .unwrap()
            .id;
        assert_ne!(before, after);
        assert!(h.conversation(id).unwrap().occurrence_epoch_proven);
    }
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert!(h.conversation(id).unwrap().occurrence_epoch_proven);
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "target".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    h.request_manual_compaction(id, 0, None).unwrap().unwrap();
    let state = h.conversation(id).unwrap();
    let Phase::CompactionHook { preparation, .. } = &state.phase else {
        panic!("missing preparation")
    };
    let result = (**preparation)
        .clone()
        .finish(CompletedGeneration {
            content: "summary".into(),
            calls: vec![],
            usage: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert!(result.retained_target().is_some());
}

#[tokio::test]
async fn manual_target_rejects_forged_or_unrelated_source() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: "".into(),
        max_output_tokens: 10,
    };
    let id = h.create_conversation(config.clone()).unwrap();
    let other = h.create_conversation(config).unwrap();
    let other_cursor = h.conversation(other).unwrap().transcript.unwrap();
    let older_cursor = h.conversation(id).unwrap().transcript.unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages = vec![
        Message::User {
            content: "old".into(),
        },
        Message::User {
            content: "target".into(),
        },
    ];
    h.save(&state, Expected::Version(version)).unwrap();
    h.request_manual_compaction(id, 0, None).unwrap().unwrap();
    let state = h.conversation(id).unwrap();
    let Phase::CompactionHook { preparation, .. } = &state.phase else {
        panic!("missing preparation")
    };
    let result = (**preparation)
        .clone()
        .finish(CompletedGeneration {
            content: "summary".into(),
            calls: vec![],
            usage: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert!(
        h.apply_manual_compaction_target(&state, &result)
            .unwrap()
            .is_some()
    );
    let encoded = serde_json::to_value(result).unwrap();
    for (field, replacement) in [
        ("id", serde_json::json!(Uuid::new_v4())),
        ("reset_id", serde_json::json!(Uuid::new_v4())),
        ("source", serde_json::to_value(other_cursor).unwrap()),
        ("source", serde_json::to_value(older_cursor).unwrap()),
    ] {
        let mut forged = encoded.clone();
        forged["preparation"]["retained_target"][field] = replacement;
        let forged: crate::compact::CompactionResult = serde_json::from_value(forged).unwrap();
        assert!(
            h.apply_manual_compaction_target(&state, &forged)
                .unwrap()
                .is_none()
        );
    }

    // A real target cannot authenticate a different summary source or cut.
    for field in ["source", "first_kept"] {
        let mut forged = encoded.clone();
        if field == "source" {
            forged["preparation"]["source"][0]["content"] = serde_json::json!("different source");
        } else {
            forged["preparation"]["first_kept"] = serde_json::json!(0);
        }
        let forged: crate::compact::CompactionResult = serde_json::from_value(forged).unwrap();
        assert!(
            h.apply_manual_compaction_target(&state, &forged)
                .unwrap()
                .is_none()
        );
    }

    // Missing target metadata uses the legacy snapshot-and-generation check;
    // it must not gain the relaxed behavior after an intervening compaction.
    let mut legacy = encoded;
    legacy["preparation"]
        .as_object_mut()
        .unwrap()
        .remove("retained_target");
    let legacy: crate::compact::CompactionResult = serde_json::from_value(legacy).unwrap();
    assert!(
        h.apply_manual_compaction_target(&state, &legacy)
            .unwrap()
            .is_some()
    );
    let mut changed = state.clone();
    changed.context_generation = Some(Uuid::new_v4());
    assert!(
        h.apply_manual_compaction_target(&changed, &legacy)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn overlapping_manual_results_follow_retained_target_after_reopen() {
    struct Summary;
    #[async_trait::async_trait]
    impl crate::extension::Hook for Summary {
        async fn before_compact(
            &self,
            _: &crate::extension::CompactionInput,
            _: &crate::extension::Context<'_>,
        ) -> Result<crate::extension::BeforeCompact, String> {
            Ok(crate::extension::BeforeCompact::Summary(
                "first completion".into(),
            ))
        }
    }
    for case in 0..5 {
        let retain_target = case != 1 && case != 3;
        let target_text = if case >= 2 { "newer" } else { "target" };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let (id, operation, target_id);
        {
            let mut h = Harness::open_paused(&path, options()).unwrap();
            h.install_extension(crate::extension::Extension {
                name: "summary".into(),
                hooks: vec![Arc::new(Summary)],
                ..Default::default()
            })
            .unwrap();
            id = h
                .create_conversation(Config {
                    model: "test".into(),
                    system_prompt: "".into(),
                    max_output_tokens: 10,
                })
                .unwrap();
            h.select_extensions(id, vec!["summary".into()]).unwrap();
            let (mut state, version) = h.load(id).unwrap();
            state.messages = vec![
                Message::User {
                    content: "old".repeat(100),
                },
                Message::User {
                    content: "target".into(),
                },
                Message::User {
                    content: "newer".into(),
                },
            ];
            h.save(&state, Expected::Version(version)).unwrap();
            target_id = h.view_positioned(id, std::num::NonZeroUsize::new(10).unwrap()).unwrap().entries.into_iter().find(|entry| matches!(&entry.message, Message::User { content } if content == target_text)).unwrap().history.unwrap().id;
            let messages = h.conversation(id).unwrap().messages;
            let budget = (0..1000)
                .find(|budget| {
                    crate::compact::prepare(&messages, "test", 10, *budget, None)
                        .unwrap()
                        .is_some_and(|p| p.first_kept() == 1)
                })
                .unwrap();
            operation = h
                .request_manual_compaction(id, if case >= 2 { 0 } else { budget }, None)
                .unwrap()
                .unwrap();
            let (mut state, version) = h.load(id).unwrap();
            let Phase::CompactionHook { preparation, .. } = state.phase.clone() else {
                panic!("missing preparation")
            };
            let later = preparation
                .finish(CompletedGeneration {
                    content: "later completion".into(),
                    calls: vec![],
                    usage: None,
                    metadata: Default::default(),
                })
                .unwrap();
            // Model an independently retained result while the existing public
            // API remains idle-only; the competing compaction below is real.
            state.phase = Phase::Idle;
            state.active_manual_compaction = None;
            h.save(&state, Expected::Version(version)).unwrap();
            assert!(
                h.request_compaction(id, if case == 1 { 0 } else { budget })
                    .unwrap()
            );
            h.resume(&CancellationToken::new()).await.unwrap();
            let (mut state, version) = h.load(id).unwrap();
            state.active_manual_compaction = Some(operation);
            if case == 3 {
                state.phase = Phase::CompactionReady {
                    preparation: Box::new(
                        crate::compact::prepare(&state.messages, "test", 10, 0, None)
                            .unwrap()
                            .unwrap(),
                    ),
                    restarts: 0,
                    retry: ConversationModelRetry::default(),
                };
                h.save(&state, Expected::Version(version)).unwrap();
                h.reset(id, Some("ordered reset".into())).unwrap();
                let loaded = h.load(id).unwrap();
                state = loaded.0;
                let version = loaded.1;
                let resets_before =
                    Some(state.pending_resets.iter().map(|reset| reset.id).collect());
                state.phase = Phase::CompactionPlacement {
                    result: Box::new(later),
                    resets_before,
                };
                h.save(&state, Expected::Version(version)).unwrap();
            } else {
                state.phase = Phase::CompactionPlacement {
                    result: Box::new(later),
                    resets_before: Some(vec![]),
                };
                h.save(&state, Expected::Version(version)).unwrap();
                if case == 4 {
                    h.reset(id, Some("ordered reset".into())).unwrap();
                }
            }
        }
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.resume(&CancellationToken::new()).await.unwrap();
        let c = h.conversation(id).unwrap();
        let status = &c
            .manual_compactions
            .iter()
            .find(|item| item.id == operation)
            .unwrap()
            .status;
        assert_eq!(
            *status,
            if retain_target {
                ManualCompactionStatus::Applied
            } else {
                ManualCompactionStatus::Stale
            }
        );
        if case == 4 {
            assert_eq!(
                c.messages,
                vec![Message::User {
                    content: "ordered reset".into()
                }]
            );
        } else if retain_target {
            assert!(c.messages.iter().any(
                |m| matches!(m, Message::User { content } if content.contains("later completion"))
            ));
            let target = h.view_positioned(id, std::num::NonZeroUsize::new(10).unwrap()).unwrap().entries.into_iter().find(|entry| matches!(&entry.message, Message::User { content } if content == target_text)).unwrap().history.unwrap();
            assert_eq!(target.id, target_id);
        } else {
            assert!(!c.messages.iter().any(
                |m| matches!(m, Message::User { content } if content.contains("later completion"))
            ));
        }
    }
}

#[tokio::test]
async fn repeated_compaction_retains_original_provenance() {
    struct Summary;
    #[async_trait::async_trait]
    impl crate::extension::Hook for Summary {
        async fn before_compact(
            &self,
            _: &crate::extension::CompactionInput,
            _: &crate::extension::Context<'_>,
        ) -> Result<crate::extension::BeforeCompact, String> {
            Ok(crate::extension::BeforeCompact::Summary("summary".into()))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    h.install_extension(crate::extension::Extension {
        name: "summary".into(),
        hooks: vec![Arc::new(Summary)],
        ..Default::default()
    })
    .unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.select_extensions(id, vec!["summary".into()]).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages = vec![
        Message::User {
            content: "old".repeat(100),
        },
        Message::User {
            content: "kept".into(),
        },
    ];
    h.save(&state, Expected::Version(version)).unwrap();
    let history = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries[0]
        .history
        .clone()
        .unwrap();
    assert!(h.request_compaction(id, 0).unwrap());
    h.resume(&CancellationToken::new()).await.unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "new".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let state = h.conversation(id).unwrap();
    let index = state
        .messages
        .iter()
        .position(|m| matches!(m, Message::User { content } if content == "kept"))
        .unwrap();
    let budget = (0..1000)
        .find(|budget| {
            crate::compact::prepare(&state.messages, "test", 10, *budget, None)
                .unwrap()
                .is_some_and(|p| {
                    p.hook_input(crate::extension::CompactionReason::Manual)
                        .first_kept
                        == index
                })
        })
        .unwrap();
    assert!(h.request_compaction(id, budget).unwrap());
    h.resume(&CancellationToken::new()).await.unwrap();
    let retained = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| matches!(&entry.message, Message::User { content } if content == "kept"))
        .unwrap()
        .history
        .unwrap();
    assert_eq!(retained, history);
    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(tree.entries.len(), 5);
    assert_eq!(tree.entries[1].entry.id(), history.id);
    for edges in tree.entries.windows(2) {
        assert_eq!(edges[1].parent_id, Some(edges[0].entry.id()));
    }
    assert_eq!(
        tree.leaf_id,
        tree.entries.last().map(|node| node.entry.id())
    );
    let fork = h.fork_by_entry_id(id, history.id).unwrap();
    assert!(
        h.conversation(fork)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::User { content } if content == "kept"))
    );
    drop(h);
    let reopened = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let restored = reopened
        .session_tree(&reopened.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(restored, tree);
    let SessionEntry::Message(summary) = &restored.entries[4].entry else {
        panic!("expected compaction summary");
    };
    let compaction = summary.compaction.as_ref().unwrap();
    assert_eq!(compaction.summary, "summary");
    assert_eq!(compaction.first_kept_entry_id, Some(history.id));
}

#[tokio::test]
async fn compaction_keeps_legacy_occurrences_unidentified() {
    struct Summary;
    #[async_trait::async_trait]
    impl crate::extension::Hook for Summary {
        async fn before_compact(
            &self,
            _: &crate::extension::CompactionInput,
            _: &crate::extension::Context<'_>,
        ) -> Result<crate::extension::BeforeCompact, String> {
            Ok(crate::extension::BeforeCompact::Summary("summary".into()))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let id;
    {
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_extension(crate::extension::Extension {
            name: "summary".into(),
            hooks: vec![Arc::new(Summary)],
            ..Default::default()
        })
        .unwrap();
        id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 10,
            })
            .unwrap();
        h.select_extensions(id, vec!["summary".into()]).unwrap();
        let (mut state, _) = h.load(id).unwrap();
        let transcript = crate::transcript::Transcript::new(h.owner.store(), id);
        let change = TranscriptChange::Replace(vec![
            Message::User {
                content: "old".into(),
            },
            Message::User {
                content: "kept".into(),
            },
        ]);
        let (batch, cursor) = transcript
            .prepare_write(&serde_json::to_value(change).unwrap(), false)
            .unwrap();
        state.transcript = Some(cursor);
        state.messages.clear();
        let mut mutations = batch.mutations;
        mutations.push(Mutation::Put {
            key: Harness::key(id),
            value: serde_json::to_vec(&state).unwrap(),
        });
        h.owner.store().commit(&batch.checks, &mutations).unwrap();
        assert!(h.request_compaction(id, 0).unwrap());
        h.resume(&CancellationToken::new()).await.unwrap();
    }
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let entries = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    let kept = entries
        .iter()
        .find(|entry| matches!(&entry.message, Message::User { content } if content == "kept"))
        .unwrap();
    assert!(kept.history.is_none());
    assert!(h.fork_at_position(id, kept.position.clone()).is_err());
}

#[test]
fn malformed_entry_metadata_fails_closed() {
    let id = Uuid::new_v4();
    let message = Message::User {
        content: "x".into(),
    };
    for ids in [vec![], vec![Uuid::nil()], vec![id, id]] {
        let messages = if ids.len() == 2 {
            vec![message.clone(), message.clone()]
        } else {
            vec![message.clone()]
        };
        assert!(
            TranscriptChange::AppendV2 {
                messages,
                ids,
                commit: 1,
                origin: Uuid::new_v4()
            }
            .parts()
            .is_err()
        );
    }
    assert!(
        TranscriptChange::AppendV2 {
            messages: vec![message],
            ids: vec![id],
            commit: 0,
            origin: Uuid::new_v4()
        }
        .parts()
        .is_err()
    );
}

#[test]
fn admission_tasks_are_atomic_idempotent_and_recoverable() {
    use crate::document::{Address, Documents};
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_scheduler::{Registry, Step};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let addr = Address {
        scope: "s".into(),
        name: "admission".into(),
        key: "".into(),
    };
    let make = |task_id, kind: &str| {
        Task::new(
            task_id,
            TaskOwner::Conversation(id),
            Checkpoint {
                phase: "initial".into(),
                data: serde_json::json!(null),
            },
            4,
        )
        .unwrap()
        .registered(kind.into(), true)
    };
    let mut registry = Registry::default();
    registry.register("job", true, |_: &Task| {
        Ok(Step::Succeed(serde_json::json!(null)))
    });
    let driver = h.start_tasks(registry).unwrap();
    let bad_id = Uuid::new_v4();
    let invalid = h.submit_with_documents(
        id,
        Some("bad".into()),
        "hello".into(),
        AdmissionOptions::default(),
        |tx| {
            tx.get(&addr)?;
            tx.put(&addr, serde_json::Map::new())?;
            tx.create_task(make(bad_id, "unknown"))
        },
    );
    assert!(invalid.is_err());
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    assert!(
        Documents::new(h.owner.store())
            .get(&addr)
            .unwrap()
            .is_none()
    );
    assert!(driver.get(bad_id).unwrap().is_none());
    let other = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    for task in [
        make(Uuid::new_v4(), "job").registered("job".into(), false),
        make(Uuid::new_v4(), "job")
            .registered_versioned("job".into(), true, 2, serde_json::Value::Null)
            .unwrap(),
        Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(other),
            Checkpoint {
                phase: "initial".into(),
                data: serde_json::json!(null),
            },
            4,
        )
        .unwrap()
        .registered("job".into(), true),
    ] {
        assert!(
            h.submit_with_documents(
                id,
                None,
                "input".into(),
                AdmissionOptions::default(),
                |tx| tx.create_task(task.clone())
            )
            .is_err()
        );
    }
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    let task_id = Uuid::new_v4();
    let sid = h
        .submit_with_documents(
            id,
            Some("ok".into()),
            "hello".into(),
            AdmissionOptions::default(),
            |tx| {
                tx.get(&addr)?;
                tx.put(
                    &addr,
                    serde_json::json!({"value": 1}).as_object().unwrap().clone(),
                )?;
                tx.create_task(make(task_id, "job"))
            },
        )
        .unwrap();
    assert_eq!(
        h.submit_with_documents(
            id,
            Some("ok".into()),
            "".into(),
            AdmissionOptions::default(),
            |_| panic!("duplicate callback")
        )
        .unwrap(),
        sid
    );
    driver.shutdown().unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(id).unwrap().submissions.len(), 1);
    assert_eq!(
        Documents::new(h.owner.store())
            .get(&addr)
            .unwrap()
            .unwrap()
            .value["value"],
        1
    );
    let mut registry = Registry::default();
    registry.register("job", true, |_: &Task| {
        Ok(Step::Succeed(serde_json::json!(null)))
    });
    let mut scheduler = h.attach_tasks(registry).unwrap();
    for _ in 0..5 {
        if scheduler.get(task_id).unwrap().unwrap().is_terminal() {
            break;
        }
        scheduler.tick(0).unwrap();
    }
    assert!(matches!(
        scheduler.get(task_id).unwrap().unwrap().state(),
        crate::task::TaskState::Succeeded(_)
    ));
}

#[test]
fn admission_task_racing_conversation_abort_rolls_back() {
    use crate::document::{Address, Documents};
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_scheduler::{Registry, Step};
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    // Ensure abort leaves a durable abort mark.
    h.submit(id, None, "active".into()).unwrap();
    let mut registry = Registry::default();
    registry.register("job", true, |_: &Task| {
        Ok(Step::Succeed(serde_json::json!(null)))
    });
    let driver = h.start_tasks(registry).unwrap();
    let addr = Address {
        scope: "s".into(),
        name: "race".into(),
        key: "".into(),
    };
    let task_id = Uuid::new_v4();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel();
    let mut worker = h.worker();
    let address = addr.clone();
    let thread = std::thread::spawn(move || {
        let mut first = true;
        worker.submit_with_documents(
            id,
            Some("race".into()),
            "input".into(),
            AdmissionOptions::default(),
            |tx| {
                tx.get(&address)?;
                tx.put(&address, serde_json::Map::new())?;
                tx.create_task(
                    Task::new(
                        task_id,
                        TaskOwner::Conversation(id),
                        Checkpoint {
                            phase: "initial".into(),
                            data: serde_json::json!(null),
                        },
                        4,
                    )
                    .unwrap()
                    .registered("job".into(), true),
                )?;
                if first {
                    first = false;
                    ready_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                }
                Ok(())
            },
        )
    });
    ready_rx.recv().unwrap();
    h.request_abort(id).unwrap();
    go_tx.send(()).unwrap();
    assert!(thread.join().unwrap().is_err());
    assert_eq!(h.conversation(id).unwrap().submissions.len(), 1);
    assert!(
        Documents::new(h.owner.store())
            .get(&addr)
            .unwrap()
            .is_none()
    );
    assert!(driver.get(task_id).unwrap().is_none());
    driver.shutdown().unwrap();
}

#[test]
fn entry_id_fork_uses_exact_snapshot_across_reset_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "old".into(),
            system_prompt: "prompt".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let other = h
        .create_conversation(Config {
            model: "other".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    // Cross an observation page boundary before the message is committed.
    for _ in 0..130 {
        let (state, version) = h.load(id).unwrap();
        h.save(&state, Expected::Version(version)).unwrap();
    }
    let (mut state, version) = h.load(id).unwrap();
    state.provider_adapter = Some("adapter-old".into());
    state.allowed_tools = Some(vec!["tool-old".into()]);
    state.messages = vec![
        Message::User {
            content: "same".into(),
        },
        Message::User {
            content: "same".into(),
        },
    ];
    state.aborted_generations.push(AbortedGeneration {
        request_id: Uuid::new_v4(),
        text: "partial".into(),
        submission: None,
        terminal: false,
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let page = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap();
    let boundary = page.entries[0].history.as_ref().unwrap().id;
    let interior = page.entries[1].history.as_ref().unwrap().id;
    assert_ne!(boundary, interior);
    assert!(h.fork_by_entry_id(id, interior).is_err());
    assert!(h.fork_by_entry_id(other, boundary).is_err());
    assert!(h.fork_by_entry_id(id, Uuid::new_v4()).is_err());
    let (mut state, version) = h.load(id).unwrap();
    state.config.model = "new".into();
    state.provider_adapter = None;
    state.allowed_tools = None;
    h.save(&state, Expected::Version(version)).unwrap();
    h.reset(id, Some("replacement".into())).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.abort_requested = true;
    h.save(&state, Expected::Version(version)).unwrap();
    let before = h.conversation(id).unwrap();
    let child = h.fork_by_entry_id(id, boundary).unwrap();
    let result = h.conversation(child).unwrap();
    assert_eq!(result.config.model, "old");
    assert_eq!(result.provider_adapter.as_deref(), Some("adapter-old"));
    assert_eq!(result.allowed_tools, Some(vec!["tool-old".into()]));
    assert_eq!(result.messages.len(), 2);
    assert!(result.aborted_generations.is_empty());
    let after = h.conversation(id).unwrap();
    assert!(after.abort_requested);
    assert!(!result.abort_requested);
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(after).unwrap()
    );
    let descendant = h.fork_by_entry_id(child, boundary).unwrap();
    assert_eq!(
        h.conversation(descendant).unwrap().messages,
        result.messages
    );
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(child).unwrap().messages, result.messages);
}

#[test]
fn entry_id_fork_rejects_incomplete_snapshot_settings() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "one".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let entry = h
        .view_positioned(id, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries
        .remove(0)
        .history
        .unwrap();
    let key = format!("runtime/fork/{id}/{:020}", entry.commit).into_bytes();
    let original = h.owner.store().get(&key).unwrap().unwrap().value;
    for name in [
        "pi-rs/runtime/provider-adapter",
        "pi-rs/runtime/allowed-tools",
    ] {
        let mut value: serde_json::Value = serde_json::from_slice(&original).unwrap();
        value["documents"].as_object_mut().unwrap().remove(name);
        h.owner
            .store()
            .commit(
                &[],
                &[Mutation::Put {
                    key: key.clone(),
                    value: serde_json::to_vec(&value).unwrap(),
                }],
            )
            .unwrap();
        assert!(h.fork_by_entry_id(id, entry.id).is_err());
    }
}

#[test]
fn session_checkout_projects_an_interior_append_and_keeps_the_old_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    let blocks = ["retained", "draft"].map(|text| crate::transcript::MessageContentBlocks {
        message_id: Uuid::new_v4(),
        blocks: vec![serde_json::json!({"type":"text","text":text})],
    });
    for block in &blocks {
        state
            .content_blocks
            .insert(state.messages.len(), block.clone());
        state.messages.push(Message::User {
            content: String::new(),
        });
    }
    h.save(&state, Expected::Version(version)).unwrap();

    let [retained, original] = blocks.map(|block| block.message_id);
    let draft = h.navigate_session_entry(id, original).unwrap().unwrap();
    assert_eq!(
        draft.blocks,
        Some(vec![serde_json::json!({"type":"text","text":"draft"})])
    );
    drop(h);

    let mut h = Harness::open_paused(&path, options()).unwrap();
    let current = h.conversation(id).unwrap();
    assert_eq!(current.messages.len(), 1);
    assert_eq!(current.content_blocks[&0].message_id, retained);
    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(tree.leaf_id, Some(retained));
    assert_eq!(tree.entries.len(), 2);

    let (mut state, version) = h.load(id).unwrap();
    state.messages.push(Message::User {
        content: "edited".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let tree = h
        .session_tree(&h.session_entries_start(id).unwrap())
        .unwrap();
    assert_eq!(tree.entries.last().unwrap().parent_id, Some(retained));
    assert_eq!(tree.entries[1].entry.id(), original);
    let edited = tree.leaf_id.unwrap();
    h.checkout_session_entry(id, original).unwrap();
    assert_eq!(
        h.conversation(id).unwrap().content_blocks[&1].message_id,
        original
    );
    h.checkout_session_entry(id, edited).unwrap();
    assert_eq!(h.conversation(id).unwrap().content_blocks.len(), 1);
    let fork = h.fork_by_entry_id(id, edited).unwrap();
    assert_eq!(
        h.conversation(fork).unwrap().content_blocks[&0].message_id,
        retained
    );
}

#[test]
fn interior_entry_fork_requires_proven_stable_state_and_valid_context() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "historical".into(),
            system_prompt: "prompt".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.provider_adapter = Some("adapter".into());
    h.save(&state, Expected::Version(version)).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.messages.extend([
        Message::User {
            content: "first".into(),
        },
        Message::User {
            content: "second".into(),
        },
    ]);
    h.save(&state, Expected::Version(version)).unwrap();
    let entries = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    let first = entries[1].history.as_ref().unwrap().id;
    let (mut state, version) = h.load(id).unwrap();
    state.config.model = "new".into();
    h.save(&state, Expected::Version(version)).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let child = h.fork_by_entry_id(id, first).unwrap();
    let fork = h.conversation(child).unwrap();
    assert_eq!(fork.config.model, "historical");
    assert_eq!(fork.provider_adapter.as_deref(), Some("adapter"));
    assert_eq!(
        fork.messages,
        vec![Message::User {
            content: "first".into()
        }]
    );
    let (mut state, version) = h.load(id).unwrap();
    state.messages.extend([
        Message::Assistant {
            content: "".into(),
            calls: vec![pi_rs_core::ToolCall {
                id: "call".into(),
                name: "tool".into(),
                arguments: "{}".into(),
            }],
            replay: None,
        },
        Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "call".into(),
            content: "result".into(),
        },
        Message::User {
            content: "after".into(),
        },
    ]);
    h.save(&state, Expected::Version(version)).unwrap();
    let entries = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    let call = entries[2].history.as_ref().unwrap().id;
    let result = entries[1].history.as_ref().unwrap().id;
    let before = h.conversation(id).unwrap();
    let cursor = h.session_entries_start(id).unwrap();
    // No configuration change masks the unfinished call at this cut.
    assert!(matches!(
        h.checkout_session_entry(id, call),
        Err(Error::Fork(crate::fork::Error::InvalidTranscript))
    ));
    assert_eq!(h.session_entries_start(id).unwrap(), cursor);
    assert!(h.fork_by_entry_id(id, call).is_err());
    assert_eq!(
        serde_json::to_value(&before).unwrap(),
        serde_json::to_value(h.conversation(id).unwrap()).unwrap()
    );
    let child = h.fork_by_entry_id(id, result).unwrap();
    assert_eq!(
        h.conversation(child).unwrap().messages,
        before.messages[..4]
    );
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(child).unwrap().messages.len(), 4);
}

#[test]
fn current_fork_returns_conflict_when_parent_keeps_changing() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let mut writer = h.worker();
    let mut calls = 0;
    let result = h.fork_with_load_hook(parent, || {
        calls += 1;
        let (state, version) = writer.load(parent).unwrap();
        writer.save(&state, Expected::Version(version)).unwrap();
    });
    assert!(matches!(
        result,
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert_eq!(calls, FORK_DOCUMENT_ATTEMPTS);
}

#[test]
fn current_fork_retries_when_parent_changes_before_document_snapshot() {
    use crate::document::Address;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "old".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let address = Address {
        scope: parent.to_string(),
        name: "note".into(),
        key: "x".into(),
    };
    let mut doc_key = b"durable/document/".to_vec();
    doc_key.extend(serde_json::to_vec(&[&address.scope, &address.name, &address.key]).unwrap());
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key: doc_key.clone(),
                value: br#"{"n":1}"#.to_vec(),
            }],
        )
        .unwrap();
    let mut writer = h.worker();
    let mut done = false;
    let child = h
        .fork_with_load_hook(parent, || {
            if done {
                return;
            }
            done = true;
            let (mut state, version) = writer.load(parent).unwrap();
            state.config.model = "new".into();
            let mut prepared = writer
                .prepare_saves(&[(&state, Expected::Version(version))])
                .unwrap();
            prepared.mutations.push(Mutation::Put {
                key: doc_key.clone(),
                value: br#"{"n":2}"#.to_vec(),
            });
            writer.commit_conversation_save(prepared).unwrap();
        })
        .unwrap();
    assert_eq!(h.conversation(child).unwrap().config.model, "new");
    let copied = Address {
        scope: child.to_string(),
        ..address
    };
    assert_eq!(h.document(&copied).unwrap().unwrap().value["n"], 2);
}

#[test]
fn interior_fork_captures_same_commit_config_and_is_independent_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "before".into(),
            system_prompt: "before".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.config = Config {
        model: "at-entry".into(),
        system_prompt: "historical".into(),
        max_output_tokens: 42,
    };
    state.messages.extend([
        Message::User {
            content: "included".into(),
        },
        Message::User {
            content: "excluded".into(),
        },
    ]);
    h.save(&state, Expected::Version(version)).unwrap();
    let entries = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    let entry = entries[1].history.as_ref().unwrap().id;
    let position = entries[1].position.clone();
    let (mut state, version) = h.load(id).unwrap();
    state.config.model = "later".into();
    h.save(&state, Expected::Version(version)).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let child = h.fork_by_entry_id(id, entry).unwrap();
    let by_position = h.fork_at_position(id, position).unwrap();
    for fork in [child, by_position] {
        let result = h.conversation(fork).unwrap();
        assert_eq!(result.config.model, "at-entry");
        assert_eq!(result.config.system_prompt, "historical");
        assert_eq!(result.config.max_output_tokens, 42);
        assert_eq!(
            result.messages,
            vec![Message::User {
                content: "included".into()
            }]
        );
    }
    let (mut state, version) = h.load(child).unwrap();
    state.config.model = "child".into();
    state.messages.push(Message::User {
        content: "child-only".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(id).unwrap().config.model, "later");
    assert_eq!(h.conversation(id).unwrap().messages.len(), 2);
    assert_eq!(h.conversation(child).unwrap().config.model, "child");
    assert_eq!(h.conversation(child).unwrap().messages.len(), 2);
    assert_eq!(
        h.conversation(by_position).unwrap().config.model,
        "at-entry"
    );
    assert_eq!(h.conversation(by_position).unwrap().messages.len(), 1);
}

#[test]
fn config_change_does_not_authorize_interior_tool_batch_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "before".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    state.config.model = "after".into();
    state.messages.extend([
        Message::User {
            content: "before tool".into(),
        },
        Message::Assistant {
            content: "".into(),
            calls: vec![pi_rs_core::ToolCall {
                id: "call".into(),
                name: "tool".into(),
                arguments: "{}".into(),
            }],
            replay: None,
        },
        Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "call".into(),
            content: "result".into(),
        },
    ]);
    h.save(&state, Expected::Version(version)).unwrap();
    let entries = h
        .view_positioned(id, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    assert!(
        h.fork_by_entry_id(id, entries[2].history.as_ref().unwrap().id)
            .is_err()
    );
    assert!(h.fork_at_position(id, entries[1].position.clone()).is_err());
    let before = h.session_entries_start(id).unwrap();
    assert!(matches!(
        h.checkout_session_entry(id, entries[2].history.as_ref().unwrap().id),
        Err(Error::Fork(crate::fork::Error::InvalidSnapshot))
    ));
    assert_eq!(h.session_entries_start(id).unwrap(), before);
    assert!(
        h.fork_by_entry_id(id, entries[0].history.as_ref().unwrap().id)
            .is_ok()
    );
}

#[test]
fn inherited_reset_boundary_forks_from_its_origin_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "at-reset".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "before".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let old = h
        .view_positioned(parent, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    h.reset(parent, Some("handoff".into())).unwrap();
    let entry = h
        .view_positioned(parent, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    let child = h.fork(parent).unwrap();
    let (mut state, version) = h.load(parent).unwrap();
    state.config.model = "later".into();
    h.save(&state, Expected::Version(version)).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let earlier = h.fork_by_entry_id(child, old).unwrap();
    assert!(h.conversation(earlier).unwrap().resets.is_empty());
    let fork = h.fork_by_entry_id(child, entry).unwrap();
    let result = h.conversation(fork).unwrap();
    assert_eq!(result.config.model, "at-reset");
    assert_eq!(result.messages, h.conversation(child).unwrap().messages);
    assert_eq!(result.resets.len(), 1);
}

#[test]
fn inherited_entry_forks_use_visible_origin_commit_and_documents() {
    use crate::document::Address;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "origin".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let address = Address {
        scope: parent.to_string(),
        name: "note".into(),
        key: "x".into(),
    };
    let mut doc_key = b"durable/document/".to_vec();
    doc_key.extend(serde_json::to_vec(&[&address.scope, &address.name, &address.key]).unwrap());
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "same".into(),
    });
    let mut prepared = h
        .prepare_saves(&[(&state, Expected::Version(version))])
        .unwrap();
    prepared.mutations.push(Mutation::Put {
        key: doc_key.clone(),
        value: br#"{"n":1}"#.to_vec(),
    });
    h.commit_conversation_save(prepared).unwrap();
    let first = h
        .view_positioned(parent, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "same".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let second = h
        .view_positioned(parent, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    let child = h.fork(parent).unwrap();
    let grandchild = h.fork(child).unwrap();
    let (mut state, version) = h.load(parent).unwrap();
    state.config.model = "later".into();
    let mut prepared = h
        .prepare_saves(&[(&state, Expected::Version(version))])
        .unwrap();
    prepared.mutations.push(Mutation::Put {
        key: doc_key,
        value: br#"{"n":2}"#.to_vec(),
    });
    h.commit_conversation_save(prepared).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    for (id, expected_len) in [(first, 1), (second, 2)] {
        let fork = h.fork_by_entry_id(grandchild, id).unwrap();
        let result = h.conversation(fork).unwrap();
        assert_eq!(result.messages.len(), expected_len);
        assert_eq!(result.config.model, "origin");
        let copied = Address {
            scope: fork.to_string(),
            ..address.clone()
        };
        assert_eq!(h.document(&copied).unwrap().unwrap().value["n"], 1);
    }
    h.reset(grandchild, Some("replacement".into())).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    for (id, expected_len) in [(first, 1), (second, 2)] {
        let fork = h.fork_by_entry_id(grandchild, id).unwrap();
        let result = h.conversation(fork).unwrap();
        assert_eq!(result.messages.len(), expected_len);
        assert_eq!(result.config.model, "origin");
        let copied = Address {
            scope: fork.to_string(),
            ..address.clone()
        };
        assert_eq!(h.document(&copied).unwrap().unwrap().value["n"], 1);
    }
}

#[test]
fn inherited_entry_respects_materialized_interior_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "x".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.extend((0..3).map(|_| Message::User {
        content: "same".into(),
    }));
    h.save(&state, Expected::Version(version)).unwrap();
    let entries = h
        .view_positioned(parent, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries;
    let original_id = entries[2].history.as_ref().unwrap().id;
    let child = h
        .fork_at_position(parent, entries[1].position.clone())
        .unwrap();
    let earlier = h.fork_by_entry_id(child, original_id).unwrap();
    assert_eq!(h.conversation(earlier).unwrap().messages.len(), 1);
    assert!(
        h.fork_by_entry_id(child, entries[0].history.as_ref().unwrap().id)
            .is_err()
    );
}

#[test]
fn inherited_entry_rejects_ambiguous_and_unannotated_visible_batches() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "x".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "first".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let id = h
        .view_positioned(parent, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "second".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let child = h.fork(parent).unwrap();
    let cursor = serde_json::to_value(h.conversation(child).unwrap().transcript.unwrap()).unwrap();
    let link: Uuid = serde_json::from_value(cursor["next"]["id"].clone()).unwrap();
    let mut key = b"durable/transcript/entry/".to_vec();
    key.extend_from_slice(link.as_bytes());
    let original = h.owner.store().get(&key).unwrap().unwrap().value;
    let mut entry: serde_json::Value = serde_json::from_slice(&original).unwrap();
    let batch = entry["value"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    batch["ids"][0] = serde_json::to_value(id).unwrap();
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key: key.clone(),
                value: serde_json::to_vec(&entry).unwrap(),
            }],
        )
        .unwrap();
    assert!(h.fork_by_entry_id(child, id).is_err());
    let mut entry: serde_json::Value = serde_json::from_slice(&original).unwrap();
    let messages = entry["value"].as_object().unwrap().values().next().unwrap()["messages"].clone();
    entry["value"] = serde_json::json!({"Append": messages});
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&entry).unwrap(),
            }],
        )
        .unwrap();
    assert!(h.fork_by_entry_id(child, id).is_err());
}

#[test]
fn entry_id_fork_checks_inherited_chain_before_selecting_local_match() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "origin".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "inherited".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let inherited = h
        .view_positioned(parent, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    let child = h.fork(parent).unwrap();
    let (mut state, version) = h.load(child).unwrap();
    state.messages.push(Message::User {
        content: "local".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let local = h
        .view_positioned(child, std::num::NonZeroUsize::MIN)
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let local_fork = h.fork_by_entry_id(child, local).unwrap();
    assert_eq!(h.conversation(local_fork).unwrap().messages.len(), 2);
    let inherited_fork = h.fork_by_entry_id(child, inherited).unwrap();
    assert_eq!(h.conversation(inherited_fork).unwrap().messages.len(), 1);

    let cursor = h.conversation(child).unwrap().transcript.unwrap();
    let transcript = crate::transcript::Transcript::new(h.owner.store(), child);
    let page = transcript
        .read(&cursor, std::num::NonZeroUsize::MIN)
        .unwrap();
    let inherited_cursor = serde_json::to_value(page.next).unwrap();
    let link: Uuid = serde_json::from_value(inherited_cursor["next"]["id"].clone()).unwrap();
    let mut key = b"durable/transcript/entry/".to_vec();
    key.extend_from_slice(link.as_bytes());
    let original = h.owner.store().get(&key).unwrap().unwrap().value;
    let before = serde_json::to_value(h.conversation(child).unwrap()).unwrap();
    let mut entry: serde_json::Value = serde_json::from_slice(&original).unwrap();
    entry["value"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap()["ids"][0] = serde_json::to_value(local).unwrap();
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key: key.clone(),
                value: serde_json::to_vec(&entry).unwrap(),
            }],
        )
        .unwrap();
    assert!(h.fork_by_entry_id(child, local).is_err());
    assert_eq!(
        serde_json::to_value(h.conversation(child).unwrap()).unwrap(),
        before
    );
    let mut entry: serde_json::Value = serde_json::from_slice(&original).unwrap();
    let messages = entry["value"].as_object().unwrap().values().next().unwrap()["messages"].clone();
    entry["value"] = serde_json::json!({"Append": messages});
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key: key.clone(),
                value: serde_json::to_vec(&entry).unwrap(),
            }],
        )
        .unwrap();
    assert!(h.fork_by_entry_id(child, local).is_err());
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key,
                value: original,
            }],
        )
        .unwrap();
    h.reset(child, Some("replacement".into())).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let fork = h.fork_by_entry_id(child, local).unwrap();
    assert_eq!(h.conversation(fork).unwrap().messages.len(), 2);
    let fork = h.fork_by_entry_id(child, inherited).unwrap();
    assert_eq!(h.conversation(fork).unwrap().messages.len(), 1);
}

#[tokio::test]
async fn background_abort_reaches_reused_child_through_terminal_anchor_after_reopen() {
    use crate::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let other = h.create_conversation(config.clone()).unwrap();
    let child = h
        .ensure_subagent(parent, "worker", config.clone())
        .unwrap()
        .child;
    let unrelated = h.ensure_subagent(other, "worker", config).unwrap().child;
    let anchor = h.anchor_subagent(parent, "worker").unwrap();
    let store = TaskStore::new(h.owner.store());
    assert!(matches!(
        store.load(anchor).unwrap().unwrap().task.state(),
        crate::task::TaskState::Succeeded(serde_json::Value::Null)
    ));
    h.submit(child, None, "first".into()).unwrap();
    h.submit(child, None, "queued".into()).unwrap();
    h.request_abort(parent).unwrap();
    assert!(!h.conversation(child).unwrap().abort_requested);
    h.request_abort_with_background(parent).unwrap();
    h.request_abort_with_background(parent).unwrap();
    assert!(h.conversation(child).unwrap().abort_requested);
    assert!(!h.conversation(unrelated).unwrap().abort_requested);
    assert!(matches!(
        h.conversation(child).unwrap().submissions[1].status,
        Status::Unanswered { .. }
    ));
    assert!(
        TaskStore::new(h.owner.store())
            .load(anchor)
            .unwrap()
            .unwrap()
            .task
            .is_terminal()
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert!(h.conversation(child).unwrap().abort_requested);
    h.drive(child, &CancellationToken::new()).await.unwrap();
    h.drive(parent, &CancellationToken::new()).await.unwrap();
    assert_eq!(h.anchor_subagent(parent, "worker").unwrap(), anchor);
    h.submit(child, None, "reused".into()).unwrap();
    h.request_abort_with_background(parent).unwrap();
    assert!(h.conversation(child).unwrap().abort_requested);
    assert!(!h.conversation(unrelated).unwrap().abort_requested);
}

#[tokio::test]
async fn repeated_background_abort_preserves_running_cleanup_reservation() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "initial".into(),
            data: serde_json::Value::Null,
        },
        3,
    )
    .unwrap()
    .registered("job".into(), true);
    TaskStore::new(h.owner.store())
        .save(&[Save::Create(&task)])
        .unwrap();
    h.request_abort_with_background(id).unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = std::sync::Mutex::new(release_rx);
    let mut registry = crate::task_scheduler::Registry::default();
    registry.register_with_abort(
        "job",
        true,
        |_: &Task| {
            Ok(crate::task_scheduler::Step::Succeed(
                serde_json::Value::Null,
            ))
        },
        move |_: &Task| {
            started_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            Ok(crate::task_scheduler::Step::Succeed(
                serde_json::Value::Null,
            ))
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    h.request_abort_with_background(id).unwrap();
    release_tx.send(()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let current = driver.get(task.id()).unwrap().unwrap();
        if current.is_terminal() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cleanup did not finish"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn background_abort_reports_missing_driver_while_foreground_cleanup_waits() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    let dir = tempfile::tempdir().unwrap();
    let mut scheduler = Scheduler::open(dir.path().join("db"), options()).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "initial".into(),
            data: serde_json::Value::Null,
        },
        3,
    )
    .unwrap()
    .registered("job".into(), true);
    TaskStore::new(scheduler.harness.owner.store())
        .save(&[Save::Create(&task)])
        .unwrap();
    for _ in 0..2 {
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            scheduler.abort_and_wait_with_background(id),
        )
        .await
        .expect("abort must not hang");
        assert!(
            matches!(result, Err(Error::Invalid(message)) if message.contains("task driver is not running"))
        );
        assert!(
            TaskStore::new(scheduler.harness.owner.store())
                .load(task.id())
                .unwrap()
                .unwrap()
                .task
                .abort_requested()
        );
        assert!(scheduler.conversation(id).unwrap().abort_requested);
    }
    let mut registry = crate::task_scheduler::Registry::default();
    registry.register_with_abort(
        "job",
        true,
        |_: &Task| {
            Ok(crate::task_scheduler::Step::Succeed(
                serde_json::Value::Null,
            ))
        },
        |_: &Task| {
            Ok(crate::task_scheduler::Step::Succeed(
                serde_json::Value::Null,
            ))
        },
    );
    let driver = scheduler.start_tasks(registry).unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        scheduler.abort_and_wait_with_background(id),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(driver.get(task.id()).unwrap().unwrap().is_terminal());
    assert!(!scheduler.conversation(id).unwrap().abort_requested);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn background_abort_reports_driver_shutdown_during_foreground_cleanup() {
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_scheduler::{Registry, Step};
    let dir = tempfile::tempdir().unwrap();
    let mut scheduler = Scheduler::open(dir.path().join("db"), options()).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "initial".into(),
            data: serde_json::Value::Null,
        },
        3,
    )
    .unwrap()
    .registered("job".into(), true);
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = std::sync::Mutex::new(release_rx);
    let mut registry = Registry::default();
    registry.register_with_abort(
        "job",
        true,
        move |_: &Task| {
            started_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            Ok(Step::Succeed(serde_json::Value::Null))
        },
        |_: &Task| Ok(Step::Succeed(serde_json::Value::Null)),
    );
    let driver = scheduler.start_tasks(registry).unwrap();
    driver.submit(&task).unwrap();
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(250));
        drop(driver);
    });
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        scheduler.abort_and_wait_with_background(id),
    )
    .await
    .expect("abort must notice shutdown");
    assert!(
        matches!(result, Err(Error::Invalid(message)) if message.contains("task driver stopped") || message.contains("task driver is not running"))
    );
    assert!(scheduler.conversation(id).unwrap().abort_requested);
    release_tx.send(()).unwrap();
    stopper.join().unwrap();
    scheduler.shutdown().await.unwrap();
}
#[test]
fn failed_policy_retries_with_latest_setting_and_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let existing = owner.submit(id, None, "existing".into()).unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    finish_failure(&mut stale, "failure".into(), FailureCause::ModelError);
    owner.withdraw_submission(id, existing).unwrap();
    let added = owner.submit(id, None, "added".into()).unwrap();
    owner
        .set_after_failed_run(id, AfterFailedRun::Withdraw)
        .unwrap();
    worker.save(&stale, Expected::Version(version)).unwrap();
    let c = owner.conversation(id).unwrap();
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == existing)
            .unwrap()
            .status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    assert_eq!(
        c.submissions.iter().find(|s| s.id == added).unwrap().status,
        Status::Unanswered {
            reason: "run_failed".into()
        }
    );
}

#[tokio::test]
async fn continue_failure_boundary_survives_restart_and_historical_forks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let before = h
        .history(
            id,
            crate::observer::Cursor(0),
            std::num::NonZeroUsize::new(100).unwrap(),
        )
        .unwrap()
        .records
        .last()
        .unwrap()
        .cursor;
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    let configured = h
        .history(id, before, std::num::NonZeroUsize::new(100).unwrap())
        .unwrap()
        .records
        .last()
        .unwrap()
        .cursor;
    h.submit(id, None, "active".into()).unwrap();
    let queued = h.submit(id, None, "queued".into()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    assert!(matches!(
        h.conversation(id).unwrap().phase,
        Phase::ModelReady { turns: 0 }
    ));
    assert!(matches!(
        h.submit_continue(id, None),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    assert!(matches!(
        h.submit_with_options(
            id,
            None,
            "rejected".into(),
            AdmissionOptions {
                reject_when_busy: true,
                ..Default::default()
            }
        ),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    let old_fork = h.fork_at(id, before).unwrap();
    let configured_fork = h.fork_at(id, configured).unwrap();
    assert_eq!(
        h.conversation(old_fork).unwrap().after_failed_run,
        AfterFailedRun::Keep
    );
    assert_eq!(
        h.conversation(configured_fork).unwrap().after_failed_run,
        AfterFailedRun::Continue
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        h.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|s| s.id == queued)
            .unwrap()
            .status,
        Status::Running
    );
    assert!(matches!(
        h.submit_continue(id, None),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    assert!(h.conversation(id).unwrap().run_failure.is_some());
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    assert!(h.conversation(id).unwrap().run_failure.is_some());
    assert!(matches!(
        h.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|s| s.id == queued)
            .unwrap()
            .status,
        Status::Done { .. }
    ));
}

#[test]
fn withdrawn_auto_continuation_does_not_fence_future_continue() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let queued = h.submit(id, None, "queued".into()).unwrap();
    h.reset(id, Some("ordered reset".into())).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    assert!(matches!(
        h.submit_continue(id, None),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    assert_eq!(
        h.withdraw_submission(id, queued).unwrap(),
        WithdrawResult::Aborted
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.submit_continue(id, None).unwrap();
    assert!(h.conversation(id).unwrap().run_failure.is_none());
}

#[cfg(unix)]
#[test]
fn failure_marker_kill_child() {
    use std::io::Write;
    let Ok(path) = std::env::var("PI_FAILURE_MARKER_KILL_DB") else {
        return;
    };
    let mut h = Harness::open_paused(path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let queued = h.submit(id, None, "queued".into()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    println!("FAILURE_MARKER_COMMITTED {id} {queued}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn pending_auto_continuation_fences_continue_after_process_kill() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::runtime_cas_tests::failure_marker_kill_child",
            "--nocapture",
        ])
        .env("PI_FAILURE_MARKER_KILL_DB", &path)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some((_, rest)) = line.split_once("FAILURE_MARKER_COMMITTED ") {
                let _ = tx.send(rest.to_string());
                break;
            }
        }
    });
    let marker = rx.recv_timeout(Duration::from_secs(20));
    child.kill().unwrap();
    child.wait().unwrap();
    let marker = marker.expect("child did not commit failure");
    let mut ids = marker
        .split_whitespace()
        .map(|v| Uuid::parse_str(v).unwrap());
    let id = ids.next().unwrap();
    let queued = ids.next().unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        h.withdraw_submission(id, queued).unwrap(),
        WithdrawResult::AlreadyPlaced
    );
    assert!(matches!(
        h.submit_continue(id, None),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    assert!(h.conversation(id).unwrap().run_failure.is_some());
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert!(matches!(
        c.submissions
            .iter()
            .find(|s| s.id == queued)
            .unwrap()
            .status,
        Status::Done { .. }
    ));
    assert!(c.run_failure.is_some());
}

#[tokio::test]
async fn abort_of_pending_auto_continuation_finishes_before_new_continue() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let queued = h.submit(id, None, "queued".into()).unwrap();
    h.reset(id, Some("ordered reset".into())).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    h.request_abort(id).unwrap();
    assert!(matches!(
        h.submit_continue(id, None),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    assert_eq!(
        h.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|s| s.id == queued)
            .unwrap()
            .status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert!(matches!(
        h.submit_continue(id, None),
        Err(Error::Admission(AdmissionError::Busy))
    ));
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    h.submit_continue(id, None).unwrap();
}

#[tokio::test]
async fn abort_wins_over_stale_failure_and_preserves_later_admissions() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner
        .set_after_failed_run(id, AfterFailedRun::Withdraw)
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let queued = owner.submit(id, None, "before abort".into()).unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    finish_failure(&mut stale, "failure".into(), FailureCause::ModelError);
    owner.request_abort(id).unwrap();
    let later = owner.submit(id, None, "after abort".into()).unwrap();
    assert!(worker.save(&stale, Expected::Version(version)).is_err());
    let c = owner.conversation(id).unwrap();
    assert!(c.abort_requested);
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == queued)
            .unwrap()
            .status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    owner
        .resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    assert!(matches!(
        owner
            .conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|s| s.id == later)
            .unwrap()
            .status,
        Status::Done { .. }
    ));
}

#[test]
fn concurrent_managed_first_admissions_and_interrupted_delivery_reopen() {
    use crate::subagent::ReportedInput;
    use crate::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = owner.create_conversation(config.clone()).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let mut worker = owner.worker();
            let barrier = barrier.clone();
            let config = config.clone();
            std::thread::spawn(move || {
                barrier.wait();
                worker
                    .ensure_managed_subagent(parent, "worker", config, None)
                    .unwrap()
            })
        })
        .collect();
    let links: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(links.iter().all(|link| link == &links[0]));
    let child = links[0].child;
    let anchor = owner.anchor_subagent(parent, "worker").unwrap();
    assert!(matches!(
        TaskStore::new(owner.owner.store())
            .load(anchor)
            .unwrap()
            .unwrap()
            .task
            .state(),
        crate::task::TaskState::Succeeded(serde_json::Value::Null)
    ));
    assert_eq!(
        owner
            .owner
            .store()
            .list(b"durable/conversation-owner/")
            .unwrap()
            .len(),
        1
    );
    // Simulate termination after atomic creation and before reporter admission.
    drop(owner);
    let mut owner = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        owner
            .ensure_managed_subagent(parent, "worker", config.clone(), None)
            .unwrap()
            .child,
        child
    );
    assert_eq!(owner.anchor_subagent(parent, "worker").unwrap(), anchor);
    let submit = |h: &mut Harness| {
        h.submit_subagent_reported(
            parent,
            "worker",
            config.clone(),
            ReportedInput {
                history: false,
                request_id: "same".into(),
                content: "hello".into(),
                mode: InputMode::FollowUp,
            },
        )
        .unwrap()
        .1
    };
    assert_eq!(submit(&mut owner), submit(&mut owner));
    assert_eq!(owner.conversation(child).unwrap().submissions.len(), 1);
}

#[test]
fn managed_anchor_admission_is_fenced_by_parent_abort() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    h.submit(parent, None, "work".into()).unwrap();
    h.request_abort_with_background(parent).unwrap();
    assert!(h.conversation(parent).unwrap().abort_requested);
    assert!(
        h.ensure_managed_subagent(parent, "worker", config, None)
            .is_err()
    );
    assert!(h.subagent(parent, "worker").unwrap().is_none());
    assert!(
        h.owner
            .store()
            .list(b"durable/conversation-owner/")
            .unwrap()
            .is_empty()
    );
    assert!(
        h.owner
            .store()
            .list(b"runtime/subagent-anchor/")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn existing_managed_anchor_rejects_admission_during_parent_abort() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let link = h
        .ensure_managed_subagent(parent, "worker", config.clone(), None)
        .unwrap();
    h.request_abort_with_background(parent).unwrap();
    assert!(h.conversation(link.child).unwrap().abort_requested);
    assert!(
        h.ensure_managed_subagent(parent, "worker", config, None)
            .is_err()
    );
    assert!(h.conversation(link.child).unwrap().submissions.is_empty());
}

#[test]
fn managed_anchor_races_background_abort_without_stranding_child() {
    for _ in 0..12 {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let config = Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        };
        let parent = h.create_conversation(config.clone()).unwrap();
        h.submit(parent, None, "work".into()).unwrap();
        let mut admission = h.worker();
        let mut abort = h.worker();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let other = barrier.clone();
        let thread = std::thread::spawn(move || {
            other.wait();
            admission.ensure_managed_subagent(parent, "worker", config, None)
        });
        barrier.wait();
        abort.request_abort_with_background(parent).unwrap();
        match thread.join().unwrap() {
            Ok(link) => assert!(h.conversation(link.child).unwrap().abort_requested),
            Err(_) => assert!(h.subagent(parent, "worker").unwrap().is_none()),
        }
    }
}

#[test]
fn managed_anchor_creation_waits_for_abort_graph_gate() {
    use std::sync::mpsc;
    use std::time::Duration;

    for existing in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let config = Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        };
        let parent = h.create_conversation(config.clone()).unwrap();
        if existing > 0 {
            h.ensure_subagent(parent, "worker", config.clone()).unwrap();
        }
        if existing == 2 {
            h.anchor_subagent(parent, "worker").unwrap();
        }
        let owner = h.owner.clone();
        let gate = owner.task_gate().lock().unwrap();
        let mut worker = h.worker();
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            let result = worker.ensure_managed_subagent(parent, "worker", config, None);
            done_tx.send(result).unwrap();
        });
        started_rx.recv().unwrap();
        assert!(matches!(
            done_rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        // Model the parent mark committed while abort holds the gate. Admission
        // must re-read it after acquiring the gate rather than create an anchor.
        let (mut state, version) = h.load(parent).unwrap();
        state.abort_requested = true;
        h.save(&state, Expected::Version(version)).unwrap();
        drop(gate);
        assert!(
            done_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .is_err()
        );
        thread.join().unwrap();
        assert_eq!(
            owner
                .store()
                .list(format!("runtime/subagent-anchor/{parent}/").as_bytes())
                .unwrap()
                .len(),
            usize::from(existing == 2)
        );
        if existing == 0 {
            assert!(h.subagent(parent, "worker").unwrap().is_none());
        }
    }
}

#[test]
fn managed_anchor_kill_helper() {
    let Ok(path) = std::env::var("PI_RS_ANCHOR_KILL_DB") else {
        return;
    };
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let parent = h.create_conversation(config.clone()).unwrap();
    let child = h
        .ensure_managed_subagent(parent, "worker", config, None)
        .unwrap()
        .child;
    let anchor = h.anchor_subagent(parent, "worker").unwrap();
    std::fs::write(
        format!("{path}.pending"),
        format!("{parent} {child} {anchor}"),
    )
    .unwrap();
    std::fs::rename(format!("{path}.pending"), format!("{path}.ready")).unwrap();
    loop {
        std::thread::park();
    }
}

#[test]
fn managed_anchor_survives_process_kill_before_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let ready = dir.path().join("db.ready");
    let mut process = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::runtime_cas_tests::managed_anchor_kill_helper",
        ])
        .env("PI_RS_ANCHOR_KILL_DB", &path)
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !ready.exists() && std::time::Instant::now() < deadline {
        assert!(process.try_wait().unwrap().is_none(), "helper exited early");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    process.kill().unwrap();
    process.wait().unwrap();
    let contents = std::fs::read_to_string(ready).expect("helper did not commit in time");
    let ids: Vec<Uuid> = contents
        .split_whitespace()
        .map(|s| s.parse().unwrap())
        .collect();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.subagent(ids[0], "worker").unwrap().unwrap().child, ids[1]);
    assert_eq!(h.anchor_subagent(ids[0], "worker").unwrap(), ids[2]);
    assert!(h.conversation(ids[1]).unwrap().submissions.is_empty());
}

#[test]
fn reporter_generation_fences_prepared_admission_and_survives_reopen() {
    use crate::subagent::generation_check;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let link = h.ensure_subagent(parent, "worker", config.clone()).unwrap();
    let (generation, check) = generation_check(h.owner.store(), parent).unwrap();
    let (mut child, version) = h.load(link.child).unwrap();
    child.admit_initial_input(Uuid::new_v4(), "stale".into());
    let mut batch = h.prepare_save(&child, Expected::Version(version)).unwrap();
    batch.checks.push(check);
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let other = barrier.clone();
    let mut abort = h.worker();
    let thread = std::thread::spawn(move || {
        other.wait();
        abort.request_abort_with_background(parent).unwrap();
    });
    barrier.wait();
    thread.join().unwrap();
    assert_eq!(h.load(link.child).unwrap().1, version);
    assert!(matches!(
        h.commit_conversation_save(batch),
        Err(Error::Storage(durable_store::Error::Conflict { .. }))
    ));
    assert!(
        h.submit_reporter_input(
            link.child,
            "stale".into(),
            "stale".into(),
            InputMode::FollowUp,
            parent,
            generation
        )
        .is_err()
    );
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        generation_check(h.owner.store(), parent).unwrap().0,
        generation + 1
    );
    assert!(h.conversation(link.child).unwrap().submissions.is_empty());
    assert!(h.pending_reporters().unwrap().is_empty());
}

#[test]
fn reporter_operation_ids_are_unique_per_parent() {
    use crate::subagent::ReportedInput;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let input = || ReportedInput {
        history: false,
        request_id: "same".into(),
        content: "hello".into(),
        mode: InputMode::FollowUp,
    };
    h.submit_subagent_reported(parent, "one", config.clone(), input())
        .unwrap();
    assert!(
        h.submit_subagent_reported(parent, "two", config, input())
            .is_err()
    );
}

#[test]
fn legacy_child_key_does_not_block_nested_parent_operation() {
    use crate::subagent::ReportedInput;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let input = || ReportedInput {
        history: false,
        request_id: "same".into(),
        content: "hello".into(),
        mode: InputMode::FollowUp,
    };
    let (link, first) = h
        .submit_subagent_reported(parent, "one", config.clone(), input())
        .unwrap();
    let store = h.owner.store();
    let records = store.list(b"runtime/subagent-report-v2/").unwrap();
    let (key, entry) = &records[0];
    let legacy = format!("runtime/subagent-report/{}/same", link.child).into_bytes();
    store
        .commit(
            &[
                Check {
                    key: key.clone(),
                    expected: Expected::Version(entry.version),
                },
                Check {
                    key: legacy.clone(),
                    expected: Expected::Missing,
                },
            ],
            &[
                Mutation::Delete { key: key.clone() },
                Mutation::Put {
                    key: legacy,
                    value: entry.value.clone(),
                },
            ],
        )
        .unwrap();
    assert_eq!(
        h.submit_subagent_reported(parent, "one", config.clone(), input())
            .unwrap()
            .1,
        first
    );
    assert!(
        h.submit_subagent_reported(parent, "other", config.clone(), input())
            .is_err()
    );
    let (nested, _) = h
        .submit_subagent_reported(link.child, "nested", config, input())
        .unwrap();
    assert_eq!(h.conversation(nested.child).unwrap().submissions.len(), 1);
    assert_eq!(h.pending_reporters().unwrap().len(), 2);
}

#[test]
fn concurrent_reporter_ids_with_different_names_have_one_winner() {
    use crate::subagent::ReportedInput;
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let threads: Vec<_> = ["one", "two"]
        .into_iter()
        .map(|name| {
            let mut worker = h.worker();
            let barrier = barrier.clone();
            let config = config.clone();
            std::thread::spawn(move || {
                barrier.wait();
                worker.submit_subagent_reported(
                    parent,
                    name,
                    config,
                    ReportedInput {
                        history: false,
                        request_id: "same".into(),
                        content: "hello".into(),
                        mode: InputMode::FollowUp,
                    },
                )
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(h.pending_reporters().unwrap().len(), 1);
    let admitted: usize = ["one", "two"]
        .into_iter()
        .filter_map(|n| h.subagent(parent, n).unwrap())
        .map(|l| h.conversation(l.child).unwrap().submissions.len())
        .sum();
    assert_eq!(admitted, 1);
}

#[tokio::test]
async fn stale_reporter_retires_on_reopen_and_later_requests_work() {
    use crate::subagent::{ReportedInput, generation_check};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config.clone()).unwrap();
    let input = |id: &str| ReportedInput {
        history: false,
        request_id: id.into(),
        content: "hello".into(),
        mode: InputMode::FollowUp,
    };
    let (link, _) = h
        .submit_subagent_reported(parent, "worker", config.clone(), input("old"))
        .unwrap();
    let pending = h.pending_reporters().unwrap();
    assert_eq!(pending.len(), 1);
    h.request_abort(parent).unwrap();
    assert_eq!(generation_check(h.owner.store(), parent).unwrap().0, 0);
    h.request_abort_with_background(parent).unwrap();
    assert!(h.reporter_child(&pending[0].1).unwrap().is_none());
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert!(h.pending_reporters().unwrap().is_empty());
    h.resume_conversation(parent, &CancellationToken::new())
        .await
        .unwrap();
    h.resume_conversation(link.child, &CancellationToken::new())
        .await
        .unwrap();
    assert!(
        h.submit_subagent_reported(parent, "worker", config.clone(), input("old"))
            .is_err()
    );
    let (_, new_id) = h
        .submit_subagent_reported(parent, "worker", config, input("new"))
        .unwrap();
    assert!(
        h.conversation(link.child)
            .unwrap()
            .submissions
            .iter()
            .any(|s| s.id == new_id)
    );
    assert_eq!(h.pending_reporters().unwrap().len(), 1);
}

struct LegacyHandoffTool;
#[async_trait::async_trait]
impl crate::keyed_tool::KeyedTool for LegacyHandoffTool {
    fn spec(&self) -> pi_rs_core::ToolSpec {
        pi_rs_core::ToolSpec {
            name: "legacy-handoff".into(),
            description: String::new(),
            parameters: serde_json::json!({"type": "object"}),
        }
    }
    async fn invoke(
        &self,
        _: serde_json::Value,
        _: pi_rs_core::ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        _: crate::keyed_tool::KeyedHost,
    ) -> pi_rs_core::ToolReply {
        unreachable!()
    }
    async fn invoke_controlled(
        &self,
        _: serde_json::Value,
        _: pi_rs_core::ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        _: crate::keyed_tool::KeyedHost,
    ) -> (pi_rs_core::ToolReply, crate::reset::ToolControl) {
        (
            pi_rs_core::Outcome::Succeeded("ok".into()).into(),
            crate::reset::ToolControl {
                add_tools: Vec::new(),
                handoff: Some("new context".into()),
                terminate: true,
            },
        )
    }
}

#[tokio::test]
async fn resumed_legacy_round_records_handoff_without_termination_slots() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(crate::keyed_tool::KeyedToolAdapter::new(LegacyHandoffTool));
    let opts = || Options {
        tools: vec![tool.register(ReplayPolicy::Safe)],
        ..options()
    };
    let id;
    {
        let mut h = Harness::open_paused(&path, opts()).unwrap();
        id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        h.submit(id, None, "old".into()).unwrap();
        let (mut c, version) = h.load(id).unwrap();
        let calls = vec![ToolCall {
            id: "call".into(),
            name: "legacy-handoff".into(),
            arguments: "{}".into(),
        }];
        c.messages.push(Message::Assistant {
            content: "answer".into(),
            calls: calls.clone(),
            replay: None,
        });
        c.phase = Phase::Tools {
            turns: 1,
            calls,
            index: 0,
        };
        // These are the serde defaults for a round saved before either field existed.
        c.round_terminates.clear();
        c.round_handoffs.clear();
        h.save(&c, Expected::Version(version)).unwrap();
    }
    let mut h = Harness::open_paused(&path, opts()).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(c.resets.len(), 1);
    assert_eq!(c.resets[0].handoff.as_deref(), Some("new context"));
    assert!(matches!(&c.submissions[0].status, Status::Done { answer } if answer == "answer"));
}

#[test]
fn withdrawn_write_retry_ignores_replacement_kind_and_legacy_json_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    owner.reset(id, None).unwrap();
    let write = owner
        .submit_write(id, Some("key".into()), "app.note".into(), None)
        .unwrap();
    assert_eq!(
        owner.withdraw_submission(id, write).unwrap(),
        WithdrawResult::Aborted
    );
    for kind in ["", "pi.reserved"] {
        assert_eq!(
            owner
                .submit_write(id, Some("key".into()), kind.into(), None)
                .unwrap(),
            write
        );
        assert!(
            owner
                .submit_write(id, Some("other".into()), kind.into(), None)
                .is_err()
        );
    }
    let current = owner.conversation(id).unwrap();
    let mut legacy = serde_json::to_value(&current.application_writes[0]).unwrap();
    legacy.as_object_mut().unwrap().remove("withdrawn");
    let restored: ApplicationWrite = serde_json::from_value(legacy).unwrap();
    assert!(!restored.withdrawn);
    assert!(!restored.placed);
    let roundtrip: ApplicationWrite =
        serde_json::from_value(serde_json::to_value(&current.application_writes[0]).unwrap())
            .unwrap();
    assert!(roundtrip.withdrawn && !roundtrip.placed);
}

#[test]
fn withdrawal_of_new_write_survives_stale_worker_placing_its_reset() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let reset = owner.reset(id, None).unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    let marker = stale.pending_resets.remove(0);
    place_reset(&mut stale, marker);
    let withdrawn = owner
        .submit_write(id, Some("withdrawn".into()), "app.note".into(), None)
        .unwrap();
    let kept = owner
        .submit_write(id, Some("kept".into()), "app.note".into(), None)
        .unwrap();
    assert_eq!(
        owner.withdraw_submission(id, withdrawn).unwrap(),
        WithdrawResult::Aborted
    );
    worker.save(&stale, Expected::Version(version)).unwrap();
    let state = owner.conversation(id).unwrap();
    assert!(state.resets.iter().any(|r| r.id == reset));
    let removed = state
        .application_writes
        .iter()
        .find(|w| w.id == withdrawn)
        .unwrap();
    let placed = state
        .application_writes
        .iter()
        .find(|w| w.id == kept)
        .unwrap();
    assert!(removed.withdrawn && !removed.placed);
    assert!(!placed.withdrawn && placed.placed);
}

fn atomic_failure_replacement_fixture() -> (tempfile::TempDir, Harness, Uuid, Uuid) {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    h.submit(id, None, "failed".into()).unwrap();
    let replacement = h.submit(id, None, "replacement".into()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    (dir, h, id, replacement)
}

#[test]
fn failed_run_replacement_is_placed_at_failure_commit() {
    let (_dir, mut h, id, replacement) = atomic_failure_replacement_fixture();
    assert_eq!(
        h.withdraw_submission(id, replacement).unwrap(),
        WithdrawResult::AlreadyPlaced
    );
}

#[test]
fn failed_submission_notification_and_replacement_start_commit_together() {
    use crate::task::{Checkpoint, Task, TaskOwner, TaskState};
    use crate::task_store::{Save, TaskStore};
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let destination = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: serde_json::json!(null),
        },
        3,
    )
    .unwrap();
    TaskStore::new(h.owner.store())
        .save(&[Save::Create(&destination)])
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    let first = h
        .submit_with_notification(
            id,
            None,
            "failed".into(),
            AdmissionOptions::default(),
            SubmissionNotify {
                task_id: destination.id(),
                key: "settled".into(),
            },
        )
        .unwrap();
    let replacement = h.submit(id, None, "replacement".into()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    let state = h.conversation(id).unwrap();
    assert_eq!(
        state
            .submissions
            .iter()
            .find(|s| s.id == replacement)
            .unwrap()
            .status,
        Status::Running
    );
    assert_eq!(state.run_failure.unwrap().inputs, vec![first]);
    let ts = TaskStore::new(h.owner.store());
    assert_eq!(
        ts.load(destination.id()).unwrap().unwrap().task.state(),
        &TaskState::Ready
    );
    let signal = ts
        .read_typed_signal(destination.id(), &submission_settled_signal(), "settled")
        .unwrap()
        .unwrap();
    assert_eq!(signal["id"], first.to_string());
    assert_eq!(signal["status"], "unanswered");
}

#[tokio::test]
async fn abort_after_failure_settlement_aborts_replacement_run() {
    let (_dir, mut h, id, replacement) = atomic_failure_replacement_fixture();
    h.request_abort(id).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    let failure = c.run_failure.unwrap();
    assert_eq!(failure.reason, "aborted");
    assert_eq!(failure.inputs, vec![replacement]);
}

#[test]
fn later_steer_does_not_join_initial_replacement_inputs() {
    let (_dir, mut h, id, replacement) = atomic_failure_replacement_fixture();
    let steer = h
        .submit_with_mode(id, None, "later steer".into(), InputMode::Steer)
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == replacement)
            .unwrap()
            .status,
        Status::Running
    );
    assert_eq!(
        c.submissions.iter().find(|s| s.id == steer).unwrap().status,
        Status::Queued
    );
}

#[tokio::test]
async fn failed_run_with_two_block_resets_preserves_order_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let queued = h.submit(id, None, "queued".into()).unwrap();
    let first = vec![serde_json::json!({"type":"text", "text":"first"})];
    let second = vec![serde_json::json!({"type":"text", "text":"second"})];
    let (r1, ids1) = h
        .reset_with_blocks(id, Some("one".into()), vec![first.clone()])
        .unwrap();
    let (r2, ids2) = h
        .reset_with_blocks(id, Some("two".into()), vec![second.clone()])
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    assert_eq!(
        h.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|s| s.id == queued)
            .unwrap()
            .status,
        Status::Queued
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    // The test model has no block adapter; both resets should be committed
    // before dispatch rejects that unsupported configuration.
    assert!(
        h.resume_conversation(id, &CancellationToken::new())
            .await
            .is_err()
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(
        c.resets.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![r1, r2]
    );
    assert_eq!(c.content_blocks[&1].message_id, ids2[0]);
    assert_eq!(c.content_blocks[&1].blocks, second);
    let old = h.fork_by_entry_id(id, ids1[0]).unwrap();
    assert_eq!(
        h.conversation(old).unwrap().content_blocks[&1].blocks,
        first
    );
}

#[test]
fn atomic_failure_boundary_respects_per_mode_queue_limits() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    h.set_queue_modes(
        id,
        QueueModes {
            steering_mode: QueueMode::OneAtATime,
            follow_up_mode: QueueMode::OneAtATime,
        },
    )
    .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let steer1 = h
        .submit_with_mode(id, None, "steer1".into(), InputMode::Steer)
        .unwrap();
    let steer2 = h
        .submit_with_mode(id, None, "steer2".into(), InputMode::Steer)
        .unwrap();
    let follow1 = h.submit(id, None, "follow1".into()).unwrap();
    let follow2 = h.submit(id, None, "follow2".into()).unwrap();
    let (mut state, version) = h.load(id).unwrap();
    finish_failure(&mut state, "failure".into(), FailureCause::ModelError);
    h.save(&state, Expected::Version(version)).unwrap();
    let c = h.conversation(id).unwrap();
    for (sid, status) in [
        (steer1, Status::Running),
        (steer2, Status::Queued),
        (follow1, Status::Running),
        (follow2, Status::Queued),
    ] {
        assert_eq!(
            c.submissions.iter().find(|s| s.id == sid).unwrap().status,
            status
        );
    }
}

#[test]
fn atomic_failure_boundary_retries_with_latest_inbox_and_modes() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = owner
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    owner
        .set_after_failed_run(id, AfterFailedRun::Continue)
        .unwrap();
    owner.submit(id, None, "active".into()).unwrap();
    let first = owner.submit(id, None, "first".into()).unwrap();
    let mut worker = owner.worker();
    let (mut stale, version) = worker.load(id).unwrap();
    finish_failure(&mut stale, "failure".into(), FailureCause::ModelError);
    let second = owner.submit(id, None, "second".into()).unwrap();
    owner
        .set_queue_modes(
            id,
            QueueModes {
                steering_mode: QueueMode::All,
                follow_up_mode: QueueMode::All,
            },
        )
        .unwrap();
    worker.save(&stale, Expected::Version(version)).unwrap();
    let c = owner.conversation(id).unwrap();
    for sid in [first, second] {
        assert_eq!(
            c.submissions.iter().find(|s| s.id == sid).unwrap().status,
            Status::Running
        );
    }
    assert_eq!(c.run_failure.unwrap().reason, "model_error");
}

#[test]
fn bounded_tool_blocks_preserve_nontext_order_and_bound_combined_text() {
    use crate::output::{OutputLimits, Retain};
    let mut blocks = vec![
        serde_json::json!({"type":"text", "text":"abc"}),
        serde_json::json!({"type":"image", "data":"image", "mimeType":"image/png"}),
        serde_json::json!({"type":"text", "text":"def"}),
    ];
    let diagnostic = bound_tool_output(
        &mut blocks,
        OutputLimits {
            max_bytes: 4,
            max_lines: 10,
            retain: Retain::Tail,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        blocks,
        vec![
            serde_json::json!({"type":"image", "data":"image", "mimeType":"image/png"}),
            serde_json::json!({"type":"text", "text":"cdef"})
        ]
    );
    assert_eq!(
        diagnostic.message,
        "Output truncated to its end: 0 lines, 2 bytes dropped"
    );
    // Upstream pi 04fd0897 harness/tool.ts boundContent joins text and puts
    // the retained head/tail in the first/last text block respectively.
    let mut head = vec![
        serde_json::json!({"type":"text", "text":"abc"}),
        serde_json::json!({"type":"image", "data":"image", "mimeType":"image/png"}),
        serde_json::json!({"type":"text", "text":"def"}),
    ];
    bound_tool_output(
        &mut head,
        OutputLimits {
            max_bytes: 4,
            max_lines: 10,
            retain: Retain::Head,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        head,
        vec![
            serde_json::json!({"type":"text", "text":"abcd"}),
            serde_json::json!({"type":"image", "data":"image", "mimeType":"image/png"})
        ]
    );
}

#[tokio::test]
async fn legacy_finished_abort_with_hooks_redacts_published_metadata_and_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(id).unwrap();
    let operation = Uuid::new_v4();
    let calls = vec![ToolCall {
        id: "call".into(),
        name: "tool".into(),
        arguments: "{}".into(),
    }];
    record_tool_result(
        &mut state,
        &calls,
        0,
        operation,
        &Outcome::Failed("private reason".into()),
        vec![],
    )
    .unwrap();
    state.extensions = vec!["selected".into()];
    state.phase = Phase::ToolFinished {
        turns: 0,
        calls,
        index: 0,
        operation_id: operation,
        arguments: serde_json::json!({}),
        content: "private output".into(),
    };
    state.abort_requested = true;
    h.owner
        .store()
        .commit(
            &[Check {
                key: Harness::key(id),
                expected: Expected::Version(version),
            }],
            &[Mutation::Put {
                key: Harness::key(id),
                value: serde_json::to_vec(&state).unwrap(),
            }],
        )
        .unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let (state, version) = h.load(id).unwrap();
    assert!(state.pending_tool_result.is_none());
    assert_eq!(state.tool_results.len(), 1);
    h.settle_abort(state, version, &CancellationToken::new(), None)
        .await
        .unwrap();
    let result = h.conversation(id).unwrap();
    assert!(!format!("{result:?}").contains("private"));
    assert!(result.messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content.contains("tool result unavailable after abort before hooks") && !content.contains("private"))));
    drop(h);
    struct Capture(std::sync::Arc<std::sync::Mutex<Vec<ModelRequest>>>);
    #[async_trait::async_trait]
    impl Model for Capture {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream, pi_rs_core::Error> {
            self.0.lock().unwrap().push(request);
            Ok(stream::iter(vec![Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            })])
            .boxed())
        }
    }
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut opts = options();
    opts.model = std::sync::Arc::new(Capture(requests.clone()));
    let mut h = Harness::open_paused(&path, opts).unwrap();
    let result = h.conversation(id).unwrap();
    assert!(!format!("{result:?}").contains("private"));
    assert!(result.messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content.contains("tool result unavailable after abort before hooks"))));
    h.select_extensions(id, vec![]).unwrap();
    h.submit_and_run(id, None, "follow up".into(), &CancellationToken::new())
        .await
        .unwrap();
    let requests = requests.lock().unwrap();
    assert!(requests.iter().flat_map(|request| &request.messages).any(|message| matches!(message, Message::Tool { content, .. } if content.contains("tool result unavailable after abort before hooks"))));
    assert!(!format!("{requests:?}").contains("private"));
}

#[test]
fn host_only_redaction_notice_does_not_hide_explicit_identical_diagnostic() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, _) = h.load(id).unwrap();
    let calls = vec![ToolCall {
        id: "call".into(),
        name: "tool".into(),
        arguments: "{}".into(),
    }];
    let explicit = ToolDiagnostic {
        severity: DiagnosticSeverity::Info,
        code: Some("output_redacted".into()),
        message: "tool metadata withheld after output replacement".into(),
    };
    record_tool_result(
        &mut state,
        &calls,
        0,
        Uuid::new_v4(),
        &Outcome::Succeeded("ok".into()),
        vec![explicit],
    )
    .unwrap();
    let metadata = &mut state.tool_results[0];
    assert!(
        render_metadata_diagnostics(metadata, &[])
            .unwrap()
            .contains("tool metadata withheld")
    );
    redact_tool_metadata(
        metadata,
        "output_redacted",
        "tool metadata withheld after output replacement",
    );
    assert!(render_metadata_diagnostics(metadata, &[]).is_none());
    assert_eq!(
        metadata.diagnostics[0].code.as_deref(),
        Some("output_redacted")
    );
}

#[test]
fn keep_abort_cascade_retries_concurrent_admission_and_recovers() {
    use crate::ownership_edge::{Edge, EdgeStore, Mode};
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_store::{Save, TaskStore};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let root = h.create_conversation(config.clone()).unwrap();
    let child = h.create_conversation(config).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(root),
        Checkpoint {
            phase: "start".into(),
            data: serde_json::Value::Null,
        },
        4,
    )
    .unwrap();
    let store = h.subagent_store().unwrap();
    TaskStore::new(store).save(&[Save::Create(&task)]).unwrap();
    let edge = Edge {
        task: task.id(),
        task_owner: TaskOwner::Conversation(root),
        child,
        mode: Mode::Foreground,
    };
    let batch = EdgeStore::new(store).prepare_create(&edge).unwrap();
    store.commit(&batch.checks, &batch.mutations).unwrap();
    h.submit(child, None, "active".into()).unwrap();
    let ordinary = h.submit(child, None, "ordinary".into()).unwrap();
    let mut writer = h.worker();
    let mut kept = None;
    let mut attempts = 0;
    h.abort_owned_graph_impl_with(Some(root), None, None, false, || {
        attempts += 1;
        if attempts == 1 {
            kept = Some(
                writer
                    .submit_with_options(
                        child,
                        Some("kept".into()),
                        "kept".into(),
                        AdmissionOptions {
                            on_abort: OnAbort::Keep,
                            ..Default::default()
                        },
                    )
                    .unwrap(),
            );
        }
    })
    .unwrap();
    assert!(attempts >= 2);
    let kept = kept.unwrap();
    drop(writer);
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let state = h.conversation(child).unwrap();
    assert!(state.abort_requested);
    assert_eq!(
        state
            .submissions
            .iter()
            .find(|s| s.id == kept)
            .unwrap()
            .status,
        Status::Queued
    );
    assert_eq!(
        state
            .submissions
            .iter()
            .find(|s| s.id == kept)
            .unwrap()
            .on_abort,
        OnAbort::Keep
    );
    assert_eq!(
        state
            .submissions
            .iter()
            .find(|s| s.id == ordinary)
            .unwrap()
            .status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
}

#[tokio::test]
async fn abort_queue_boundary_survives_reopen_and_cleanup_conflicts() {
    for later_policy in [None, Some(OnAbort::Withdraw), Some(OnAbort::Keep)] {
        for retry in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let mut h = Harness::open_paused(&path, options()).unwrap();
            let id = h
                .create_conversation(Config {
                    model: "test".into(),
                    system_prompt: String::new(),
                    max_output_tokens: 10,
                })
                .unwrap();
            h.submit(id, None, "active".into()).unwrap();
            let before = h
                .submit_with_options(
                    id,
                    None,
                    "before".into(),
                    AdmissionOptions {
                        on_abort: OnAbort::Keep,
                        ..Default::default()
                    },
                )
                .unwrap();
            h.request_abort(id).unwrap();
            drop(h);
            let h = Harness::open_paused(&path, options()).unwrap();
            let mut writer = h.worker();
            let mut cleanup_worker = h.worker();
            let (mut cleanup, version) = cleanup_worker.load(id).unwrap();
            cleanup.abort_requested = false;
            finish_abort(&mut cleanup);
            let later = if retry {
                // A settings-only update forces the merge even when there is no new input.
                writer
                    .set_after_failed_run(id, AfterFailedRun::Withdraw)
                    .unwrap();
                later_policy.map(|policy| {
                    writer
                        .submit_with_options(
                            id,
                            None,
                            "later".into(),
                            AdmissionOptions {
                                on_abort: policy,
                                ..Default::default()
                            },
                        )
                        .unwrap()
                })
            } else {
                let later = later_policy.map(|policy| {
                    writer
                        .submit_with_options(
                            id,
                            None,
                            "later".into(),
                            AdmissionOptions {
                                on_abort: policy,
                                ..Default::default()
                            },
                        )
                        .unwrap()
                });
                if later.is_some() {
                    let (mut current, _) = cleanup_worker.load(id).unwrap();
                    current.abort_requested = false;
                    finish_abort(&mut current);
                    cleanup = current;
                }
                later
            };
            let version = if retry {
                version
            } else {
                cleanup_worker.load(id).unwrap().1
            };
            cleanup_worker
                .save(&cleanup, Expected::Version(version))
                .unwrap();
            drop(writer);
            drop(cleanup_worker);
            drop(h);
            let mut h = Harness::open_paused(&path, options()).unwrap();
            let c = h.conversation(id).unwrap();
            assert_eq!(
                c.submissions
                    .iter()
                    .find(|s| s.id == before)
                    .unwrap()
                    .status,
                Status::Queued
            );
            assert_eq!(
                matches!(c.phase, Phase::Idle),
                later.is_some(),
                "policy={later_policy:?} retry={retry}"
            );
            h.resume_conversation(id, &CancellationToken::new())
                .await
                .unwrap();
            let c = h.conversation(id).unwrap();
            if let Some(later) = later {
                assert!(matches!(
                    c.submissions
                        .iter()
                        .find(|s| s.id == before)
                        .unwrap()
                        .status,
                    Status::Done { .. }
                ));
                assert!(matches!(
                    c.submissions.iter().find(|s| s.id == later).unwrap().status,
                    Status::Done { .. }
                ));
            } else {
                assert_eq!(
                    c.submissions
                        .iter()
                        .find(|s| s.id == before)
                        .unwrap()
                        .status,
                    Status::Queued
                );
            }
        }
    }
}

#[tokio::test]
async fn repeated_abort_moves_post_mark_keep_into_retained_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    h.request_abort(id).unwrap();
    let kept = h
        .submit_with_options(
            id,
            None,
            "keep".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
        )
        .unwrap();
    let withdrawn = h.submit(id, None, "withdraw".into()).unwrap();
    h.request_abort(id).unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(
        c.submissions.iter().find(|s| s.id == kept).unwrap().status,
        Status::Queued
    );
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == withdrawn)
            .unwrap()
            .status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
}

#[tokio::test]
async fn abort_cleanup_conflict_with_withdrawal_keeps_other_retained_input_parked() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let keep = AdmissionOptions {
        on_abort: OnAbort::Keep,
        ..Default::default()
    };
    let retained = h
        .submit_with_options(id, None, "retained".into(), keep)
        .unwrap();
    let withdraw = h
        .submit_with_options(id, None, "withdraw".into(), keep)
        .unwrap();
    h.request_abort(id).unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let mut cleanup_worker = h.worker();
    let (mut cleanup, version) = cleanup_worker.load(id).unwrap();
    cleanup.abort_requested = false;
    finish_abort(&mut cleanup);
    let mut writer = h.worker();
    assert!(matches!(
        writer.withdraw_submission(id, withdraw).unwrap(),
        WithdrawResult::Aborted
    ));
    cleanup_worker
        .save(&cleanup, Expected::Version(version))
        .unwrap();
    drop(writer);
    drop(cleanup_worker);
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert!(matches!(c.phase, Phase::FailedIdle));
    assert!(
        c.is_working(),
        "owned failure must still cascade to queued work"
    );
    assert!(
        !c.is_idle_wait_busy(),
        "parked input does not prevent an idle wait"
    );
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == retained)
            .unwrap()
            .status,
        Status::Queued
    );
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == withdraw)
            .unwrap()
            .status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
}

#[tokio::test]
async fn abort_idle_post_mark_inputs_wait_for_cleanup() {
    for policy in [OnAbort::Withdraw, OnAbort::Keep] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        h.request_abort(id).unwrap();
        let later = h
            .submit_with_options(
                id,
                None,
                "later".into(),
                AdmissionOptions {
                    on_abort: policy,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            h.conversation(id).unwrap().submissions[0].status,
            Status::Queued
        );
        drop(h);
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.resume_conversation(id, &CancellationToken::new())
            .await
            .unwrap();
        assert!(matches!(
            h.conversation(id)
                .unwrap()
                .submissions
                .iter()
                .find(|s| s.id == later)
                .unwrap()
                .status,
            Status::Done { .. }
        ));
    }
}

#[tokio::test]
async fn abort_cleanup_conflict_withdraws_only_post_mark_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let retained = h
        .submit_with_options(
            id,
            None,
            "retained".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
        )
        .unwrap();
    h.request_abort(id).unwrap();
    let later = h.submit(id, None, "later".into()).unwrap();
    let mut cleanup_worker = h.worker();
    let (mut cleanup, version) = cleanup_worker.load(id).unwrap();
    cleanup.abort_requested = false;
    finish_abort(&mut cleanup);
    assert!(matches!(cleanup.phase, Phase::Idle));
    let mut writer = h.worker();
    assert!(matches!(
        writer.withdraw_submission(id, later).unwrap(),
        WithdrawResult::Aborted
    ));
    cleanup_worker
        .save(&cleanup, Expected::Version(version))
        .unwrap();
    drop(writer);
    drop(cleanup_worker);
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert!(matches!(c.phase, Phase::FailedIdle));
    assert_eq!(
        c.submissions
            .iter()
            .find(|s| s.id == retained)
            .unwrap()
            .status,
        Status::Queued
    );
}

#[tokio::test]
async fn publication_defers_completed_hook_without_replay() {
    use crate::extension::{
        Context, Extension, GenerationDecision, GenerationEvent, Hook, HookTask,
    };
    use crate::ownership_edge::{Edge, EdgeStore, Mode};
    use crate::task::{Checkpoint, Task, TaskOwner};
    use crate::task_scheduler::{Handler, Registry, Step};
    use crate::task_store::{Save, TaskStore};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct YieldHook(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Hook for YieldHook {
        async fn generation(
            &self,
            event: GenerationEvent,
            _: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<GenerationDecision, String> {
            if event == GenerationEvent::OnYield {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(GenerationDecision::Tasks(vec![HookTask {
                    name: "job".into(),
                    input: serde_json::Value::Null,
                }]))
            } else {
                Ok(GenerationDecision::Pass)
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let config = Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let root = h.create_conversation(config.clone()).unwrap();
    let child_conversation = h.create_conversation(config).unwrap();
    let owner = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(root),
        Checkpoint {
            phase: "initial".into(),
            data: serde_json::Value::Null,
        },
        3,
    )
    .unwrap();
    let store = h.owner.store();
    TaskStore::new(store).save(&[Save::Create(&owner)]).unwrap();
    let edge = EdgeStore::new(store)
        .prepare_create(&Edge {
            task: owner.id(),
            task_owner: owner.owner().clone(),
            child: child_conversation,
            mode: Mode::Foreground,
        })
        .unwrap();
    store.commit(&edge.checks, &edge.mutations).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let handler: Arc<dyn Handler> = Arc::new(|_: &Task| Ok(Step::Succeed(serde_json::Value::Null)));
    h.install_extension(Extension {
        name: "deferred".into(),
        hooks: vec![Arc::new(YieldHook(count.clone()))],
        tasks: vec![("job".into(), handler.clone())],
        ..Default::default()
    })
    .unwrap();
    let mut registry = Registry::default();
    registry.register_shared("job", true, handler);
    let driver = h.start_tasks(registry).unwrap();
    h.select_extensions(child_conversation, vec!["deferred".into()])
        .unwrap();
    h.submit(child_conversation, None, "hello".into()).unwrap();
    let publication = driver.test_failure_publication();
    publication.test_set_published(owner.id(), true);
    let mut worker = h.worker();
    let running = tokio::spawn(async move {
        worker
            .resume_conversation(child_conversation, &CancellationToken::new())
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while count.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(!running.is_finished());
    assert!(
        TaskStore::new(h.owner.store())
            .list()
            .unwrap()
            .iter()
            .all(|item| item.task.kind() != Some("job"))
    );
    publication.test_set_published(owner.id(), false);
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(
        TaskStore::new(h.owner.store())
            .list()
            .unwrap()
            .iter()
            .filter(|item| item.task.kind() == Some("job"))
            .count(),
        1
    );
    driver.shutdown().unwrap();
}

#[test]
fn historical_fork_rejects_anchor_rewritten_in_another_commit() {
    for mode in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let id = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 10,
            })
            .unwrap();
        let occurrence = h
            .append_user_blocks(id, vec![serde_json::json!({"type":"text", "text":"cut"})])
            .unwrap();
        let cursor = h
            .history(
                id,
                crate::observer::Cursor(0),
                std::num::NonZeroUsize::new(100).unwrap(),
            )
            .unwrap()
            .records
            .last()
            .unwrap()
            .cursor;
        h.fork_by_entry_id(id, occurrence).unwrap();
        let mut observer = b"durable/observer/".to_vec();
        observer.extend_from_slice(id.as_bytes());
        observer.extend_from_slice(b"/r");
        observer.extend_from_slice(&cursor.0.to_be_bytes());
        let fork = format!("runtime/fork/{id}/{:020}", cursor.0).into_bytes();
        let keys = match mode {
            0 => vec![observer],
            1 => vec![fork],
            _ => vec![observer, fork],
        };
        let changes: Vec<_> = keys
            .into_iter()
            .map(|key| {
                let value = h.owner.store().get(&key).unwrap().unwrap().value;
                Mutation::Put { key, value }
            })
            .collect();
        h.owner.store().commit(&[], &changes).unwrap();
        assert!(h.fork_by_entry_id(id, occurrence).is_err());
    }
}

#[test]
fn anchored_reset_derivation_replays_committed_prefix_and_rejects_tampering() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    let address = crate::document::Address {
        scope: id.to_string(),
        name: "proof-doc".into(),
        key: "".into(),
    };
    let mut document = crate::document::Transaction::new();
    document
        .put(
            &address,
            Expected::Missing,
            serde_json::json!({"version":1}).as_object().unwrap(),
        )
        .unwrap();
    document.commit(h.owner.store()).unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let blocks1 = vec![serde_json::json!({"type":"text","text":"first"})];
    let blocks2 = vec![serde_json::json!({"type":"text","text":"second"})];
    let (r1, first_ids) = h
        .reset_with_blocks(id, Some("one".into()), vec![blocks1.clone()])
        .unwrap();
    let w1 = h
        .submit_write(id, None, "first.write".into(), None)
        .unwrap();
    let (r2, second_ids) = h
        .reset_with_blocks(id, Some("two".into()), vec![blocks2.clone()])
        .unwrap();
    let w2 = h
        .submit_write(id, None, "second.write".into(), None)
        .unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let (before, version) = h.load(id).unwrap();
    let steps = [
        ResetDerivationStep {
            reset_id: r1,
            context_generation: Uuid::new_v4(),
            write_limit: usize::MAX,
        },
        ResetDerivationStep {
            reset_id: r2,
            context_generation: Uuid::new_v4(),
            write_limit: usize::MAX,
        },
    ];
    let cuts = h.derive_anchored_reset_states(id, version, &steps).unwrap();
    assert_eq!(cuts.len(), 2);
    assert_eq!(
        cuts[0].resets.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![r1]
    );
    assert_eq!(
        cuts[0]
            .pending_resets
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![r2]
    );
    assert_eq!(cuts[0].content_blocks[&1].message_id, first_ids[0]);
    assert_eq!(cuts[0].content_blocks[&1].blocks, blocks1);
    assert!(
        cuts[0]
            .application_writes
            .iter()
            .find(|w| w.id == w1)
            .unwrap()
            .placed
    );
    assert!(
        !cuts[0]
            .application_writes
            .iter()
            .find(|w| w.id == w2)
            .unwrap()
            .placed
    );
    assert_eq!(
        cuts[1].resets.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![r1, r2]
    );
    assert!(cuts[1].pending_resets.is_empty());
    assert_eq!(cuts[1].content_blocks[&1].message_id, second_ids[0]);
    assert_eq!(cuts[1].content_blocks[&1].blocks, blocks2);
    assert!(
        cuts[1]
            .application_writes
            .iter()
            .find(|w| w.id == w2)
            .unwrap()
            .placed
    );
    assert_eq!(h.conversation(id).unwrap().resets, before.resets);
    assert!(
        h.derive_anchored_reset_states(id, version, &[steps[1], steps[0]])
            .is_err()
    );
    assert!(
        h.derive_anchored_reset_states(
            id,
            version,
            &[
                steps[0],
                ResetDerivationStep {
                    context_generation: steps[0].context_generation,
                    ..steps[1]
                }
            ]
        )
        .is_err()
    );
    assert!(
        h.derive_anchored_reset_states(id, version + 1, &steps)
            .is_err()
    );
    let head = h
        .history(
            id,
            crate::observer::Cursor(0),
            std::num::NonZeroUsize::new(100).unwrap(),
        )
        .unwrap()
        .records
        .last()
        .unwrap()
        .cursor;
    let key = format!("runtime/fork/{id}/{:020}", head.0).into_bytes();
    let fork = h.fork_at(id, head).unwrap();
    assert_eq!(h.conversation(fork).unwrap().messages, before.messages);
    let revision = h.owner.store().document_cut(&key).unwrap().unwrap();
    let document_version = h.document(&address).unwrap().unwrap().version;
    let mut document = crate::document::Transaction::new();
    document
        .put(
            &address,
            Expected::Version(document_version),
            serde_json::json!({"version":2}).as_object().unwrap(),
        )
        .unwrap();
    document.commit(h.owner.store()).unwrap();
    h.submit(id, None, "later".into()).unwrap();
    assert_eq!(
        h.document_at_cut(id, head, &address)
            .unwrap()
            .unwrap()
            .value["version"],
        1
    );
    let (historical, cut_revision) = h.authenticated_reset_baseline(id, head.0).unwrap();
    assert_eq!(cut_revision, revision);
    assert_eq!(
        serde_json::to_value(&historical).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
    assert_eq!(historical.messages, before.messages);
    assert_eq!(historical.content_blocks, before.content_blocks);
    assert_eq!(
        derive_ordered_reset_states(&historical, &steps).unwrap()[1].content_blocks[&1].message_id,
        second_ids[0]
    );
    let entry = h.owner.store().get(&key).unwrap().unwrap();
    h.owner
        .store()
        .commit(
            &[],
            &[Mutation::Put {
                key,
                value: entry.value,
            }],
        )
        .unwrap();
    assert!(h.authenticated_reset_baseline(id, head.0).is_err());
}

#[cfg(unix)]
#[test]
fn reset_baseline_kill_child() {
    use std::io::Write;
    let Ok(path) = std::env::var("PI_RESET_BASELINE_KILL_DB") else {
        return;
    };
    let mut h = Harness::open_paused(path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let (reset, ids) = h
        .reset_with_blocks(
            id,
            Some("handoff".into()),
            vec![vec![serde_json::json!({"type":"text","text":"saved"})]],
        )
        .unwrap();
    let head = h
        .history(
            id,
            crate::observer::Cursor(0),
            std::num::NonZeroUsize::new(100).unwrap(),
        )
        .unwrap()
        .records
        .last()
        .unwrap()
        .cursor;
    println!(
        "RESET_BASELINE_COMMITTED {id} {} {reset} {}",
        head.0, ids[0]
    );
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn authenticated_reset_baseline_survives_process_kill_and_reopen() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::runtime_cas_tests::reset_baseline_kill_child",
            "--nocapture",
        ])
        .env("PI_RESET_BASELINE_KILL_DB", &path)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some((_, rest)) = line.split_once("RESET_BASELINE_COMMITTED ") {
                let _ = tx.send(rest.to_string());
                break;
            }
        }
    });
    let marker = rx.recv_timeout(Duration::from_secs(20));
    child.kill().unwrap();
    child.wait().unwrap();
    let marker = marker.expect("child did not commit baseline");
    let mut fields = marker.split_whitespace();
    let id = Uuid::parse_str(fields.next().unwrap()).unwrap();
    let head: u64 = fields.next().unwrap().parse().unwrap();
    let reset = Uuid::parse_str(fields.next().unwrap()).unwrap();
    let occurrence = Uuid::parse_str(fields.next().unwrap()).unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    let (baseline, _) = h.authenticated_reset_baseline(id, head).unwrap();
    assert_eq!(baseline.pending_resets[0].id, reset);
    assert_eq!(
        baseline.pending_reset_blocks[&reset][0].message_id,
        occurrence
    );
    let steps = [ResetDerivationStep {
        reset_id: reset,
        context_generation: Uuid::new_v4(),
        write_limit: usize::MAX,
    }];
    let cuts = derive_ordered_reset_states(&baseline, &steps).unwrap();
    assert_eq!(cuts[0].content_blocks[&1].message_id, occurrence);
}

#[test]
fn reset_baseline_digest_rejects_forged_same_commit_anchor() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    h.reset_with_blocks(
        id,
        None,
        vec![vec![serde_json::json!({"type":"text", "text":"one"})]],
    )
    .unwrap();
    let head = h
        .history(
            id,
            crate::observer::Cursor(0),
            std::num::NonZeroUsize::new(100).unwrap(),
        )
        .unwrap()
        .records
        .last()
        .unwrap()
        .cursor;
    h.authenticated_reset_baseline(id, head.0).unwrap();
    let root = Harness::key(id);
    let fork = format!("runtime/fork/{id}/{:020}", head.0).into_bytes();
    let mut event = b"durable/observer/".to_vec();
    event.extend_from_slice(id.as_bytes());
    event.extend_from_slice(b"/r");
    event.extend_from_slice(&head.0.to_be_bytes());
    let root_value = h.owner.store().get(&root).unwrap().unwrap().value;
    let fork_value = h.owner.store().get(&fork).unwrap().unwrap().value;
    let mut event_value: serde_json::Value =
        serde_json::from_slice(&h.owner.store().get(&event).unwrap().unwrap().value).unwrap();
    event_value["_reset_baseline_sha256"] = serde_json::json!("forged");
    h.owner
        .store()
        .commit(
            &[],
            &[
                Mutation::Put {
                    key: root,
                    value: root_value,
                },
                Mutation::Put {
                    key: fork,
                    value: fork_value,
                },
                Mutation::Put {
                    key: event,
                    value: serde_json::to_vec(&event_value).unwrap(),
                },
            ],
        )
        .unwrap();
    h.authenticate_fork_anchor(id, head.0).unwrap();
    assert!(h.authenticated_reset_baseline(id, head.0).is_err());
}

#[test]
fn legacy_undigested_baseline_is_only_usable_at_current_root() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 10,
        })
        .unwrap();
    h.submit(id, None, "active".into()).unwrap();
    let (reset, _) = h
        .reset_with_blocks(
            id,
            None,
            vec![vec![serde_json::json!({"type":"text", "text":"one"})]],
        )
        .unwrap();
    let head = h
        .history(
            id,
            crate::observer::Cursor(0),
            std::num::NonZeroUsize::new(100).unwrap(),
        )
        .unwrap()
        .records
        .last()
        .unwrap()
        .cursor;
    let root = Harness::key(id);
    let fork = format!("runtime/fork/{id}/{:020}", head.0).into_bytes();
    let mut event = b"durable/observer/".to_vec();
    event.extend_from_slice(id.as_bytes());
    event.extend_from_slice(b"/r");
    event.extend_from_slice(&head.0.to_be_bytes());
    let root_value = h.owner.store().get(&root).unwrap().unwrap().value;
    let fork_value = h.owner.store().get(&fork).unwrap().unwrap().value;
    let mut event_value: serde_json::Value =
        serde_json::from_slice(&h.owner.store().get(&event).unwrap().unwrap().value).unwrap();
    event_value
        .as_object_mut()
        .unwrap()
        .remove("_reset_baseline_sha256");
    h.owner
        .store()
        .commit(
            &[],
            &[
                Mutation::Put {
                    key: root,
                    value: root_value,
                },
                Mutation::Put {
                    key: fork,
                    value: fork_value,
                },
                Mutation::Put {
                    key: event,
                    value: serde_json::to_vec(&event_value).unwrap(),
                },
            ],
        )
        .unwrap();
    let (_, version) = h.load(id).unwrap();
    let steps = [ResetDerivationStep {
        reset_id: reset,
        context_generation: Uuid::new_v4(),
        write_limit: usize::MAX,
    }];
    assert_eq!(
        h.derive_anchored_reset_states(id, version, &steps)
            .unwrap()
            .len(),
        1
    );
    assert!(h.authenticated_reset_baseline(id, head.0).is_err());
}

#[test]
fn fork_session_membership_inherits_all_local_paths_and_unscoped_remains_unscoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let config = || Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 10,
    };
    let parent = h.create_conversation(config()).unwrap();
    let unscoped = h.create_conversation(config()).unwrap();
    let store = h.owner.store();
    let membership = crate::session_membership::SessionMembership::new(store);
    let session = membership.create().unwrap();
    membership.enroll(session, parent).unwrap();
    let plain = h.fork(unscoped).unwrap();
    assert!(
        crate::session_membership::SessionMembership::new(h.owner.store())
            .authorize_pair(session, parent, plain)
            .is_err()
    );
    let (mut state, version) = h.load(parent).unwrap();
    state.messages.push(Message::User {
        content: "hello".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let page = h
        .view_positioned(parent, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap();
    let id = page.entries[0].history.as_ref().unwrap().id;
    let position = page.entries[0].position.clone();
    let notified = h
        .submit_write_with_notification(
            parent,
            None,
            "app.notified".into(),
            None,
            SubmissionNotify {
                task_id: Uuid::new_v4(),
                key: "receipt".into(),
            },
        )
        .unwrap();
    assert!(
        h.conversation(parent)
            .unwrap()
            .submission_notification(notified)
            .is_some()
    );
    let display = h
        .submit_write(parent, None, "app.note".into(), None)
        .unwrap();
    let at = crate::observer::Observer::new(h.owner.store(), parent)
        .head()
        .unwrap();
    let children = [
        h.fork(parent).unwrap(),
        h.fork_at(parent, at).unwrap(),
        h.fork_at_position(parent, position).unwrap(),
        h.fork_by_entry_id(parent, id).unwrap(),
        h.fork_by_display_entry_id(parent, display).unwrap(),
    ];
    for child in children {
        crate::session_membership::SessionMembership::new(h.owner.store())
            .authorize_pair(session, parent, child)
            .unwrap()
            .commit(&[], &[])
            .unwrap();
        assert!(
            h.conversation(child)
                .unwrap()
                .submission_notification(notified)
                .is_none()
        );
    }
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    for child in children {
        crate::session_membership::SessionMembership::new(h.owner.store())
            .authorize_pair(session, parent, child)
            .unwrap()
            .commit(&[], &[])
            .unwrap();
    }
}

#[test]
fn inherited_occurrence_fork_uses_callers_membership_not_history_origin() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let origin = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = h.load(origin).unwrap();
    state.messages.push(Message::User {
        content: "origin".into(),
    });
    h.save(&state, Expected::Version(version)).unwrap();
    let id = h
        .view_positioned(origin, std::num::NonZeroUsize::new(10).unwrap())
        .unwrap()
        .entries[0]
        .history
        .as_ref()
        .unwrap()
        .id;
    let parent = h.fork(origin).unwrap();
    let membership = crate::session_membership::SessionMembership::new(h.owner.store());
    let session = membership.create().unwrap();
    membership.enroll(session, parent).unwrap();
    let child = h.fork_by_entry_id(parent, id).unwrap();
    let membership = crate::session_membership::SessionMembership::new(h.owner.store());
    membership
        .authorize_pair(session, parent, child)
        .unwrap()
        .commit(&[], &[])
        .unwrap();
    assert!(membership.authorize_pair(session, origin, child).is_err());
}

#[test]
fn fork_membership_fences_revoke_reenroll_abort_and_unscoped_aba() {
    for mode in ["reenroll", "abort", "unscoped-aba"] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let parent = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let member = crate::session_membership::SessionMembership::new(h.owner.store());
        let session = member.create().unwrap();
        if mode != "unscoped-aba" {
            member.enroll(session, parent).unwrap();
        }
        let before = h
            .owner
            .store()
            .list(b"runtime/conversation/")
            .unwrap()
            .len();
        let owner = h.owner.clone();
        RESET_PROOF_BEFORE_SAVE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let member = crate::session_membership::SessionMembership::new(owner.store());
                match mode {
                    "reenroll" => {
                        member.revoke(session, parent).unwrap();
                        member.enroll(session, parent).unwrap();
                    }
                    "unscoped-aba" => {
                        member.enroll(session, parent).unwrap();
                        member.revoke(session, parent).unwrap();
                    }
                    "abort" => {
                        let key = Harness::key(parent);
                        let old = owner.store().get(&key).unwrap().unwrap();
                        let mut value: serde_json::Value =
                            serde_json::from_slice(&old.value).unwrap();
                        value["abort_requested"] = true.into();
                        owner
                            .store()
                            .commit(
                                &[Check {
                                    key: key.clone(),
                                    expected: Expected::Version(old.version),
                                }],
                                &[Mutation::Put {
                                    key,
                                    value: serde_json::to_vec(&value).unwrap(),
                                }],
                            )
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
            }))
        });
        assert!(
            matches!(
                h.fork(parent),
                Err(Error::Storage(durable_store::Error::Conflict { .. }))
            ),
            "{mode}"
        );
        assert_eq!(
            h.owner
                .store()
                .list(b"runtime/conversation/")
                .unwrap()
                .len(),
            before
        );
    }
}

#[cfg(unix)]
#[test]
fn fork_membership_kill_worker() {
    use std::io::Write;
    let Ok(path) = std::env::var("PI_FORK_MEMBERSHIP_DB") else {
        return;
    };
    let parent: Uuid = std::env::var("PI_FORK_MEMBERSHIP_PARENT")
        .unwrap()
        .parse()
        .unwrap();
    let before = std::env::var("PI_FORK_MEMBERSHIP_BEFORE").unwrap() == "1";
    let mut h = Harness::open_paused(path, options()).unwrap();
    if before {
        RESET_PROOF_BEFORE_SAVE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(|| {
                println!("FORK_MEMBERSHIP_BEFORE");
                std::io::stdout().flush().unwrap();
                loop {
                    std::thread::park();
                }
            }))
        });
    }
    let child = h.fork(parent).unwrap();
    println!("FORK_MEMBERSHIP_AFTER:{child}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}
#[cfg(unix)]
#[test]
fn fork_membership_process_kill_is_atomic_before_and_after_commit() {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };
    for before in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let parent = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let member = crate::session_membership::SessionMembership::new(h.owner.store());
        let session = member.create().unwrap();
        member.enroll(session, parent).unwrap();
        drop(h);
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::runtime_cas_tests::fork_membership_kill_worker",
                "--nocapture",
            ])
            .env("PI_FORK_MEMBERSHIP_DB", &path)
            .env("PI_FORK_MEMBERSHIP_PARENT", parent.to_string())
            .env("PI_FORK_MEMBERSHIP_BEFORE", if before { "1" } else { "0" })
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if line.contains("FORK_MEMBERSHIP_BEFORE")
                    || line.contains("FORK_MEMBERSHIP_AFTER:")
                {
                    let _ = tx.send(line);
                    break;
                }
            }
        });
        let observed = rx.recv_timeout(Duration::from_secs(20));
        let _ = child.kill();
        let _ = child.wait();
        let line = observed.expect("fork child did not reach commit boundary");
        let h = Harness::open_paused(&path, options()).unwrap();
        if before {
            assert_eq!(
                h.owner
                    .store()
                    .list(b"runtime/conversation/")
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(
                h.owner
                    .store()
                    .list(b"durable/session-membership/v1/conversation/")
                    .unwrap()
                    .len(),
                1
            );
        } else {
            let id: Uuid = line
                .split("FORK_MEMBERSHIP_AFTER:")
                .nth(1)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            crate::session_membership::SessionMembership::new(h.owner.store())
                .authorize_pair(session, parent, id)
                .unwrap()
                .commit(&[], &[])
                .unwrap();
            assert!(h.conversation(id).is_ok());
        }
    }
}

#[test]
fn scoped_forks_reject_aborting_parent_even_for_historical_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    let parent = h
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let member = crate::session_membership::SessionMembership::new(h.owner.store());
    let session = member.create().unwrap();
    member.enroll(session, parent).unwrap();
    let cursor = crate::observer::Observer::new(h.owner.store(), parent)
        .head()
        .unwrap();
    h.request_abort(parent).unwrap();
    assert!(h.fork(parent).is_err());
    assert!(h.fork_at(parent, cursor).is_err());
    assert_eq!(
        h.owner
            .store()
            .list(b"runtime/conversation/")
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn historical_fork_membership_reenrollment_conflicts_at_publication() {
    for mode in ["at", "position", "entry", "display"] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        let parent = h
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 10,
            })
            .unwrap();
        let member = crate::session_membership::SessionMembership::new(h.owner.store());
        let session = member.create().unwrap();
        member.enroll(session, parent).unwrap();
        let (mut state, version) = h.load(parent).unwrap();
        state.messages.push(Message::User {
            content: "message".into(),
        });
        h.save(&state, Expected::Version(version)).unwrap();
        let page = h
            .view_positioned(parent, std::num::NonZeroUsize::new(10).unwrap())
            .unwrap();
        let position = page.entries[0].position.clone();
        let entry = page.entries[0].history.as_ref().unwrap().id;
        let display = h
            .submit_write(parent, None, "app.note".into(), None)
            .unwrap();
        let cursor = crate::observer::Observer::new(h.owner.store(), parent)
            .head()
            .unwrap();
        let before = h
            .owner
            .store()
            .list(b"runtime/conversation/")
            .unwrap()
            .len();
        let owner = h.owner.clone();
        RESET_PROOF_BEFORE_SAVE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let member = crate::session_membership::SessionMembership::new(owner.store());
                member.revoke(session, parent).unwrap();
                member.enroll(session, parent).unwrap();
            }))
        });
        let result = match mode {
            "at" => h.fork_at(parent, cursor),
            "position" => h.fork_at_position(parent, position),
            "entry" => h.fork_by_entry_id(parent, entry),
            "display" => h.fork_by_display_entry_id(parent, display),
            _ => unreachable!(),
        };
        assert!(
            matches!(
                result,
                Err(Error::Storage(durable_store::Error::Conflict { .. }))
            ),
            "{mode}: {result:?}"
        );
        assert_eq!(
            h.owner
                .store()
                .list(b"runtime/conversation/")
                .unwrap()
                .len(),
            before
        );
    }
}

#[test]
fn proven_interrupted_text_is_display_only_and_context_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 64,
        })
        .unwrap();
    let (mut state, version) = harness.load(id).unwrap();
    state.messages.push(Message::Assistant {
        content: "answer A".into(),
        calls: Vec::new(),
        replay: None,
    });
    let request = Uuid::new_v4();
    let submission = Uuid::new_v4();
    state.record_partial_context(request, Some(submission), "partial B");
    state.aborted_generations.push(AbortedGeneration {
        request_id: request,
        text: "partial B".into(),
        submission: Some(submission),
        terminal: true,
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    drop(harness);
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let saved = harness.conversation(id).unwrap();
    assert_eq!(saved.latest_proven_interrupted_text(), Some("partial B"));
    let mut blank_later = saved.clone();
    let blank_request = Uuid::new_v4();
    blank_later.record_partial_context(blank_request, Some(submission), "\u{feff}");
    blank_later.aborted_generations.push(AbortedGeneration {
        request_id: blank_request,
        text: "\u{feff}".into(),
        submission: Some(submission),
        terminal: true,
    });
    assert_eq!(
        blank_later.latest_proven_interrupted_text(),
        Some("partial B")
    );
    let mut proven_later = blank_later.clone();
    let newer_request = Uuid::new_v4();
    proven_later.record_partial_context(newer_request, Some(submission), "newer output");
    proven_later.aborted_generations.push(AbortedGeneration {
        request_id: newer_request,
        text: "newer output".into(),
        submission: Some(submission),
        terminal: true,
    });
    assert_eq!(
        proven_later
            .partial_context_proof
            .as_ref()
            .unwrap()
            .request_id,
        newer_request
    );
    assert_eq!(
        proven_later.latest_proven_interrupted_text(),
        Some("newer output")
    );
    let mut legacy_later = saved.clone();
    legacy_later.aborted_generations.push(AbortedGeneration {
        request_id: Uuid::new_v4(),
        text: "newer unproven output".into(),
        submission: Some(Uuid::new_v4()),
        terminal: true,
    });
    assert_eq!(legacy_later.latest_proven_interrupted_text(), None);
    legacy_later.aborted_generations.last_mut().unwrap().text = "\u{feff}".into();
    assert_eq!(
        legacy_later.latest_proven_interrupted_text(),
        Some("partial B")
    );
    let mut changed_blocks = saved.clone();
    changed_blocks.content_blocks.insert(
        0,
        crate::transcript::MessageContentBlocks {
            message_id: Uuid::new_v4(),
            blocks: vec![serde_json::json!({"type":"image", "data":"different"})],
        },
    );
    assert_eq!(changed_blocks.latest_proven_interrupted_text(), None);
    let mut compaction_partial = saved.clone();
    let compaction_request = Uuid::new_v4();
    compaction_partial.record_partial_context(compaction_request, None, "compaction output");
    assert!(compaction_partial.partial_context_proof.is_none());
    compaction_partial
        .aborted_generations
        .push(AbortedGeneration {
            request_id: compaction_request,
            text: "compaction output".into(),
            submission: None,
            terminal: true,
        });
    assert_eq!(compaction_partial.latest_proven_interrupted_text(), None);
    assert_eq!(
        saved.messages.len(),
        1,
        "partial must stay outside model context"
    );
    let fork = harness.fork(id).unwrap();
    let child = harness.conversation(fork).unwrap();
    assert_eq!(child.latest_proven_interrupted_text(), None);
    assert_eq!(child.messages, saved.messages);
    let (mut state, version) = harness.load(id).unwrap();
    state.messages.push(Message::Assistant {
        content: "answer C".into(),
        calls: Vec::new(),
        replay: None,
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    assert_eq!(
        harness
            .conversation(id)
            .unwrap()
            .latest_proven_interrupted_text(),
        None
    );
    let (mut state, version) = harness.load(id).unwrap();
    let request = Uuid::new_v4();
    let submission = Uuid::new_v4();
    state.record_partial_context(request, Some(submission), "partial D");
    state.aborted_generations.push(AbortedGeneration {
        request_id: request,
        text: "partial D".into(),
        submission: Some(submission),
        terminal: true,
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    assert_eq!(
        harness
            .conversation(id)
            .unwrap()
            .latest_proven_interrupted_text(),
        Some("partial D")
    );
    harness.reset(id, Some("new context".into())).unwrap();
    assert_eq!(
        harness
            .conversation(id)
            .unwrap()
            .latest_proven_interrupted_text(),
        None
    );
}

#[tokio::test]
async fn compaction_invalidates_interrupted_context_proof() {
    struct Summary;
    #[async_trait::async_trait]
    impl crate::extension::Hook for Summary {
        async fn before_compact(
            &self,
            _: &crate::extension::CompactionInput,
            _: &crate::extension::Context<'_>,
        ) -> Result<crate::extension::BeforeCompact, String> {
            Ok(crate::extension::BeforeCompact::Summary("compacted".into()))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    harness
        .install_extension(crate::extension::Extension {
            name: "summary".into(),
            hooks: vec![Arc::new(Summary)],
            ..Default::default()
        })
        .unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 64,
        })
        .unwrap();
    harness
        .select_extensions(id, vec!["summary".into()])
        .unwrap();
    let (mut state, version) = harness.load(id).unwrap();
    state.messages = vec![
        Message::User {
            content: "old".repeat(100),
        },
        Message::Assistant {
            content: "answer A".into(),
            calls: Vec::new(),
            replay: None,
        },
        Message::User {
            content: "recent".into(),
        },
    ];
    let request = Uuid::new_v4();
    let submission = Uuid::new_v4();
    state.record_partial_context(request, Some(submission), "partial B");
    state.aborted_generations.push(AbortedGeneration {
        request_id: request,
        text: "partial B".into(),
        submission: Some(submission),
        terminal: true,
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    assert_eq!(
        harness
            .conversation(id)
            .unwrap()
            .latest_proven_interrupted_text(),
        Some("partial B")
    );
    assert!(harness.request_compaction(id, 0).unwrap());
    harness.resume(&CancellationToken::new()).await.unwrap();
    assert_eq!(
        harness
            .conversation(id)
            .unwrap()
            .latest_proven_interrupted_text(),
        None
    );
    drop(harness);
    let harness = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        harness
            .conversation(id)
            .unwrap()
            .latest_proven_interrupted_text(),
        None
    );
}

#[test]
fn packing_preserves_session_names_and_history_across_reopen_and_fork() {
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session-packing.sqlite");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap();
    let (mut state, version) = harness.load(id).unwrap();
    state.messages.push(Message::User {
        content: "retained history ".repeat(512),
    });
    harness.save(&state, Expected::Version(version)).unwrap();
    let name = harness.set_session_name(id, "Historical name").unwrap();
    let old_fork = harness.fork_by_entry_id(id, name).unwrap();
    harness.set_session_name(id, "Current name").unwrap();
    harness.reset(id, Some("new context".into())).unwrap();
    let capture = harness.session_entries_start(id).unwrap();
    let before = harness
        .session_entries(&capture, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(before.older.is_none());
    let old_cursor = harness.session_entries_start(old_fork).unwrap();
    let old_before = harness
        .session_entries(&old_cursor, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(old_before.older.is_none());
    let packing = harness.transcript_packing_start().unwrap();
    let packed = harness
        .pack_transcript_history(&packing, NonZeroUsize::new(32).unwrap())
        .unwrap();
    assert!(packed.packed > 0);
    assert_eq!(
        harness
            .session_entries(&capture, NonZeroUsize::new(32).unwrap())
            .unwrap()
            .entries,
        before.entries
    );
    drop(harness);

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        harness.conversation(id).unwrap().session_name(),
        Some("Current name")
    );
    assert_eq!(
        harness
            .session_entries(&capture, NonZeroUsize::new(32).unwrap())
            .unwrap()
            .entries,
        before.entries
    );
    let new_fork = harness.fork_by_entry_id(id, name).unwrap();
    for fork in [old_fork, new_fork] {
        assert_eq!(
            harness.conversation(fork).unwrap().session_name(),
            Some("Historical name")
        );
        let cursor = harness.session_entries_start(fork).unwrap();
        let page = harness
            .session_entries(&cursor, NonZeroUsize::new(32).unwrap())
            .unwrap();
        assert!(page.older.is_none());
        assert_eq!(page.entries, old_before.entries);
    }
}

#[test]
fn paused_validation_rejects_before_recovery_changes_saved_conversation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let id = harness
        .create_conversation(Config {
            model: "saved-route".into(),
            system_prompt: String::new(),
            max_output_tokens: 64,
        })
        .unwrap();
    let (mut state, version) = harness.load(id).unwrap();
    state.phase = Phase::ModelRunning {
        turns: 0,
        request_id: Uuid::new_v4(),
        restarts: 0,
    };
    harness.save(&state, Expected::Version(version)).unwrap();
    let before = harness
        .owner
        .store()
        .get(&Harness::key(id))
        .unwrap()
        .unwrap();
    drop(harness);
    let rejected = Harness::open_paused_checked(&path, options(), |candidate| {
        let state = candidate.conversation(id)?;
        assert!(matches!(state.phase, Phase::ModelRunning { .. }));
        Err(Error::Invalid("profile mismatch".into()))
    });
    assert!(matches!(rejected, Err(Error::Invalid(_))));
    let store = durable_store::Store::open(&path).unwrap();
    let after = store.get(&Harness::key(id)).unwrap().unwrap();
    assert_eq!(before.version, after.version);
    assert_eq!(before.value, after.value);
    drop(store);
    let recovered = Harness::open_paused(&path, options()).unwrap();
    assert!(matches!(
        recovered.conversation(id).unwrap().phase,
        Phase::AbandonedModel { .. }
    ));
}

#[test]
fn retry_preparation_survives_all_shared_compaction_checkpoints() {
    let messages = vec![
        Message::User {
            content: "old".into(),
        },
        Message::Assistant {
            content: "answer".into(),
            calls: vec![],
            replay: None,
        },
        Message::User {
            content: "new".into(),
        },
    ];
    let preparation = crate::compact::prepare(&messages, "test", 128, 0, None)
        .unwrap()
        .unwrap()
        .with_provider_retry();
    let result = preparation
        .clone()
        .finish(CompletedGeneration {
            content: "summary".into(),
            calls: vec![],
            usage: None,
            metadata: Default::default(),
        })
        .unwrap();
    let id = Uuid::new_v4();
    let retry = ConversationModelRetry::default();
    let phases = [
        Phase::CompactionHook {
            preparation: Box::new(preparation.clone()),
            operation_id: id,
            reason: crate::extension::CompactionReason::Manual,
        },
        Phase::CompactionReady {
            preparation: Box::new(preparation.clone()),
            restarts: 0,
            retry,
        },
        Phase::CompactionRunning {
            preparation: Box::new(preparation.clone()),
            request_id: id,
            restarts: 0,
            retry,
        },
        Phase::CompactionAbandoned {
            preparation: Box::new(preparation.clone()),
            request_id: id,
            restarts: 1,
            retry,
        },
        Phase::CompactionRetryAccounting {
            preparation: Box::new(preparation.clone()),
            request_id: id,
            restarts: 0,
            retry,
        },
        Phase::CompactionRetryWait {
            preparation: Box::new(preparation),
            restarts: 0,
            retry,
        },
        Phase::CompactionAccounting {
            result: Box::new(result.clone()),
            request_id: id,
        },
        Phase::CompactionPlacement {
            result: Box::new(result),
            resets_before: Some(vec![]),
        },
    ];
    for phase in phases {
        let value = serde_json::to_value(&phase).unwrap();
        let fields = value.as_object().unwrap().values().next().unwrap();
        let saved = fields
            .get("preparation")
            .unwrap_or(&fields["result"]["preparation"]);
        assert!(saved.get("retryable_v1").is_some(), "{value}");
        let decoded: Phase = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), value);
    }
}
