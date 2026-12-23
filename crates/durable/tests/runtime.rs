use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{
    CancellationToken, Error, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool,
    ToolCall, ToolContext, ToolSpec,
};
use pi_rs_durable::{
    recovery::{ReplayPolicy, UncertainPolicy},
    runtime::{Config, Harness, Options, RegisteredTool, Status},
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct FakeModel {
    calls: AtomicUsize,
    fail_first: bool,
}
#[async_trait]
impl Model for FakeModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_first && n == 0 {
            return Err(Error::Model("connection lost".into()));
        }
        let tool_result = request
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. }));
        let events = if tool_result {
            vec![
                Ok(ModelEvent::Text("finished".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ]
        } else {
            vec![Ok(ModelEvent::Complete {
                calls: vec![ToolCall {
                    id: "call-1".into(),
                    name: "test".into(),
                    arguments: "{}".into(),
                }],
                usage: None,
            })]
        };
        Ok(stream::iter(events).boxed())
    }
}
struct RecordingModel {
    inner: FakeModel,
    observed_tools: Arc<std::sync::Mutex<Vec<String>>>,
}
#[async_trait]
impl Model for RecordingModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
        for message in &request.messages {
            if let Message::Tool { content, .. } = message {
                self.observed_tools.lock().unwrap().push(content.clone());
            }
        }
        self.inner.stream(request).await
    }
}

struct FakeTool {
    calls: AtomicUsize,
    interrupt: bool,
    cancel: Option<CancellationToken>,
}
#[async_trait]
impl Tool for FakeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test".into(),
            description: "test".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _args: serde_json::Value, _ctx: ToolContext) -> Outcome {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.interrupt && n == 0 {
            self.cancel.as_ref().unwrap().cancel();
            std::future::pending().await
        }
        Outcome::Succeeded("ok".into())
    }
}
fn options(model: Arc<FakeModel>, tool: Arc<FakeTool>, replay: ReplayPolicy) -> Options {
    Options {
        model,
        tools: vec![RegisteredTool { tool, replay }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    }
}
fn config() -> Config {
    Config {
        model: "fake".into(),
        system_prompt: "system".into(),
        max_output_tokens: 100,
    }
}

#[tokio::test]
async fn bounded_tool_output_reaches_transcript_and_survives_reopen() {
    use pi_rs_durable::output::{OutputLimits, Retain, bound_output};

    struct BoundedTool;
    #[async_trait]
    impl Tool for BoundedTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            let output = bound_output(
                "old\nnew\n",
                OutputLimits {
                    max_lines: 1,
                    max_bytes: 100,
                    retain: Retain::Tail,
                },
            );
            assert_eq!((output.dropped_bytes, output.dropped_lines), (4, 1));
            Outcome::Succeeded(output.text.to_owned())
        }
    }
    struct CheckingModel(FakeModel, Arc<AtomicUsize>);
    #[async_trait]
    impl Model for CheckingModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
            if request
                .messages
                .iter()
                .any(|message| matches!(message, Message::Tool { .. }))
            {
                assert!(request.messages.iter().any(
                    |message| matches!(message, Message::Tool { content, .. } if content == "new\n")
                ));
                self.1.fetch_add(1, Ordering::SeqCst);
            }
            self.0.stream(request).await
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let seen = Arc::new(AtomicUsize::new(0));
    let options = || Options {
        model: Arc::new(CheckingModel(
            FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            },
            seen.clone(),
        )),
        tools: vec![RegisteredTool {
            tool: Arc::new(BoundedTool),
            replay: ReplayPolicy::Unsafe,
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let cancel = CancellationToken::new();
    let mut harness = Harness::open(&path, options(), &cancel).await.unwrap();
    let id = harness.create_conversation(config()).unwrap();
    harness
        .submit_and_run(id, None, "work".into(), &cancel)
        .await
        .unwrap();
    let has_result = |h: &Harness| {
        h.conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. } if content == "new\n"))
    };
    assert!(has_result(&harness));
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    drop(harness);
    let reopened = Harness::open_paused(&path, options()).unwrap();
    assert!(has_result(&reopened));
}

#[tokio::test]
async fn view_pages_stay_on_captured_transcript_and_show_submission_state() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let cancel = CancellationToken::new();
    let mut h = Harness::open(
        dir.path().join("db"),
        options(model, tool, ReplayPolicy::Unsafe),
        &cancel,
    )
    .await
    .unwrap();
    let id = h.create_conversation(config()).unwrap();
    h.submit_and_run(id, None, "one".into(), &cancel)
        .await
        .unwrap();
    let expected = h.conversation(id).unwrap().messages;
    assert!(expected.len() > 1);
    let limit = std::num::NonZeroUsize::new(1).unwrap();
    let view = h.view(id, limit).unwrap();
    assert!(view.state.messages.is_empty());
    assert_eq!(view.state.submissions.len(), 1);
    let mut actual = view.entries;
    let mut older = view.older;
    h.reset(id, Some("new context".into())).unwrap();
    while let Some(cursor) = older {
        let page = h.view_page(id, cursor, limit).unwrap();
        assert!(page.entries.len() <= 1);
        actual.extend(page.entries);
        older = page.older;
    }
    actual.reverse();
    assert_eq!(
        serde_json::to_value(actual).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    let fresh = h.view(id, limit).unwrap();
    assert_eq!(fresh.state.resets.len(), 1);
}

#[tokio::test]
async fn positioned_messages_survive_reset_and_reopen_and_are_conversation_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let cancel = CancellationToken::new();
    let mut h = Harness::open(
        &path,
        options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
        &cancel,
    )
    .await
    .unwrap();
    let id = h.create_conversation(config()).unwrap();
    let other = h.create_conversation(config()).unwrap();
    h.submit_and_run(id, None, "one".into(), &cancel)
        .await
        .unwrap();
    let expected = h.conversation(id).unwrap().messages;
    let limit = std::num::NonZeroUsize::new(2).unwrap();
    let mut page = h.view_positioned(id, limit).unwrap();
    let mut positions = Vec::new();
    loop {
        positions.extend(
            page.entries
                .into_iter()
                .map(|e| (e.message, serde_json::to_string(&e.position).unwrap())),
        );
        match page.older {
            Some(next) => page = h.view_positioned_page(id, next, limit).unwrap(),
            None => break,
        }
    }
    assert_eq!(positions.len(), expected.len());
    assert_eq!(
        positions.iter().map(|p| &p.0).collect::<Vec<_>>(),
        expected.iter().rev().collect::<Vec<_>>()
    );
    h.reset(id, Some("new context".into())).unwrap();
    drop(h);
    let h = Harness::open(&path, options(model, tool, ReplayPolicy::Unsafe), &cancel)
        .await
        .unwrap();
    for (index, (message, encoded)) in positions.iter().enumerate() {
        let position = serde_json::from_str(encoded).unwrap();
        let page = h
            .view_positioned_page(id, position, std::num::NonZeroUsize::new(1).unwrap())
            .unwrap();
        assert_eq!(&page.entries[0].message, message, "position {index}");
        assert!(
            h.view_positioned_page(other, serde_json::from_str(encoded).unwrap(), limit)
                .is_err()
        );
    }
}

#[tokio::test]
async fn executes_model_tool_and_final_answer_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let cancel = CancellationToken::new();
    let mut h = Harness::open(
        &path,
        options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
        &cancel,
    )
    .await
    .unwrap();
    let id = h.create_conversation(config()).unwrap();
    let sid = h
        .submit_and_run(id, Some("job".into()), "work".into(), &cancel)
        .await
        .unwrap();
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    assert_eq!(
        h.submit_and_run(id, Some("job".into()), "again".into(), &cancel)
            .await
            .unwrap(),
        sid
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn reopen_retries_model_interrupted_before_response() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: true,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let cancel = CancellationToken::new();
    let id;
    {
        let mut h = Harness::open(
            &path,
            options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
            &cancel,
        )
        .await
        .unwrap();
        id = h.create_conversation(config()).unwrap();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                h.submit_and_run(id, Some("job".into()), "work".into(), &cancel)
            )
            .await
            .is_err()
        );
    }
    let h = Harness::open(
        &path,
        options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn interrupted_tool_respects_replay_policy_on_reopen() {
    for policy in [ReplayPolicy::Safe, ReplayPolicy::Unsafe] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let model = Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        });
        let outer_cancel = CancellationToken::new();
        let tool = Arc::new(FakeTool {
            calls: AtomicUsize::new(0),
            interrupt: true,
            cancel: Some(outer_cancel.clone()),
        });
        let id;
        {
            let cancel = outer_cancel.clone();
            let mut h = Harness::open(&path, options(model.clone(), tool.clone(), policy), &cancel)
                .await
                .unwrap();
            id = h.create_conversation(config()).unwrap();
            assert!(
                h.submit_and_run(id, None, "work".into(), &cancel)
                    .await
                    .is_err()
            );
        }
        let h = Harness::open(
            &path,
            options(model.clone(), tool.clone(), policy),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            h.conversation(id).unwrap().submissions[0].status,
            Status::Done {
                answer: "finished".into()
            }
        );
        assert_eq!(
            tool.calls.load(Ordering::SeqCst),
            if policy == ReplayPolicy::Safe { 2 } else { 1 }
        );
    }
}

struct CrashTool {
    marker: std::path::PathBuf,
}
#[async_trait]
impl Tool for CrashTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test".into(),
            description: "test".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _args: serde_json::Value, _ctx: ToolContext) -> Outcome {
        std::fs::write(&self.marker, b"dispatched").unwrap();
        std::future::pending().await
    }
}
#[tokio::test]
async fn child_crash_during_dispatched_tool() {
    let Ok(root) = std::env::var("PI_DURABLE_CRASH_ROOT") else {
        return;
    };
    let path = std::path::Path::new(&root).join("crash.sqlite");
    let marker = std::path::Path::new(&root).join("marker");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(CrashTool { marker });
    let options = Options {
        model,
        tools: vec![RegisteredTool {
            tool,
            replay: if std::env::var_os("PI_DURABLE_CRASH_SAFE").is_some() {
                ReplayPolicy::Safe
            } else {
                ReplayPolicy::Unsafe
            },
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let cancel = CancellationToken::new();
    let mut h = Harness::open(&path, options, &cancel).await.unwrap();
    let id = h.create_conversation(config()).unwrap();
    std::fs::write(std::path::Path::new(&root).join("id"), id.to_string()).unwrap();
    h.submit_and_run(id, Some("job".into()), "work".into(), &cancel)
        .await
        .unwrap();
}
#[tokio::test]
async fn killed_process_recovers_unsafe_call_without_reexecution() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("child_crash_during_dispatched_tool")
        .env("PI_DURABLE_CRASH_ROOT", root)
        .spawn()
        .unwrap();
    let marker = root.join("marker");
    let timeout = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    if timeout.is_err() {
        let _ = child.kill();
        let _ = child.wait();
        panic!("child never reached tool dispatch");
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let id = std::fs::read_to_string(root.join("id"))
        .unwrap()
        .parse()
        .unwrap();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let h = Harness::open(
        root.join("crash.sqlite"),
        options(model, tool.clone(), ReplayPolicy::Unsafe),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
}

#[tokio::test]
async fn killed_unsafe_tool_requires_reconciliation_even_if_now_replay_safe() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("child_crash_during_dispatched_tool")
        .env("PI_DURABLE_CRASH_ROOT", root)
        .env_remove("PI_DURABLE_CRASH_SAFE")
        .spawn()
        .unwrap();
    let ready = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !root.join("marker").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    child.kill().unwrap();
    let status = child.wait().unwrap();
    ready.expect("child never reached tool dispatch");
    assert!(!status.success());

    let id = std::fs::read_to_string(root.join("id"))
        .unwrap()
        .parse()
        .unwrap();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let opts = || {
        let mut opts = options(model.clone(), tool.clone(), ReplayPolicy::Safe);
        opts.uncertain_policy = UncertainPolicy::RequireReconciliation;
        opts
    };
    let cancel = CancellationToken::new();
    let path = root.join("crash.sqlite");
    let h = Harness::open(&path, opts(), &cancel).await.unwrap();
    let (operation, _) = h.blocked(id).unwrap().expect("must await reconciliation");
    assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
    assert!(
        !h.conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. }))
    );
    drop(h);

    let mut h = Harness::open(&path, opts(), &cancel).await.unwrap();
    assert_eq!(h.blocked(id).unwrap().unwrap().0, operation);
    assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
    h.reconcile(id, operation, Outcome::Succeeded("confirmed effect".into()))
        .unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, opts()).unwrap();
    assert!(h.blocked(id).unwrap().is_none());
    h.resume(&cancel).await.unwrap();
    let conversation = h.conversation(id).unwrap();
    assert_eq!(
        conversation.submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    let results: Vec<_> = conversation
        .messages
        .iter()
        .filter(|m| matches!(m, Message::Tool { .. }))
        .collect();
    assert_eq!(results.len(), 1);
    assert!(
        serde_json::to_string(results[0])
            .unwrap()
            .contains("confirmed effect")
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
    drop(h);

    let h = Harness::open(&path, opts(), &cancel).await.unwrap();
    assert!(h.blocked(id).unwrap().is_none());
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn killed_process_replay_gets_new_persisted_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("child_crash_during_dispatched_tool")
        .env("PI_DURABLE_CRASH_ROOT", root)
        .env("PI_DURABLE_CRASH_SAFE", "1")
        .spawn()
        .unwrap();
    let ready = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !root.join("marker").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    child.kill().unwrap();
    child.wait().unwrap();
    ready.expect("child never dispatched");
    let id: uuid::Uuid = std::fs::read_to_string(root.join("id"))
        .unwrap()
        .parse()
        .unwrap();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let cancel = CancellationToken::new();
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: true,
        cancel: Some(cancel.clone()),
    });
    let path = root.join("crash.sqlite");
    // Simulate a database written before attempt discovery existed, while
    // retaining its previously persisted current attempt and progress.
    {
        let store = durable_store::Store::open(&path).unwrap();
        let mut prefix = b"durable/tool-attempts/".to_vec();
        prefix.extend_from_slice(id.as_bytes());
        prefix.push(b'/');
        let mut head = prefix.clone();
        head.push(b'h');
        let mut record = prefix;
        record.push(b'r');
        record.extend_from_slice(&1_u64.to_be_bytes());
        store
            .commit(
                &[],
                &[
                    durable_store::Mutation::Delete { key: head },
                    durable_store::Mutation::Delete { key: record },
                ],
            )
            .unwrap();
    }
    let mut h = Harness::open_paused(
        &path,
        options(model.clone(), tool.clone(), ReplayPolicy::Safe),
    )
    .unwrap();
    let first = h.conversation(id).unwrap().tool_attempt().unwrap();
    let page_size = std::num::NonZeroUsize::new(1).unwrap();
    assert!(
        h.tool_attempts(id, pi_rs_durable::observer::Cursor(0), page_size)
            .unwrap()
            .records
            .is_empty()
    );
    assert!(h.resume(&cancel).await.is_err());
    drop(h);
    let h = Harness::open_paused(
        &path,
        options(model.clone(), tool.clone(), ReplayPolicy::Safe),
    )
    .unwrap();
    let second = h.conversation(id).unwrap().tool_attempt().unwrap();
    let discovered = h
        .tool_attempts(id, pi_rs_durable::observer::Cursor(0), page_size)
        .unwrap();
    assert_eq!(discovered.records.len(), 1);
    assert_eq!(discovered.records[0].value["attempt"], json!(second));
    assert_eq!(first.operation_id, second.operation_id);
    assert_ne!(first.attempt_id, second.attempt_id);
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    drop(h);
    let h = Harness::open(
        &path,
        options(model, tool.clone(), ReplayPolicy::Safe),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 2);
    assert!(matches!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done { .. }
    ));
    drop(h);
    let _h = Harness::open_paused(
        &path,
        options(
            Arc::new(FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            }),
            tool.clone(),
            ReplayPolicy::Safe,
        ),
    )
    .unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 2);
}

struct HangingTool {
    calls: Arc<AtomicUsize>,
}
#[async_trait]
impl Tool for HangingTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _args: serde_json::Value, _ctx: ToolContext) -> Outcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }
}
#[tokio::test]
async fn dropping_resume_cannot_replay_unsafe_tool_in_same_harness() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let opts = Options {
        model,
        tools: vec![RegisteredTool {
            tool: Arc::new(HangingTool {
                calls: count.clone(),
            }),
            replay: ReplayPolicy::Unsafe,
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let cancel = CancellationToken::new();
    let mut h = Harness::open(dir.path().join("db"), opts, &cancel)
        .await
        .unwrap();
    let id = h.create_conversation(config()).unwrap();
    h.submit(id, None, "work".into()).unwrap();
    {
        let run = h.resume(&cancel);
        tokio::pin!(run);
        tokio::select! { result=&mut run => panic!("finished early: {result:?}"), _=async { while count.load(Ordering::SeqCst)==0 { tokio::task::yield_now().await; } } => {} }
    }
    assert!(h.resume(&cancel).await.is_err());
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn reconcile_policy_blocks_until_authoritative_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let cancel = CancellationToken::new();
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: true,
        cancel: Some(cancel.clone()),
    });
    let mut opts = options(model.clone(), tool.clone(), ReplayPolicy::Unsafe);
    opts.uncertain_policy = UncertainPolicy::RequireReconciliation;
    let id;
    {
        let mut h = Harness::open(&path, opts, &cancel).await.unwrap();
        id = h.create_conversation(config()).unwrap();
        assert!(
            h.submit_and_run(id, None, "work".into(), &cancel)
                .await
                .is_err()
        );
    }
    let mut opts = options(model, tool.clone(), ReplayPolicy::Unsafe);
    opts.uncertain_policy = UncertainPolicy::RequireReconciliation;
    let fresh = CancellationToken::new();
    let mut h = Harness::open(&path, opts, &fresh).await.unwrap();
    let (operation_id, _) = h.blocked(id).unwrap().expect("operation must be blocked");
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    h.reconcile(id, operation_id, Outcome::Succeeded("confirmed".into()))
        .unwrap();
    h.resume(&fresh).await.unwrap();
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
}

struct AccountingModel {
    inner: FakeModel,
    unconfirmed: Arc<AtomicUsize>,
}
#[async_trait]
impl Model for AccountingModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
        if self.inner.calls.load(Ordering::SeqCst) > 0 {
            assert!(self.unconfirmed.load(Ordering::SeqCst) > 0);
        }
        self.inner.stream(request).await
    }
    async fn record_usage(
        &self,
        _id: uuid::Uuid,
        usage: &pi_rs_core::UsageReport,
    ) -> Result<(), Error> {
        if matches!(usage, pi_rs_core::UsageReport::Unconfirmed) {
            self.unconfirmed.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}
#[tokio::test]
async fn interrupted_model_is_settled_before_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let unconfirmed = Arc::new(AtomicUsize::new(0));
    let model = Arc::new(AccountingModel {
        inner: FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: true,
        },
        unconfirmed: unconfirmed.clone(),
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let opts = || Options {
        model: model.clone(),
        tools: vec![RegisteredTool {
            tool: tool.clone(),
            replay: ReplayPolicy::Unsafe,
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let cancel = CancellationToken::new();
    let id;
    {
        let mut h = Harness::open(&path, opts(), &cancel).await.unwrap();
        id = h.create_conversation(config()).unwrap();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                h.submit_and_run(id, None, "work".into(), &cancel)
            )
            .await
            .is_err()
        );
    }
    let h = Harness::open(&path, opts(), &cancel).await.unwrap();
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    // The successful model responses have no usage too; this test checks at
    // least the abandoned request was settled as unconfirmed before retry.
    assert!(unconfirmed.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn repeated_paused_open_does_not_consume_tool_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let cancel = CancellationToken::new();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: true,
        cancel: Some(cancel.clone()),
    });
    let id;
    {
        let mut h = Harness::open(
            &path,
            options(model.clone(), tool.clone(), ReplayPolicy::Safe),
            &cancel,
        )
        .await
        .unwrap();
        id = h.create_conversation(config()).unwrap();
        assert!(
            h.submit_and_run(id, None, "work".into(), &cancel)
                .await
                .is_err()
        );
    }
    for _ in 0..7 {
        let h = Harness::open_paused(
            &path,
            options(model.clone(), tool.clone(), ReplayPolicy::Safe),
        )
        .unwrap();
        drop(h);
    }
    let h = Harness::open(
        &path,
        options(model, tool.clone(), ReplayPolicy::Safe),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        h.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
}

#[tokio::test]
async fn paused_owner_can_run_another_conversation_after_failure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: true,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let cancel = CancellationToken::new();
    let first;
    let second;
    {
        let mut h = Harness::open(
            &path,
            options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
            &cancel,
        )
        .await
        .unwrap();
        first = h.create_conversation(config()).unwrap();
        second = h.create_conversation(config()).unwrap();
        h.submit(first, None, "first".into()).unwrap();
        h.submit(second, None, "second".into()).unwrap();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                h.resume_conversation(first, &cancel)
            )
            .await
            .is_err()
        );
    }
    let mut h = Harness::open_paused(&path, options(model, tool, ReplayPolicy::Unsafe)).unwrap();
    h.resume_conversation(second, &cancel).await.unwrap();
    assert_eq!(
        h.conversation(second).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    assert_eq!(
        h.conversation(first).unwrap().submissions[0].status,
        Status::Running
    );
}

#[tokio::test]
async fn background_scheduler_retries_interrupted_model_without_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: true,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let mut s = pi_rs_durable::runtime::Scheduler::open(
        dir.path().join("db"),
        options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
    )
    .unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(8), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        s.conversation(id).unwrap().submissions[0].status,
        Status::Done {
            answer: "finished".into()
        }
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn continue_after_turn_limit_does_not_repeat_tool_effect() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let cancel = CancellationToken::new();
    let mut opts = options(model.clone(), tool.clone(), ReplayPolicy::Unsafe);
    opts.max_turns = 1;
    let mut h = Harness::open_paused(&path, opts).unwrap();
    let id = h.create_conversation(config()).unwrap();
    h.submit_and_run(id, None, "work".into(), &cancel)
        .await
        .unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    let continuation = h.submit_continue(id, Some("resume".into())).unwrap();
    drop(h);
    let mut h = Harness::open(
        &path,
        options(model.clone(), tool.clone(), ReplayPolicy::Unsafe),
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        h.submit_continue(id, Some("resume".into())).unwrap(),
        continuation
    );
    h.resume(&cancel).await.unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        h.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|s| s.id == continuation)
            .unwrap()
            .status,
        Status::Done {
            answer: "finished".into()
        }
    );
}

struct ProgressTool {
    started: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    host: std::sync::Mutex<Option<Arc<dyn pi_rs_core::ToolHost>>>,
    fail: bool,
}
#[async_trait]
impl Tool for ProgressTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
    async fn invoke_with_host(
        &self,
        _: serde_json::Value,
        _: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        host: Arc<dyn pi_rs_core::ToolHost>,
    ) -> Outcome {
        host.report_progress(json!({"text":"working"}))
            .await
            .unwrap();
        *self.host.lock().unwrap() = Some(host);
        self.started.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if self.fail {
            Outcome::Failed("failed".into())
        } else {
            Outcome::Succeeded("ok".into())
        }
    }
}

fn apply_progress_operations(
    mut value: serde_json::Value,
    ops: &[serde_json::Value],
) -> serde_json::Value {
    for op in ops {
        let op = op.as_array().unwrap();
        if op[0] == "r" {
            value = op[1].clone();
            continue;
        }
        let path = op[1].as_array().unwrap();
        let mut parent = &mut value;
        for key in &path[..path.len() - 1] {
            parent = parent.get_mut(key.as_str().unwrap()).unwrap();
        }
        let key = path.last().unwrap().as_str().unwrap();
        match op[0].as_str().unwrap() {
            "s" => {
                parent
                    .as_object_mut()
                    .unwrap()
                    .insert(key.into(), op[2].clone());
            }
            "d" => {
                parent.as_object_mut().unwrap().remove(key);
            }
            "a" => {
                let text = parent[key].as_str().unwrap().to_owned() + op[2].as_str().unwrap();
                parent[key] = text.into();
            }
            "p" => {
                let array = parent[key].as_array_mut().unwrap();
                let start = op[2].as_u64().unwrap() as usize;
                let count = op[3].as_u64().unwrap() as usize;
                array.splice(start..start + count, op[4].as_array().unwrap().clone());
            }
            other => panic!("unexpected op {other}"),
        }
    }
    value
}

#[tokio::test]
async fn runtime_tool_progress_is_visible_and_abort_fences_late_callbacks_after_reopen() {
    use pi_rs_durable::{runtime::Scheduler, tool_progress::State};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(ProgressTool {
        started: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        host: std::sync::Mutex::new(None),
        fail: false,
    });
    let opts = || Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![RegisteredTool {
            tool: tool.clone(),
            replay: ReplayPolicy::Safe,
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut scheduler = Scheduler::open(&path, opts()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    let other = scheduler.create_conversation(config()).unwrap();
    let history_start = scheduler.progress_history_from_now(id).unwrap();
    let mut merged = scheduler
        .watch_merged_progress_handle(
            id,
            None,
            std::num::NonZeroUsize::MIN,
            std::time::Duration::from_millis(1),
        )
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let attempt = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    let limit = std::num::NonZeroUsize::new(1).unwrap();
    let discovered = scheduler
        .tool_attempts(id, pi_rs_durable::observer::Cursor(0), limit)
        .unwrap();
    assert_eq!(discovered.records.len(), 1);
    assert_eq!(discovered.records[0].value["attempt"], json!(attempt));
    assert!(
        scheduler
            .tool_attempts(other, pi_rs_durable::observer::Cursor(0), limit)
            .unwrap()
            .records
            .is_empty()
    );
    assert_eq!(
        scheduler.view(id, limit).unwrap().tool_progress,
        Some(State::Running(Some(json!({"text":"working"}))))
    );
    let first = scheduler
        .tool_progress_events(
            attempt.attempt_id,
            pi_rs_durable::observer::Cursor(0),
            limit,
        )
        .unwrap();
    assert_eq!(first.records.len(), 1);
    assert_eq!(
        first.records[0].value["attempt"]["attempt_id"],
        json!(attempt.attempt_id)
    );
    assert_eq!(
        first.records[0].value["attempt"]["operation_id"],
        json!(attempt.operation_id)
    );
    assert_eq!(
        first.records[0].value["state"],
        json!({"state":"running","partial":{"text":"working"}})
    );
    let live_host = tool.host.lock().unwrap().as_ref().unwrap().clone();
    live_host
        .report_progress(json!({"text":"later"}))
        .await
        .unwrap();
    drop(live_host);
    let second = scheduler
        .tool_progress_events(attempt.attempt_id, first.next, limit)
        .unwrap();
    assert_eq!(
        second.records[0].value["state"],
        json!({"state":"running","partial":{"text":"later"}})
    );
    let mut history_cursor = history_start.clone();
    let mut history_records = Vec::new();
    loop {
        let page = scheduler
            .progress_history(&history_cursor, std::num::NonZeroUsize::MIN)
            .unwrap();
        assert!(page.records.len() <= 1);
        history_cursor = page.next;
        if page.records.is_empty() {
            break;
        }
        history_records.extend(page.records);
    }
    assert!(history_records.iter().any(|frame| frame.changes.iter().any(|change| matches!(change,
        pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Running(Some(value)), .. }
        if *seen == attempt && *value == json!({"text":"working"})
    ))));
    assert!(history_records.iter().any(|frame| frame.changes.iter().any(|change| matches!(change,
        pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Running(Some(value)), .. }
        if *seen == attempt && *value == json!({"text":"later"})
    ))));
    loop {
        let page =
            tokio::time::timeout(std::time::Duration::from_secs(5), merged.next_operations())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        let mut found = false;
        for frame in &page.frames {
            if let Some(progress) = &frame.frame.progress {
                for (change, patch) in progress.changes.iter().zip(&frame.progress) {
                    if matches!(change, pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Running(Some(value)), .. } if *seen == attempt && *value == json!({"text":"later"}))
                    {
                        let previous = patch.previous.as_ref().unwrap();
                        assert!(
                            matches!(previous, pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Running(Some(value)), .. } if *seen == attempt && *value == json!({"text":"working"}))
                        );
                        assert_eq!(
                            apply_progress_operations(json!(previous), &patch.ops),
                            json!(change)
                        );
                        found = true;
                    }
                }
            }
        }
        if found {
            break;
        }
    }
    let merged_cursor = merged.cursor().clone();
    let error = scheduler.abort_and_wait(id).await.unwrap_err();
    assert!(error.to_string().contains("abort cleanup remains pending"));
    let host = tool.host.lock().unwrap().take().unwrap();
    host.report_progress(json!("late")).await.unwrap();
    drop(host);
    merged.close();
    scheduler.shutdown().await.unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    drop(store);
    let mut reopened = Scheduler::open(&path, opts()).unwrap();
    assert!(
        reopened
            .tool_attempts(id, discovered.next, limit)
            .unwrap()
            .records
            .is_empty()
    );
    assert_eq!(
        reopened
            .tool_attempts(id, pi_rs_durable::observer::Cursor(0), limit)
            .unwrap()
            .records[0]
            .value["attempt"],
        json!(attempt)
    );
    let mut merged = reopened
        .watch_merged_progress_handle(
            id,
            Some(merged_cursor),
            std::num::NonZeroUsize::MIN,
            std::time::Duration::from_millis(1),
        )
        .unwrap();
    loop {
        let page =
            tokio::time::timeout(std::time::Duration::from_secs(5), merged.next_operations())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        let mut found = false;
        for frame in &page.frames {
            if let Some(progress) = &frame.frame.progress {
                for (change, patch) in progress.changes.iter().zip(&frame.progress) {
                    if matches!(change, pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Aborted(Some(value)), .. } if *seen == attempt && *value == json!({"text":"later"}))
                    {
                        let previous = patch.previous.as_ref().unwrap();
                        assert!(
                            matches!(previous, pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Running(Some(value)), .. } if *seen == attempt && *value == json!({"text":"later"}))
                        );
                        assert_eq!(
                            apply_progress_operations(json!(previous), &patch.ops),
                            json!(change)
                        );
                        found = true;
                    }
                }
            }
        }
        if found {
            break;
        }
    }
    merged.close();
    let history_terminal = reopened
        .progress_history(&history_cursor, std::num::NonZeroUsize::new(256).unwrap())
        .unwrap();
    assert!(history_terminal.records.iter().any(|frame| frame.changes.iter().any(|change| matches!(change,
        pi_rs_durable::runtime::ProgressHistoryChange::Tool { attempt: seen, state: State::Aborted(Some(value)), .. }
        if *seen == attempt && *value == json!({"text":"later"})
    ))));
    let terminal = reopened
        .tool_progress_events(attempt.attempt_id, second.next, limit)
        .unwrap();
    assert_eq!(terminal.records.len(), 1);
    assert_eq!(
        terminal.records[0].value["state"],
        json!({"state":"aborted","partial":{"text":"later"}})
    );
    assert!(
        reopened
            .tool_progress_events(attempt.attempt_id, terminal.next, limit)
            .unwrap()
            .records
            .is_empty()
    );
    reopened
        .start_inline_tool_progress_retention(
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(5),
        )
        .unwrap();
    let retired = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let page = reopened
                .tool_progress_events(
                    attempt.attempt_id,
                    pi_rs_durable::observer::Cursor(0),
                    std::num::NonZeroUsize::new(8).unwrap(),
                )
                .unwrap();
            if page
                .records
                .iter()
                .filter(|record| record.value["expired"] == true)
                .count()
                == 2
            {
                break page;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(retired.records[0].cursor, first.records[0].cursor);
    assert_eq!(retired.records[1].cursor, second.records[0].cursor);
    assert_eq!(retired.records[2], terminal.records[0]);
    reopened.shutdown().await.unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let snapshot =
        pi_rs_durable::tool_progress::Snapshot::load(&store, attempt.attempt_id).unwrap();
    assert_eq!(
        snapshot.state(),
        &State::Aborted(Some(json!({"text":"later"})))
    );
}

#[tokio::test]
async fn replay_seals_old_attempt_and_completion_seals_fresh_progress() {
    use pi_rs_durable::{
        runtime::Scheduler,
        tool_progress::{Snapshot, State},
    };
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(ProgressTool {
        started: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        host: std::sync::Mutex::new(None),
        fail: false,
    });
    let opts = || Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![RegisteredTool {
            tool: tool.clone(),
            replay: ReplayPolicy::Safe,
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut scheduler = Scheduler::open(&path, opts()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let first = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    // Shutdown interrupts the invocation without recording an abort request.
    scheduler.shutdown().await.unwrap();
    let late = tool.host.lock().unwrap().take().unwrap();
    late.report_progress(json!("late after shutdown"))
        .await
        .unwrap();
    drop(late);
    let mut scheduler = Scheduler::open(&path, opts()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let second = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    let limit = std::num::NonZeroUsize::new(10).unwrap();
    let one = std::num::NonZeroUsize::new(1).unwrap();
    let page = scheduler
        .tool_attempts(id, pi_rs_durable::observer::Cursor(0), one)
        .unwrap();
    assert_eq!(page.records[0].value["attempt"], json!(first));
    assert!(page.has_more);
    let page = scheduler.tool_attempts(id, page.next, one).unwrap();
    assert_eq!(page.records[0].value["attempt"], json!(second));
    assert!(!page.has_more);
    assert!(
        scheduler
            .tool_attempts(id, pi_rs_durable::observer::Cursor(3), one)
            .is_err()
    );
    let old = scheduler
        .tool_progress_events(first.attempt_id, pi_rs_durable::observer::Cursor(0), limit)
        .unwrap();
    assert_eq!(old.records.len(), 2);
    assert_eq!(old.records[0].value["state"]["state"], "running");
    assert_eq!(old.records[1].value["state"]["state"], "aborted");
    let fresh = scheduler
        .tool_progress_events(second.attempt_id, pi_rs_durable::observer::Cursor(0), limit)
        .unwrap();
    assert_eq!(fresh.records.len(), 1);
    assert_eq!(
        fresh.records[0].value["attempt"]["attempt_id"],
        json!(second.attempt_id)
    );
    assert_ne!(first.attempt_id, second.attempt_id);
    assert_eq!(first.operation_id, second.operation_id);
    tool.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let late = tool.host.lock().unwrap().take().unwrap();
    late.report_progress(json!("late after completion"))
        .await
        .unwrap();
    drop(late);
    let done = scheduler
        .tool_progress_events(second.attempt_id, fresh.next, limit)
        .unwrap();
    assert_eq!(done.records.len(), 1);
    assert_eq!(done.records[0].value["state"], json!({"state":"completed"}));
    assert_eq!(
        done.records[0].value["retained_partial"],
        json!({"text":"working"})
    );
    assert!(
        scheduler
            .tool_progress_events(first.attempt_id, old.next, limit)
            .unwrap()
            .records
            .is_empty()
    );
    scheduler.shutdown().await.unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    assert_eq!(
        Snapshot::load(&store, first.attempt_id).unwrap().state(),
        &State::Aborted(Some(json!({"text":"working"})))
    );
    let completed = Snapshot::load(&store, second.attempt_id).unwrap();
    assert_eq!(completed.state(), &State::Completed);
    assert_eq!(
        completed.retained_partial(),
        Some(&json!({"text":"working"}))
    );
}

#[tokio::test]
async fn failed_tool_retains_null_partial_in_snapshot_and_ordered_events() {
    use pi_rs_durable::{
        observer::Cursor,
        runtime::Scheduler,
        tool_progress::{Snapshot, State},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(ProgressTool {
        started: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        host: std::sync::Mutex::new(None),
        fail: true,
    });
    let opts = Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![RegisteredTool {
            tool: tool.clone(),
            replay: ReplayPolicy::Safe,
        }],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut scheduler = Scheduler::open(&path, opts).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let attempt = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    let host = tool.host.lock().unwrap().as_ref().unwrap().clone();
    host.report_progress(serde_json::Value::Null).await.unwrap();
    tool.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    host.report_progress(json!("late")).await.unwrap();
    drop(host);
    drop(tool.host.lock().unwrap().take());
    let events = scheduler
        .tool_progress_events(
            attempt.attempt_id,
            Cursor(0),
            std::num::NonZeroUsize::new(10).unwrap(),
        )
        .unwrap();
    assert_eq!(events.records.len(), 3);
    assert_eq!(events.records[1].value["partial_is_null"], true);
    assert_eq!(events.records[2].value["state"]["state"], "completed");
    assert_eq!(events.records[2].value["partial_is_null"], true);
    scheduler.shutdown().await.unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let snapshot = Snapshot::load(&store, attempt.attempt_id).unwrap();
    assert_eq!(snapshot.state(), &State::Completed);
    assert_eq!(snapshot.retained_partial(), Some(&serde_json::Value::Null));
}

struct StreamedFixture {
    calls: AtomicUsize,
    mode: &'static str,
    started: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    saved: std::sync::Mutex<Option<pi_rs_durable::keyed_tool::StreamOutput>>,
}
#[async_trait]
impl pi_rs_durable::keyed_tool::StreamedTool for StreamedFixture {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(
        &self,
        _: serde_json::Value,
        _: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        _: pi_rs_durable::keyed_tool::KeyedHost,
        output: pi_rs_durable::keyed_tool::StreamOutput,
    ) -> pi_rs_durable::keyed_tool::StreamedReply {
        use pi_rs_durable::keyed_tool::{MAX_STREAMED_OUTPUT_BYTES, StreamedReply};
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.mode != "no_stream" {
            output
                .append(if n == 0 { "first" } else { "second" })
                .await
                .unwrap();
        }
        if self.mode == "chunks" {
            output.append("é").await.unwrap();
        }
        *self.saved.lock().unwrap() = Some(output.clone());
        if self.mode == "replay" {
            self.started.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        if self.mode == "oversize" {
            assert!(
                output
                    .append(&"x".repeat(MAX_STREAMED_OUTPUT_BYTES))
                    .await
                    .is_err()
            );
        }
        if self.mode == "failure" {
            return StreamedReply::Explicit(Outcome::Failed("explicit failure".into()).into());
        }
        StreamedReply::Success {
            output: if self.mode == "empty" {
                Some(String::new())
            } else if self.mode == "override" {
                Some("explicit".into())
            } else {
                None
            },
            state: None,
        }
    }
}
fn stream_options(tool: Arc<StreamedFixture>) -> Options {
    stream_options_with_policy(tool, ReplayPolicy::Safe)
}
fn stream_options_with_policy(tool: Arc<StreamedFixture>, replay: ReplayPolicy) -> Options {
    use pi_rs_durable::keyed_tool::{KeyedToolAdapter, StreamedToolAdapter};
    let adapter = Arc::new(KeyedToolAdapter::new(StreamedToolAdapter(
        SharedStreamedFixture(tool),
    )));
    Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![adapter.register(replay)],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    }
}

#[tokio::test]
async fn interrupted_unsafe_stream_retains_only_committed_attempt_output() {
    use pi_rs_durable::runtime::Scheduler;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = stream_fixture("replay");
    let options = || stream_options_with_policy(tool.clone(), ReplayPolicy::Unsafe);
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let attempt = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    let stale = tool.saved.lock().unwrap().take().unwrap();
    scheduler.shutdown().await.unwrap();
    assert!(stale.append("late").await.is_err());
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert!(
        conversation
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. }
        if content == "first\ntool interrupted and may have partially run\n<harness>\n[error] tool interrupted and may have partially run\n</harness>"))
    );
    assert!(
        conversation
            .tool_results
            .iter()
            .any(|result| result.operation_id == attempt.operation_id && result.is_error)
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    scheduler.shutdown().await.unwrap();
    let scheduler = Scheduler::open(&path, options()).unwrap();
    assert!(scheduler.conversation(id).unwrap().messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content == "first\ntool interrupted and may have partially run\n<harness>\n[error] tool interrupted and may have partially run\n</harness>")));
    scheduler.shutdown().await.unwrap();
}
// Keep the fixture reusable when a scheduler is reopened.
struct SharedStreamedFixture(Arc<StreamedFixture>);
#[async_trait]
impl pi_rs_durable::keyed_tool::StreamedTool for SharedStreamedFixture {
    fn spec(&self) -> ToolSpec {
        self.0.spec()
    }
    async fn invoke(
        &self,
        a: serde_json::Value,
        c: ToolContext,
        s: Option<&pi_rs_core::ExtensionState>,
        h: pi_rs_durable::keyed_tool::KeyedHost,
        o: pi_rs_durable::keyed_tool::StreamOutput,
    ) -> pi_rs_durable::keyed_tool::StreamedReply {
        self.0.invoke(a, c, s, h, o).await
    }
}
fn stream_fixture(mode: &'static str) -> Arc<StreamedFixture> {
    Arc::new(StreamedFixture {
        calls: AtomicUsize::new(0),
        mode,
        started: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        saved: std::sync::Mutex::new(None),
    })
}
#[tokio::test]
async fn streamed_tool_completion_empty_failure_limit_and_reopen() {
    use pi_rs_durable::runtime::Scheduler;
    for (mode, expected) in [
        ("fallback", Some("first")),
        ("no_stream", Some("")),
        ("chunks", Some("firsté")),
        ("override", Some("explicit")),
        ("empty", Some("")),
        (
            "failure",
            Some("Tool failed: explicit failure\n<harness>\n[error] explicit failure\n</harness>"),
        ),
        ("oversize", None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let tool = stream_fixture(mode);
        let mut scheduler = Scheduler::open(&path, stream_options(tool.clone())).unwrap();
        let id = scheduler.create_conversation(config()).unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        if mode != "oversize" {
            tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
                .await
                .unwrap()
                .unwrap();
        } else {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if scheduler.blocked(id).unwrap().is_some() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        let records = scheduler
            .tool_attempts(
                id,
                pi_rs_durable::observer::Cursor(0),
                std::num::NonZeroUsize::new(10).unwrap(),
            )
            .unwrap();
        let attempt: pi_rs_durable::runtime::ToolAttempt =
            serde_json::from_value(records.records[0].value["attempt"].clone()).unwrap();
        let saved = tool.saved.lock().unwrap().take().unwrap();
        assert!(saved.append("late").await.is_err());
        if let Some(expected) = expected {
            assert!(
                scheduler
                    .conversation(id)
                    .unwrap()
                    .messages
                    .iter()
                    .any(|m| matches!(m, Message::Tool { content, .. } if content == expected))
            );
        }
        scheduler.shutdown().await.unwrap();
        let store = durable_store::Store::open(&path).unwrap();
        assert_eq!(
            pi_rs_durable::streamed_output::load(&store, attempt.attempt_id)
                .unwrap()
                .as_deref(),
            match mode {
                "no_stream" => None,
                "chunks" => Some("firsté"),
                _ => Some("first"),
            }
        );
        drop(store);
        let reopened = Scheduler::open(&path, stream_options(tool.clone())).unwrap();
        if let Some(expected) = expected {
            assert!(
                reopened
                    .conversation(id)
                    .unwrap()
                    .messages
                    .iter()
                    .any(|m| matches!(m, Message::Tool { content, .. } if content == expected))
            );
        }
        reopened.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn streamed_tool_replay_is_fenced_by_attempt_and_reopened_result() {
    use pi_rs_durable::{observer::Cursor, runtime::Scheduler};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = stream_fixture("replay");
    let mut scheduler = Scheduler::open(&path, stream_options(tool.clone())).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let first = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    let old = tool.saved.lock().unwrap().take().unwrap();
    scheduler.shutdown().await.unwrap();
    assert!(old.append("stale").await.is_err());
    let mut scheduler = Scheduler::open(&path, stream_options(tool.clone())).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let second = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    assert_ne!(first.attempt_id, second.attempt_id);
    assert_eq!(first.operation_id, second.operation_id);
    assert!(old.append("stale again").await.is_err());
    tool.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    assert!(
        scheduler
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. } if content == "second"))
    );
    assert_eq!(
        scheduler
            .tool_attempts(id, Cursor(0), std::num::NonZeroUsize::new(10).unwrap())
            .unwrap()
            .records
            .len(),
        2
    );
    scheduler.shutdown().await.unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    assert_eq!(
        pi_rs_durable::streamed_output::load(&store, first.attempt_id)
            .unwrap()
            .as_deref(),
        Some("first")
    );
    assert_eq!(
        pi_rs_durable::streamed_output::load(&store, second.attempt_id)
            .unwrap()
            .as_deref(),
        Some("second")
    );
    drop(store);
    let reopened = Scheduler::open(&path, stream_options(tool)).unwrap();
    assert!(
        reopened
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. } if content == "second"))
    );
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupted_unsafe_stream_is_preserved_without_replay() {
    use pi_rs_durable::runtime::Scheduler;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = stream_fixture("replay");
    let options = || {
        let mut options = stream_options(tool.clone());
        options.tools[0].replay = ReplayPolicy::Unsafe;
        options
    };
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), tool.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let attempt = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    scheduler.shutdown().await.unwrap();
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    assert!(
        scheduler
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. } if content.contains("first")))
    );
    scheduler.shutdown().await.unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    assert_eq!(
        pi_rs_durable::streamed_output::load(&store, attempt.attempt_id)
            .unwrap()
            .as_deref(),
        Some("first")
    );
}

#[test]
fn runtime_block_process_child() {
    let Ok(path) = std::env::var("PI_RS_BLOCK_CRASH_DB") else {
        return;
    };
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let mut h = Harness::open_paused(&path, options(model, tool, ReplayPolicy::Unsafe)).unwrap();
    let id = h.create_conversation(config()).unwrap();
    let occurrence = h
        .append_user_blocks(
            id,
            vec![json!({"type":"text","text":"saved","textSignature":"opaque"})],
        )
        .unwrap();
    std::fs::write(format!("{path}.ids"), format!("{id}\n{occurrence}")).unwrap();
    std::process::exit(0);
}

#[test]
fn runtime_block_commit_survives_process_exit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "runtime_block_process_child", "--nocapture"])
        .env("PI_RS_BLOCK_CRASH_DB", &path)
        .status()
        .unwrap();
    assert!(status.success());
    let ids = std::fs::read_to_string(format!("{}.ids", path.display())).unwrap();
    let mut ids = ids.lines();
    let id = ids.next().unwrap().parse().unwrap();
    let occurrence = ids.next().unwrap();
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let mut h = Harness::open_paused(&path, options(model, tool, ReplayPolicy::Unsafe)).unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(c.content_blocks[&0].message_id.to_string(), occurrence);
    assert_eq!(
        c.content_blocks[&0].blocks,
        vec![json!({"type":"text","text":"saved","textSignature":"opaque"})]
    );
    let fork = h.fork(id).unwrap();
    assert_eq!(
        h.conversation(fork).unwrap().content_blocks,
        c.content_blocks
    );
    assert_eq!(h.request_manual_compaction(id, 0, None).unwrap(), None);
    drop(h);
    let model = Arc::new(FakeModel {
        calls: AtomicUsize::new(0),
        fail_first: false,
    });
    let tool = Arc::new(FakeTool {
        calls: AtomicUsize::new(0),
        interrupt: false,
        cancel: None,
    });
    let h = Harness::open_paused(&path, options(model, tool, ReplayPolicy::Unsafe)).unwrap();
    assert_eq!(
        h.conversation(fork).unwrap().content_blocks,
        c.content_blocks
    );
}

struct IncrementalProgressModel;
#[async_trait]
impl Model for IncrementalProgressModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, Error> {
        Ok(stream::unfold(0, |step| async move {
            match step {
                0 => Some((Ok(ModelEvent::Text("x".repeat(3000))), 1)),
                1 => {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    Some((Ok(ModelEvent::Text("🚀".into())), 2))
                }
                2 => {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    Some((
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: None,
                        }),
                        3,
                    ))
                }
                _ => None,
            }
        })
        .boxed())
    }
}

#[tokio::test]
async fn incremental_generation_progress_applies_and_completes() {
    use pi_rs_durable::{
        progress::State,
        runtime::{ProgressHistoryChange, Scheduler},
    };
    use std::{num::NonZeroUsize, time::Duration};
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        model: Arc::new(IncrementalProgressModel),
        tools: vec![],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    let mut watch = scheduler
        .watch_merged_progress_handle(id, None, NonZeroUsize::MIN, Duration::from_millis(1))
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    let mut saw_append = false;
    let mut saw_initial = false;
    let mut saw_completed = false;
    while !saw_completed {
        let page = tokio::time::timeout(Duration::from_secs(10), watch.next_operations())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        for frame in &page.frames {
            if let Some(progress) = &frame.frame.progress {
                assert_eq!(progress.changes.len(), frame.progress.len());
                for (change, patch) in progress.changes.iter().zip(&frame.progress) {
                    let ProgressHistoryChange::Generation { state, .. } = change else {
                        continue;
                    };
                    let previous = patch
                        .previous
                        .as_ref()
                        .map_or(serde_json::Value::Null, |p| json!(p));
                    assert_eq!(
                        apply_progress_operations(previous, &patch.ops),
                        json!(change)
                    );
                    if patch.previous.is_none() {
                        assert_eq!(patch.ops[0][0], "r");
                        saw_initial = true;
                    }
                    saw_append |= patch.ops.iter().any(|op| op[0] == "a" && op[2] == "🚀");
                    if matches!(state.as_ref(), State::Completed) {
                        assert!(
                            matches!(patch.previous, Some(ProgressHistoryChange::Generation { ref state, .. }) if matches!(state.as_ref(), State::Running(_)))
                        );
                        saw_completed = true;
                    }
                }
            }
        }
    }
    assert!(saw_initial && saw_append && saw_completed);
    watch.close();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn fitted_blocks_survive_save_and_reopen_without_refitting() {
    use pi_rs_durable::images::{
        FittedImages, ImageLimits, ImageProcessor, PreparedImage, fit_images,
    };
    struct Processor(AtomicUsize);
    #[async_trait::async_trait]
    impl ImageProcessor for Processor {
        async fn prepare(
            &self,
            _: &[u8],
            _: &str,
            _: ImageLimits,
        ) -> Result<Option<PreparedImage>, String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Some(PreparedImage {
                data: "bmV3".into(),
                mime_type: "image/png".into(),
                resized: None,
                converted_from: None,
            }))
        }
    }
    let processor = Processor(AtomicUsize::new(0));
    let input = vec![
        json!({"type":"text","text":"before"}),
        json!({"type":"image","data":"b2xk","mimeType":"image/png"}),
        json!({"type":"text","text":"after"}),
    ];
    let FittedImages::Fitted { content, .. } =
        fit_images(&input, ImageLimits::default(), &processor)
            .await
            .unwrap()
    else {
        panic!()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let opts = || {
        options(
            Arc::new(FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            }),
            Arc::new(FakeTool {
                calls: AtomicUsize::new(0),
                interrupt: false,
                cancel: None,
            }),
            ReplayPolicy::Unsafe,
        )
    };
    let mut h = Harness::open_paused(&path, opts()).unwrap();
    let id = h.create_conversation(config()).unwrap();
    h.append_user_blocks(id, content.clone()).unwrap();
    drop(h);
    let h = Harness::open_paused(&path, opts()).unwrap();
    assert_eq!(
        h.conversation(id).unwrap().content_blocks[&0].blocks,
        content
    );
    assert_eq!(processor.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bounded_stream_adapter_retains_and_checkpoints_tail() {
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    struct ToolWithTail;
    #[async_trait]
    impl BoundedStreamedTool for ToolWithTail {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            output.append("old\n").await.unwrap();
            output.append_bytes(&[0xf0, 0x9f]).await.unwrap();
            output.append_bytes(&[0x99, 0x82, b'\n']).await.unwrap();
            let snapshot = output.snapshot().await.unwrap();
            assert_eq!(
                (
                    snapshot.text.as_str(),
                    snapshot.dropped_bytes,
                    snapshot.dropped_lines
                ),
                ("🙂\n", 4, 1)
            );
            StreamedReply::Success {
                output: None,
                state: None,
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let options = || Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: ToolWithTail,
                limits: OutputLimits {
                    max_bytes: 32,
                    max_lines: 1,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let cancel = CancellationToken::new();
    let mut harness = Harness::open(&path, options(), &cancel).await.unwrap();
    let id = harness.create_conversation(config()).unwrap();
    harness
        .submit_and_run(id, None, "work".into(), &cancel)
        .await
        .unwrap();
    let conversation = harness.conversation(id).unwrap();
    assert!(
        conversation
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. } if content == "🙂\n<harness>\n[warn] Output truncated to its end: 1 lines, 4 bytes dropped\n</harness>"))
    );
    let attempt = harness
        .tool_attempts(
            id,
            pi_rs_durable::observer::Cursor(0),
            std::num::NonZeroUsize::new(100).unwrap(),
        )
        .unwrap();
    assert!(!attempt.records.is_empty());
    drop(harness);
    let reopened = Harness::open_paused(&path, options()).unwrap();
    assert!(
        reopened
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, .. } if content == "🙂\n<harness>\n[warn] Output truncated to its end: 1 lines, 4 bytes dropped\n</harness>"))
    );
}

#[tokio::test]
async fn interrupted_bounded_stream_recovers_committed_tail_without_replay() {
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use pi_rs_durable::runtime::Scheduler;
    struct Interrupted(Arc<AtomicUsize>, Arc<tokio::sync::Semaphore>);
    #[async_trait]
    impl BoundedStreamedTool for Interrupted {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            self.0.fetch_add(1, Ordering::SeqCst);
            output.append("old\nlast").await.unwrap();
            self.1.add_permits(1);
            std::future::pending().await
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let options = || Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: Interrupted(calls.clone(), started.clone()),
                limits: OutputLimits {
                    max_bytes: 32,
                    max_lines: 1,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    scheduler.shutdown().await.unwrap();
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(scheduler.conversation(id).unwrap().messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content == "last\ntool interrupted and may have partially run\n<harness>\n[error] tool interrupted and may have partially run\n[warn] Output truncated: 1 lines, 4 bytes dropped\n</harness>")));
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupted_bounded_stream_restores_partial_utf8_and_truncation_diagnostic() {
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, OutputSkip, Retain};
    use pi_rs_durable::runtime::Scheduler;
    struct ToolWithSkip {
        calls: Arc<AtomicUsize>,
        started: Arc<tokio::sync::Semaphore>,
        saved: Arc<std::sync::Mutex<Option<BoundedStreamOutput>>>,
    }
    #[async_trait]
    impl BoundedStreamedTool for ToolWithSkip {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            self.calls.fetch_add(1, Ordering::SeqCst);
            output
                .append_skipped(
                    "one\ntwo\nlast",
                    OutputSkip {
                        bytes: 4,
                        newlines: 1,
                        ends_with_newline: true,
                    },
                )
                .await
                .unwrap();
            output.append_bytes(&[0xf0, 0x9f]).await.unwrap();
            *self.saved.lock().unwrap() = Some(output);
            self.started.add_permits(1);
            std::future::pending().await
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let saved = Arc::new(std::sync::Mutex::new(None));
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let options = || Options {
        model: Arc::new(RecordingModel {
            inner: FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            },
            observed_tools: observed.clone(),
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: ToolWithSkip {
                    calls: calls.clone(),
                    started: started.clone(),
                    saved: saved.clone(),
                },
                limits: OutputLimits {
                    max_bytes: 32,
                    max_lines: 1,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let attempt = scheduler.conversation(id).unwrap().tool_attempt().unwrap();
    let stale = saved.lock().unwrap().take().unwrap();
    scheduler.shutdown().await.unwrap();
    assert!(stale.append_bytes(&[0x99, 0x82]).await.is_err());
    assert!(
        stale
            .append_skipped(
                "x\ny\n",
                OutputSkip {
                    bytes: 2,
                    newlines: 1,
                    ends_with_newline: true
                }
            )
            .await
            .is_err()
    );
    let store = durable_store::Store::open(&path).unwrap();
    let checkpoint = pi_rs_durable::streamed_output::load_checkpoint(&store, attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.pending_utf8, vec![0xf0, 0x9f]);
    assert_eq!(checkpoint.current.text, "last");
    assert_eq!(checkpoint.finished.text, "last�");
    assert_eq!(
        (
            checkpoint.finished.dropped_bytes,
            checkpoint.finished.dropped_lines
        ),
        (12, 3)
    );
    drop(store);
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert!(conversation.messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content == "last�\ntool interrupted and may have partially run\n<harness>\n[error] tool interrupted and may have partially run\n[warn] Output truncated: 3 lines, 12 bytes dropped\n</harness>")));
    assert!(
        conversation
            .tool_results
            .iter()
            .filter(|r| r.operation_id == attempt.operation_id)
            .flat_map(|r| &r.diagnostics)
            .any(|d| d.code.as_deref() == Some("truncated")
                && d.message == "Output truncated: 3 lines, 12 bytes dropped")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let messages = observed.lock().unwrap().clone();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].matches("Output truncated:").count(), 1);
    assert!(messages[0].contains("[warn] Output truncated: 3 lines, 12 bytes dropped"));
    scheduler.shutdown().await.unwrap();
    let reopened = Scheduler::open(&path, options()).unwrap();
    let recovered = reopened.conversation(id).unwrap();
    let message = recovered
        .messages
        .iter()
        .find_map(|m| match m {
            Message::Tool { content, .. } => Some(content),
            _ => None,
        })
        .unwrap();
    assert_eq!(message.matches("Output truncated:").count(), 1);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_success_diagnostic_respects_output_selection_and_hooks() {
    use pi_rs_durable::extension::{
        Context, Extension, Hook, ToolBlockResult, ToolCall as HookCall, ToolResult,
    };
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    struct Bounded {
        explicit: bool,
        retain: Retain,
        no_drop: bool,
    }
    #[async_trait]
    impl BoundedStreamedTool for Bounded {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            output
                .append(if self.no_drop { "new\n" } else { "old\nnew\n" })
                .await
                .unwrap();
            StreamedReply::Success {
                output: self.explicit.then(|| {
                    match self.retain {
                        Retain::Head => "old\n",
                        Retain::Tail => "new\n",
                    }
                    .into()
                }),
                state: None,
            }
        }
    }
    struct OutputHook {
        kind: &'static str,
        seen: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Hook for OutputHook {
        async fn after_tool(
            &self,
            _: &HookCall,
            result: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<Option<serde_json::Value>, String> {
            if self.kind == "legacy-same" {
                return Ok(Some(result.clone()));
            }
            Ok((self.kind == "legacy-replace").then(|| json!("replacement")))
        }
        fn supports_runtime_tool_blocks(&self) -> bool {
            matches!(
                self.kind,
                "blocks-replace" | "blocks-same" | "blocks-default"
            )
        }
        async fn after_tool_blocks(
            &self,
            _: &HookCall,
            result: &ToolBlockResult,
            _: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            let mut replacement = result.clone();
            if self.kind == "blocks-default" {
                replacement
                    .diagnostics
                    .push(pi_rs_durable::runtime::ToolDiagnostic {
                        severity: pi_rs_durable::runtime::DiagnosticSeverity::Info,
                        message: "block metadata".into(),
                        code: None,
                    });
            }
            if self.kind == "blocks-replace" {
                replacement.output = vec![json!({"type":"text", "text":"replacement"})];
            }
            Ok(Some(replacement))
        }
        async fn after_tool_blocks_with_provenance(
            &self,
            call: &HookCall,
            result: &ToolBlockResult,
            nested: bool,
            ctx: &Context<'_>,
        ) -> Result<Option<(ToolBlockResult, pi_rs_durable::extension::OutputProvenance)>, String>
        {
            use pi_rs_durable::extension::OutputProvenance;
            Ok(self
                .after_tool_blocks(call, result, nested, ctx)
                .await?
                .map(|value| {
                    (
                        value,
                        if self.kind == "blocks-same" {
                            OutputProvenance::Replaced
                        } else {
                            OutputProvenance::Infer
                        },
                    )
                }))
        }
        async fn after_tool_result_with_provenance(
            &self,
            call: &HookCall,
            result: &ToolResult,
            ctx: &Context<'_>,
        ) -> Result<Option<(ToolResult, pi_rs_durable::extension::OutputProvenance)>, String>
        {
            use pi_rs_durable::extension::OutputProvenance;
            Ok(self
                .after_tool_result(call, result, ctx)
                .await?
                .map(|value| {
                    (
                        value,
                        if self.kind == "rich-same" {
                            OutputProvenance::Replaced
                        } else {
                            OutputProvenance::Infer
                        },
                    )
                }))
        }
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            assert!(
                !result
                    .diagnostics
                    .iter()
                    .any(|d| d.code.as_deref() == Some("truncated"))
            );
            self.seen.fetch_add(1, Ordering::SeqCst);
            if self.kind == "metadata-only" || self.kind == "rich-same" {
                return Ok(Some(result.clone()));
            }
            if self.kind == "flag-only" {
                let mut r = result.clone();
                r.is_error = true;
                return Ok(Some(r));
            }
            if self.kind == "result-replace" {
                let mut r = result.clone();
                r.output = "replacement".into();
                return Ok(Some(r));
            }
            Ok(None)
        }
    }
    for (retain, explicit, kind, expected) in [
        (Retain::Head, false, "none", true),
        (Retain::Tail, false, "metadata-only", true),
        (Retain::Tail, false, "rich-same", false),
        (Retain::Tail, false, "blocks-same", false),
        (Retain::Tail, false, "blocks-default", true),
        (Retain::Tail, false, "flag-only", true),
        (Retain::Tail, false, "legacy-replace", false),
        (Retain::Tail, false, "legacy-same", false),
        (Retain::Tail, false, "blocks-replace", false),
        (Retain::Tail, false, "result-replace", false),
        (Retain::Tail, true, "none", false),
        (Retain::Tail, false, "no-drop", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let seen = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || Options {
            model: Arc::new(RecordingModel {
                inner: FakeModel {
                    calls: AtomicUsize::new(0),
                    fail_first: false,
                },
                observed_tools: observed.clone(),
            }),
            tools: vec![
                Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                    tool: Bounded {
                        explicit,
                        retain,
                        no_drop: kind == "no-drop",
                    },
                    limits: OutputLimits {
                        max_bytes: 32,
                        max_lines: 1,
                        retain,
                    },
                }))
                .register(ReplayPolicy::Unsafe),
            ],
            restart_limit: 5,
            max_turns: 8,
            uncertain_policy: UncertainPolicy::InterruptedResult,
        };
        let cancel = CancellationToken::new();
        let mut harness = Harness::open(&path, options(), &cancel).await.unwrap();
        harness
            .install_extension(Extension {
                name: "check".into(),
                hooks: vec![Arc::new(OutputHook {
                    kind,
                    seen: seen.clone(),
                })],
                ..Default::default()
            })
            .unwrap();
        let id = harness.create_conversation(config()).unwrap();
        harness.select_extensions(id, vec!["check".into()]).unwrap();
        harness
            .submit_and_run(id, None, "work".into(), &cancel)
            .await
            .unwrap();
        let conversation = harness.conversation(id).unwrap();
        let metadata = conversation.tool_results.last().unwrap();
        let diagnostics: Vec<_> = metadata
            .diagnostics
            .iter()
            .filter(|d| d.code.as_deref() == Some("truncated"))
            .collect();
        assert_eq!(
            diagnostics.len(),
            usize::from(expected),
            "{retain:?} {explicit} {kind}"
        );
        if expected {
            assert_eq!(
                diagnostics[0].message,
                format!(
                    "Output truncated to its {}: 1 lines, 4 bytes dropped",
                    if retain == Retain::Head {
                        "beginning"
                    } else {
                        "end"
                    }
                )
            );
        }
        let base = if kind.ends_with("replace") {
            "replacement"
        } else if retain == Retain::Head {
            "old\n"
        } else {
            "new\n"
        };
        let mut content = base.to_owned();
        if expected {
            if !content.ends_with('\n') {
                content.push('\n');
            }
            content.push_str(&format!("<harness>\n{}[warn] Output truncated to its {}: 1 lines, 4 bytes dropped\n</harness>", if kind == "blocks-default" { "[info] block metadata\n" } else { "" }, if retain == Retain::Head { "beginning" } else { "end" }));
        }
        let actual_model = observed.lock().unwrap().clone();
        assert_eq!(actual_model, vec![content.clone()]);
        assert_eq!(
            actual_model[0].matches("Output truncated").count(),
            usize::from(expected)
        );
        assert!(
            conversation
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content: actual, .. } if actual == &content))
        );
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        drop(harness);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        assert_eq!(
            reopened
                .conversation(id)
                .unwrap()
                .tool_results
                .last()
                .unwrap()
                .diagnostics
                .iter()
                .filter(|d| d.code.as_deref() == Some("truncated"))
                .count(),
            usize::from(expected)
        );
    }
}

#[tokio::test]
async fn bounded_success_abort_before_hook_does_not_publish_truncation() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall};
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use pi_rs_durable::runtime::Scheduler;
    struct Bounded;
    #[async_trait]
    impl BoundedStreamedTool for Bounded {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            host.diagnostic(pi_rs_durable::runtime::ToolDiagnostic {
                severity: pi_rs_durable::runtime::DiagnosticSeverity::Warn,
                message: "private diagnostic".into(),
                code: None,
            })
            .unwrap();
            output.append("old\nnew\n").await.unwrap();
            StreamedReply::Success {
                output: None,
                state: None,
            }
        }
    }
    struct Park(Arc<tokio::sync::Semaphore>);
    #[async_trait]
    impl Hook for Park {
        async fn after_tool(
            &self,
            _: &HookCall,
            _: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<Option<serde_json::Value>, String> {
            self.0.add_permits(1);
            std::future::pending().await
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let opts = Options {
        model: Arc::new(FakeModel {
            calls: AtomicUsize::new(0),
            fail_first: false,
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: Bounded,
                limits: OutputLimits {
                    max_bytes: 32,
                    max_lines: 1,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut scheduler = Scheduler::open(dir.path().join("db"), opts).unwrap();
    scheduler
        .install_extension(Extension {
            name: "park".into(),
            hooks: vec![Arc::new(Park(entered.clone()))],
            ..Default::default()
        })
        .unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler
        .select_extensions(id, vec!["park".into()])
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    scheduler.abort_and_wait(id).await.unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert!(conversation.tool_results.iter().all(|result| {
        result
            .diagnostics
            .iter()
            .all(|d| d.code.as_deref() != Some("truncated"))
    }));
    assert!(conversation.messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content.starts_with("tool result unavailable after abort before hooks"))));
    assert!(!format!("{:?}", conversation.messages).contains("private diagnostic"));
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupted_stream_hook_replacement_controls_model_warning_after_reopen() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall, ToolResult};
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use pi_rs_durable::runtime::Scheduler;
    struct Interrupted(Arc<tokio::sync::Semaphore>);
    #[async_trait]
    impl BoundedStreamedTool for Interrupted {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            output.append("old\nlast").await.unwrap();
            self.0.add_permits(1);
            std::future::pending().await
        }
    }
    struct Rewrite(bool);
    #[async_trait]
    impl Hook for Rewrite {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            value: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            assert!(
                !value
                    .diagnostics
                    .iter()
                    .any(|d| d.code.as_deref() == Some("truncated"))
            );
            if self.0 {
                let mut value = value.clone();
                value.output = "replaced".into();
                Ok(Some(value))
            } else {
                Ok(None)
            }
        }
    }
    for replace in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let started = Arc::new(tokio::sync::Semaphore::new(0));
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || Options {
            model: Arc::new(RecordingModel {
                inner: FakeModel {
                    calls: AtomicUsize::new(0),
                    fail_first: false,
                },
                observed_tools: observed.clone(),
            }),
            tools: vec![
                Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                    tool: Interrupted(started.clone()),
                    limits: OutputLimits {
                        max_bytes: 32,
                        max_lines: 1,
                        retain: Retain::Tail,
                    },
                }))
                .register(ReplayPolicy::Unsafe),
            ],
            restart_limit: 5,
            max_turns: 8,
            uncertain_policy: UncertainPolicy::InterruptedResult,
        };
        let extension = || Extension {
            name: "rewrite".into(),
            hooks: vec![Arc::new(Rewrite(replace))],
            ..Default::default()
        };
        let mut scheduler = Scheduler::open(&path, options()).unwrap();
        scheduler.install_extension(extension()).unwrap();
        let id = scheduler.create_conversation(config()).unwrap();
        scheduler
            .select_extensions(id, vec!["rewrite".into()])
            .unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        scheduler.shutdown().await.unwrap();
        let mut harness = Harness::open_paused(&path, options()).unwrap();
        harness.install_extension(extension()).unwrap();
        harness.resume(&CancellationToken::new()).await.unwrap();
        let messages = observed.lock().unwrap().clone();
        assert_eq!(messages.len(), 1);
        if replace {
            assert_eq!(messages[0], "replaced");
            assert!(
                harness
                    .conversation(id)
                    .unwrap()
                    .tool_results
                    .iter()
                    .all(|m| m
                        .diagnostics
                        .iter()
                        .all(|d| d.code.as_deref() != Some("truncated")))
            );
        } else {
            assert_eq!(
                messages[0],
                "last\ntool interrupted and may have partially run\n<harness>\n[error] tool interrupted and may have partially run\n[warn] Output truncated: 1 lines, 4 bytes dropped\n</harness>"
            );
            assert_eq!(messages[0].matches("Output truncated:").count(), 1);
        }
        drop(harness);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        let conversation = reopened.conversation(id).unwrap();
        let result = conversation
            .messages
            .iter()
            .find_map(|m| match m {
                Message::Tool { content, .. } => Some(content),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            result.matches("Output truncated:").count(),
            usize::from(!replace)
        );
    }
}

#[tokio::test]
async fn bounded_explicit_output_and_hook_replacements_reach_model() {
    use pi_rs_durable::extension::{
        Context, Extension, Hook, ToolBlockResult, ToolCall as HookCall, ToolResult,
    };
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    struct Explicit {
        mode: &'static str,
    }
    #[async_trait]
    impl BoundedStreamedTool for Explicit {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            output: BoundedStreamOutput,
        ) -> StreamedReply {
            output.append("discard\nseed\nlast\n").await.unwrap();
            match self.mode {
                "same" => StreamedReply::Success {
                    output: Some("seed\nlast\n".into()),
                    state: None,
                },
                "reply" => {
                    StreamedReply::Explicit(Outcome::Succeeded("aa\nbb\ncc\n".into()).into())
                }
                "failed" => StreamedReply::Explicit(Outcome::Failed("aa\nbb\ncc\n".into()).into()),
                "empty" => StreamedReply::Success {
                    output: Some(String::new()),
                    state: None,
                },
                "utf8" => StreamedReply::Success {
                    output: Some("ééé".into()),
                    state: None,
                },
                "fallback" => StreamedReply::Success {
                    output: None,
                    state: None,
                },
                _ => StreamedReply::Success {
                    output: Some("aa\nbb\ncc\n".into()),
                    state: None,
                },
            }
        }
    }
    struct Rewrite(&'static str);
    #[async_trait]
    impl Hook for Rewrite {
        async fn after_tool(
            &self,
            _: &HookCall,
            result: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<Option<serde_json::Value>, String> {
            if self.0 == "legacy" {
                assert_eq!(result.as_str(), Some("aa\nbb\ncc\n"));
                return Ok(Some(json!("x\ny\nz\n")));
            }
            Ok(None)
        }
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            if self.0 == "result" {
                let mut result = result.clone();
                result.output = "x\ny\nz\n".into();
                return Ok(Some(result));
            }
            Ok(None)
        }
        fn supports_runtime_tool_blocks(&self) -> bool {
            self.0 == "blocks"
        }
        async fn after_tool_blocks(
            &self,
            _: &HookCall,
            result: &ToolBlockResult,
            _: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            let mut result = result.clone();
            result.output = vec![json!({"type":"text", "text":"x\ny\nz\n"})];
            Ok(Some(result))
        }
    }
    for (retain, mode, hook, expected_text, expected_warning) in [
        (
            Retain::Head,
            "explicit",
            "none",
            "aa\nbb\n",
            Some("beginning: 1 lines, 3 bytes dropped"),
        ),
        (
            Retain::Tail,
            "explicit",
            "none",
            "bb\ncc\n",
            Some("end: 1 lines, 3 bytes dropped"),
        ),
        (
            Retain::Tail,
            "reply",
            "none",
            "bb\ncc\n",
            Some("end: 1 lines, 3 bytes dropped"),
        ),
        (
            Retain::Tail,
            "failed",
            "none",
            "bb\ncc\n",
            Some("end: 1 lines, 16 bytes dropped"),
        ),
        (Retain::Tail, "same", "none", "seed\nlast\n", None),
        (Retain::Tail, "empty", "none", "", None),
        (
            Retain::Head,
            "utf8",
            "none",
            "éé",
            Some("beginning: 0 lines, 2 bytes dropped"),
        ),
        (
            Retain::Tail,
            "utf8",
            "none",
            "éé",
            Some("end: 0 lines, 2 bytes dropped"),
        ),
        (
            Retain::Tail,
            "explicit",
            "legacy",
            "y\nz\n",
            Some("end: 1 lines, 2 bytes dropped"),
        ),
        (
            Retain::Tail,
            "fallback",
            "result",
            "y\nz\n",
            Some("end: 1 lines, 2 bytes dropped"),
        ),
        (
            Retain::Tail,
            "fallback",
            "blocks",
            "y\nz\n",
            Some("end: 1 lines, 2 bytes dropped"),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || Options {
            model: Arc::new(RecordingModel {
                inner: FakeModel {
                    calls: AtomicUsize::new(0),
                    fail_first: false,
                },
                observed_tools: observed.clone(),
            }),
            tools: vec![
                Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                    tool: Explicit { mode },
                    limits: OutputLimits {
                        max_bytes: if mode == "utf8" { 5 } else { 64 },
                        max_lines: 2,
                        retain,
                    },
                }))
                .register(ReplayPolicy::Unsafe),
            ],
            restart_limit: 5,
            max_turns: 8,
            uncertain_policy: UncertainPolicy::InterruptedResult,
        };
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(Extension {
            name: "rewrite".into(),
            hooks: vec![Arc::new(Rewrite(hook))],
            ..Default::default()
        })
        .unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["rewrite".into()]).unwrap();
        h.submit_and_run(id, None, "work".into(), &cancel)
            .await
            .unwrap();
        let mut diagnostic_lines = Vec::new();
        if let Some(warning) = expected_warning {
            diagnostic_lines.push(format!("[warn] Output truncated to its {warning}"));
        }
        let expected = if diagnostic_lines.is_empty() {
            expected_text.to_owned()
        } else {
            format!(
                "{expected_text}{}<harness>\n{}\n</harness>",
                if expected_text.is_empty() || expected_text.ends_with('\n') {
                    ""
                } else {
                    "\n"
                },
                diagnostic_lines.join("\n")
            )
        };
        assert_eq!(
            *observed.lock().unwrap(),
            vec![expected.clone()],
            "{retain:?} {mode} {hook}"
        );
        let c = h.conversation(id).unwrap();
        let diagnostics = &c.tool_results.last().unwrap().diagnostics;
        assert_eq!(
            diagnostics
                .iter()
                .filter(|d| d.code.as_deref() == Some("truncated"))
                .count(),
            usize::from(expected_warning.is_some())
        );
        drop(h);
        let h = Harness::open_paused(&path, options()).unwrap();
        assert!(
            h.conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content, .. } if content == &expected))
        );
    }
}

#[tokio::test]
async fn bounded_explicit_output_survives_hook_process_crash() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall};
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    struct ToolOnce(Arc<AtomicUsize>);
    #[async_trait]
    impl BoundedStreamedTool for ToolOnce {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            _: BoundedStreamOutput,
        ) -> StreamedReply {
            self.0.fetch_add(1, Ordering::SeqCst);
            StreamedReply::Success {
                output: Some("aa\nbb\ncc\n".into()),
                state: None,
            }
        }
    }
    struct CrashOrReplace(bool);
    #[async_trait]
    impl Hook for CrashOrReplace {
        async fn after_tool(
            &self,
            _: &HookCall,
            result: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<Option<serde_json::Value>, String> {
            assert_eq!(result.as_str(), Some("aa\nbb\ncc\n"));
            if self.0 {
                std::process::abort();
            }
            Ok(Some(json!("x\ny\nz\n")))
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let options = || Options {
        model: Arc::new(RecordingModel {
            inner: FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            },
            observed_tools: observed.clone(),
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: ToolOnce(calls.clone()),
                limits: OutputLimits {
                    max_bytes: 64,
                    max_lines: 2,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let extension = |crash| Extension {
        name: "crash-hook".into(),
        hooks: vec![Arc::new(CrashOrReplace(crash))],
        ..Default::default()
    };
    if let Some(path) = std::env::var_os("PI_BOUNDED_EXPLICIT_CRASH_PATH") {
        let cancel = CancellationToken::new();
        let mut h = Harness::open(path, options(), &cancel).await.unwrap();
        h.install_extension(extension(true)).unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["crash-hook".into()]).unwrap();
        h.submit_and_run(id, None, "work".into(), &cancel)
            .await
            .unwrap();
        panic!("hook did not crash");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "bounded_explicit_output_survives_hook_process_crash",
            "--nocapture",
        ])
        .env("PI_BOUNDED_EXPLICIT_CRASH_PATH", &path)
        .status()
        .unwrap();
    assert!(!status.success());
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_extension(extension(false)).unwrap();
    h.resume(&CancellationToken::new()).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let messages = observed.lock().unwrap().clone();
    assert_eq!(
        messages,
        vec![
            "y\nz\n<harness>\n[warn] Output truncated to its end: 1 lines, 2 bytes dropped\n</harness>"
        ]
    );
}

#[tokio::test]
async fn huge_unsafe_explicit_result_is_bounded_before_hook_crash() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall};
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, MAX_PENDING_EXPLICIT_BYTES, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use std::io::Write;
    struct Huge(std::path::PathBuf);
    #[async_trait]
    impl BoundedStreamedTool for Huge {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            _: BoundedStreamOutput,
        ) -> StreamedReply {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.0)
                .unwrap()
                .write_all(b"x")
                .unwrap();
            StreamedReply::Success {
                output: Some("x".repeat(MAX_PENDING_EXPLICIT_BYTES + 2048)),
                state: None,
            }
        }
    }
    struct Crash(bool);
    #[async_trait]
    impl Hook for Crash {
        async fn after_tool(
            &self,
            _: &HookCall,
            result: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<Option<serde_json::Value>, String> {
            assert_eq!(result.as_str().unwrap().len(), 64);
            if self.0 {
                std::process::abort();
            }
            Ok(None)
        }
    }
    let inherited = std::env::var_os("PI_HUGE_EXPLICIT_CRASH_PATH");
    let dir = tempfile::tempdir().unwrap();
    let path = inherited
        .as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.path().join("db"));
    let effect = path.with_extension("effects");
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let options = || Options {
        model: Arc::new(RecordingModel {
            inner: FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            },
            observed_tools: observed.clone(),
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: Huge(effect.clone()),
                limits: OutputLimits {
                    max_bytes: 64,
                    max_lines: 2,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let extension = |crash| Extension {
        name: "huge-hook".into(),
        hooks: vec![Arc::new(Crash(crash))],
        ..Default::default()
    };
    if inherited.is_some() {
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(extension(true)).unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["huge-hook".into()]).unwrap();
        h.submit_and_run(id, None, "work".into(), &cancel)
            .await
            .unwrap();
        panic!("hook did not crash");
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "huge_unsafe_explicit_result_is_bounded_before_hook_crash",
            "--nocapture",
        ])
        .env("PI_HUGE_EXPLICIT_CRASH_PATH", &path)
        .status()
        .unwrap();
    assert!(!status.success());
    assert_eq!(std::fs::read(&effect).unwrap(), b"x");
    let store = durable_store::Store::open(&path).unwrap();
    let records = store.list(b"runtime/conversation/").unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records[0].1.value.len() < 32 * 1024,
        "oversized pending conversation"
    );
    drop(store);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_extension(extension(false)).unwrap();
    h.resume(&CancellationToken::new()).await.unwrap();
    assert_eq!(std::fs::read(&effect).unwrap(), b"x");
    let messages = observed.lock().unwrap().clone();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].matches("Output truncated").count(), 1);
    assert!(messages[0].contains(&format!(
        "[warn] Output truncated to its end: 0 lines, {} bytes dropped",
        MAX_PENDING_EXPLICIT_BYTES + 2048 - 64
    )));
}

#[tokio::test]
async fn failed_output_bound_survives_hook_process_crash() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall};
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use std::io::Write;
    struct Huge(std::path::PathBuf);
    #[async_trait]
    impl BoundedStreamedTool for Huge {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            _: BoundedStreamOutput,
        ) -> StreamedReply {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.0)
                .unwrap()
                .write_all(b"x")
                .unwrap();
            StreamedReply::Explicit(Outcome::Failed("secret".repeat(9000)).into())
        }
    }
    struct Crash(bool);
    #[async_trait]
    impl Hook for Crash {
        async fn after_tool(
            &self,
            _: &HookCall,
            result: &serde_json::Value,
            _: &Context<'_>,
        ) -> Result<Option<serde_json::Value>, String> {
            assert!(result.as_str().unwrap().len() > 50_000);
            if self.0 {
                std::process::abort();
            }
            Ok(None)
        }
    }
    let inherited = std::env::var_os("PI_FAILED_BOUND_CRASH_PATH");
    let dir = tempfile::tempdir().unwrap();
    let path = inherited
        .as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.path().join("db"));
    let effect = path.with_extension("effects");
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let options = || Options {
        model: Arc::new(RecordingModel {
            inner: FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            },
            observed_tools: observed.clone(),
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: Huge(effect.clone()),
                limits: OutputLimits {
                    max_bytes: 10,
                    max_lines: 2,
                    retain: Retain::Tail,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 5,
        max_turns: 8,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let extension = |crash| Extension {
        name: "huge-hook".into(),
        hooks: vec![Arc::new(Crash(crash))],
        ..Default::default()
    };
    if inherited.is_some() {
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(extension(true)).unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["huge-hook".into()]).unwrap();
        h.submit_and_run(id, None, "work".into(), &cancel)
            .await
            .unwrap();
        panic!("hook did not crash");
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "failed_output_bound_survives_hook_process_crash",
            "--nocapture",
        ])
        .env("PI_FAILED_BOUND_CRASH_PATH", &path)
        .status()
        .unwrap();
    assert!(!status.success());
    assert_eq!(std::fs::read(&effect).unwrap(), b"x");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_extension(extension(false)).unwrap();
    h.resume(&CancellationToken::new()).await.unwrap();
    assert_eq!(std::fs::read(&effect).unwrap(), b"x");
    let messages = observed.lock().unwrap().clone();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].matches("Output truncated").count(), 1);
    assert!(messages[0].len() < 256);
    assert!(!messages[0].contains(&"secret".repeat(100)));
}

#[tokio::test]
async fn tool_diagnostics_reach_model_after_hooks_without_leaking_nested_or_redacted_data() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall, ToolResult};
    use pi_rs_durable::keyed_tool::{KeyedHost, KeyedTool, KeyedToolAdapter};
    use pi_rs_durable::runtime::{DiagnosticSeverity, ToolDiagnostic};
    fn diag(severity: DiagnosticSeverity, message: &str) -> ToolDiagnostic {
        ToolDiagnostic {
            severity,
            message: message.into(),
            code: None,
        }
    }
    struct Reporter {
        nested: bool,
        child: bool,
    }
    #[async_trait]
    impl KeyedTool for Reporter {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: if self.child { "child" } else { "test" }.into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: KeyedHost,
        ) -> pi_rs_core::ToolReply {
            if self.child {
                host.diagnostic(diag(DiagnosticSeverity::Warn, "child private"))
                    .unwrap();
                return Outcome::Succeeded("child".into()).into();
            }
            if self.nested {
                let child = host
                    .call_keyed_with_diagnostics("child", "child", json!({}))
                    .await;
                assert_eq!(child.diagnostics.len(), 1);
                host.diagnostic(diag(DiagnosticSeverity::Info, "parent only"))
                    .unwrap();
                return Outcome::Succeeded("parent".into()).into();
            }
            host.diagnostic(diag(DiagnosticSeverity::Info, "started"))
                .unwrap();
            host.diagnostic_keyed("same", diag(DiagnosticSeverity::Warn, "private warning"))
                .unwrap();
            host.diagnostic_keyed("same", diag(DiagnosticSeverity::Warn, "private warning"))
                .unwrap();
            Outcome::Failed("failed".into()).into()
        }
    }
    struct Rewrite(bool);
    #[async_trait]
    impl Hook for Rewrite {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            if !self.0 {
                return Ok(None);
            }
            let mut result = result.clone();
            result.output = "safe".into();
            result.diagnostics = vec![diag(DiagnosticSeverity::Warn, "safe warning")];
            Ok(Some(result))
        }
    }
    for (nested, rewrite) in [(false, false), (false, true), (true, false)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || {
            let mut tools = vec![
                Arc::new(KeyedToolAdapter::new(Reporter {
                    nested,
                    child: false,
                }))
                .register(ReplayPolicy::Unsafe),
            ];
            if nested {
                tools.push(
                    Arc::new(KeyedToolAdapter::new(Reporter {
                        nested: false,
                        child: true,
                    }))
                    .register(ReplayPolicy::Unsafe),
                );
            }
            Options {
                model: Arc::new(RecordingModel {
                    inner: FakeModel {
                        calls: AtomicUsize::new(0),
                        fail_first: false,
                    },
                    observed_tools: observed.clone(),
                }),
                tools,
                restart_limit: 5,
                max_turns: 8,
                uncertain_policy: UncertainPolicy::InterruptedResult,
            }
        };
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_extension(Extension {
            name: "rewrite".into(),
            hooks: vec![Arc::new(Rewrite(rewrite))],
            ..Default::default()
        })
        .unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["rewrite".into()]).unwrap();
        h.submit_and_run(id, None, "work".into(), &CancellationToken::new())
            .await
            .unwrap();
        let model = observed.lock().unwrap().clone();
        assert_eq!(model.len(), 1);
        let expected = if nested {
            "parent\n<harness>\n[info] parent only\n</harness>"
        } else if rewrite {
            "safe\n<harness>\n[warn] safe warning\n</harness>"
        } else {
            "Tool failed: failed\n<harness>\n[info] started\n[warn] private warning\n[error] failed\n</harness>"
        };
        assert_eq!(model[0], expected);
        assert_eq!(
            model[0].matches("private warning").count(),
            usize::from(!nested && !rewrite)
        );
        assert!(!model[0].contains("child private"));
        drop(h);
        let h = Harness::open_paused(&path, options()).unwrap();
        let c = h.conversation(id).unwrap();
        let stored = c
            .messages
            .iter()
            .find_map(|m| match m {
                Message::Tool { content, .. } => Some(content),
                _ => None,
            })
            .unwrap();
        assert_eq!(stored, expected);
        assert_eq!(stored.matches("<harness>").count(), 1);
    }
}

#[tokio::test]
async fn bounded_errors_and_hook_redactions_do_not_leak_derived_diagnostics_to_model() {
    use pi_rs_durable::extension::{
        Context, Extension, Hook, ToolBlockResult, ToolCall as HookCall, ToolResult,
    };
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    struct Tool {
        huge: bool,
        skipped: bool,
    }
    #[async_trait]
    impl BoundedStreamedTool for Tool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: KeyedHost,
            _: BoundedStreamOutput,
        ) -> StreamedReply {
            let reason = if self.huge {
                "secret".repeat(9000)
            } else {
                "sensitive failure reason".into()
            };
            StreamedReply::Explicit(
                if self.skipped {
                    Outcome::Skipped(reason)
                } else {
                    Outcome::Failed(reason)
                }
                .into(),
            )
        }
    }
    struct Redact(&'static str);
    #[async_trait]
    impl Hook for Redact {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            if self.0 != "rich" {
                return Ok(None);
            }
            let mut result = result.clone();
            result.output = "redacted".into();
            Ok(Some(result))
        }
        fn supports_runtime_tool_blocks(&self) -> bool {
            self.0 == "blocks"
        }
        async fn after_tool_blocks(
            &self,
            _: &HookCall,
            result: &ToolBlockResult,
            _: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            let mut result = result.clone();
            result.output = vec![json!({"type":"text","text":"redacted"})];
            Ok(Some(result))
        }
    }
    for (huge, skipped, hook) in [
        (true, false, "none"),
        (true, true, "none"),
        (false, false, "rich"),
        (false, false, "blocks"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || Options {
            model: Arc::new(RecordingModel {
                inner: FakeModel {
                    calls: AtomicUsize::new(0),
                    fail_first: false,
                },
                observed_tools: observed.clone(),
            }),
            tools: vec![
                Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                    tool: Tool { huge, skipped },
                    limits: OutputLimits {
                        max_bytes: if huge { 10 } else { 128 },
                        max_lines: 100,
                        retain: Retain::Tail,
                    },
                }))
                .register(ReplayPolicy::Unsafe),
            ],
            restart_limit: 5,
            max_turns: 8,
            uncertain_policy: UncertainPolicy::InterruptedResult,
        };
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(Extension {
            name: "redact".into(),
            hooks: vec![Arc::new(Redact(hook))],
            ..Default::default()
        })
        .unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["redact".into()]).unwrap();
        h.submit_and_run(id, None, "work".into(), &cancel)
            .await
            .unwrap();
        let messages = observed.lock().unwrap().clone();
        assert_eq!(messages.len(), 1);
        if huge {
            assert!(messages[0].len() < 256, "{}", messages[0].len());
            assert_eq!(messages[0].matches("Output truncated").count(), 1);
        } else {
            assert_eq!(messages[0], "redacted");
            assert!(!messages[0].contains("sensitive"));
        }
        drop(h);
        let h = Harness::open_paused(&path, options()).unwrap();
        assert!(
            h.conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content, .. } if content == &messages[0]))
        );
    }
}

#[tokio::test]
async fn top_level_derived_diagnostics_are_fenced_without_losing_equal_explicit_events() {
    use pi_rs_durable::extension::{
        Context, Extension, Hook, ToolBlockResult, ToolCall as HookCall, ToolResult,
    };
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use pi_rs_durable::runtime::{DiagnosticSeverity, ToolDiagnostic};
    struct Tool {
        skipped: bool,
        code: Option<&'static str>,
        long: bool,
    }
    #[async_trait]
    impl BoundedStreamedTool for Tool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: KeyedHost,
            _: BoundedStreamOutput,
        ) -> StreamedReply {
            let reason = if self.long {
                "public".repeat(20)
            } else if self.code.is_some() {
                "public".into()
            } else {
                "private skip".into()
            };
            if let Some(code) = self.code {
                host.diagnostic(ToolDiagnostic {
                    severity: DiagnosticSeverity::Error,
                    message: reason.clone(),
                    code: Some(code.into()),
                })
                .unwrap();
            }
            StreamedReply::Explicit(
                if self.skipped {
                    Outcome::Skipped(reason)
                } else {
                    Outcome::Failed(reason)
                }
                .into(),
            )
        }
    }
    struct Rewrite(&'static str);
    #[async_trait]
    impl Hook for Rewrite {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            if self.0 == "drop-and-redact" {
                let mut result = result.clone();
                result.diagnostics.remove(0);
                result.output = "redacted".into();
                return Ok(Some(result));
            }
            if self.0 == "chain" {
                let mut result = result.clone();
                result.diagnostics.pop();
                return Ok(Some(result));
            }
            if self.0 != "rich" {
                return Ok(None);
            }
            let mut result = result.clone();
            result.output = "redacted".into();
            Ok(Some(result))
        }
        fn supports_runtime_tool_blocks(&self) -> bool {
            self.0 == "blocks" || self.0 == "chain"
        }
        async fn after_tool_blocks(
            &self,
            _: &HookCall,
            result: &ToolBlockResult,
            _: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            let mut result = result.clone();
            result.output = vec![json!({"type":"text","text":"redacted"})];
            Ok(Some(result))
        }
    }
    for (skipped, code, long, hook) in [
        (true, None, false, "rich"),
        (true, None, false, "blocks"),
        (true, Some("tool_skipped"), false, "rich"),
        (true, Some("tool_skipped"), false, "blocks"),
        (true, Some("tool_skipped"), false, "chain"),
        (true, Some("tool_skipped"), false, "drop-and-redact"),
        (false, Some("tool_failed"), false, "rich"),
        (false, Some("custom"), false, "blocks"),
        (false, Some("tool_failed"), true, "none"),
        (false, Some("custom"), true, "none"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || Options {
            model: Arc::new(RecordingModel {
                inner: FakeModel {
                    calls: AtomicUsize::new(0),
                    fail_first: false,
                },
                observed_tools: observed.clone(),
            }),
            tools: vec![
                Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                    tool: Tool {
                        skipped,
                        code,
                        long,
                    },
                    limits: OutputLimits {
                        max_bytes: if long { 10 } else { 1024 },
                        max_lines: 100,
                        retain: Retain::Tail,
                    },
                }))
                .register(ReplayPolicy::Unsafe),
            ],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::InterruptedResult,
        };
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(Extension {
            name: "rewrite".into(),
            hooks: vec![Arc::new(Rewrite(hook))],
            ..Default::default()
        })
        .unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["rewrite".into()]).unwrap();
        h.submit_and_run(id, None, "go".into(), &cancel)
            .await
            .unwrap();
        let messages = observed.lock().unwrap().clone();
        assert_eq!(messages.len(), 1);
        assert!(!messages[0].contains("private skip"));
        let state = h.conversation(id).unwrap();
        let diagnostics = &state.tool_results[0].diagnostics;
        if let Some(code) = code {
            assert_eq!(
                diagnostics
                    .iter()
                    .filter(|d| d.code.as_deref() == Some(code))
                    .count(),
                usize::from(!matches!(hook, "chain" | "drop-and-redact")),
                "{code} {hook}"
            );
            assert_eq!(
                messages[0].contains("[error] public"),
                !matches!(hook, "chain" | "drop-and-redact")
            );
        }
        if long {
            assert_eq!(messages[0].matches("Output truncated").count(), 1);
        }
        drop(h);
        let h = Harness::open_paused(&path, options()).unwrap();
        let reopened = h.conversation(id).unwrap();
        assert_eq!(reopened.tool_results, state.tool_results);
        assert!(
            reopened
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content,.. } if content == &messages[0]))
        );
    }
}

#[tokio::test]
async fn top_level_diagnostic_provenance_survives_process_crash_before_hook() {
    use pi_rs_durable::extension::{Context, Extension, Hook, ToolCall as HookCall, ToolResult};
    use pi_rs_durable::keyed_tool::{
        BoundedStreamOutput, BoundedStreamedTool, BoundedStreamedToolAdapter, KeyedHost,
        KeyedToolAdapter, StreamedReply,
    };
    use pi_rs_durable::output::{OutputLimits, Retain};
    use pi_rs_durable::runtime::{DiagnosticSeverity, ToolDiagnostic};
    use std::io::Write;
    struct Tool(std::path::PathBuf);
    #[async_trait]
    impl BoundedStreamedTool for Tool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: KeyedHost,
            _: BoundedStreamOutput,
        ) -> StreamedReply {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.0)
                .unwrap()
                .write_all(b"x")
                .unwrap();
            host.diagnostic(ToolDiagnostic {
                severity: DiagnosticSeverity::Error,
                message: "public".into(),
                code: Some("tool_skipped".into()),
            })
            .unwrap();
            StreamedReply::Explicit(Outcome::Skipped("public".into()).into())
        }
    }
    struct Crash(bool);
    #[async_trait]
    impl Hook for Crash {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            assert_eq!(result.diagnostics.len(), 2);
            if self.0 {
                std::process::abort();
            }
            let mut result = result.clone();
            result.output = "redacted".into();
            Ok(Some(result))
        }
    }
    let inherited = std::env::var_os("PI_DIAGNOSTIC_ORIGIN_CRASH_PATH");
    let dir = tempfile::tempdir().unwrap();
    let path = inherited
        .as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.path().join("db"));
    let effect = path.with_extension("effects");
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let options = || Options {
        model: Arc::new(RecordingModel {
            inner: FakeModel {
                calls: AtomicUsize::new(0),
                fail_first: false,
            },
            observed_tools: observed.clone(),
        }),
        tools: vec![
            Arc::new(KeyedToolAdapter::new(BoundedStreamedToolAdapter {
                tool: Tool(effect.clone()),
                limits: OutputLimits {
                    max_bytes: 100,
                    max_lines: 10,
                    retain: Retain::Head,
                },
            }))
            .register(ReplayPolicy::Unsafe),
        ],
        restart_limit: 4,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let extension = |crash| Extension {
        name: "rewrite".into(),
        hooks: vec![Arc::new(Crash(crash))],
        ..Default::default()
    };
    if inherited.is_some() {
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(extension(true)).unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["rewrite".into()]).unwrap();
        h.submit_and_run(id, None, "go".into(), &cancel)
            .await
            .unwrap();
        panic!("hook did not crash");
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "top_level_diagnostic_provenance_survives_process_crash_before_hook",
            "--nocapture",
        ])
        .env("PI_DIAGNOSTIC_ORIGIN_CRASH_PATH", &path)
        .status()
        .unwrap();
    assert!(!status.success());
    assert_eq!(std::fs::read(&effect).unwrap(), b"x");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_extension(extension(false)).unwrap();
    h.resume(&CancellationToken::new()).await.unwrap();
    assert_eq!(std::fs::read(&effect).unwrap(), b"x");
    let messages = observed.lock().unwrap().clone();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].starts_with("redacted"));
    assert_eq!(messages[0].matches("[error] public").count(), 1);
}

#[tokio::test]
async fn ambiguous_identical_diagnostic_removal_cannot_leak_through_hook_chain() {
    use pi_rs_durable::extension::{
        Context, Extension, Hook, ToolBlockResult, ToolCall as HookCall, ToolResult,
    };
    use pi_rs_durable::keyed_tool::{KeyedHost, KeyedTool, KeyedToolAdapter};
    use pi_rs_durable::runtime::{DiagnosticSeverity, ToolDiagnostic};
    struct Tool;
    #[async_trait]
    impl KeyedTool for Tool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "test".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: KeyedHost,
        ) -> pi_rs_core::ToolReply {
            host.diagnostic(ToolDiagnostic {
                severity: DiagnosticSeverity::Error,
                message: "private secret".into(),
                code: Some("tool_failed".into()),
            })
            .unwrap();
            host.diagnostic(ToolDiagnostic {
                severity: DiagnosticSeverity::Warn,
                message: "retained safe event".into(),
                code: Some("safe".into()),
            })
            .unwrap();
            Outcome::Failed("private secret".into()).into()
        }
    }
    struct Chain {
        first: bool,
        block: bool,
    }
    #[async_trait]
    impl Hook for Chain {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            result: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            if self.block {
                return Ok(None);
            }
            let mut result = result.clone();
            if self.first {
                result.diagnostics.remove(0);
            } else {
                result.output = "redacted".into();
            }
            Ok(Some(result))
        }
        fn supports_runtime_tool_blocks(&self) -> bool {
            self.block
        }
        async fn after_tool_blocks(
            &self,
            _: &HookCall,
            result: &ToolBlockResult,
            _: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            let mut result = result.clone();
            if self.first {
                result.diagnostics.remove(0);
            } else {
                result.output = vec![json!({"type":"text","text":"redacted"})];
            }
            Ok(Some(result))
        }
    }
    for (first_block, second_block) in [(false, false), (false, true), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let options = || Options {
            model: Arc::new(RecordingModel {
                inner: FakeModel {
                    calls: AtomicUsize::new(0),
                    fail_first: false,
                },
                observed_tools: observed.clone(),
            }),
            tools: vec![Arc::new(KeyedToolAdapter::new(Tool)).register(ReplayPolicy::Unsafe)],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::InterruptedResult,
        };
        let cancel = CancellationToken::new();
        let mut h = Harness::open(&path, options(), &cancel).await.unwrap();
        h.install_extension(Extension {
            name: "chain".into(),
            hooks: vec![
                Arc::new(Chain {
                    first: true,
                    block: first_block,
                }),
                Arc::new(Chain {
                    first: false,
                    block: second_block,
                }),
            ],
            ..Default::default()
        })
        .unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["chain".into()]).unwrap();
        h.submit_and_run(id, None, "go".into(), &cancel)
            .await
            .unwrap();
        let messages = observed.lock().unwrap().clone();
        assert_eq!(messages.len(), 1);
        assert!(messages[0].contains("redacted"));
        assert!(messages[0].contains("retained safe event"));
        assert!(!messages[0].contains("private secret"));
        let state = h.conversation(id).unwrap();
        assert!(!format!("{:?}", state.tool_results).contains("private secret"));
        drop(h);
        let h = Harness::open_paused(&path, options()).unwrap();
        let state = h.conversation(id).unwrap();
        assert!(!format!("{state:?}").contains("private secret"));
        assert!(
            state
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content,.. } if content == &messages[0]))
        );
    }
}
