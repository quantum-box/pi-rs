use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{
    CancellationToken, Error, ExtensionState, Message, Model, ModelEvent, ModelRequest,
    ModelStream, Outcome, Tool, ToolCall, ToolContext, ToolHost, ToolSpec,
};
use pi_rs_durable::{
    recovery::{ReplayPolicy, UncertainPolicy},
    runtime::{Config, Harness, InputMode, Options, RegisteredTool, Scheduler, Status},
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Semaphore;

fn config() -> Config {
    Config {
        model: "test".into(),
        system_prompt: "".into(),
        max_output_tokens: 100,
    }
}
fn strict(model: Arc<dyn Model>, tools: Vec<RegisteredTool>) -> Options {
    Options {
        uncertain_policy: UncertainPolicy::RequireReconciliation,
        ..opts(model, tools)
    }
}
fn opts(model: Arc<dyn Model>, tools: Vec<RegisteredTool>) -> Options {
    Options {
        model,
        tools,
        restart_limit: 3,
        max_turns: 5,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    }
}
async fn wait_permit(s: &Semaphore) {
    tokio::time::timeout(Duration::from_secs(5), s.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

struct ModelBarrier {
    started: Semaphore,
    release: Semaphore,
}
#[async_trait]
impl Model for ModelBarrier {
    async fn stream(&self, req: ModelRequest) -> Result<ModelStream, Error> {
        if req
            .messages
            .iter()
            .any(|m| matches!(m, Message::User { content } if content == "hold"))
        {
            self.started.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("ok".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])
        .boxed())
    }
}
#[tokio::test]
async fn abort_only_one_conversation_and_withdraw_existing_queue() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(dir.path().join("db"), opts(model.clone(), vec![])).unwrap();
    let a = s.create_conversation(config()).unwrap();
    let b = s.create_conversation(config()).unwrap();
    s.submit(a, None, "hold".into()).unwrap();
    wait_permit(&model.started).await;
    s.submit_with_mode(a, None, "steer".into(), InputMode::Steer)
        .unwrap();
    s.submit(a, None, "follow".into()).unwrap();
    let view = s.view(a, std::num::NonZeroUsize::new(50).unwrap()).unwrap();
    assert_eq!(view.state.submissions.len(), 3);
    assert_eq!(
        view.state
            .submissions
            .iter()
            .filter(|s| s.status == Status::Queued)
            .count(),
        2
    );
    s.submit(b, None, "other".into()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), s.abort_and_wait_withdrawn(a))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.withdrawn.len(), 2);
    assert_eq!(result.withdrawn[0].conversation_id, a);
    assert_eq!(result.withdrawn[0].mode, InputMode::Steer);
    assert_eq!(result.withdrawn[0].submission.content, "steer");
    assert_eq!(result.withdrawn[1].mode, InputMode::FollowUp);
    assert_eq!(result.withdrawn[1].submission.content, "follow");
    assert!(
        s.abort_and_wait_withdrawn(a)
            .await
            .unwrap()
            .withdrawn
            .is_empty()
    );
    tokio::time::timeout(Duration::from_secs(5), s.wait(a))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), s.wait(b))
        .await
        .unwrap()
        .unwrap();
    let a_state = s.conversation(a).unwrap();
    let view = s.view(a, std::num::NonZeroUsize::new(50).unwrap()).unwrap();
    assert_eq!(
        view.state
            .submissions
            .iter()
            .map(|s| &s.status)
            .collect::<Vec<_>>(),
        a_state
            .submissions
            .iter()
            .map(|s| &s.status)
            .collect::<Vec<_>>()
    );
    assert!(a_state.submissions.iter().all(|x| x.status
        == Status::Unanswered {
            reason: "aborted".into()
        }));
    assert!(!a_state.messages.iter().any(
        |m| matches!(m, Message::User { content } if content == "steer" || content == "follow")
    ));
    assert!(matches!(
        s.conversation(b).unwrap().submissions[0].status,
        Status::Done { .. }
    ));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn abort_result_includes_owned_foreground_inputs_and_skips_background() {
    use pi_rs_durable::{
        ownership_edge::Mode,
        task::{Checkpoint, Task, TaskOwner, WaitFor},
        task_scheduler::{Registry, Step},
    };
    use uuid::Uuid;
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut scheduler =
        Scheduler::open(dir.path().join("db"), opts(model.clone(), vec![])).unwrap();
    let parent = scheduler.create_conversation(config()).unwrap();
    let owner = TaskOwner::Conversation(parent);
    let task = Task::new(
        Uuid::new_v4(),
        owner.clone(),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("root".into(), true);
    let mut registry = Registry::default();
    registry.register_with_abort(
        "root",
        true,
        |_: &Task| {
            Ok(Step::Wait {
                checkpoint: Checkpoint {
                    phase: "sleep".into(),
                    data: json!(null),
                },
                condition: WaitFor::DeadlineMillis(i64::MAX),
                children: vec![],
            })
        },
        |_: &Task| Ok(Step::Succeed(json!(null))),
    );
    let driver = scheduler.start_tasks(registry).unwrap();
    driver.submit(&task).unwrap();
    let foreground = scheduler
        .ensure_task_owned_subagent(task.id(), owner.clone(), "fg", config(), Mode::Foreground)
        .unwrap()
        .child;
    let background = scheduler
        .ensure_task_owned_subagent(task.id(), owner, "bg", config(), Mode::Background)
        .unwrap()
        .child;
    for id in [parent, foreground, background] {
        scheduler.submit(id, None, "hold".into()).unwrap();
    }
    for _ in 0..3 {
        wait_permit(&model.started).await;
    }
    for id in [parent, foreground, background] {
        scheduler.submit(id, None, format!("queued-{id}")).unwrap();
    }
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        scheduler.abort_and_wait_withdrawn(parent),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.withdrawn.len(), 2);
    for id in [parent, foreground] {
        assert!(
            result
                .withdrawn
                .iter()
                .any(|input| input.conversation_id == id
                    && input.submission.content == format!("queued-{id}"))
        );
    }
    assert_eq!(
        scheduler.conversation(background).unwrap().submissions[1].status,
        Status::Queued
    );
    let background_result = tokio::time::timeout(
        Duration::from_secs(5),
        scheduler.abort_and_wait_with_background_withdrawn(parent),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(background_result.withdrawn.len(), 1);
    assert_eq!(background_result.withdrawn[0].conversation_id, background);
    assert_eq!(
        background_result.withdrawn[0].submission.content,
        format!("queued-{background}")
    );
    scheduler.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || driver.shutdown())
        .await
        .unwrap()
        .unwrap();
}

struct CallModel;
#[async_trait]
impl Model for CallModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, Error> {
        Ok(stream::iter(vec![Ok(ModelEvent::Complete {
            calls: vec![
                ToolCall {
                    id: "one".into(),
                    name: "parent".into(),
                    arguments: "{}".into(),
                },
                ToolCall {
                    id: "two".into(),
                    name: "parent".into(),
                    arguments: "{}".into(),
                },
            ],
            usage: None,
        })])
        .boxed())
    }
}
struct WaitingTool {
    started: Arc<Semaphore>,
    count: AtomicUsize,
}
#[async_trait]
impl Tool for WaitingTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "parent".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        std::future::pending().await
    }
}
#[tokio::test]
async fn abort_dispatched_tool_blocks_replay_across_restart_even_when_safe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(WaitingTool {
        started: Arc::new(Semaphore::new(0)),
        count: AtomicUsize::new(0),
    });
    let options = || {
        strict(
            Arc::new(CallModel),
            vec![RegisteredTool {
                tool: tool.clone(),
                replay: ReplayPolicy::Safe,
            }],
        )
    };
    let mut s = Scheduler::open(&path, options()).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "work".into()).unwrap();
    wait_permit(&tool.started).await;
    let attempt = s.conversation(id).unwrap().tool_attempt().unwrap();
    s.abort(id).unwrap();
    tokio::time::timeout(Duration::from_secs(5), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    let (operation, reason) = s.blocked(id).unwrap().unwrap();
    assert!(reason.contains("external outcome"));
    assert_eq!(attempt.operation_id, operation);
    assert_eq!(s.conversation(id).unwrap().tool_attempt(), Some(attempt));
    assert_eq!(
        s.conversation(id).unwrap().submissions[0].status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    s.shutdown().await.unwrap();
    let mut h = Harness::open(&path, options(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(tool.count.load(Ordering::SeqCst), 1);
    assert_eq!(h.blocked(id).unwrap().unwrap().0, operation);
    assert_eq!(h.conversation(id).unwrap().tool_attempt(), Some(attempt));
    h.reconcile(id, operation, Outcome::Succeeded("confirmed".into()))
        .unwrap();
    h.resume(&CancellationToken::new()).await.unwrap();
    assert_eq!(tool.count.load(Ordering::SeqCst), 1);
    let state = h.conversation(id).unwrap();
    assert!(state.messages.iter().any(|m| matches!(m, Message::Tool { call_id, content, .. } if call_id == "two" && content.contains("did not start"))));
}

struct Parent {
    child_started: Arc<Semaphore>,
}
#[async_trait]
impl Tool for Parent {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "parent".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        Outcome::Failed("host required".into())
    }
    async fn invoke_with_host(
        &self,
        _: Value,
        _: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        tokio::spawn(async move {
            let _ = host.call("child", json!({})).await;
        });
        self.child_started.acquire().await.unwrap().forget();
        std::future::pending().await
    }
}
struct Child {
    started: Arc<Semaphore>,
    observed: Arc<Semaphore>,
}
struct DropSignal(Arc<Semaphore>);
impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}
#[async_trait]
impl Tool for Child {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "child".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        let _guard = DropSignal(self.observed.clone());
        self.started.add_permits(2);
        std::future::pending().await
    }
}
#[tokio::test]
async fn abort_waits_for_detached_nested_call_to_stop() {
    nested_abort(UncertainPolicy::RequireReconciliation).await;
}
#[tokio::test]
async fn abort_settles_a_call_with_a_detached_nested_call() {
    nested_abort(UncertainPolicy::InterruptedResult).await;
}
async fn nested_abort(uncertain_policy: UncertainPolicy) {
    let dir = tempfile::tempdir().unwrap();
    let started = Arc::new(Semaphore::new(0));
    let stopped = Arc::new(Semaphore::new(0));
    let tools = vec![
        RegisteredTool {
            tool: Arc::new(Parent {
                child_started: started.clone(),
            }),
            replay: ReplayPolicy::Safe,
        },
        RegisteredTool {
            tool: Arc::new(Child {
                started: started.clone(),
                observed: stopped.clone(),
            }),
            replay: ReplayPolicy::Unsafe,
        },
    ];
    let options = Options {
        uncertain_policy,
        ..opts(Arc::new(CallModel), tools)
    };
    let mut s = Scheduler::open(dir.path().join("db"), options).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "work".into()).unwrap();
    wait_permit(&started).await;
    s.abort(id).unwrap();
    tokio::time::timeout(Duration::from_secs(5), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    assert!(stopped.try_acquire().is_ok());
    if uncertain_policy == UncertainPolicy::InterruptedResult {
        assert!(s.blocked(id).unwrap().is_none());
        assert!(s.conversation(id).unwrap().messages.iter().any(|message| {
            matches!(message, Message::Tool { content, .. } if content.contains("may have partially run"))
        }));
        s.shutdown().await.unwrap();
        return;
    }
    let operation = s.blocked(id).unwrap().unwrap().0;
    assert!(
        s.reconcile(
            id,
            operation,
            Outcome::Succeeded("parent reported success".into())
        )
        .is_err()
    );
    assert!(s.blocked(id).unwrap().is_some());
    s.shutdown().await.unwrap();
}

struct SettlementBarrier {
    started: Semaphore,
    settling: Semaphore,
    release: Semaphore,
}
#[async_trait]
impl Model for SettlementBarrier {
    async fn stream(&self, req: ModelRequest) -> Result<ModelStream, Error> {
        if req
            .messages
            .iter()
            .any(|m| matches!(m, Message::User { content } if content == "first"))
            && !req
                .messages
                .iter()
                .any(|m| matches!(m, Message::User { content } if content == "later"))
        {
            self.started.add_permits(1);
            std::future::pending().await
        }
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("later done".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])
        .boxed())
    }
    async fn record_usage(&self, _: uuid::Uuid, _: &pi_rs_core::UsageReport) -> Result<(), Error> {
        self.settling.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(())
    }
}
#[tokio::test]
async fn submission_after_abort_mark_is_not_withdrawn() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(SettlementBarrier {
        started: Semaphore::new(0),
        settling: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(dir.path().join("db"), opts(model.clone(), vec![])).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "first".into()).unwrap();
    wait_permit(&model.started).await;
    s.abort(id).unwrap();
    wait_permit(&model.settling).await;
    s.submit(id, None, "later".into()).unwrap();
    model.release.add_permits(2);
    tokio::time::timeout(Duration::from_secs(5), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    let state = s.conversation(id).unwrap();
    assert_eq!(
        state.submissions[0].status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    assert!(matches!(state.submissions[1].status, Status::Done { .. }));
    s.shutdown().await.unwrap();
}

struct PartialModel {
    checkpointed: Arc<Semaphore>,
}
#[async_trait]
impl Model for PartialModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, Error> {
        let started = self.checkpointed.clone();
        Ok(
            stream::unfold((0u8, started), |(step, started)| async move {
                if step == 0 {
                    Some((Ok(ModelEvent::Text("partial".into())), (1, started)))
                } else {
                    started.add_permits(1);
                    std::future::pending().await
                }
            })
            .boxed(),
        )
    }
}
#[tokio::test]
async fn abort_preserves_committed_partial_for_display_only() {
    let dir = tempfile::tempdir().unwrap();
    let checkpointed = Arc::new(Semaphore::new(0));
    let mut s = Scheduler::open(
        dir.path().join("db"),
        opts(
            Arc::new(PartialModel {
                checkpointed: checkpointed.clone(),
            }),
            vec![],
        ),
    )
    .unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "work".into()).unwrap();
    wait_permit(&checkpointed).await;
    s.abort_and_wait(id).await.unwrap();
    let state = s.conversation(id).unwrap();
    assert_eq!(state.aborted_generations.len(), 1);
    assert_eq!(state.aborted_generations[0].text, "partial");
    assert!(
        !state
            .messages
            .iter()
            .any(|m| matches!(m, Message::Assistant { content, .. } if content == "partial"))
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn abort_withdraws_inputs_but_retains_queued_reset() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(dir.path().join("db"), opts(model.clone(), vec![])).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "hold".into()).unwrap();
    wait_permit(&model.started).await;
    let reset = s.reset(id, Some("handoff".into())).unwrap();
    let write = s
        .submit_write(id, None, "notice".into(), Some(json!({"value": 1})))
        .unwrap();
    s.submit(id, None, "withdraw".into()).unwrap();
    let result = s.abort_and_wait_withdrawn(id).await.unwrap();
    assert_eq!(result.withdrawn.len(), 1);
    assert_eq!(result.withdrawn[0].submission.content, "withdraw");
    let state = s.conversation(id).unwrap();
    let write = state
        .application_writes
        .iter()
        .find(|entry| entry.id == write)
        .unwrap();
    assert!(write.placed);
    assert!(!write.withdrawn);
    assert_eq!(state.resets.len(), 1);
    assert_eq!(state.resets[0].id, reset);
    assert_eq!(
        state.submissions[1].status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn keep_queued_input_survives_abort_and_reopen_then_is_answered() {
    use pi_rs_durable::runtime::{AdmissionOptions, OnAbort, WithdrawResult};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(&path, opts(model.clone(), vec![])).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "hold".into()).unwrap();
    wait_permit(&model.started).await;
    let kept = s
        .submit_with_options(
            id,
            Some("kept".into()),
            "kept".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
        )
        .unwrap();
    let explicit = s
        .submit_with_options(
            id,
            None,
            "explicit".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(
        s.withdraw_submission(id, explicit).unwrap(),
        WithdrawResult::Aborted
    ));
    let withdrawn = s.submit(id, None, "withdraw".into()).unwrap();
    let result = s.abort_and_wait_withdrawn(id).await.unwrap();
    assert_eq!(result.withdrawn.len(), 1);
    assert_eq!(result.withdrawn[0].submission.id, withdrawn);
    assert_eq!(
        s.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|x| x.id == kept)
            .unwrap()
            .status,
        Status::Queued
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        s.wait_for_idle(id, &pi_rs_core::CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap();
    s.shutdown().await.unwrap();
    let mut s = Scheduler::open(&path, opts(model.clone(), vec![])).unwrap();
    assert_eq!(
        s.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|x| x.id == kept)
            .unwrap()
            .on_abort,
        OnAbort::Keep
    );
    model.release.add_permits(10);
    let next = s.submit(id, None, "next".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    let c = s.conversation(id).unwrap();
    assert!(matches!(
        c.submissions.iter().find(|x| x.id == kept).unwrap().status,
        Status::Done { .. }
    ));
    assert!(matches!(
        c.submissions.iter().find(|x| x.id == next).unwrap().status,
        Status::Done { .. }
    ));
    let users: Vec<_> = c
        .messages
        .iter()
        .filter_map(|m| {
            if let Message::User { content } = m {
                Some(content.as_str())
            } else {
                None
            }
        })
        .collect();
    assert!(users.iter().position(|v| *v == "kept") < users.iter().position(|v| *v == "next"));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn keep_queued_input_is_placed_after_a_queued_write_on_abort() {
    use pi_rs_durable::runtime::{AdmissionOptions, OnAbort};
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(dir.path().join("db"), opts(model.clone(), vec![])).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "hold".into()).unwrap();
    wait_permit(&model.started).await;
    s.reset(id, None).unwrap();
    let write = s.submit_write(id, None, "notice".into(), None).unwrap();
    let kept = s
        .submit_with_options(
            id,
            None,
            "kept".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
        )
        .unwrap();
    s.abort_and_wait(id).await.unwrap();
    let c = s.conversation(id).unwrap();
    assert!(
        c.application_writes
            .iter()
            .find(|w| w.id == write)
            .unwrap()
            .placed
    );
    assert!(matches!(
        c.submissions.iter().find(|x| x.id == kept).unwrap().status,
        Status::Done { .. }
    ));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn retained_input_entry_metadata_survives_abort_and_reopen() {
    use pi_rs_durable::{
        input_entry::InputEntry,
        runtime::{AdmissionOptions, OnAbort},
    };
    use serde_json::json;
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(&path, opts(model.clone(), vec![])).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.submit(id, None, "hold".into()).unwrap();
    wait_permit(&model.started).await;
    let metadata = InputEntry {
        kind: "app.keep".into(),
        data: Some(json!(null)),
    };
    let kept = s
        .submit_with_entry(
            id,
            Some("kept-entry".into()),
            "kept".into(),
            AdmissionOptions {
                on_abort: OnAbort::Keep,
                ..Default::default()
            },
            metadata.clone(),
        )
        .unwrap();
    s.abort_and_wait_withdrawn(id).await.unwrap();
    assert_eq!(
        s.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .find(|item| item.id == kept)
            .unwrap()
            .status,
        Status::Queued
    );
    s.shutdown().await.unwrap();

    let mut s = Scheduler::open(&path, opts(model.clone(), vec![])).unwrap();
    let retained = s
        .conversation(id)
        .unwrap()
        .submissions
        .into_iter()
        .find(|item| item.id == kept)
        .unwrap();
    assert_eq!(retained.input_entry.unwrap().entry, metadata);
    model.release.add_permits(10);
    s.submit(id, None, "next".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    let page = s
        .session_messages(
            &s.session_messages_start(id).unwrap(),
            NonZeroUsize::new(32).unwrap(),
        )
        .unwrap();
    let entry = page
        .entries
        .iter()
        .find(|entry| matches!(&entry.message, Message::User { content } if content == "kept"))
        .unwrap();
    assert_eq!(entry.input_entry.as_ref(), Some(&metadata));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn staged_idle_input_entry_stays_queued_and_is_later_placed() {
    use pi_rs_durable::{input_entry::InputEntry, runtime::InputMode};
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let model = Arc::new(ModelBarrier {
        started: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut s = Scheduler::open(&path, opts(model.clone(), vec![])).unwrap();
    let id = s.create_conversation(config()).unwrap();
    let metadata = InputEntry {
        kind: "app.staged".into(),
        data: Some(json!(null)),
    };
    let staged = s
        .stage_input_with_entry(id, "staged".into(), InputMode::Steer, metadata.clone())
        .unwrap();
    let submission = s
        .conversation(id)
        .unwrap()
        .submissions
        .into_iter()
        .find(|item| item.id == staged)
        .unwrap();
    assert_eq!(submission.status, Status::Queued);
    assert!(!submission.input_entry.unwrap().placed);
    s.shutdown().await.unwrap();
    let mut s = Scheduler::open(&path, opts(model.clone(), vec![])).unwrap();
    model.release.add_permits(10);
    s.submit(id, None, "start".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), s.wait(id))
        .await
        .unwrap()
        .unwrap();
    let page = s
        .session_messages(
            &s.session_messages_start(id).unwrap(),
            NonZeroUsize::new(32).unwrap(),
        )
        .unwrap();
    let staged = page
        .entries
        .iter()
        .find(|entry| matches!(&entry.message, Message::User { content } if content == "staged"))
        .unwrap();
    assert_eq!(staged.input_entry.as_ref(), Some(&metadata));
    s.shutdown().await.unwrap();
}
