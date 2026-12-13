use std::sync::{Arc, OnceLock};
use std::time::Duration;

use pi_rs_core::{
    AgentSession, ContextContent, CustomMessage, CustomMessageDelivery, Error, Event, Extension,
    ExtensionState, InputAction, InputEvent, LifecycleEvent, Limits, Message, Model, ModelEvent,
    ModelRequest, ModelStream, Outcome, Registry, RegistryUpdate, SessionBuilder, SessionControl,
    SessionEvent, ThinkingLevelBinding, ThinkingLevelCapabilities, Tool, ToolCall, ToolContext,
    ToolHost, ToolSpec,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, broadcast};

struct ProgressModel(&'static str);

#[async_trait::async_trait]
impl Model for ProgressModel {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let events = if matches!(request.messages.last(), Some(Message::Tool { .. })) {
            vec![
                ModelEvent::Text("done".into()),
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            ]
        } else {
            vec![ModelEvent::Complete {
                calls: vec![ToolCall {
                    id: "fixture-call".into(),
                    name: self.0.into(),
                    arguments: r#"{"value":7}"#.into(),
                }],
                usage: None,
            }]
        };
        Ok(Box::pin(futures_util::stream::iter(
            events.into_iter().map(Ok),
        )))
    }
}

struct ProgressTool {
    name: &'static str,
    release: Option<Arc<Notify>>,
}

#[async_trait::async_trait]
impl Tool for ProgressTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "Report a synthetic partial result".into(),
            parameters: json!({"type":"object"}),
        }
    }

    fn script_output_schema(&self) -> Option<Arc<Value>> {
        (self.name == "child").then(|| Arc::new(json!({"type":"string"})))
    }

    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!("fixture requires a tool host")
    }

    async fn invoke_with_host(
        &self,
        _: Value,
        _: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        if self.name == "parent" {
            let names: Vec<_> = host.tools().into_iter().map(|tool| tool.name).collect();
            assert_eq!(names, ["child", "parent"]);
            assert_eq!(host.script_output_schemas().len(), 1);
            assert_eq!(
                *host.script_output_schemas()["child"],
                json!({"type":"string"})
            );
            return host.call("child", json!({"value":9})).await;
        }
        assert!(host.supports_progress());
        host.report_progress(json!({
            "content":[{"type":"text","text":"transient-preview"}],
            "details":{"step":1},
        }))
        .await
        .unwrap();
        if let Some(release) = &self.release {
            release.notified().await;
        }
        Outcome::Succeeded("settled".into())
    }
}

#[derive(Default)]
struct IdleProgressHook {
    control: OnceLock<SessionControl>,
    release: Arc<Notify>,
}

#[async_trait::async_trait]
impl Extension for IdleProgressHook {
    fn id(&self) -> &str {
        "idle-progress-fixture"
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(ProgressTool {
            name: "idle-progress",
            release: Some(self.release.clone()),
        })]
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_tool_execution_lifecycle(&self) -> bool {
        true
    }

    fn handles_tool_execution_updates(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> pi_rs_core::ExtensionResult<()> {
        if matches!(event, LifecycleEvent::ToolExecutionUpdate { .. }) {
            let control = self.control.get().unwrap();
            assert!(!control.is_idle().unwrap());
            assert!(matches!(
                control.wait_for_idle().await,
                Err(Error::Config(message)) if message.contains("active session callback")
            ));
            self.release.notify_one();
        }
        Ok(())
    }
}

#[tokio::test]
async fn spawned_progress_hook_rejects_waiting_for_its_own_session() {
    let hook = Arc::new(IdleProgressHook::default());
    let mut session = SessionBuilder::new(Arc::new(ProgressModel("idle-progress")), "fixture")
        .limits(Limits {
            model_timeout: Duration::from_secs(30),
            ..Limits::default()
        })
        .extension(hook.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    assert!(hook.control.set(session.controls()).is_ok());

    let answer = tokio::time::timeout(
        Duration::from_secs(2),
        Box::pin(session.prompt("report progress")),
    )
    .await
    .expect("the progress hook waited for its own prompt")
    .unwrap();
    assert_eq!(answer, "done");
}

struct ProgressExtension {
    tools: Vec<Arc<dyn Tool>>,
    trigger: bool,
}

#[async_trait::async_trait]
impl Extension for ProgressExtension {
    fn id(&self) -> &str {
        "progress-fixture"
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        self.tools.clone()
    }

    fn handles_input(&self) -> bool {
        self.trigger
    }

    async fn input_with_host(
        &self,
        _: &InputEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> pi_rs_core::ExtensionResult<InputAction> {
        host.send_message(
            CustomMessage {
                custom_type: "progress-fixture".into(),
                content: ContextContent::Text("trigger".into()),
                display: false,
                details: None,
            },
            CustomMessageDelivery::TriggerTurn,
        )
        .await?;
        Ok(InputAction::Handled)
    }
}

fn progress_session(release: Option<Arc<Notify>>, nested: bool) -> AgentSession {
    let mut tools: Vec<Arc<dyn Tool>> = vec![Arc::new(ProgressTool {
        name: "child",
        release,
    })];
    if nested {
        tools.push(Arc::new(ProgressTool {
            name: "parent",
            release: None,
        }));
    }
    SessionBuilder::new(
        Arc::new(ProgressModel(if nested { "parent" } else { "child" })),
        "fixture",
    )
    .extension(Arc::new(ProgressExtension {
        tools,
        trigger: nested,
    }))
    .unwrap()
    .in_memory()
    .unwrap()
}

#[tokio::test]
async fn progress_before_finish() {
    let release = Arc::new(Notify::new());
    let mut session = progress_session(Some(release.clone()), false);
    let mut progress = session.subscribe_tool_progress();
    let read = async {
        let update = progress.recv().await.unwrap();
        assert_eq!(update.tool_call_id, "fixture-call");
        assert_eq!(update.tool_name, "child");
        assert_eq!(update.args, json!({"value":7}));
        assert_eq!(update.parent_tool_call_id, None);
        assert_eq!(
            update.partial_result["content"][0]["text"],
            "transient-preview"
        );
        assert_eq!(update.partial_result["details"], json!({"step":1}));
        release.notify_one();
    };
    let (answer, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(session.prompt("run tool"), read)
    })
    .await
    .unwrap();
    assert_eq!(answer.unwrap(), "done");
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Empty
    );
    let journal = session.journal().unwrap();
    let records = serde_json::to_string(journal.records()).unwrap();
    assert!(records.contains("settled"));
    assert!(!records.contains("transient-preview"));
}

#[tokio::test]
async fn thinking_change_preserves_progress_results_and_assistant_reply() {
    let mut session = progress_session(None, false);
    session
        .set_provider_model(Arc::new(ProgressModel("unused")), "provider", "fixture")
        .unwrap();
    let mut events = session.subscribe();
    let mut progress = session.subscribe_tool_progress();

    let level = session
        .set_thinking_level(
            ThinkingLevelCapabilities {
                provider: "provider",
                model: "fixture",
                levels: &["off", "high"],
            },
            "high",
            |provider, model, level| {
                Ok(ThinkingLevelBinding {
                    provider: provider.into(),
                    model: model.into(),
                    level: level.into(),
                    client: Arc::new(ProgressModel("child")),
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(level.as_deref(), Some("high"));
    let SessionEvent::Record(selection) = events.try_recv().unwrap() else {
        panic!("expected the committed thinking selection");
    };
    {
        let journal = session.journal().unwrap();
        assert!(
            selection.is_sdk_thinking_selection(journal.record_metadata(selection.id).unwrap())
        );
    }
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Empty
    );

    assert_eq!(session.prompt("run with thinking").await.unwrap(), "done");
    assert_eq!(progress.try_recv().unwrap().tool_name, "child");
    assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| {
        matches!(
            event,
            SessionEvent::Record(record)
                if matches!(&record.event, Event::ToolFinished { outcome: Outcome::Succeeded(text), .. }
                    if text == "settled")
        )
    }));
    assert_eq!(
        session.get_last_assistant_text().unwrap().as_deref(),
        Some("done")
    );
}

#[tokio::test]
async fn nested_progress_in_triggered_run() {
    let release = Arc::new(Notify::new());
    let mut session = progress_session(Some(release.clone()), true);
    session.set_active_tools(["parent".into()]).unwrap();
    assert_eq!(session.active_tool_names(), ["parent"]);
    assert_eq!(session.callable_tool_names(), ["child", "parent"]);
    assert_eq!(session.script_output_schemas().len(), 1);
    assert_eq!(
        *session.script_output_schemas()["child"],
        json!({"type":"string"})
    );
    let control = session.controls();
    let mut progress = session.subscribe_tool_progress();
    let read = async {
        let update = progress.recv().await.unwrap();
        assert_eq!(update.tool_name, "child");
        assert_eq!(update.parent_tool_call_id.as_deref(), Some("fixture-call"));
        assert_ne!(update.tool_call_id, "fixture-call");
        assert_eq!(update.args, json!({"value":9}));
        assert_eq!(update.partial_result["details"], json!({"step":1}));
        release.notify_one();
    };
    let (queued, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(control.follow_up("trigger a turn"), read)
    })
    .await
    .unwrap();
    queued.unwrap();
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Empty
    );
}

#[tokio::test]
async fn slow_progress_subscriber() {
    let mut session = progress_session(None, false);
    let control = session.controls();
    let mut progress = session.subscribe_tool_progress();
    tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..33 {
            assert_eq!(session.prompt("run tool").await.unwrap(), "done");
        }
    })
    .await
    .unwrap();
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Lagged(1)
    );
    session.close().await.unwrap();
    for _ in 0..32 {
        progress.try_recv().unwrap();
    }
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Closed
    );
    assert_eq!(
        session.subscribe_tool_progress().try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Closed
    );
    drop(control);

    let session = progress_session(None, false);
    let control = session.controls();
    let mut progress = session.subscribe_tool_progress();
    drop(session);
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Closed
    );
    drop(control);
}

struct PausedShutdown {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait::async_trait]
impl Extension for PausedShutdown {
    fn id(&self) -> &str {
        "progress-shutdown-fixture"
    }

    async fn shutdown(&self) -> pi_rs_core::ExtensionResult<()> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[tokio::test]
async fn progress_survives_reload_and_closes_before_detached_shutdown_finishes() {
    let mut session = progress_session(None, false);
    let mut progress = session.subscribe_tool_progress();
    let mut events = session.subscribe();
    assert_eq!(session.prompt("before reload").await.unwrap(), "done");
    assert_eq!(progress.try_recv().unwrap().tool_name, "child");
    while events.try_recv().is_ok() {}

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let update = RegistryUpdate {
        registry: Registry::compose(
            vec![
                Arc::new(ProgressExtension {
                    tools: vec![Arc::new(ProgressTool {
                        name: "child",
                        release: None,
                    })],
                    trigger: false,
                }),
                Arc::new(PausedShutdown {
                    entered: entered.clone(),
                    release: release.clone(),
                }),
            ],
            &Default::default(),
        )
        .unwrap(),
        system_prompt: Some("after reload".into()),
    };
    session.reload(&update).await.unwrap();
    drop(update);
    assert_eq!(session.prompt("after reload").await.unwrap(), "done");
    let mut settled = false;
    while let Ok(event) = events.try_recv() {
        if let SessionEvent::Record(record) = event
            && matches!(&record.event, Event::ToolFinished { outcome: Outcome::Succeeded(text), .. }
                if text == "settled")
        {
            settled = true;
        }
    }
    assert!(settled);

    let mut close = Box::pin(session.close());
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(5), entered.notified()) => result.unwrap(),
        result = &mut close => panic!("close completed before teardown paused: {result:?}"),
    }
    drop(close);
    assert_eq!(progress.try_recv().unwrap().tool_name, "child");
    assert_eq!(
        progress.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Closed
    );
    assert_eq!(
        events.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Empty
    );

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(events.try_recv(), Ok(SessionEvent::Closed)));
    assert_eq!(
        events.try_recv().unwrap_err(),
        broadcast::error::TryRecvError::Closed
    );
}
