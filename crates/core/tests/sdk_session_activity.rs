use std::{
    fmt::Debug,
    future::Future,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::FutureExt;
use pi_rs_core::{
    AgentBeforeSettle, AgentSession, BeforeAgentStartEvent, BeforeAgentStartResult,
    BoundaryDecision, CompactionTokens, Error, Event, Extension, ExtensionResult, ExtensionState,
    ImageContent, LifecycleEvent, Limits, Message, MessageLifecycleEvent, Model, ModelEvent,
    ModelRequest, ModelStream, RetryEvent, RetrySettings, Session, SessionBuilder, SessionControl,
    SessionEvent, Usage,
};
use tokio::{
    sync::{Mutex, Notify, broadcast::error::TryRecvError},
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn pause(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }

    async fn wait<T: Debug>(&self, operation: Pin<&mut impl Future<Output = T>>) {
        timeout(TIMEOUT, async {
            tokio::select! {
                result = operation => panic!("finished before the expected gate: {result:?}"),
                () = self.entered.notified() => {},
            }
        })
        .await
        .expect("operation did not reach the expected gate");
    }
}

fn assert_status(control: &SessionControl, streaming: bool, compacting: bool) {
    assert_eq!(control.is_streaming().unwrap(), streaming);
    assert_eq!(control.is_compacting().unwrap(), compacting);
    assert_eq!(control.is_idle().unwrap(), !streaming && !compacting);
}

#[derive(Default)]
struct FixtureModel {
    answer: Gate,
    summary: Gate,
    attempts: AtomicUsize,
}

#[async_trait::async_trait]
impl Model for FixtureModel {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let content = match request.messages.last().unwrap() {
            Message::User { content } | Message::UserWithImages { content, .. } => content,
            _ => panic!("fixture expects a user input or a summary instruction"),
        };
        let text = if content.starts_with("Summarize only this older conversation.") {
            self.summary.pause().await;
            "summary"
        } else {
            if content == "failed" {
                return Err(Error::Model("fixture failure".into()));
            }
            if content == "retry" && self.attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(Error::RetryableModel("fixture retry".into()));
            }
            if matches!(content.as_str(), "blocked" | "retry") {
                self.answer.pause().await;
            }
            "answer"
        };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(text.into())),
            Ok(ModelEvent::Complete {
                calls: Vec::new(),
                usage: Some(Usage {
                    input_tokens: 12,
                    output_tokens: 2,
                }),
            }),
        ])))
    }
}

#[tokio::test]
async fn control_status_clears_after_completion_drop_and_close() {
    for drop_prompt in [false, true] {
        let model = Arc::new(FixtureModel::default());
        let mut active = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let other = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let control = active.controls();
        let mut settlements = active.subscribe_run_settlement();
        let records = active.journal().unwrap().records().to_vec();
        let mut original = std::mem::replace(
            &mut *active.journal().unwrap(),
            Session::from_records(records).unwrap(),
        );
        assert_status(&control, false, false);
        assert!(active.wait_for_idle().now_or_never().unwrap().is_ok());
        let waiters = {
            let prompt = active.prompt("blocked");
            tokio::pin!(prompt);
            model.answer.wait(prompt.as_mut()).await;
            assert_status(&control, true, false);
            assert_status(&other.controls(), false, false);
            assert!(other.wait_for_idle().now_or_never().unwrap().is_ok());
            let mut waiters = Vec::new();
            for _ in 0..2 {
                let (entered, observed) = tokio::sync::oneshot::channel();
                let control = control.clone();
                waiters.push(tokio::spawn(async move {
                    let mut wait = std::pin::pin!(control.wait_for_idle());
                    assert!(futures_util::poll!(wait.as_mut()).is_pending());
                    entered.send(()).unwrap();
                    wait.await
                }));
                timeout(TIMEOUT, observed).await.unwrap().unwrap();
            }
            {
                let mut abandoned = Box::pin(control.wait_for_idle());
                assert!(futures_util::poll!(abandoned.as_mut()).is_pending());
            }

            let registry = pi_rs_core::Registry::default();
            let agent = pi_rs_core::Agent {
                model: model.as_ref(),
                model_name: "fixture",
                registry: &registry,
                system_prompt: "",
                limits: Limits::default(),
            };
            let (_input, mut inputs) = tokio::sync::mpsc::channel(1);
            assert_eq!(
                agent
                    .run(
                        &mut original,
                        Some("independent original".into()),
                        &mut inputs,
                        &pi_rs_core::CancellationToken::new(),
                        &mut |_| {},
                    )
                    .await
                    .unwrap(),
                "answer"
            );
            assert_status(&control, true, false);
            if !drop_prompt {
                model.answer.release.notify_one();
                assert_eq!(timeout(TIMEOUT, prompt).await.unwrap().unwrap(), "answer");
            }
            waiters
        };
        for waiter in waiters {
            timeout(TIMEOUT, waiter)
                .await
                .expect("registered idle waiter did not wake")
                .unwrap()
                .unwrap();
        }
        assert_status(&control, false, false);
        if !drop_prompt {
            assert!(!settlements.try_recv().unwrap().aborted);
        }
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
        active.close().await.unwrap();
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(
            active.subscribe_run_settlement().try_recv(),
            Err(TryRecvError::Closed)
        );
        assert!(control.is_streaming().is_err());
        assert!(control.is_idle().is_err());
        assert!(
            control
                .wait_for_idle()
                .await
                .unwrap_err()
                .to_string()
                .contains("session is closed")
        );
    }
}

#[tokio::test]
async fn a_direct_agent_run_is_independent_of_the_sdk_controls() {
    let model = Arc::new(FixtureModel::default());
    let session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let control = session.controls();
    let mut settlements = session.subscribe_run_settlement();
    let registry = pi_rs_core::Registry::default();
    let agent = pi_rs_core::Agent {
        model: model.as_ref(),
        model_name: "fixture",
        registry: &registry,
        system_prompt: "",
        limits: Limits::default(),
    };
    let mut journal = session.journal().unwrap();
    let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
    let cancel = pi_rs_core::CancellationToken::new();
    let mut observer = |_: pi_rs_core::Notification<'_>| {};
    {
        let prompt = agent.run(
            &mut journal,
            Some("blocked".into()),
            &mut inputs,
            &cancel,
            &mut observer,
        );
        tokio::pin!(prompt);
        model.answer.wait(prompt.as_mut()).await;
        assert_status(&control, false, false);
        model.answer.release.notify_one();
        assert_eq!(timeout(TIMEOUT, prompt).await.unwrap().unwrap(), "answer");
    }

    let summary = agent.summarize(&mut journal, 0, &cancel, &mut observer);
    tokio::pin!(summary);
    model.summary.wait(summary.as_mut()).await;
    assert_status(&control, false, false);
    assert!(control.wait_for_idle().now_or_never().unwrap().is_ok());
    control.abort_compaction();
    model.summary.release.notify_one();
    timeout(TIMEOUT, summary).await.unwrap().unwrap();
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
}

#[tokio::test]
async fn manual_and_automatic_compaction_have_distinct_streaming_status() {
    let model = Arc::new(FixtureModel::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(Limits {
            context_window: Some(16_384),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let mut settlements = session.subscribe_run_settlement();
    let control = session.controls();
    {
        let mut journal = session.journal().unwrap();
        let mut restored = Session::from_records(journal.records().to_vec()).unwrap();
        restored.set_auto_compaction_control(journal.auto_compaction_control());
        *journal = restored;
    }
    let mut manual_wait = Box::pin(control.wait_for_idle());
    {
        let summary = session.summarize(0);
        tokio::pin!(summary);
        model.summary.wait(summary.as_mut()).await;
        assert_status(&control, false, true);
        assert!(futures_util::poll!(manual_wait.as_mut()).is_pending());
    }
    timeout(TIMEOUT, manual_wait).await.unwrap().unwrap();
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
    assert_status(&control, false, false);
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(16_384),
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    let prompt = session.prompt("blocked");
    tokio::pin!(prompt);
    model.summary.wait(prompt.as_mut()).await;
    assert_status(&control, true, true);
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
    let mut wait = Box::pin(control.wait_for_idle());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    model.summary.release.notify_one();

    model.answer.wait(prompt.as_mut()).await;
    assert_status(&control, true, false);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    model.answer.release.notify_one();
    let (answer, idle) = timeout(TIMEOUT, async { tokio::join!(prompt, wait) })
        .await
        .unwrap();
    answer.unwrap();
    idle.unwrap();
    assert!(!settlements.try_recv().unwrap().aborted);
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
    assert_status(&control, false, false);
}

#[tokio::test]
async fn terminal_failure_publishes_settlement_without_an_abort() {
    let mut session = SessionBuilder::new(Arc::new(FixtureModel::default()), "fixture")
        .in_memory()
        .unwrap();
    let mut settlements = session.subscribe_run_settlement();
    assert!(session.prompt("failed").await.is_err());
    assert!(!settlements.try_recv().unwrap().aborted);
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
}

#[tokio::test(start_paused = true)]
async fn idle_wait_spans_retry_backoff_and_the_retried_request() {
    for (abort, abort_in_backoff) in [(false, false), (true, false), (true, true)] {
        let model = Arc::new(FixtureModel::default());
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let control = session.controls();
        control
            .set_retry_settings(RetrySettings {
                enabled: true,
                max_retries: 1,
                base_delay_ms: 100,
                max_agent_delay_ms: 100,
            })
            .unwrap();
        let mut events = session.subscribe();
        let mut settlements = session.subscribe_run_settlement();
        let prompt = session.prompt("retry");
        tokio::pin!(prompt);
        timeout(TIMEOUT, async {
            loop {
                tokio::select! {
                    result = prompt.as_mut() => panic!("prompt finished before retry backoff: {result:?}"),
                    event = events.recv() => {
                        if matches!(event.unwrap(), SessionEvent::Retry(RetryEvent::Start { attempt: 1, .. })) {
                            break;
                        }
                    }
                }
            }
        }).await.unwrap();
        let mut wait = Box::pin(control.wait_for_idle());
        assert!(control.is_retrying().unwrap());
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
        if abort_in_backoff {
            control.abort();
        } else {
            tokio::time::advance(Duration::from_millis(100)).await;
            model.answer.wait(prompt.as_mut()).await;
            assert!(!control.is_retrying().unwrap());
            assert!(futures_util::poll!(wait.as_mut()).is_pending());
            assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
            if abort {
                control.abort();
            } else {
                model.answer.release.notify_one();
            }
        }
        let (result, idle) = timeout(TIMEOUT, async { tokio::join!(prompt, wait) })
            .await
            .unwrap();
        if abort {
            assert!(matches!(result, Err(Error::Cancelled)));
        } else {
            assert_eq!(result.unwrap(), "answer");
        }
        idle.unwrap();
        assert_eq!(
            model.attempts.load(Ordering::Relaxed),
            if abort_in_backoff { 1 } else { 2 }
        );
        let settlement = settlements.try_recv().unwrap();
        assert_eq!(settlement.aborted, abort);
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
        assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| {
            matches!(event, SessionEvent::RunEnded { run_id, succeeded }
                if run_id == settlement.run_id && succeeded != abort)
        }));
    }
}

#[derive(Default)]
struct NestedIdleHook {
    outer: OnceLock<SessionControl>,
}

#[async_trait::async_trait]
impl Extension for NestedIdleHook {
    fn id(&self) -> &str {
        "nested-idle-fixture"
    }

    fn handles_before_agent_start(&self) -> bool {
        true
    }

    async fn before_agent_start(
        &self,
        _: &BeforeAgentStartEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<BeforeAgentStartResult> {
        let outer = self.outer.get().unwrap();
        assert!(!outer.is_idle().unwrap());
        assert!(matches!(
            outer.wait_for_idle().await,
            Err(Error::Config(message)) if message.contains("active session callback")
        ));
        Ok(BeforeAgentStartResult::default())
    }
}

struct NestedPromptModel(Mutex<AgentSession>);

#[async_trait::async_trait]
impl Model for NestedPromptModel {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        assert_eq!(
            Box::pin(self.0.lock().await.prompt("inner")).await?,
            "answer"
        );
        FixtureModel::default().stream(request).await
    }
}

#[test]
fn nested_session_callback_rejects_waiting_for_the_outer_operation() {
    // Exercise both prompts on Rust's usual 2 MiB test-thread stack.
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(Box::pin(run_nested_prompt()));
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn run_nested_prompt() {
    let hook = Arc::new(NestedIdleHook::default());
    let inner = SessionBuilder::new(Arc::new(FixtureModel::default()), "fixture")
        .extension(hook.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    let mut inner_settlements = inner.subscribe_run_settlement();
    let mut outer = SessionBuilder::new(Arc::new(NestedPromptModel(Mutex::new(inner))), "fixture")
        .limits(Limits {
            model_timeout: Duration::from_secs(30),
            ..Limits::default()
        })
        .in_memory()
        .unwrap();
    assert!(hook.outer.set(outer.controls()).is_ok());
    let mut outer_settlements = outer.subscribe_run_settlement();

    let answer = timeout(Duration::from_secs(2), Box::pin(outer.prompt("outer")))
        .await
        .expect("the nested callback waited for the outer prompt")
        .unwrap();
    assert_eq!(answer, "answer");
    let inner = inner_settlements.try_recv().unwrap();
    let outer = outer_settlements.try_recv().unwrap();
    assert!(!inner.aborted && !outer.aborted);
    assert_ne!(inner.run_id, outer.run_id);
    assert_eq!(inner_settlements.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(outer_settlements.try_recv(), Err(TryRecvError::Empty));
}

#[derive(Default)]
struct BoundaryFixture {
    control: OnceLock<SessionControl>,
    image_start: Gate,
    preparation: Gate,
    before_settle: Gate,
    settled: Gate,
}

#[async_trait::async_trait]
impl Extension for BoundaryFixture {
    fn id(&self) -> &str {
        "activity-boundaries"
    }

    fn handles_before_agent_start(&self) -> bool {
        true
    }

    async fn before_agent_start(
        &self,
        _: &BeforeAgentStartEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<BeforeAgentStartResult> {
        let error = self
            .control
            .get()
            .unwrap()
            .wait_for_idle()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("active session callback"));
        self.preparation.pause().await;
        Ok(BeforeAgentStartResult::default())
    }

    fn handles_message_lifecycle(&self) -> bool {
        true
    }

    async fn message_lifecycle(
        &self,
        event: &MessageLifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<Message>> {
        if matches!(
            event,
            MessageLifecycleEvent::Start {
                message: Message::UserWithImages { .. },
            }
        ) {
            self.image_start.pause().await;
        }
        Ok(None)
    }

    fn handles_agent_before_settle(&self) -> bool {
        true
    }

    async fn agent_before_settle(
        &self,
        _: &AgentBeforeSettle,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<BoundaryDecision> {
        self.before_settle.pause().await;
        Ok(BoundaryDecision::default())
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        if matches!(event, LifecycleEvent::AgentSettled { .. }) {
            self.settled.pause().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn status_tracks_the_run_through_the_settled_boundary() {
    for (with_image, abort) in [(false, false), (true, false), (false, true)] {
        let extension = Arc::new(BoundaryFixture::default());
        let mut session = SessionBuilder::new(Arc::new(FixtureModel::default()), "fixture")
            .extension(extension.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        extension.control.set(control.clone()).ok().unwrap();
        let mut settlements = session.subscribe_run_settlement();
        let mut second_subscriber = session.subscribe_run_settlement();
        let prompt = async {
            if with_image {
                let attachment = ImageContent {
                    mime_type: "image/png".into(),
                    data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jV1sAAAAASUVORK5CYII=".into(),
                };
                session
                    .prompt_with_images("finish promptly", vec![attachment])
                    .await
            } else {
                session.prompt("finish promptly").await
            }
        };
        tokio::pin!(prompt);

        if with_image {
            extension.image_start.wait(prompt.as_mut()).await;
            assert_status(&control, true, false);
            extension.image_start.release.notify_one();
        }
        extension.preparation.wait(prompt.as_mut()).await;
        assert_status(&control, true, false);
        let mut wait = Box::pin(control.wait_for_idle());
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        extension.preparation.release.notify_one();

        extension.before_settle.wait(prompt.as_mut()).await;
        assert_status(&control, true, false);
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
        if abort {
            control.abort();
        }
        extension.before_settle.release.notify_one();

        extension.settled.wait(prompt.as_mut()).await;
        assert_status(&control, false, false);
        assert!(control.wait_for_idle().now_or_never().unwrap().is_ok());
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
        extension.settled.release.notify_one();
        let (result, settlement) = timeout(TIMEOUT, async {
            tokio::join!(prompt, async {
                wait.await.unwrap();
                settlements.try_recv().unwrap()
            })
        })
        .await
        .unwrap();
        if abort {
            assert!(matches!(result, Err(Error::Cancelled)));
        } else {
            assert_eq!(result.unwrap(), "answer");
        }
        assert_eq!(settlement.aborted, abort);
        assert_eq!(second_subscriber.try_recv().unwrap(), settlement);
        assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(second_subscriber.try_recv(), Err(TryRecvError::Empty));
    }
}

#[tokio::test]
async fn abort_during_before_agent_start_settles_without_dispatching() {
    let extension = Arc::new(BoundaryFixture::default());
    let mut session = SessionBuilder::new(Arc::new(FixtureModel::default()), "fixture")
        .extension(extension.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    let control = session.controls();
    assert!(extension.control.set(control.clone()).is_ok());
    let mut events = session.subscribe();
    let mut settlements = session.subscribe_run_settlement();
    let mut prompt = Box::pin(session.prompt("abort before starting"));
    extension.preparation.wait(prompt.as_mut()).await;
    let mut wait = Box::pin(control.wait_for_idle());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
    control.abort();
    extension.preparation.release.notify_one();
    let (result, settlement) = timeout(TIMEOUT, async {
        tokio::join!(prompt, async {
            wait.await.unwrap();
            settlements.try_recv().unwrap()
        })
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(settlement.aborted);
    assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| {
        matches!(event, SessionEvent::RunEnded { run_id, succeeded: false }
            if run_id == settlement.run_id)
    }));
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
    assert!(
        !session
            .journal()
            .unwrap()
            .records()
            .iter()
            .any(|record| { matches!(record.event, Event::ModelRequested { .. }) })
    );
}

#[tokio::test]
async fn switching_drains_both_notification_streams_before_reusing_the_session() {
    use pi_rs_core::{ThinkingLevelBinding, ThinkingLevelCapabilities};
    use tokio::sync::broadcast::error::TryRecvError;

    let model = Arc::new(FixtureModel::default());
    let builder = || {
        SessionBuilder::new(model.clone(), "fixture")
            .provider("local")
            .unwrap()
    };
    let mut session = builder().in_memory().unwrap();
    let levels = ThinkingLevelCapabilities {
        provider: "local",
        model: "fixture",
        levels: &["off", "low", "high"],
    };
    let bind = |provider: &str, name: &str, level: &str| {
        Ok(ThinkingLevelBinding {
            provider: provider.to_owned(),
            model: name.to_owned(),
            level: level.to_owned(),
            client: model.clone(),
        })
    };
    let mut old_levels = session.subscribe_thinking_level_changes();
    let mut old_runs = session.subscribe_run_settlement();
    session
        .set_thinking_level(levels, "high", bind)
        .await
        .unwrap();
    assert_eq!(session.prompt("first").await.unwrap(), "answer");

    // Do not consume either channel before the replacement. Buffered events
    // must survive closing the old session without leaking into the new one.
    session
        .new_session_with_hooks(builder(), None)
        .await
        .unwrap();
    let mut new_levels = session.subscribe_thinking_level_changes();
    let mut new_runs = session.subscribe_run_settlement();
    assert_eq!(new_levels.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(new_runs.try_recv(), Err(TryRecvError::Empty));
    session
        .set_thinking_level(levels, "low", bind)
        .await
        .unwrap();
    assert_eq!(session.prompt("second").await.unwrap(), "answer");

    assert_eq!(old_levels.try_recv().unwrap().level, "high");
    assert_eq!(old_levels.try_recv(), Err(TryRecvError::Closed));
    let first = old_runs.try_recv().unwrap();
    assert!(!first.aborted);
    assert_eq!(old_runs.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(new_levels.try_recv().unwrap().level, "low");
    let second = new_runs.try_recv().unwrap();
    assert!(!second.aborted);
    assert_ne!(first.run_id, second.run_id);
    assert_eq!(new_levels.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(new_runs.try_recv(), Err(TryRecvError::Empty));
    session.close().await.unwrap();
    assert_eq!(new_levels.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(new_runs.try_recv(), Err(TryRecvError::Closed));
}
