use std::{
    fmt::Debug,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Wake, Waker},
    time::Duration,
};

use pi_rs_core::{
    AgentSession, BranchSummaryOptions, CancellationToken, CompactionEvent, CompactionTokens,
    CompactionTrigger, Error, Event, Extension, ExtensionResult, ExtensionState, LifecycleEvent,
    Limits, Message, Model, ModelEvent, ModelRequest, ModelStream, SessionBuilder, TreeDecision,
    TreeNavigationOptions, TreePreparation, Usage,
};
use tokio::{sync::Notify, time::timeout};

const TIMEOUT: Duration = Duration::from_secs(5);

struct ManualEndAtWake {
    events: Mutex<tokio::sync::broadcast::Receiver<Arc<CompactionEvent>>>,
    ended: Mutex<Option<bool>>,
}

impl ManualEndAtWake {
    fn new(mut events: tokio::sync::broadcast::Receiver<Arc<CompactionEvent>>) -> Arc<Self> {
        assert!(matches!(
            &*events.try_recv().unwrap(),
            CompactionEvent::Started {
                reason: CompactionTrigger::Manual
            }
        ));
        Arc::new(Self {
            events: Mutex::new(events),
            ended: Mutex::new(None),
        })
    }

    fn check_pending(self: &Arc<Self>, wait: Pin<&mut impl Future>) {
        let waker = Waker::from(self.clone());
        assert!(wait.poll(&mut Context::from_waker(&waker)).is_pending());
    }

    fn assert_ended_before_wake(&self) {
        assert_eq!(*self.ended.lock().unwrap(), Some(true));
    }
}

impl Wake for ManualEndAtWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut ended = self.ended.lock().unwrap();
        if ended.is_none() {
            *ended = Some(self.events.lock().unwrap().try_recv().is_ok_and(|event| {
                matches!(
                    &*event,
                    CompactionEvent::Ended {
                        reason: CompactionTrigger::Manual,
                        ..
                    }
                )
            }));
        }
    }
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn block(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }

    async fn wait<T: Debug>(&self, operation: Pin<&mut impl Future<Output = T>>) {
        timeout(TIMEOUT, async {
            tokio::select! {
                result = operation => panic!("operation finished before reaching the gate: {result:?}"),
                () = self.entered.notified() => {}
            }
        })
        .await
        .expect("operation did not reach the gate");
    }

    fn open(&self) {
        self.release.notify_one();
    }
}

#[derive(Default)]
struct Fixture {
    summary: Gate,
    response: Gate,
}

#[async_trait::async_trait]
impl Model for Fixture {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let summary = request.messages.iter().any(|message| match message {
            Message::User { content } => {
                content.starts_with("Summarize only this older conversation.")
            }
            Message::System { content } => {
                content.starts_with("Summarize the supplied conversation for use as context.")
            }
            _ => false,
        });
        let text = if summary {
            self.summary.block().await;
            "fixture summary"
        } else {
            if matches!(request.messages.last(), Some(Message::User { content })
                if content == "blocked response")
            {
                self.response.block().await;
            }
            "fixture response"
        };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(text.into())),
            Ok(ModelEvent::Complete {
                calls: Vec::new(),
                usage: Some(Usage {
                    input_tokens: 10,
                    output_tokens: 2,
                }),
            }),
        ])))
    }
}

#[tokio::test]
async fn manual_compaction_status_without_event_subscribers() {
    let model = Arc::new(Fixture::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let control = session.controls();
    assert!(!control.is_compacting().unwrap());

    {
        let response = session.prompt("blocked response");
        tokio::pin!(response);
        model.response.wait(response.as_mut()).await;
        assert!(!control.is_compacting().unwrap());
        model.response.open();
        timeout(TIMEOUT, response).await.unwrap().unwrap();
    }

    for drop_future in [true, false] {
        {
            let summary = session.summarize(0);
            tokio::pin!(summary);
            model.summary.wait(summary.as_mut()).await;
            assert!(control.is_compacting().unwrap());
            if !drop_future {
                model.summary.open();
                timeout(TIMEOUT, summary).await.unwrap().unwrap();
            }
        }
        assert!(!control.is_compacting().unwrap());
    }
}

async fn threshold_fixture() -> (Arc<Fixture>, AgentSession) {
    let model = Arc::new(Fixture::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(Limits {
            context_window: Some(16_384),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let control = session.controls();
    control.set_auto_compaction_enabled(true).unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(16_384),
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    (model, session)
}

#[tokio::test]
async fn threshold_compaction_clears_before_the_ordinary_request() {
    let (model, mut session) = threshold_fixture().await;
    let control = session.controls();
    let prompt = session.prompt("blocked response");
    tokio::pin!(prompt);
    model.summary.wait(prompt.as_mut()).await;
    assert!(control.is_compacting().unwrap());
    model.summary.open();

    model.response.wait(prompt.as_mut()).await;
    assert!(!control.is_compacting().unwrap());
    model.response.open();
    timeout(TIMEOUT, prompt).await.unwrap().unwrap();
    assert!(!control.is_compacting().unwrap());
}

#[tokio::test]
async fn aborting_prestart_threshold_compaction_keeps_the_prompt_running() {
    let (model, mut session) = threshold_fixture().await;
    let control = session.controls();
    let mut compactions = session.subscribe_compaction();
    {
        let prompt = session.prompt("blocked response");
        tokio::pin!(prompt);
        model.summary.wait(prompt.as_mut()).await;
        assert!(control.is_compacting().unwrap());
        assert!(matches!(
            &*compactions.try_recv().unwrap(),
            CompactionEvent::Started {
                reason: CompactionTrigger::Threshold,
            }
        ));

        control.abort_compaction();
        model.response.wait(prompt.as_mut()).await;
        assert!(!control.is_compacting().unwrap());
        assert!(matches!(
            &*compactions.try_recv().unwrap(),
            CompactionEvent::Ended {
                reason: CompactionTrigger::Threshold,
                result: None,
                aborted: true,
                will_retry: false,
                error_message: None,
            }
        ));

        model.response.open();
        assert_eq!(
            timeout(TIMEOUT, prompt).await.unwrap().unwrap(),
            "fixture response"
        );
    }
    assert!(matches!(
        compactions.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(
        !session
            .journal()
            .unwrap()
            .records()
            .iter()
            .any(|record| matches!(record.event, Event::Compacted { .. }))
    );
}

#[tokio::test]
async fn replacing_or_sharing_settings_does_not_move_session_status() {
    let model = Arc::new(Fixture::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let shared = pi_rs_core::AutoCompactionControl::default();
    let mut other_journal =
        pi_rs_core::Session::with_store(pi_rs_core::MemoryStore::default()).unwrap();
    other_journal.set_auto_compaction_control(shared.clone());
    let other = SessionBuilder::new(Arc::new(Fixture::default()), "other")
        .build(other_journal)
        .unwrap();
    let control = session.controls();
    let other_control = other.controls();
    session
        .journal()
        .unwrap()
        .set_auto_compaction_control(shared);
    session.prompt("older context").await.unwrap();

    let summary = session.summarize(0);
    tokio::pin!(summary);
    model.summary.wait(summary.as_mut()).await;
    assert!(control.is_compacting().unwrap());
    assert!(!other_control.is_compacting().unwrap());
    model.summary.open();
    timeout(TIMEOUT, summary).await.unwrap().unwrap();
    assert!(!control.is_compacting().unwrap());
}

#[tokio::test]
async fn manual_compaction_publishes_ended_before_waking_idle_waiter() {
    let model = Arc::new(Fixture::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    session.prompt("older context").await.unwrap();
    let control = session.controls();
    let events = session.subscribe_compaction();
    let mut summary = Box::pin(session.summarize(0));
    model.summary.wait(summary.as_mut()).await;
    let at_wake = ManualEndAtWake::new(events);
    let mut wait = Box::pin(control.wait_for_idle());
    at_wake.check_pending(wait.as_mut());

    model.summary.open();
    timeout(TIMEOUT, summary).await.unwrap().unwrap();
    at_wake.assert_ended_before_wake();
    timeout(TIMEOUT, wait).await.unwrap().unwrap();
}

#[derive(Default)]
struct ManualFailureHook {
    failure: Gate,
}

#[async_trait::async_trait]
impl Extension for ManualFailureHook {
    fn id(&self) -> &str {
        "manual-compaction-failure"
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        if matches!(event, LifecycleEvent::SessionCompactFailed { .. }) {
            self.failure.block().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn cancelling_manual_compaction_releases_idle_wait_before_failure_callback_finishes() {
    let model = Arc::new(Fixture::default());
    let hooks = Arc::new(ManualFailureHook::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hooks.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    session.prompt("older context").await.unwrap();
    let control = session.controls();
    let events = session.subscribe_compaction();
    let summary = session.summarize(0);
    tokio::pin!(summary);
    model.summary.wait(summary.as_mut()).await;
    assert!(control.is_compacting().unwrap());

    let at_wake = ManualEndAtWake::new(events);
    let mut wait = Box::pin(control.wait_for_idle());
    at_wake.check_pending(wait.as_mut());
    control.abort();
    hooks.failure.wait(summary.as_mut()).await;
    assert!(control.is_idle().unwrap());
    at_wake.assert_ended_before_wake();
    timeout(TIMEOUT, wait).await.unwrap().unwrap();
    hooks.failure.open();
    assert!(matches!(
        timeout(TIMEOUT, summary).await.unwrap(),
        Err(Error::Cancelled)
    ));
    assert!(!control.is_compacting().unwrap());
}

#[derive(Default)]
struct TreeHooks {
    trigger_turn: bool,
    preflight: Gate,
    completion: Gate,
    preparation_token: std::sync::Mutex<Option<CancellationToken>>,
}

#[async_trait::async_trait]
impl Extension for TreeHooks {
    fn id(&self) -> &str {
        "compaction-status-tree"
    }

    fn handles_tree_navigation(&self) -> bool {
        true
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    async fn before_tree(
        &self,
        preparation: &TreePreparation,
        _: Option<&ExtensionState>,
        cancellation: &CancellationToken,
    ) -> ExtensionResult<Option<TreeDecision>> {
        assert!(preparation.user_wants_summary);
        *self.preparation_token.lock().unwrap() = Some(cancellation.clone());
        self.preflight.block().await;
        Ok(None)
    }

    async fn lifecycle_with_host(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn pi_rs_core::ToolHost>,
    ) -> ExtensionResult<()> {
        if let LifecycleEvent::SessionTree {
            new_leaf_id,
            old_leaf_id,
            summary_entry,
            ..
        } = event
        {
            let summary = summary_entry.as_ref().expect("committed branch summary");
            assert_eq!(*new_leaf_id, summary.id);
            assert_ne!(new_leaf_id, old_leaf_id);
            self.completion.block().await;
            if self.trigger_turn {
                host.send_message(
                    pi_rs_core::CustomMessage {
                        custom_type: "tree".into(),
                        content: pi_rs_core::ContextContent::Text("blocked response".into()),
                        display: false,
                        details: None,
                    },
                    pi_rs_core::CustomMessageDelivery::TriggerTurn,
                )
                .await?;
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn branch_compaction_status_ends_before_the_session_tree_hook() {
    observe_navigation_and_wait(false).await;
}

#[tokio::test]
async fn idle_wait_includes_the_turn_started_by_the_session_tree_hook() {
    observe_navigation_and_wait(true).await;
}

async fn observe_navigation_and_wait(trigger_turn: bool) {
    let model = Arc::new(Fixture::default());
    let hooks = Arc::new(TreeHooks {
        trigger_turn,
        ..Default::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hooks.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    session.prompt("first branch turn").await.unwrap();
    let selected = session.journal().unwrap().head();
    session.prompt("abandoned turn").await.unwrap();
    let control = session.controls();
    assert!(!control.is_compacting().unwrap());

    let navigation = session.navigate_tree(
        selected,
        TreeNavigationOptions {
            summary: Some(BranchSummaryOptions {
                instructions: None,
                reserve_tokens: 1024,
            }),
            ..Default::default()
        },
    );
    tokio::pin!(navigation);
    hooks.preflight.wait(navigation.as_mut()).await;
    assert!(control.is_compacting().unwrap());
    let mut wait = Box::pin(control.wait_for_idle());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    hooks.preflight.open();

    model.summary.wait(navigation.as_mut()).await;
    assert!(control.is_compacting().unwrap());
    control.abort_compaction();
    assert!(futures_util::poll!(navigation.as_mut()).is_pending());
    model.summary.open();

    hooks.completion.wait(navigation.as_mut()).await;
    assert!(!control.is_compacting().unwrap());
    control.abort_branch_summary();
    assert!(
        !hooks
            .preparation_token
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .is_cancelled()
    );
    assert!(control.is_idle().unwrap());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    hooks.completion.open();

    if trigger_turn {
        model.response.wait(navigation.as_mut()).await;
        assert!(control.is_streaming().unwrap());
        assert!(!control.is_idle().unwrap());
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        model.response.open();
    }
    let (result, idle) = timeout(TIMEOUT, async { tokio::join!(navigation, wait) })
        .await
        .unwrap();
    idle.unwrap();
    let result = result.unwrap();
    assert!(matches!(
        result.summary_entry.unwrap().event,
        Event::BranchSummary { summary, .. } if summary == "fixture summary"
    ));
    assert!(!control.is_compacting().unwrap());
}

#[tokio::test]
async fn branch_summary_abort_preserves_the_branch_and_leaves_later_prompts_running() {
    for (start_summary, drop_navigation) in [(false, false), (true, false), (true, true)] {
        let model = Arc::new(Fixture::default());
        let hooks = Arc::new(TreeHooks::default());
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(hooks.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first branch turn").await.unwrap();
        let selected = session.journal().unwrap().head();
        session.prompt("abandoned turn").await.unwrap();
        let messages = session.messages().unwrap();
        let (head, first_record) = {
            let journal = session.journal().unwrap();
            (journal.head(), journal.records().len())
        };
        let control = session.controls();

        {
            let navigation = session.navigate_tree(
                selected,
                TreeNavigationOptions {
                    summary: Some(BranchSummaryOptions {
                        instructions: None,
                        reserve_tokens: 1024,
                    }),
                    ..Default::default()
                },
            );
            tokio::pin!(navigation);
            hooks.preflight.wait(navigation.as_mut()).await;
            if start_summary {
                hooks.preflight.open();
                model.summary.wait(navigation.as_mut()).await;
            }
            if !drop_navigation {
                control.abort_branch_summary();
                assert!(matches!(
                    timeout(TIMEOUT, navigation).await.unwrap(),
                    Err(Error::Cancelled)
                ));
            }
        }

        assert_eq!(session.messages().unwrap(), messages);
        {
            let journal = session.journal().unwrap();
            // A dispatched model request can add accounting records to the
            // same branch even when the branch transition is cancelled.
            assert!(journal.branch().iter().any(|record| record.id == head));
            if !start_summary {
                assert_eq!(journal.head(), head);
            }
            assert!(
                journal.records()[first_record..]
                    .iter()
                    .all(|record| !matches!(
                        record.event,
                        Event::Checkout { .. } | Event::BranchSummary { .. }
                    ))
            );
        }

        let response = session.prompt("blocked response");
        tokio::pin!(response);
        model.response.wait(response.as_mut()).await;
        control.abort_branch_summary();
        model.response.open();
        assert_eq!(
            timeout(TIMEOUT, response).await.unwrap().unwrap(),
            "fixture response"
        );
    }
}

#[derive(Default)]
struct CancellingSummaryPreparation(std::sync::Mutex<Option<pi_rs_core::SessionControl>>);

#[async_trait::async_trait]
impl Model for CancellingSummaryPreparation {
    async fn prepare_context<'a>(
        &'a self,
        request: &ModelRequest,
    ) -> pi_rs_core::Result<Option<Arc<dyn Model + 'a>>> {
        if matches!(request.messages.first(), Some(Message::System { content })
            if content.starts_with("Summarize the supplied conversation for use as context."))
        {
            self.0
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .abort_branch_summary();
            return Err(Error::Model(
                "fixture preparation error after cancellation".into(),
            ));
        }
        Ok(None)
    }

    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        Fixture::default().stream(request).await
    }
}

#[tokio::test]
async fn accepted_branch_summary_abort_takes_precedence_over_preparation_error() {
    let model = Arc::new(CancellingSummaryPreparation::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    *model.0.lock().unwrap() = Some(session.controls());
    session.prompt("first branch turn").await.unwrap();
    let selected = session.journal().unwrap().head();
    session.prompt("abandoned turn").await.unwrap();
    let head = session.journal().unwrap().head();

    let result = session
        .navigate_tree(
            selected,
            TreeNavigationOptions {
                summary: Some(BranchSummaryOptions {
                    instructions: None,
                    reserve_tokens: 1024,
                }),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
    assert_eq!(session.journal().unwrap().head(), head);
}

#[derive(Default)]
struct NestedSummary {
    inner_finished: Gate,
}

#[async_trait::async_trait]
impl Extension for NestedSummary {
    fn id(&self) -> &str {
        "nested-summary-fixture"
    }

    fn handles_before_summary_compaction(&self) -> bool {
        true
    }

    async fn before_summary_compaction(
        &self,
        _: &pi_rs_core::CompactionPreparation,
        _: Option<&ExtensionState>,
        _: Arc<dyn pi_rs_core::ToolHost>,
    ) -> ExtensionResult<Option<pi_rs_core::BeforeSummaryCompactionResult>> {
        let mut journal =
            pi_rs_core::Session::with_store(pi_rs_core::MemoryStore::default()).unwrap();
        let model = Fixture::default();
        let registry = pi_rs_core::Registry::default();
        let agent = pi_rs_core::Agent {
            model: &model,
            model_name: "nested",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let result = agent
            .summarize(&mut journal, 0, &CancellationToken::new(), &mut |_| {})
            .await;
        assert!(
            matches!(result, Err(Error::Config(message)) if message.contains("Nothing to compact"))
        );
        self.inner_finished.block().await;
        Ok(None)
    }
}

#[tokio::test]
async fn a_nested_summary_cannot_finish_compaction_for_another_journal() {
    let model = Arc::new(Fixture::default());
    let hook = Arc::new(NestedSummary::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hook.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    session.prompt("older context").await.unwrap();
    let mut events = session.subscribe_compaction();
    let control = session.controls();
    let summary = session.summarize(0);
    tokio::pin!(summary);

    hook.inner_finished.wait(summary.as_mut()).await;
    assert!(control.is_compacting().unwrap());
    assert!(matches!(
        &*events.try_recv().unwrap(),
        pi_rs_core::CompactionEvent::Started { .. }
    ));
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    hook.inner_finished.open();
    model.summary.wait(summary.as_mut()).await;
    assert!(control.is_compacting().unwrap());
    model.summary.open();
    timeout(TIMEOUT, summary).await.unwrap().unwrap();
    assert!(!control.is_compacting().unwrap());
    assert!(matches!(
        &*events.try_recv().unwrap(),
        pi_rs_core::CompactionEvent::Ended {
            result: Some(_),
            ..
        }
    ));
}
