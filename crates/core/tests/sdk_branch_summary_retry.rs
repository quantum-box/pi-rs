use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use pi_rs_core::{
    AgentSession, BranchSummaryOptions, BranchSummaryRetryEvent as RetryPhase, Error, Event,
    Message, Model, ModelEvent, ModelRequest, ModelStream, RetryEvent, RetrySettings,
    SessionBuilder, SessionEvent, TreeNavigationOptions, TreeNavigationResult,
};
use tokio::sync::Notify;
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

const TIMEOUT: Duration = Duration::from_secs(5);
const BACKOFF_MS: u64 = 60_000;

#[derive(Clone, Copy)]
enum SummaryPlan {
    FirstAttemptSucceeds,
    TwoFailuresThenSuccess,
    AlwaysRetryable,
    BlockRetryPreparation,
}

struct Fixture {
    plan: SummaryPlan,
    attempts: AtomicUsize,
    preparing_retry: Notify,
}

#[async_trait::async_trait]
impl Model for Fixture {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let summary = matches!(request.messages.first(), Some(Message::System { content })
            if content.starts_with("Summarize the supplied conversation for use as context."));
        let text = if summary {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            match self.plan {
                SummaryPlan::FirstAttemptSucceeds => {}
                SummaryPlan::TwoFailuresThenSuccess if attempt >= 2 => {}
                _ => return Err(Error::RetryableModel("temporary outage".into())),
            }
            "branch summary"
        } else {
            "response"
        };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(text.into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])))
    }

    fn fit_output_to_context(&self, _: &str) -> bool {
        matches!(self.plan, SummaryPlan::BlockRetryPreparation)
            && self.attempts.load(Ordering::SeqCst) > 0
    }

    async fn context_window(&self, model: &str) -> Option<u32> {
        if self.fit_output_to_context(model) {
            self.preparing_retry.notify_one();
            std::future::pending::<()>().await;
        }
        Some(128_000)
    }
}

async fn session_with_history(
    plan: SummaryPlan,
    enabled: bool,
    max_retries: u32,
    delay_ms: u64,
) -> (AgentSession, Arc<Fixture>, u64) {
    let fixture = Arc::new(Fixture {
        plan,
        attempts: AtomicUsize::new(0),
        preparing_retry: Notify::new(),
    });
    let mut session = SessionBuilder::new(fixture.clone(), "fixture")
        .in_memory()
        .unwrap();
    session
        .controls()
        .set_retry_settings(RetrySettings {
            enabled,
            max_retries,
            base_delay_ms: delay_ms,
            max_agent_delay_ms: delay_ms,
        })
        .unwrap();
    session.prompt("keep this turn").await.unwrap();
    let selected = session.journal().unwrap().head();
    session
        .prompt("summarize this abandoned turn")
        .await
        .unwrap();
    (session, fixture, selected)
}

fn summary_options() -> TreeNavigationOptions<'static> {
    TreeNavigationOptions {
        summary: Some(BranchSummaryOptions {
            instructions: None,
            reserve_tokens: 1024,
        }),
        ..Default::default()
    }
}

fn scheduled(attempt: u32, max_attempts: u32, delay_ms: u64) -> RetryPhase {
    RetryPhase::Scheduled {
        attempt,
        max_attempts,
        delay_ms,
        error_message: "temporary outage".into(),
    }
}

#[test]
fn branch_summary_retry_payloads_match_pi_for_webview_hosts() {
    let events = [
        scheduled(2, 3, 125),
        RetryPhase::AttemptStarted,
        RetryPhase::Finished,
    ];
    assert_eq!(
        serde_json::to_value(events).unwrap(),
        serde_json::json!([
            {"type":"summarization_retry_scheduled", "attempt":2, "maxAttempts":3,
             "delayMs":125, "errorMessage":"temporary outage"},
            {"type":"summarization_retry_attempt_start", "source":"branchSummary"},
            {"type":"summarization_retry_finished"}
        ])
    );
}

fn take_phases(events: &mut Receiver<RetryPhase>) -> Vec<RetryPhase> {
    let mut phases = Vec::new();
    loop {
        match events.try_recv() {
            Ok(event) => phases.push(event),
            Err(TryRecvError::Empty) => return phases,
            Err(error) => panic!("branch summary retry events unavailable: {error}"),
        }
    }
}

fn assert_branch_preserved(session: &AgentSession, old_head: u64, first_record: usize) {
    let journal = session.journal().unwrap();
    // The failed provider request can leave accounting entries on this branch.
    assert!(journal.branch().iter().any(|record| record.id == old_head));
    assert!(journal.records()[first_record..].iter().all(|record| {
        !matches!(
            record.event,
            Event::Checkout { .. }
                | Event::BranchSummary { .. }
                | Event::BranchModelSelected { .. }
        )
    }));
    assert!(!session.controls().is_retrying().unwrap());
}

#[tokio::test]
async fn branch_summary_retry_phases_keep_legacy_events_and_commit_summary() {
    let (mut session, fixture, selected) =
        session_with_history(SummaryPlan::TwoFailuresThenSuccess, true, 2, 0).await;
    let mut detailed = session.subscribe_branch_summary_retry();
    let mut legacy = session.subscribe();
    let mut compaction = session.subscribe_compaction();

    let result = session
        .navigate_tree(selected, summary_options())
        .await
        .unwrap();
    assert!(
        matches!(result.summary_entry.unwrap().event, Event::BranchSummary { summary, .. }
        if summary == "branch summary")
    );
    assert_eq!(fixture.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        take_phases(&mut detailed),
        [
            scheduled(1, 2, 0),
            RetryPhase::AttemptStarted,
            scheduled(2, 2, 0),
            RetryPhase::AttemptStarted,
            RetryPhase::Finished,
        ]
    );
    let mut retries = Vec::new();
    while let Ok(event) = legacy.try_recv() {
        if let SessionEvent::Retry(event) = event {
            retries.push(event);
        }
    }
    assert!(matches!(retries.as_slice(), [
        RetryEvent::Start { attempt: 1, max_attempts: 2, delay_ms: 0, error_message: first },
        RetryEvent::Start { attempt: 2, max_attempts: 2, delay_ms: 0, error_message: second },
        RetryEvent::End { success: true, attempt: 2, final_error: None }
    ] if first == "temporary outage" && second == "temporary outage"));
    assert!(matches!(compaction.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn branch_summary_retry_exhaustion_finishes_without_checkout() {
    let (mut session, fixture, selected) =
        session_with_history(SummaryPlan::AlwaysRetryable, true, 1, 0).await;
    let mut events = session.subscribe_branch_summary_retry();
    let (head, count) = branch_position(&session);

    let result = session.navigate_tree(selected, summary_options()).await;
    assert!(matches!(result, Err(Error::RetryableModel(message)) if message == "temporary outage"));
    assert_eq!(fixture.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        take_phases(&mut events),
        [
            scheduled(1, 1, 0),
            RetryPhase::AttemptStarted,
            RetryPhase::Finished,
        ]
    );
    assert_branch_preserved(&session, head, count);
}

fn branch_position(session: &AgentSession) -> (u64, usize) {
    let journal = session.journal().unwrap();
    (journal.head(), journal.records().len())
}

async fn receive_while_navigating(
    mut navigation: std::pin::Pin<
        &mut impl std::future::Future<Output = pi_rs_core::Result<TreeNavigationResult>>,
    >,
    events: &mut Receiver<RetryPhase>,
) -> RetryPhase {
    tokio::time::timeout(TIMEOUT, async {
        tokio::select! {
            result = &mut navigation => panic!("navigation finished before the retry event: {result:?}"),
            event = events.recv() => event.unwrap(),
        }
    })
    .await
    .expect("navigation did not announce its retry")
}

#[tokio::test]
async fn branch_summary_retry_backoff_abort_finishes_without_dispatch_or_checkout() {
    for abort_only_retry in [false, true] {
        let (mut session, fixture, selected) =
            session_with_history(SummaryPlan::AlwaysRetryable, true, 1, BACKOFF_MS).await;
        let mut events = session.subscribe_branch_summary_retry();
        let (head, count) = branch_position(&session);
        let control = session.controls();
        let mut navigation = Box::pin(session.navigate_tree(selected, summary_options()));

        assert_eq!(
            receive_while_navigating(navigation.as_mut(), &mut events).await,
            scheduled(1, 1, BACKOFF_MS)
        );
        assert!(control.is_retrying().unwrap());
        if abort_only_retry {
            control.abort_retry().unwrap();
        } else {
            control.abort_branch_summary();
        }
        let result = tokio::time::timeout(TIMEOUT, navigation).await.unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(take_phases(&mut events), [RetryPhase::Finished]);
        assert_eq!(fixture.attempts.load(Ordering::SeqCst), 1);
        assert_branch_preserved(&session, head, count);
    }
}

#[tokio::test]
async fn branch_summary_retry_drop_finishes_before_stream_closes() {
    let (mut session, fixture, selected) =
        session_with_history(SummaryPlan::AlwaysRetryable, true, 1, BACKOFF_MS).await;
    let mut events = session.subscribe_branch_summary_retry();
    let (head, count) = branch_position(&session);

    let mut navigation = Box::pin(session.navigate_tree(selected, summary_options()));
    assert_eq!(
        receive_while_navigating(navigation.as_mut(), &mut events).await,
        scheduled(1, 1, BACKOFF_MS)
    );
    drop(navigation);
    assert_eq!(fixture.attempts.load(Ordering::SeqCst), 1);
    assert_branch_preserved(&session, head, count);
    session.close().await.unwrap();

    assert_eq!(events.try_recv().unwrap(), RetryPhase::Finished);
    assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
    assert!(matches!(
        session.subscribe_branch_summary_retry().try_recv(),
        Err(TryRecvError::Closed)
    ));
}

#[tokio::test]
async fn branch_summary_retry_preparation_cancellation_finishes_without_dispatch() {
    let (mut session, fixture, selected) =
        session_with_history(SummaryPlan::BlockRetryPreparation, true, 1, 0).await;
    let mut events = session.subscribe_branch_summary_retry();
    let (head, count) = branch_position(&session);
    let control = session.controls();

    let mut navigation = Box::pin(session.navigate_tree(selected, summary_options()));
    tokio::time::timeout(TIMEOUT, async {
        tokio::select! {
            result = &mut navigation => panic!("navigation finished before retry preparation: {result:?}"),
            () = fixture.preparing_retry.notified() => {}
        }
    }).await.expect("navigation did not reach retry preparation");
    assert_eq!(
        take_phases(&mut events),
        [scheduled(1, 1, 0), RetryPhase::AttemptStarted]
    );
    assert!(!control.is_retrying().unwrap());
    control.abort_branch_summary();
    let result = tokio::time::timeout(TIMEOUT, navigation).await.unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert_eq!(take_phases(&mut events), [RetryPhase::Finished]);
    assert_eq!(fixture.attempts.load(Ordering::SeqCst), 1);
    assert_branch_preserved(&session, head, count);
}

#[tokio::test]
async fn branch_summary_retry_stream_stays_quiet_without_a_scheduled_retry() {
    for (plan, enabled) in [
        (SummaryPlan::FirstAttemptSucceeds, true),
        (SummaryPlan::AlwaysRetryable, false),
    ] {
        let (mut session, fixture, selected) = session_with_history(plan, enabled, 1, 0).await;
        let mut events = session.subscribe_branch_summary_retry();
        let result = session.navigate_tree(selected, summary_options()).await;
        assert_eq!(result.is_ok(), enabled);
        assert_eq!(fixture.attempts.load(Ordering::SeqCst), 1);
        assert!(take_phases(&mut events).is_empty());
        drop(session);
        assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
    }
}
