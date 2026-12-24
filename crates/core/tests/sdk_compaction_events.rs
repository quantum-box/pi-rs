use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use pi_rs_core::{
    Compaction, CompactionEvent, CompactionTokens, CompactionTrigger, Error, Event, Limits, Model,
    ModelEvent, ModelFailure, ModelRequest, ModelStream, Record, RetrySettings, RunState, Session,
    SessionBuilder, SessionEvent, Usage, UsageReport,
};
use tokio::sync::broadcast::{self, error::TryRecvError};

#[derive(Default)]
struct Fixture {
    summary_failure: Option<&'static str>,
    retryable_overflow: Option<std::ops::Range<usize>>,
    transient_failure_at: Option<usize>,
    preparation_failures_left: AtomicUsize,
    length_limited_turn: Option<usize>,
    length_limited_summary: bool,
    stream_partial_before_failure: bool,
    summary_settlement: Option<Arc<SummarySettlement>>,
    wait_for_summary: Option<Arc<tokio::sync::Notify>>,
    high_usage_from: Option<usize>,
    wait_for_turn: Option<(usize, Arc<tokio::sync::Notify>)>,
    turn_attempts: AtomicUsize,
    summary_attempts: AtomicUsize,
    settlements: Mutex<Vec<uuid::Uuid>>,
    turn_messages: Mutex<Vec<Vec<pi_rs_core::Message>>>,
}

#[derive(Default)]
struct SummarySettlement {
    seen: AtomicBool,
    saved: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Model for Fixture {
    async fn prepare_context<'a>(
        &'a self,
        _: &ModelRequest,
    ) -> pi_rs_core::Result<Option<Arc<dyn Model + 'a>>> {
        if self
            .preparation_failures_left
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(Error::RetryableModel("temporary preparation outage".into()));
        }
        Ok(None)
    }

    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let summary = request.messages.iter().any(|message| {
            matches!(message, pi_rs_core::Message::User { content }
                if content.starts_with("Summarize only this older conversation."))
        });
        let mut input_tokens = 10;
        let length_limited;
        if summary {
            let attempt = self.summary_attempts.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &self.wait_for_summary {
                gate.notified().await;
            }
            input_tokens = 11;
            length_limited = self.length_limited_summary;
            if attempt == 0
                && let Some(message) = self.summary_failure
            {
                let error = Error::RetryableModel(message.into());
                if self.stream_partial_before_failure {
                    return Ok(Box::pin(futures_util::stream::iter([
                        Ok(ModelEvent::Text("partial summary".into())),
                        Err(error),
                    ])));
                }
                return Err(error);
            }
        } else {
            self.turn_messages.lock().unwrap().push(request.messages);
            let attempt = self.turn_attempts.fetch_add(1, Ordering::SeqCst);
            length_limited = self.length_limited_turn == Some(attempt);
            if let Some((index, gate)) = &self.wait_for_turn
                && attempt == *index
            {
                gate.notified().await;
            }
            if self.transient_failure_at == Some(attempt) {
                let error = Error::RetryableModel("temporary response outage".into());
                if self.stream_partial_before_failure {
                    return Ok(Box::pin(futures_util::stream::iter([
                        Ok(ModelEvent::Text("partial response".into())),
                        Err(error),
                    ])));
                }
                return Err(error);
            }
            if self.high_usage_from.is_some_and(|first| attempt >= first) {
                input_tokens = 16_385;
            }
            if self
                .retryable_overflow
                .as_ref()
                .is_some_and(|range| range.contains(&attempt))
            {
                return Err(Error::RetryableModel(
                    "maximum context length exceeded".into(),
                ));
            }
        }
        let response = if summary {
            "summary"
        } else if length_limited {
            "length-limited response"
        } else {
            "response"
        };
        let mut events = vec![Ok(ModelEvent::Text(response.into()))];
        if length_limited {
            events.push(Ok(ModelEvent::Metadata(pi_rs_core::ModelMetadata {
                finish_reason: Some("length".into()),
                ..Default::default()
            })));
        }
        events.push(Ok(ModelEvent::Complete {
            calls: Vec::new(),
            usage: Some(Usage {
                input_tokens,
                output_tokens: if length_limited { 8 } else { 2 },
            }),
        }));
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
    async fn record_usage_with_metadata(
        &self,
        request_id: uuid::Uuid,
        usage: &UsageReport,
        _: &pi_rs_core::ModelMetadata,
    ) -> pi_rs_core::Result<()> {
        self.settlements.lock().unwrap().push(request_id);
        if let Some(settlement) = &self.summary_settlement
            && matches!(usage, UsageReport::Measured { usage } if usage.input_tokens == 11)
            && !settlement.seen.swap(true, Ordering::SeqCst)
        {
            settlement.saved.notify_one();
            settlement.release.notified().await;
        }
        Ok(())
    }
}

fn next(events: &mut broadcast::Receiver<Arc<CompactionEvent>>) -> Arc<CompactionEvent> {
    events.try_recv().expect("compaction event")
}

fn assert_manual_success(events: &mut broadcast::Receiver<Arc<CompactionEvent>>, summary: &str) {
    assert!(matches!(
        &*next(events),
        CompactionEvent::Started {
            reason: CompactionTrigger::Manual
        }
    ));
    let completed = next(events);
    let CompactionEvent::Ended {
        reason: CompactionTrigger::Manual,
        result: Some(result),
        aborted: false,
        will_retry: false,
        error_message: None,
    } = &*completed
    else {
        panic!("unexpected event: {completed:?}");
    };
    assert!(matches!(&result.entry.event, Event::Compacted {
        summary: actual, tokens_before: Some(_), ..
    } if actual == summary));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn manual_summary_and_supplied_summary_keep_the_regular_subscription() {
    let mut session = SessionBuilder::new(Arc::new(Fixture::default()), "fixture")
        .in_memory()
        .unwrap();
    let mut events = session.subscribe_compaction();
    let mut regular = session.subscribe();
    session.prompt("older").await.unwrap();
    session.summarize(0).await.unwrap();
    assert_manual_success(&mut events, "summary");
    assert!(std::iter::from_fn(|| regular.try_recv().ok()).any(|event| {
        matches!(event, SessionEvent::Record(record) if matches!(record.event, Event::Compacted { .. }))
    }));

    session.prompt("next").await.unwrap();
    session
        .compact(Compaction {
            summary: "supplied".into(),
            keep_turns: 0,
        })
        .unwrap();
    assert_manual_success(&mut events, "supplied");
    session.close().await.unwrap();
    assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
}

struct FailureHook {
    release: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl pi_rs_core::Extension for FailureHook {
    fn id(&self) -> &str {
        "compaction-failure-hook"
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &pi_rs_core::LifecycleEvent,
        _: Option<&pi_rs_core::ExtensionState>,
    ) -> pi_rs_core::ExtensionResult<()> {
        if matches!(
            event,
            pi_rs_core::LifecycleEvent::SessionCompactFailed { .. }
        ) {
            self.release.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn manual_preparation_failure_is_published_before_the_failure_callback_finishes() {
    let release = Arc::new(tokio::sync::Notify::new());
    let mut session = SessionBuilder::new(Arc::new(Fixture::default()), "fixture")
        .extension(Arc::new(FailureHook {
            release: release.clone(),
        }))
        .unwrap()
        .in_memory()
        .unwrap();
    let mut events = session.subscribe_compaction();
    let control = session.controls();
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(session.summarize(0), async {
            assert!(matches!(
                &*events.recv().await.unwrap(),
                CompactionEvent::Started {
                    reason: CompactionTrigger::Manual,
                }
            ));
            assert!(
                matches!(&*events.recv().await.unwrap(), CompactionEvent::Ended {
                reason: CompactionTrigger::Manual,
                result: None,
                aborted: false,
                will_retry: false,
                error_message: Some(message),
            } if message.contains("Nothing to compact"))
            );
            assert!(!control.is_compacting().unwrap());
            release.notify_one();
        })
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

async fn retry_fixture(delay_ms: u64) -> pi_rs_core::AgentSession {
    let model = Arc::new(Fixture {
        summary_failure: Some("temporary outage"),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
    session
        .controls()
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 1,
            base_delay_ms: delay_ms,
            max_agent_delay_ms: delay_ms,
        })
        .unwrap();
    session.prompt("older").await.unwrap();
    session
}

#[tokio::test]
async fn summary_retry_finishes_before_successful_compaction() {
    let mut session = retry_fixture(0).await;
    let mut events = session.subscribe_compaction();
    session.summarize(0).await.unwrap();
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Started {
            reason: CompactionTrigger::Manual
        }
    ));
    assert!(
        matches!(&*next(&mut events), CompactionEvent::RetryScheduled {
        reason: CompactionTrigger::Manual, attempt: 1, max_attempts: 1, delay_ms: 0, error_message,
    } if error_message == "temporary outage")
    );
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryAttemptStarted {
            reason: CompactionTrigger::Manual
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryFinished {
            reason: CompactionTrigger::Manual
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Ended {
            reason: CompactionTrigger::Manual,
            result: Some(_),
            aborted: false,
            will_retry: false,
            error_message: None,
        }
    ));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn cancelling_retry_backoff_ends_compaction_without_retrying() {
    let mut session = retry_fixture(60_000).await;
    let mut events = session.subscribe_compaction();
    let control = session.controls();
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(session.summarize(0), async {
            assert!(matches!(
                &*events.recv().await.unwrap(),
                CompactionEvent::Started { .. }
            ));
            assert!(matches!(
                &*events.recv().await.unwrap(),
                CompactionEvent::RetryScheduled { .. }
            ));
            control.abort_retry().unwrap();
        })
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryFinished {
            reason: CompactionTrigger::Manual
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Ended {
            reason: CompactionTrigger::Manual,
            result: None,
            aborted: true,
            will_retry: false,
            error_message: None,
        }
    ));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[derive(Default)]
struct RetrySettlementHook(Mutex<Vec<bool>>);

#[async_trait::async_trait]
impl pi_rs_core::Extension for RetrySettlementHook {
    fn id(&self) -> &str {
        "retry-settlement-hook"
    }

    fn handles_agent_before_settle(&self) -> bool {
        true
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &pi_rs_core::LifecycleEvent,
        _: Option<&pi_rs_core::ExtensionState>,
    ) -> pi_rs_core::ExtensionResult<()> {
        if let pi_rs_core::LifecycleEvent::AgentSettled { aborted } = event {
            self.0.lock().unwrap().push(*aborted);
        }
        Ok(())
    }
}

#[tokio::test]
async fn cancelling_sdk_backoff_runs_one_queued_follow_up_as_a_new_activity() {
    check_sdk_queue_after_retry_wait(false).await;
}

#[tokio::test]
async fn cancelling_sdk_backoff_does_not_resend_a_failed_queued_turn() {
    check_sdk_queue_after_retry_wait(true).await;
}

async fn check_sdk_queue_after_retry_wait(fail_queued_turn: bool) {
    use pi_rs_core::{Message, Notification, RetryEvent};

    let initial_request = tokio::sync::Notify::new();
    let release_initial = Arc::new(tokio::sync::Notify::new());
    let model = Arc::new(Fixture {
        transient_failure_at: Some(usize::from(fail_queued_turn)),
        wait_for_turn: fail_queued_turn.then(|| (0, release_initial.clone())),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let controls = session.controls();
    controls
        .set_retry_settings(RetrySettings {
            base_delay_ms: 60_000,
            max_agent_delay_ms: 60_000,
            ..RESPONSE_RETRY
        })
        .unwrap();
    let mut settlements = session.subscribe_run_settlement();
    let waiting = tokio::sync::Notify::new();
    let mut retries = Vec::new();
    let mut observe = |notification: Notification<'_>| match notification {
        Notification::Committed(record) if matches!(record.event, Event::ModelRequested { .. }) => {
            initial_request.notify_one();
        }
        Notification::Retry(event) => {
            if matches!(event, RetryEvent::Start { .. }) {
                waiting.notify_one();
            }
            retries.push(event);
        }
        _ => {}
    };
    let (answer, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(session.prompt_with_observer("first", &mut observe), async {
            if fail_queued_turn {
                initial_request.notified().await;
                controls.follow_up("previous").await.unwrap();
                release_initial.notify_one();
            }
            waiting.notified().await;
            controls.follow_up("queued").await.unwrap();
            controls.abort_retry().unwrap();
        })
    })
    .await
    .unwrap();
    assert_eq!(answer.unwrap(), "response");
    assert!(matches!(
        retries.as_slice(),
        [
            RetryEvent::Start { .. },
            RetryEvent::End { success: false, .. }
        ]
    ));
    assert!(!settlements.try_recv().unwrap().aborted);
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));
    let requests = model.turn_messages.lock().unwrap();
    let expected = if fail_queued_turn {
        &["first", "previous", "queued"][..]
    } else {
        &["first", "queued"][..]
    };
    assert_eq!(requests.len(), expected.len());
    for (request, expected) in requests.iter().zip(expected) {
        assert!(matches!(request.last(), Some(Message::User { content }) if content == *expected));
    }
    assert_eq!(
        requests
            .last()
            .unwrap()
            .iter()
            .filter(|message| matches!(message, Message::User { content } if content == "queued"))
            .count(),
        1
    );
}

#[tokio::test]
async fn cancelling_only_backoff_and_aborting_the_run_settle_differently() {
    for abort_run in [false, true] {
        check_response_retry_settlement(abort_run).await;
    }
}

async fn check_response_retry_settlement(abort_run: bool) {
    use pi_rs_core::{Notification, RetryEvent};

    let model = Arc::new(Fixture {
        transient_failure_at: Some(0),
        ..Fixture::default()
    });
    let hook = Arc::new(RetrySettlementHook::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hook.clone())
        .unwrap()
        .in_memory()
        .unwrap();
    let controls = session.controls();
    controls.set_retry_settings(RESPONSE_RETRY).unwrap();
    let mut settlements = session.subscribe_run_settlement();
    let result = session
        .prompt_with_observer("cancel response retry", &mut |event| {
            if matches!(event, Notification::Retry(RetryEvent::Start { .. })) {
                if abort_run {
                    controls.abort();
                } else {
                    controls.abort_retry().unwrap();
                }
            }
        })
        .await;

    assert!(matches!(result, Err(Error::Cancelled)));
    assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(*hook.0.lock().unwrap(), [abort_run]);
    assert_eq!(settlements.try_recv().unwrap().aborted, abort_run);
    assert_eq!(settlements.try_recv(), Err(TryRecvError::Empty));

    let journal = session.journal().unwrap();
    let records = journal.records();
    let boundary = records.iter().position(|record| {
        matches!(&record.event, Event::SourceEntry { format, .. }
            if format == "pi-rs:before-settle-plan-v1")
    });
    if abort_run {
        assert!(boundary.is_none());
    } else {
        let boundary = boundary.expect("the cancelled wait reached the boundary");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("retry-settlement.jsonl");
        Session::from_records(records[..=boundary].to_vec())
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        drop(journal);

        let mut restored = SessionBuilder::new(model.clone(), "fixture")
            .open(&path)
            .unwrap();
        let mut restored_settlements = restored.subscribe_run_settlement();
        assert!(matches!(restored.resume().await, Err(Error::Cancelled)));
        assert!(!restored_settlements.try_recv().unwrap().aborted);
        assert_eq!(restored_settlements.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn response_retry_attempt_is_cleared_when_overflow_starts_a_summary_retry() {
    let summary_gate = Arc::new(tokio::sync::Notify::new());
    let model = Arc::new(Fixture {
        transient_failure_at: Some(2),
        retryable_overflow: Some(3..4),
        summary_failure: Some("temporary summary outage"),
        wait_for_summary: Some(summary_gate.clone()),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let control = session.controls();
    control.set_auto_compaction_enabled(true).unwrap();
    control
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 1,
            base_delay_ms: 0,
            max_agent_delay_ms: 0,
        })
        .unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            keep_recent_tokens: Some(0),
            reserve_tokens: None,
        })
        .unwrap();
    session.prompt("old first").await.unwrap();
    session.prompt("old second").await.unwrap();
    let mut events = session.subscribe_compaction();
    let mut observed_response_retry = false;
    let mut observe = |notification: pi_rs_core::Notification<'_>| {
        if let pi_rs_core::Notification::Retry(pi_rs_core::RetryEvent::Start { attempt, .. }) =
            notification
        {
            observed_response_retry = true;
            assert_eq!(attempt, 1);
            assert_eq!(control.retry_attempt().unwrap(), 1);
        }
    };

    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            session.prompt_with_observer("overflow", &mut observe),
            async {
                assert!(matches!(
                    &*events.recv().await.unwrap(),
                    CompactionEvent::Started {
                        reason: CompactionTrigger::Overflow,
                    }
                ));
                assert_eq!(control.retry_attempt().unwrap(), 0);
                summary_gate.notify_one();
                assert!(matches!(
                    &*events.recv().await.unwrap(),
                    CompactionEvent::RetryScheduled {
                        reason: CompactionTrigger::Overflow,
                        attempt: 1,
                        ..
                    }
                ));
                assert_eq!(control.retry_attempt().unwrap(), 0);
                summary_gate.notify_one();
            }
        )
    })
    .await
    .expect("response and summary retries should finish");
    assert_eq!(result.unwrap(), "response");
    assert!(observed_response_retry);
    assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(control.retry_attempt().unwrap(), 0);
}

#[tokio::test]
async fn aborting_threshold_compaction_restores_the_response_retry_attempt() {
    abort_threshold_compaction_during_response_retry(
        Arc::new(Fixture {
            transient_failure_at: Some(2),
            ..Fixture::default()
        }),
        Limits {
            context_window: Some(16_384),
            ..Limits::default()
        },
        false,
    )
    .await;
}

#[tokio::test]
async fn truncated_threshold_summary_lets_the_run_continue() {
    use pi_rs_core::{Notification, RetryEvent};

    let model = Arc::new(Fixture {
        transient_failure_at: Some(2),
        length_limited_summary: true,
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(Limits {
            context_window: Some(16_384),
            ..Limits::default()
        })
        .in_memory()
        .unwrap();
    let control = session.controls();
    control.set_retry_settings(RESPONSE_RETRY).unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(0),
            keep_recent_tokens: None,
        })
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let mut events = session.subscribe_compaction();

    // Reach the threshold between two model requests of the same run.
    let mut observe = |event: Notification<'_>| {
        if let Notification::Retry(RetryEvent::Start { .. }) = event {
            control
                .set_compaction_tokens(CompactionTokens {
                    reserve_tokens: Some(16_384),
                    keep_recent_tokens: Some(0),
                })
                .unwrap();
        }
    };
    let answer = session
        .prompt_with_observer("continue after the failed summary", &mut observe)
        .await;
    assert_eq!(answer.unwrap(), "response");
    assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 1);

    let mut reported = false;
    while let Ok(event) = events.try_recv() {
        reported |= format!("{event:?}").contains("summary reached the output token limit");
    }
    assert!(reported, "the skipped summary should be reported");
    let journal = session.journal().unwrap();
    let records = journal.records();
    threshold_abort_index(records);
    assert!(
        !records
            .iter()
            .any(|record| matches!(record.event, Event::Compacted { .. }))
    );
}

const RESPONSE_RETRY: RetrySettings = RetrySettings {
    enabled: true,
    max_retries: 1,
    base_delay_ms: 1,
    max_agent_delay_ms: 1,
};

async fn abort_threshold_compaction_during_response_retry(
    model: Arc<Fixture>,
    limits: Limits,
    steer_during_retry: bool,
) -> Vec<Record> {
    use pi_rs_core::{Message, Notification, RetryEvent};

    let mut session = SessionBuilder::new(model, "fixture")
        .limits(limits)
        .in_memory()
        .unwrap();
    let control = session.controls();
    control.set_retry_settings(RESPONSE_RETRY).unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(0),
            keep_recent_tokens: None,
        })
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();

    let retry_started = tokio::sync::Notify::new();
    let resumed_input = if steer_during_retry {
        "steering"
    } else {
        "retry after compaction"
    };
    let mut summary_aborted = false;
    let mut observed_resend = false;
    let mut observe = |event: Notification<'_>| match event {
        Notification::Retry(RetryEvent::Start { attempt: 1, .. }) => {
            assert_eq!(control.retry_attempt().unwrap(), 1);
            control
                .set_compaction_tokens(CompactionTokens {
                    reserve_tokens: Some(16_384),
                    keep_recent_tokens: Some(0),
                })
                .unwrap();
            retry_started.notify_one();
        }
        Notification::SummaryRequest => {
            assert_eq!(control.retry_attempt().unwrap(), 0);
            summary_aborted = true;
            control.abort_compaction();
        }
        Notification::Request(request)
            if summary_aborted
                && matches!(request.messages.last(),
                    Some(Message::User { content }) if content == resumed_input) =>
        {
            assert_eq!(control.retry_attempt().unwrap(), 1);
            observed_resend = true;
        }
        _ => {}
    };

    let (answer, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            session.prompt_with_observer("retry after compaction", &mut observe),
            async {
                if steer_during_retry {
                    retry_started.notified().await;
                    assert!(control.is_retrying().unwrap());
                    control.steer("steering").await.unwrap();
                }
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(answer.unwrap(), "response");
    assert!(summary_aborted);
    assert!(observed_resend);
    assert_eq!(control.retry_attempt().unwrap(), 0);
    let records = session.journal().unwrap().records().to_vec();
    assert!(
        !records
            .iter()
            .any(|record| matches!(record.event, Event::Compacted { .. }))
    );
    records
}

fn physical_retry_limits(output_tokens_per_run: u32) -> Limits {
    Limits {
        model_requests: 4,
        output_tokens_per_request: 64,
        output_tokens_per_run,
        context_window: Some(16_384),
        ..Limits::default()
    }
}

fn threshold_abort_index(records: &[Record]) -> usize {
    records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:threshold-compaction-aborted-v1")
        })
        .unwrap()
}

#[tokio::test]
async fn resume_restores_physical_retry_budget_after_aborted_threshold_compaction() {
    let limits = physical_retry_limits(64);
    let model = Arc::new(Fixture {
        transient_failure_at: Some(2),
        ..Fixture::default()
    });
    let records =
        abort_threshold_compaction_during_response_retry(model.clone(), limits.clone(), false)
            .await;
    let cutoff = threshold_abort_index(&records);
    let run_id = records[cutoff].run_id.unwrap();
    let summary_id = records[..cutoff]
        .iter()
        .find_map(|record| match record.event {
            Event::ModelFinished {
                request_id,
                failure: Some(ModelFailure::Cancelled),
                usage: UsageReport::Unconfirmed,
                ..
            } if record.run_id == Some(run_id) => Some(request_id),
            _ => None,
        })
        .expect("the summary was cancelled and recorded");
    assert!(model.settlements.lock().unwrap().contains(&summary_id));
    assert!(
        !records[..=cutoff]
            .iter()
            .any(|record| matches!(record.event, Event::RequestCallbackStarted { .. }))
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("interrupted.jsonl");
    Session::from_records(records[..=cutoff].to_vec())
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let reopened_model = Arc::new(Fixture::default());
    let mut reopened = SessionBuilder::new(reopened_model.clone(), "fixture")
        .limits(limits)
        .open(&path)
        .unwrap();
    assert_eq!(reopened.resume().await.unwrap(), "response");

    // The failed turn's reservation is released, and the settled summary
    // still spends 32 tokens. The only new settlement is for the resumed turn.
    let journal = reopened.journal().unwrap();
    let requests: Vec<_> = journal.records()[cutoff + 1..]
        .iter()
        .filter_map(|record| match record.event {
            Event::ModelRequested {
                request_id: Some(request_id),
                max_output_tokens,
                ..
            } => Some((record.run_id, request_id, max_output_tokens)),
            _ => None,
        })
        .collect();
    let &[(resumed_run, request_id, allowance)] = requests.as_slice() else {
        panic!("expected exactly one resumed request");
    };
    assert_eq!(resumed_run, Some(run_id));
    assert_eq!(allowance, 32);
    assert_eq!(*reopened_model.settlements.lock().unwrap(), [request_id]);
    assert_eq!(reopened_model.turn_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(reopened_model.summary_attempts.load(Ordering::SeqCst), 0);
    assert!(journal.records()[cutoff + 1..].iter().any(|record| {
        record.run_id == Some(run_id)
            && matches!(
                record.event,
                Event::Run {
                    state: RunState::Completed,
                    ..
                }
            )
    }));
}

#[tokio::test(start_paused = true)]
async fn resume_restores_physical_retry_attempt_after_aborted_threshold_compaction() {
    use pi_rs_core::RetryEvent;

    let limits = physical_retry_limits(64);
    let dir = tempfile::tempdir().unwrap();
    for (steer, legacy) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut records = abort_threshold_compaction_during_response_retry(
            Arc::new(Fixture {
                transient_failure_at: Some(2),
                stream_partial_before_failure: legacy,
                ..Fixture::default()
            }),
            limits.clone(),
            steer,
        )
        .await;
        let cutoff = threshold_abort_index(&records);
        records.truncate(cutoff + 1);
        let run_id = records[cutoff].run_id.unwrap();
        let retry = records
            .iter()
            .position(|record| {
                matches!(&record.event, Event::SourceEntry { format, .. }
                    if format == "pi-rs:retry-scheduled")
            })
            .unwrap();
        if steer {
            assert!(records[retry + 1..cutoff].iter().any(|record| {
                record.run_id == Some(run_id)
                    && matches!(&record.event, Event::User { content, .. } if content == "steering")
            }));
        }
        if legacy {
            assert!(
                matches!(&records[retry - 1].event, Event::ModelFinished { partial, .. }
                if partial == "partial response")
            );
            assert!(
                !records
                    .iter()
                    .any(|record| matches!(record.event, Event::RequestCallbackStarted { .. }))
            );
            for (index, key) in [(retry, "attempt"), (cutoff, "summaryRequestIds")] {
                let Event::SourceEntry { entry, .. } = &mut records[index].event else {
                    unreachable!();
                };
                assert!(entry.as_object_mut().unwrap().remove(key).is_some());
            }
        }

        let path = dir
            .path()
            .join(format!("interrupted-{steer}-{legacy}.jsonl"));
        Session::from_records(records)
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        let model = Arc::new(Fixture {
            transient_failure_at: Some(0),
            ..Fixture::default()
        });
        let mut reopened = SessionBuilder::new(model.clone(), "fixture")
            .limits(limits.clone())
            .open(&path)
            .unwrap();
        reopened
            .controls()
            .set_retry_settings(RESPONSE_RETRY)
            .unwrap();
        let mut events = reopened.subscribe();

        // The request cap leaves room for another retry. Only restoring
        // attempt 1 exhausts the response retry policy on this failure.
        assert!(matches!(
            reopened.resume().await,
            Err(Error::RetryableModel(message)) if message == "temporary response outage"
        ));
        let attempts: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                SessionEvent::Retry(RetryEvent::Start { attempt, .. }) => Some(attempt),
                _ => None,
            })
            .collect();
        assert_eq!(attempts, [1]);
        assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 0);
        let journal = reopened.journal().unwrap();
        let requests: Vec<_> = journal.records()[cutoff + 1..]
            .iter()
            .filter_map(|record| match record.event {
                Event::ModelRequested {
                    max_output_tokens, ..
                } => Some((record.run_id, max_output_tokens)),
                _ => None,
            })
            .collect();
        assert_eq!(requests, [(Some(run_id), 32)]);
    }
}

#[tokio::test(start_paused = true)]
async fn resume_after_summary_backoff_preserves_steering_and_response_retry() {
    use pi_rs_core::{InputKind, Message, Notification, QueueMode, RetryEvent};

    let limits = physical_retry_limits(64);
    let retry_settings = RetrySettings {
        base_delay_ms: 100,
        max_agent_delay_ms: 100,
        ..RESPONSE_RETRY
    };
    let model = Arc::new(Fixture {
        transient_failure_at: Some(2),
        summary_failure: Some("temporary summary outage"),
        stream_partial_before_failure: true,
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(limits.clone())
        .in_memory()
        .unwrap();
    session
        .set_queue_mode(InputKind::Steer, QueueMode::OneAtATime)
        .unwrap();
    let control = session.controls();
    control.set_auto_compaction_enabled(true).unwrap();
    control.set_retry_settings(retry_settings).unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(0),
            keep_recent_tokens: None,
        })
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();

    let retry_started = tokio::sync::Notify::new();
    let mut compaction = session.subscribe_compaction();
    let mut observe = |event: Notification<'_>| {
        if matches!(
            event,
            Notification::Retry(RetryEvent::Start { attempt: 1, .. })
        ) {
            control
                .set_compaction_tokens(CompactionTokens {
                    reserve_tokens: Some(16_384),
                    keep_recent_tokens: Some(0),
                })
                .unwrap();
            retry_started.notify_one();
        }
    };
    let (answer, steering_ids) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            session.prompt_with_observer("retry after compaction", &mut observe),
            async {
                retry_started.notified().await;
                assert!(control.is_retrying().unwrap());
                let first = control.steer("steer response").await.unwrap();
                assert!(matches!(
                    &*compaction.recv().await.unwrap(),
                    CompactionEvent::Started {
                        reason: CompactionTrigger::Threshold
                    }
                ));
                assert!(matches!(
                    &*compaction.recv().await.unwrap(),
                    CompactionEvent::RetryScheduled {
                        reason: CompactionTrigger::Threshold,
                        attempt: 1,
                        ..
                    }
                ));
                let second = control.steer("steer summary first").await.unwrap();
                let third = control.steer("steer summary second").await.unwrap();
                control.abort_compaction();
                [first, second, third]
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(answer.unwrap(), "response");
    assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 1);

    let turn_steering = |model: &Fixture, start: usize| {
        model.turn_messages.lock().unwrap()[start..]
            .iter()
            .map(|messages| {
                messages
                    .iter()
                    .filter_map(|message| match message {
                        Message::User { content } if content.starts_with("steer ") => {
                            Some(content.clone())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let uninterrupted = turn_steering(&model, 3);
    assert_eq!(
        uninterrupted,
        [
            vec!["steer response", "steer summary first"],
            vec![
                "steer response",
                "steer summary first",
                "steer summary second"
            ],
        ]
    );
    let records = session.journal().unwrap().records().to_vec();
    let abort = threshold_abort_index(&records);
    let run_id = records[abort].run_id;
    // The controls accept both inputs before cancelling. The agent journals
    // them on the next poll, before it delivers the first item in the batch.
    let cutoff = records
        .iter()
        .position(|record| {
            matches!(
                record.event, Event::User { input_id: Some(id), .. } if id == steering_ids[1]
            )
        })
        .unwrap()
        - 1;
    assert!(cutoff >= abort);
    assert_eq!(
        Session::from_records(records[..=cutoff].to_vec())
            .unwrap()
            .queued_inputs()
            .len(),
        2,
    );
    let delivered_steering = |records: &[Record]| {
        records
            .iter()
            .filter_map(|record| match record.event {
                Event::User {
                    input_id: Some(id), ..
                } if steering_ids.contains(&id) => Some(id),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(delivered_steering(&records), steering_ids);
    assert_eq!(delivered_steering(&records[..=cutoff]), steering_ids[..1]);

    let retry = records[..cutoff]
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:retry-scheduled")
        })
        .unwrap();
    assert!(
        matches!(&records[retry - 2].event, Event::SourceEntry { format, .. }
        if format == "pi-rs:failed-turn-partial")
    );
    assert!(
        matches!(&records[retry - 1].event, Event::ModelFinished { partial, .. }
        if partial == "partial response")
    );
    let summary = records[..cutoff]
        .iter()
        .position(|record| {
            matches!(&record.event, Event::ModelFinished {
                failure: Some(ModelFailure::Retryable), partial, ..
            } if partial == "partial summary")
        })
        .unwrap();
    assert!(
        !records[..=cutoff]
            .iter()
            .any(|record| matches!(record.event, Event::RequestCallbackStarted { .. }))
    );

    let dir = tempfile::tempdir().unwrap();
    for format in ["current", "legacy", "legacy-empty-partial"] {
        let mut snapshot = records[..=cutoff].to_vec();
        if format != "current" {
            for (index, key) in [(retry, "attempt"), (abort, "summaryRequestIds")] {
                let Event::SourceEntry { entry, .. } = &mut snapshot[index].event else {
                    unreachable!();
                };
                assert!(entry.as_object_mut().unwrap().remove(key).is_some());
            }
        }
        if format == "legacy-empty-partial" {
            // With another retry permitted, the old writer could leave this
            // shape after a response failed before streaming text and the
            // summary was aborted before dispatch.
            let Event::ModelFinished { partial, .. } = &mut snapshot[summary].event else {
                unreachable!();
            };
            partial.clear();
        }

        let path = dir.path().join(format!("{format}.jsonl"));
        Session::from_records(snapshot)
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        let model = Arc::new(Fixture::default());
        let mut reopened = SessionBuilder::new(model.clone(), "fixture")
            .limits(limits.clone())
            .open(&path)
            .unwrap();
        reopened
            .controls()
            .set_retry_settings(retry_settings)
            .unwrap();
        let mut events = reopened.subscribe();
        assert_eq!(reopened.resume().await.unwrap(), "response");

        let journal = reopened.journal().unwrap();
        let requests: Vec<_> = journal.records()[cutoff + 1..]
            .iter()
            .filter_map(|record| match record.event {
                Event::ModelRequested {
                    max_output_tokens, ..
                } => Some((record.run_id, max_output_tokens)),
                _ => None,
            })
            .collect();
        let attempts: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                SessionEvent::Retry(RetryEvent::Start { attempt, .. }) => Some(attempt),
                _ => None,
            })
            .collect();
        if format == "legacy-empty-partial" {
            assert!(attempts.is_empty());
            assert!(matches!(requests.first(), Some((fresh_run, 64)) if *fresh_run != run_id));
            continue;
        }

        assert_eq!(attempts, [1], "{format}");
        assert_eq!(requests, [(run_id, 32), (run_id, 30)], "{format}");
        assert_eq!(turn_steering(&model, 0), uninterrupted, "{format}");
        assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 0, "{format}");
        assert_eq!(
            delivered_steering(journal.records()),
            steering_ids,
            "{format}"
        );
        assert!(journal.queued_inputs().is_empty(), "{format}");
    }
}

#[tokio::test]
async fn resume_after_summary_abort_finishes_only_the_saved_steering_batch() {
    use pi_rs_core::{
        AgentInput, InputKind, Message, Notification, QueueMode, QueuedInput, RetryEvent,
    };

    let limits = physical_retry_limits(64);
    let settings = RetrySettings {
        base_delay_ms: 100,
        max_agent_delay_ms: 100,
        ..RESPONSE_RETRY
    };
    let model = Arc::new(Fixture {
        transient_failure_at: Some(2),
        summary_failure: Some("temporary summary outage"),
        stream_partial_before_failure: true,
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(limits.clone())
        .in_memory()
        .unwrap();
    session
        .set_queue_mode(InputKind::Steer, QueueMode::All)
        .unwrap();
    let control = session.controls();
    control.set_auto_compaction_enabled(true).unwrap();
    control.set_retry_settings(settings).unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(0),
            keep_recent_tokens: None,
        })
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();

    let mut compaction = session.subscribe_compaction();
    let mut observe = |event: Notification<'_>| {
        if matches!(
            event,
            Notification::Retry(RetryEvent::Start { attempt: 1, .. })
        ) {
            control
                .set_compaction_tokens(CompactionTokens {
                    reserve_tokens: Some(16_384),
                    keep_recent_tokens: Some(0),
                })
                .unwrap();
        }
    };
    let (answer, batch_ids) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            session.prompt_with_observer("retry after compaction", &mut observe),
            async {
                assert!(matches!(
                    &*compaction.recv().await.unwrap(),
                    CompactionEvent::Started {
                        reason: CompactionTrigger::Threshold
                    }
                ));
                assert!(matches!(
                    &*compaction.recv().await.unwrap(),
                    CompactionEvent::RetryScheduled {
                        reason: CompactionTrigger::Threshold,
                        ..
                    }
                ));
                let first = control.steer("steer first").await.unwrap();
                let second = control.steer("steer second").await.unwrap();
                control.abort_compaction();
                [first, second]
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(answer.unwrap(), "response");

    let steering = |model: &Fixture, start: usize| {
        model.turn_messages.lock().unwrap()[start..]
            .iter()
            .map(|messages| {
                messages
                    .iter()
                    .filter_map(|message| match message {
                        Message::User { content } if content.starts_with("steer ") => {
                            Some(content.clone())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(steering(&model, 3), [vec!["steer first", "steer second"]]);

    let records = session.journal().unwrap().records().to_vec();
    let abort = threshold_abort_index(&records);
    let dir = tempfile::tempdir().unwrap();
    for (name, last_delivered) in [("partial", batch_ids[0]), ("complete", batch_ids[1])] {
        let cutoff = records
            .iter()
            .position(|record| matches!(record.event, Event::User { input_id: Some(id), .. } if id == last_delivered))
            .unwrap();
        assert!(cutoff > abort);
        let run_id = records[cutoff].run_id;
        let mut snapshot = Session::from_records(records[..=cutoff].to_vec()).unwrap();

        // Simulate a later input journaled before the replacement process
        // prepares the resend. This input belongs to the next turn.
        let late_id = uuid::Uuid::new_v4();
        AgentInput::Message(
            QueuedInput {
                id: late_id,
                kind: InputKind::Steer,
                content: "steer late".into(),
            }
            .into(),
        )
        .apply(&mut snapshot, &mut |_| {})
        .unwrap();
        let path = dir.path().join(format!("{name}.jsonl"));
        snapshot.export_jsonl(&path).unwrap();

        let model = Arc::new(Fixture::default());
        let mut resumed = SessionBuilder::new(model.clone(), "fixture")
            .limits(limits.clone())
            .open(&path)
            .unwrap();
        resumed.controls().set_retry_settings(settings).unwrap();
        let mut events = resumed.subscribe();
        assert_eq!(resumed.resume().await.unwrap(), "response");
        assert_eq!(
            steering(&model, 0),
            [
                vec!["steer first", "steer second"],
                vec!["steer first", "steer second", "steer late"],
            ],
            "{name}",
        );
        assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 0);
        assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| {
            matches!(
                event,
                SessionEvent::Retry(RetryEvent::Start { attempt: 1, .. })
            )
        }));

        let journal = resumed.journal().unwrap();
        let deliveries: Vec<_> = journal.records()[abort + 1..]
            .iter()
            .filter_map(|record| match record.event {
                Event::User {
                    input_id: Some(id), ..
                } if batch_ids.contains(&id) || id == late_id => {
                    assert_eq!(record.run_id, run_id);
                    Some(id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(deliveries, [batch_ids[0], batch_ids[1], late_id]);
        assert!(journal.queued_inputs().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn resume_model_preparation_retry_preserves_its_selected_steering_batch() {
    use pi_rs_core::{
        AgentInput, InputKind, Message, Notification, QueueMode, QueuedInput, RetryEvent,
    };

    let model = Arc::new(Fixture {
        preparation_failures_left: AtomicUsize::new(1),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    session
        .set_queue_mode(InputKind::Steer, QueueMode::All)
        .unwrap();
    let control = session.controls();
    control.set_auto_compaction_enabled(false).unwrap();
    let settings = RetrySettings {
        base_delay_ms: 100,
        max_agent_delay_ms: 100,
        ..RESPONSE_RETRY
    };
    control.set_retry_settings(settings).unwrap();
    let backoff = tokio::sync::Notify::new();
    let mut observe = |event: Notification<'_>| {
        if matches!(
            event,
            Notification::Retry(RetryEvent::Start { attempt: 1, .. })
        ) {
            backoff.notify_one();
        }
    };
    let (answer, (first, second)) =
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                session.prompt_with_observer("question", &mut observe),
                async {
                    backoff.notified().await;
                    let first = control.steer("first steer").await.unwrap();
                    let second = control.steer("second steer").await.unwrap();
                    (first, second)
                }
            )
        })
        .await
        .unwrap();
    assert_eq!(answer.unwrap(), "response");
    assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 1);

    let records = session.journal().unwrap().records().to_vec();
    let selected = records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
            if format == "pi-rs:retry-input-batch-v1")
        })
        .unwrap();
    let delivery = |input_id| {
        records
            .iter()
            .position(|record| {
                matches!(record.event, Event::User { input_id: Some(id), .. }
                if id == input_id)
            })
            .unwrap()
    };
    let partial = delivery(first);
    let complete = delivery(second);
    assert!(selected < partial && partial < complete);
    assert!(
        !records[..=complete]
            .iter()
            .any(|record| { matches!(record.event, Event::ModelRequested { .. }) })
    );
    let run_id = records[selected].run_id.unwrap();

    let dir = tempfile::tempdir().unwrap();
    for (name, cutoff, legacy) in [
        ("selected", selected, false),
        ("partial", partial, false),
        ("complete", complete, false),
        ("legacy-partial", partial, true),
    ] {
        let mut prefix = records[..=cutoff].to_vec();
        if legacy {
            for record in &mut prefix[..selected] {
                if let Event::SourceEntry { format, .. } = &mut record.event
                    && format == "pi-rs:preparation-retry-v1"
                {
                    // Keep record IDs and parent links while simulating the older writer.
                    *format = "fixture:legacy-preparation".into();
                }
            }
            let Event::SourceEntry { entry, .. } = &mut prefix[selected].event else {
                unreachable!("retry batch checkpoint");
            };
            entry.as_object_mut().unwrap().remove("attempt").unwrap();
        }
        let mut snapshot = Session::from_records(prefix).unwrap();
        let late = uuid::Uuid::new_v4();
        AgentInput::Message(
            QueuedInput {
                id: late,
                kind: InputKind::Steer,
                content: "late steer".into(),
            }
            .into(),
        )
        .apply(&mut snapshot, &mut |_| {})
        .unwrap();
        let path = dir.path().join(format!("{name}.jsonl"));
        snapshot.export_jsonl(&path).unwrap();

        let model = Arc::new(Fixture::default());
        let mut resumed = SessionBuilder::new(model.clone(), "fixture")
            .open(&path)
            .unwrap();
        resumed
            .controls()
            .set_auto_compaction_enabled(false)
            .unwrap();
        resumed.controls().set_retry_settings(settings).unwrap();
        let mut events = resumed.subscribe();
        assert_eq!(resumed.resume().await.unwrap(), "response");

        let requests = model.turn_messages.lock().unwrap();
        let texts: Vec<Vec<&str>> = requests
            .iter()
            .map(|messages| {
                messages
                    .iter()
                    .filter_map(|message| match message {
                        Message::User { content } => Some(content.as_str()),
                        _ => None,
                    })
                    .collect()
            })
            .collect();
        assert_eq!(
            texts,
            [
                vec!["question", "first steer", "second steer"],
                vec!["question", "first steer", "second steer", "late steer"],
            ],
            "{name}",
        );
        drop(requests);
        let retry_starts = std::iter::from_fn(|| events.try_recv().ok())
            .filter(|event| {
                matches!(
                    event,
                    SessionEvent::Retry(RetryEvent::Start { attempt: 1, .. })
                )
            })
            .count();
        assert_eq!(retry_starts, usize::from(!legacy), "{name}");

        let journal = resumed.journal().unwrap();
        let delivered: Vec<_> = journal
            .records()
            .iter()
            .filter_map(|record| match record.event {
                Event::User {
                    input_id: Some(id), ..
                } if [first, second, late].contains(&id) => {
                    assert_eq!(record.run_id, Some(run_id), "{name}");
                    Some(id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(delivered, [first, second, late], "{name}");
        assert!(journal.queued_inputs().is_empty(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn resume_during_second_preparation_backoff_selects_a_new_steering_batch() {
    use pi_rs_core::{Message, Notification, RetryEvent};

    let model = Arc::new(Fixture {
        preparation_failures_left: AtomicUsize::new(2),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let settings = RetrySettings {
        max_retries: 2,
        base_delay_ms: 100,
        max_agent_delay_ms: 100,
        ..RESPONSE_RETRY
    };
    let controls = session.controls();
    controls.set_retry_settings(settings).unwrap();
    controls.set_auto_compaction_enabled(false).unwrap();
    let backoffs = [tokio::sync::Notify::new(), tokio::sync::Notify::new()];
    let mut observe = |event: Notification<'_>| {
        if let Notification::Retry(RetryEvent::Start { attempt, .. }) = event {
            backoffs[(attempt - 1) as usize].notify_one();
        }
    };
    let (answer, (first, second)) =
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                session.prompt_with_observer("question", &mut observe),
                async {
                    backoffs[0].notified().await;
                    let first = controls.steer("first steer").await.unwrap();
                    backoffs[1].notified().await;
                    let second = controls.steer("second steer").await.unwrap();
                    (first, second)
                }
            )
        })
        .await
        .unwrap();
    assert_eq!(answer.unwrap(), "response");

    let journal = session.journal().unwrap();
    let records = journal.records();
    let cutoff = records
        .iter()
        .position(
            |record| matches!(&record.event, Event::InputQueued { input } if input.id == second),
        )
        .unwrap();
    let prefix = &records[..=cutoff];
    assert!(prefix.iter().any(|record| {
        matches!(record.event, Event::User { input_id: Some(id), .. } if id == first)
    }));
    assert!(!prefix.iter().any(|record| {
        matches!(record.event, Event::ModelRequested { .. })
            || matches!(&record.event, Event::SourceEntry { format, entry }
                if format == "pi-rs:retry-input-batch-v1" && entry["attempt"] == 2)
    }));
    let run_id = records[cutoff].run_id.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("second-backoff.jsonl");
    Session::from_records(prefix.to_vec())
        .unwrap()
        .export_jsonl(&path)
        .unwrap();

    let resumed_model = Arc::new(Fixture::default());
    let mut resumed = SessionBuilder::new(resumed_model.clone(), "fixture")
        .open(&path)
        .unwrap();
    resumed.controls().set_retry_settings(settings).unwrap();
    resumed
        .controls()
        .set_auto_compaction_enabled(false)
        .unwrap();
    let mut events = resumed.subscribe();
    assert_eq!(resumed.resume().await.unwrap(), "response");
    let requests = resumed_model.turn_messages.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let prompts: Vec<_> = requests[0]
        .iter()
        .filter_map(|message| match message {
            Message::User { content } => Some(content.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(prompts, ["question", "first steer", "second steer"]);
    drop(requests);

    let starts: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
        .filter_map(|event| match event {
            SessionEvent::Retry(RetryEvent::Start { attempt, .. }) => Some(attempt),
            _ => None,
        })
        .collect();
    assert_eq!(starts, [2]);
    let journal = resumed.journal().unwrap();
    let delivered: Vec<_> = journal
        .records()
        .iter()
        .filter_map(|record| match record.event {
            Event::User {
                input_id: Some(id), ..
            } if id == first || id == second => {
                assert_eq!(record.run_id, Some(run_id));
                Some(id)
            }
            _ => None,
        })
        .collect();
    assert_eq!(delivered, [first, second]);
    assert!(journal.queued_inputs().is_empty());
}

#[tokio::test(start_paused = true)]
async fn resume_after_settling_a_length_limited_retry_preserves_output_budget() {
    let limits = Limits {
        model_requests: 5,
        compaction_tokens: Some(CompactionTokens {
            reserve_tokens: Some(0),
            keep_recent_tokens: None,
        }),
        ..physical_retry_limits(64)
    };
    let builder =
        |fixture: Fixture| SessionBuilder::new(Arc::new(fixture), "fixture").limits(limits.clone());
    let mut session = builder(Fixture {
        transient_failure_at: Some(1),
        stream_partial_before_failure: true,
        ..Fixture::default()
    })
    .in_memory()
    .unwrap();
    session
        .controls()
        .set_retry_settings(RESPONSE_RETRY)
        .unwrap();
    session.prompt("older history").await.unwrap();
    session.prompt("retry this request").await.unwrap();

    let mut records = session.journal().unwrap().records().to_vec();
    let scheduled = records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:retry-scheduled")
        })
        .unwrap();
    records.truncate(scheduled + 1);
    let run_id = records[scheduled].run_id;
    let Event::SourceEntry { entry, .. } = &mut records[scheduled].event else {
        unreachable!();
    };
    entry.as_object_mut().unwrap().remove("attempt").unwrap();

    let mut retried = builder(Fixture {
        length_limited_turn: Some(0),
        ..Fixture::default()
    })
    .build(Session::from_records(records).unwrap())
    .unwrap();
    assert_eq!(retried.resume().await.unwrap(), "response");

    // Recreate a process exit immediately after settlement, before compaction.
    let mut records = retried.journal().unwrap().records().to_vec();
    let settled = records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:length-reply-settled-v1")
        })
        .unwrap();
    assert_eq!(records[settled].run_id, run_id);
    records.truncate(settled + 1);

    let mut resumed = builder(Fixture::default())
        .build(Session::from_records(records).unwrap())
        .unwrap();
    assert_eq!(resumed.resume().await.unwrap(), "response");
    let journal = resumed.journal().unwrap();
    let requests: Vec<_> = journal.records()[settled + 1..]
        .iter()
        .filter_map(|record| match record.event {
            Event::ModelRequested {
                max_output_tokens, ..
            } => Some((record.run_id, max_output_tokens)),
            _ => None,
        })
        .collect();
    // The retry spent 8 tokens and the summary spent 2 tokens.
    assert_eq!(requests, [(run_id, 28), (run_id, 54)]);
}

#[tokio::test]
async fn resume_does_not_reuse_a_superseded_physical_retry() {
    let limits = physical_retry_limits(64);
    let records = abort_threshold_compaction_during_response_retry(
        Arc::new(Fixture {
            transient_failure_at: Some(2),
            ..Fixture::default()
        }),
        limits.clone(),
        false,
    )
    .await;
    let cutoff = threshold_abort_index(&records);
    let run_id = records[cutoff].run_id.unwrap();
    let dispatched = records[cutoff + 1..]
        .iter()
        .position(|record| matches!(record.event, Event::ModelRequested { .. }))
        .unwrap()
        + cutoff
        + 1;
    assert_eq!(records[dispatched].run_id, Some(run_id));
    // Stop before the response or terminal run state was recorded so
    // the dispatch itself must block restoration, even on a sibling branch.
    let dispatched_snapshot = Session::from_records(records[..=dispatched].to_vec()).unwrap();
    let mut checked_out = Session::from_records(records[..=dispatched].to_vec()).unwrap();
    checked_out.checkout(records[cutoff].id).unwrap();
    assert!(
        checked_out
            .branch()
            .iter()
            .all(|record| record.id != records[dispatched].id)
    );

    let with_new_record = |event, run_id| {
        let mut snapshot = records[..=cutoff].to_vec();
        snapshot.push(Record {
            id: records[cutoff].id + 1,
            parent: Some(records[cutoff].id),
            event,
            run_id,
            ..records[cutoff].clone()
        });
        Session::from_records(snapshot).unwrap()
    };
    let ordinary_input = with_new_record(
        Event::User {
            content: "new input".into(),
            input_id: None,
        },
        Some(run_id),
    );
    let different_run = with_new_record(
        Event::Run {
            state: RunState::Running,
            initial: None,
        },
        Some(uuid::Uuid::new_v4()),
    );

    // Give the legacy skip an extra dispatch without a summary identity.
    // Its presence must block recovery even though it precedes the skip.
    let mut ambiguous = records[..cutoff].to_vec();
    let mut checkpoint = records[cutoff].clone();
    let Event::SourceEntry { entry, .. } = &mut checkpoint.event else {
        unreachable!();
    };
    entry.as_object_mut().unwrap().remove("summaryRequestIds");
    let mut extra_dispatch = records[dispatched].clone();
    extra_dispatch.id = checkpoint.id;
    extra_dispatch.parent = checkpoint.parent;
    let Event::ModelRequested { context_head, .. } = &mut extra_dispatch.event else {
        unreachable!();
    };
    *context_head = extra_dispatch.parent;
    checkpoint.id += 1;
    checkpoint.parent = Some(extra_dispatch.id);
    ambiguous.extend([extra_dispatch, checkpoint]);

    let dir = tempfile::tempdir().unwrap();
    for (filename, snapshot) in [
        ("dispatched.jsonl", dispatched_snapshot),
        ("checked-out.jsonl", checked_out),
        ("ordinary-input.jsonl", ordinary_input),
        ("different-run.jsonl", different_run),
        (
            "legacy-extra-dispatch.jsonl",
            Session::from_records(ambiguous).unwrap(),
        ),
    ] {
        let before_resume = snapshot.records().len();
        let path = dir.path().join(filename);
        snapshot.export_jsonl(&path).unwrap();
        let mut reopened = SessionBuilder::new(Arc::new(Fixture::default()), "fixture")
            .limits(limits.clone())
            .open(&path)
            .unwrap();
        assert_eq!(reopened.resume().await.unwrap(), "response");
        let journal = reopened.journal().unwrap();
        let new_records = &journal.records()[before_resume..];
        assert!(
            new_records
                .iter()
                .all(|record| record.run_id != Some(run_id))
        );
        assert!(new_records.iter().any(|record| {
            matches!(
                record.event,
                Event::ModelRequested {
                    max_output_tokens: 64,
                    ..
                }
            )
        }));
    }
}

#[tokio::test]
async fn automatic_overflow_recovery_announces_turn_retry_and_exhaustion() {
    let model = Arc::new(Fixture {
        retryable_overflow: Some(2..4),
        summary_failure: Some("temporary outage"),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    session
        .controls()
        .set_auto_compaction_enabled(true)
        .unwrap();
    session
        .controls()
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 1,
            base_delay_ms: 0,
            max_agent_delay_ms: 0,
        })
        .unwrap();
    session
        .controls()
        .set_compaction_tokens(CompactionTokens {
            keep_recent_tokens: Some(0),
            reserve_tokens: None,
        })
        .unwrap();
    session.prompt("old first").await.unwrap();
    session.prompt("old second").await.unwrap();
    let mut events = session.subscribe_compaction();
    let mut regular = session.subscribe();
    assert!(matches!(
        session.prompt("overflow").await,
        Err(Error::RetryableModel(message)) if message.contains("maximum context length")
    ));
    assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 4);
    assert!(
        std::iter::from_fn(|| regular.try_recv().ok())
            .all(|event| !matches!(event, SessionEvent::Retry(_)))
    );
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Started {
            reason: CompactionTrigger::Overflow
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryScheduled {
            reason: CompactionTrigger::Overflow,
            ..
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryAttemptStarted {
            reason: CompactionTrigger::Overflow
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryFinished {
            reason: CompactionTrigger::Overflow
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Ended {
            reason: CompactionTrigger::Overflow,
            result: Some(_),
            aborted: false,
            will_retry: true,
            error_message: None,
        }
    ));
    assert!(matches!(&*next(&mut events), CompactionEvent::Ended {
        reason: CompactionTrigger::Overflow, result: None, aborted: false, will_retry: false,
        error_message: Some(message),
    } if message.contains("one compact-and-retry attempt")));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn threshold_compaction_finishes_before_the_next_turn_request() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let model = Arc::new(Fixture {
        wait_for_turn: Some((2, gate.clone())),
        ..Default::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(pi_rs_core::Limits {
            context_window: Some(16_384),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let controls = session.controls();
    controls.set_auto_compaction_enabled(true).unwrap();
    controls
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(16_384),
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    let mut events = session.subscribe_compaction();
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(session.prompt("next"), async {
            assert!(matches!(
                &*events.recv().await.unwrap(),
                CompactionEvent::Started {
                    reason: CompactionTrigger::Threshold,
                }
            ));
            assert!(matches!(
                &*events.recv().await.unwrap(),
                CompactionEvent::Ended {
                    reason: CompactionTrigger::Threshold,
                    result: Some(_),
                    aborted: false,
                    will_retry: false,
                    error_message: None,
                }
            ));
            gate.notify_one();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 1);
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn successful_overflow_compaction_does_not_retry_the_turn() {
    let model = Arc::new(Fixture {
        high_usage_from: Some(2),
        ..Default::default()
    });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(pi_rs_core::Limits {
            context_window: Some(16_384),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
    session
        .controls()
        .set_auto_compaction_enabled(true)
        .unwrap();
    session
        .controls()
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: None,
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let mut events = session.subscribe_compaction();

    assert_eq!(session.prompt("overflow usage").await.unwrap(), "response");
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Started {
            reason: CompactionTrigger::Overflow,
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Ended {
            reason: CompactionTrigger::Overflow,
            result: Some(_),
            aborted: false,
            will_retry: false,
            error_message: None,
        }
    ));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn saved_retried_overflow_summary_recovers_with_follow_up_queued_during_backoff() {
    for queue_follow_up in [false, true] {
        let settlement = Arc::new(SummarySettlement::default());
        let model = Arc::new(Fixture {
            retryable_overflow: Some(2..3),
            summary_failure: Some("temporary outage"),
            summary_settlement: Some(settlement.clone()),
            ..Default::default()
        });
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let control = session.controls();
        control.set_auto_compaction_enabled(true).unwrap();
        control
            .set_compaction_tokens(CompactionTokens {
                reserve_tokens: None,
                keep_recent_tokens: Some(0),
            })
            .unwrap();
        control
            .set_retry_settings(RetrySettings {
                enabled: true,
                max_retries: 1,
                base_delay_ms: 30,
                max_agent_delay_ms: 30,
            })
            .unwrap();
        session.prompt("first history").await.unwrap();
        session.prompt("second history").await.unwrap();
        let mut events = session.subscribe_compaction();

        let (result, queued) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(session.prompt("overflow"), async {
                assert!(matches!(
                    &*events.recv().await.unwrap(),
                    CompactionEvent::Started { .. }
                ));
                assert!(matches!(
                    &*events.recv().await.unwrap(),
                    CompactionEvent::RetryScheduled { .. }
                ));
                let queued = if queue_follow_up {
                    Some(control.follow_up("after recovery").await.unwrap())
                } else {
                    None
                };
                settlement.saved.notified().await;
                control.abort();
                settlement.release.notify_one();
                queued
            })
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        {
            let journal = session.journal().unwrap();
            let attempts: Vec<_> = journal
                .records()
                .iter()
                .filter(|record| matches!(&record.event, Event::ModelFinished { reply: None, .. }))
                .collect();
            assert_eq!(attempts.len(), 3); // overflow and two summary attempts
            let Event::ModelFinished {
                request_id,
                failure: None,
                partial,
                ..
            } = &attempts[2].event
            else {
                panic!("the retried summary was not completed");
            };
            assert_eq!(partial, "summary");
            if let Some(id) = queued {
                let retried_request = journal.records().iter().find(|record|
                    matches!(&record.event, Event::ModelRequested { request_id: Some(other), .. }
                        if other == request_id)
                ).unwrap();
                assert!(journal.records().iter().any(|record| {
                    record.id > attempts[1].id
                        && record.id < retried_request.id
                        && matches!(&record.event, Event::InputQueued { input } if input.id == id)
                }));
            }
            assert!(
                !journal
                    .records()
                    .iter()
                    .any(|record| matches!(record.event, Event::Compacted { .. }))
            );
        }

        settlement.seen.store(false, Ordering::SeqCst);
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(session.resume(), async {
                settlement.saved.notified().await;
                assert!(control.is_compacting().unwrap());
                settlement.release.notify_one();
            })
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap(), "response");
        assert!(!control.is_compacting().unwrap());
        assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 2);
        let journal = session.journal().unwrap();
        let compacted = journal.records().iter().find(|record|
            matches!(&record.event, Event::Compacted { summary, .. } if summary == "summary")
        ).unwrap();
        if let Some(id) = queued {
            let mut delivered = journal.records().iter().filter(|record|
                matches!(record.event, Event::User { input_id: Some(input_id), .. } if input_id == id));
            assert!(delivered.next().unwrap().id > compacted.id);
            assert!(delivered.next().is_none());
        }
    }
}

#[tokio::test]
async fn dropping_manual_summary_during_backoff_finishes_retry_then_compaction() {
    let mut session = retry_fixture(60_000).await;
    let mut events = session.subscribe_compaction();
    {
        let summary = session.summarize(0);
        tokio::pin!(summary);
        tokio::select! {
            result = &mut summary => panic!("summary finished early: {result:?}"),
            () = async {
                assert!(matches!(&*events.recv().await.unwrap(), CompactionEvent::Started { .. }));
                assert!(matches!(&*events.recv().await.unwrap(), CompactionEvent::RetryScheduled { .. }));
            } => {}
        }
    }
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::RetryFinished {
            reason: CompactionTrigger::Manual,
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Ended {
            reason: CompactionTrigger::Manual,
            result: None,
            aborted: true,
            will_retry: false,
            error_message: None,
        }
    ));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    session.close().await.unwrap();
    assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
}

#[tokio::test]
async fn timeout_during_manual_summary_ends_compaction_without_retry_events() {
    let model = Arc::new(Fixture {
        wait_for_summary: Some(Arc::new(tokio::sync::Notify::new())),
        ..Default::default()
    });
    let mut session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
    session.prompt("older").await.unwrap();
    let mut events = session.subscribe_compaction();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), session.summarize(0))
            .await
            .is_err()
    );
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Started {
            reason: CompactionTrigger::Manual
        }
    ));
    assert!(matches!(
        &*next(&mut events),
        CompactionEvent::Ended {
            reason: CompactionTrigger::Manual,
            result: None,
            aborted: true,
            will_retry: false,
            error_message: None,
        }
    ));
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

struct CloseTrigger;

#[async_trait::async_trait]
impl pi_rs_core::Extension for CloseTrigger {
    fn id(&self) -> &str {
        "compaction-close-trigger"
    }

    fn handles_input(&self) -> bool {
        true
    }

    async fn input_with_host(
        &self,
        event: &pi_rs_core::InputEvent,
        _: Option<&pi_rs_core::ExtensionState>,
        host: Arc<dyn pi_rs_core::ToolHost>,
    ) -> pi_rs_core::ExtensionResult<pi_rs_core::InputAction> {
        if event.text != "trigger compaction" {
            return Ok(pi_rs_core::InputAction::Continue);
        }
        host.send_message(
            pi_rs_core::CustomMessage {
                custom_type: self.id().into(),
                content: pi_rs_core::ContextContent::Text(event.text.clone()),
                display: false,
                details: None,
            },
            pi_rs_core::CustomMessageDelivery::TriggerTurn,
        )
        .await?;
        Ok(pi_rs_core::InputAction::Handled)
    }
}

#[tokio::test]
async fn close_drains_compaction_terminal_events_from_a_cloned_control() {
    let model = Arc::new(Fixture {
        summary_failure: Some("temporary outage"),
        ..Default::default()
    });
    let mut session = SessionBuilder::new(model, "fixture")
        .extension(Arc::new(CloseTrigger))
        .unwrap()
        .limits(pi_rs_core::Limits {
            context_window: Some(16_384),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let control = session.controls();
    control
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 1,
            base_delay_ms: 60_000,
            max_agent_delay_ms: 60_000,
        })
        .unwrap();
    control.set_auto_compaction_enabled(true).unwrap();
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(16_384),
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    let mut events = session.subscribe_compaction();
    let running = tokio::spawn(async move { control.follow_up("trigger compaction").await });

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        assert!(matches!(
            &*events.recv().await.unwrap(),
            CompactionEvent::Started {
                reason: CompactionTrigger::Threshold,
            }
        ));
        assert!(matches!(
            &*events.recv().await.unwrap(),
            CompactionEvent::RetryScheduled {
                reason: CompactionTrigger::Threshold,
                ..
            }
        ));
        session.close().await.unwrap();
        assert!(matches!(
            &*next(&mut events),
            CompactionEvent::RetryFinished {
                reason: CompactionTrigger::Threshold,
            }
        ));
        assert!(matches!(
            &*next(&mut events),
            CompactionEvent::Ended {
                reason: CompactionTrigger::Threshold,
                result: None,
                aborted: true,
                will_retry: false,
                error_message: None,
            }
        ));
        assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
        assert!(matches!(running.await.unwrap(), Err(Error::Cancelled)));
    })
    .await
    .unwrap();
}

struct WaitAfterCommit {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl pi_rs_core::Extension for WaitAfterCommit {
    fn id(&self) -> &str {
        "wait-after-compaction-commit"
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &pi_rs_core::LifecycleEvent,
        _: Option<&pi_rs_core::ExtensionState>,
    ) -> pi_rs_core::ExtensionResult<()> {
        if matches!(event, pi_rs_core::LifecycleEvent::SessionCompact { .. }) {
            self.started.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn dropping_after_compaction_commit_reports_the_saved_result_once() {
    for drop_future in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let hook = Arc::new(WaitAfterCommit {
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut session = SessionBuilder::new(Arc::new(Fixture::default()), "fixture")
            .extension(hook.clone())
            .unwrap()
            .open(&path)
            .unwrap();
        session.prompt("older context").await.unwrap();
        let mut events = session.subscribe_compaction();
        {
            let summary = session.summarize(0);
            tokio::pin!(summary);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    result = &mut summary => panic!("summary finished before callback: {result:?}"),
                    () = hook.started.notified() => {}
                }
            })
            .await
            .unwrap();
            assert!(matches!(
                &*next(&mut events),
                CompactionEvent::Started {
                    reason: CompactionTrigger::Manual,
                }
            ));
            assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
            if !drop_future {
                hook.release.notify_one();
                summary.await.unwrap();
            }
        }

        let ended = next(&mut events);
        let CompactionEvent::Ended {
            reason: CompactionTrigger::Manual,
            result: Some(result),
            aborted: false,
            will_retry: false,
            error_message: None,
        } = &*ended
        else {
            panic!("expected saved result, got {ended:?}");
        };
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
        session.close().await.unwrap();
        assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));

        let reopened = pi_rs_core::Session::open(&path).unwrap();
        let saved = reopened
            .records()
            .iter()
            .find(|record| record.id == result.entry.id)
            .unwrap();
        assert!(
            matches!(&saved.event, Event::Compacted { summary, usage: Some(_), .. } if summary == "summary")
        );
        assert_eq!(
            serde_json::to_value(saved).unwrap(),
            serde_json::to_value(&result.entry).unwrap()
        );
        assert_eq!(
            reopened
                .record_metadata(saved.id)
                .and_then(|metadata| metadata.get("details")),
            result.details.as_ref()
        );
        assert_eq!(
            result.estimated_tokens_after,
            reopened.context_usage_estimate().tokens
        );
    }
}

/// Calls a tool on every turn, so one run keeps adding to its own context.
#[derive(Default)]
struct GrowingRun {
    turns: AtomicUsize,
    summaries: AtomicUsize,
    turn_limit: usize,
    truncate_first_summary: bool,
    failing_turn: Option<usize>,
    /// Text returned with each tool call, in tokens.
    step_tokens: usize,
    inputs: Mutex<Vec<u64>>,
}

impl GrowingRun {
    fn new(turn_limit: usize) -> Self {
        Self {
            turn_limit,
            step_tokens: 2_000,
            ..Self::default()
        }
    }

    fn session(self: &Arc<Self>) -> SessionBuilder {
        SessionBuilder::new(self.clone(), "fixture").limits(Limits {
            context_window: Some(16_384),
            model_requests: 64,
            output_tokens_per_request: 4_096,
            output_tokens_per_run: 1_000_000,
            compaction_tokens: Some(CompactionTokens {
                reserve_tokens: Some(6_000),
                keep_recent_tokens: Some(2_000),
            }),
            ..Limits::default()
        })
    }
}

#[async_trait::async_trait]
impl Model for GrowingRun {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let input_tokens = serde_json::to_string(&request.messages).unwrap().len() as u64 / 4;
        let summary = request.messages.iter().any(|message| {
            matches!(message, pi_rs_core::Message::User { content }
                if content.starts_with("Summarize only this older conversation."))
        });
        let mut calls = Vec::new();
        let mut truncated = false;
        let text = if summary {
            let attempt = self.summaries.fetch_add(1, Ordering::SeqCst);
            truncated = self.truncate_first_summary && attempt == 0;
            "summary".to_owned()
        } else {
            self.inputs.lock().unwrap().push(input_tokens);
            let turn = self.turns.fetch_add(1, Ordering::SeqCst);
            if self.failing_turn == Some(turn) {
                return Err(Error::RetryableModel("temporary response outage".into()));
            }
            if turn + 1 < self.turn_limit {
                calls.push(pi_rs_core::ToolCall {
                    id: format!("call-{turn}"),
                    name: "missing".into(),
                    arguments: "{}".into(),
                });
                "step".repeat(self.step_tokens)
            } else {
                "done".to_owned()
            }
        };
        let output_tokens = text.len() as u64 / 4;
        let mut events = vec![Ok(ModelEvent::Text(text))];
        if truncated {
            events.push(Ok(ModelEvent::Metadata(pi_rs_core::ModelMetadata {
                finish_reason: Some("length".into()),
                ..Default::default()
            })));
        }
        events.push(Ok(ModelEvent::Complete {
            calls,
            usage: Some(Usage {
                input_tokens,
                output_tokens,
            }),
        }));
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[tokio::test]
async fn long_run_compacts_each_time_it_reaches_the_threshold() {
    let model = Arc::new(GrowingRun::new(20));
    let mut session = model.session().in_memory().unwrap();
    assert_eq!(session.prompt("long task").await.unwrap(), "done");
    assert_eq!(model.turns.load(Ordering::SeqCst), 20);
    let summaries = model.summaries.load(Ordering::SeqCst);
    assert!(summaries >= 2, "compacted {summaries} times");
}

#[tokio::test]
async fn failed_threshold_summary_is_tried_again_after_the_next_response() {
    let model = Arc::new(GrowingRun {
        truncate_first_summary: true,
        ..GrowingRun::new(10)
    });
    let mut session = model.session().in_memory().unwrap();
    assert_eq!(session.prompt("long task").await.unwrap(), "done");
    assert_eq!(model.summaries.load(Ordering::SeqCst), 2);
    let inputs = model.inputs.lock().unwrap();
    // Exactly one more turn is sent with the full history.
    assert_eq!(inputs.iter().filter(|tokens| **tokens > 10_384).count(), 1);
}

#[tokio::test]
async fn compaction_that_does_not_make_room_stops_the_run() {
    let model = Arc::new(GrowingRun::new(20));
    let mut session = model
        .session()
        .limits(Limits {
            // The latest exchange alone, which a summary keeps, does not fit.
            context_window: Some(5_000),
            output_tokens_per_request: 3_500,
            output_tokens_per_run: 1_000_000,
            model_requests: 64,
            compaction_tokens: Some(CompactionTokens {
                reserve_tokens: Some(0),
                keep_recent_tokens: Some(0),
            }),
            ..Limits::default()
        })
        .in_memory()
        .unwrap();
    let error = session.prompt("long task").await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("context does not fit after the bounded compaction attempt"),
        "{error}"
    );
    assert_eq!(model.summaries.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resumed_retry_can_compact_after_an_earlier_skipped_summary() {
    use pi_rs_core::Notification;

    let limits = Limits {
        context_window: Some(16_384),
        model_requests: 64,
        output_tokens_per_run: 1_000_000,
        ..Limits::default()
    };
    let compact_at = |reserve| CompactionTokens {
        reserve_tokens: Some(reserve),
        keep_recent_tokens: Some(2_000),
    };
    // The summary before turn 7 is skipped, turn 7 succeeds with the full
    // history, and turn 8 fails and schedules a retry.
    let model = Arc::new(GrowingRun {
        truncate_first_summary: true,
        failing_turn: Some(8),
        step_tokens: 1_500,
        ..GrowingRun::new(10)
    });
    let mut session = model.session().limits(limits.clone()).in_memory().unwrap();
    let control = session.controls();
    control.set_retry_settings(RESPONSE_RETRY).unwrap();
    control.set_compaction_tokens(compact_at(6_000)).unwrap();
    let mut observe = |event: Notification<'_>| {
        if matches!(event, Notification::Request(_)) && model.summaries.load(Ordering::SeqCst) == 1
        {
            // Send turn 8 without compacting first.
            control.set_compaction_tokens(compact_at(0)).unwrap();
        }
    };
    session
        .prompt_with_observer("long task", &mut observe)
        .await
        .unwrap();
    let records = session.journal().unwrap().records().to_vec();
    let skipped = threshold_abort_index(&records);
    let cutoff = records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { entry, .. }
                if entry.get("attempt").is_some() && entry.get("requestId").is_some())
        })
        .expect("a scheduled retry");
    assert!(
        records[skipped..cutoff]
            .iter()
            .any(|record| matches!(record.event, Event::Assistant { .. }))
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("interrupted.jsonl");
    Session::from_records(records[..=cutoff].to_vec())
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let reopened_model = Arc::new(GrowingRun::new(1));
    let mut reopened = reopened_model.session().limits(limits).open(&path).unwrap();
    reopened
        .controls()
        .set_compaction_tokens(compact_at(6_000))
        .unwrap();
    assert_eq!(reopened.resume().await.unwrap(), "done");
    assert_eq!(reopened_model.summaries.load(Ordering::SeqCst), 1);
    assert!(reopened_model.inputs.lock().unwrap()[0] < 10_384);
}
