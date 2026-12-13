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
    summary_settlement: Option<Arc<SummarySettlement>>,
    wait_for_summary: Option<Arc<tokio::sync::Notify>>,
    high_usage_from: Option<usize>,
    wait_for_turn: Option<(usize, Arc<tokio::sync::Notify>)>,
    turn_attempts: AtomicUsize,
    summary_attempts: AtomicUsize,
    settlements: Mutex<Vec<uuid::Uuid>>,
}

#[derive(Default)]
struct SummarySettlement {
    seen: AtomicBool,
    saved: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Model for Fixture {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let summary = request.messages.iter().any(|message| {
            matches!(message, pi_rs_core::Message::User { content }
                if content.starts_with("Summarize only this older conversation."))
        });
        let mut input_tokens = 10;
        if summary {
            let attempt = self.summary_attempts.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &self.wait_for_summary {
                gate.notified().await;
            }
            input_tokens = 11;
            if attempt == 0
                && let Some(message) = self.summary_failure
            {
                return Err(Error::RetryableModel(message.into()));
            }
        } else {
            let attempt = self.turn_attempts.fetch_add(1, Ordering::SeqCst);
            if let Some((index, gate)) = &self.wait_for_turn
                && attempt == *index
            {
                gate.notified().await;
            }
            if self.transient_failure_at == Some(attempt) {
                return Err(Error::RetryableModel("temporary response outage".into()));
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
        let response = if summary { "summary" } else { "response" };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(response.into())),
            Ok(ModelEvent::Complete {
                calls: Vec::new(),
                usage: Some(Usage {
                    input_tokens,
                    output_tokens: 2,
                }),
            }),
        ])))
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
    )
    .await;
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
        }
        Notification::SummaryRequest => {
            assert_eq!(control.retry_attempt().unwrap(), 0);
            summary_aborted = true;
            control.abort_compaction();
        }
        Notification::Request(request)
            if summary_aborted
                && matches!(request.messages.last(),
                    Some(Message::User { content }) if content == "retry after compaction") =>
        {
            assert_eq!(control.retry_attempt().unwrap(), 1);
            observed_resend = true;
        }
        _ => {}
    };

    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        session.prompt_with_observer("retry after compaction", &mut observe),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(answer, "response");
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
        abort_threshold_compaction_during_response_retry(model.clone(), limits.clone()).await;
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

#[tokio::test]
async fn reopen_restores_physical_retry_attempt_after_aborted_threshold_compaction() {
    use pi_rs_core::{Notification, RetryEvent};

    let limits = physical_retry_limits(192);
    let records = abort_threshold_compaction_during_response_retry(
        Arc::new(Fixture {
            transient_failure_at: Some(2),
            ..Fixture::default()
        }),
        limits.clone(),
    )
    .await;
    let cutoff = threshold_abort_index(&records);
    let run_id = records[cutoff].run_id.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("interrupted.jsonl");
    Session::from_records(records[..=cutoff].to_vec())
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let model = Arc::new(Fixture {
        transient_failure_at: Some(0),
        ..Fixture::default()
    });
    let mut reopened = SessionBuilder::new(model.clone(), "fixture")
        .limits(limits)
        .open(&path)
        .unwrap();
    let controls = reopened.controls();
    controls.set_retry_settings(RESPONSE_RETRY).unwrap();

    // The limits allow another request. The recorded attempt number must
    // exhaust the retry policy when the resumed provider call also fails.
    let mut attempts = Vec::new();
    let result = reopened
        .run(None, run_id, &mut |event| {
            if let Notification::Retry(RetryEvent::Start { attempt, .. }) = event {
                assert_eq!(controls.retry_attempt().unwrap(), attempt);
                attempts.push(attempt);
            }
        })
        .await;
    assert!(matches!(
        result,
        Err(Error::RetryableModel(message)) if message == "temporary response outage"
    ));
    assert_eq!(attempts, [1]);
    assert_eq!(controls.retry_attempt().unwrap(), 0);
    assert_eq!(model.turn_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(model.summary_attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn resume_does_not_reuse_a_dispatched_physical_retry() {
    let limits = physical_retry_limits(64);
    let records = abort_threshold_compaction_during_response_retry(
        Arc::new(Fixture {
            transient_failure_at: Some(2),
            ..Fixture::default()
        }),
        limits.clone(),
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
    let dir = tempfile::tempdir().unwrap();
    for (filename, checkout) in [("dispatched.jsonl", false), ("checked-out.jsonl", true)] {
        // Stop before the response or terminal run state was recorded so
        // the dispatch itself must block restoration of the old retry.
        let mut snapshot = Session::from_records(records[..=dispatched].to_vec()).unwrap();
        if checkout {
            snapshot.checkout(records[cutoff].id).unwrap();
            assert!(
                snapshot
                    .branch()
                    .iter()
                    .all(|record| record.id != records[dispatched].id)
            );
        }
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
