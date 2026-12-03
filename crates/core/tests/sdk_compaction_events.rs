use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use pi_rs_core::{
    Compaction, CompactionEvent, CompactionTokens, CompactionTrigger, Error, Event, Model,
    ModelEvent, ModelRequest, ModelStream, RetrySettings, SessionBuilder, SessionEvent, Usage,
};
use tokio::sync::broadcast::{self, error::TryRecvError};

#[derive(Default)]
struct Fixture {
    summary_failure: Option<&'static str>,
    overflow_from: Option<usize>,
    high_usage_from: Option<usize>,
    wait_for_turn: Option<(usize, Arc<tokio::sync::Notify>)>,
    turn_attempts: AtomicUsize,
    summary_attempts: AtomicUsize,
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
            if self.high_usage_from.is_some_and(|first| attempt >= first) {
                input_tokens = 16_385;
            }
            if self.overflow_from.is_some_and(|first| attempt >= first) {
                return Err(Error::Model("maximum context length exceeded".into()));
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
async fn automatic_overflow_recovery_announces_turn_retry_and_exhaustion() {
    let model = Arc::new(Fixture {
        overflow_from: Some(2),
        summary_failure: Some("temporary outage"),
        ..Fixture::default()
    });
    let mut session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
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
    assert!(session.prompt("overflow").await.is_err());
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
