use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use pi_rs_core::{
    AssistantContentUpdate, ContextContent, CustomMessage, CustomMessageDelivery,
    DetailedModelEvent, DetailedModelStream, EnrichedModelEvent, Error, Event, Extension,
    ExtensionState, ImageContent, InputAction, InputEvent, Model, ModelEvent, ModelRequest,
    ModelStream, Result, RetrySettings, SessionBuilder, SessionEvent, ToolHost,
};
use tokio::sync::{Notify, broadcast::error::TryRecvError};
use uuid::Uuid;

struct ScriptedModel {
    attempts: Mutex<std::vec::IntoIter<Vec<Result<DetailedModelEvent>>>>,
    complete_after: Option<Arc<Notify>>,
    pause_before: Vec<(usize, Arc<Notify>)>,
}

impl ScriptedModel {
    fn new(attempts: Vec<Vec<Result<DetailedModelEvent>>>) -> Self {
        Self {
            attempts: Mutex::new(attempts.into_iter()),
            complete_after: None,
            pause_before: Vec::new(),
        }
    }

    fn next_attempt(&self) -> DetailedModelStream {
        let events = self.attempts.lock().unwrap().next().expect("model attempt");
        let complete_after = self.complete_after.clone();
        let pause_before = self.pause_before.clone();
        Box::pin(
            stream::iter(events)
                .enumerate()
                .then(move |(index, event)| {
                    let pause = pause_before
                        .iter()
                        .find(|(position, _)| *position == index)
                        .map(|(_, gate)| gate.clone());
                    let complete_after = complete_after.clone();
                    async move {
                        if let Some(gate) = pause {
                            gate.notified().await;
                        }
                        if let Some(gate) = complete_after
                            && matches!(&event, Ok(event) if matches!(&event.event,
                        EnrichedModelEvent::Legacy(ModelEvent::Complete { .. })))
                        {
                            gate.notified().await;
                        }
                        event
                    }
                }),
        )
    }
}

#[async_trait::async_trait]
impl Model for ScriptedModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        // Compaction uses the legacy model stream.
        Ok(Box::pin(self.next_attempt().map(|event| {
            event.map(|event| match event.event {
                EnrichedModelEvent::Legacy(event) => event,
                other => panic!("unexpected detailed event in legacy stream: {other:?}"),
            })
        })))
    }

    async fn stream_detailed_in_session_with_identity(
        &self,
        _: Uuid,
        _: Uuid,
        _: &str,
        _: ModelRequest,
    ) -> Result<DetailedModelStream> {
        Ok(self.next_attempt())
    }
}

fn event(event: EnrichedModelEvent) -> Result<DetailedModelEvent> {
    Ok(event.into())
}

fn start(index: u64) -> Result<DetailedModelEvent> {
    event(EnrichedModelEvent::TextStart { index })
}

fn delta(index: u64, delta: &str) -> Result<DetailedModelEvent> {
    event(EnrichedModelEvent::TextDelta {
        index,
        delta: delta.into(),
    })
}

fn end(index: u64, content: &str) -> Result<DetailedModelEvent> {
    event(EnrichedModelEvent::TextEnd {
        index,
        content: content.into(),
    })
}

fn complete() -> Result<DetailedModelEvent> {
    event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
        calls: vec![],
        usage: None,
    }))
}

#[tokio::test]
async fn image_prompts_preserve_one_vs_two_text_items() {
    use AssistantContentUpdate::{TextDelta, TextEnd, TextStart};

    let model = ScriptedModel::new(vec![
        vec![
            start(0),
            delta(0, "A"),
            delta(0, "B"),
            end(0, "AB"),
            complete(),
        ],
        vec![
            start(0),
            delta(0, "A"),
            end(0, "A"),
            start(1),
            delta(1, "B"),
            end(1, "B"),
            complete(),
        ],
    ]);
    let mut session = SessionBuilder::new(Arc::new(model), "fixture")
        .in_memory()
        .unwrap();
    let mut content = session.subscribe_assistant_content();
    let mut regular = session.subscribe();
    let mut previous_request = None;
    for expected in [
        vec![
            (0, TextStart),
            (0, TextDelta { delta: "A".into() }),
            (0, TextDelta { delta: "B".into() }),
            (
                0,
                TextEnd {
                    content: "AB".into(),
                },
            ),
        ],
        vec![
            (0, TextStart),
            (0, TextDelta { delta: "A".into() }),
            (
                0,
                TextEnd {
                    content: "A".into(),
                },
            ),
            (1, TextStart),
            (1, TextDelta { delta: "B".into() }),
            (
                1,
                TextEnd {
                    content: "B".into(),
                },
            ),
        ],
    ] {
        let attachment = ImageContent {
            mime_type: "image/png".into(),
            data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jV1sAAAAASUVORK5CYII=".into(),
        };
        session
            .prompt_with_images("describe", vec![attachment])
            .await
            .unwrap();
        let mut request = None;
        let mut flattened = Vec::new();
        while let Ok(event) = regular.try_recv() {
            match event {
                SessionEvent::Record(record) => {
                    if let Event::ModelRequested { request_id, .. } = record.event {
                        request = request_id;
                    }
                }
                SessionEvent::Text(text) => flattened.push(text),
                _ => {}
            }
        }
        assert_eq!(flattened, ["A", "B"]);
        assert!(request.is_some());
        assert_ne!(request, previous_request);
        previous_request = request;
        for (index, update) in expected {
            let event = content.try_recv().unwrap();
            assert_eq!(Some(event.request_id), request);
            assert_eq!((event.index, &event.update), (index, &update));
        }
        assert_eq!(content.try_recv().unwrap_err(), TryRecvError::Empty);
    }
}

#[tokio::test]
async fn retried_reasoning_keeps_request_identity_and_does_not_fabricate_boundaries() {
    use AssistantContentUpdate::{ReasoningDelta, ReasoningEnd, ReasoningStart};

    let model = ScriptedModel::new(vec![
        vec![
            event(EnrichedModelEvent::ReasoningStart { index: 2 }),
            event(EnrichedModelEvent::ReasoningDelta {
                index: 2,
                delta: "partial".into(),
            }),
            Err(Error::RetryableModel("fixture retry".into())),
        ],
        vec![
            Ok(DetailedModelEvent::redacted_start(2)),
            event(EnrichedModelEvent::ReasoningEnd {
                index: 2,
                content: String::new(),
            }),
            event(EnrichedModelEvent::Legacy(ModelEvent::Text("done".into()))),
            complete(),
        ],
    ]);
    let mut session = SessionBuilder::new(Arc::new(model), "fixture")
        .in_memory()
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
    let mut content = session.subscribe_assistant_content();
    assert_eq!(session.prompt("retry").await.unwrap(), "done");
    let failed_start = content.try_recv().unwrap();
    let failed_delta = content.try_recv().unwrap();
    let retry_start = content.try_recv().unwrap();
    let retry_end = content.try_recv().unwrap();
    assert_eq!(failed_start.request_id, failed_delta.request_id);
    assert_eq!(retry_start.request_id, retry_end.request_id);
    assert_ne!(failed_start.request_id, retry_start.request_id);
    assert_eq!(
        (failed_start.index, &failed_start.update),
        (2, &ReasoningStart { redacted: false })
    );
    assert_eq!(
        (failed_delta.index, &failed_delta.update),
        (
            2,
            &ReasoningDelta {
                delta: "partial".into()
            }
        )
    );
    assert_eq!(
        (retry_start.index, &retry_start.update),
        (2, &ReasoningStart { redacted: true })
    );
    assert_eq!(
        (retry_end.index, &retry_end.update),
        (
            2,
            &ReasoningEnd {
                content: String::new()
            }
        )
    );
    // Exercise the same serialized payload a native IPC host can forward.
    assert_eq!(
        serde_json::to_value(retry_start.as_ref()).unwrap(),
        serde_json::json!({
            "requestId": retry_start.request_id,
            "index": 2,
            "update": {"type": "reasoningStart", "redacted": true}
        })
    );
    assert_eq!(content.try_recv().unwrap_err(), TryRecvError::Empty);
}

struct Trigger;

#[async_trait::async_trait]
impl Extension for Trigger {
    fn id(&self) -> &str {
        "content-trigger"
    }

    fn handles_input(&self) -> bool {
        true
    }

    async fn input_with_host(
        &self,
        _: &InputEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> pi_rs_core::ExtensionResult<InputAction> {
        host.send_message(
            CustomMessage {
                custom_type: self.id().into(),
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

#[tokio::test]
async fn cloned_control_can_publish_items_and_does_not_own_the_stream() {
    use AssistantContentUpdate::{TextDelta, TextEnd};

    let release = Arc::new(Notify::new());
    let mut model = ScriptedModel::new(vec![vec![delta(4, "done"), end(4, "done"), complete()]]);
    model.complete_after = Some(release.clone());
    let mut session = SessionBuilder::new(Arc::new(model), "fixture")
        .extension(Arc::new(Trigger))
        .unwrap()
        .in_memory()
        .unwrap();
    let control = session.controls().clone();
    let mut content = session.subscribe_assistant_content();
    let read = async {
        let delta = content.recv().await.unwrap();
        let end = content.recv().await.unwrap();
        assert_eq!(delta.request_id, end.request_id);
        assert_eq!(
            (delta.index, &delta.update),
            (
                4,
                &TextDelta {
                    delta: "done".into()
                }
            )
        );
        assert_eq!(
            (end.index, &end.update),
            (
                4,
                &TextEnd {
                    content: "done".into()
                }
            )
        );
        release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(control.follow_up("trigger a turn"), read)
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(content.try_recv().unwrap_err(), TryRecvError::Empty);
    session.close().await.unwrap();
    assert_eq!(content.try_recv().unwrap_err(), TryRecvError::Closed);
    drop(control);
}

#[tokio::test]
async fn closing_session_ends_content_stream_during_cloned_control_run() {
    let release = Arc::new(Notify::new());
    let mut model = ScriptedModel::new(vec![vec![
        delta(4, "partial"),
        tool_fragment(5, "call", ""),
        complete(),
    ]]);
    model.complete_after = Some(release);
    let mut session = SessionBuilder::new(Arc::new(model), "fixture")
        .extension(Arc::new(Trigger))
        .unwrap()
        .in_memory()
        .unwrap();
    let control = session.controls().clone();
    let mut content = session.subscribe_assistant_content();
    let mut calls = session.subscribe_model_tool_calls();
    let run = tokio::spawn(async move { control.follow_up("trigger a turn").await });
    tokio::time::timeout(Duration::from_secs(5), content.recv())
        .await
        .unwrap()
        .unwrap();
    let call = tokio::time::timeout(Duration::from_secs(5), calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(call.index, 5);
    assert!(matches!(
        call.update,
        pi_rs_core::ModelToolCallUpdate::Start { .. }
    ));
    tokio::time::timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), content.recv()).await,
        Ok(Err(tokio::sync::broadcast::error::RecvError::Closed))
    ));
    assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Closed);
    let run_result = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(run_result, Err(Error::Cancelled)));
}

fn tool_fragment(index: u64, id: &str, arguments: &str) -> Result<DetailedModelEvent> {
    event(EnrichedModelEvent::Legacy(ModelEvent::ToolCallDelta(
        pi_rs_core::ToolCallDelta {
            index,
            id: id.into(),
            name: if id.is_empty() { "" } else { "fixture_tool" }.into(),
            arguments: arguments.into(),
        },
    )))
}

fn tool_call(id: &str, arguments: &str) -> pi_rs_core::ToolCall {
    pi_rs_core::ToolCall {
        id: id.into(),
        name: "fixture_tool".into(),
        arguments: arguments.into(),
    }
}

#[tokio::test]
async fn model_tool_blocks_publish_early_ends_and_authoritative_completion_arguments() {
    use pi_rs_core::ModelToolCallUpdate::{Delta, End, Start};

    let release = Arc::new(Notify::new());
    let a = tool_call("call_9", r#"{"a":1}"#);
    let b = tool_call("b2", r#"{"b":2}"#);
    let c = tool_call("c", "{}");
    let mut model = ScriptedModel::new(vec![
        vec![
            start(0),
            delta(0, "before"),
            end(0, "before"),
            event(EnrichedModelEvent::ReasoningStart { index: 9 }),
            tool_fragment(9, "call_", "").map(|event| event.with_assistant_content_index(1)),
            tool_fragment(3, "b", "{"),
            start(42),
            delta(42, "parallel text"),
            end(42, "parallel text"),
            event(EnrichedModelEvent::ReasoningEnd {
                index: 9,
                content: String::new(),
            }),
            tool_fragment(9, "", r#"{ "a": 1 }"#)
                .map(|event| event.with_assistant_content_index(8)),
            event(EnrichedModelEvent::Legacy(ModelEvent::ToolCallDelta(
                pi_rs_core::ToolCallDelta {
                    index: 3,
                    id: "2".into(),
                    name: String::new(),
                    arguments: String::new(),
                },
            ))),
            Ok(DetailedModelEvent::tool_call_end(9, a.clone())),
            event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
                calls: vec![b.clone(), c.clone(), a.clone()],
                usage: None,
            })),
        ],
        vec![delta(0, "done"), end(0, "done"), complete()],
    ]);
    model.complete_after = Some(release.clone());
    let mut session = SessionBuilder::new(Arc::new(model), "fixture")
        .in_memory()
        .unwrap();
    let mut tool_calls = session.subscribe_model_tool_calls();
    let mut content = session.subscribe_assistant_content();
    let mut regular = session.subscribe();
    let mut progress = session.subscribe_tool_progress();
    let receive = async {
        let first = tool_calls.recv().await.unwrap();
        assert_eq!((first.index, first.content_index), (9, 2));
        assert_eq!(
            first.update,
            Start {
                id: "call_".into(),
                name: "fixture_tool".into()
            }
        );
        assert_eq!(
            serde_json::to_value(&*first).unwrap(),
            serde_json::json!({"requestId": first.request_id, "index":9, "contentIndex":2, "update":{"type":"start","id":"call_","name":"fixture_tool"}})
        );
        for (index, update) in [
            (
                3,
                Start {
                    id: "b".into(),
                    name: "fixture_tool".into(),
                },
            ),
            (
                3,
                Delta {
                    id: String::new(),
                    name: String::new(),
                    arguments: "{".into(),
                },
            ),
            (
                9,
                Delta {
                    id: "".into(),
                    name: "".into(),
                    arguments: r#"{ "a": 1 }"#.into(),
                },
            ),
            (
                3,
                Delta {
                    id: "2".into(),
                    name: "".into(),
                    arguments: "".into(),
                },
            ),
            (9, End { call: a }),
        ] {
            let item = tool_calls.recv().await.unwrap();
            assert_eq!(
                item.content_index,
                match index {
                    9 => 2,
                    3 => 3,
                    _ => 5,
                }
            );
            assert_eq!(
                (item.request_id, item.index, &item.update),
                (first.request_id, index, &update)
            );
        }
        assert_eq!(tool_calls.try_recv().unwrap_err(), TryRecvError::Empty);
        release.notify_one();
        for (index, update) in [
            (3, End { call: b }),
            (
                1,
                Start {
                    id: "c".into(),
                    name: "fixture_tool".into(),
                },
            ),
            (1, End { call: c }),
        ] {
            let item = tool_calls.recv().await.unwrap();
            assert_eq!(
                item.content_index,
                match index {
                    9 => 2,
                    3 => 3,
                    _ => 5,
                }
            );
            assert_eq!(
                (item.request_id, item.index, &item.update),
                (first.request_id, index, &update)
            );
        }
        release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(session.prompt("generate tools"), receive)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap(), "done");
    assert_eq!(tool_calls.try_recv().unwrap_err(), TryRecvError::Empty);
    assert_eq!(progress.try_recv().unwrap_err(), TryRecvError::Empty);
    assert_eq!(std::iter::from_fn(|| content.try_recv().ok()).count(), 10);
    let legacy_fragments: Vec<_> = std::iter::from_fn(|| regular.try_recv().ok())
        .filter_map(|event| match event {
            SessionEvent::ToolCallDelta(delta) => Some(delta),
            _ => None,
        })
        .collect();
    assert_eq!(legacy_fragments.len(), 4);
    assert_eq!(legacy_fragments[1].id, "b");
    assert_eq!(legacy_fragments[1].name, "fixture_tool");
    assert_eq!(legacy_fragments[1].arguments, "{");
    session.close().await.unwrap();
    assert_eq!(tool_calls.try_recv().unwrap_err(), TryRecvError::Closed);
}

#[tokio::test]
async fn model_tool_blocks_reuse_indices_across_retries_and_leave_cancelled_blocks_open() {
    use pi_rs_core::ModelToolCallUpdate::{End, Start};

    let release = Arc::new(Notify::new());
    let call = tool_call("finished", "{}");
    let mut model = ScriptedModel::new(vec![
        vec![
            tool_fragment(5, "failed", ""),
            Err(Error::RetryableModel("fixture retry".into())),
        ],
        vec![
            tool_fragment(5, "finished", ""),
            Ok(DetailedModelEvent::tool_call_end(5, call.clone())),
            tool_fragment(6, "cancelled", ""),
            complete(),
        ],
    ]);
    model.complete_after = Some(release);
    let mut session = SessionBuilder::new(Arc::new(model), "fixture")
        .in_memory()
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
    let mut calls = session.subscribe_model_tool_calls();
    let control = session.controls().clone();
    let read = async {
        let failed = calls.recv().await.unwrap();
        let retry = calls.recv().await.unwrap();
        let end = calls.recv().await.unwrap();
        let interrupted = calls.recv().await.unwrap();
        assert_eq!(failed.index, retry.index);
        assert_ne!(failed.request_id, retry.request_id);
        assert_eq!(retry.request_id, end.request_id);
        assert_eq!(retry.request_id, interrupted.request_id);
        assert_eq!(end.update, End { call });
        assert_eq!(
            interrupted.update,
            Start {
                id: "cancelled".into(),
                name: "fixture_tool".into()
            }
        );
        control.abort();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(session.prompt("retry then abort"), read)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Empty);
}

#[tokio::test]
async fn model_tool_completion_resolves_a_single_provisional_index() {
    use pi_rs_core::ModelToolCallUpdate::{End, Start};
    for (prefix, explicit_end) in [("", false), ("call_", false), ("call_", true)] {
        let call = tool_call("call_9", "{}");
        let mut events = vec![tool_fragment(9, prefix, "")];
        if explicit_end {
            events.push(Ok(DetailedModelEvent::tool_call_end(9, call.clone())));
        }
        events.push(event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
            calls: vec![call.clone()],
            usage: None,
        })));
        let model = ScriptedModel::new(vec![
            events,
            vec![delta(0, "done"), end(0, "done"), complete()],
        ]);
        let mut session = SessionBuilder::new(Arc::new(model), "fixture")
            .in_memory()
            .unwrap();
        let mut calls = session.subscribe_model_tool_calls();
        assert_eq!(session.prompt("generate tool").await.unwrap(), "done");
        let first = calls.try_recv().unwrap();
        let end = calls.try_recv().unwrap();
        assert_eq!(first.index, 9);
        assert!(matches!(first.update, Start { .. }));
        assert_eq!((end.request_id, end.index), (first.request_id, 9));
        assert_eq!(end.update, End { call });
        assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Empty);
    }
}

#[tokio::test]
async fn model_tool_completion_matches_only_unambiguous_provisional_indices() {
    use pi_rs_core::ModelToolCallUpdate::{End, Start};

    for (prefixes, calls, expected) in [
        (
            ["left_", "right_"],
            ["right_3", "left_9"],
            [Some(3), Some(9)],
        ),
        (
            ["left_", "right_"],
            ["left_9", "right_3"],
            [Some(9), Some(3)],
        ),
        (
            ["call_", "call_right_"],
            ["call_right_3", "call_left_9"],
            [Some(3), Some(9)],
        ),
        (["call_", "call_"], ["call_3", "call_9"], [None, None]),
        (["call_", "call_"], ["call_3", "other_9"], [None, None]),
        (["call_", "call_"], ["call_", "other_9"], [None, None]),
    ] {
        let calls = calls.map(|id| tool_call(id, "{}"));
        let model = ScriptedModel::new(vec![
            vec![
                tool_fragment(9, prefixes[0], ""),
                tool_fragment(3, prefixes[1], ""),
                event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
                    calls: calls.to_vec(),
                    usage: None,
                })),
            ],
            vec![delta(0, "done"), end(0, "done"), complete()],
        ]);
        let mut session = SessionBuilder::new(Arc::new(model), "fixture")
            .in_memory()
            .unwrap();
        let mut events = session.subscribe_model_tool_calls();
        assert_eq!(session.prompt("generate tools").await.unwrap(), "done");
        for (index, prefix) in [9, 3].into_iter().zip(prefixes) {
            let event = events.try_recv().unwrap();
            assert_eq!(event.index, index);
            assert_eq!(event.content_index, if index == 9 { 0 } else { 1 });
            assert!(matches!(&event.update, Start { id, .. } if id == prefix));
        }
        for (fallback, (call, expected)) in calls.into_iter().zip(expected).enumerate() {
            let index = expected.unwrap_or(fallback as u64);
            if expected.is_none() {
                let event = events.try_recv().unwrap();
                assert_eq!(event.index, index);
                assert!(matches!(&event.update, Start { id, .. } if id == &call.id));
            }
            let event = events.try_recv().unwrap();
            let position = match expected {
                Some(9) => 0,
                Some(3) => 1,
                None => 2 + fallback as u64,
                _ => unreachable!("fixture index"),
            };
            assert_eq!(
                (event.index, event.content_index, &event.update),
                (index, position, &End { call })
            );
        }
        assert_eq!(events.try_recv().unwrap_err(), TryRecvError::Empty);
    }
}

#[tokio::test]
async fn compaction_and_model_tool_calls_share_a_session_through_overflow_recovery() {
    use pi_rs_core::{CompactionEvent, CompactionTokens, CompactionTrigger, ModelToolCallUpdate};

    for abort_after_retry in [false, true] {
        let call = tool_call("recovered", "{}");
        let mut attempts = vec![
            vec![delta(0, "first"), complete()],
            vec![delta(0, "second"), complete()],
            vec![
                tool_fragment(5, "overflowed", ""),
                Err(Error::Model("maximum context length exceeded".into())),
            ],
        ];
        if abort_after_retry {
            attempts.push(vec![Err(Error::RetryableModel(
                "fixture summary retry".into(),
            ))]);
        }
        attempts.extend([
            vec![
                event(EnrichedModelEvent::Legacy(ModelEvent::Text(
                    "summary".into(),
                ))),
                complete(),
            ],
            vec![
                tool_fragment(5, "recovered", ""),
                event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
                    calls: vec![call.clone()],
                    usage: None,
                })),
            ],
            vec![delta(0, "done"), complete()],
        ]);
        let mut model = ScriptedModel::new(attempts);
        let release = Arc::new(Notify::new());
        if abort_after_retry {
            model.complete_after = Some(release.clone());
        }
        let mut session = SessionBuilder::new(Arc::new(model), "fixture")
            .in_memory()
            .unwrap();
        let controls = session.controls();
        controls.set_auto_compaction_enabled(true).unwrap();
        controls
            .set_compaction_tokens(CompactionTokens {
                reserve_tokens: None,
                keep_recent_tokens: Some(0),
            })
            .unwrap();
        controls
            .set_retry_settings(RetrySettings {
                enabled: true,
                max_retries: 1,
                base_delay_ms: 0,
                max_agent_delay_ms: 0,
            })
            .unwrap();
        for history in ["old first", "old second"] {
            release.notify_one();
            session.prompt(history).await.unwrap();
        }

        let mut compactions = session.subscribe_compaction();
        let mut calls = session.subscribe_model_tool_calls();
        let observe = async {
            let initial = calls.recv().await.unwrap();
            assert!(
                matches!(&initial.update, ModelToolCallUpdate::Start { id, .. }
                if id == "overflowed")
            );
            assert!(matches!(
                &*compactions.recv().await.unwrap(),
                CompactionEvent::Started {
                    reason: CompactionTrigger::Overflow
                }
            ));
            if abort_after_retry {
                assert!(matches!(
                    &*compactions.recv().await.unwrap(),
                    CompactionEvent::RetryScheduled {
                        reason: CompactionTrigger::Overflow,
                        attempt: 1,
                        ..
                    }
                ));
                assert!(matches!(
                    &*compactions.recv().await.unwrap(),
                    CompactionEvent::RetryAttemptStarted {
                        reason: CompactionTrigger::Overflow
                    }
                ));
                release.notify_one();
                assert!(matches!(
                    &*compactions.recv().await.unwrap(),
                    CompactionEvent::RetryFinished {
                        reason: CompactionTrigger::Overflow
                    }
                ));
            }
            assert!(matches!(
                &*compactions.recv().await.unwrap(),
                CompactionEvent::Ended {
                    reason: CompactionTrigger::Overflow,
                    result: Some(_),
                    will_retry: true,
                    aborted: false,
                    ..
                }
            ));
            let recovered = calls.recv().await.unwrap();
            assert!(
                matches!(&recovered.update, ModelToolCallUpdate::Start { id, .. }
                if id == "recovered")
            );
            assert_eq!(initial.index, recovered.index);
            assert_ne!(initial.request_id, recovered.request_id);
            if abort_after_retry {
                controls.abort();
            } else {
                let completed = calls.recv().await.unwrap();
                assert_eq!(completed.request_id, recovered.request_id);
                assert_eq!(completed.index, recovered.index);
                assert_eq!(completed.update, ModelToolCallUpdate::End { call });
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(session.prompt("overflow with a tool call"), observe)
        })
        .await
        .unwrap();
        if abort_after_retry {
            assert!(matches!(result, Err(Error::Cancelled)));
            assert!(session.journal().unwrap().records().iter().all(|record| {
                !matches!(&record.event, Event::Assistant { invocations, .. }
                    if invocations.iter().any(|invocation| invocation.call.id == "recovered"))
            }));
        } else {
            assert_eq!(result.unwrap(), "done");
        }
        assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Empty);
        assert!(matches!(compactions.try_recv(), Err(TryRecvError::Empty)));
        session.close().await.unwrap();
        assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Closed);
        assert!(matches!(compactions.try_recv(), Err(TryRecvError::Closed)));
    }
}

#[tokio::test]
async fn mixed_legacy_text_hints_do_not_shift_the_tool_content_position() {
    for hints in [[None, Some(0)], [Some(0), None]] {
        let mut events: Vec<_> = ["first", "second"]
            .into_iter()
            .zip(hints)
            .map(|(text, hint)| {
                let event = DetailedModelEvent::from(ModelEvent::Text(text.into()));
                Ok(if let Some(hint) = hint {
                    event.with_assistant_content_index(hint)
                } else {
                    event
                })
            })
            .collect();
        let call = tool_call("call", "{}");
        events.push(tool_fragment(7, "call", ""));
        events.push(event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
            calls: vec![call.clone()],
            usage: None,
        })));
        let model = ScriptedModel::new(vec![events, vec![delta(0, "done"), complete()]]);
        let mut session = SessionBuilder::new(Arc::new(model), "fixture")
            .in_memory()
            .unwrap();
        let mut events = session.subscribe_model_tool_calls();
        assert_eq!(session.prompt("generate a tool").await.unwrap(), "done");
        let start = events.try_recv().unwrap();
        let end = events.try_recv().unwrap();
        assert_eq!((start.index, start.content_index), (7, 1));
        assert_eq!((end.index, end.content_index), (7, 1));
        assert_eq!(end.update, pi_rs_core::ModelToolCallUpdate::End { call });
        assert_eq!(events.try_recv().unwrap_err(), TryRecvError::Empty);
    }
}

#[tokio::test]
async fn empty_legacy_fragments_complete_across_the_position_tracking_limit() {
    for count in [255, 256, 257, 1024] {
        for subscribe in [false, true] {
            let mut events: Vec<_> = (0..count)
                .map(|hint| {
                    Ok(DetailedModelEvent::from(ModelEvent::Text(String::new()))
                        .with_assistant_content_index(hint))
                })
                .collect();
            events.extend([delta(500, "done"), complete()]);
            let mut session =
                SessionBuilder::new(Arc::new(ScriptedModel::new(vec![events])), "fixture")
                    .in_memory()
                    .unwrap();
            let _receiver = subscribe.then(|| session.subscribe_model_tool_calls());
            assert_eq!(
                session.prompt("emit many content fragments").await.unwrap(),
                "done"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn both_sdk_subscriptions_survive_preflight_retry_recovery_with_stable_positions() {
    use pi_rs_core::{
        CompactionEvent, CompactionTokens, CompactionTrigger, Limits, ModelMetadata,
        ModelToolCallUpdate, Usage, UsageReport,
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    struct InterruptedSummary {
        script: ScriptedModel,
        entered: Notify,
        interrupted: AtomicBool,
        settled: Mutex<Vec<Uuid>>,
    }

    #[async_trait::async_trait]
    impl Model for InterruptedSummary {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            self.script.stream(request).await
        }

        async fn stream_detailed_in_session_with_identity(
            &self,
            session_id: Uuid,
            request_id: Uuid,
            model: &str,
            request: ModelRequest,
        ) -> Result<DetailedModelStream> {
            self.script
                .stream_detailed_in_session_with_identity(session_id, request_id, model, request)
                .await
        }

        async fn record_usage_with_metadata(
            &self,
            id: Uuid,
            usage: &UsageReport,
            metadata: &ModelMetadata,
        ) -> Result<()> {
            if metadata.provider_request_id.as_deref() == Some("summary-retry") {
                assert!(
                    matches!(usage, UsageReport::Measured { usage } if usage.output_tokens == 16)
                );
                if !self.interrupted.swap(true, Ordering::SeqCst) {
                    self.entered.notify_one();
                    std::future::pending::<()>().await;
                }
            }
            self.settled.lock().unwrap().push(id);
            Ok(())
        }
    }

    let call = tool_call("recovered", r#"{"safe":true}"#);
    let model = Arc::new(InterruptedSummary {
        script: ScriptedModel::new(vec![
            vec![delta(0, "first"), complete()],
            vec![delta(0, "second"), complete()],
            vec![Err(Error::RetryableModel("retry the summary".into()))],
            vec![
                event(EnrichedModelEvent::Legacy(ModelEvent::Metadata(
                    ModelMetadata {
                        provider_request_id: Some("summary-retry".into()),
                        ..Default::default()
                    },
                ))),
                event(EnrichedModelEvent::Legacy(ModelEvent::Text(
                    "summary".into(),
                ))),
                event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
                    calls: vec![],
                    usage: Some(Usage {
                        input_tokens: 24,
                        output_tokens: 16,
                    }),
                })),
            ],
            vec![
                start(20).map(|event| event.with_assistant_content_index(0)),
                delta(20, "before"),
                event(EnrichedModelEvent::ReasoningStart { index: 7 })
                    .map(|event| event.with_assistant_content_index(0)),
                tool_fragment(5, "recovered", "")
                    .map(|event| event.with_assistant_content_index(1)),
                event(EnrichedModelEvent::ReasoningDelta {
                    index: 7,
                    delta: "consider".into(),
                }),
                tool_fragment(5, "", r#"{"safe":true}"#)
                    .map(|event| event.with_assistant_content_index(0)),
                event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
                    calls: vec![call.clone()],
                    usage: None,
                })),
            ],
            vec![delta(0, "done"), complete()],
        ]),
        entered: Notify::new(),
        interrupted: AtomicBool::new(false),
        settled: Mutex::default(),
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let open = || {
        SessionBuilder::new(model.clone(), "fixture")
            .limits(Limits {
                context_window: Some(4096),
                output_tokens_per_request: 32,
                output_tokens_per_run: 96,
                ..Default::default()
            })
            .open(&path)
            .unwrap()
    };
    let mut session = open();
    session.prompt("old first").await.unwrap();
    session.prompt("old second").await.unwrap();
    let id = session.session_id().unwrap();
    let controls = session.controls();
    controls.set_auto_compaction_enabled(true).unwrap();
    controls
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(4096),
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    controls
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 1,
            base_delay_ms: 0,
            max_agent_delay_ms: 0,
        })
        .unwrap();

    let mut compactions = session.subscribe_compaction();
    let mut calls = session.subscribe_model_tool_calls();
    {
        let prompt = session.prompt("resume after summary retry");
        tokio::pin!(prompt);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut prompt => panic!("prompt finished before interrupted settlement: {result:?}"),
                () = model.entered.notified() => {}
            }
        }).await.unwrap();
    }
    let updates: Vec<_> = std::iter::from_fn(|| compactions.try_recv().ok()).collect();
    assert!(matches!(
        updates
            .iter()
            .map(Arc::as_ref)
            .collect::<Vec<_>>()
            .as_slice(),
        [
            CompactionEvent::Started {
                reason: CompactionTrigger::Threshold
            },
            CompactionEvent::RetryScheduled { attempt: 1, .. },
            CompactionEvent::RetryAttemptStarted { .. },
            CompactionEvent::RetryFinished { .. },
            CompactionEvent::Ended {
                aborted: true,
                result: None,
                ..
            },
        ]
    ));
    assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Empty);
    let retry_id = {
        let journal = session.journal().unwrap();
        let Event::ModelFinished {
            request_id,
            failure: None,
            ..
        } = &journal.records().last().unwrap().event
        else {
            panic!("expected the persisted retry result");
        };
        *request_id
    };
    drop(session);
    assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Closed);
    assert!(matches!(compactions.try_recv(), Err(TryRecvError::Closed)));

    let mut session = open();
    assert_eq!(session.session_id().unwrap(), id);
    let mut compactions = session.subscribe_compaction();
    let mut calls = session.subscribe_model_tool_calls();
    let previously_settled = model.settled.lock().unwrap().len();
    assert_eq!(session.resume().await.unwrap(), "done");
    assert_eq!(model.settled.lock().unwrap()[previously_settled], retry_id);
    assert!(matches!(compactions.try_recv(), Err(TryRecvError::Empty)));
    let updates: Vec<_> = std::iter::from_fn(|| calls.try_recv().ok()).collect();
    assert_eq!(updates.len(), 3);
    assert!(updates.iter().all(|event| {
        event.request_id == updates[0].request_id && (event.index, event.content_index) == (5, 2)
    }));
    assert!(
        matches!(updates.iter().map(|event| &event.update).collect::<Vec<_>>().as_slice(),
            [ModelToolCallUpdate::Start { id, .. }, ModelToolCallUpdate::Delta { arguments, .. }, ModelToolCallUpdate::End { call: finished }]
            if id == "recovered" && arguments == r#"{"safe":true}"# && finished == &call
        )
    );
    session.close().await.unwrap();
    assert_eq!(calls.try_recv().unwrap_err(), TryRecvError::Closed);
    assert!(matches!(compactions.try_recv(), Err(TryRecvError::Closed)));
}

#[tokio::test]
async fn explicit_positions_remain_exact_after_many_legacy_hints_and_retry() {
    for revisit in [false, true] {
        for subscribe in [false, true] {
            let legacy = |hint| {
                Ok(DetailedModelEvent::from(ModelEvent::Text(String::new()))
                    .with_assistant_content_index(hint))
            };
            let tool = |hint| {
                tool_fragment(7, "fixture", "{}")
                    .map(|event| event.with_assistant_content_index(hint))
            };
            let mut retry: Vec<_> = (0..256).map(legacy).collect();
            let expected = if revisit {
                retry.extend([legacy(256), legacy(257), legacy(256)]);
                258
            } else {
                retry.push(legacy(1000));
                256
            };
            retry.extend([
                tool(expected),
                Ok(DetailedModelEvent::tool_call_end(
                    7,
                    tool_call("fixture", "{}"),
                )),
                delta(900, "done"),
                complete(),
            ]);
            let model = ScriptedModel::new(vec![
                vec![tool(3), Err(Error::RetryableModel("fixture retry".into()))],
                retry,
                vec![tool(0), delta(900, "again"), complete()],
            ]);
            let mut session = SessionBuilder::new(Arc::new(model), "fixture")
                .in_memory()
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
            let mut listener = subscribe.then(|| session.subscribe_model_tool_calls());
            assert_eq!(session.prompt("test").await.unwrap(), "done");
            if let Some(events) = &mut listener {
                let events: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
                assert_eq!(events.len(), 5);
                assert_eq!(events[0].content_index, 3);
                assert_ne!(events[0].request_id, events[2].request_id);
                assert!(
                    events[2..]
                        .iter()
                        .all(|event| event.request_id == events[2].request_id)
                );
                assert!(
                    events[2..]
                        .iter()
                        .all(|event| event.content_index == expected)
                );
            }
            assert_eq!(session.prompt("again").await.unwrap(), "again");
            if let Some(events) = &mut listener {
                assert_eq!(events.try_recv().unwrap().content_index, 0);
            }
        }
    }
}
#[tokio::test]
async fn fragmented_layout_keeps_every_tool_lifecycle_and_the_answer() {
    use pi_rs_core::ModelToolCallUpdate;

    for subscribe in [false, true] {
        let early = tool_call("early", "{}");
        let late = tool_call("late", "{}");
        let completion_only = tool_call("completion-only", "{}");
        let mut events = vec![tool_fragment(7, "early", "{}")];
        events.extend((1..=4096).map(|i| {
            Ok(DetailedModelEvent::from(ModelEvent::Text(String::new()))
                .with_assistant_content_index(i * 10))
        }));
        events.extend([
            Ok(DetailedModelEvent::from(ModelEvent::Text(String::new()))
                .with_assistant_content_index(10_250)),
            tool_fragment(8, "late", "{}").map(|event| event.with_assistant_content_index(10_251)),
            Ok(DetailedModelEvent::tool_call_end(8, late.clone())),
            Ok(DetailedModelEvent::tool_call_end(7, early.clone())),
            event(EnrichedModelEvent::Legacy(ModelEvent::Complete {
                calls: vec![early.clone(), late.clone(), completion_only.clone()],
                usage: None,
            })),
        ]);
        let model = ScriptedModel::new(vec![events, vec![delta(0, "done"), complete()]]);
        let mut session = SessionBuilder::new(Arc::new(model), "fixture")
            .in_memory()
            .unwrap();
        let mut listener = subscribe.then(|| session.subscribe_model_tool_calls());
        assert_eq!(session.prompt("test").await.unwrap(), "done");
        if let Some(listener) = &mut listener {
            let updates: Vec<_> = std::iter::from_fn(|| listener.try_recv().ok()).collect();
            assert_eq!(updates.len(), 8);
            let request_id = updates[0].request_id;
            assert!(updates.iter().all(|event| event.request_id == request_id));
            let tool_updates = |content_index| {
                updates
                    .iter()
                    .filter(|event| event.content_index == content_index)
                    .map(|event| &event.update)
                    .collect::<Vec<_>>()
            };
            for (position, call) in [(0, early), (10_251, late)] {
                assert!(matches!(tool_updates(position).as_slice(), [
                    ModelToolCallUpdate::Start { id, .. },
                    ModelToolCallUpdate::Delta { arguments, .. },
                    ModelToolCallUpdate::End { call: ended }
                ] if id == &call.id && arguments == "{}" && ended == &call));
            }
            assert!(matches!(tool_updates(40_961).as_slice(), [
                ModelToolCallUpdate::Start { id, .. },
                ModelToolCallUpdate::End { call }
            ] if id == &completion_only.id && call == &completion_only));
        }
    }
}

#[tokio::test]
async fn tool_subscriptions_receive_live_updates_with_sparse_positions() {
    use pi_rs_core::ModelToolCallUpdate;

    for subscribed_at_start in [false, true] {
        const SPARSE_BLOCKS: usize = 1024;
        const COLLISION: u64 = 1000;
        const TOOL_POSITION: u64 = COLLISION + SPARSE_BLOCKS as u64 * 10 + 2;
        let attempt = || {
            let mut events = vec![delta(4, "before")];
            events.extend((1..=SPARSE_BLOCKS).map(|i| {
                Ok(DetailedModelEvent::from(ModelEvent::Text(String::new()))
                    .with_assistant_content_index(COLLISION + i as u64 * 10))
            }));
            events.extend([
                Ok(DetailedModelEvent::assistant_content_start(COLLISION)),
                delta(5, "gap"),
                tool_fragment(7, "call", "{}")
                    .map(|event| event.with_assistant_content_index(COLLISION)),
                Ok(DetailedModelEvent::tool_call_end(
                    7,
                    tool_call("call", "{}"),
                )),
                complete(),
            ]);
            events
        };
        let gap = Arc::new(Notify::new());
        let tool = Arc::new(Notify::new());
        let completion = Arc::new(Notify::new());
        let mut model = ScriptedModel::new(vec![attempt(), attempt()]);
        model.pause_before = vec![(1, gap.clone()), (SPARSE_BLOCKS + 3, tool.clone())];
        model.complete_after = Some(completion.clone());
        let session = SessionBuilder::new(Arc::new(model), "fixture")
            .extension(Arc::new(Trigger))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls().clone();
        let mut assistant = session.subscribe_assistant_content();
        let initial = subscribed_at_start.then(|| session.subscribe_model_tool_calls());
        let check_events = |[start, delta, end]: [Arc<pi_rs_core::ModelToolCallEvent>; 3]| {
            for event in [&start, &delta, &end] {
                assert_eq!((event.index, event.content_index), (7, TOOL_POSITION));
                assert_eq!(event.request_id, start.request_id);
            }
            assert!(matches!(&start.update, ModelToolCallUpdate::Start { id, .. } if id == "call"));
            assert!(
                matches!(&delta.update, ModelToolCallUpdate::Delta { arguments, .. } if arguments == "{}")
            );
            assert!(matches!(&end.update, ModelToolCallUpdate::End { call } if call.id == "call"));
            start.request_id
        };
        let receive = async {
            let before = assistant.recv().await.unwrap();
            assert!(
                matches!(&before.update, AssistantContentUpdate::TextDelta { delta }
                if delta == "before")
            );
            drop(initial);
            gap.notify_one();
            let during_gap = assistant.recv().await.unwrap();
            assert!(
                matches!(&during_gap.update, AssistantContentUpdate::TextDelta { delta }
                if delta == "gap")
            );

            let mut receiver = session.subscribe_model_tool_calls();
            tool.notify_one();
            let events = [
                receiver.recv().await.unwrap(),
                receiver.recv().await.unwrap(),
                receiver.recv().await.unwrap(),
            ];
            assert_eq!(check_events(events), before.request_id);
            assert_eq!(receiver.try_recv().unwrap_err(), TryRecvError::Empty);
            completion.notify_one();
            (receiver, before.request_id)
        };
        let (result, (mut receiver, request_id)) =
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(control.follow_up("trigger a turn"), receive)
            })
            .await
            .unwrap();
        result.unwrap();

        gap.notify_one();
        tool.notify_one();
        completion.notify_one();
        tokio::time::timeout(Duration::from_secs(5), control.follow_up("trigger again"))
            .await
            .unwrap()
            .unwrap();
        let events = std::array::from_fn(|_| receiver.try_recv().unwrap());
        assert_ne!(check_events(events), request_id);
        assert_eq!(receiver.try_recv().unwrap_err(), TryRecvError::Empty);
    }
}

fn nested_tool_events(id: &str) -> Vec<Result<DetailedModelEvent>> {
    vec![
        delta(0, id),
        tool_fragment(7, id, "{}").map(|event| event.with_assistant_content_index(1)),
        Ok(DetailedModelEvent::tool_call_end(7, tool_call(id, "{}"))),
        complete(),
    ]
}

struct NestedToolModel {
    id: &'static str,
    observed_boundaries: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl Model for NestedToolModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        unreachable!("nested model uses the detailed stream")
    }

    async fn stream_detailed_in_session_with_identity(
        &self,
        _: Uuid,
        _: Uuid,
        _: &str,
        _: ModelRequest,
    ) -> Result<DetailedModelStream> {
        self.observed_boundaries.store(
            pi_rs_core::model_tool_call_boundaries_requested(),
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok(Box::pin(stream::iter(nested_tool_events(self.id))))
    }
}

fn assert_nested_tool_events(
    receiver: &mut tokio::sync::broadcast::Receiver<Arc<pi_rs_core::ModelToolCallEvent>>,
    id: &str,
) -> Uuid {
    use pi_rs_core::ModelToolCallUpdate;
    let start = receiver.try_recv().unwrap();
    let delta = receiver.try_recv().unwrap();
    let end = receiver.try_recv().unwrap();
    assert!(matches!(&start.update, ModelToolCallUpdate::Start { id: actual, .. } if actual == id));
    assert!(
        matches!(&delta.update, ModelToolCallUpdate::Delta { arguments, .. } if arguments == "{}")
    );
    assert!(matches!(&end.update, ModelToolCallUpdate::End { call } if call.id == id));
    for event in [&start, &delta, &end] {
        assert_eq!((event.index, event.content_index), (7, 1));
        assert_eq!(event.request_id, start.request_id);
    }
    assert_eq!(receiver.try_recv().unwrap_err(), TryRecvError::Empty);
    start.request_id
}

struct OpensNestedAgents {
    sdk_request: Mutex<Option<Uuid>>,
    direct_boundaries: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl Model for OpensNestedAgents {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        unreachable!("outer model uses the detailed stream")
    }

    async fn stream_detailed_in_session_with_identity(
        &self,
        _: Uuid,
        _: Uuid,
        _: &str,
        _: ModelRequest,
    ) -> Result<DetailedModelStream> {
        use pi_rs_core::{Agent, Limits, MemoryStore, Registry, Session};
        assert!(pi_rs_core::model_tool_call_boundaries_requested());
        let direct = Agent {
            model: &NestedToolModel {
                id: "direct",
                observed_boundaries: self.direct_boundaries.clone(),
            },
            model_name: "fixture",
            registry: &Registry::default(),
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
        assert_eq!(
            Box::pin(direct.run(
                &mut journal,
                Some("nested direct".into()),
                &mut inputs,
                &tokio_util::sync::CancellationToken::new(),
                &mut |_| {},
            ))
            .await?,
            "direct"
        );

        let sdk_boundaries = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut inner = SessionBuilder::new(
            Arc::new(NestedToolModel {
                id: "nested-sdk",
                observed_boundaries: sdk_boundaries.clone(),
            }),
            "fixture",
        )
        .in_memory()?;
        let mut inner_events = inner.subscribe_model_tool_calls();
        assert_eq!(Box::pin(inner.prompt("nested SDK")).await?, "nested-sdk");
        assert!(sdk_boundaries.load(std::sync::atomic::Ordering::Relaxed));
        let inner_request = assert_nested_tool_events(&mut inner_events, "nested-sdk");
        *self.sdk_request.lock().unwrap() = Some(inner_request);
        assert!(pi_rs_core::model_tool_call_boundaries_requested());
        Ok(Box::pin(stream::iter(nested_tool_events("outer"))))
    }
}

#[test]
fn nested_direct_and_sdk_runs_keep_tool_events_in_their_own_run() {
    // Nested debug-build runs share one task and its thread stack.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(check_nested_tool_events());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn check_nested_tool_events() {
    let model = Arc::new(OpensNestedAgents {
        sdk_request: Mutex::new(None),
        direct_boundaries: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    });
    let mut outer = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let mut outer_events = outer.subscribe_model_tool_calls();

    assert_eq!(Box::pin(outer.prompt("outer SDK")).await.unwrap(), "outer");
    let outer_request = assert_nested_tool_events(&mut outer_events, "outer");
    assert_ne!(Some(outer_request), *model.sdk_request.lock().unwrap());
    assert!(
        !model
            .direct_boundaries
            .load(std::sync::atomic::Ordering::Relaxed)
    );
}
