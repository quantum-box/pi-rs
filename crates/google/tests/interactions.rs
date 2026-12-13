use futures_util::TryStreamExt;
use pi_rs_core::{
    EnrichedModelEvent, Error, ImageContent, Message, Model, ModelApi, ModelEvent, ModelRequest,
    ToolSpec, Usage,
};
use pi_rs_google::Google;
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    thread::JoinHandle,
    time::Duration,
};
use uuid::Uuid;

const FIXTURE_CREDENTIAL: &str = "synthetic-loopback-credential";

struct Request {
    line: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

fn serve(replies: Vec<(u16, String)>) -> (String, JoinHandle<Vec<Request>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1beta/", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        replies
            .into_iter()
            .map(|(status, body)| {
                let (mut socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut reader = BufReader::new(&socket);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let headers = (&mut reader)
                    .lines()
                    .map(|line| line.unwrap())
                    .take_while(|line| !line.is_empty())
                    .map(|line| {
                        let (key, value) = line.split_once(':').unwrap();
                        (key.to_owned(), value.trim().to_owned())
                    })
                    .collect();
                let mut request = Request { line, headers, body: Value::Null };
                let len: usize = request.header("content-length").unwrap().parse().unwrap();
                let mut payload = vec![0; len];
                reader.read_exact(&mut payload).unwrap();
                request.body = serde_json::from_slice(&payload).unwrap();
                write!(socket, "HTTP/1.1 {status} Fixture\r\nContent-Type: text/event-stream\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
                for chunk in body.as_bytes().chunks(97) {
                    if write!(socket, "{:x}\r\n", chunk.len())
                        .and_then(|()| socket.write_all(chunk))
                        .and_then(|()| socket.write_all(b"\r\n"))
                        .is_err()
                    {
                        break;
                    }
                }
                let _ = socket.write_all(b"0\r\n\r\n");
                request
            })
            .collect()
    });
    (endpoint, worker)
}

fn frames(events: Vec<Value>) -> String {
    let mut body = String::from(": fixture\r\n\r\n");
    for event in events {
        body.push_str(&format!(
            "event: {}\r\ndata: {event}\r\n\r\n",
            event["event_type"].as_str().unwrap()
        ));
    }
    body
}

fn start(index: u64, step: Value) -> Value {
    json!({"event_type":"step.start","index":index,"step":step})
}

fn delta(index: u64, delta: Value) -> Value {
    json!({"event_type":"step.delta","index":index,"delta":delta})
}

fn stop(index: u64) -> Value {
    json!({"event_type":"step.stop","index":index})
}

fn complete(status: &str) -> Value {
    json!({"event_type":"interaction.completed","interaction":{"status":status}})
}

fn request() -> ModelRequest {
    ModelRequest {
        model: "models/gemini-4-hydrogen".into(),
        messages: vec![Message::User {
            content: "Read it".into(),
        }],
        tools: vec![ToolSpec {
            name: "read".into(),
            description: "Read a file".into(),
            parameters: json!({"type":"object","properties":{"path":{"type":"string"}}}),
        }],
        max_output_tokens: 321,
    }
}

#[tokio::test]
async fn quota_stream_replays_signed_steps_and_tool_results_on_the_next_request() {
    let initial = frames(vec![
        json!({"event_type":"interaction.created","interaction":{"id":"response_fixture","status":"in_progress"}}),
        start(
            2,
            json!({"type":"thought","signature":"part-","summary":[{"type":"text","text":"First, "}]}),
        ),
        delta(
            2,
            json!({"type":"thought_summary","content":{"type":"text","text":"Inspect."}}),
        ),
        delta(2, json!({"type":"thought_signature","signature":"two"})),
        stop(2),
        start(4, json!({"type":"google_search_call"})),
        stop(4),
        start(
            8,
            json!({"type":"model_output","content":[{"type":"text","text":"Yes. "}]}),
        ),
        delta(8, json!({"type":"text","text":"I’ll read it."})),
        stop(8),
        start(
            15,
            json!({"type":"function_call","id":"fixture_call","name":"read","arguments":{}}),
        ),
        delta(
            15,
            json!({"type":"arguments_delta","arguments":"{\"path\":"}),
        ),
        delta(
            15,
            json!({"type":"arguments_delta","arguments":"\"a.rs\"}"}),
        ),
        stop(15),
        start(
            16,
            json!({"type":"function_call","id":"second_call","name":"read","arguments":{"path":"b.rs"}}),
        ),
        stop(16),
        json!({"event_type":"interaction.completed","interaction":{
            "status":"requires_action","model":"gemini-4-hydrogen","usage":{
                "total_input_tokens":114,"total_cached_tokens":10,
                "total_output_tokens":26,"total_thought_tokens":44,"total_tokens":184
            }
        }}),
    ]);
    let terminal = frames(vec![
        start(0, json!({"type":"model_output"})),
        delta(0, json!({"type":"text","text":"Done."})),
        stop(0),
        complete("completed"),
    ]);
    let (endpoint, server) = serve(vec![
        (200, initial),
        (200, terminal.clone()),
        (200, terminal.clone()),
        (200, terminal.clone()),
        (200, terminal),
    ]);
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("x-goog-api-key", "ignored-fixture-key".parse().unwrap());
    let model = Google::new(&format!("{endpoint}//"), FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(true)
        .unwrap()
        .with_headers(headers.clone())
        .with_thinking(Some("xhigh"));
    assert!(model.models().await.unwrap().is_empty());
    let mut request = request();
    request.messages = vec![
        Message::System {
            content: "Be concise.".into(),
        },
        Message::System {
            content: "Keep the order.".into(),
        },
        Message::UserWithImages {
            content: "Read it".into(),
            images: vec![ImageContent {
                mime_type: "image/png".into(),
                data: "YQ==".into(),
            }],
        },
    ];
    let events: Vec<_> = pi_rs_core::with_model_tool_call_boundaries(
        model.stream_detailed_in_session_with_identity(
            Uuid::nil(),
            Uuid::nil(),
            "",
            request.clone(),
        ),
    )
    .await
    .unwrap()
    .try_collect()
    .await
    .unwrap();
    let mut reasoning = String::new();
    let mut answer = String::new();
    let mut endings = Vec::new();
    let mut deltas = String::new();
    let mut metadata = None;
    let mut completion = None;
    for event in events {
        if let Some((index, call)) = event.tool_call_end_ref() {
            endings.push((index, call.id.clone()));
        }
        let position = event.assistant_content_index();
        match event.event {
            EnrichedModelEvent::Legacy(ModelEvent::Reasoning(value)) => reasoning.push_str(&value),
            EnrichedModelEvent::Legacy(ModelEvent::Text(value)) => answer.push_str(&value),
            EnrichedModelEvent::Legacy(ModelEvent::ToolCallDelta(delta)) => {
                assert_eq!(position, Some(2 + delta.index));
                deltas.push_str(&delta.arguments);
            }
            EnrichedModelEvent::Legacy(ModelEvent::Metadata(value)) => metadata = Some(value),
            EnrichedModelEvent::Legacy(ModelEvent::Complete { calls, usage }) => {
                completion = Some((calls, usage))
            }
            _ => {}
        }
    }
    assert_eq!(reasoning, "First, Inspect.");
    assert_eq!(answer, "Yes. I’ll read it.");
    assert_eq!(deltas, r#"{"path":"a.rs"}"#);
    assert_eq!(
        endings,
        vec![(0, "fixture_call".into()), (1, "second_call".into())]
    );
    let metadata = metadata.unwrap();
    assert_eq!(metadata.provider_api, Some(ModelApi::GoogleInteractions));
    assert_eq!(
        metadata.provider_request_id.as_deref(),
        Some("response_fixture")
    );
    assert_eq!(metadata.reasoning.as_deref(), Some("First, Inspect."));
    assert_eq!(metadata.cached_input_tokens, Some(10));
    assert_eq!(metadata.reasoning_output_tokens, Some(44));
    assert_eq!(metadata.finish_reason.as_deref(), Some("tool_calls"));
    let (calls, usage) = completion.unwrap();
    assert_eq!(calls[1].arguments, r#"{"path":"b.rs"}"#);
    assert_eq!(
        usage,
        Some(Usage {
            input_tokens: 114,
            output_tokens: 70
        })
    );
    request.messages.extend([
        Message::Assistant {
            content: answer,
            calls,
            replay: metadata.replay,
        },
        Message::Tool {
            call_id: "fixture_call".into(),
            content: "Fixture failure".into(),
            is_error: true,
            is_structured: Some(false),
        },
        Message::Tool {
            call_id: "second_call".into(),
            content:
                json!({"data":{"content":[{"type":"image","mimeType":"image/png","data":"YQ=="}]}})
                    .to_string(),
            is_error: false,
            is_structured: Some(true),
        },
    ]);
    // Equivalent base URLs must share replay, even when the first request used three slashes.
    let canonical = Google::new(endpoint.trim_end_matches('/'), FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(true)
        .unwrap()
        .with_headers(headers)
        .with_thinking(Some("xhigh"));
    let events: Vec<_> = canonical
        .stream(request.clone())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(
        events
            .iter()
            .any(|event| matches!(event, ModelEvent::Text(text) if text == "Done."))
    );

    let mut other_model = request.clone();
    other_model.model = "gemini-4-neon".into();
    let other_endpoint = Google::new(&format!("{endpoint}team%2Fblue///"), FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(true)
        .unwrap();
    let other_auth = Google::new(&endpoint, FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(false)
        .unwrap();
    for (client, request) in [
        (&canonical, other_model),
        (&other_endpoint, request.clone()),
        (&other_auth, request),
    ] {
        client
            .stream(request)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
    }

    let sent = server.join().unwrap();
    for request in &sent[..2] {
        assert_eq!(
            request.line.trim(),
            "POST /v1beta/interactions:createPerUserQuota HTTP/1.1"
        );
        assert!(
            request
                .header("authorization")
                .is_some_and(|value| value == format!("Bearer {FIXTURE_CREDENTIAL}"))
        );
        assert!(request.header("x-goog-api-key").is_none());
        assert_eq!(request.header("accept"), Some("text/event-stream"));
        assert_eq!(request.body["model"], "gemini-4-hydrogen");
        assert_eq!(request.body["store"], false);
        assert_eq!(request.body["stream"], true);
        assert!(request.body.get("previous_interaction_id").is_none());
        assert_eq!(
            request.body["system_instruction"],
            "Be concise.\n\nKeep the order."
        );
        assert_eq!(
            request.body["generation_config"],
            json!({
                "max_output_tokens":321,"thinking_level":"xhigh","thinking_summaries":"auto"
            })
        );
        assert_eq!(request.body["tools"][0]["type"], "function");
        assert_eq!(
            request.body["tools"][0]["parameters"]["properties"]["path"]["type"],
            "string"
        );
        assert_eq!(
            request.body["input"][0]["content"][1],
            json!({"type":"image","mime_type":"image/png","data":"YQ=="})
        );
    }
    let replay = sent[1].body["input"].as_array().unwrap();
    assert_eq!(
        replay[1],
        json!({"type":"thought","signature":"part-two","summary":[{"type":"text","text":"First, Inspect."}]})
    );
    assert_eq!(
        replay[2],
        json!({"type":"model_output","content":[{"type":"text","text":"Yes. I’ll read it."}]})
    );
    assert_eq!(
        replay[3],
        json!({"type":"function_call","id":"fixture_call","name":"read","arguments":{"path":"a.rs"}})
    );
    assert_eq!(
        replay[5],
        json!({"type":"function_result","call_id":"fixture_call","name":"read","result":"Fixture failure","is_error":true})
    );
    assert_eq!(
        replay[6]["result"][1],
        json!({"type":"image","mime_type":"image/png","data":"YQ=="})
    );
    assert!(replay[6].get("is_error").is_none());
    assert_eq!(sent[2].body["model"], "gemini-4-neon");
    assert_eq!(
        sent[3].line.trim(),
        "POST /v1beta/team%2Fblue/interactions:createPerUserQuota HTTP/1.1"
    );
    assert_eq!(sent[4].line.trim(), "POST /v1beta/interactions HTTP/1.1");
    assert!(sent[4].header("authorization").is_none());
    for request in &sent[2..] {
        let input = request.body["input"].as_array().unwrap();
        assert_eq!(
            input[2],
            json!({"type":"thought","signature":"skip_thought_signature_validator"})
        );
        assert!(!input.iter().any(|step| step["signature"] == "part-two"));
        assert_eq!(input[3]["id"], "fixture_call");
        assert_eq!(input[4]["id"], "second_call");
    }
}

#[tokio::test]
async fn native_unsigned_replay_inserts_one_sentinel_before_the_first_call() {
    let reply = frames(vec![
        start(
            0,
            json!({"type":"thought","summary":[{"type":"text","text":"Inspect."}]}),
        ),
        stop(0),
        start(
            1,
            json!({"type":"function_call","id":"first","name":"read","arguments":{}}),
        ),
        stop(1),
        start(
            2,
            json!({"type":"function_call","id":"second","name":"read","arguments":{}}),
        ),
        stop(2),
        complete("requires_action"),
    ]);
    let (endpoint, server) = serve(vec![
        (200, reply),
        (200, frames(vec![complete("completed")])),
    ]);
    let model = Google::new(&endpoint, FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(false)
        .unwrap()
        .with_thinking(Some("minimal"));
    let mut request = request();
    let events: Vec<_> = model
        .stream(request.clone())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ModelEvent::Metadata(metadata) = &events[events.len() - 2] else {
        panic!("expected metadata")
    };
    let ModelEvent::Complete { calls, .. } = &events[events.len() - 1] else {
        panic!("expected completion")
    };
    request.messages.push(Message::Assistant {
        content: String::new(),
        calls: calls.clone(),
        replay: metadata.replay.clone(),
    });
    request
        .messages
        .extend(calls.iter().map(|call| Message::Tool {
            call_id: call.id.clone(),
            content: "ok".into(),
            is_error: false,
            is_structured: None,
        }));
    model
        .stream(request)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let sent = server.join().unwrap();
    assert_eq!(sent[0].body["generation_config"]["thinking_level"], "low");
    let input = sent[1].body["input"].as_array().unwrap();
    assert_eq!(
        input[1],
        json!({"type":"thought","summary":[{"type":"text","text":"Inspect."}]})
    );
    assert_eq!(
        input[2],
        json!({"type":"thought","signature":"skip_thought_signature_validator"})
    );
    assert_eq!(input[3]["id"], "first");
    assert_eq!(input[4]["id"], "second");
    assert_eq!(input[5]["call_id"], "first");
}

#[tokio::test]
async fn pinned_models_clamp_thinking_to_their_wire_levels() {
    let cases = [
        ("gemini-4-hydrogen", None, "low"),
        ("gemini-4-neon", Some("max"), "xhigh"),
        ("gemini-4-carbon", Some("xhigh"), "high"),
        ("gemini-3.5-flash-lite", Some("off"), "minimal"),
    ];
    let reply = frames(vec![complete("completed")]);
    let (endpoint, server) = serve(vec![(200, reply); cases.len()]);
    for (id, selected, _) in cases {
        let client = Google::new(&endpoint, FIXTURE_CREDENTIAL)
            .unwrap()
            .with_interactions(false)
            .unwrap()
            .with_thinking(selected);
        let mut request = request();
        request.model = id.into();
        client
            .stream(request)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
    }
    for (request, (_, _, level)) in server.join().unwrap().iter().zip(cases) {
        assert_eq!(request.body["generation_config"]["thinking_level"], level);
        assert_eq!(
            request.body["generation_config"]["thinking_summaries"],
            "auto"
        );
    }
}

#[tokio::test]
async fn api_key_route_discards_foreign_signatures_and_incomplete_calls() {
    let response = frames(vec![
        start(
            0,
            json!({"type":"function_call","id":"incomplete","name":"read","arguments":{}}),
        ),
        stop(0),
        complete("incomplete"),
    ]);
    let (endpoint, server) = serve(vec![(200, response)]);
    let model = Google::new(&endpoint, FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(false)
        .unwrap();
    let mut request = request();
    request.messages.push(Message::Assistant {
        content: String::new(),
        calls: vec![pi_rs_core::ToolCall {
            id: "old".into(),
            name: "read".into(),
            arguments: "{}".into(),
        }],
        replay: Some(Box::new(pi_rs_core::ProviderReplay {
            identity: pi_rs_core::ResolvedModelIdentity {
                provider: "other-route".into(),
                model: request.model.clone(),
            },
            blocks: vec![
                json!({"type":"pi-rs:google-interactions-origin"}),
                json!({"type":"thought","signature":"foreign"}),
            ],
        })),
    });
    request.messages.push(Message::Tool {
        call_id: "old".into(),
        content: "ok".into(),
        is_error: false,
        is_structured: None,
    });
    let events: Vec<_> = model
        .stream(request)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(
        matches!(&events[events.len() - 2], ModelEvent::Metadata(meta) if meta.finish_reason.as_deref() == Some("length") && meta.replay.is_none())
    );
    assert!(
        matches!(events.last(), Some(ModelEvent::Complete { calls, usage: None }) if calls.is_empty())
    );
    let sent = server.join().unwrap();
    let request = &sent[0];
    assert_eq!(request.line.trim(), "POST /v1beta/interactions HTTP/1.1");
    assert!(
        request
            .header("x-goog-api-key")
            .is_some_and(|value| value == FIXTURE_CREDENTIAL)
    );
    assert!(request.header("authorization").is_none());
    assert_eq!(
        request.body["input"][1],
        json!({"type":"thought","signature":"skip_thought_signature_validator"})
    );
    assert_eq!(request.body["input"][3]["call_id"], "old");
    assert_eq!(
        request.body["generation_config"],
        json!({"max_output_tokens":321,"thinking_level":"low","thinking_summaries":"auto"})
    );
}

#[tokio::test]
async fn interrupted_stream_and_provider_errors_cannot_complete_a_turn() {
    let lost = frames(vec![
        start(
            0,
            json!({"type":"function_call","id":"ready","name":"read","arguments":{}}),
        ),
        stop(0),
    ]) + "event: done\ndata: [DONE]\n\n";
    let invalid_args = frames(vec![
        start(
            0,
            json!({"type":"function_call","id":"broken","name":"read","arguments":{}}),
        ),
        delta(0, json!({"type":"arguments_delta","arguments":"{"})),
        stop(0),
        complete("requires_action"),
    ]);
    let remote_error = frames(vec![
        json!({"event_type":"error","error":{"code":"gateway_timeout","message":FIXTURE_CREDENTIAL}}),
    ]);
    let http_error = json!({"error":{"message":FIXTURE_CREDENTIAL}}).to_string();
    let (endpoint, server) = serve(vec![
        (200, lost),
        (200, invalid_args),
        (200, remote_error),
        (401, http_error),
    ]);
    let model = Google::new(&endpoint, FIXTURE_CREDENTIAL)
        .unwrap()
        .with_interactions(false)
        .unwrap();
    for expected_retryable in [true, false, true, false] {
        let error = match model.stream(request()).await {
            Ok(stream) => stream
                .try_for_each(|event| async move {
                    assert!(!matches!(event, ModelEvent::Complete { .. }));
                    Ok(())
                })
                .await
                .unwrap_err(),
            Err(error) => error,
        };
        assert_eq!(
            matches!(error, Error::RetryableModel(_)),
            expected_retryable
        );
        assert!(!error.to_string().contains(FIXTURE_CREDENTIAL));
    }
    server.join().unwrap();
}
