#![cfg(feature = "text-cli")]

use std::{
    io::{BufRead, BufReader, Cursor, Read, Write},
    net::TcpListener,
    process::{Command, Output, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use base64::Engine;
use serde_json::{Value, json};

#[test]
fn rpc_reports_persisted_model_retry_window() {
    use durable_store::{Check, Expected, Mutation, Store};

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("retry-wire.sqlite");
    let endpoint = "http://127.0.0.1:1/v1/responses";
    let rpc = |args: &[&str]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .args([
                "--db",
                db.to_str().unwrap(),
                "--endpoint",
                endpoint,
                "--rpc",
            ])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(
            child.stdin.take().unwrap(),
            r#"{{"type":"get_state","id":"state"}}"#
        )
        .unwrap();
        frames(child.wait_with_output().unwrap())
    };
    let initial = rpc(&["--model", "fixture"]);
    let id = initial[0]["data"]["sessionId"].as_str().unwrap();
    assert!(initial[0]["data"].get("durableModelRetry").is_none());

    // Synthesize only the persisted wait state; this test exercises the RPC
    // representation, not the model failure or retry execution path.
    let from = 4_102_444_798_000_u64;
    let at = 4_102_444_800_000_u64;
    let key = format!("runtime/conversation/{id}").into_bytes();
    let store = Store::open(&db).unwrap();
    let entry = store.get(&key).unwrap().unwrap();
    let mut state: Value = serde_json::from_slice(&entry.value).unwrap();
    state["phase"] = json!({"RetryWait": {"turns": 0}});
    state["retry_state"] = json!({
        "retries_scheduled": 1,
        "deadline_ms": at,
        "started_at_ms": from,
    });
    store
        .commit(
            &[Check {
                key: key.clone(),
                expected: Expected::Version(entry.version),
            }],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&state).unwrap(),
            }],
        )
        .unwrap();
    drop(store);

    let reopened = rpc(&["--conversation", id]);
    assert_eq!(reopened[0]["id"], "state");
    assert_eq!(reopened[0]["success"], true);
    assert_eq!(
        reopened[0]["data"]["durableModelRetry"],
        json!({"from": from, "at": at, "attempt": 1, "maxAttempts": 3})
    );
}

#[test]
fn persists_text_conversation_and_rejects_a_changed_provider_route() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (finish_first_tx, finish_first_rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        let mut bodies = Vec::new();
        for (index, answer) in [
            "first answer",
            "second answer",
            "third answer",
            "partial before abort",
            "first attempt only",
            "replacement answer",
            "saved before failure",
            "queue base answer",
            "follow-up answer",
            "queued partial before failure",
            "retained after failure",
            "new prompt answer",
            "transient rate limit",
            "image prompt answer",
            "idle queue start answer",
            "staged image answer",
            "partial before kill",
            "reopened live answer",
        ]
        .into_iter()
        .enumerate()
        {
            let (mut socket, body) = read_fixture_request(&listener, Duration::from_secs(15));
            bodies.push(body);
            if index == 12 {
                let rate_limit = r#"{"error":{"code":"rate_limit_exceeded"}}"#;
                write!(socket, "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rate_limit}", rate_limit.len()).unwrap();
                continue;
            }
            let delta = serde_json::json!({
                "type": "response.output_text.delta", "output_index": 0, "delta": answer
            });
            let completed = serde_json::json!({
                "type": "response.completed",
                "response": {
                    "status": "completed",
                    "output": [{
                        "type": "message", "role": "assistant",
                        "content": [{"type": "output_text", "text": answer}]
                    }],
                    "usage": {"input_tokens": 1, "output_tokens": 1}
                }
            });
            let partial = format!("data: {delta}\n\n");
            let final_frame = match index {
                4 => serde_json::json!({"type":"error","status":503}),
                6 | 9 => serde_json::json!({"type":"error","status":400}),
                _ => completed,
            };
            let final_event = format!("data: {final_frame}\n\n");
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{partial}",
                partial.len() + final_event.len(),
            ).unwrap();
            if matches!(index, 0 | 2 | 3 | 4 | 7 | 16 | 17) {
                socket.flush().unwrap();
                finish_first_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }
            let result = socket.write_all(final_event.as_bytes());
            if !matches!(index, 3 | 16) {
                result.unwrap();
            }
        }
        bodies
    });

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let command = |url: &str, args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("OPENAI_API_KEY", "fixture-key")
            .arg("--db")
            .arg(&db)
            .args(["--endpoint", url])
            .args(args);
        command
    };
    let mut first_run = command(&endpoint, &["--model", "fixture", "first request"])
        .arg("--json")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(first_run.stdout.take().unwrap());
    let mut first_frames = Vec::new();
    let mut saw_progress = false;
    loop {
        let mut line = String::new();
        if stdout.read_line(&mut line).unwrap() == 0 {
            break;
        }
        let frame: Value = serde_json::from_str(&line).unwrap();
        if frame["type"] == "progress" && !saw_progress {
            assert_eq!(frame["text"], "first answer");
            saw_progress = true;
            finish_first_tx.send(()).unwrap();
        }
        first_frames.push(frame);
    }
    let output = first_run.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(saw_progress);
    let id = first_frames[0]["id"].as_str().unwrap();
    assert_eq!(first_frames.last().unwrap()["text"], "first answer");
    let wrong_route = command(
        "http://127.0.0.1:1/v1/responses",
        &["--conversation", id, "wrong route"],
    )
    .arg("--json")
    .output()
    .unwrap();
    assert!(!wrong_route.status.success());
    assert!(String::from_utf8_lossy(&wrong_route.stderr).contains("different provider route"));
    let second = frames(
        command(&endpoint, &["--conversation", id, "second request"])
            .arg("--json")
            .output()
            .unwrap(),
    );
    assert_eq!(second[0]["id"], id);
    assert_eq!(second.last().unwrap()["text"], "second answer");

    let mut rpc = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = rpc.stdin.take().unwrap();
    writeln!(stdin, r#"{{"type":"get_state","id":"status"}}"#).unwrap();
    writeln!(stdin, r#"{{"type":"get_messages","id":"history"}}"#).unwrap();
    writeln!(stdin, r#"{{"type":"get_last_assistant_text","id":"last"}}"#).unwrap();
    writeln!(
        stdin,
        r#"{{"type":"prompt","id":"run","message":"third request"}}"#
    )
    .unwrap();
    writeln!(stdin, r#"{{"type":"get_messages","id":"history-race"}}"#).unwrap();
    let mut pending_stdin = Some(stdin);
    let stdout = BufReader::new(rpc.stdout.take().unwrap());
    let mut saw_rpc_progress = false;
    let mut copied_rpc_progress = false;
    let rpc_frames: Vec<Value> = stdout
        .lines()
        .map(|line| {
            let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
            if frame["type"] == "message_start"
                && frame["message"]["role"] == "user"
                && let Some(stdin) = pending_stdin.as_mut()
            {
                writeln!(
                    stdin,
                    r#"{{"type":"get_messages","id":"history-after-input"}}"#
                )
                .unwrap();
            }
            if frame["assistantMessageEvent"]["type"] == "text_delta" && !saw_rpc_progress {
                assert_eq!(frame["assistantMessageEvent"]["delta"], "third answer");
                saw_rpc_progress = true;
                writeln!(
                    pending_stdin.as_mut().unwrap(),
                    r#"{{"type":"get_last_assistant_text","id":"copy-live"}}"#
                )
                .unwrap();
            }
            if frame["id"] == "copy-live" {
                assert_eq!(frame["success"], true);
                assert_eq!(frame["data"]["text"], "third answer");
                copied_rpc_progress = true;
                finish_first_tx.send(()).unwrap();
                drop(pending_stdin.take());
            }
            frame
        })
        .collect();
    let output = rpc.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(saw_rpc_progress);
    assert!(copied_rpc_progress);
    assert!(rpc_frames.iter().any(|frame| {
        frame["type"] == "message_end"
            && frame["message"]["role"] == "assistant"
            && frame["durableCommitted"] == true
            && frame["durableAnswerId"]
                .as_str()
                .and_then(|id| uuid::Uuid::parse_str(id).ok())
                .is_some()
            && frame["durableAssistantEventSequence"]
                .as_u64()
                .is_some_and(|seq| {
                    seq > rpc_frames[1]["data"]["durableAssistantEventWatermark"]
                        .as_u64()
                        .unwrap()
                })
    }));
    assert_eq!(rpc_frames[0]["id"], "status");
    assert_eq!(rpc_frames[0]["data"]["sessionId"], id);
    assert_eq!(rpc_frames[0]["data"]["durableAbortRestore"], 1);
    assert_eq!(rpc_frames[1]["id"], "history");
    assert_eq!(
        rpc_frames[1]["data"]["messages"].as_array().unwrap().len(),
        4
    );
    assert_eq!(rpc_frames[2]["id"], "last");
    assert_eq!(rpc_frames[2]["success"], true);
    assert_eq!(rpc_frames[2]["data"]["text"], "second answer");
    assert_eq!(rpc_frames[3]["id"], "run");
    assert_eq!(rpc_frames[3]["success"], true);
    assert_eq!(rpc_frames[3]["data"]["disposition"], "started");
    let user_start = rpc_frames
        .iter()
        .find(|frame| frame["type"] == "message_start" && frame["message"]["role"] == "user")
        .unwrap();
    let later_history = rpc_frames
        .iter()
        .find(|frame| frame["id"] == "history-after-input")
        .unwrap();
    let sequence = user_start["durableUserEventSequence"].as_u64().unwrap();
    let race_history = rpc_frames
        .iter()
        .find(|frame| frame["id"] == "history-race")
        .unwrap();
    if race_history["data"]["messages"]
        .as_array()
        .unwrap()
        .contains(&user_start["message"])
    {
        assert!(
            race_history["data"]["durableUserEventWatermark"]
                .as_u64()
                .unwrap()
                >= sequence
                || race_history["data"]["durablePendingVisibleInputIds"]
                    .as_array()
                    .unwrap()
                    .contains(&user_start["durableSubmissionId"])
        );
    }
    assert!(
        sequence
            > rpc_frames[1]["data"]["durableUserEventWatermark"]
                .as_u64()
                .unwrap()
    );
    assert!(
        sequence
            <= later_history["data"]["durableUserEventWatermark"]
                .as_u64()
                .unwrap()
    );
    assert!(
        later_history["data"]["messages"]
            .as_array()
            .unwrap()
            .contains(&user_start["message"])
    );
    let end = rpc_frames.last().unwrap();
    assert_eq!(end["type"], "agent_end");
    assert_eq!(end["success"], true);
    assert_eq!(end["messages"][1]["content"][0]["text"], "third answer");

    let mut rpc = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = rpc.stdin.take().unwrap();
    writeln!(
        stdin,
        r#"{{"type":"prompt","id":"cancel-test","message":"cancel this request"}}"#
    )
    .unwrap();
    let mut png = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let image_data = base64::engine::general_purpose::STANDARD.encode(png.into_inner());
    let queued_image = json!({"type":"image", "mimeType":"image/png", "data":image_data});
    let stdout = BufReader::new(rpc.stdout.take().unwrap());
    let mut sent_abort = false;
    let mut ended = false;
    let mut acknowledged = false;
    for line in stdout.lines() {
        let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
        if frame["type"] == "message_end" && frame["message"]["role"] == "assistant" {
            assert_eq!(frame["durableCommitted"], false);
            assert!(frame["durableAssistantEventSequence"].as_u64().is_some());
        }
        if frame["assistantMessageEvent"]["type"] == "text_delta" && !sent_abort {
            assert_eq!(
                frame["assistantMessageEvent"]["delta"],
                "partial before abort"
            );
            sent_abort = true;
            writeln!(
                stdin,
                "{}",
                json!({"type":"follow_up","id":"held","message":"held input","images":[queued_image]})
            )
            .unwrap();
        } else if frame["id"] == "held" {
            assert_eq!(frame["data"]["disposition"], "queued");
            writeln!(
                stdin,
                r#"{{"type":"abort","id":"cancel","restoreQueue":true}}"#
            )
            .unwrap();
            writeln!(stdin, r#"{{"type":"get_state","id":"after-cancel"}}"#).unwrap();
        } else if frame["id"] == "cancel" {
            assert!(ended, "abort must respond after the active turn ends");
            assert_eq!(frame["success"], true);
            assert_eq!(frame["data"]["followUp"], json!(["held input"]));
            assert_eq!(frame["data"]["inputs"][0]["inputMode"], "followUp");
            assert_eq!(frame["data"]["inputs"][0]["content"][1], queued_image);
            acknowledged = true;
        } else if frame["id"] == "after-cancel" {
            assert!(acknowledged);
            assert_eq!(frame["data"]["pendingMessageCount"], 0);
            finish_first_tx.send(()).unwrap();
            writeln!(
                stdin,
                r#"{{"type":"get_last_assistant_text","id":"after-abort"}}"#
            )
            .unwrap();
        } else if frame["id"] == "after-abort" {
            assert_eq!(frame["data"]["text"], "partial before abort");
            break;
        } else if frame["type"] == "agent_end" {
            assert_eq!(frame["success"], false);
            ended = true;
        }
    }
    drop(stdin);
    let output = rpc.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(sent_abort && ended && acknowledged);

    let mut rpc = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = rpc.stdin.take().unwrap();
    writeln!(
        stdin,
        r#"{{"type":"prompt","message":"retry this request"}}"#
    )
    .unwrap();
    let stdout = BufReader::new(rpc.stdout.take().unwrap());
    let mut reason_and_text = Vec::new();
    let mut saw_completion = false;
    let mut observed = String::new();
    for line in stdout.lines() {
        let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
        if frame["type"] == "message_start" && frame["message"]["role"] == "assistant" {
            observed.clear();
        }
        let event = &frame["assistantMessageEvent"];
        if event["type"] == "text_delta" {
            let delta = event["delta"].as_str().unwrap();
            if delta == "first attempt only" {
                finish_first_tx.send(()).unwrap();
            }
            observed.push_str(delta);
        }
        if frame["type"] == "message_end" && frame["message"]["role"] == "assistant" {
            assert_eq!(frame["message"]["content"][0]["text"], observed);
            reason_and_text.push((
                frame["message"]["stopReason"].as_str().unwrap().to_owned(),
                observed.clone(),
            ));
        }
        if frame["id"] == "after-failure" {
            assert_eq!(frame["data"]["text"], "saved before failure");
            break;
        }
        if frame["type"] == "agent_end" {
            if saw_completion {
                assert_eq!(frame["success"], false);
                writeln!(
                    stdin,
                    r#"{{"type":"get_last_assistant_text","id":"after-failure"}}"#
                )
                .unwrap();
                continue;
            }
            assert_eq!(frame["success"], true);
            saw_completion = true;
            writeln!(
                stdin,
                r#"{{"type":"prompt","message":"fail this request"}}"#
            )
            .unwrap();
        }
    }
    drop(stdin);
    let output = rpc.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        reason_and_text,
        [
            ("error".into(), "first attempt only".into()),
            ("stop".into(), "replacement answer".into()),
            ("error".into(), "saved before failure".into()),
        ]
    );

    let mut rpc = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = rpc.stdin.take().unwrap();
    writeln!(stdin, r#"{{"type":"prompt","message":"queue base"}}"#).unwrap();
    let mut png = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let image_data = base64::engine::general_purpose::STANDARD.encode(png.into_inner());
    let image = json!({"type":"image", "mimeType":"image/png", "data":image_data});
    let mut ends = Vec::new();
    let mut sent = false;
    let mut released = false;
    for line in BufReader::new(rpc.stdout.take().unwrap()).lines() {
        let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
        if !sent && frame["assistantMessageEvent"]["delta"] == "queue base answer" {
            writeln!(
                stdin,
                r#"{{"type":"prompt","id":"original-follow","message":"discard follow-up","streamingBehavior":"followUp"}}"#
            )
            .unwrap();
            writeln!(
                stdin,
                "{}",
                json!({"type":"steer","id":"steer","message":"discard steer","images":[image]})
            )
            .unwrap();
            for request in [
                r#"{"type":"get_state","id":"pending"}"#,
                r#"{"type":"clear_queue","id":"clear","includeContent":true}"#,
                r#"{"type":"set_follow_up_mode","id":"mode","mode":"all"}"#,
                r#"{"type":"get_state","id":"modes"}"#,
                r#"{"type":"set_follow_up_mode","mode":"one-at-a-time"}"#,
            ] {
                writeln!(stdin, "{request}").unwrap();
            }
            writeln!(
                stdin,
                "{}",
                json!({
                    "type":"follow_up", "message":"deliver after base", "images":[image],
                })
            )
            .unwrap();
            writeln!(
                stdin,
                r#"{{"type":"follow_up","message":"fail between polls"}}"#
            )
            .unwrap();
            writeln!(
                stdin,
                r#"{{"type":"follow_up","id":"after","message":"resume retained input"}}"#
            )
            .unwrap();
            sent = true;
        }
        match frame["id"].as_str() {
            Some("steer" | "original-follow") => {
                assert_eq!(frame["data"]["disposition"], "queued");
            }
            Some("pending") => assert_eq!(frame["data"]["pendingMessageCount"], 2),
            Some("clear") => {
                let inputs = frame["data"]["inputs"].as_array().unwrap();
                assert_eq!(inputs.len(), 2);
                assert_eq!(inputs[0]["inputMode"], "followUp");
                assert_eq!(inputs[1]["inputMode"], "steer");
                assert_eq!(inputs[1]["content"][1], image);
                assert_eq!(
                    frame["data"]["steering"],
                    serde_json::json!(["discard steer"])
                );
                assert_eq!(
                    frame["data"]["followUp"],
                    serde_json::json!(["discard follow-up"])
                );
            }
            Some("mode") => assert_eq!(frame["success"], true),
            Some("modes") => {
                assert_eq!(frame["data"]["followUpMode"], "all");
                assert_eq!(frame["data"]["pendingMessageCount"], 0);
            }
            Some("resume") => assert_eq!(frame["data"]["disposition"], "started"),
            Some("after") => {
                assert_eq!(frame["data"]["disposition"], "queued");
                finish_first_tx.send(()).unwrap();
                released = true;
            }
            _ => {}
        }
        if frame["type"] == "agent_end" {
            assert_eq!(frame["success"], ends.len() != 2);
            if ends.len() == 1 {
                assert_eq!(frame["messages"][0]["content"][1], image);
            }
            if ends.len() == 2 {
                assert_eq!(
                    frame["messages"][0]["content"][0]["text"],
                    "fail between polls"
                );
                writeln!(
                    stdin,
                    r#"{{"type":"steer","id":"stage-after-failure","message":"held steering for retained queue"}}"#
                )
                .unwrap();
                writeln!(
                    stdin,
                    r#"{{"type":"prompt","id":"resume","message":"new prompt resumes queue"}}"#
                )
                .unwrap();
            }
            let answer = frame["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["role"] == "assistant")
                .expect("the run must report its assistant answer");
            ends.push(answer["content"][0]["text"].as_str().unwrap().to_owned());
            if ends.len() == 5 {
                writeln!(
                    stdin,
                    r#"{{"type":"get_last_assistant_text","id":"after-success"}}"#
                )
                .unwrap();
            }
        }
        if frame["id"] == "after-success" {
            assert_eq!(frame["data"]["text"], "new prompt answer");
            break;
        }
    }
    drop(stdin);
    let status = rpc.wait_with_output().unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(sent && released);
    assert_eq!(
        ends,
        [
            "queue base answer",
            "follow-up answer",
            "queued partial before failure",
            "retained after failure",
            "new prompt answer",
        ]
    );

    let mut rpc = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = rpc.stdin.take().unwrap();
    writeln!(stdin, "{}", json!({"type":"get_messages","id":"reopen"})).unwrap();
    writeln!(
        stdin,
        "{}",
        json!({
            "type":"prompt","id":"image-prompt","message":"inspect PNG","images":[image]
        })
    )
    .unwrap();
    drop(stdin);
    let image_frames = frames(rpc.wait_with_output().unwrap());
    let saved = image_frames[0]["data"]["messages"].as_array().unwrap();
    assert!(saved.iter().any(|entry| {
        entry["content"][0]["text"] == "deliver after base" && entry["content"][1] == image
    }));
    assert_eq!(image_frames[1]["data"]["disposition"], "started");
    let retry_events: Vec<_> = image_frames
        .iter()
        .filter(|frame| frame["type"] == "durable_model_retry")
        .collect();
    assert_eq!(retry_events.len(), 2);
    let from = retry_events[0]["window"]["from"].as_u64().unwrap();
    let at = retry_events[0]["window"]["at"].as_u64().unwrap();
    assert!(at > from);
    assert_eq!(retry_events[0]["window"]["attempt"], 1);
    assert_eq!(retry_events[0]["window"]["maxAttempts"], 3);
    assert!(retry_events[1]["window"].is_null());
    let end = image_frames.last().unwrap();
    assert_eq!(end["messages"][0]["content"][1], image);
    assert_eq!(
        end["messages"][1]["content"][0]["text"],
        "image prompt answer"
    );

    let rpc_batch = |requests: &[Value]| {
        let mut process = command(&endpoint, &["--conversation", id, "--rpc"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = process.stdin.take().unwrap();
        for request in requests {
            writeln!(stdin, "{request}").unwrap();
        }
        drop(stdin);
        frames(process.wait_with_output().unwrap())
    };
    let metadata_validation = rpc_batch(&[
        json!({"type":"steer", "message":"invalid", "durableInputEntry":{"kind":""}, "id":"invalid-entry"}),
        json!({"type":"get_state", "id":"after-invalid-entry"}),
    ]);
    assert_eq!(metadata_validation[0]["success"], false);
    assert_eq!(metadata_validation[1]["data"]["pendingMessageCount"], 0);
    let cleared_metadata = rpc_batch(&[
        json!({"type":"steer", "message":"remove metadata", "durableInputEntry":{"kind":"app.remove", "data":null}}),
        json!({"type":"clear_queue", "includeContent":true}),
    ]);
    assert_eq!(
        cleared_metadata[1]["data"]["inputs"][0]["durableInputEntry"],
        json!({"kind":"app.remove", "data":null})
    );

    let staged = rpc_batch(&[
        json!({"type":"steer", "message":"idle steer", "id":"steer"}),
        json!({"type":"follow_up", "message":"withdraw idle", "id":"withdraw"}),
        json!({"type":"clear_queue", "id":"clear"}),
        json!({"type":"steer", "message":"steer before first model", "durableInputEntry":{"kind":"pi.compaction", "data":null}, "id":"kept-steer"}),
        json!({"type":"follow_up", "message":"idle image", "images":[image], "durableInputEntry":{"kind":"pi.harness.input", "data":{"author":"ann"}}, "id":"image"}),
        json!({"type":"get_state", "id":"state"}),
    ]);
    assert_eq!(staged.len(), 6, "staging must not emit model events");
    assert_eq!(staged[0]["data"]["disposition"], "queued");
    assert_eq!(staged[1]["data"]["disposition"], "queued");
    assert_eq!(
        staged[2]["data"],
        json!({"steering":["idle steer"], "followUp":["withdraw idle"]})
    );
    assert_eq!(staged[3]["data"]["disposition"], "queued");
    assert_eq!(staged[4]["data"]["disposition"], "queued");
    assert_eq!(staged[5]["data"]["isStreaming"], false);
    assert_eq!(staged[5]["data"]["pendingMessageCount"], 2);

    let plain_abort = rpc_batch(&[json!({"type":"abort","id":"plain-abort"})]);
    assert_eq!(plain_abort.len(), 1);
    assert_eq!(plain_abort[0]["id"], "plain-abort");
    assert_eq!(plain_abort[0]["success"], true);
    assert!(plain_abort[0].get("data").is_none());
    let reopened = rpc_batch(&[json!({"type":"get_state"})]);
    assert_eq!(reopened.len(), 1, "reopen must not emit model events");
    assert_eq!(reopened[0]["data"]["pendingMessageCount"], 2);
    assert_eq!(reopened[0]["data"]["isStreaming"], false);
    assert_eq!(reopened[0]["data"]["durablePendingInputs"], 1);
    assert!(!reopened[0].to_string().contains("idle image"));
    let previews = rpc_batch(&[
        json!({"type":"durable_get_pending_inputs"}),
        json!({"type":"durable_get_pending_inputs"}),
    ]);
    assert_eq!(previews.len(), 2);
    let expected = json!({"sessionId":id, "total":2, "inputs":[
        {"inputMode":"steer", "text":"steer before first model", "imageCount":0},
        {"inputMode":"followUp", "text":"idle image", "imageCount":1}
    ]});
    assert_eq!(previews[0]["data"], expected);
    assert_eq!(previews[1]["data"], expected);

    let released = rpc_batch(&[json!({"type":"prompt", "message":"start idle queue"})]);
    assert_eq!(released[0]["data"]["disposition"], "started");
    let users: Vec<_> = released
        .iter()
        .filter_map(|frame| {
            let message = &frame["message"];
            (frame["type"] == "message_end" && message["role"] == "user")
                .then_some(&message["content"])
        })
        .collect();
    assert_eq!(users.len(), 3);
    assert_eq!(users[0][0]["text"], "start idle queue");
    assert_eq!(users[1][0]["text"], "steer before first model");
    assert_eq!(users[2][0]["text"], "idle image");
    assert_eq!(users[2][1], image);
    for expected in [
        json!({"kind":"pi.compaction", "data":null}),
        json!({"kind":"pi.harness.input", "data":{"author":"ann"}}),
    ] {
        assert!(released.iter().any(|frame| frame["type"] == "message_end"
            && frame["message"]["durableInputEntry"] == expected));
    }
    let history = rpc_batch(&[json!({"type":"get_entries"}), json!({"type":"get_tree"})]);
    let entries = history[0]["data"]["entries"].as_array().unwrap();
    for expected in [
        json!({"kind":"pi.compaction", "data":null}),
        json!({"kind":"pi.harness.input", "data":{"author":"ann"}}),
    ] {
        assert!(entries.iter().any(|entry| entry["type"] == "message"
            && entry["message"]["role"] == "user"
            && entry["durableInputEntry"] == expected));
        assert!(
            history[1]["data"]["tree"]
                .to_string()
                .contains(expected["kind"].as_str().unwrap())
        );
    }

    let mut many = vec![json!({"type":"follow_up","message":"saved follow-up"})];
    for i in 0..9 {
        many.push(json!({"type":"steer", "message":format!("{i}{}", "界".repeat(300))}));
    }
    many.extend([
        json!({"type":"durable_get_pending_inputs"}),
        json!({"type":"clear_queue"}),
        json!({"type":"durable_get_pending_inputs"}),
    ]);
    let frames = rpc_batch(&many);
    let preview = &frames[10]["data"];
    assert_eq!(preview["total"], 10);
    assert_eq!(preview["inputs"].as_array().unwrap().len(), 8);
    assert_eq!(
        preview["inputs"][0]["text"],
        format!("0{}…", "界".repeat(255))
    );
    assert_eq!(frames[11]["data"]["steering"].as_array().unwrap().len(), 9);
    assert_eq!(frames[11]["data"]["followUp"], json!(["saved follow-up"]));
    assert_eq!(
        frames[12]["data"],
        json!({"sessionId":id, "total":0, "inputs":[]})
    );

    let staged_restart =
        rpc_batch(&[json!({"type":"steer", "message":"steering for reopened prompt"})]);
    assert_eq!(staged_restart.len(), 1);
    assert_eq!(staged_restart[0]["data"]["disposition"], "queued");

    let mut interrupted = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = interrupted.stdin.take().unwrap();
    writeln!(
        stdin,
        "{}",
        json!({"type":"prompt","message":"interrupted prompt owner"})
    )
    .unwrap();
    let partial = BufReader::new(interrupted.stdout.take().unwrap())
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
        .any(|frame| frame["assistantMessageEvent"]["delta"] == "partial before kill");
    assert!(
        partial,
        "the original run must publish a live partial before being killed"
    );
    interrupted.kill().unwrap();
    assert!(!interrupted.wait().unwrap().success());
    drop(stdin);
    finish_first_tx.send(()).unwrap();

    let mut resumed = command(&endpoint, &["--conversation", id, "--rpc"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut resumed_inputs = Vec::new();
    let mut live = false;
    let mut finished = None;
    for line in BufReader::new(resumed.stdout.take().unwrap()).lines() {
        let event: Value = serde_json::from_str(&line.unwrap()).unwrap();
        if event["type"] == "message_start" && event["message"]["role"] == "user" {
            resumed_inputs.push(
                event["message"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        if event["assistantMessageEvent"]["delta"] == "reopened live answer" {
            assert!(!live);
            live = true;
            finish_first_tx.send(()).unwrap();
        }
        if event["type"] == "agent_end" {
            finished = Some(event);
        }
    }
    let resumed = resumed.wait_with_output().unwrap();
    assert!(
        resumed.status.success(),
        "{}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    assert_eq!(
        resumed_inputs,
        ["interrupted prompt owner", "steering for reopened prompt"]
    );
    assert!(
        live,
        "the resumed prompt must own and publish its live generation"
    );
    assert_eq!(finished.unwrap()["success"], true);

    let bodies = worker.join().unwrap();
    assert_eq!(bodies[0]["model"], "fixture");
    let input = bodies[1]["input"].to_string();
    assert!(input.contains("first request"));
    assert!(input.contains("first answer"));
    assert!(input.contains("second request"));
    assert!(!input.contains("wrong route"));
    let third = bodies[2]["input"].to_string();
    assert!(third.contains("second answer"));
    assert!(third.contains("third request"));
    let follow_up = bodies[8]["input"].to_string();
    assert!(follow_up.contains("deliver after base"));
    assert!(!follow_up.contains("discard steer"));
    assert!(!follow_up.contains("discard follow-up"));
    assert!(
        bodies[10]["input"]
            .to_string()
            .contains("resume retained input")
    );
    assert!(
        bodies[11]["input"]
            .to_string()
            .contains("new prompt resumes queue")
    );
    assert!(
        bodies[10]["input"]
            .to_string()
            .contains("held steering for retained queue")
    );
    let image_url = format!("data:image/png;base64,{image_data}");
    for index in [8, 12, 13] {
        let wire = bodies[index]["input"].as_array().unwrap();
        assert!(wire.iter().any(|message| {
            message["content"][1]["type"] == "input_image"
                && message["content"][1]["image_url"] == image_url
        }));
    }
    assert_eq!(bodies[12]["model"], "fixture");
    let started = bodies[14]["input"].to_string();
    assert!(started.contains("start idle queue"));
    assert!(started.contains("steer before first model"));
    assert!(!started.contains("idle image"));
    let follow_up = bodies[15]["input"].to_string();
    assert!(follow_up.contains("idle image"));
    assert!(!follow_up.contains("withdraw idle"));
    for input in [&started, &follow_up] {
        assert!(!input.contains("pi.compaction"));
        assert!(!input.contains("pi.harness.input"));
        assert!(!input.contains(r#""author":"ann""#));
    }
}

#[test]
fn coding_tool_calls_are_committed_and_reopened_through_rpc() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (summary_started, wait_for_summary) = std::sync::mpsc::channel();
    let (summary_released, wait_for_release) = std::sync::mpsc::channel();
    let provider = thread::spawn(move || {
        for step in 0..4 {
            let deadline = Instant::now() + Duration::from_secs(20);
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "provider request timed out");
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("accept provider request: {error}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut length = None;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = Some(value.trim().parse().unwrap());
                }
            }
            let mut body = vec![0; length.unwrap()];
            reader.read_exact(&mut body).unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            if step == 3 {
                summary_started.send(()).unwrap();
                wait_for_release
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
                break;
            }
            let events = if step == 0 {
                let tools = request["tools"].as_array().unwrap();
                assert_eq!(tools.len(), 4);
                assert!(tools.iter().any(|tool| tool["name"] == "read"));
                let calls = [
                    ("fixture-call", "fixture.txt"),
                    ("missing-call", "missing.txt"),
                ]
                .map(|(call_id, path)| {
                    json!({
                        "type":"function_call", "call_id":call_id, "name":"read",
                        "arguments":json!({"path":path}).to_string()
                    })
                });
                let mut events = Vec::new();
                for (index, call) in calls.iter().enumerate() {
                    events.extend([
                        json!({"type":"response.output_item.added","output_index":index,"item":call}),
                        json!({"type":"response.function_call_arguments.delta","output_index":index,"delta":call["arguments"]}),
                    ]);
                }
                events.push(json!({"type":"response.completed","response":{"status":"completed","output":calls,"usage":{"input_tokens":1,"output_tokens":1}}}));
                events
            } else if step == 1 {
                assert!(request["input"].as_array().unwrap().iter().any(|item| {
                    item["type"] == "function_call_output"
                        && item["call_id"] == "fixture-call"
                        && item["output"].to_string().contains("durable-file-content")
                }));
                vec![
                    json!({"type":"response.output_text.delta","output_index":0,"delta":"File read."}),
                    json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"File read."}]}],"usage":{"input_tokens":1,"output_tokens":1}}}),
                ]
            } else {
                let input = request["input"].to_string();
                assert!(input.contains("File read."));
                assert!(input.contains("Focus on results"));
                assert!(input.contains("User: Read the fixture"));
                assert!(!input.contains("durable-file-content"));
                assert!(request["tools"].as_array().is_none_or(Vec::is_empty));
                vec![
                    json!({"type":"response.output_text.delta","output_index":0,"delta":"The fixture was read."}),
                    json!({
                        "type":"response.completed",
                        "response":{
                            "status":"completed",
                            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"The fixture was read."}]}],
                            "usage":{
                                "input_tokens":17,
                                "input_tokens_details":{"cached_tokens":5,"cache_write_tokens":2},
                                "output_tokens":3,
                                "output_tokens_details":{"reasoning_tokens":1}
                            }
                        }
                    }),
                ]
            };
            let response = events
                .into_iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect::<String>();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    std::fs::write(dir.path().join("fixture.txt"), "durable-file-content").unwrap();
    let other = tempfile::tempdir().unwrap();
    let spawn_rpc = |workspace: &std::path::Path, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .args(["--endpoint", &endpoint, "--rpc", "--db"])
            .arg(&db)
            .arg("--coding-tools")
            .arg(workspace)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let rpc = |workspace: &std::path::Path, args: &[&str], requests: &[Value]| {
        let mut process = spawn_rpc(workspace, args);
        let mut input = process.stdin.take().unwrap();
        for request in requests {
            writeln!(input, "{request}").unwrap();
        }
        drop(input);
        process.wait_with_output().unwrap()
    };
    let events = frames(rpc(
        dir.path(),
        &["--model", "gpt-5"],
        &[
            json!({"type":"get_state"}),
            json!({"type":"prompt", "message":"Read the fixture"}),
        ],
    ));
    let id = events[0]["data"]["sessionId"].as_str().unwrap();
    let start = events
        .iter()
        .position(|event| {
            event["type"] == "tool_execution_start" && event["toolCallId"] == "fixture-call"
        })
        .unwrap_or_else(|| panic!("missing tool event: {events:#?}"));
    let end = events
        .iter()
        .position(|event| {
            event["type"] == "tool_execution_end" && event["toolCallId"] == "fixture-call"
        })
        .unwrap_or_else(|| panic!("missing tool event: {events:#?}"));
    assert!(start < end);
    assert_eq!(events[start]["toolName"], "read");
    assert_eq!(events[end]["isError"], false);
    assert!(
        events[end]["result"]["content"]
            .to_string()
            .contains("durable-file-content")
    );
    let failed = events
        .iter()
        .position(|event| {
            event["type"] == "tool_execution_end" && event["toolCallId"] == "missing-call"
        })
        .expect("missing file should produce a tool result");
    assert_eq!(events[failed]["isError"], true);
    let failed_outcome: pi_rs_core::Outcome =
        serde_json::from_value(events[failed]["durableOutcome"].clone()).unwrap();
    assert!(failed_outcome.is_error());
    let tool_turns: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"] == "turn_end" && event["message"]["stopReason"] == "toolUse"
        })
        .collect();
    let [(turn_index, turn)] = tool_turns.as_slice() else {
        panic!("expected exactly one completed tool-use turn: {tool_turns:#?}");
    };
    assert!(*turn_index > end.max(failed));
    let results = turn["toolResults"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    for execution_end in [end, failed] {
        let call = &events[execution_end]["toolCallId"];
        let result = results
            .iter()
            .find(|result| &result["toolCallId"] == call)
            .unwrap();
        let lifecycle: Vec<_> = events
            .iter()
            .enumerate()
            .filter(|(_, event)| {
                event["message"]["role"] == "toolResult" && &event["message"]["toolCallId"] == call
            })
            .collect();
        let [(start_index, start_event), (end_index, end_event)] = lifecycle.as_slice() else {
            panic!("expected one start and one end for {call}: {lifecycle:#?}");
        };
        assert!(
            execution_end < *start_index && *start_index < *end_index && end_index < turn_index
        );
        assert_eq!(start_event["type"], "message_start");
        assert_eq!(end_event["type"], "message_end");
        assert_eq!(&start_event["message"], result);
        assert_eq!(&end_event["message"], result);
    }
    assert!(
        results
            .iter()
            .any(|result| result["toolCallId"] == "fixture-call" && result["isError"] == false)
    );
    assert!(
        results
            .iter()
            .any(|result| result["toolCallId"] == "missing-call" && result["isError"] == true)
    );
    assert_eq!(events.last().unwrap()["type"], "agent_end");
    assert_eq!(events.last().unwrap()["success"], true);
    let reopened = frames(rpc(
        dir.path(),
        &["--conversation", id],
        &[
            json!({"type":"get_messages"}),
            json!({"type":"get_entries"}),
            json!({"type":"get_tree"}),
        ],
    ));
    assert!(
        reopened[0]["data"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["role"] == "toolResult"
                    && message["durableInvocation"] == events[start]["durableInvocation"]
                    && message["content"]
                        .to_string()
                        .contains("durable-file-content")
            })
    );
    let failed_result = reopened[0]["data"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["toolCallId"] == "missing-call")
        .expect("the failed result should also reopen");
    assert_eq!(failed_result["isError"], true);
    assert_eq!(
        failed_result["durableOutcome"],
        events[failed]["durableOutcome"]
    );
    let entries = reopened[1]["data"]["entries"].as_array().unwrap();
    let roots = reopened[2]["data"]["tree"].as_array().unwrap();
    let mut pending: Vec<_> = roots.iter().rev().collect();
    let mut tree_entries = Vec::new();
    while let Some(node) = pending.pop() {
        tree_entries.push(&node["entry"]);
        pending.extend(node["children"].as_array().unwrap().iter().rev());
    }
    for collection in [entries.iter().collect::<Vec<_>>(), tree_entries] {
        for (id, expected) in [("fixture-call", false), ("missing-call", true)] {
            let message = collection
                .iter()
                .map(|entry| &entry["message"])
                .find(|message| message["toolCallId"] == id)
                .unwrap_or_else(|| panic!("tool {id} missing from RPC history"));
            assert_eq!(
                message["isError"], expected,
                "history status for {id}: {message}"
            );
        }
    }
    let wrong_workspace = rpc(other.path(), &["--conversation", id], &[]);
    assert!(!wrong_workspace.status.success());
    assert!(String::from_utf8_lossy(&wrong_workspace.stderr).contains("coding tools workspace"));
    let first_prompt = entries
        .iter()
        .find(|entry| entry["message"]["role"] == "user")
        .unwrap();
    let navigation = frames(rpc(
        dir.path(),
        &["--conversation", id],
        &[
            json!({"type":"navigate_entry","entryId":first_prompt["id"]}),
            json!({"type":"get_entries"}),
        ],
    ));
    assert_eq!(navigation[0]["data"]["sessionId"], id);
    assert_eq!(navigation[0]["data"]["messages"], json!([]));
    assert_eq!(
        navigation[0]["data"]["editorDraft"],
        first_prompt["message"]
    );
    assert_eq!(navigation[1]["data"]["leafId"], Value::Null);
    assert_eq!(navigation[1]["data"]["entries"], json!(entries));
    let original_leaf = &reopened[1]["data"]["leafId"];
    let summarized = frames(rpc(
        dir.path(),
        &["--conversation", id],
        &[
            json!({"type":"checkout_entry","entryId":original_leaf}),
            json!({
                "type":"navigate_entry","entryId":first_prompt["id"],"summarize":true,
                "instructions":"Focus on results"
            }),
        ],
    ));
    assert_eq!(summarized[1]["success"], true, "{summarized:#?}");
    assert_eq!(summarized[1]["data"].get("sessionName"), Some(&Value::Null));
    assert_eq!(
        summarized[1]["data"]["editorDraft"],
        first_prompt["message"]
    );
    let saved = frames(rpc(
        dir.path(),
        &["--conversation", id],
        &[
            json!({"type":"get_messages"}),
            json!({"type":"get_entries"}),
            json!({"type":"get_tree"}),
        ],
    ));
    let summary = &saved[0]["data"]["messages"][0];
    assert_eq!(summary["role"], "branchSummary");
    assert_eq!(summary["fromId"], *original_leaf);
    assert_eq!(
        summary["content"][0]["text"],
        "The fixture was read.\n\n<read-files>\nfixture.txt\nmissing.txt\n</read-files>"
    );
    let nodes = saved[1]["data"]["entries"].as_array().unwrap();
    let saved_summary = nodes.last().unwrap();
    assert_eq!(saved_summary["usage"]["input"], 10);
    assert_eq!(saved_summary["usage"]["output"], 3);
    assert_eq!(saved_summary["usage"]["cacheRead"], 5);
    assert_eq!(saved_summary["usage"]["cacheWrite"], 2);
    assert_eq!(saved_summary["usage"]["reasoning"], 1);
    assert_eq!(saved_summary["usage"]["totalTokens"], 20);
    let cost = &saved_summary["usage"]["cost"];
    // The bundled gpt-5 rates per million tokens are 1.25 / 10 / 0.125 / 0.
    // Cache writes and reads are already in the 17 input tokens, and the
    // reasoning token is already in the 3 output tokens.
    for (component, expected) in [
        ("input", 12.5e-6),
        ("output", 30e-6),
        ("cacheRead", 0.625e-6),
        ("cacheWrite", 0.0),
        ("total", 43.125e-6),
    ] {
        assert!((cost[component].as_f64().unwrap() - expected).abs() < 1e-12);
    }
    assert_eq!(cost["totalFromProvider"], false);
    let tree_summary = saved[2]["data"]["tree"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| &node["entry"])
        .find(|entry| entry["id"] == saved_summary["id"])
        .unwrap();
    assert_eq!(tree_summary["usage"], saved_summary["usage"]);
    assert_eq!(
        saved_summary["details"],
        json!({"readFiles":["fixture.txt","missing.txt"],"modifiedFiles":[]})
    );
    assert!(saved_summary.get("fromHook").is_none());
    assert_eq!(saved_summary["summary"], summary["content"][0]["text"]);
    assert_eq!(nodes.last().unwrap()["type"], "branch_summary");
    assert_eq!(nodes.last().unwrap()["fromId"], *original_leaf);
    assert_eq!(nodes.last().unwrap()["parentId"], Value::Null);
    assert_eq!(nodes.len(), entries.len() + 1);
    let fork = frames(rpc(
        dir.path(),
        &["--conversation", id],
        &[json!({"type":"fork_at_entry","entryId":nodes.last().unwrap()["id"]})],
    ));
    assert_eq!(fork[0]["success"], true, "{fork:#?}");
    assert_ne!(fork[0]["data"]["sessionId"], id);
    assert_eq!(fork[0]["data"]["messages"][0], *summary);
    let child = frames(rpc(
        dir.path(),
        &[
            "--conversation",
            fork[0]["data"]["sessionId"].as_str().unwrap(),
        ],
        &[json!({"type":"get_entries"})],
    ));
    let inherited = child[0]["data"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == saved_summary["id"])
        .unwrap();
    assert_eq!(inherited["details"], saved_summary["details"]);
    assert_eq!(inherited["usage"], saved_summary["usage"]);
    assert!(inherited.get("fromHook").is_none());

    let mut cancelled = spawn_rpc(dir.path(), &["--conversation", id]);
    let mut stdin = cancelled.stdin.take().unwrap();
    writeln!(
        stdin,
        "{}",
        json!({"type":"navigate_entry","entryId":original_leaf,"summarize":true})
    )
    .unwrap();
    wait_for_summary
        .recv_timeout(Duration::from_secs(10))
        .unwrap();
    writeln!(stdin, "{}", json!({"type":"abort"})).unwrap();
    drop(stdin);
    let cancelled = frames(cancelled.wait_with_output().unwrap());
    assert_eq!(cancelled[0]["success"], false);
    assert_eq!(cancelled[1]["success"], true);
    summary_released.send(()).unwrap();
    let after_cancel = frames(rpc(
        dir.path(),
        &["--conversation", id],
        &[json!({"type":"get_entries"})],
    ));
    assert_eq!(after_cancel[0]["data"], saved[1]["data"]);
    provider.join().unwrap();
}

#[test]
fn coding_tool_events_continue_after_context_overflow_compaction() {
    for reused in [false, true] {
        exercise_tool_events_across_compaction(reused);
    }
}

fn exercise_tool_events_across_compaction(reused: bool) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let provider = thread::spawn(move || {
        for step in 0..6 {
            let deadline = Instant::now() + Duration::from_secs(25);
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            Instant::now() < deadline,
                            "provider request {step} timed out"
                        );
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("accept provider request: {error}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut length = None;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = Some(value.trim().parse().unwrap());
                }
            }
            let mut request = vec![0; length.unwrap()];
            reader.read_exact(&mut request).unwrap();
            let (status, content_type, body) = if step == if reused { 2 } else { 3 } {
                ("400 Bad Request", "application/json", json!({"error":{"code":"context_length_exceeded","message":"context too long"}}).to_string())
            } else {
                let events = if step == 0 || step == if reused { 4 } else { 2 } {
                    let id = if reused {
                        "reused"
                    } else if step == if reused { 4 } else { 2 } {
                        "after"
                    } else {
                        "before"
                    };
                    let call = json!({"type":"function_call", "call_id":id, "name":"read", "arguments":json!({"path":if step == if reused {4} else {2} {"missing.txt"} else {"fixture.txt"}}).to_string()});
                    vec![
                        json!({"type":"response.output_item.added","output_index":0,"item":call}),
                        json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":call["arguments"]}),
                        json!({"type":"response.completed","response":{"status":"completed","output":[call],"usage":{"input_tokens":1,"output_tokens":1}}}),
                    ]
                } else {
                    let answer = match step {
                        0 | 1 if reused => "second answer",
                        0 | 1 => "first answer",
                        3 if reused => "summary",
                        4 if !reused => "summary",
                        _ => "second answer",
                    };
                    vec![
                        json!({"type":"response.output_text.delta","output_index":0,"delta":answer}),
                        json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":answer}]}],"usage":{"input_tokens":1,"output_tokens":1}}}),
                    ]
                };
                (
                    "200 OK",
                    "text/event-stream",
                    events
                        .into_iter()
                        .map(|event| format!("data: {event}\n\n"))
                        .collect(),
                )
            };
            write!(socket, "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("fixture.txt"), "contents").unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
        .env("OPENAI_API_KEY", "fixture-key")
        .args([
            "--endpoint",
            &endpoint,
            "--rpc",
            "--model",
            "fixture",
            "--db",
        ])
        .arg(dir.path().join("db"))
        .arg("--coding-tools")
        .arg(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, receive) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if send
                .send(serde_json::from_str::<Value>(&line.unwrap()).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    writeln!(
        stdin,
        "{}",
        json!({"type":"prompt", "message":"read first"})
    )
    .unwrap();
    let mut events = Vec::new();
    let mut ends = 0;
    while ends < 2 {
        let event = match receive.recv_timeout(Duration::from_secs(60)) {
            Ok(event) => event,
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("RPC did not finish both turns: {error}");
            }
        };
        if event["type"] == "agent_end" {
            ends += 1;
            if ends == 1 {
                writeln!(
                    stdin,
                    "{}",
                    json!({"type":"prompt", "message":"read again"})
                )
                .unwrap();
            }
        }
        events.push(event);
    }
    writeln!(
        stdin,
        "{}",
        json!({"type":"get_messages", "id":"after-compaction"})
    )
    .unwrap();
    let history = loop {
        let event = receive
            .recv_timeout(Duration::from_secs(60))
            .expect("history after compaction");
        if event["type"] == "response" && event["id"] == "after-compaction" {
            break event;
        }
        events.push(event);
    };
    writeln!(
        stdin,
        "{}",
        json!({"type":"get_entries","id":"all-history"})
    )
    .unwrap();
    let all_history = loop {
        let event = receive
            .recv_timeout(Duration::from_secs(60))
            .expect("session entries after compaction");
        if event["type"] == "response" && event["id"] == "all-history" {
            break event;
        }
        events.push(event);
    };
    let history_errors: Vec<_> = all_history["data"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| &entry["message"])
        .filter(|message| message["role"] == "toolResult")
        .map(|message| message["isError"].as_bool().unwrap())
        .collect();
    assert_eq!(
        history_errors,
        [false, true],
        "tool history after compaction when IDs repeat={reused}"
    );
    drop(stdin);
    let status = child.wait().unwrap();
    reader.join().unwrap();
    let provider_result = provider.join();
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        pipe.read_to_string(&mut stderr).unwrap();
    }
    assert!(
        status.success() && provider_result.is_ok(),
        "status: {status}, stderr: {stderr}, events: {events:#?}"
    );
    let answer_events: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "message_end" && event["durableAnswerId"].is_string())
        .collect();
    assert_eq!(
        answer_events.len(),
        2,
        "two final answer events: {events:#?}"
    );
    assert!(
        answer_events
            .iter()
            .all(|event| event["message"]["durableMessageId"].is_string())
    );
    assert_ne!(
        answer_events[0]["message"]["durableMessageId"],
        answer_events[1]["message"]["durableMessageId"],
        "separate answers need separate occurrence IDs even when their text is equal"
    );
    let final_answer = history["data"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message["role"] == "assistant" && message["durableInvocations"].is_null())
        .unwrap();
    assert_eq!(
        final_answer["durableMessageId"],
        answer_events[1]["message"]["durableMessageId"]
    );
    let starts: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "tool_execution_start")
        .collect();
    let ends: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "tool_execution_end")
        .collect();
    assert_eq!(starts.len(), 2, "tool starts: {events:#?}");
    assert_eq!(ends.len(), 2, "tool ends: {events:#?}");
    assert_eq!(
        starts[0]["toolCallId"],
        if reused { "reused" } else { "before" }
    );
    assert_eq!(
        starts[1]["toolCallId"],
        if reused { "reused" } else { "after" }
    );
    assert_eq!(ends[0]["isError"], false);
    assert_eq!(ends[1]["isError"], true);
    assert_ne!(
        starts[0]["durableInvocation"]["operation_id"],
        starts[1]["durableInvocation"]["operation_id"]
    );
    let invocations: Vec<_> = history["data"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| {
            message["durableInvocations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .collect();
    for invocation in &invocations {
        let matching: Vec<_> = starts
            .iter()
            .filter(|start| {
                start["durableInvocation"]["operation_id"] == invocation["operation_id"]
            })
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "retained invocation must match exactly one live tool event: {history:#?}"
        );
    }
    assert!(
        invocations
            .iter()
            .any(|invocation| invocation["operation_id"]
                == starts[1]["durableInvocation"]["operation_id"]),
        "the second call must be present in history: {history:#?}"
    );
    for (start, end) in starts.iter().zip(ends) {
        assert_eq!(
            start["durableInvocation"]["operation_id"],
            end["durableInvocation"]["operation_id"]
        );
    }
}

fn frames(output: Output) -> Vec<Value> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn foreground_option_drives_a_child_and_exposes_its_live_and_final_rpc_views() {
    foreground_rpc_round_trip(false);
}

#[test]
fn foreground_option_resumes_a_waiting_child_after_process_kill() {
    foreground_rpc_round_trip(true);
}

fn foreground_rpc_round_trip(kill_during_child: bool) {
    use pi_rs_durable::{
        task::{TaskState, WaitFor},
        task_store::TaskStore,
    };
    use serde_json::json;

    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (release, released) = mpsc::channel();
    let (child_started, child_start) = mpsc::channel();
    let provider = thread::spawn(move || {
        let parent_answer = if kill_during_child { 3 } else { 2 };
        for index in 0..=parent_answer + 1 {
            let (mut socket, mut request) =
                read_fixture_request(&listener, Duration::from_secs(20));
            if kill_during_child && index == 2 {
                assert!(request["input"].to_string().contains("unrelated prompt"));
                assert_eq!(request["model"], "unrelated-fixture");
                assert!(
                    request["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|tool| tool["name"] == "subagent")
                );
                let output = json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"unrelated answer"}]});
                let complete = json!({"type":"response.completed","response":{"status":"completed","output":[output]}});
                let delta = json!({"type":"response.output_text.delta","output_index":0,"delta":"unrelated answer"});
                let body = format!("data: {delta}\n\ndata: {complete}\n\n");
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                (socket, request) = read_fixture_request(&listener, Duration::from_secs(20));
            }
            let tools = request["tools"].as_array();
            if (1..parent_answer).contains(&index) {
                assert!(tools.is_none_or(Vec::is_empty));
                assert!(request["input"].to_string().contains("delegated input"));
            } else {
                assert!(tools.unwrap().iter().any(|tool| tool["name"] == "subagent"));
            }
            let (events, output) = if index == 0 {
                let call = json!({
                    "type": "function_call", "id": "fc_delegate", "call_id": "call_delegate",
                    "name": "subagent", "arguments": "{\"task\":\"delegated input\"}"
                });
                (
                    vec![
                        json!({"type":"response.output_item.added", "output_index":0, "item":call}),
                        json!({"type":"response.function_call_arguments.delta","output_index":0,"item_id":"fc_delegate","delta":call["arguments"]}),
                    ],
                    call,
                )
            } else {
                let text = if index == parent_answer {
                    assert!(request["input"].to_string().contains("child answer"));
                    "parent answer"
                } else if index > parent_answer {
                    "resumed answer"
                } else if index == 1 && kill_during_child {
                    "interrupted child attempt"
                } else {
                    "child answer"
                };
                (
                    vec![
                        json!({"type":"response.output_text.delta", "output_index":0, "delta":text}),
                    ],
                    json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}),
                )
            };
            let partial: String = events
                .into_iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            let complete = json!({
                "type":"response.completed","response":{"status":"completed","output":[output]}
            });
            let end = format!("data: {complete}\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{partial}", partial.len() + end.len()).unwrap();
            if index == 1 {
                socket.flush().unwrap();
                child_started.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(20)).unwrap();
                if kill_during_child {
                    continue;
                }
            }
            socket.write_all(end.as_bytes()).unwrap();
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("foreground.sqlite");
    let command = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("OPENAI_API_KEY", "fixture-key")
            .arg("--db")
            .arg(&db)
            .args(["--endpoint", &endpoint])
            .args(args);
        command
    };
    let start_rpc = |args: &[&str]| {
        let mut rpc = command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = rpc.stdin.take().unwrap();
        let stdout = BufReader::new(rpc.stdout.take().unwrap());
        let (frames, receive) = mpsc::channel();
        let reader = thread::spawn(move || {
            for line in stdout.lines() {
                let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
                if frames.send(frame).is_err() {
                    break;
                }
            }
        });
        (rpc, stdin, receive, reader)
    };
    let (mut rpc, mut stdin, mut receive, mut reader) =
        start_rpc(&["--model", "fixture", "--rpc", "--foreground-subagent"]);
    let next = |rpc: &mut std::process::Child, receive: &mpsc::Receiver<Value>| {
        receive
            .recv_timeout(Duration::from_secs(25))
            .unwrap_or_else(|error| {
                let _ = rpc.kill();
                let _ = rpc.wait();
                panic!("RPC frame was not received: {error}");
            })
    };
    writeln!(stdin, "{}", json!({"type":"get_state","id":"root"})).unwrap();
    let root = next(&mut rpc, &receive)["data"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    writeln!(
        stdin,
        "{}",
        json!({"type":"prompt","message":"delegate this"})
    )
    .unwrap();
    let child = loop {
        let frame = next(&mut rpc, &receive);
        assert_ne!(frame["type"], "agent_end", "{frame}");
        if frame["type"] == "durable_foreground_subagents" {
            break frame["conversationIds"][0].clone();
        }
    };
    assert!(child.is_string());
    writeln!(
        stdin,
        "{}",
        json!({"type":"get_foreground_subagent","conversationId":child,"id":"live"})
    )
    .unwrap();
    loop {
        let frame = next(&mut rpc, &receive);
        assert_ne!(frame["type"], "agent_end", "{frame}");
        if frame["id"] == "live" {
            assert_eq!(frame["success"], true, "{frame}");
            assert_eq!(frame["data"]["conversationId"], child);
            assert!(
                frame["data"]["messages"]
                    .to_string()
                    .contains("delegated input")
            );
            break;
        }
    }
    child_start.recv_timeout(Duration::from_secs(20)).unwrap();
    if kill_during_child {
        // The handler must already be parked on the receipt, so waking the
        // task driver alone cannot re-enqueue the child's model submission.
        let store = durable_store::Store::open(&db).unwrap();
        let tasks = TaskStore::new(&store);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !tasks.list().unwrap().iter().any(|stored| {
            stored.task.kind() == Some("pi-rs.foreground-subagent")
                && matches!(
                    stored.task.state(),
                    TaskState::Waiting(WaitFor::TypedSignal(_))
                )
        }) {
            assert!(Instant::now() < deadline, "foreground task did not park");
            thread::sleep(Duration::from_millis(10));
        }
        drop(store);
        rpc.kill().unwrap();
        assert!(!rpc.wait().unwrap().success());
        drop(stdin);
        reader.join().unwrap();
        release.send(()).unwrap();
        let unrelated = command(&[
            "--model",
            "unrelated-fixture",
            "--foreground-subagent",
            "unrelated prompt",
        ])
        .output()
        .unwrap();
        assert!(
            unrelated.status.success(),
            "{}",
            String::from_utf8_lossy(&unrelated.stderr)
        );
        assert!(String::from_utf8_lossy(&unrelated.stdout).contains("unrelated answer"));
        let store = durable_store::Store::open(&db).unwrap();
        assert!(
            TaskStore::new(&store).list().unwrap().iter().any(|stored| {
                stored.task.kind() == Some("pi-rs.foreground-subagent")
                    && matches!(
                        stored.task.state(),
                        TaskState::Waiting(WaitFor::TypedSignal(_))
                    )
            }),
            "unrelated CLI session must leave the first foreground task parked"
        );
        drop(store);
        (rpc, stdin, receive, reader) = start_rpc(&["--conversation", &root, "--rpc"]);
    } else {
        release.send(()).unwrap();
    }
    loop {
        let frame = next(&mut rpc, &receive);
        if frame["type"] == "agent_end" {
            assert_eq!(frame["success"], true, "{frame}");
            assert!(frame["messages"].to_string().contains("parent answer"));
            break;
        }
    }
    writeln!(
        stdin,
        "{}",
        json!({"type":"get_foreground_subagent","conversationId":child,"id":"settled"})
    )
    .unwrap();
    let settled = next(&mut rpc, &receive);
    assert_eq!(settled["id"], "settled", "{settled}");
    assert_eq!(settled["success"], true, "{settled}");
    assert!(
        settled["data"]["messages"]
            .to_string()
            .contains("child answer")
    );
    drop(stdin);
    let output = rpc.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    reader.join().unwrap();

    let reopened = command(&["--conversation", &root, "continue"])
        .output()
        .unwrap();
    assert!(
        reopened.status.success(),
        "{}",
        String::from_utf8_lossy(&reopened.stderr)
    );
    assert!(String::from_utf8_lossy(&reopened.stdout).contains("resumed answer"));
    provider.join().unwrap();
    if kill_during_child {
        assert_recovered_foreground_session_history_and_forks(&db, &root, child.as_str().unwrap());
    }
}

fn assert_recovered_foreground_session_history_and_forks(
    db: &std::path::Path,
    root: &str,
    foreground_child: &str,
) {
    use pi_rs_core::{Message, Model, ModelRequest, ModelStream};
    use pi_rs_durable::{
        recovery::UncertainPolicy,
        runtime::{Harness, Options},
    };
    use std::{num::NonZeroUsize, sync::Arc};
    use uuid::Uuid;

    struct UnusedModel;
    #[async_trait::async_trait]
    impl Model for UnusedModel {
        async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            panic!("history and fork inspection must not invoke the provider")
        }
    }
    let mut harness = Harness::open_paused(
        db,
        Options {
            model: Arc::new(UnusedModel),
            tools: Vec::new(),
            restart_limit: 5,
            max_turns: 5,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
    )
    .unwrap();
    let root = Uuid::parse_str(root).unwrap();
    let foreground_child = Uuid::parse_str(foreground_child).unwrap();
    let messages = |h: &Harness, id| {
        let mut cursor = Some(h.session_messages_start(id).unwrap());
        let mut entries = Vec::new();
        while let Some(current) = cursor {
            let page = h
                .session_messages(&current, NonZeroUsize::new(2).unwrap())
                .unwrap();
            entries.extend(page.entries);
            cursor = page.older;
        }
        entries
    };
    let root_entries = messages(&harness, root);
    let original = root_entries
        .iter()
        .find(|entry| {
            matches!(&entry.message,
                Message::User { content } if content == "delegate this"
            )
        })
        .expect("original parent input retained after recovery");
    let original_history = original.history.clone();
    for expected in ["parent answer", "resumed answer"] {
        assert!(
            root_entries.iter().any(|entry| matches!(&entry.message,
                Message::Assistant { content, .. } if content == expected
            )),
            "missing {expected} in recovered parent history"
        );
    }
    let child_entries = messages(&harness, foreground_child);
    assert!(child_entries.iter().any(|entry| matches!(&entry.message,
        Message::User { content } if content == "delegated input"
    )));
    assert!(child_entries.iter().any(|entry| matches!(&entry.message,
        Message::Assistant { content, .. } if content == "child answer"
    )));
    let fork = harness.fork(root).unwrap();
    let fork_entries = messages(&harness, fork);
    assert!(
        fork_entries
            .iter()
            .any(|entry| entry.history == original_history)
    );
    assert!(fork_entries.iter().any(|entry| matches!(&entry.message,
        Message::Assistant { content, .. } if content == "parent answer"
    )));
    let historical = harness.fork_by_entry_id(fork, original_history.id).unwrap();
    let cut = messages(&harness, historical);
    assert_eq!(cut.first().unwrap().history, original_history);
    assert!(!cut.iter().any(|entry| matches!(&entry.message,
        Message::Assistant { content, .. } if content == "parent answer" || content == "resumed answer"
    )));
}

fn read_fixture_request(listener: &TcpListener, timeout: Duration) -> (std::net::TcpStream, Value) {
    let deadline = Instant::now() + timeout;
    let mut socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "provider request timed out");
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("accept provider request: {error}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut length = None;
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = Some(value.trim().parse().unwrap());
        }
    }
    let mut body = vec![0; length.unwrap()];
    reader.read_exact(&mut body).unwrap();
    (socket, serde_json::from_slice(&body).unwrap())
}

#[test]
fn rpc_session_name_is_sanitized_and_retained_on_reopen() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let rpc = |args: &[&str], requests: &[Value]| {
        let mut process = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .arg("--db")
            .arg(&db)
            .args(["--endpoint", &endpoint, "--rpc"])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = process.stdin.take().unwrap();
        for request in requests {
            writeln!(input, "{request}").unwrap();
        }
        drop(input);
        frames(process.wait_with_output().unwrap())
    };
    let responses = rpc(
        &["--model", "fixture"],
        &[
            json!({"type":"get_state"}),
            json!({"id":"empty","type":"get_tree"}),
            json!({"type":"set_session_name","name":"  Test\r\nTitle  "}),
            json!({"type":"set_session_name","name":"   "}),
            json!({"type":"get_state"}),
            json!({"id":"history","type":"get_entries"}),
            json!({"type":"get_entries","since":"unknown"}),
            json!({"id":"tree","type":"get_tree"}),
        ],
    );
    assert_eq!(responses.len(), 8);
    assert!(responses[0]["data"].get("sessionName").is_none());
    assert_eq!(responses[1]["data"], json!({"tree": [], "leafId": null}));
    assert_eq!(responses[2]["success"], true);
    assert_eq!(responses[3]["success"], false);
    assert_eq!(responses[4]["data"]["sessionName"], "Test Title");
    let history = &responses[5]["data"];
    let first = &history["entries"][0];
    let leaf = history["leafId"].as_str().unwrap();
    assert_eq!(first["id"], leaf);
    assert_eq!(first["type"], "session_info");
    assert_eq!(first["parentId"], Value::Null);
    assert_eq!(first["name"], "Test Title");
    assert_eq!(responses[6]["error"], "Entry not found: unknown");
    assert_eq!(responses[7]["id"], "tree");
    assert_eq!(
        responses[7]["data"]["tree"],
        json!([{"entry": first, "children": []}])
    );
    assert_eq!(responses[7]["data"]["leafId"], leaf);

    let id = responses[4]["data"]["sessionId"].as_str().unwrap();
    let reopened = rpc(
        &["--conversation", id],
        &[
            json!({"type":"get_state"}),
            json!({"type":"set_session_name","name":"Updated"}),
            json!({"type":"get_entries","since":leaf}),
            json!({"type":"get_tree"}),
        ],
    );
    let new_entry = &reopened[2]["data"]["entries"][0];
    assert_eq!(reopened[2]["data"]["entries"].as_array().unwrap().len(), 1);
    assert_eq!(new_entry["parentId"], leaf);
    assert_eq!(new_entry["name"], "Updated");
    assert_eq!(
        reopened[3]["data"]["tree"][0]["children"][0]["entry"],
        *new_entry
    );
    assert_eq!(reopened[0]["data"]["sessionName"], "Test Title");
    assert_eq!(reopened[0]["data"]["messageCount"], 0);
    let forked = rpc(
        &["--conversation", id],
        &[
            json!({"type":"set_session_label","target":leaf,"label":"earlier"}),
            json!({"type":"fork_at_entry","entryId":leaf}),
            json!({"type":"get_state"}),
            json!({"type":"get_tree"}),
        ],
    );
    let child = forked[1]["data"]["sessionId"].as_str().unwrap();
    assert_ne!(child, id);
    assert_eq!(forked[2]["data"]["sessionId"], child);
    assert_eq!(forked[2]["data"]["sessionName"], "Test Title");
    assert_eq!(forked[3]["data"]["tree"][0]["label"], "earlier");
    let parent = rpc(&["--conversation", id], &[json!({"type":"get_state"})]);
    assert_eq!(parent[0]["data"]["sessionName"], "Updated");
    let checked_out = rpc(
        &["--conversation", id],
        &[
            json!({"type":"checkout_entry","entryId":leaf}),
            json!({"type":"get_state"}),
            json!({"type":"get_tree"}),
            json!({"type":"checkout_entry","entryId":new_entry["id"]}),
            json!({"type":"get_state"}),
        ],
    );
    assert_eq!(checked_out[0]["data"]["sessionId"], id);
    assert_eq!(checked_out[1]["data"]["sessionName"], "Test Title");
    assert_eq!(checked_out[2]["data"]["leafId"], leaf);
    assert_eq!(
        checked_out[2]["data"]["tree"][0]["children"][0]["entry"],
        *new_entry
    );
    assert_eq!(checked_out[3]["data"]["sessionId"], id);
    assert_eq!(checked_out[4]["data"]["sessionName"], "Updated");
    let unicode = rpc(
        &["--conversation", id],
        &[
            json!({"type":"set_session_name","name":"\u{feff}"}),
            json!({"type":"get_state"}),
            json!({"type":"set_session_name","name":"\u{feff}\u{0085}\u{feff}"}),
            json!({"type":"get_state"}),
        ],
    );
    assert_eq!(unicode[0]["success"], false);
    assert_eq!(unicode[1]["data"]["sessionName"], "Updated");
    assert_eq!(unicode[2]["success"], true);
    assert_eq!(unicode[3]["data"]["sessionName"], "\u{0085}");
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
#[test]
fn foreground_child_tool_opt_in_exposes_running_and_finished_progress() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let plain_json = r#"{"data":{"content":[{"type":"image","mimeType":"image/png","data":"AA=="}]},"status":"pending"}"#;
    std::fs::write(workspace.join("plain.json"), plain_json).unwrap();
    std::fs::write(
        workspace.join("sample.png"),
        include_bytes!("../../coding-agent/tests/fixtures/gemini-decision-images/sample.png"),
    )
    .unwrap();
    std::fs::write(workspace.join("block.txt"), "saved block output").unwrap();
    let mut png = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let image_data = base64::engine::general_purpose::STANDARD.encode(png.into_inner());
    let image_url = format!("data:image/png;base64,{image_data}");
    let prompt_image = json!({"type":"image", "mimeType":"image/png", "data":image_data});
    let start_output = workspace.join("start-output");
    let gate = workspace.join("release");
    let db = dir.path().join("child-tools.sqlite");
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let provider = thread::spawn(move || {
        for index in 0..10 {
            let (mut socket, request) = read_fixture_request(&listener, Duration::from_secs(30));
            assert_eq!(request["model"], "fixture", "{request}");
            let mut names = request["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tool| tool["name"].as_str())
                .collect::<Vec<_>>();
            if (1..=5).contains(&index) || index >= 7 {
                names.sort_unstable();
                assert_eq!(names, ["bash", "read"], "{request}");
            } else {
                assert!(names.contains(&"subagent"), "{request}");
            }
            let output = match index {
                0 => {
                    json!({"type":"function_call","id":"fc_parent","call_id":"call_parent","name":"subagent","arguments":"{\"task\":\"run child\"}"})
                }
                1 => {
                    json!({"type":"function_call","id":"fc_forbidden","call_id":"call_forbidden","name":"write","arguments":"{\"path\":\"forbidden.txt\",\"content\":\"unavailable\"}"})
                }
                2 => {
                    let input = request["input"].to_string();
                    assert!(input.contains("tool unavailable"), "{request}");
                    let command = concat!(
                        "wait_for_file() { n=0; while [ ! -f \"$1\" ] && [ $n -lt 600 ]; ",
                        "do n=$((n+1)); sleep 0.05; done; test -f \"$1\"; }; ",
                        "wait_for_file start-output && printf CHILD_RUNNING && ",
                        "wait_for_file release && printf CHILD_FINISHED"
                    );
                    json!({"type":"function_call","id":"fc_child","call_id":"call_child","name":"bash",
                        "arguments":json!({"command":command}).to_string()})
                }
                3 => {
                    json!({"type":"function_call","id":"fc_plain","call_id":"call_plain","name":"read","arguments":"{\"path\":\"plain.json\"}"})
                }
                4 => {
                    json!({"type":"function_call","id":"fc_image","call_id":"call_image","name":"read","arguments":"{\"path\":\"sample.png\"}"})
                }
                5 => {
                    json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"child answer"}]})
                }
                6 => {
                    json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"parent answer"}]})
                }
                7 => {
                    let input = request["input"].as_array().unwrap();
                    let tool_output = |call_id: &str| {
                        let result = input
                            .iter()
                            .find(|item| {
                                item["type"] == "function_call_output" && item["call_id"] == call_id
                            })
                            .unwrap_or_else(|| panic!("missing output for {call_id}: {request}"));
                        &result["output"]
                    };
                    assert_eq!(tool_output("call_plain"), plain_json, "{request}");
                    let image_output = tool_output("call_image");
                    let blocks = image_output
                        .as_array()
                        .unwrap_or_else(|| panic!("expected image blocks: {image_output}"));
                    assert!(
                        blocks.iter().any(|block| {
                            block["type"] == "input_image"
                                && block["image_url"]
                                    .as_str()
                                    .and_then(|url| url.strip_prefix("data:image/png;base64,"))
                                    .is_some_and(|data| !data.is_empty() && data != "AA==")
                        }),
                        "{request}"
                    );
                    let expected = json!([
                        {"type":"input_text","text":"read block.txt"},
                        {"type":"input_image","image_url":image_url}
                    ]);
                    assert!(
                        input
                            .iter()
                            .any(|item| { item["role"] == "user" && item["content"] == expected }),
                        "{request}"
                    );
                    json!({"type":"function_call","id":"fc_reopened_read","call_id":"call_reopened_read","name":"read","arguments":"{\"path\":\"block.txt\"}"})
                }
                8 => {
                    assert!(
                        request["input"].as_array().unwrap().iter().any(|item| {
                            item["type"] == "function_call_output"
                                && item["call_id"] == "call_reopened_read"
                                && item["output"] == "saved block output"
                        }),
                        "{request}"
                    );
                    json!({"type":"function_call","id":"fc_reopened_png","call_id":"call_reopened_png","name":"read","arguments":"{\"path\":\"sample.png\"}"})
                }
                _ => {
                    let output = request["input"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|item| {
                            item["type"] == "function_call_output"
                                && item["call_id"] == "call_reopened_png"
                        })
                        .unwrap_or_else(|| panic!("missing reopened image read: {request}"));
                    assert!(
                        output["output"]
                            .as_array()
                            .is_some_and(|blocks| blocks.iter().any(|block| {
                                block["type"] == "input_image"
                                    && block["image_url"]
                                        .as_str()
                                        .and_then(|url| url.strip_prefix("data:image/png;base64,"))
                                        .is_some_and(|data| !data.is_empty() && data != "AA==")
                            })),
                        "a PNG read on the resumed child must reach the model as image input: {output}"
                    );
                    json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"reopened child answer"}]})
                }
            };
            let mut events = Vec::new();
            if output["type"] == "function_call" {
                let mut added = output.clone();
                added["arguments"] = json!("");
                events.push(
                    json!({"type":"response.output_item.added","output_index":0,"item":added}),
                );
                events.push(json!({"type":"response.function_call_arguments.delta","output_index":0,"item_id":output["id"],"delta":output["arguments"]}));
            } else {
                let text = &output["content"][0]["text"];
                events.push(
                    json!({"type":"response.output_text.delta","output_index":0,"delta":text}),
                );
            }
            events.push(json!({"type":"response.completed","response":{"status":"completed","output":[output]}}));
            let body: String = events
                .into_iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let start_rpc = |session_args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .arg("--db")
            .arg(&db)
            .args([
                "--endpoint",
                &endpoint,
                "--rpc",
                "--foreground-child-tool",
                "bash",
                "--foreground-child-tool",
                "read",
                "--coding-tools",
            ])
            .arg(&workspace)
            .args(session_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut rpc = start_rpc(&["--model", "fixture"]);
    let mut stdin = rpc.stdin.take().unwrap();
    let stdout = BufReader::new(rpc.stdout.take().unwrap());
    let (send, receive) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in stdout.lines() {
            let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
            if send.send(frame).is_err() {
                break;
            }
        }
    });
    let next = |rpc: &mut std::process::Child| {
        receive
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|error| {
                let _ = rpc.kill();
                let _ = rpc.wait();
                panic!("RPC timed out: {error}")
            })
    };
    writeln!(stdin, "{}", json!({"type":"get_state","id":"root"})).unwrap();
    let root = next(&mut rpc)["data"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    writeln!(stdin, "{}", json!({"type":"prompt","message":"delegate"})).unwrap();
    let child = loop {
        let frame = next(&mut rpc);
        assert_ne!(frame["type"], "agent_end", "{frame}");
        if frame["type"] == "durable_foreground_subagents" {
            break frame["conversationIds"][0].clone();
        }
    };
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut output_allowed = false;
    let mut count = 0;
    loop {
        assert!(
            Instant::now() < deadline,
            "child tool progress not observed"
        );
        count += 1;
        let id = format!("poll-{count}");
        writeln!(
            stdin,
            "{}",
            json!({"type":"get_foreground_subagent","conversationId":child,"id":id})
        )
        .unwrap();
        let frame = loop {
            let frame = next(&mut rpc);
            if frame["id"] == id {
                break frame;
            }
        };
        assert_eq!(frame["success"], true, "{frame}");
        if frame["data"]["toolProgress"]["state"] == "running" {
            assert_eq!(frame["data"]["isRunning"], true, "{frame}");
            assert_eq!(frame["data"]["activeTool"], "bash", "{frame}");
            let partial = &frame["data"]["toolProgress"]["partial"]["content"];
            if !output_allowed {
                // Wait for bash's initial empty progress update before it can print.
                if *partial == json!([]) {
                    std::fs::write(&start_output, b"go").unwrap();
                    output_allowed = true;
                }
            } else if partial.to_string().contains("CHILD_RUNNING") {
                break;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    std::fs::write(&gate, b"go").unwrap();
    loop {
        let frame = next(&mut rpc);
        if frame["type"] == "agent_end" {
            assert_eq!(frame["success"], true, "{frame}");
            break;
        }
    }
    writeln!(
        stdin,
        "{}",
        json!({"type":"get_foreground_subagent","conversationId":child,"id":"done"})
    )
    .unwrap();
    let frame = loop {
        let frame = next(&mut rpc);
        if frame["id"] == "done" {
            break frame;
        }
    };
    assert!(
        frame["data"]["messages"]
            .to_string()
            .contains("CHILD_FINISHED"),
        "{frame}"
    );
    assert!(
        frame["data"]["messages"]
            .to_string()
            .contains("child answer"),
        "{frame}"
    );
    let messages = frame["data"]["messages"].as_array().unwrap();
    let plain = messages
        .iter()
        .find(|message| message["role"] == "tool" && message["content"] == plain_json)
        .expect("child read JSON as literal file text");
    assert_eq!(plain["is_structured"], false);
    let image = messages
        .iter()
        .find(|message| {
            message["role"] == "tool"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text != plain_json && text.contains("image/png"))
        })
        .expect("child read PNG as image data");
    assert_eq!(image["is_structured"], true);
    let outcome: Value = serde_json::from_str(image["content"].as_str().unwrap()).unwrap();
    assert!(
        outcome["data"]["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|block| {
                block["type"] == "image"
                    && block["mimeType"] == "image/png"
                    && block["data"].as_str().is_some_and(|data| !data.is_empty())
            })
    );
    assert!(!workspace.join("forbidden.txt").exists());
    drop(stdin);
    let output = rpc.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    reader.join().unwrap();
    let mismatch = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--db")
        .arg(&db)
        .args([
            "--endpoint",
            &endpoint,
            "--conversation",
            &root,
            "--rpc",
            "--coding-tools",
        ])
        .arg(&workspace)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!mismatch.status.success());
    assert!(String::from_utf8_lossy(&mismatch.stderr).contains("different provider route"));
    let read_saved = |session_args: &[&str]| {
        let mut rpc = start_rpc(session_args);
        {
            let mut stdin = rpc.stdin.take().unwrap();
            for request in [
                json!({"type":"get_state","id":"session"}),
                json!({"type":"list_foreground_subagents","id":"list","sessionId":root}),
                json!({"type":"get_foreground_subagent","id":"read",
                    "sessionId":root,"conversationId":child}),
            ] {
                writeln!(stdin, "{request}").unwrap();
            }
        }
        let [state, list, result]: [Value; 3] =
            frames(rpc.wait_with_output().unwrap()).try_into().unwrap();
        assert_eq!(state["id"], "session");
        assert_eq!(list["id"], "list");
        assert_eq!(result["id"], "read");
        (state, list, result)
    };

    let (_, saved, reopened) = read_saved(&["--conversation", &root]);
    assert_eq!(saved["success"], true, "{saved}");
    assert_eq!(saved["data"]["sessionId"], root);
    assert_eq!(saved["data"]["conversationIds"], json!([child]));
    assert_eq!(reopened["success"], true, "{reopened}");
    assert_eq!(reopened["data"]["conversationId"], child);
    assert_eq!(reopened["data"]["isRunning"], false);
    assert_eq!(reopened["data"]["messages"], frame["data"]["messages"]);

    let (other, listing, denied) = read_saved(&["--model", "fixture"]);
    let other_id = other["data"]["sessionId"].as_str().unwrap();
    assert_ne!(other_id, root);
    assert_eq!(listing["success"], true, "{listing}");
    assert_eq!(listing["data"]["sessionId"], other_id);
    assert_eq!(listing["data"]["conversationIds"], json!([]));
    assert_eq!(denied["success"], false, "{denied}");
    assert!(denied.get("data").is_none());

    // Opening the child directly selects the adapter which stores tool output
    // in a separate transcript block binding.
    let mut direct_child = start_rpc(&["--conversation", child.as_str().unwrap()]);
    writeln!(
        direct_child.stdin.take().unwrap(),
        "{}",
        json!({"type":"prompt","id":"reopened-prompt","message":"read block.txt","images":[prompt_image]})
    )
    .unwrap();
    let output = direct_child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        output.status.success(),
        "direct child exited with {}\nstderr: {stderr}\nstdout: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout)
    );
    let direct_frames = frames(output);
    assert!(
        direct_frames.iter().any(|frame| {
            frame["type"] == "response"
                && frame["id"] == "reopened-prompt"
                && frame["success"] == true
        }),
        "direct child rejected prompt\nstderr: {stderr}\nframes: {direct_frames:#?}"
    );
    assert!(
        direct_frames
            .iter()
            .any(|frame| { frame["type"] == "agent_end" && frame["success"] == true }),
        "direct child did not finish successfully\nstderr: {stderr}\nframes: {direct_frames:#?}"
    );
    provider.join().unwrap();

    let (_, _, reopened) = read_saved(&["--conversation", &root]);
    assert_eq!(reopened["success"], true, "{reopened}");
    let messages = reopened["data"]["messages"].as_array().unwrap();
    assert!(messages.len() <= 32);
    assert!(messages.iter().any(|message| {
        message["role"] == "assistant"
            && message["calls"].as_array().is_some_and(|calls| {
                calls.iter().any(|call| {
                    call["name"] == "read"
                        && call["arguments"]
                            .as_str()
                            .is_some_and(|args| args.contains("block.txt"))
                })
            })
    }));
    let expected_input_blocks = json!([{"type":"text","text":"read block.txt"}, prompt_image]);
    assert!(
        messages.iter().any(|message| {
            message["role"] == "user" && message["contentBlocks"] == expected_input_blocks
        }),
        "{messages:?}"
    );
    let saved_blocks: Vec<_> = messages
        .iter()
        .filter(|message| {
            message["contentBlocks"]
                == json!([
                    {"type":"text","text":"saved block output"}
                ])
        })
        .collect();
    assert_eq!(saved_blocks.len(), 1, "{messages:?}");
    assert_eq!(saved_blocks[0]["role"], "tool");
    assert_eq!(saved_blocks[0]["content"], "");
    assert!(
        messages.iter().any(|message| {
            message["role"] == "tool"
                && message["contentBlocks"].as_array().is_some_and(|blocks| {
                    blocks.iter().any(|block| {
                        block["type"] == "image"
                            && block["mimeType"] == "image/png"
                            && block["data"]
                                .as_str()
                                .is_some_and(|data| !data.is_empty() && data != "AA==")
                    })
                })
        }),
        "resumed PNG must persist in the child view: {messages:?}"
    );
}

#[test]
fn rpc_fork_reinitializes_coding_tool_observers() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let rpc = |args: &[&str], requests: &[Value]| {
        let mut process = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .args([
                "--endpoint",
                "http://127.0.0.1:1/v1/responses",
                "--rpc",
                "--db",
            ])
            .arg(&db)
            .arg("--coding-tools")
            .arg(dir.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = process.stdin.take().unwrap();
        for request in requests {
            writeln!(input, "{request}").unwrap();
        }
        drop(input);
        frames(process.wait_with_output().unwrap())
    };
    let initial = rpc(
        &["--model", "fixture"],
        &[
            json!({"type":"set_session_name", "name":"first"}),
            json!({"type":"get_entries"}),
            json!({"type":"get_state"}),
        ],
    );
    let leaf = initial[1]["data"]["leafId"].as_str().unwrap();
    let parent = initial[2]["data"]["sessionId"].as_str().unwrap();
    let forked = rpc(
        &["--conversation", parent],
        &[
            json!({"type":"fork_at_entry", "entryId":leaf}),
            json!({"type":"get_state"}),
        ],
    );
    assert_eq!(forked[0]["success"], true);
    let child = forked[0]["data"]["sessionId"].as_str().unwrap();
    assert_ne!(child, parent);
    assert_eq!(forked[1]["data"]["sessionId"], child);
}

#[test]
fn rpc_history_navigation_reinitializes_coding_tool_observers() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let rpc = |args: &[&str], requests: &[Value]| {
        let mut process = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .args([
                "--endpoint",
                "http://127.0.0.1:1/v1/responses",
                "--rpc",
                "--db",
            ])
            .arg(&db)
            .arg("--coding-tools")
            .arg(dir.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = process.stdin.take().unwrap();
        for request in requests {
            writeln!(input, "{request}").unwrap();
        }
        drop(input);
        frames(process.wait_with_output().unwrap())
    };
    let initial = rpc(
        &["--model", "fixture"],
        &[
            json!({"type":"set_session_name", "name":"first"}),
            json!({"type":"get_entries"}),
            json!({"type":"set_session_name", "name":"later"}),
            json!({"type":"get_entries"}),
            json!({"type":"get_state"}),
        ],
    );
    let leaf = initial[1]["data"]["leafId"].as_str().unwrap();
    let later = initial[3]["data"]["leafId"].as_str().unwrap();
    assert_eq!(initial[4]["data"]["sessionName"], "later");
    let parent = initial[4]["data"]["sessionId"].as_str().unwrap();
    let moved = rpc(
        &["--conversation", parent],
        &[
            json!({"type":"checkout_entry", "entryId":leaf}),
            json!({"type":"navigate_entry", "entryId":later}),
            json!({"type":"fork_at_entry", "entryId":leaf}),
            json!({"type":"get_state"}),
        ],
    );
    assert_eq!(moved[0]["success"], true);
    assert_eq!(moved[0]["data"]["sessionId"], parent);
    assert_eq!(moved[0]["data"]["sessionName"], "first");
    assert_eq!(moved[1]["success"], true);
    assert_eq!(moved[1]["data"]["sessionId"], parent);
    assert_eq!(moved[1]["data"]["sessionName"], "later");
    assert_eq!(moved[2]["success"], true);
    assert_eq!(moved[2]["data"]["sessionName"], "first");
    let child = moved[2]["data"]["sessionId"].as_str().unwrap();
    assert_ne!(child, parent);
    assert_eq!(moved[3]["data"]["sessionId"], child);
}
