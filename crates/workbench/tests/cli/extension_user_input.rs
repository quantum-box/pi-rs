use super::*;
use std::os::unix::fs::PermissionsExt;

fn write_usage_input_extension(root: &std::path::Path) -> std::path::PathBuf {
    let extension = root.join("input.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, sys
if '--pi-rs-extension-v2' in sys.argv:
    frame = json.loads(sys.stdin.readline())
    request = frame['request']
    assert request['type'] == 'input'
    event = request['event']
    assert event['source'] == os.environ['PI_RS_TEST_INPUT_SOURCE']
    assert frame['has_usage_records']
    usage = {'kind':'classifier','provider':'fixture','model':'input-check','note':event['text'],
             'usage':{'input':2,'output':0,'cacheRead':0,'cacheWrite':0,'totalTokens':2,
                      'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}}
    print(json.dumps({'type':'append_usage','record':usage}), flush=True)
    assert json.loads(sys.stdin.readline()) == {'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':{'action':'continue'}}}), flush=True)
    sys.exit(0)
request = json.load(sys.stdin)
kind = request['type']
if kind == 'describe':
    result = {'id':'input-fixture','dependencies':[],'tools':[],
              'commands':['ask','followup'],'command_effects':True,
              'active_input_commands':['followup'],'input_hook':True,'input_hook_host_calls':True}
elif kind == 'command_effects':
    message = {'content':request['arguments']}
    image = os.getenv('PI_RS_TEST_INPUT_IMAGE')
    if image:
        message['content'] = [{'type':'text','text':request['arguments']},
                              {'type':'image','mimeType':'image/png','data':image}]
    if request['name'] == 'followup' and request['arguments'] != 'missing delivery':
        message['deliverAs'] = 'followUp'
    result = {'actions':[{'type':'send_user_message','message':message}]}
elif kind in ('before_request','context'):
    result = request['request']
else:
    result = None
print(json.dumps({'version':1,'response':{'Ok':result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

#[test]
fn rpc_executable_extension_submits_user_input_when_idle_and_active() {
    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let extension = write_usage_input_extension(root.path());
    let (release, gate) = std::sync::mpsc::channel();
    let (endpoint, fixture) = model_fixture_with_gate(None, "stop", None, Some(gate));
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("PI_RS_TEST_INPUT_SOURCE", "extension")
        .arg("--session")
        .arg(&journal)
        .args([
            "--no-trust",
            "--no-mcp",
            "--trace",
            "--endpoint",
            &endpoint,
            "--mode",
            "rpc",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (events, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if events
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let mut send = |request: Value| {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
    };
    let mut until = |predicate: &dyn Fn(&Value) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let event = receive
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("RPC event timed out: {error}");
                });
            if predicate(&event) {
                break event;
            }
        }
    };
    send(json!({"type":"prompt","id":"idle","message":"/ask same input"}));
    let idle = until(&|event| event["type"] == "response" && event["id"] == "idle");
    assert_eq!(idle["success"], true, "{idle}");
    assert_eq!(idle["data"]["disposition"], "handled");
    until(&|event| event["record"]["event"]["type"] == "model_requested");

    send(json!({"type":"prompt","id":"missing","message":"/followup missing delivery"}));
    let missing = until(&|event| event["id"] == "missing");
    assert_eq!(missing["success"], false, "{missing}");
    assert!(
        missing["error"]
            .as_str()
            .unwrap()
            .contains("requires steer or followUp")
    );

    send(json!({"type":"prompt","id":"active","message":"/followup queued by extension"}));
    let persisted = std::cell::Cell::new(false);
    let active = until(&|event| {
        let journal_event = &event["record"]["event"];
        if journal_event["type"] == "input_queued"
            && journal_event["input"]["content"] == "queued by extension"
        {
            persisted.set(true);
        }
        event["id"] == "active"
    });
    assert!(
        persisted.get(),
        "the command acknowledged input before recording it"
    );
    assert_eq!(active["success"], true, "{active}");
    assert_eq!(active["data"]["disposition"], "handled");

    release.send(()).unwrap();
    until(&|event| event["type"] == "agent_settled");
    send(json!({"type":"shutdown","id":"stop"}));
    until(&|event| event["id"] == "stop");
    assert!(child.wait().unwrap().success());
    reader.join().unwrap();
    fixture.join().unwrap();

    let snapshot = Session::snapshot(&journal).unwrap();
    let submitted = snapshot
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            pi_rs::Event::User { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(submitted, ["same input", "queued by extension"]);
    let notes = snapshot
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            pi_rs::Event::UsageRecorded { record } => record.note.as_deref(),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(notes, ["same input", "queued by extension"]);
}

#[tokio::test]
async fn rpc_image_input_notifies_once_when_started_or_cancelled() {
    use base64::Engine;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";
    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let extension = root.path().join("images.py");
    let gate = root.path().join("start-hook");
    let waiting = gate.with_extension("waiting");
    image::RgbaImage::from_pixel(2400, 12, image::Rgba([32, 64, 104, 128]))
        .save(root.path().join("wide.png"))
        .unwrap();
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import base64, json, os, pathlib, sys, time
request = json.load(sys.stdin)
kind = request['type']
result = None
gate = pathlib.Path(os.environ['PI_TEST_EXTENSION_IMAGE_GATE'])
if kind == 'describe':
    result = {'id':'image-input','dependencies':[],'tools':[],
              'commands':['ask'],'command_effects':True,
              'lifecycle_hook':True,'before_agent_start_hook':True,'message_lifecycle_hook':True}
elif kind == 'command_effects':
    label = request['arguments']
    png = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC'
    if label.endswith('omit'):
        data = 'iVBORw0KGgo='
    elif label.endswith('unsupported'):
        data = 'bm90IGFuIGltYWdl'
    elif label.endswith('wide'):
        data = base64.b64encode(gate.with_name('wide.png').read_bytes()).decode()
    else:
        data = png
    content = [] if 'image-only' in label else [{'type':'text','text':label}]
    content.append({'type':'image','mimeType':'image/png','data':data})
    result = {'actions':[{'type':'send_user_message','message':{'content':content}}]}
elif kind == 'before_agent_start' or (kind == 'lifecycle' and request['event']['type'] == 'agent_start'):
    phase = 'before_agent_start' if kind == 'before_agent_start' else 'agent_start'
    if phase == 'before_agent_start':
        result = {}
    if gate.exists() and gate.read_text() == phase:
        gate.with_suffix('.waiting').touch()
        deadline = time.monotonic() + 30
        while gate.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError(f'{phase} fixture was not cancelled')
            time.sleep(0.01)
elif kind == 'message_lifecycle':
    if gate.exists() and gate.read_text() == 'before_agent_start':
        gate.with_suffix('.message-hook-called').touch()
elif kind in ('before_request','context'):
    result = request['request']
print(json.dumps({'version':1,'response':{'Ok':result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    // Leave the model resize profile unspecified to exercise Pi's default limits.
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"fixture",
            "models":[{"id":"vision","input":["text","image"]}]
        }}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"images":{"autoResize":true}}).to_string(),
    )
    .unwrap();
    // The four requests span twelve individually bounded prompts. Keep the
    // listener alive between them, including during the cancelled prompts.
    // Dropping the client guard also releases the server if a prompt fails.
    let client_guard = std::sync::Arc::new(());
    let client = std::sync::Arc::downgrade(&client_guard);
    let server = std::thread::spawn(move || {
        let mut requests = Vec::<Value>::new();
        handle_proxy_requests_while(
            listener,
            || client.upgrade().is_some(),
            |mut socket, mut reader, first| {
                assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
                let mut length = 0;
                for line in (&mut reader).lines() {
                    let line = line.unwrap();
                    if line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut payload = vec![0; length];
                reader.read_exact(&mut payload).unwrap();
                requests.push(serde_json::from_slice(&payload).unwrap());
                let body = concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n",
                );
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                (requests.len() == 4).then(|| std::mem::take(&mut requests))
            },
        )
    });

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env("PI_TEST_EXTENSION_IMAGE_GATE", &gate)
        .env_remove("PI_RS_MODEL_TOKEN")
        .env("NO_PROXY", "127.0.0.1")
        .env("no_proxy", "127.0.0.1")
        .arg("--session")
        .arg(&journal)
        .args([
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-tools",
            "--trace",
            "--provider",
            "fixture",
            "--model",
            "vision",
            "--mode",
            "rpc",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut group = CliFixtureGroup::new(&child);
    let mut input = child.stdin.take().unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();

    let mut expected_history = Vec::new();
    for (label, abort_at, direct, omitted) in [
        (
            "cancel-before-start-omit",
            Some("before_agent_start"),
            false,
            true,
        ),
        ("text-after-cancel", None, false, false),
        (
            "cancel-before-start-unsupported",
            Some("before_agent_start"),
            false,
            true,
        ),
        (
            "cancel-before-start",
            Some("before_agent_start"),
            false,
            false,
        ),
        (
            "cancel-before-start-wide",
            Some("before_agent_start"),
            false,
            false,
        ),
        ("cancel-direct", Some("agent_start"), true, false),
        ("cancel-keep", Some("agent_start"), false, false),
        ("normal-keep", None, false, false),
        ("cancel-image-only-omit", Some("agent_start"), false, true),
        ("normal-omit", None, false, true),
        ("cancel-image-only-wide", Some("agent_start"), false, false),
        ("normal-image-only", None, false, false),
    ] {
        let aborted = abort_at.is_some();
        let plain = label == "text-after-cancel";
        let text = if label.contains("image-only") {
            ""
        } else {
            label
        };
        if let Some(phase) = abort_at {
            std::fs::write(&gate, phase).unwrap();
        }
        let prompt = if plain {
            json!({"type":"prompt","id":label,"message":label})
        } else if direct {
            json!({
                "type":"prompt","id":label,"message":label,
                "images":[{"type":"image","data":PNG,"mimeType":"image/png"}]
            })
        } else {
            json!({"type":"prompt","id":label,"message":format!("/ask {label}")})
        };
        let mut events = Vec::new();
        tokio::time::timeout(Duration::from_secs(25), async {
            input
                .write_all(format!("{prompt}\n").as_bytes())
                .await
                .unwrap();
            if aborted {
                while !waiting.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                input
                    .write_all(b"{\"type\":\"abort\",\"id\":\"abort\"}\n")
                    .await
                    .unwrap();
            }
            loop {
                let line = output
                    .next_line()
                    .await
                    .unwrap()
                    .expect("RPC stdout closed");
                let event: Value = serde_json::from_str(&line).unwrap();
                let done = if aborted {
                    event["id"] == "abort"
                } else {
                    event["type"] == "agent_settled"
                };
                events.push(event);
                if done {
                    break;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{label} timed out: {events:?}"));
        if aborted {
            std::fs::remove_file(&gate).unwrap();
            std::fs::remove_file(&waiting).unwrap();
            let response = events.last().unwrap();
            assert_eq!(response["command"], "abort", "{events:?}");
            assert_eq!(response["success"], true, "{events:?}");
            assert!(
                !gate.with_extension("message-hook-called").exists(),
                "{label}: a message hook ran after the preflight abort"
            );
        }

        let mapped: Vec<_> = events
            .iter()
            .filter(|event| {
                matches!(
                    event["type"].as_str(),
                    Some(
                        "agent_start"
                            | "turn_start"
                            | "message_start"
                            | "message_end"
                            | "turn_end"
                            | "agent_end"
                            | "agent_settled"
                    )
                )
            })
            .collect();
        let types: Vec<_> = mapped
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect();
        let mut expected = vec!["agent_start", "turn_start", "message_start", "message_end"];
        if !aborted {
            expected.extend(["message_start", "message_end", "turn_end"]);
        }
        expected.extend(["agent_end", "agent_settled"]);
        assert_eq!(types, expected, "{label}: {events:?}");

        let message = &mapped[2]["message"];
        assert_eq!(message["role"], "user");
        assert_eq!(&mapped[3]["message"], message);
        let end = mapped[mapped.len() - 2];
        assert_eq!(end["success"], !aborted);
        assert_eq!(&end["messages"][0], message);
        assert_eq!(
            end["messages"].as_array().unwrap().len(),
            if aborted { 1 } else { 2 }
        );
        assert_eq!(mapped.last().unwrap()["aborted"], aborted);

        let records: Vec<_> = events
            .iter()
            .filter_map(|event| event.pointer("/record/event"))
            .collect();
        let inputs: Vec<_> = records
            .iter()
            .filter(|record| matches!(record["type"].as_str(), Some("user" | "user_with_images")))
            .collect();
        assert_eq!(inputs.len(), 1, "{label}: {events:?}");
        expected_history.push((*inputs[0]).clone());
        let content = &message["content"];
        assert_eq!(content[0]["text"], inputs[0]["content"]);
        if plain {
            assert_eq!(inputs[0]["type"], "user");
            assert_eq!(content[0]["text"], label);
            assert_eq!(content.as_array().unwrap().len(), 1);
        } else if omitted {
            assert_eq!(inputs[0]["type"], "user");
            assert!(
                content[0]["text"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("{text}\n\n[Image omitted: "))
            );
            assert_eq!(content.as_array().unwrap().len(), 1);
        } else {
            assert_eq!(inputs[0]["type"], "user_with_images");
            assert_eq!(content.as_array().unwrap().len(), 2);
            assert_eq!(content[0]["text"], text);
            assert_eq!(content[1]["type"], "image");
            assert_eq!(content[1]["mimeType"], "image/png");
            assert_eq!(content[1]["data"], inputs[0]["images"][0]["data"]);
            if label.ends_with("wide") {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(content[1]["data"].as_str().unwrap())
                    .unwrap();
                let image = image::load_from_memory(&bytes).unwrap();
                assert_eq!((image.width(), image.height()), (2000, 10));
            } else {
                assert_eq!(content[1]["data"], PNG);
            }
        }
        assert_eq!(
            records
                .iter()
                .filter(|record| record["type"] == "model_requested")
                .count(),
            usize::from(!aborted),
            "{label}: {events:?}"
        );
    }

    input.write_all(b"{\"type\":\"shutdown\"}\n").await.unwrap();
    drop(input);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    group.disarm();
    drop(client_guard);
    let requests = server.join().unwrap();
    let after_cancel = &requests[0];
    assert_eq!(after_cancel["model"], "vision");
    let sent_users: Vec<_> = after_cancel["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .map(|message| &message["content"])
        .collect();
    assert_eq!(
        sent_users,
        [
            &expected_history[0]["content"],
            &expected_history[1]["content"]
        ],
        "{after_cancel}"
    );

    let snapshot = Session::snapshot(&journal).unwrap();
    let history: Vec<_> = snapshot
        .records()
        .iter()
        .filter(|record| {
            matches!(
                record.event,
                pi_rs::Event::User { .. } | pi_rs::Event::UserWithImages { .. }
            )
        })
        .map(|record| serde_json::to_value(&record.event).unwrap())
        .collect();
    assert_eq!(history, expected_history);
}

#[test]
fn replayed_cli_run_id_skips_usage_recording_input_hook() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let extension = write_usage_input_extension(root.path());
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (endpoint, fixture) = model_fixture_with_gate_timeout(
        None,
        "stop",
        None,
        None,
        Duration::from_secs(15),
        Some(stop.clone()),
    );
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions",
            "baseUrl":endpoint.strip_suffix("/chat/completions").unwrap(),
            "apiKey":"fixture",
            "models":[{"id":"fixture","contextWindow":65536,"maxTokens":4096}]
        }}})
        .to_string(),
    )
    .unwrap();
    let run_id = uuid::Uuid::new_v4().to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", home)
        .env("PI_RS_TEST_INPUT_SOURCE", "interactive")
        .args([
            "--offline",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--provider",
            "fixture",
            "--model",
            "fixture",
            "--mode",
            "json",
            "--run-id",
            &run_id,
            "--session",
        ])
        .arg(&journal)
        .arg("--extension")
        .arg(&extension)
        .arg("same input");
    let first = command.output();
    let replay = command.output();
    stop.store(true, Ordering::Relaxed);
    fixture.join().unwrap();

    let first = first.unwrap();
    assert!(first.status.success(), "{first:?}");
    let replay = replay.unwrap();
    assert!(!replay.status.success(), "{replay:?}");
    assert!(
        String::from_utf8_lossy(&replay.stderr)
            .contains(&format!("run {run_id} is already recorded")),
        "{replay:?}"
    );
    let journal = Session::snapshot(&journal).unwrap();
    let notes = journal
        .records()
        .iter()
        .filter_map(|entry| match &entry.event {
            pi_rs::Event::UsageRecorded { record } => record.note.as_deref(),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(notes, ["same input"]);
}

#[test]
fn replayed_cli_extension_image_input_skips_usage_recording_input_hook() {
    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let extension = write_usage_input_extension(root.path());
    let run_id = uuid::Uuid::new_v4();
    let image = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";
    {
        let mut session = Session::open(&journal).unwrap();
        // Simulate interruption after committing the image input but before recording a run.
        session
            .append_user_with_images(
                "same input".into(),
                vec![pi_rs::ImageContent {
                    data: image.into(),
                    mime_type: "image/png".into(),
                }],
                Some(run_id),
            )
            .unwrap();
        assert!(
            session
                .records()
                .iter()
                .all(|record| record.run_id != Some(run_id))
        );
    }

    let replay = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("PI_RS_TEST_INPUT_SOURCE", "extension")
        .env("PI_RS_TEST_INPUT_IMAGE", image)
        .args([
            "--offline",
            "--no-mcp",
            "--no-extensions",
            "--no-trust",
            "--no-tools",
            "--provider",
            "anthropic",
            "--model",
            "claude-sonnet-4-6",
            "--endpoint",
            "http://127.0.0.1:1/v1/messages",
            "--api-key",
            "fixture",
            "--mode",
            "json",
            "--run-id",
            &run_id.to_string(),
            "--session",
        ])
        .arg(&journal)
        .arg("--extension")
        .arg(&extension)
        .args(["extension", "input-fixture", "ask", "same input"])
        .output()
        .unwrap();
    assert!(!replay.status.success(), "{replay:?}");
    assert!(
        String::from_utf8_lossy(&replay.stderr)
            .contains(&format!("run {run_id} is already recorded")),
        "{replay:?}"
    );

    let session = Session::snapshot(&journal).unwrap();
    assert!(
        !session
            .records()
            .iter()
            .any(|entry| matches!(entry.event, pi_rs::Event::UsageRecorded { .. })),
        "replaying the interrupted image input recorded usage"
    );
}
