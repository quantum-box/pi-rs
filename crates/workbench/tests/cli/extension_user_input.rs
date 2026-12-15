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
