use super::*;
use std::os::unix::fs::PermissionsExt;

#[test]
fn rpc_executable_extension_submits_user_input_when_idle_and_active() {
    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let extension = root.path().join("input.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v2' in sys.argv:
    frame = json.loads(sys.stdin.readline())
    request = frame['request']
    assert request['type'] == 'input'
    event = request['event']
    assert event['source'] == 'extension'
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
    let (release, gate) = std::sync::mpsc::channel();
    let (endpoint, fixture) = model_fixture_with_gate(None, "stop", None, Some(gate));
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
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
