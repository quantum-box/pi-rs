use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct Rpc {
    child: Child,
    input: Option<std::process::ChildStdin>,
    events: mpsc::Receiver<Value>,
}
impl Rpc {
    fn start(root: &std::path::Path) -> Self {
        Self::start_with_args(root, &[])
    }
    fn start_with_args(root: &std::path::Path, extra: &[&str]) -> Self {
        Self::start_inner(root, true, extra)
    }
    fn start_inner(root: &std::path::Path, no_session: bool, extra: &[&str]) -> Self {
        Self::start_configured(root, no_session, false, extra)
    }
    fn start_configured(
        root: &std::path::Path,
        no_session: bool,
        mcp: bool,
        extra: &[&str],
    ) -> Self {
        Self::start_with_gate(root, no_session, mcp, extra, None)
    }
    fn start_with_gate(
        root: &std::path::Path,
        no_session: bool,
        mcp: bool,
        extra: &[&str],
        gate: Option<&std::path::Path>,
    ) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command.current_dir(root).env("PI_RS_HOME", root);
        if let Some(gate) = gate {
            command.env("PI_RS_TEST_RPC_TRIGGER_SETTLED_GATE", gate);
        }
        if no_session {
            command.arg("--no-session");
        }
        if !extra.contains(&"--trust") {
            command.arg("--no-trust");
        }
        let mut child = command
            .args(["--mode", "rpc"])
            .args((!mcp).then_some("--no-mcp"))
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (send, events) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout)
                .lines()
                .map_while(std::result::Result::ok)
            {
                if let Ok(event) = serde_json::from_str(&line)
                    && send.send(event).is_err()
                {
                    break;
                }
            }
        });
        Self {
            child,
            input: Some(input),
            events,
        }
    }
    fn send(&mut self, value: Value) {
        let input = self.input.as_mut().expect("RPC stdin is open");
        writeln!(input, "{value}").unwrap();
        input.flush().unwrap();
    }
    fn next(&self) -> Value {
        self.events.recv_timeout(Duration::from_secs(20)).unwrap()
    }
}

#[test]
fn switching_to_session_without_mode_records_preserves_configured_state() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("settings.json"),
        r#"{"steeringMode":"all","followUpMode":"one-at-a-time"}"#,
    )
    .unwrap();
    let initial = dir.path().join("initial.jsonl");
    let target = dir.path().join("target.jsonl");
    for path in [&initial, &target] {
        let mut session = pi_rs::Session::open(path).unwrap();
        session.set_working_directory(dir.path()).unwrap();
        assert!(
            !session
                .branch()
                .iter()
                .any(|record| matches!(record.event, pi_rs::Event::QueueModeSelected { .. }))
        );
    }
    let mut rpc = Rpc::start_inner(
        dir.path(),
        false,
        &["--offline", "--session", initial.to_str().unwrap()],
    );
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    loop {
        let event = rpc.next();
        if event["id"] == "mode" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"switch_session","id":"switch","sessionPath":target}));
    loop {
        let event = rpc.next();
        if event["id"] == "switch" {
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["cancelled"], false, "{event}");
            break;
        }
    }
    let switched = pi_rs::Session::snapshot(&target).unwrap();
    assert!(
        !switched
            .branch()
            .iter()
            .any(|record| matches!(record.event, pi_rs::Event::QueueModeSelected { .. }))
    );
    rpc.send(json!({"type":"get_state","id":"state"}));
    loop {
        let event = rpc.next();
        if event["id"] == "state" {
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["steeringMode"], "all", "{event}");
            assert_eq!(event["data"]["followUpMode"], "one-at-a-time", "{event}");
            break;
        }
    }
}
impl Drop for Rpc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn mode_rejections_overtake_blocked_writes_and_capacity_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut rpc = Rpc::start(dir.path());

    // Each state response confirms the preceding live application while the
    // held settings lock keeps all successful mode responses pending.
    for index in 0..32 {
        let mode = if index == 31 { "one-at-a-time" } else { "all" };
        rpc.send(json!({"type":"set_steering_mode","id":index,"mode":mode}));
        rpc.send(json!({"type":"get_state","id":format!("barrier-{index}")}));
        loop {
            let event = rpc.next();
            assert!(
                !event["id"].is_u64(),
                "write unexpectedly finished: {event}"
            );
            if event["id"] == format!("barrier-{index}") {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["steeringMode"], mode, "{event}");
                break;
            }
        }
    }

    rpc.send(json!({"type":"set_follow_up_mode","id":"invalid","mode":"invalid"}));
    rpc.send(json!({"type":"set_steering_mode","id":"overflow","mode":"all"}));
    let mut rejected = Vec::new();
    while rejected.len() < 2 {
        let event = rpc.next();
        assert!(
            !event["id"].is_u64(),
            "write unexpectedly finished: {event}"
        );
        match event["id"].as_str() {
            Some("invalid") => {
                assert_eq!(event["success"], false, "{event}");
                assert!(
                    event["error"].as_str().unwrap().contains("unknown variant"),
                    "{event}"
                );
                rejected.push("invalid");
            }
            Some("overflow") => {
                assert_eq!(event["success"], false, "{event}");
                assert_eq!(
                    event["error"], "configuration: queue control channel is full or closed",
                    "{event}"
                );
                rejected.push("overflow");
            }
            _ => {}
        }
    }
    assert_eq!(rejected, ["invalid", "overflow"]);
    rpc.send(json!({"type":"get_state","id":"after-reject"}));
    loop {
        let event = rpc.next();
        assert!(
            !event["id"].is_u64(),
            "write unexpectedly finished: {event}"
        );
        if event["id"] == "after-reject" {
            assert_eq!(event["data"]["steeringMode"], "one-at-a-time", "{event}");
            assert_eq!(event["data"]["followUpMode"], "one-at-a-time", "{event}");
            break;
        }
    }

    lock.unlock().unwrap();
    let mut written = Vec::new();
    while written.len() < 32 {
        let event = rpc.next();
        if let Some(id) = event["id"].as_u64() {
            assert_eq!(event["success"], true, "{event}");
            written.push(id);
        }
    }
    assert_eq!(written, (0..32).collect::<Vec<_>>());
    let settings: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["steeringMode"], "one-at-a-time");
    rpc.send(json!({"type":"set_steering_mode","id":"retry","mode":"all"}));
    loop {
        let event = rpc.next();
        if event["id"] == "retry" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    let settings: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["steeringMode"], "all");
}

#[test]
fn mode_writes_are_fifo_and_shutdown_drains_without_blocking_abort() {
    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","id":"same","mode":"all"}));
    rpc.send(json!({"type":"set_steering_mode","id":"same","mode":"one-at-a-time"}));
    rpc.send(json!({"type":"set_follow_up_mode","id":"follow","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"state"}));
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut events = Vec::new();
    while Instant::now() < deadline {
        let event = rpc.next();
        if event["id"] == "state" {
            assert_eq!(event["data"]["steeringMode"], "one-at-a-time", "{event}");
            assert_eq!(event["data"]["followUpMode"], "all", "{event}");
            break;
        }
        events.push(event);
    }
    assert!(
        events
            .iter()
            .all(|event| event["id"] != "same" && event["id"] != "follow"),
        "{events:?}"
    );
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort","id":"abort"}));
    loop {
        let event = rpc.next();
        if event["id"] == "abort" {
            assert_eq!(event["success"], true);
            break;
        }
        events.push(event);
    }
    assert!(events.iter().all(|event| event["id"] != "stop"));
    lock.unlock().unwrap();
    let mut responses = Vec::new();
    loop {
        let event = rpc.next();
        if event["type"] == "response" {
            if event["id"] == "stop" {
                assert_eq!(event["success"], true);
                break;
            }
            if event["id"] == "same" || event["id"] == "follow" {
                assert_eq!(event["success"], true, "{event}");
                responses.push(event["command"].as_str().unwrap().to_owned());
            }
        }
    }
    assert_eq!(
        responses,
        [
            "set_steering_mode",
            "set_steering_mode",
            "set_follow_up_mode"
        ]
    );
    let settings: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["steeringMode"], "one-at-a-time");
    assert_eq!(settings["followUpMode"], "all");
}

#[test]
fn failed_settings_write_reports_error_but_preserves_applied_cache() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("settings.lock")).unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    loop {
        let event = rpc.next();
        if event["id"] == "mode" {
            assert_eq!(event["success"], false, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"get_state","id":"state"}));
    loop {
        let event = rpc.next();
        if event["id"] == "state" {
            assert_eq!(event["data"]["steeringMode"], "all", "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    loop {
        let event = rpc.next();
        if event["id"] == "stop" {
            assert_eq!(event["success"], true);
            break;
        }
    }
}

#[cfg(unix)]
#[test]
fn shutdown_drains_mode_behind_gated_hook_while_abort_is_serviced() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("hook.py");
    std::fs::write(
        &script,
        r##"#!/usr/bin/env python3
import json, os, sys, time
r=json.load(sys.stdin)
if r['type']=='describe':
    result={'id':'gate','dependencies':[],'commands':[],'tools':[],'input_hook':True}
elif r['type']=='input':
    root=os.environ['PI_RS_HOME']
    open(os.path.join(root,'hook-entered'),'w').close()
    while not os.path.exists(os.path.join(root,'hook-release')): time.sleep(0.01)
    result={'action':'handled'}
else: result=None
print(json.dumps({'version':1,'response':{'Ok':result}}))
"##,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(dir.path())
        .env("PI_RS_HOME", dir.path())
        .args([
            "--no-session",
            "--no-trust",
            "--no-mcp",
            "--mode",
            "rpc",
            "--extension",
        ])
        .arg(&script)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, events) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout)
            .lines()
            .map_while(std::result::Result::ok)
        {
            if let Ok(event) = serde_json::from_str(&line)
                && send.send(event).is_err()
            {
                break;
            }
        }
    });
    let mut rpc = Rpc {
        child,
        input: Some(input),
        events,
    };
    rpc.send(json!({"type":"steer","id":"steer","message":"hold"}));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !dir.path().join("hook-entered").exists() {
        assert!(Instant::now() < deadline, "hook did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort","id":"abort"}));
    loop {
        let event = rpc.next();
        if event["id"] == "abort" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    std::fs::write(dir.path().join("hook-release"), "").unwrap();
    let mut seen = Vec::new();
    loop {
        let event = rpc.next();
        if event["type"] == "response" {
            assert_eq!(event["success"], true, "{event}");
            seen.push(event["id"].as_str().unwrap_or_default().to_owned());
            if event["id"] == "stop" {
                break;
            }
        }
    }
    assert_eq!(seen, ["steer", "mode", "stop"]);
}

#[test]
fn persisted_mode_remains_visible_after_new_ephemeral_session() {
    let dir = tempfile::tempdir().unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    loop {
        let event = rpc.next();
        if event["id"] == "mode" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"new_session","id":"new"}));
    loop {
        let event = rpc.next();
        if event["id"] == "new" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"get_state","id":"state"}));
    loop {
        let event = rpc.next();
        if event["id"] == "state" {
            assert_eq!(event["data"]["steeringMode"], "all", "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"set_steering_mode","id":"after-restart","mode":"one-at-a-time"}));
    loop {
        let event = rpc.next();
        if event["id"] == "after-restart" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    loop {
        let event = rpc.next();
        if event["id"] == "stop" {
            break;
        }
    }
}

#[test]
fn shutdown_waits_for_earlier_deferred_modes_and_rejects_later_work() {
    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","id":"one","mode":"all"}));
    rpc.send(json!({"type":"set_steering_mode","id":"two","mode":"one-at-a-time"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"set_follow_up_mode","id":"late","mode":"all"}));
    rpc.send(json!({"type":"abort","id":"abort"}));
    let mut late = false;
    loop {
        let event = rpc.next();
        if event["id"] == "late" {
            assert_eq!(event["success"], false, "{event}");
            late = true;
        }
        if event["id"] == "abort" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(late);
    lock.unlock().unwrap();
    let mut completed = Vec::new();
    loop {
        let event = rpc.next();
        if event["type"] == "response"
            && ["one", "two", "stop"].contains(&event["id"].as_str().unwrap_or_default())
        {
            assert_eq!(event["success"], true, "{event}");
            completed.push(event["id"].as_str().unwrap().to_owned());
            if event["id"] == "stop" {
                break;
            }
        }
    }
    assert_eq!(completed, ["one", "two", "stop"]);
    let settings: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["steeringMode"], "one-at-a-time");
    assert!(settings.get("followUpMode").is_none());
}

#[test]
fn live_session_name_does_not_wait_for_mode_settings_write() {
    use std::io::Read;
    use std::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (release, waiting) = mpsc::channel::<()>();
    let server = std::thread::spawn(move || {
        loop {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let is_post = line.starts_with("POST ");
            let mut length = 0;
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            if !is_post {
                write!(
                    socket,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                continue;
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            let chunk = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"working\"},\"finish_reason\":null}]}\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n", chunk.len(), chunk).unwrap();
            socket.flush().unwrap();
            let _ = waiting.recv_timeout(Duration::from_secs(30));
            break;
        }
    });
    let mut rpc = Rpc::start_with_args(
        dir.path(),
        &["--offline", "--no-skills", "--endpoint", &endpoint],
    );
    rpc.send(json!({"type":"prompt","id":"prompt","message":"hello"}));
    loop {
        let event = rpc.next();
        if event["type"] == "text_delta" || event["assistantMessageEvent"]["type"] == "text_delta" {
            break;
        }
        assert_ne!(
            event["type"], "agent_settled",
            "model did not remain active: {event}"
        );
    }
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"applied"}));
    loop {
        let event = rpc.next();
        if event["id"] == "applied" {
            assert_eq!(event["data"]["steeringMode"], "all");
            assert_eq!(event["data"]["isStreaming"], true);
            break;
        }
    }
    rpc.send(json!({"type":"set_session_name","id":"name","name":"live name"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["id"], "mode", "mode write completed while lock held");
        if event["id"] == "name" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"abort","id":"abort"}));
    loop {
        let event = rpc.next();
        if event["id"] == "abort" {
            assert_eq!(event["success"], true);
            break;
        }
    }
    let _ = release.send(());
    server.join().unwrap();
    lock.unlock().unwrap();
    loop {
        let event = rpc.next();
        if event["id"] == "mode" {
            assert_eq!(event["success"], true);
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    loop {
        if rpc.next()["id"] == "stop" {
            break;
        }
    }
}

#[test]
fn session_transition_waits_for_mode_persistence_and_keeps_abort_live() {
    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"applied"}));
    loop {
        let event = rpc.next();
        if event["id"] == "applied" {
            assert_eq!(event["data"]["steeringMode"], "all");
            break;
        }
    }
    rpc.send(json!({"type":"new_session","id":"new"}));
    rpc.send(json!({"type":"abort","id":"abort"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["id"], "new", "transition must wait: {event}");
        if event["id"] == "abort" {
            assert_eq!(event["success"], true);
            break;
        }
    }
    lock.unlock().unwrap();
    let mut completed = Vec::new();
    while completed.len() < 2 {
        let event = rpc.next();
        if ["mode", "new"].contains(&event["id"].as_str().unwrap_or_default()) {
            assert_eq!(event["success"], true, "{event}");
            completed.push(event["id"].as_str().unwrap().to_owned());
        }
    }
    assert_eq!(completed, ["mode", "new"]);
    rpc.send(json!({"type":"get_state","id":"state"}));
    loop {
        let event = rpc.next();
        if event["id"] == "state" {
            assert_eq!(event["data"]["steeringMode"], "all");
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    loop {
        if rpc.next()["id"] == "stop" {
            break;
        }
    }
}

#[test]
fn settings_wait_behind_mode_without_blocking_abort_or_later_commands() {
    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"applied"}));
    loop {
        let event = rpc.next();
        if event["id"] == "applied" {
            assert_eq!(event["data"]["steeringMode"], "all");
            break;
        }
    }
    rpc.send(json!({"type":"set_auto_retry","id":"setting","enabled":false}));
    rpc.send(json!({"type":"get_state","id":"later"}));
    rpc.send(json!({"type":"abort_retry","id":"abort-retry"}));
    rpc.send(json!({"type":"abort","id":"abort"}));
    let mut cancellations = Vec::new();
    while cancellations.len() < 2 {
        let event = rpc.next();
        assert_ne!(event["id"], "setting", "{event}");
        assert_ne!(event["id"], "later", "{event}");
        if matches!(event["id"].as_str(), Some("abort" | "abort-retry")) {
            assert_eq!(event["success"], true);
            cancellations.push(event["id"].as_str().unwrap().to_owned());
        }
    }
    lock.unlock().unwrap();
    let mut ids = Vec::new();
    while ids.len() < 3 {
        let event = rpc.next();
        if ["mode", "setting", "later"].contains(&event["id"].as_str().unwrap_or_default()) {
            assert_eq!(event["success"], true, "{event}");
            ids.push(event["id"].as_str().unwrap().to_owned());
        }
    }
    assert_eq!(ids[0], "mode");
    assert!(ids.contains(&"setting".to_owned()) && ids.contains(&"later".to_owned()));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    loop {
        if rpc.next()["id"] == "stop" {
            break;
        }
    }
}

#[test]
fn mode_responses_preserve_missing_null_and_duplicate_ids() {
    let dir = tempfile::tempdir().unwrap();
    let mut rpc = Rpc::start(dir.path());
    rpc.send(json!({"type":"set_steering_mode","mode":"all"}));
    rpc.send(json!({"type":"set_steering_mode","id":null,"mode":"one-at-a-time"}));
    rpc.send(json!({"type":"set_follow_up_mode","id":"same","mode":"all"}));
    rpc.send(json!({"type":"set_follow_up_mode","id":"same","mode":"one-at-a-time"}));
    let mut responses = Vec::new();
    while responses.len() < 4 {
        let event = rpc.next();
        if event["type"] == "response"
            && matches!(
                event["command"].as_str(),
                Some("set_steering_mode" | "set_follow_up_mode")
            )
        {
            assert_eq!(event["success"], true, "{event}");
            responses.push(event);
        }
    }
    assert!(responses[0].get("id").is_none());
    assert_eq!(responses[1].get("id"), Some(&Value::Null));
    assert_eq!(responses[2]["id"], "same");
    assert_eq!(responses[3]["id"], "same");
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    loop {
        if rpc.next()["id"] == "stop" {
            break;
        }
    }
}

#[cfg(unix)]
#[test]
fn ui_reply_is_serviced_before_pending_shutdown_drains() {
    use std::io::Read;
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::thread::spawn(move || {
        loop {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let is_post = line.starts_with("POST ");
            let mut length = 0;
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            if !is_post {
                write!(
                    socket,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                continue;
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-ui\",\"type\":\"function\",\"function\":{\"name\":\"ui_gate\",\"arguments\":\"{}\"}}]},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            break;
        }
    });
    let script = dir.path().join("ui.py");
    std::fs::write(&script, r##"#!/usr/bin/env python3
import json, os, sys
if '--pi-rs-extension-v1' in sys.argv:
    r=json.load(sys.stdin)
    d={'id':'ui-gate','dependencies':[],'commands':[],'host_calls':True,'tools':[{'spec':{'name':'ui_gate','description':'Request confirmation','parameters':{'type':'object'}},'execution':'sequential','transactional':True}]}
    result=d if r['type']=='describe' else r.get('request') if r['type']=='before_request' else {'allow':True,'reason':None} if r['type']=='before_tool' else None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame=json.loads(sys.stdin.readline()); r=frame['request']
    if r['type']=='invoke':
        print(json.dumps({'type':'ui','request':{'method':'confirm','title':'Ready','message':'Continue?'}}),flush=True)
        reply=json.loads(sys.stdin.readline())
        # The Rust fixture sends abort when this marker appears. Publish only
        # after closing the file so abort cannot interrupt JSON serialization.
        path=os.path.join(os.environ['PI_RS_HOME'],'ui-reply')
        with open(path+'.tmp','w') as f: json.dump(reply,f)
        os.replace(path+'.tmp',path)
        result={'outcome':{'status':'succeeded','detail':'confirmed'}}
    else: result=None
    print(json.dumps({'type':'complete','response':{'Ok':result}}),flush=True)
"##).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(dir.path())
        .env("PI_RS_HOME", dir.path())
        .args([
            "--no-session",
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--no-skills",
            "--mode",
            "rpc",
            "--endpoint",
        ])
        .arg(&endpoint)
        .arg("--extension")
        .arg(&script)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, events) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout)
            .lines()
            .map_while(std::result::Result::ok)
        {
            if let Ok(event) = serde_json::from_str(&line)
                && send.send(event).is_err()
            {
                break;
            }
        }
    });
    let mut rpc = Rpc {
        child,
        input: Some(input),
        events,
    };
    rpc.send(json!({"type":"prompt","id":"prompt","message":"hello"}));
    let ui = loop {
        let event = rpc.next();
        assert_ne!(
            event["type"], "error",
            "agent failed before UI request: {event}"
        );
        assert_ne!(
            event["type"], "agent_settled",
            "agent stopped before UI request: {event}"
        );
        if event["type"] == "extension_ui_request" {
            break event;
        }
    };
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"extension_ui_response","id":ui["id"],"confirmed":true}));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !dir.path().join("ui-reply").exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    rpc.send(json!({"type":"abort","id":"abort"}));
    lock.unlock().unwrap();
    let mut seen = Vec::new();
    loop {
        let event = rpc.next();
        if event["type"] == "response" {
            if event["id"] != "prompt" {
                assert_eq!(event["success"], true, "{event}");
            }
            seen.push(event["id"].as_str().unwrap_or_default().to_owned());
            if event["id"] == "stop" {
                break;
            }
        }
    }
    assert!(seen.contains(&"abort".into()));
    assert!(seen.contains(&"mode".into()));
    assert_eq!(seen.last().map(String::as_str), Some("stop"));
    let reply: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("ui-reply")).unwrap()).unwrap();
    assert_eq!(reply, json!({"Ok":true}));
}

#[cfg(unix)]
fn selection_hook(root: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let extension = root.join("selection.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
request = json.load(sys.stdin)
result = None
root = pathlib.Path(os.environ["PI_RS_HOME"])
boundary_gate = (root / "gate-boundary").exists()
observer_gate = (root / "gate-observer").exists()
settled_gate = (root / "gate-settled").exists()
def wait_for_release():
    (root / "callback-started").touch()
    while not (root / "release-callback").exists():
        time.sleep(0.02)
if request["type"] == "describe":
    result = {"id":"selection","dependencies":[],"commands":[],"tools":[],
              "lifecycle_hook":True,"model_selection_hook":True,
              "turn_end_boundary_hook":boundary_gate,
              "before_agent_start_hook":(root / "gate-prestart").exists()}
elif request["type"] == "before_agent_start":
    (root / "active-started").touch()
    while not (root / "release-active").exists():
        time.sleep(0.02)
    result = {}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
elif request["type"] == "turn_end_boundary":
    if boundary_gate:
        wait_for_release()
    result = {}
elif request["type"] == "lifecycle" and request["event"]["type"] == "agent_start" and (root / "gate-auto-prestart").exists():
    if not (root / "first-agent-start").exists():
        (root / "first-agent-start").touch()
    else:
        (root / "active-started").touch()
        while not (root / "release-active").exists():
            time.sleep(0.02)
elif request["type"] == "lifecycle" and request["event"]["type"] == "turn_start" and (root / "gate-active").exists():
    (root / "active-started").touch()
    while not (root / "release-active").exists():
        time.sleep(0.02)
elif request["type"] == "lifecycle" and request["event"]["type"] == "turn_end":
    if observer_gate:
        wait_for_release()
elif request["type"] == "lifecycle" and request["event"]["type"] == "agent_settled":
    if settled_gate:
        wait_for_release()
elif request["type"] == "before_tool":
    result = {"allow":True,"reason":None}
elif request["type"] == "lifecycle" and request["event"]["type"] == "thinking_level_select":
    event = request["event"]
    with (root / "selections.jsonl").open("a") as log:
        log.write(json.dumps(event) + "\n")
    if event["level"] == "high":
        while not (root / "release-hook").exists():
            time.sleep(0.02)
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

#[test]
fn rpc_sets_thinking_during_stream_and_uses_it_on_the_next_request() {
    use std::io::Read;
    use std::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        dir.path().join("models.json"),
        json!({"providers":{"fixture":{"api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture","models":[
            {"id":"fixture-thinking","api":"openai-completions","reasoning":true,"thinkingLevelMap":{"low":"low","high":"high"}},
            {"id":"fixture-plain","api":"openai-completions","reasoning":false}
        ]}}})
        .to_string(),
    )
    .unwrap();
    let (release, wait) = mpsc::channel::<()>();
    let (wire, requests) = mpsc::channel();
    let server = std::thread::spawn(move || {
        for turn in 0..5 {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert!(line.starts_with("POST /v1/chat/completions "), "{line}");
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            wire.send(serde_json::from_slice::<Value>(&body).unwrap())
                .unwrap();

            let start = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"working\"},\"finish_reason\":null}]}\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{start}\r\n", start.len()).unwrap();
            socket.flush().unwrap();
            wait.recv_timeout(Duration::from_secs(20)).unwrap();
            // Only the second request finishes without interruption.
            if turn == 1 {
                let end = "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                write!(socket, "{:x}\r\n{end}\r\n0\r\n\r\n", end.len()).unwrap();
            }
        }
    });
    let session = dir.path().join("session.jsonl");
    let args = [
        "--offline",
        "--no-skills",
        "--endpoint",
        &endpoint,
        "--provider",
        "fixture",
        "--model",
        "fixture-thinking",
        "--api-key",
        "loopback-fixture",
        "--thinking",
        "low",
        "--session",
        session.to_str().unwrap(),
    ];
    #[cfg(unix)]
    let extension = selection_hook(dir.path());
    #[cfg(unix)]
    let args = {
        let mut args = args.to_vec();
        args.extend(["--extension", extension.to_str().unwrap()]);
        args
    };
    let mut rpc = Rpc::start_inner(dir.path(), false, &args);
    let response = |rpc: &Rpc, id: &Value| loop {
        let event = rpc.next();
        if event["type"] == "response" && event.get("id") == Some(id) {
            return event;
        }
    };

    rpc.send(json!({"type":"prompt","id":"first","message":"start"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "error", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "text_delta" || event["assistantMessageEvent"]["type"] == "text_delta" {
            break;
        }
    }
    let first = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(first["model"], "fixture-thinking");
    assert_eq!(first["reasoning_effort"], "low");

    let id = json!(17);
    for level in [json!("invalid"), json!(10)] {
        rpc.send(json!({"type":"set_thinking_level","id":id,"level":level}));
        let error = response(&rpc, &id);
        assert_eq!(error["command"], "set_thinking_level");
        assert_eq!(error["success"], false);
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("invalid thinking level"),
            "{error}"
        );
    }
    rpc.send(
        json!({"type":"set_model","id":"busy-model","provider":"fixture","modelId":"fixture-plain"}),
    );
    assert_eq!(response(&rpc, &json!("busy-model"))["success"], false);
    rpc.send(json!({"type":"set_thinking_level","id":id,"level":"max"}));
    let assert_selection = |rpc: &Rpc, id: Value, level: &str| {
        let mut entries = 0;
        let mut changes = 0;
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "agent_settled", "{event}");
            if event["type"] == "entry_appended"
                && event["entry"]["type"] == "thinking_level_change"
            {
                assert_eq!(event["entry"]["thinkingLevel"], level, "{event}");
                entries += 1;
            }
            if event["type"] == "thinking_level_changed" {
                assert_eq!(event["level"], level);
                changes += 1;
            }
            if event["type"] == "response" && event["id"] == id {
                assert_eq!(
                    event,
                    json!({"type":"response","command":"set_thinking_level","id":id,"success":true})
                );
                assert_eq!((entries, changes), (1, 1));
                break;
            }
        }
    };
    assert_selection(&rpc, id.clone(), "high");
    #[cfg(unix)]
    {
        let deadline = Instant::now() + Duration::from_secs(10);
        let hook_log = dir.path().join("selections.jsonl");
        loop {
            let events = std::fs::read_to_string(&hook_log).unwrap_or_default();
            if let Some(event) = events.lines().next() {
                let event: Value = serde_json::from_str(event).unwrap();
                assert_eq!(
                    event,
                    json!({"type":"thinking_level_select","previousLevel":"low","level":"high"})
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "hook did not start while the stream was gated"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    rpc.send(json!({"type":"set_thinking_level","id":"lower","level":"low"}));
    assert_selection(&rpc, json!("lower"), "low");
    rpc.send(json!({"type":"set_thinking_level","id":"raise","level":"high"}));
    assert_selection(&rpc, json!("raise"), "high");
    let snapshot = pi_rs::Session::snapshot(&session).unwrap();
    let levels = snapshot
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            pi_rs::Event::ModelSelected { thinking, .. } => thinking.as_deref(),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(levels.ends_with(&["high", "low", "high"]), "{levels:?}");
    #[cfg(unix)]
    std::fs::write(dir.path().join("release-hook"), "").unwrap();
    rpc.send(json!({"type":"set_thinking_level","id":"duplicate","level":"high"}));
    assert_eq!(
        rpc.next(),
        json!({"type":"response","command":"set_thinking_level","id":"duplicate","success":true})
    );
    rpc.send(json!({"type":"get_state","id":"live"}));
    let live = response(&rpc, &json!("live"));
    assert_eq!(live["data"]["isStreaming"], true);
    assert_eq!(live["data"]["thinkingLevel"], "high");
    assert_eq!(live["data"]["model"]["id"], "fixture-thinking");

    rpc.send(json!({"type":"abort","id":"abort"}));
    let mut saw_aborted_assistant = false;
    loop {
        let event = rpc.next();
        if event["type"] == "message_end" && event["message"]["role"] == "assistant" {
            assert_eq!(event["message"]["thinkingLevel"], "low", "{event}");
            saw_aborted_assistant = true;
        }
        if event["id"] == "abort" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(saw_aborted_assistant);
    release.send(()).unwrap();
    rpc.send(json!({"type":"prompt","id":"second","message":"continue"}));
    let second = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(second["model"], "fixture-thinking");
    assert_eq!(second["reasoning_effort"], "high");
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "text_delta" || event["assistantMessageEvent"]["type"] == "text_delta" {
            break;
        }
    }
    rpc.send(json!({"type":"follow_up","id":"queued","message":"queued follow-up"}));
    assert_eq!(response(&rpc, &json!("queued"))["success"], true);
    rpc.send(json!({"type":"set_thinking_level","id":"next-follow-up","level":"low"}));
    assert_selection(&rpc, json!("next-follow-up"), "low");
    release.send(()).unwrap();
    let follow_up = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(follow_up["reasoning_effort"], "low");
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "message_end" && event["message"]["role"] == "assistant" {
            assert_eq!(event["message"]["thinkingLevel"], "high", "{event}");
        }
        if event["type"] == "message_start"
            && event["message"]["role"] == "assistant"
            && event["message"]["thinkingLevel"] == "low"
        {
            break;
        }
    }
    // Cancel while the follow-up stream is open and a change is pending.
    rpc.send(json!({"type":"set_thinking_level","id":"at-end","level":"high"}));
    rpc.send(json!({"type":"abort","id":"abort-follow-up"}));
    let mut changed = false;
    loop {
        let event = rpc.next();
        if event["type"] == "response" && event["id"] == "at-end" {
            assert_eq!(event["success"], true, "{event}");
            changed = true;
        }
        if event["type"] == "response" && event["id"] == "abort-follow-up" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    if !changed {
        assert_eq!(response(&rpc, &json!("at-end"))["success"], true);
    }
    release.send(()).unwrap();
    assert_eq!(
        pi_rs::Session::snapshot(&session)
            .unwrap()
            .model_selection(),
        Some(("fixture-thinking".into(), Some("high".into()))),
    );

    rpc.send(
        json!({"type":"set_model","id":"idle-model","provider":"fixture","modelId":"fixture-plain"}),
    );
    assert_eq!(response(&rpc, &json!("idle-model"))["success"], true);
    rpc.send(json!({"type":"get_state","id":"plain"}));
    let plain = response(&rpc, &json!("plain"));
    assert_eq!(plain["data"]["model"]["id"], "fixture-plain");
    assert_eq!(plain["data"]["thinkingLevel"], "off");
    rpc.send(json!({"type":"prompt","id":"plain-run","message":"plain model"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "text_delta" || event["assistantMessageEvent"]["type"] == "text_delta" {
            break;
        }
    }
    let plain_wire = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(plain_wire["model"], "fixture-plain");
    assert!(plain_wire.get("reasoning_effort").is_none());
    let record_count = pi_rs::Session::snapshot(&session).unwrap().records().len();
    rpc.send(json!({"type":"set_thinking_level","id":"unsupported","level":"max"}));
    assert_eq!(
        rpc.next(),
        json!({"type":"response","command":"set_thinking_level","id":"unsupported","success":true})
    );
    assert_eq!(
        pi_rs::Session::snapshot(&session).unwrap().records().len(),
        record_count
    );
    rpc.send(json!({"type":"abort","id":"abort-plain"}));
    assert_eq!(response(&rpc, &json!("abort-plain"))["success"], true);
    release.send(()).unwrap();
    rpc.send(json!({"type":"set_model","id":"think-model","provider":"fixture","modelId":"fixture-thinking"}));
    assert_eq!(response(&rpc, &json!("think-model"))["success"], true);
    rpc.send(json!({"type":"prompt","id":"third","message":"shutdown race"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "text_delta" || event["assistantMessageEvent"]["type"] == "text_delta" {
            break;
        }
    }
    assert_eq!(
        requests.recv_timeout(Duration::from_secs(10)).unwrap()["model"],
        "fixture-thinking"
    );
    rpc.send(json!({"type":"set_thinking_level","id":"before-stop","level":"low"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    assert_eq!(response(&rpc, &json!("before-stop"))["success"], true);
    assert_eq!(response(&rpc, &json!("stop"))["success"], true);
    release.send(()).unwrap();
    server.join().unwrap();
    assert!(rpc.child.wait().unwrap().success());
    assert_eq!(
        pi_rs::Session::snapshot(&session)
            .unwrap()
            .model_selection(),
        Some(("fixture-thinking".into(), Some("low".into()))),
    );
}

#[cfg(unix)]
#[test]
fn rpc_journals_thinking_while_a_tool_is_blocked() {
    use std::io::Read;
    use std::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        dir.path().join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-thinking","reasoning":true,"thinkingLevelMap":{"low":"low","high":"high"}}]
        }}}).to_string(),
    ).unwrap();
    let (wire, requests) = mpsc::channel();
    let server = std::thread::spawn(move || {
        for turn in 0..3 {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert!(line.starts_with("POST /v1/chat/completions "), "{line}");
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            wire.send(serde_json::from_slice::<Value>(&body).unwrap())
                .unwrap();
            let (delta, finish) = if turn == 1 {
                (json!({"content":"tool finished"}), "stop")
            } else {
                let command = format!(
                    "touch tool-started-{turn}; while [ ! -f tool-release-{turn} ]; do sleep 0.02; done; echo released"
                );
                (
                    json!({"tool_calls":[{"index":0,"id":format!("call-{turn}"),"type":"function",
                    "function":{"name":"bash","arguments":json!({"command":command}).to_string()}}]}),
                    "tool_calls",
                )
            };
            let chunk = json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let end = json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}]});
            let events = format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        }
    });
    let session = dir.path().join("session.jsonl");
    let extension = selection_hook(dir.path());
    let mut rpc = Rpc::start_inner(
        dir.path(),
        false,
        &[
            "--offline",
            "--no-skills",
            "--tool-timeout-secs",
            "30",
            "--endpoint",
            &endpoint,
            "--provider",
            "fixture",
            "--model",
            "fixture-thinking",
            "--thinking",
            "low",
            "--session",
            session.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    let wait_file = |rpc: &Rpc, name: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dir.path().join(name).exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {name}: {:?}",
                rpc.events
                    .try_iter()
                    .filter(|e| matches!(
                        e["type"].as_str(),
                        Some("error" | "tool_execution_end" | "extension_error" | "agent_end")
                    ))
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    rpc.send(json!({"type":"prompt","id":"first","message":"run the tool"}));
    assert_eq!(
        requests.recv_timeout(Duration::from_secs(10)).unwrap()["reasoning_effort"],
        "low"
    );
    wait_file(&rpc, "tool-started-0");
    rpc.send(json!({"type":"set_thinking_level","id":"live","level":"high"}));
    rpc.send(json!({"type":"get_state","id":"state"}));
    let mut recorded = false;
    let mut acknowledged = false;
    let mut original_assistant = false;
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "tool_execution_end", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "message_end" && event["message"]["role"] == "assistant" {
            assert_eq!(event["message"]["thinkingLevel"], "low", "{event}");
            original_assistant = true;
        }
        if event["type"] == "entry_appended"
            && event["entry"]["type"] == "thinking_level_change"
            && event["entry"]["thinkingLevel"] == "high"
        {
            recorded = true;
        }
        if event["type"] == "response" && event["id"] == "live" {
            assert!(recorded && original_assistant);
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(
                pi_rs::Session::snapshot(&session)
                    .unwrap()
                    .model_selection(),
                Some(("fixture-thinking".into(), Some("high".into())))
            );
            acknowledged = true;
        }
        if event["type"] == "response" && event["id"] == "state" {
            assert!(acknowledged);
            assert_eq!(event["data"]["isStreaming"], true, "{event}");
            assert_eq!(event["data"]["thinkingLevel"], "high", "{event}");
            break;
        }
    }
    wait_file(&rpc, "selections.jsonl");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = std::fs::read_to_string(dir.path().join("selections.jsonl")).unwrap();
        if let Some(event) = log
            .lines()
            .find_map(|line| serde_json::from_str::<Value>(line).ok())
        {
            assert_eq!(
                event,
                json!({"type":"thinking_level_select","previousLevel":"low","level":"high"})
            );
            break;
        }
        assert!(Instant::now() < deadline, "hook did not log its selection");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    std::fs::write(dir.path().join("release-hook"), "").unwrap();
    std::fs::write(dir.path().join("tool-release-0"), "").unwrap();
    let next = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(next["reasoning_effort"], "high");
    assert!(
        next["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "tool")
    );
    loop {
        if rpc.next()["type"] == "agent_settled" {
            break;
        }
    }

    rpc.send(json!({"type":"prompt","id":"last","message":"run another tool"}));
    assert_eq!(
        requests.recv_timeout(Duration::from_secs(10)).unwrap()["reasoning_effort"],
        "high"
    );
    wait_file(&rpc, "tool-started-2");
    rpc.send(json!({"type":"set_thinking_level","id":"before-stop","level":"low"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    let mut picked = false;
    loop {
        let event = rpc.next();
        if event["type"] == "response" && event["id"] == "before-stop" {
            assert_eq!(event["success"], true, "{event}");
            picked = true;
        }
        if event["type"] == "response" && event["id"] == "stop" {
            assert!(picked);
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(rpc.child.wait().unwrap().success());
    assert!(!dir.path().join("tool-release-2").exists());
    assert_eq!(
        pi_rs::Session::snapshot(&session)
            .unwrap()
            .model_selection(),
        Some(("fixture-thinking".into(), Some("low".into())))
    );
    server.join().unwrap();
}

fn read_loopback_request(listener: &std::net::TcpListener) -> (std::net::TcpStream, Value) {
    use std::io::Read;
    let (socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let mut length = 0;
    loop {
        line.clear();
        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).unwrap();
    (
        reader.into_inner(),
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn write_loopback_response(mut socket: std::net::TcpStream, status: &str, mime: &str, body: &str) {
    let _ = write!(
        socket,
        "HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}

#[cfg(unix)]
fn mcp_selection_usage_hook(root: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let extension = root.join("mcp-selection-usage.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys
if "--pi-rs-extension-v1" in sys.argv:
    request = json.load(sys.stdin)
    result = None
    if request["type"] == "describe":
        result = {"id":"mcp-selection-usage","dependencies":[],"commands":[],"tools":[],
                  "lifecycle_hook":True,"model_selection_hook":True,"lifecycle_host_calls":True}
    elif request["type"] in ("context", "before_request"):
        result = request["request"]
    print(json.dumps({"version":1,"response":{"Ok":result}}))
else:
    frame = json.loads(sys.stdin.readline())
    event = frame["request"]["event"]
    if event["type"] == "thinking_level_select":
        assert event == {"type":"thinking_level_select","previousLevel":"low","level":"high"}, event
        assert frame["has_usage_records"]
        usage = {"input":2,"output":3,"cacheRead":0,"cacheWrite":0,"totalTokens":5,
                 "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
        record = {"kind":"fixture","provider":"fixture","model":"child",
                  "note":"thinking during MCP discovery","usage":usage}
        print(json.dumps({"type":"append_usage","record":record}), flush=True)
        assert json.loads(sys.stdin.readline()) == {"Ok":None}
        (pathlib.Path(os.environ["PI_RS_HOME"]) / "usage-acknowledged").touch()
    print(json.dumps({"type":"complete","response":{"Ok":None}}), flush=True)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

#[test]
fn rpc_thinking_and_shutdown_during_mcp_catalog_refresh() {
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Direct exposure makes the first prompt wait for initial discovery.
    // Without list-change subscriptions, each later boundary refreshes the catalog.
    for (gate, pipelined_shutdown, startup_deadline) in [
        (2, false, false),
        (3, false, false),
        (4, false, false),
        (4, true, false),
        (2, false, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mcp = TcpListener::bind("127.0.0.1:0").unwrap();
        let model = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1/chat/completions", model.local_addr().unwrap());
        std::fs::write(
            dir.path().join("mcp.json"),
            json!({"mcpServers":{"fixture":{
                "url":format!("http://{}/mcp",mcp.local_addr().unwrap()),
                "oauth":false,"timeout":60,"exposure":"direct"
            }}})
            .to_string(),
        )
        .unwrap();
        std::fs::write(dir.path().join("models.json"), json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-thinking","reasoning":true,"thinkingLevelMap":{"low":"low","high":"high"}}]
        }}}).to_string()).unwrap();
        let (blocked, waiting) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let posts = Arc::new(AtomicUsize::new(0));
        let model_posts = posts.clone();
        let resume = gate == 3;
        let completes = resume || startup_deadline;
        // The deadline case keeps tools/list blocked through the tool turn.
        let read_content = "built-in read after MCP deadline";
        if startup_deadline {
            std::fs::write(dir.path().join("fixture.txt"), read_content).unwrap();
        }
        let model_thread = (gate == 4 || completes).then(|| std::thread::spawn(move || {
            let (mut socket, input) = read_loopback_request(&model);
            assert_eq!(input["reasoning_effort"], if resume { "high" } else { "low" });
            if completes {
                let expected = if resume {
                    "mcp__fixture__updated"
                } else {
                    "mcp__fixture__sample"
                };
                assert!(
                    input["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|tool| tool["function"]["name"] == expected),
                    "missing MCP tool {expected} from model request: {input}"
                );
                if startup_deadline {
                    let chunk = json!({"choices":[{"index":0,"delta":{"tool_calls":[{
                        "index":0,"id":"read-after-startup","type":"function",
                        "function":{"name":"read","arguments":json!({"path":"fixture.txt"}).to_string()}
                    }]}, "finish_reason":null}]});
                    let end = json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]});
                    write_loopback_response(
                        socket,
                        "200 OK",
                        "text/event-stream",
                        &format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
                    );
                    let (next_socket, next) = read_loopback_request(&model);
                    assert!(
                        next["messages"].as_array().unwrap().iter().any(|message| {
                            message["role"] == "tool"
                                && message["tool_call_id"] == "read-after-startup"
                                && message["content"].to_string().contains(read_content)
                        }),
                        "missing read result from the next model request: {next}"
                    );
                    socket = next_socket;
                }
                write_loopback_response(socket, "200 OK", "text/event-stream", concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"updated\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                ));
                return;
            }
            model_posts.fetch_add(1, Ordering::SeqCst);
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{\\\"command\\\":\\\"echo ok\\\"}\"}}]},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n"
                ),
            );
        }));
        let mcp_thread = std::thread::spawn(move || {
            let mut lists = 0;
            loop {
                let (socket, input) = read_loopback_request(&mcp);
                let result = match input["method"].as_str() {
                    Some("initialize") => {
                        json!({"protocolVersion":input["params"]["protocolVersion"],"capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}})
                    }
                    Some("tools/list") => {
                        lists += 1;
                        if lists == gate {
                            blocked.send(posts.load(Ordering::SeqCst)).unwrap();
                            if released.recv_timeout(Duration::from_secs(15)).is_err() || !resume {
                                break;
                            }
                        }
                        let name = if lists == gate && resume {
                            "updated"
                        } else {
                            "sample"
                        };
                        json!({"tools":[{"name":name,"description":"Example","inputSchema":{"type":"object"}}]})
                    }
                    _ => {
                        write_loopback_response(socket, "202 Accepted", "application/json", "");
                        continue;
                    }
                };
                write_loopback_response(
                    socket,
                    "200 OK",
                    "application/json",
                    &json!({"jsonrpc":"2.0","id":input["id"],"result":result}).to_string(),
                );
                if lists == gate {
                    break;
                }
            }
        });
        let session = dir.path().join("session.jsonl");
        #[cfg(unix)]
        let extension = (!pipelined_shutdown && !startup_deadline)
            .then(|| mcp_selection_usage_hook(dir.path()));
        #[cfg(not(unix))]
        let extension: Option<std::path::PathBuf> = None;
        let mut args = vec![
            "--offline",
            "--no-skills",
            "--endpoint",
            &endpoint,
            "--provider",
            "fixture",
            "--model",
            "fixture-thinking",
            "--thinking",
            "low",
            "--session",
            session.to_str().unwrap(),
        ];
        if startup_deadline {
            args.extend(["--model-timeout-secs", "2"]);
        }
        if let Some(extension) = &extension {
            args.extend([
                "--tool-timeout-secs",
                "1",
                "--extension",
                extension.to_str().unwrap(),
            ]);
        }
        let mut rpc = Rpc::start_configured(dir.path(), false, true, &args);
        rpc.send(json!({"type":"prompt","id":"prompt","message":"run a tool"}));
        let count = waiting
            .recv_timeout(Duration::from_secs(20))
            .unwrap_or_else(|error| {
                panic!(
                    "MCP listing {gate}, startup deadline {startup_deadline} did not reach gate: {error}; {:?}",
                    rpc.events
                        .try_iter()
                        .filter(|e| e["type"] == "error")
                        .collect::<Vec<_>>()
                )
            });
        assert_eq!(
            count,
            usize::from(gate == 4),
            "unexpected model dispatch count for listing {gate}"
        );
        if extension.is_some() {
            // An unrelated write is already queued when the selection hook asks to record usage.
            rpc.send(json!({"type":"set_session_name","id":"rename","name":"wait for MCP"}));
        }
        if !startup_deadline {
            rpc.send(json!({"type":"set_thinking_level","id":"thinking","level":"high"}));
        }
        if pipelined_shutdown {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        }
        let wait_limit = if startup_deadline {
            Duration::from_millis(3500)
        } else {
            Duration::from_secs(5)
        };
        let deadline = Instant::now() + wait_limit;
        let mut thinking = false;
        let mut saved = false;
        let mut usage_appended = false;
        let mut answered = false;
        let mut read_completed = false;
        let mut last_message = Value::Null;
        let mut check_usage = extension.is_some();
        let result = loop {
            let event = match rpc
                .events
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(event) => event,
                Err(error) => break Err(error),
            };
            if event["type"] == "entry_appended"
                && event["entry"]["type"] == "thinking_level_change"
                && event["entry"]["thinkingLevel"] == "high"
            {
                saved = true;
            }
            if event["type"] == "response" && event["id"] == "thinking" {
                assert_eq!(event["success"], true, "{event}");
                assert!(saved, "selection acknowledged before it was recorded");
                thinking = true;
                if extension.is_none() {
                    if resume {
                        release.send(()).unwrap();
                    } else if !pipelined_shutdown {
                        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
                    }
                }
            }
            if event["id"] == "prompt" && completes {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "started", "{event}");
            }
            if event["type"] == "message_end"
                || event["type"] == "error"
                || event["type"] == "extension_error"
            {
                last_message = event.clone();
            }
            answered |= event["type"] == "message_end"
                && event["message"]["role"] == "assistant"
                && event["message"]["content"]
                    .as_array()
                    .is_some_and(|content| content.iter().any(|block| block["text"] == "updated"));
            if startup_deadline && event["type"] == "tool_execution_end" {
                assert_eq!(event["toolCallId"], "read-after-startup", "{event}");
                assert_eq!(event["toolName"], "read", "{event}");
                assert_eq!(event["isError"], false, "{event}");
                read_completed = true;
            }
            if check_usage {
                assert_ne!(event["type"], "extension_error", "{event}");
                assert_ne!(
                    event["id"], "rename",
                    "rename overtook MCP discovery: {event}"
                );
                if gate == 2 {
                    assert_ne!(event["id"], "prompt", "prompt left MCP discovery: {event}");
                }
                assert_ne!(event["type"], "agent_settled", "{event}");
                usage_appended |= event["type"] == "entry_appended"
                    && event["entry"]["type"] == "usage"
                    && event["entry"]["note"] == "thinking during MCP discovery";
                if thinking && usage_appended {
                    let acknowledged = dir.path().join("usage-acknowledged");
                    while !acknowledged.exists() {
                        assert!(
                            Instant::now() < deadline,
                            "append_usage was not acknowledged"
                        );
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    let journal = pi_rs::Session::snapshot(&session).unwrap();
                    assert_eq!(
                        journal.name(),
                        None,
                        "rename was persisted before MCP finished"
                    );
                    assert_eq!(thinking_mcp_usage_count(&journal), 1);
                    check_usage = false;
                    if resume {
                        release.send(()).unwrap();
                    } else {
                        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
                    }
                }
            }
            if completes && event["type"] == "agent_settled" {
                assert!(thinking || startup_deadline, "{event}");
                assert!(
                    answered,
                    "MCP listing {gate}, startup deadline {startup_deadline}, read completed {read_completed} settled without the model answer: {event}, last message {last_message}"
                );
                assert!(!startup_deadline || read_completed, "read did not complete");
                assert_eq!(event["aborted"], false, "{event}");
                rpc.send(json!({"type":"shutdown","id":"shutdown"}));
            }
            if event["type"] == "response" && event["id"] == "shutdown" {
                assert!(thinking || startup_deadline, "shutdown overtook selection");
                assert!(!check_usage, "shutdown overtook the usage acknowledgement");
                assert_eq!(event["success"], true, "{event}");
                break Ok(());
            }
        };
        let _ = release.send(());
        mcp_thread.join().unwrap();
        assert!(
            result.is_ok(),
            "MCP listing {gate} held thinking or shutdown: {result:?}, thinking={thinking}"
        );
        if let Some(model_thread) = model_thread {
            model_thread.join().unwrap();
        }
        assert!(rpc.child.wait().unwrap().success());
        let journal = pi_rs::Session::snapshot(&session).unwrap();
        assert_eq!(
            journal.model_selection().unwrap().1.as_deref(),
            Some(if startup_deadline { "low" } else { "high" })
        );
        if extension.is_some() {
            assert_eq!(thinking_mcp_usage_count(&journal), 1);
            if resume {
                assert_eq!(journal.name(), Some("wait for MCP"));
            }
        }
    }
}

fn thinking_mcp_usage_count(journal: &pi_rs::Session) -> usize {
    journal
        .records()
        .iter()
        .filter(|entry| {
            matches!(&entry.event, pi_rs::Event::UsageRecorded { record }
                if record.note.as_deref() == Some("thinking during MCP discovery"))
        })
        .count()
}

#[cfg(unix)]
#[test]
fn rpc_thinking_is_acknowledged_during_turn_end_hooks() {
    check_thinking_during_turn_end("gate-boundary", false);
    check_thinking_during_turn_end("gate-observer", false);
}

#[cfg(unix)]
#[test]
fn rpc_shutdown_cancels_a_blocked_structural_turn_end_hook() {
    check_thinking_during_turn_end("gate-boundary", true);
}

#[cfg(unix)]
struct PausedWorker(i32);

#[cfg(unix)]
impl Drop for PausedWorker {
    fn drop(&mut self) {
        unsafe { libc::kill(self.0, libc::SIGCONT) };
    }
}

#[cfg(unix)]
fn pause_rpc_worker(rpc: &Rpc) -> PausedWorker {
    let children = Command::new("pgrep")
        .arg("-P")
        .arg(rpc.child.id().to_string())
        .output()
        .unwrap();
    assert!(children.status.success());
    let pid: i32 = std::str::from_utf8(&children.stdout)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    PausedWorker(pid)
}

#[cfg(unix)]
fn assert_abort_response(event: &Value, id: Value) {
    let mut expected = json!({"type":"response","command":"abort","success":true});
    if id != json!("missing") {
        expected["id"] = id;
    }
    assert_eq!(*event, expected);
}

#[cfg(unix)]
fn queue_active_aborts(rpc: &mut Rpc) {
    let paused = pause_rpc_worker(rpc);
    rpc.send(json!({"type":"abort","id":"first"}));
    rpc.send(json!({"type":"abort","id":null}));
    rpc.send(json!({"type":"abort"}));
    rpc.send(json!({"type":"probe","id":"barrier"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["command"], "abort", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["id"] == "barrier" {
            assert_eq!(event["success"], false, "{event}");
            break;
        }
    }
    drop(paused);
}

#[cfg(unix)]
#[test]
fn aborts_during_active_run_wait_while_settled_hook_aborts_reply_immediately() {
    let (dir, mut rpc, _, server) = rpc_at_gated_lifecycle_callback("gate-active");
    queue_active_aborts(&mut rpc);
    wait_for_callback_file(
        dir.path(),
        "gate-settled",
        "callback-started",
        Duration::from_secs(45),
    );

    rpc.send(json!({"type":"abort","id":"during-settled"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["command"] == "abort" {
            assert_abort_response(&event, json!("during-settled"));
            break;
        }
    }
    std::fs::write(dir.path().join("release-callback"), "").unwrap();
    let mut settled = false;
    let mut replies = Vec::new();
    loop {
        let event = rpc.next();
        if event["type"] == "agent_settled" {
            settled = true;
        }
        if event["command"] == "abort" {
            assert!(settled, "{event}");
            replies.push(event);
            if replies.len() == 3 {
                break;
            }
        }
    }
    assert_abort_response(&replies[0], json!("first"));
    assert_abort_response(&replies[1], Value::Null);
    assert_abort_response(&replies[2], json!("missing"));

    rpc.send(json!({"type":"abort","id":"after-settled"}));
    loop {
        let event = rpc.next();
        if event["command"] == "abort" {
            assert_abort_response(&event, json!("after-settled"));
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[test]
fn abort_cancels_automatically_resumed_queued_input() {
    for kind in ["follow_up", "steer"] {
        let dir = tempfile::tempdir().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        std::fs::write(
            dir.path().join("models.json"),
            json!({"providers":{"fixture":{
                "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
                "models":[{"id":"fixture-model"}]
            }}})
            .to_string(),
        )
        .unwrap();
        let (started, starts) = mpsc::channel();
        let (release_first, first) = mpsc::channel();
        let (release_second, second) = mpsc::channel();
        let server = std::thread::spawn(move || {
            for (turn, release) in [(1, first), (2, second)] {
                let (mut socket, _) = read_loopback_request(&listener);
                write!(socket, concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                    "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"working\"}},\"finish_reason\":null}}]}}\n\n"
                )).unwrap();
                socket.flush().unwrap();
                started.send(turn).unwrap();
                release.recv_timeout(Duration::from_secs(40)).unwrap();
                let _ = write!(
                    socket,
                    "data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
                );
            }
        });
        let session = dir.path().join("session.jsonl");
        let mut rpc = Rpc::start_inner(
            dir.path(),
            false,
            &[
                "--offline",
                "--no-skills",
                "--endpoint",
                &endpoint,
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                session.to_str().unwrap(),
            ],
        );
        rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
        assert_eq!(starts.recv_timeout(Duration::from_secs(40)).unwrap(), 1);
        rpc.send(json!({"type":kind,"id":"queued","message":"queued input"}));
        loop {
            let event = rpc.next();
            if event["id"] == "queued" {
                assert_eq!(event["success"], true, "{kind}: {event}");
                break;
            }
        }
        rpc.send(json!({"type":"abort","id":"first-abort"}));
        loop {
            let event = rpc.next();
            if event["id"] == "first-abort" {
                assert_eq!(event["success"], true, "{kind}: {event}");
                break;
            }
        }
        release_first.send(()).unwrap();
        assert_eq!(starts.recv_timeout(Duration::from_secs(40)).unwrap(), 2);
        rpc.send(json!({"type":"abort","id":"second-abort"}));
        let mut aborted = false;
        loop {
            let event = rpc.next();
            if event["type"] == "agent_settled" {
                assert_eq!(event["aborted"], true, "{kind}: {event}");
                aborted = true;
            }
            if event["id"] == "second-abort" {
                assert!(aborted, "{kind}: {event}");
                assert_eq!(event["success"], true, "{kind}: {event}");
                break;
            }
        }
        // The server has not released the second response, so settlement
        // proves cancellation interrupted the live model request.
        release_second.send(()).unwrap();
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        while rpc.next()["id"] != "shutdown" {}
        assert!(rpc.child.wait().unwrap().success());
        server.join().unwrap();
    }
}

#[cfg(unix)]
#[test]
fn abort_cancels_queued_run_during_prestart() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("gate-auto-prestart"), "").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        dir.path().join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-model"}]
        }}})
        .to_string(),
    )
    .unwrap();
    let (started, starts) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = read_loopback_request(&listener);
        write!(socket, concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"working\"}},\"finish_reason\":null}}]}}\n\n"
        )).unwrap();
        socket.flush().unwrap();
        started.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(40)).unwrap();
    });
    let extension = selection_hook(dir.path());
    let session = dir.path().join("session.jsonl");
    let mut rpc = Rpc::start_inner(
        dir.path(),
        false,
        &[
            "--offline",
            "--no-skills",
            "--endpoint",
            &endpoint,
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            session.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    starts.recv_timeout(Duration::from_secs(40)).unwrap();
    rpc.send(json!({"type":"follow_up","id":"queued","message":"queued input"}));
    while rpc.next()["id"] != "queued" {}
    rpc.send(json!({"type":"abort","id":"first-abort"}));
    while rpc.next()["id"] != "first-abort" {}
    release.send(()).unwrap();

    wait_for_callback_file(
        dir.path(),
        "gate-auto-prestart",
        "active-started",
        Duration::from_secs(40),
    );
    rpc.send(json!({"type":"abort","id":"prestart-abort"}));
    let mut settled = false;
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "request", "{event}");
        if event["type"] == "agent_settled" {
            assert_eq!(event["aborted"], true, "{event}");
            settled = true;
        }
        if event["id"] == "prestart-abort" {
            assert!(settled, "{event}");
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(!dir.path().join("release-active").exists());
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn rpc_worker_start_streams_custom_entries_and_usage_in_commit_order() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    {
        let mut session = pi_rs::Session::open(&journal).unwrap();
        session.set_working_directory(root.path()).unwrap();
        for kind in ["fixture", "other"] {
            session
                .append_custom_entry(pi_rs::CustomEntry {
                    custom_type: kind.to_owned(),
                    data: Some(json!(1)),
                })
                .unwrap();
        }
    }
    let extension = root.path().join("startup.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    result = None
    if request['type'] == 'describe':
        result = {'id':'startup','dependencies':[],'commands':[],'tools':[],
                  'lifecycle_hook':True,'session_lifecycle_hook':True,'lifecycle_host_calls':True,
                  'resource_discovery_hook':True}
    elif request['type'] == 'discover_resources':
        result = {'skillPaths':[],'promptPaths':[],'themePaths':[]}
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame = json.loads(sys.stdin.readline())
    def call(**data):
        print(json.dumps(data),flush=True)
        return json.loads(sys.stdin.readline())['Ok']
    def read():
        return [row['entry']['data'] for row in call(type='list_custom_entries',custom_type='fixture')]
    if frame['request']['event']['type'] == 'session_start':
        assert frame['has_custom_entries'] and frame['has_custom_entry_read']
        assert not frame['has_ui'] and not frame['has_custom_messages']
        reason = frame['request']['event']['reason']
        previous = read()
        if reason == 'startup':
            assert previous == [1]
            value = 2
        else:
            value = {'reason':reason,'previous':previous}
        assert call(type='append_entry',entry={'customType':'fixture','data':value}) is None
        if reason == 'resume':
            assert frame['has_usage_records']
            usage = {'input':1,'output':0,'cacheRead':0,'cacheWrite':0,'totalTokens':1,
                     'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}
            record = {'kind':'lifecycle','provider':'fixture','model':'child','note':'resume','usage':usage}
            assert call(type='append_usage',record=record) is None
        assert read() == previous + [value]
        import pathlib
        pathlib.Path(__file__).with_suffix('.ok').touch()
    print(json.dumps({'type':'complete','response':{'Ok':None}}),flush=True)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut rpc = Rpc::start_inner(
        root.path(),
        false,
        &[
            "--offline",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    // A read as the very first command must include session_start writes.
    let mut streamed = Vec::new();
    for command in ["get_entries", "get_commands", "get_messages"] {
        rpc.send(json!({"id":command,"type":command}));
        loop {
            let event = rpc.next();
            if event["type"] == "entry_appended" && event["entry"]["customType"] == "fixture" {
                streamed.push(event["entry"].clone());
            }
            assert_ne!(event["type"], "extension_error", "{event}");
            if event["id"] != command {
                continue;
            }
            assert_eq!(event["success"], true, "{event}");
            match command {
                "get_commands" => {
                    assert!(extension.with_extension("ok").exists());
                    assert_eq!(streamed.len(), 1, "{streamed:?}");
                    assert_eq!(streamed[0]["data"], 2);
                }
                "get_entries" => {
                    assert_eq!(streamed.len(), 1, "{streamed:?}");
                    let entries: Vec<_> = event["data"]["entries"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|e| e["customType"] == "fixture")
                        .collect();
                    assert_eq!(entries.len(), 2);
                    assert_eq!(entries[0]["data"], 1);
                    assert_eq!(entries[1], &streamed[0]);
                }
                _ => assert_eq!(event["data"]["messages"], json!([])),
            }
            break;
        }
    }
    assert_eq!(streamed.len(), 1);
    // The idle worker has not retained a journal lock.
    drop(pi_rs::Session::open_existing(&journal).unwrap());

    // The inactive branch must not leak into the replacement's startup hook.
    let target = root.path().join("resume.jsonl");
    let entry_id = {
        let mut session = pi_rs::Session::open(&target).unwrap();
        session.set_working_directory(root.path()).unwrap();
        let fixture = |value| pi_rs::CustomEntry {
            custom_type: "fixture".to_owned(),
            data: Some(json!(value)),
        };
        session.append_custom_entry(fixture(3)).unwrap();
        let branch = session.head();
        session.append_custom_entry(fixture(99)).unwrap();
        session.checkout(branch).unwrap();
        session
            .append_user_with_images("fork here".into(), vec![], None)
            .unwrap();
        session.head().to_string()
    };
    let new_entry = json!({"reason":"new","previous":[]});
    for (request, expected) in [
        (json!({"type":"new_session"}), new_entry.clone()),
        (
            json!({"type":"clone"}),
            json!({"reason":"fork","previous":[new_entry]}),
        ),
        (
            json!({"type":"switch_session","sessionPath":target}),
            json!({"reason":"resume","previous":[3]}),
        ),
        (
            json!({"type":"fork","entryId":entry_id}),
            json!({"reason":"fork","previous":[3]}),
        ),
    ] {
        let mut request = request;
        let command = request["type"].clone();
        request["id"] = command.clone();
        rpc.send(request);
        rpc.send(json!({"type":"get_entries","id":"after-start"}));
        let mut seen = Vec::new();
        let mut responded = false;
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "worker_session_started", "{event}");
            assert_ne!(event["type"], "extension_error", "{event}");
            if event["type"] == "entry_appended"
                && (event["entry"]["customType"] == "fixture" || event["entry"]["type"] == "usage")
            {
                assert!(!responded, "{command} received a late entry: {event}");
                seen.push(event["entry"].clone());
            }
            if event["id"] == command {
                assert!(!responded);
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["cancelled"], false, "{event}");
                if command == "switch_session" {
                    assert_eq!(seen.len(), 2, "{command} {seen:?}");
                    assert_eq!(seen[1]["type"], "usage");
                    assert_eq!(seen[1]["note"], "resume");
                    assert_eq!(seen[1]["parentId"], seen[0]["id"]);

                    // The response follows both durable writes and the release of the writer.
                    let session = pi_rs::Session::open_existing(&target).unwrap();
                    let [.., custom, usage] = session.records() else {
                        panic!("missing startup records");
                    };
                    assert!(matches!(
                        &custom.event,
                        pi_rs::Event::CustomEntry { entry } if entry.data.as_ref() == Some(&expected)
                    ));
                    assert!(matches!(
                        &usage.event,
                        pi_rs::Event::UsageRecorded { record }
                            if record.note.as_deref() == Some("resume") && record.usage.input == 1
                    ));
                    assert_eq!(usage.parent, Some(custom.id));
                    assert_eq!(seen[1]["id"], usage.id.to_string());
                } else {
                    assert_eq!(seen.len(), 1, "{command} {seen:?}");
                }
                assert_eq!(seen[0]["data"], expected, "{command}");
                responded = true;
            }
            if event["id"] == "after-start" {
                assert!(responded, "{command} {event}");
                assert_eq!(event["success"], true, "{event}");
                let entries = event["data"]["entries"].as_array().unwrap();
                assert!(
                    entries
                        .iter()
                        .filter(|entry| seen.contains(entry))
                        .eq(&seen),
                    "{command} {event}"
                );
                break;
            }
        }
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "worker_session_started");
        assert_ne!(event["entry"]["customType"], "fixture");
        if event["id"] == "shutdown" {
            break;
        }
    }
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn rpc_worker_start_finds_extensions_only_in_the_destination() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join("destination");
    let extensions = project.join(".pi/extensions");
    std::fs::create_dir_all(&extensions).unwrap();
    let source = root.path().join("source.jsonl");
    let target = root.path().join("target.jsonl");
    for (path, workspace) in [(&source, root.path()), (&target, project.as_path())] {
        pi_rs::Session::open(path)
            .unwrap()
            .set_working_directory(workspace)
            .unwrap();
    }
    let extension = extensions.join("marker");
    std::fs::write(&extension,r#"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    result = dict(id='marker',dependencies=[],tools=[],commands=[],lifecycle_hook=True,
                  session_lifecycle_hook=True,lifecycle_host_calls=True,
                  dynamic_tool_registration_v1=True) if request['type']=='describe' else None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame = json.loads(sys.stdin.readline())
    def call(**data):
        print(json.dumps(data), flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok': None}
    event = frame['request']['event']
    if event['type']=='session_start':
        assert event['reason']=='resume' and event['previousSessionFile'].endswith('source.jsonl')
        assert frame['has_custom_entries'] and frame['has_tool_registration']
        call(type='append_entry',entry={'customType':'destination','data':1})
        call(type='register_tool',tool={
            'spec':{'name':'destination_echo','description':'Fixture tool','parameters':{'type':'object'}},
            'execution':'sequential',
        })
        call(type='append_entry',entry={'customType':'destination','data':2})
    print(json.dumps({'type':'complete','response':{'Ok':None}}),flush=True)
"#).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut rpc = Rpc::start_inner(
        root.path(),
        false,
        &[
            "--trust",
            "--offline",
            "--no-skills",
            "--session",
            source.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"switch_session","sessionPath":target,"id":"switch"}));
    rpc.send(json!({"type":"get_entries","id":"entries"}));
    let mut markers = Vec::new();
    let mut switched = false;
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "extension_error", "{event}");
        if event["type"] == "entry_appended" && event["entry"]["customType"] == "destination" {
            markers.push(event["entry"].clone());
        }
        if event["id"] == "switch" {
            assert_eq!(event["success"], true, "{event}");
            let values: Vec<_> = markers.iter().map(|entry| entry["data"].clone()).collect();
            assert_eq!(values, vec![json!(1), json!(2)]);
            switched = true;
        }
        if event["id"] == "entries" {
            assert!(switched);
            let entries: Vec<_> = event["data"]["entries"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| entry["customType"] == "destination")
                .cloned()
                .collect();
            assert_eq!(entries, markers);
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
fn startup_gate_extension(root: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let extension = root.join("startup-gate.py");
    std::fs::write(&extension, r#"#!/usr/bin/env python3
import json, pathlib, sys, time
root = pathlib.Path(__file__).parent

def wait_for_release():
    (root / 'waiting').touch()
    deadline = time.monotonic() + 10
    while not (root / 'release').exists():
        assert time.monotonic() < deadline
        time.sleep(0.01)

stage = (root / 'hold').read_text() if (root / 'hold').exists() else None
if '--pi-rs-extension-v2' in sys.argv:
    frame = json.loads(sys.stdin.readline())
    event = frame['request']['event']
    resume_cases = ('describe', 'lifecycle', 'swap_before_append', 'swap_in_discovery', 'unsettled')
    if event['type'] == 'session_start' and event['reason'] == 'startup' and stage in ('export_usage', 'describe'):
        assert frame['has_usage_records']
        usage = {'input':37,'output':2,'cacheRead':0,'cacheWrite':0,'totalTokens':39,
                 'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}
        record = {'kind':'lifecycle','provider':'fixture','model':'startup','note':'export fixture','usage':usage}
        if stage == 'export_usage':
            wait_for_release()
        else:
            record['note'] = 'restarted source'
        print(json.dumps({'type':'append_usage','record':record}),flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok':None}
    if event['type'] == 'session_start' and (
        (event['reason'] == 'resume' and stage in resume_cases)
        or (event['reason'] == 'fork' and stage == 'describe')
    ):
        if stage == 'swap_before_append':
            wait_for_release()
        entry = {'customType':'failed-start', 'data':'committed to destination'}
        print(json.dumps({'type':'append_entry','entry':entry}),flush=True)
        reply = json.loads(sys.stdin.readline())
        if stage == 'swap_before_append':
            assert 'Err' in reply
        elif stage == 'unsettled':
            (root / 'append-error').write_text(reply['Err'])
        else:
            assert reply == {'Ok':None}
        if stage == 'lifecycle':
            wait_for_release()
    print(json.dumps({'type':'complete','response':{'Ok':None}}),flush=True)
else:
    request = json.load(sys.stdin)
    kind = request['type']
    result = None
    if kind == 'describe':
        if stage == kind:
            wait_for_release()
        result = dict(id='gate', dependencies=[], commands=[], tools=[], lifecycle_hook=True,
                      session_lifecycle_hook=True, lifecycle_host_calls=True, resource_discovery_hook=True)
    elif kind == 'discover_resources':
        result = dict(skillPaths=[], promptPaths=[], themePaths=[])
        if stage in (kind, 'swap_in_discovery'):
            wait_for_release()
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"#).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

#[cfg(unix)]
#[test]
fn rpc_first_html_export_waits_for_startup_usage() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.jsonl");
    let mut session = pi_rs::Session::open(&source).unwrap();
    session.set_working_directory(root.path()).unwrap();
    session
        .append_user_with_images("export this conversation".into(), vec![], None)
        .unwrap();
    drop(session);

    let extension = startup_gate_extension(root.path());
    std::fs::write(root.path().join("hold"), "export_usage").unwrap();
    let mut rpc = Rpc::start_inner(
        root.path(),
        false,
        &[
            "--offline",
            "--session",
            source.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    assert_html_export_waits_for_startup_usage(root.path(), &mut rpc, "export this conversation");

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
fn assert_html_export_waits_for_startup_usage(
    root: &std::path::Path,
    rpc: &mut Rpc,
    conversation: &str,
) {
    let output = root.join("transcript.html");
    wait_for_callback_file(root, "export_usage", "waiting", Duration::from_secs(30));
    rpc.send(json!({"type":"export_html","id":"export","outputPath":output}));
    // The barrier can overtake a deferred export while the callback is blocked.
    rpc.send(json!({"type":"abort_bash","id":"barrier"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["id"], "export", "{event}");
        if event["id"] == "barrier" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(!output.exists());

    std::fs::write(root.join("release"), "").unwrap();
    let mut usage_appended = false;
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "extension_error", "{event}");
        if event["type"] == "entry_appended" && event["entry"]["type"] == "usage" {
            assert_eq!(event["entry"]["note"], "export fixture", "{event}");
            usage_appended = true;
        }
        if event["id"] == "export" {
            assert_eq!(event["success"], true, "{event}");
            assert!(usage_appended, "{event}");
            break;
        }
    }
    let html = std::fs::read_to_string(&output).unwrap();
    assert!(html.contains("<b>Branch usage</b> · Input: 37 · Output: 2"));
    assert!(html.contains(conversation));
}

#[cfg(unix)]
#[test]
fn rpc_switch_to_unsettled_session_replies_to_append_and_finishes_startup() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.jsonl");
    let target = root.path().join("target.jsonl");
    pi_rs::Session::open(&source)
        .unwrap()
        .set_working_directory(root.path())
        .unwrap();
    let mut session = pi_rs::Session::open(&target).unwrap();
    session.set_working_directory(root.path()).unwrap();
    session
        .append_user_with_images("read the fixture".into(), vec![], None)
        .unwrap();
    let session_id = session.session_id().to_string();
    let last = session.records().last().unwrap();
    let (version, last_id) = (last.version, last.id);
    drop(session);

    let operation_id = uuid::Uuid::new_v4();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&target)
        .unwrap();
    for (index, event) in [
        pi_rs::Event::Assistant {
            content: String::new(),
            invocations: vec![pi_rs::Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "call".into(),
                    name: "read".into(),
                    arguments: "{}".into(),
                },
            }],
            usage: None,
            request_id: None,
        },
        pi_rs::Event::ToolStarted {
            operation_id,
            tool_execution: None,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let id = last_id + index as u64 + 1;
        let record = pi_rs::Record {
            timestamp: None,
            run_id: None,
            version,
            id,
            parent: Some(id - 1),
            event,
        };
        serde_json::to_writer(&mut file, &record).unwrap();
        writeln!(file).unwrap();
    }
    drop(file);

    let extension = startup_gate_extension(root.path());
    std::fs::write(root.path().join("hold"), "unsettled").unwrap();
    let mut rpc = Rpc::start_inner(
        root.path(),
        false,
        &[
            "--offline",
            "--session",
            source.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"switch_session","id":"switch","sessionPath":target}));
    rpc.send(json!({"type":"get_state","id":"current"}));
    let mut switched = false;
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "entry_appended", "{event}");
        assert_ne!(event["type"], "extension_error", "{event}");
        if event["id"] == "switch" {
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["cancelled"], false, "{event}");
            switched = true;
        }
        if event["id"] == "current" {
            assert!(switched, "{event}");
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["sessionId"], session_id);
            break;
        }
    }
    assert_eq!(
        std::fs::read_to_string(root.path().join("append-error")).unwrap(),
        pi_rs::Error::Reconciliation(operation_id).to_string()
    );
    {
        let mut session = pi_rs::Session::open_existing(&target).unwrap();
        assert_eq!(session.head(), last_id + 2);
        assert!(matches!(
            session.ensure_settled(),
            Err(pi_rs::Error::Reconciliation(id)) if id == operation_id
        ));
        session
            .reconcile(operation_id, pi_rs::Outcome::Succeeded("verified".into()))
            .unwrap();
        session.ensure_settled().unwrap();
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn rpc_fork_and_clone_reject_a_destination_replaced_during_describe() {
    for command in ["fork", "clone"] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        let sessions = root.path().join("sessions");
        let mut session = pi_rs::Session::open(&source).unwrap();
        session.set_working_directory(root.path()).unwrap();
        session
            .append_user_with_images("fork here".into(), vec![], None)
            .unwrap();
        let entry_id = session.head().to_string();
        let source_id = session.session_id().to_string();
        drop(session);

        let extension = startup_gate_extension(root.path());
        let mut rpc = Rpc::start_inner(
            root.path(),
            false,
            &[
                "--offline",
                "--session",
                source.to_str().unwrap(),
                "--session-dir",
                sessions.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
            ],
        );
        rpc.send(json!({"type":"get_entries","id":"initial"}));
        loop {
            let event = rpc.next();
            if event["id"] == "initial" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        std::fs::write(root.path().join("hold"), "describe").unwrap();
        rpc.send(json!({"type":command,"id":"replace","entryId":entry_id}));
        wait_for_callback_file(root.path(), "describe", "waiting", Duration::from_secs(30));

        let destinations: Vec<_> = std::fs::read_dir(&sessions)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension() == Some(std::ffi::OsStr::new("jsonl")))
            .collect();
        let [target] = destinations.as_slice() else {
            panic!("expected one {command} destination, got {destinations:?}");
        };
        let expected_id = pi_rs::Session::snapshot(target).unwrap().session_id();
        let moved = root.path().join("moved.jsonl");
        std::fs::rename(target, &moved).unwrap();
        let mut replacement = pi_rs::Session::open(target).unwrap();
        replacement.set_working_directory(root.path()).unwrap();
        assert_ne!(replacement.session_id(), expected_id);
        drop(replacement);
        let replacement_bytes = std::fs::read(target).unwrap();
        let moved_bytes = std::fs::read(&moved).unwrap();

        std::fs::write(root.path().join("release"), "").unwrap();
        let mut journal_changed = false;
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "entry_appended", "{command}: {event}");
            journal_changed |= event["type"] == "error"
                && event["message"].as_str().is_some_and(|message| {
                    message.contains("worker session changed during startup")
                });
            if event["id"] == "replace" {
                assert_eq!(event["success"], false, "{command}: {event}");
                break;
            }
        }
        assert!(journal_changed, "{command}");
        assert_eq!(std::fs::read(target).unwrap(), replacement_bytes);
        assert_eq!(std::fs::read(&moved).unwrap(), moved_bytes);

        rpc.send(json!({"type":"get_state","id":"current"}));
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "entry_appended", "{command}: {event}");
            if event["id"] == "current" {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["sessionId"], source_id);
                break;
            }
        }
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        while rpc.next()["id"] != "shutdown" {}
        assert!(rpc.child.wait().unwrap().success());
    }
}

#[cfg(unix)]
fn leave_pending_handoff(mut session: pi_rs::Session, path: &std::path::Path) -> u64 {
    let base = session.head();
    session
        .append_user_with_images("temporary branch".into(), vec![], None)
        .unwrap();
    let temporary_head = session.head();
    session.checkout(base).unwrap();
    session
        .append_user_with_images("selected branch".into(), vec![], None)
        .unwrap();
    let return_to = session.head();
    let last = session.records().last().unwrap();
    let marker = pi_rs::Record {
        timestamp: None,
        run_id: None,
        version: last.version,
        id: last.id + 1,
        parent: Some(return_to),
        event: pi_rs::Event::TreeTriggerHandoff {
            run_id: uuid::Uuid::new_v4(),
            return_to,
        },
    };
    drop(session);
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    serde_json::to_writer(&mut file, &marker).unwrap();
    writeln!(file).unwrap();
    serde_json::to_writer(
        &mut file,
        &pi_rs::Record {
            id: marker.id + 1,
            parent: Some(marker.id),
            event: pi_rs::Event::Checkout {
                target: temporary_head,
            },
            ..marker
        },
    )
    .unwrap();
    // Also exercise incomplete-tail recovery on the replaced journal.
    file.write_all(b"\n{").unwrap();
    assert_eq!(
        pi_rs::Session::snapshot(path).unwrap().head(),
        temporary_head
    );
    temporary_head
}

#[cfg(unix)]
#[test]
fn rpc_worker_start_orders_reads_aborts_and_failed_replacements() {
    for case in [
        "ready",
        "missing",
        "swapped",
        "swapped_in_describe",
        "restart_and_export",
        "swap_before_append",
        "swapped_in_discovery",
    ] {
        let fail_start = case != "ready";
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        let target = root.path().join("target.jsonl");
        for path in [&source, &target] {
            let mut session = pi_rs::Session::open(path).unwrap();
            session.set_working_directory(root.path()).unwrap();
            session
                .append_user_with_images("hello".into(), vec![], None)
                .unwrap();
        }
        let extension = startup_gate_extension(root.path());
        let mut rpc = Rpc::start_inner(
            root.path(),
            false,
            &[
                "--offline",
                "--session",
                source.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
            ],
        );
        rpc.send(json!({"type":"get_entries","id":"initial"}));
        let initial_entries = loop {
            let event = rpc.next();
            if event["id"] == "initial" {
                assert_eq!(event["success"], true, "{event}");
                break event["data"]["entries"].clone();
            }
        };
        let hook = match case {
            "ready" => "discover_resources",
            "swapped_in_describe" | "restart_and_export" => "describe",
            "swap_before_append" => "swap_before_append",
            "swapped_in_discovery" => "swap_in_discovery",
            _ => "lifecycle",
        };
        std::fs::write(root.path().join("hold"), hook).unwrap();
        rpc.send(json!({"type":"switch_session","sessionPath":target,"id":"replace"}));
        wait_for_callback_file(root.path(), hook, "waiting", Duration::from_secs(30));
        rpc.send(json!({"type":"get_state","id":"queued","includeNative":true}));
        if fail_start {
            rpc.send(json!({"type":"set_session_name","id":"write","name":"destination only"}));
            // This acknowledgement confirms the preceding commands were
            // received while startup was still pending.
            rpc.send(json!({"type":"abort_bash","id":"barrier"}));
            loop {
                let event = rpc.next();
                assert_ne!(event["type"], "entry_appended", "{event}");
                assert_ne!(event["type"], "record", "{event}");
                assert_ne!(event["id"], "replace", "{event}");
                assert_ne!(event["id"], "queued", "{event}");
                assert_ne!(event["id"], "write", "{event}");
                if event["id"] == "barrier" {
                    assert_eq!(event["success"], true, "{event}");
                    break;
                }
            }
        } else {
            rpc.send(json!({"type":"prompt","id":"cancelled","message":"must not run"}));
            rpc.send(
                json!({"type":"bash","id":"shell","command":"printf ran > startup-shell-ran"}),
            );
            rpc.send(json!({"type":"abort","id":"abort"}));
            let mut cancelled = false;
            loop {
                let event = rpc.next();
                assert_ne!(event["id"], "replace", "{event}");
                assert_ne!(event["id"], "queued", "{event}");
                if event["id"] == "cancelled" {
                    assert_eq!(event["success"], false, "{event}");
                    cancelled = true;
                }
                if event["id"] == "abort" {
                    assert_eq!(event["success"], true, "{event}");
                    assert!(cancelled);
                    break;
                }
                assert_ne!(event["id"], "shell", "{event}");
            }
            rpc.send(json!({"type":"abort_bash","id":"abort-shell"}));
            let mut shell_cancelled = false;
            loop {
                let event = rpc.next();
                assert_ne!(event["id"], "replace", "{event}");
                assert_ne!(event["id"], "queued", "{event}");
                if event["id"] == "shell" {
                    assert_eq!(event["success"], false, "{event}");
                    shell_cancelled = true;
                }
                if event["id"] == "abort-shell" {
                    assert_eq!(event["success"], true, "{event}");
                    assert!(shell_cancelled);
                    break;
                }
            }
        }
        let moved = root.path().join("moved.jsonl");
        let mut pending_handoff = None;
        if fail_start {
            // Describe runs before the worker's first snapshot. The append
            // gate runs after ID validation, just before the first write.
            std::fs::rename(&target, &moved).unwrap();
            if case != "missing" {
                let mut replacement = pi_rs::Session::open(&target).unwrap();
                replacement.set_working_directory(root.path()).unwrap();
                assert_ne!(
                    replacement.session_id(),
                    pi_rs::Session::snapshot(&moved).unwrap().session_id()
                );
                if case == "swap_before_append" {
                    let head = leave_pending_handoff(replacement, &target);
                    pending_handoff = Some((head, std::fs::read(&target).unwrap()));
                }
            }
        }
        std::fs::write(root.path().join("release"), "").unwrap();
        let mut replaced = false;
        let mut read_replied = false;
        let mut journal_changed = false;
        loop {
            let event = rpc.next();
            journal_changed |= event["type"] == "error"
                && event["message"].as_str().is_some_and(|message| {
                    message.contains("worker session changed during startup")
                });
            assert_ne!(event["type"], "worker_session_started", "{event}");
            assert_ne!(event["type"], "agent_start", "{event}");
            if fail_start {
                assert_ne!(event["type"], "entry_appended", "{event}");
                assert_ne!(event["type"], "record", "{event}");
            }
            if event["id"] == "replace" {
                assert_eq!(event["success"], !fail_start, "{event}");
                replaced = true;
            }
            if event["id"] == "queued" {
                assert!(replaced);
                assert_eq!(event["success"], !fail_start, "{event}");
                if !fail_start {
                    break;
                }
                read_replied = true;
            }
            if event["id"] == "write" {
                assert!(replaced && read_replied, "{event}");
                assert_eq!(event["success"], false, "{event}");
                assert_eq!(event["error"], "session startup failed", "{event}");
                break;
            }
        }
        if hook == "describe" || case == "swap_before_append" {
            assert!(journal_changed);
        }
        if let Some((head, original)) = pending_handoff {
            assert_eq!(std::fs::read(&target).unwrap(), original);
            assert_eq!(pi_rs::Session::snapshot(&target).unwrap().head(), head);
        }
        if fail_start {
            let moved = pi_rs::Session::snapshot(&moved).unwrap();
            let appended_during_start =
                |session: &pi_rs::Session| {
                    session.branch().iter().any(|record| matches!(
                    &record.event,
                    pi_rs::Event::CustomEntry { entry } if entry.custom_type == "failed-start"
                ))
                };
            assert_eq!(
                appended_during_start(&moved),
                hook != "describe" && case != "swap_before_append"
            );
            if case != "missing" {
                let replacement = pi_rs::Session::snapshot(&target).unwrap();
                assert!(!appended_during_start(&replacement));
                assert!(replacement.name().is_none());
            }
            assert!(pi_rs::Session::snapshot(&source).unwrap().name().is_none());
            rpc.send(json!({"type":"get_entries","id":"source-entries"}));
            loop {
                let event = rpc.next();
                assert_ne!(event["type"], "entry_appended", "{event}");
                if event["id"] == "source-entries" {
                    assert_eq!(event["success"], true, "{event}");
                    assert_eq!(event["data"]["entries"], initial_entries);
                    break;
                }
            }
            if case == "restart_and_export" {
                std::fs::remove_file(root.path().join("waiting")).unwrap();
                std::fs::remove_file(root.path().join("release")).unwrap();
                std::fs::write(root.path().join("hold"), "export_usage").unwrap();
                rpc.send(json!({"type":"set_auto_retry","id":"retry","enabled":true}));
                loop {
                    let event = rpc.next();
                    if event["id"] == "retry" {
                        assert_eq!(event["success"], true, "{event}");
                        break;
                    }
                }
                assert_html_export_waits_for_startup_usage(root.path(), &mut rpc, "hello");
            }
            if case == "swapped_in_describe" {
                // Only a request requiring a new worker starts the source again.
                for id in ["commands-after-failure", "commands-again"] {
                    rpc.send(json!({"type":"get_commands", "id":id}));
                    loop {
                        let event = rpc.next();
                        if event["id"] == id {
                            assert_eq!(event["success"], true, "{event}");
                            break;
                        }
                    }
                }
                let source_log = std::fs::read_to_string(&source).unwrap();
                assert_eq!(source_log.matches("restarted source").count(), 1);
                assert!(
                    !std::fs::read_to_string(&target)
                        .unwrap()
                        .contains("restarted source")
                );
            }
        }
        rpc.send(json!({"type":"get_state","id":"current","includeNative":true}));
        loop {
            let event = rpc.next();
            if event["id"] == "current" {
                let current = if fail_start { &source } else { &target };
                let actual = std::path::Path::new(event["data"]["sessionFile"].as_str().unwrap());
                assert_eq!(
                    actual.canonicalize().unwrap(),
                    current.canonicalize().unwrap()
                );
                break;
            }
        }
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        while rpc.next()["id"] != "shutdown" {}
        assert!(rpc.child.wait().unwrap().success());
        assert!(!root.path().join("startup-shell-ran").exists());
    }
}

#[cfg(unix)]
#[test]
fn rpc_failed_session_preparation_does_not_rename_the_source() {
    for command in [
        "switch_session",
        "new_session",
        "fork",
        "clone",
        "set_session_name",
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        let missing = root.path().join("missing.jsonl");
        let sessions = root.path().join("sessions");
        std::fs::create_dir(&sessions).unwrap();
        let mut session = pi_rs::Session::open(&source).unwrap();
        session.set_working_directory(root.path()).unwrap();
        session.set_name("source name").unwrap();
        session
            .append_user_with_images("fork here".into(), vec![], None)
            .unwrap();
        let entry_id = session.head().to_string();
        drop(session);
        let extension = startup_gate_extension(root.path());
        std::fs::write(root.path().join("hold"), "discover_resources").unwrap();
        let mut rpc = Rpc::start_inner(
            root.path(),
            false,
            &[
                "--offline",
                "--session",
                source.to_str().unwrap(),
                "--session-dir",
                sessions.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
            ],
        );

        // The barrier confirms both requests are queued behind discovery.
        wait_for_callback_file(
            root.path(),
            "discover_resources",
            "waiting",
            Duration::from_secs(30),
        );
        let first = match command {
            "switch_session" => json!({"type":command,"id":"first","sessionPath":missing}),
            "fork" => json!({"type":command,"id":"first","entryId":entry_id}),
            "set_session_name" => json!({"type":command,"id":"first","name":null}),
            _ => json!({"type":command,"id":"first"}),
        };
        rpc.send(first);
        rpc.send(json!({"type":"set_session_name","name":"queued name","id":"queued-name"}));
        rpc.send(json!({"type":"abort_bash","id":"barrier"}));
        loop {
            let event = rpc.next();
            assert_ne!(event["id"], "first", "{command}: {event}");
            assert_ne!(event["id"], "queued-name", "{command}: {event}");
            if event["id"] == "barrier" {
                assert_eq!(event["success"], true, "{command}: {event}");
                break;
            }
        }
        if matches!(command, "new_session" | "fork" | "clone") {
            // A file at the session directory path prevents publication even
            // when the test runs with permission to ignore directory modes.
            std::fs::remove_dir(&sessions).unwrap();
            std::fs::write(&sessions, "").unwrap();
        }
        std::fs::write(root.path().join("release"), "").unwrap();

        let transition = command != "set_session_name";
        let mut first_failed = false;
        loop {
            let event = rpc.next();
            if event["id"] == "first" {
                assert_eq!(event["success"], false, "{command}: {event}");
                match command {
                    "switch_session" => assert_eq!(event["error"], "session file not found"),
                    "set_session_name" => assert_eq!(
                        event["error"],
                        "Cannot read properties of null (reading 'trim')"
                    ),
                    _ => {
                        let error = event["error"].as_str().unwrap();
                        assert!(
                            error.contains("File exists") || error.contains("Not a directory"),
                            "{command}: {event}"
                        );
                    }
                }
                first_failed = true;
            }
            if event["id"] == "queued-name" {
                assert!(first_failed, "{command}: {event}");
                assert_eq!(event["success"], !transition, "{command}: {event}");
                if transition {
                    assert_eq!(
                        event["error"], "session startup failed",
                        "{command}: {event}"
                    );
                }
                break;
            }
        }
        let expected_name = if transition {
            "source name"
        } else {
            "queued name"
        };
        assert_eq!(
            pi_rs::Session::snapshot(&source).unwrap().name(),
            Some(expected_name),
            "{command}"
        );
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        while rpc.next()["id"] != "shutdown" {}
        assert!(rpc.child.wait().unwrap().success());
    }
}

#[cfg(unix)]
fn startup_discovery_hook(root: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let extension = root.join("discovery.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, pathlib, sys, time
root = pathlib.Path(os.environ["PI_RS_HOME"])
if '--pi-rs-extension-v2' in sys.argv:
    frame = json.loads(sys.stdin.readline())
    assert frame['request']['type'] == 'discover_resources'
    (root / 'discovery-started').touch()
    while not (root / 'release-discovery').exists():
        time.sleep(0.01)
    print(json.dumps({'type':'send_message','delivery':'triggerTurn','message':{'customType':'startup','content':'discovery trigger','display':False}}),flush=True)
    assert json.loads(sys.stdin.readline()) == {'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':{'skillPaths':[],'promptPaths':[],'themePaths':[]}}}),flush=True)
else:
    request = json.load(sys.stdin)
    result = {'id':'discovery','dependencies':[],'commands':[],'tools':[],'resource_discovery_hook':True,'resources_hook_host_calls':True} if request['type'] == 'describe' else request.get('request')
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

#[cfg(unix)]
#[test]
fn startup_discovery_preserves_reserved_prompt_and_compact_aborts() {
    for (command, close_stdin) in [
        ("prompt", false),
        ("prompt", true),
        ("compact", false),
        ("compact", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let extension = startup_discovery_hook(dir.path());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        std::fs::write(
            dir.path().join("models.json"),
            json!({"providers":{"fixture":{
                "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
                "models":[{"id":"fixture-model"}]
            }}})
            .to_string(),
        )
        .unwrap();
        let (started, model_calls) = mpsc::channel();
        let (stop_server, stop) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let (socket, _) = read_loopback_request(&listener);
            started.send(()).unwrap();
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"trigger answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                ),
            );
            listener.set_nonblocking(true).unwrap();
            while matches!(stop.try_recv(), Err(mpsc::TryRecvError::Empty)) {
                match listener.accept() {
                    Ok(_) => {
                        let _ = started.send(());
                        break;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("model listener: {error}"),
                }
            }
        });
        let session = dir.path().join("session.jsonl");
        let mut rpc = Rpc::start_inner(
            dir.path(),
            false,
            &[
                "--offline",
                "--no-skills",
                "--endpoint",
                &endpoint,
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                session.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
            ],
        );
        let request = if command == "prompt" {
            json!({"type":"prompt","id":"operation","message":"must cancel"})
        } else {
            json!({"type":"compact","id":"operation"})
        };
        rpc.send(request);
        wait_for_callback_file(
            dir.path(),
            "discovery",
            "discovery-started",
            Duration::from_secs(30),
        );
        rpc.send(json!({"type":"abort","id":"abort"}));
        rpc.send(json!({"type":"probe","id":"barrier"}));
        loop {
            let event = rpc.next();
            assert_ne!(event["id"], "abort", "{event}");
            if event["id"] == "barrier" {
                break;
            }
        }
        // The worker reads its stdin in order, so this response proves the
        // prompt or compact and its cancellation were accepted before release.
        rpc.send(json!({"type":"abort_retry","id":"worker-barrier"}));
        loop {
            let event = rpc.next();
            assert_ne!(event["id"], "abort", "{event}");
            if event["id"] == "worker-barrier" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        if close_stdin {
            drop(rpc.input.take());
        } else {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        }
        std::fs::write(dir.path().join("release-discovery"), "").unwrap();
        model_calls
            .recv_timeout(Duration::from_secs(30))
            .expect("startup trigger did not call model");
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut events = Vec::new();
        loop {
            match rpc
                .events
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(event)
                    if matches!(
                        event["type"].as_str(),
                        Some(
                            "response"
                                | "agent_start"
                                | "agent_settled"
                                | "compaction_start"
                                | "compaction_end"
                        )
                    ) =>
                {
                    events.push(event)
                }
                Ok(_) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(error) => panic!("{command} EOF={close_stdin}: {error}; events={events:?}"),
            }
        }
        let position = |predicate: &dyn Fn(&Value) -> bool| {
            events
                .iter()
                .position(predicate)
                .unwrap_or_else(|| panic!("{command} EOF={close_stdin}; events={events:?}"))
        };
        let trigger_settled =
            position(&|event| event["type"] == "agent_settled" && event["aborted"] == false);
        let operation =
            position(&|event| event["id"] == "operation" && event["command"] == command);
        let abort = position(&|event| event["id"] == "abort" && event["command"] == "abort");
        assert_eq!(events[operation]["success"], false, "{events:?}");
        if command == "prompt" {
            assert!(
                events[operation]["error"]
                    .as_str()
                    .is_some_and(|error| error.to_lowercase().contains("cancel")),
                "{events:?}"
            );
        } else {
            assert_eq!(
                events[operation]["error"],
                "Nothing to compact (session too small)"
            );
        }
        assert_eq!(events[abort]["success"], true, "{events:?}");
        assert!(
            trigger_settled < operation && operation < abort,
            "{events:?}"
        );
        if command == "compact" {
            let start = position(&|event| event["type"] == "compaction_start");
            let end = position(&|event| event["type"] == "compaction_end");
            assert!(
                trigger_settled < start && start < end && end < operation,
                "{events:?}"
            );
            assert_eq!(events[end]["aborted"], false, "{events:?}");
        }
        if !close_stdin {
            let shutdown = position(&|event| event["id"] == "shutdown");
            assert!(abort < shutdown, "{events:?}");
            assert_eq!(events[shutdown]["success"], true);
        }
        assert!(rpc.child.wait().unwrap().success());
        stop_server.send(()).unwrap();
        server.join().unwrap();
        assert!(
            model_calls.try_recv().is_err(),
            "cancelled {command} reached the model"
        );
    }
}

#[cfg(unix)]
#[test]
fn startup_discovery_trigger_then_reserved_prompt_both_run() {
    let dir = tempfile::tempdir().unwrap();
    let extension = startup_discovery_hook(dir.path());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        dir.path().join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-model"}]
        }}})
        .to_string(),
    )
    .unwrap();
    let server = std::thread::spawn(move || {
        for turn in 0..2 {
            let (socket, input) = read_loopback_request(&listener);
            let text = input.to_string();
            assert!(text.contains("discovery trigger"), "{input}");
            if turn == 1 {
                assert!(text.contains("must run"), "{input}");
            }
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                ),
            );
        }
    });
    let session = dir.path().join("session.jsonl");
    let mut rpc = Rpc::start_inner(
        dir.path(),
        false,
        &[
            "--offline",
            "--no-skills",
            "--endpoint",
            &endpoint,
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            session.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"prompt","message":"must run"}));
    wait_for_callback_file(
        dir.path(),
        "discovery",
        "discovery-started",
        Duration::from_secs(30),
    );
    rpc.send(json!({"type":"abort_retry","id":"worker-barrier"}));
    loop {
        let event = rpc.next();
        if event["id"] == "worker-barrier" {
            assert_eq!(event["success"], true);
            break;
        }
    }
    std::fs::write(dir.path().join("release-discovery"), "").unwrap();
    let mut settled = 0;
    let mut accepted = false;
    while settled < 2 {
        let event = rpc.next();
        if event["type"] == "agent_settled" {
            assert_eq!(event["aborted"], false, "{event}");
            settled += 1;
        }
        if event["id"] == "prompt" {
            assert_eq!(settled, 1, "{event}");
            assert_eq!(event["success"], true, "{event}");
            accepted = true;
        }
    }
    assert!(accepted);
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(all(unix, debug_assertions))]
#[test]
fn reserved_operation_remains_busy_after_startup_trigger_settles() {
    for (first_command, close_stdin, unread_event) in [
        ("compact", false, false),
        ("compact", true, false),
        ("prompt", false, false),
        ("prompt", true, false),
        ("compact", false, true),
        ("compact", true, true),
        ("prompt", false, true),
        ("prompt", true, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let extension = startup_discovery_hook(dir.path());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        std::fs::write(
            dir.path().join("models.json"),
            json!({"providers":{"fixture":{
                "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
                "models":[{"id":"fixture-model"}]
            }}})
            .to_string(),
        )
        .unwrap();
        let (started, calls) = mpsc::channel();
        let (stop_server, stop) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let (socket, _) = read_loopback_request(&listener);
            started.send(()).unwrap();
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"trigger answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                ),
            );
            listener.set_nonblocking(true).unwrap();
            while matches!(stop.try_recv(), Err(mpsc::TryRecvError::Empty)) {
                match listener.accept() {
                    Ok(_) => {
                        let _ = started.send(());
                        break;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("model listener: {error}"),
                }
            }
        });
        let session = dir.path().join("session.jsonl");
        let mut rpc = Rpc::start_with_gate(
            dir.path(),
            false,
            false,
            &[
                "--offline",
                "--no-skills",
                "--endpoint",
                &endpoint,
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                session.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
            ],
            Some(dir.path()),
        );
        let first = if first_command == "prompt" {
            json!({"type":"prompt","id":"first","message":"reserved prompt"})
        } else {
            json!({"type":"compact","id":"first"})
        };
        rpc.send(first);
        wait_for_callback_file(
            dir.path(),
            "discovery",
            "discovery-started",
            Duration::from_secs(30),
        );
        rpc.send(json!({"type":"abort_retry","id":"worker-barrier"}));
        loop {
            let event = rpc.next();
            if event["id"] == "worker-barrier" {
                break;
            }
        }
        let paused_controller = unread_event.then(|| {
            let pid = rpc.child.id() as i32;
            assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
            PausedWorker(pid)
        });
        std::fs::write(dir.path().join("release-discovery"), "").unwrap();
        calls.recv_timeout(Duration::from_secs(30)).unwrap();
        wait_for_callback_file(
            dir.path(),
            "trigger",
            "trigger-settled",
            Duration::from_secs(30),
        );
        if unread_event {
            rpc.send(json!({"type":"abort","id":"abort"}));
            drop(paused_controller);
        }
        loop {
            let event = rpc.next();
            assert_ne!(event["id"], "first", "{event}");
            assert_ne!(event["id"], "abort", "{event}");
            if event["type"] == "agent_settled" {
                assert_eq!(event["aborted"], false, "{event}");
                break;
            }
        }
        rpc.send(json!({"type":"compact","id":"second-compact"}));
        rpc.send(json!({"type":"prompt","id":"second-prompt","message":"must reject"}));
        if !unread_event {
            rpc.send(json!({"type":"abort","id":"abort"}));
        }
        rpc.send(json!({"type":"probe","id":"barrier"}));
        let mut rejects = Vec::new();
        loop {
            let event = rpc.next();
            assert_ne!(event["id"], "abort", "{event}");
            if event["id"] == "second-compact" || event["id"] == "second-prompt" {
                assert_eq!(event["success"], false, "{event}");
                rejects.push(event["id"].clone());
            }
            if event["id"] == "barrier" {
                break;
            }
        }
        assert_eq!(rejects, [json!("second-compact"), json!("second-prompt")]);
        if close_stdin {
            drop(rpc.input.take());
        } else {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        }
        std::fs::write(dir.path().join("release-trigger"), "").unwrap();
        let deadline = Instant::now() + Duration::from_secs(25);
        let mut events = Vec::new();
        loop {
            match rpc
                .events
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(event)
                    if matches!(
                        event["type"].as_str(),
                        Some("response" | "agent_settled" | "compaction_start" | "compaction_end")
                    ) =>
                {
                    events.push(event)
                }
                Ok(_) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(error) => {
                    panic!("{first_command} EOF={close_stdin}: {error}; events={events:?}")
                }
            }
        }
        let position = |id: &str| {
            events
                .iter()
                .position(|event| event["id"] == id)
                .unwrap_or_else(|| panic!("{first_command} EOF={close_stdin}; events={events:?}"))
        };
        let first = position("first");
        let abort = position("abort");
        assert_eq!(events[first]["command"], first_command, "{events:?}");
        assert_eq!(events[first]["success"], false, "{events:?}");
        assert_eq!(events[abort]["success"], true, "{events:?}");
        assert!(first < abort, "{events:?}");
        assert_eq!(
            events.iter().filter(|event| event["id"] == "first").count(),
            1
        );
        assert_eq!(
            events.iter().filter(|event| event["id"] == "abort").count(),
            1
        );
        if !close_stdin {
            assert!(abort < position("shutdown"));
        }
        if first_command == "prompt" {
            assert!(
                events[first]["error"]
                    .as_str()
                    .unwrap()
                    .to_lowercase()
                    .contains("cancel")
            );
        }
        assert!(rpc.child.wait().unwrap().success());
        stop_server.send(()).unwrap();
        server.join().unwrap();
        assert!(
            calls.try_recv().is_err(),
            "cancelled reserved operation reached model"
        );
    }
}

#[test]
fn delayed_worker_cancel_does_not_cancel_next_operation() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let phase_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(dir.path().join("phase"))
        .unwrap();
    phase_file.set_len(16).unwrap();
    // The file stays open and is not resized while both processes map it.
    let phase = unsafe {
        memmap2::MmapOptions::new()
            .len(16)
            .map_mut(&phase_file)
            .unwrap()
    };
    // The page-aligned bytes are initialized to zero and accessed atomically.
    let state = unsafe { &*phase.as_ptr().cast::<AtomicU64>() };

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        dir.path().join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-model"}]
        }}})
        .to_string(),
    )
    .unwrap();
    let (started, starts) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (first, _) = read_loopback_request(&listener);
        write_loopback_response(
            first,
            "200 OK",
            "text/event-stream",
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ),
        );
        let (mut second, _) = read_loopback_request(&listener);
        write!(second, concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"working\"}},\"finish_reason\":null}}]}}\n\n"
        )).unwrap();
        second.flush().unwrap();
        started.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(30)).unwrap();
    });
    let session = dir.path().join("session.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(dir.path())
        .env("PI_RS_HOME", dir.path())
        .env("PI_RS_RPC_WORKER_PHASE", dir.path().join("phase"))
        .args([
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--no-skills",
            "--mode",
            "rpc",
            "--endpoint",
            &endpoint,
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            session.to_str().unwrap(),
            "serve",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, events) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Ok(event) = serde_json::from_str(&line)
                && send.send(event).is_err()
            {
                break;
            }
        }
    });
    let mut rpc = Rpc {
        child,
        input: Some(input),
        events,
    };
    while rpc.next()["type"] != "backend_ready" {}
    state.store((1 << 2) | 1, Ordering::SeqCst);
    rpc.send(json!({"type":"prompt","content":"first","rpc":true,"id":"first"}));
    loop {
        let event = rpc.next();
        if event["type"] == "agent_settled" {
            assert_eq!(event["_rpc_operation"], 1);
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }

    state.store((2 << 2) | 1, Ordering::SeqCst);
    rpc.send(json!({"type":"prompt","content":"second","rpc":true,"id":"second"}));
    starts.recv_timeout(Duration::from_secs(30)).unwrap();
    rpc.send(json!({"type":"cancel_rpc","operation":1}));
    rpc.send(json!({"type":"get_commands","id":"barrier"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["id"] == "barrier" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"cancel_rpc","operation":2}));
    loop {
        let event = rpc.next();
        if event["type"] == "agent_settled" {
            assert_eq!(event["_rpc_operation"], 2);
            assert_eq!(event["aborted"], true, "{event}");
            break;
        }
    }
    release.send(()).unwrap();
    rpc.send(json!({"type":"shutdown"}));
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn abort_after_worker_idle_waits_for_unread_settlement() {
    let (dir, mut rpc, _, server) = rpc_at_gated_lifecycle_callback("gate-active");
    let paused_worker = pause_rpc_worker(&rpc);
    let worker_pid = paused_worker.0;
    rpc.send(json!({"type":"abort","id":"first-abort"}));
    rpc.send(json!({"type":"probe","id":"barrier"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["command"], "abort", "{event}");
        if event["id"] == "barrier" {
            break;
        }
    }

    let controller_pid = rpc.child.id() as i32;
    assert_eq!(unsafe { libc::kill(controller_pid, libc::SIGSTOP) }, 0);
    let paused_controller = PausedWorker(controller_pid);
    drop(paused_worker);
    wait_for_callback_file(
        dir.path(),
        "gate-settled",
        "callback-started",
        Duration::from_secs(45),
    );
    std::fs::write(dir.path().join("release-callback"), "").unwrap();

    let info = Command::new("ps")
        .args(["eww", "-p", &worker_pid.to_string(), "-o", "command="])
        .output()
        .unwrap();
    assert!(info.status.success());
    let info = std::str::from_utf8(&info.stdout).unwrap();
    let phase_path = info
        .split_whitespace()
        .find_map(|part| part.strip_prefix("PI_RS_RPC_WORKER_PHASE="))
        .expect("worker phase file");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let bytes = std::fs::read(phase_path).unwrap();
        let state = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
        if state & 3 == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "worker did not become idle");
        std::thread::sleep(Duration::from_millis(10));
    }
    rpc.send(json!({"type":"abort","id":"after-idle"}));
    rpc.send(json!({"type":"probe","id":"second-barrier"}));
    drop(paused_controller);

    let mut settled = false;
    let mut aborts = Vec::new();
    while aborts.len() < 2 {
        let event = rpc.next();
        if event["type"] == "agent_settled" {
            settled = true;
        }
        if event["command"] == "abort" {
            assert!(settled, "{event}");
            aborts.push(event);
        }
    }
    assert_abort_response(&aborts[0], json!("first-abort"));
    assert_abort_response(&aborts[1], json!("after-idle"));
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn abort_during_settled_hook_does_not_wait_for_controller_notifications() {
    let (dir, mut rpc, _, server) = rpc_at_gated_lifecycle_callback("gate-arrival");
    let pid = rpc.child.id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let paused = PausedWorker(pid);
    std::fs::write(dir.path().join("release-model"), "").unwrap();
    wait_for_callback_file(
        dir.path(),
        "gate-settled",
        "callback-started",
        Duration::from_secs(45),
    );
    rpc.send(json!({"type":"abort","id":"late"}));
    rpc.send(json!({"type":"probe","id":"barrier"}));
    drop(paused);

    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["command"] == "abort" {
            assert_abort_response(&event, json!("late"));
            break;
        }
    }
    std::fs::write(dir.path().join("release-callback"), "").unwrap();
    while rpc.next()["type"] != "agent_settled" {}
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn abort_cancels_new_prompt_after_worker_exits_in_settled_hook() {
    let (dir, mut rpc, _, server) = rpc_at_gated_lifecycle_callback("gate-settled");
    let paused = pause_rpc_worker(&rpc);
    assert_eq!(unsafe { libc::kill(paused.0, libc::SIGKILL) }, 0);
    drop(paused);
    while rpc.next()["type"] != "agent_settled" {}
    // The killed worker may leave its fixture subprocess running.
    std::fs::write(dir.path().join("release-callback"), "").unwrap();
    std::fs::remove_file(dir.path().join("gate-settled")).unwrap();
    std::fs::write(dir.path().join("gate-prestart"), "").unwrap();
    rpc.send(json!({"type":"prompt","id":"new-prompt","message":"must cancel"}));
    rpc.send(json!({"type":"abort","id":"new-abort"}));
    rpc.send(json!({"type":"probe","id":"barrier"}));
    let mut prompt = None;
    let mut abort = None;
    while prompt.is_none() || abort.is_none() {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        assert_ne!(event["type"], "request", "{event}");
        if event["id"] == "new-prompt" {
            prompt = Some(event.clone());
        }
        if event["id"] == "new-abort" {
            abort = Some(event);
        }
    }
    assert_eq!(prompt.unwrap()["success"], false);
    assert_abort_response(&abort.unwrap(), json!("new-abort"));
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn shutdown_and_eof_preserve_accepted_aborts() {
    for close_stdin in [false, true] {
        let (dir, mut rpc, _, server) = rpc_at_gated_lifecycle_callback("gate-active");
        queue_active_aborts(&mut rpc);
        wait_for_callback_file(
            dir.path(),
            "gate-settled",
            "callback-started",
            Duration::from_secs(45),
        );
        if close_stdin {
            drop(rpc.input.take());
        } else {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
            rpc.send(json!({"type":"abort","id":"shutdown-barrier"}));
            loop {
                let event = rpc.next();
                assert_ne!(event["id"], "shutdown", "{event}");
                if event["command"] == "abort" {
                    assert_abort_response(&event, json!("shutdown-barrier"));
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
        std::fs::write(dir.path().join("release-callback"), "").unwrap();
        let mut settled = false;
        let mut replies = Vec::new();
        let mut shutdown_seen = false;
        while let Ok(event) = rpc.events.recv_timeout(Duration::from_secs(20)) {
            if event["type"] == "agent_settled" {
                settled = true;
            }
            if event["command"] == "abort" {
                assert!(settled, "{event}");
                replies.push(event.clone());
            }
            if event["id"] == "shutdown" {
                assert_eq!(replies.len(), 3, "{event}");
                shutdown_seen = true;
            }
        }
        assert_eq!(replies.len(), 3, "EOF={close_stdin}");
        assert_abort_response(&replies[0], json!("first"));
        assert_abort_response(&replies[1], Value::Null);
        assert_abort_response(&replies[2], json!("missing"));
        assert_eq!(shutdown_seen, !close_stdin);
        assert!(rpc.child.wait().unwrap().success());
        server.join().unwrap();
    }
}

#[cfg(unix)]
#[test]
fn aborts_accepted_before_agent_start_receive_responses() {
    let (dir, mut rpc, _, server) = rpc_at_gated_lifecycle_callback("gate-prestart");
    queue_active_aborts(&mut rpc);
    let mut replies = Vec::new();
    loop {
        let event = rpc.next();
        if event["command"] == "abort" {
            replies.push(event);
            if replies.len() == 3 {
                break;
            }
        }
    }
    assert_abort_response(&replies[0], json!("first"));
    assert_abort_response(&replies[1], Value::Null);
    assert_abort_response(&replies[2], json!("missing"));
    std::fs::write(dir.path().join("release-active"), "").unwrap();
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    while rpc.next()["id"] != "shutdown" {}
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
fn rpc_at_gated_lifecycle_callback(
    gate: &str,
) -> (
    tempfile::TempDir,
    Rpc,
    std::path::PathBuf,
    std::thread::JoinHandle<()>,
) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(gate), "").unwrap();
    let active_gate = gate == "gate-active" || gate == "gate-prestart";
    if gate == "gate-active" || gate == "gate-arrival" {
        std::fs::write(dir.path().join("gate-settled"), "").unwrap();
    }
    let model = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/chat/completions", model.local_addr().unwrap());
    std::fs::write(dir.path().join("models.json"), json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-thinking","reasoning":true,"thinkingLevelMap":{"low":"low","high":"high"}}]
        }}}).to_string()).unwrap();
    let arrival_gate = gate == "gate-arrival";
    let server_root = dir.path().to_path_buf();
    let server = std::thread::spawn(move || {
        if active_gate {
            return;
        }
        let (socket, input) = read_loopback_request(&model);
        assert_eq!(input["reasoning_effort"], "low");
        if arrival_gate {
            wait_for_callback_file(
                &server_root,
                "gate-arrival",
                "release-model",
                Duration::from_secs(45),
            );
        }
        write_loopback_response(
            socket,
            "200 OK",
            "text/event-stream",
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ),
        );
    });
    let session = dir.path().join("session.jsonl");
    let extension = selection_hook(dir.path());
    let mut rpc = Rpc::start_inner(
        dir.path(),
        false,
        &[
            "--offline",
            "--no-skills",
            "--endpoint",
            &endpoint,
            "--provider",
            "fixture",
            "--model",
            "fixture-thinking",
            "--thinking",
            "low",
            "--session",
            session.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"prompt","message":"finish a turn"}));
    if arrival_gate {
        while rpc.next()["type"] != "agent_start" {}
    } else {
        wait_for_callback_file(
            dir.path(),
            gate,
            if active_gate {
                "active-started"
            } else {
                "callback-started"
            },
            Duration::from_secs(45),
        );
    }
    (dir, rpc, session, server)
}

#[cfg(unix)]
fn wait_for_callback_file(root: &std::path::Path, gate: &str, file: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while !root.join(file).exists() {
        assert!(Instant::now() < deadline, "{gate} did not create {file}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
fn check_thinking_during_turn_end(gate: &str, shutdown_while_blocked: bool) {
    let (dir, mut rpc, session, server) = rpc_at_gated_lifecycle_callback(gate);
    rpc.send(json!({"type":"set_thinking_level","id":"thinking","level":"high"}));
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut committed = false;
    loop {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| panic!("{gate} held the thinking acknowledgement: {error}"));
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] == "entry_appended"
            && event["entry"]["type"] == "thinking_level_change"
            && event["entry"]["thinkingLevel"] == "high"
        {
            committed = true;
        }
        if event["type"] == "response" && event["id"] == "thinking" {
            assert!(committed);
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    wait_for_callback_file(dir.path(), gate, "selections.jsonl", Duration::from_secs(6));
    std::fs::write(dir.path().join("release-hook"), "").unwrap();
    if !shutdown_while_blocked {
        std::fs::write(dir.path().join("release-callback"), "").unwrap();
        loop {
            if rpc.next()["type"] == "agent_settled" {
                break;
            }
        }
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| {
                std::fs::write(dir.path().join("release-callback"), "").unwrap();
                panic!("{gate} delayed shutdown after acknowledging thinking: {error}");
            });
        if event["id"] == "shutdown" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
    let saved = pi_rs::Session::snapshot(&session).unwrap();
    assert_eq!(saved.model_selection().unwrap().1.as_deref(), Some("high"));
    if shutdown_while_blocked {
        assert!(!dir.path().join("release-callback").exists());
        let plan = saved
            .records()
            .iter()
            .find_map(|record| match &record.event {
                pi_rs::Event::SourceEntry { format, entry }
                    if format == "pi-rs:turn-end-plan-v1" =>
                {
                    Some(entry)
                }
                _ => None,
            })
            .expect("cancelled turn still records its boundary plan");
        assert_eq!(plan["should_continue"], false);
        assert_eq!(plan["entries"], json!([]));
        assert_eq!(saved.pending_extension_boundary_run(), None);
        assert!(saved.records().iter().any(|record| {
            matches!(&record.event, pi_rs::Event::Assistant { content, .. } if content == "done")
        }));
    }
}

#[cfg(unix)]
fn gated_rpc_selection(root: &std::path::Path) -> (Rpc, std::net::TcpListener) {
    use std::os::unix::fs::PermissionsExt;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    std::fs::write(
        root.join("selection-port"),
        listener.local_addr().unwrap().port().to_string(),
    )
    .unwrap();
    std::fs::write(
        root.join("models.json"),
        r#"{"providers":{"ollama":{"models":[{"id":"alpha","reasoning":true},{"id":"beta","reasoning":true}]}}}"#,
    ).unwrap();
    let extension = root.join("gated-selection.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, socket, sys
from pathlib import Path
request = json.load(sys.stdin)
response = {'Ok':None}
following = Path(sys.argv[0]).stem == 'following-selection'
if request['type'] == 'describe':
    response['Ok'] = {
        'id':'following-selection' if following else 'gated-selection',
        'dependencies':['gated-selection'] if following else [], 'commands':[], 'tools':[],
        'lifecycle_hook':True, 'model_selection_hook':True, 'session_lifecycle_hook':not following,
    }
elif request['type'] == 'lifecycle':
    event = request['event']
    name = event.get('level', event['type'])
    if name in ('low', 'medium') or (name == 'model_select' and Path('gate-model').exists()):
        port = int(Path('selection-port').read_text())
        with socket.create_connection(('127.0.0.1', port), timeout=28) as gate:
            gate.sendall(name.encode() + b'\n')
            assert gate.recv(1) == b'R'
    with open('selection-finished', 'a') as log:
        log.write(('following_' if following else '') + name + '\n')
    if name == 'model_select' and not following and Path('model-error-sentinel').exists():
        response = {'Err':'lifecycle hook timed out'}
print(json.dumps({'version':1,'response':response}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut args = vec![
        "--offline",
        "--model",
        "alpha",
        "--thinking",
        "off",
        "--extension",
        extension.to_str().unwrap(),
    ];
    let following = root.join("following-selection.py");
    if root.join("model-error-sentinel").exists() {
        std::fs::copy(&extension, &following).unwrap();
        std::fs::set_permissions(&following, std::fs::Permissions::from_mode(0o755)).unwrap();
        args.extend(["--extension", following.to_str().unwrap()]);
    }
    let rpc = Rpc::start_with_args(root, &args);
    (rpc, listener)
}

#[cfg(unix)]
fn selection_gate(listener: &std::net::TcpListener, level: &str) -> std::net::TcpStream {
    let deadline = Instant::now() + Duration::from_secs(12);
    let gate = loop {
        match listener.accept() {
            Ok((gate, _)) => break gate,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("waiting for {level} selection: {error}"),
        }
    };
    gate.set_nonblocking(false).unwrap();
    gate.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut name = String::new();
    BufReader::new(&gate).read_line(&mut name).unwrap();
    assert_eq!(name.trim_end(), level);
    gate
}

#[cfg(unix)]
fn selection_response(rpc: &Rpc, id: &str, until: Instant) -> Option<Value> {
    loop {
        match rpc
            .events
            .recv_timeout(until.saturating_duration_since(Instant::now()))
        {
            Ok(value) if value["type"] == "response" && value["id"] == id => return Some(value),
            Ok(_) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => return None,
            Err(error) => panic!("RPC disconnected while waiting for {id}: {error}"),
        }
    }
}

#[cfg(unix)]
fn expect_selection_response(rpc: &Rpc, id: &str) {
    let response = selection_response(rpc, id, Instant::now() + Duration::from_secs(20))
        .unwrap_or_else(|| panic!("RPC did not acknowledge {id}"));
    assert_eq!(response["success"], true, "{response}");
}

#[cfg(unix)]
fn hold_two_thinking_selections(
    rpc: &mut Rpc,
    listener: &std::net::TcpListener,
) -> std::net::TcpStream {
    rpc.send(json!({"type":"set_thinking_level","level":"low","id":"low"}));
    expect_selection_response(rpc, "low");
    let low = selection_gate(listener, "low");
    rpc.send(json!({"type":"set_thinking_level","level":"medium","id":"medium"}));
    expect_selection_response(rpc, "medium");
    low
}

#[cfg(unix)]
#[test]
fn rpc_model_selection_timeout_excludes_queued_thinking_hooks() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rpc, listener) = gated_rpc_selection(dir.path());
    let mut low = hold_two_thinking_selections(&mut rpc, &listener);
    let submitted = Instant::now();
    rpc.send(json!({"type":"set_model","provider":"ollama","modelId":"beta","id":"model"}));

    // Both callbacks are accepted while held, and their combined queue time
    // exceeds the old 15-second frontend completion timeout.
    assert_eq!(
        selection_response(&rpc, "model", submitted + Duration::from_secs(8)),
        None
    );
    low.write_all(b"R").unwrap();
    let mut medium = selection_gate(&listener, "medium");
    assert_eq!(
        selection_response(&rpc, "model", submitted + Duration::from_secs(17)),
        None
    );
    medium.write_all(b"R").unwrap();

    expect_selection_response(&rpc, "model");
    assert_eq!(
        std::fs::read_to_string(dir.path().join("selection-finished")).unwrap(),
        "session_start\nlow\nmedium\nmodel_select\n",
    );
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    expect_selection_response(&rpc, "stop");
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn rpc_drains_accepted_thinking_hooks_before_shutdown_and_replacement() {
    for command in ["shutdown", "new_session"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rpc, listener) = gated_rpc_selection(dir.path());
        let mut low = hold_two_thinking_selections(&mut rpc, &listener);
        rpc.send(json!({"type":command,"id":"stop"}));
        assert_eq!(
            selection_response(&rpc, "stop", Instant::now() + Duration::from_secs(2)),
            None
        );
        low.write_all(b"R").unwrap();
        let mut medium = selection_gate(&listener, "medium");
        medium.write_all(b"R").unwrap();
        expect_selection_response(&rpc, "stop");

        let expected = if command == "shutdown" {
            "session_start\nlow\nmedium\nsession_shutdown\n"
        } else {
            "session_start\nlow\nmedium\nsession_shutdown\nsession_start\n"
        };
        // A replacement process may acknowledge startup before its session
        // start hook has returned. The old session must already be drained.
        let finished = std::fs::read_to_string(dir.path().join("selection-finished")).unwrap();
        assert!(
            finished.starts_with("session_start\nlow\nmedium\nsession_shutdown\n"),
            "{finished:?}"
        );
        if command == "new_session" {
            rpc.send(json!({"type":"shutdown","id":"replacement-stop"}));
            expect_selection_response(&rpc, "replacement-stop");
            assert_eq!(
                std::fs::read_to_string(dir.path().join("selection-finished")).unwrap(),
                format!("{expected}session_shutdown\n")
            );
        } else {
            assert_eq!(finished, expected);
        }
        assert!(rpc.child.wait().unwrap().success());
    }
}

#[cfg(unix)]
#[test]
fn rpc_model_selection_logs_timeout_text_as_an_ordinary_hook_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("model-error-sentinel"), "").unwrap();
    let (mut rpc, _listener) = gated_rpc_selection(dir.path());
    rpc.send(json!({"type":"set_model","provider":"ollama","modelId":"beta","id":"model"}));

    let mut logged = false;
    let mut selected = false;
    while !logged || !selected {
        let event = rpc.next();
        if event["type"] == "extension_error" {
            assert_eq!(event["event"], "model_select");
            assert_eq!(event["message"], "lifecycle hook timed out");
            logged = true;
        }
        if event["type"] == "response" && event["id"] == "model" {
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["id"], "beta");
            assert_eq!(
                std::fs::read_to_string(dir.path().join("selection-finished")).unwrap(),
                "session_start\nmodel_select\nfollowing_model_select\n",
            );
            selected = true;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    expect_selection_response(&rpc, "stop");
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn rpc_model_selection_reports_callback_timeout_after_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("gate-model"), "").unwrap();
    let (mut rpc, listener) = gated_rpc_selection(dir.path());
    rpc.send(json!({"type":"set_model","provider":"ollama","modelId":"beta","id":"model"}));
    let _held = selection_gate(&listener, "model_select");
    let response = selection_response(&rpc, "model", Instant::now() + Duration::from_secs(20))
        .expect("model callback should time out");
    assert_eq!(response["success"], false, "{response}");
    assert!(
        response["error"]
            .as_str()
            .unwrap()
            .contains("model selection notification timed out"),
        "{response}"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("selection-finished")).unwrap(),
        "session_start\n",
    );
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    expect_selection_response(&rpc, "stop");
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn rpc_selection_shutdown_drain_has_a_deadline_and_can_be_interrupted() {
    use std::io::Read;

    for interrupted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rpc, listener) = gated_rpc_selection(dir.path());
        let _held = hold_two_thinking_selections(&mut rpc, &listener);
        rpc.send(json!({"type":"shutdown","id":"stop"}));

        if interrupted {
            assert_eq!(
                selection_response(&rpc, "stop", Instant::now() + Duration::from_secs(1)),
                None
            );
            let deadline = Instant::now() + Duration::from_secs(8);
            assert_eq!(
                unsafe { libc::kill(rpc.child.id() as libc::pid_t, libc::SIGINT) },
                0
            );
            while rpc.child.try_wait().unwrap().is_none() {
                assert!(
                    Instant::now() < deadline,
                    "SIGINT did not interrupt the shutdown drain"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        } else {
            expect_selection_response(&rpc, "stop");
            assert!(rpc.child.wait().unwrap().success());
        }

        let mut stderr = String::new();
        rpc.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        let diagnostic = if interrupted {
            "shutdown drain interrupted"
        } else {
            "shutdown drain timed out"
        };
        assert!(stderr.contains(diagnostic), "{stderr}");
        let finished = std::fs::read_to_string(dir.path().join("selection-finished")).unwrap();
        assert!(
            !finished
                .lines()
                .any(|event| matches!(event, "low" | "medium")),
            "{finished}"
        );
    }
}
