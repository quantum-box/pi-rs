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
        gate: Option<(&str, &std::path::Path)>,
    ) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command.current_dir(root).env("PI_RS_HOME", root);
        if let Some((name, path)) = gate {
            command.env(name, path);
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
    fn response(&self, id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let event = self
                .events
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("RPC did not acknowledge {id}: {error}"));
            if event["type"] == "response" && event["id"] == id {
                return event;
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn idle_clear_queue_and_configure_follow_submission_order() {
    use pi_rs::{AgentInput, InputKind, QueuedInput, Session};
    use std::os::unix::fs::PermissionsExt;

    for clear_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let initial = root.join("initial.jsonl");
        let target = root.join("target.jsonl");
        for (path, content) in [(&initial, "initial"), (&target, "target")] {
            let mut session = Session::open(path).unwrap();
            session.set_working_directory(root).unwrap();
            AgentInput::from(QueuedInput {
                id: uuid::Uuid::new_v4(),
                kind: InputKind::FollowUp,
                content: content.into(),
            })
            .apply(&mut session, &mut |_| {})
            .unwrap();
        }
        std::fs::write(
            root.join("models.json"),
            r#"{"providers":{"fixture":{"api":"openai-completions","baseUrl":"http://127.0.0.1:1/v1","apiKey":"fixture","models":[{"id":"fixture-model"}]}}}"#,
        )
        .unwrap();
        let extension = root.join("gated-session.py");
        std::fs::write(
            &extension,
            r#"#!/usr/bin/env python3
import json, sys, time
from pathlib import Path

request = json.load(sys.stdin)
result = None
if request["type"] == "describe":
    result = {"id":"gated-session","dependencies":[],"commands":[],"tools":[],
              "lifecycle_hook":True,"session_lifecycle_hook":True,"input_hook":True}
elif request["type"] == "input":
    result = {"action":"continue"}
elif request["type"] == "lifecycle" and request["event"]["type"] == "session_start":
    Path("start-entered").touch()
    deadline = time.monotonic() + 20
    while not Path("start-release").exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert Path("start-release").exists(), "session start gate timed out"
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
        )
        .unwrap();
        std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut rpc = Rpc::start_inner(
            root,
            false,
            &[
                "--offline",
                "--no-skills",
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                initial.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
                "serve",
            ],
        );
        wait_for_callback_file(
            root,
            "session start",
            "start-entered",
            Duration::from_secs(20),
        );
        let clear = json!({"type":"clear_queue","id":"clear"});
        let configure = json!({"type":"configure","model":"fixture-model","session":target});
        if clear_first {
            rpc.send(clear);
            rpc.send(configure);
        } else {
            rpc.send(configure);
            rpc.send(clear);
        }
        // The reader acknowledges this while the session start hook still
        // holds the journal loop, after both controls have been submitted.
        rpc.send(json!({"type":"get_commands","id":"read"}));
        assert_eq!(rpc.response("read")["success"], true);
        std::fs::write(root.join("start-release"), "").unwrap();

        let response = rpc.response("clear");
        assert_eq!(response["success"], true, "{response}");
        let (cleared, preserved, expected) = if clear_first {
            (&initial, &target, "initial")
        } else {
            (&target, &initial, "target")
        };
        assert_eq!(response["data"]["followUp"], json!([expected]));
        assert!(
            Session::snapshot(cleared)
                .unwrap()
                .queued_inputs()
                .is_empty()
        );
        assert_eq!(
            Session::snapshot(preserved).unwrap().queued_inputs()[0]
                .input
                .content,
            if clear_first { "target" } else { "initial" }
        );

        rpc.send(json!({"type":"clear_queue","id":"current"}));
        let response = rpc.response("current");
        let remaining = if clear_first {
            json!(["target"])
        } else {
            json!([])
        };
        assert_eq!(response["data"]["followUp"], remaining);
        rpc.send(json!({"type":"shutdown"}));
        assert!(rpc.child.wait().unwrap().success());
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
    shutdown_with_input_blocking_mode(true, false);
}

#[cfg(unix)]
#[test]
fn shutdown_starts_input_grace_while_mode_waits_for_gated_hook() {
    shutdown_with_input_blocking_mode(false, false);
}

#[cfg(unix)]
#[test]
fn eof_starts_input_grace_while_mode_waits_for_gated_hook() {
    shutdown_with_input_blocking_mode(false, true);
}

#[cfg(unix)]
fn start_input_gated_rpc(root: &std::path::Path, hold_startup: bool) -> Rpc {
    use std::os::unix::fs::PermissionsExt;
    if hold_startup {
        std::fs::write(root.join("hold-startup"), "").unwrap();
    }
    let script = root.join("hook.py");
    std::fs::write(
        &script,
        r##"#!/usr/bin/env python3
import json, os, sys, time
r=json.load(sys.stdin)
if r['type']=='describe':
    startup=os.path.exists(os.path.join(os.environ['PI_RS_HOME'],'hold-startup'))
    result={'id':'gate','dependencies':[],'commands':[],'tools':[],'input_hook':True,
            'lifecycle_hook':startup,'session_lifecycle_hook':startup,'session_info_hook':startup}
elif r['type']=='lifecycle' and r['event']['type'] in ('session_start','session_info_changed'):
    root=os.environ['PI_RS_HOME']
    gate='start' if r['event']['type']=='session_start' else 'rename'
    open(os.path.join(root,gate+'-entered'),'w').close()
    release=os.path.join(root,gate+'-release')
    deadline = time.monotonic() + 20
    while not os.path.exists(release) and time.monotonic() < deadline:
        time.sleep(0.01)
    assert os.path.exists(release), f'{gate} gate timed out'
    result=None
elif r['type']=='input':
    root=os.environ['PI_RS_HOME']
    open(os.path.join(root,'hook-entered'),'w').close()
    deadline = time.monotonic() + 30
    while not os.path.exists(os.path.join(root,'hook-release')) and time.monotonic() < deadline:
        time.sleep(0.01)
    assert os.path.exists(os.path.join(root,'hook-release')), 'input gate timed out'
    result={'action':'handled'}
else: result=None
print(json.dumps({'version':1,'response':{'Ok':result}}))
"##,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    Rpc::start_with_args(
        root,
        &["--offline", "--extension", script.to_str().unwrap()],
    )
}

#[cfg(unix)]
#[test]
fn shutdown_queued_at_startup_starts_input_grace_when_mode_reaches_gated_hook() {
    shutdown_queued_at_startup_with_input_blocking_mode(false);
}

#[cfg(unix)]
#[test]
fn shutdown_queued_at_startup_preserves_input_then_mode_when_hook_completes() {
    shutdown_queued_at_startup_with_input_blocking_mode(true);
}

#[cfg(unix)]
#[test]
fn mode_input_grace_waits_for_session_start_at_shutdown_and_eof() {
    let mut runs = Vec::new();
    for close_stdin in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut rpc = start_input_gated_rpc(root, true);
        wait_for_callback_file(root, "startup", "start-entered", Duration::from_secs(20));
        // Dispatch the input and mode during startup by sending no snapshot first.
        rpc.send(json!({"type":"steer","id":"steer","message":"hold"}));
        rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
        if !close_stdin {
            rpc.send(json!({"type":"shutdown","id":"stop"}));
        }
        rpc.send(json!({"type":"abort_bash","id":"barrier"}));
        assert_eq!(rpc.response("barrier")["success"], true);
        if close_stdin {
            drop(rpc.input.take());
        }
        runs.push((dir, rpc, close_stdin));
    }

    // Startup outlasts the input grace on both exit paths.
    std::thread::sleep(Duration::from_secs(6));
    for (dir, mut rpc, close_stdin) in runs {
        std::fs::write(dir.path().join("hook-release"), "").unwrap();
        std::fs::write(dir.path().join("start-release"), "").unwrap();
        assert_eq!(rpc.response("steer")["success"], true);
        assert_eq!(rpc.response("mode")["success"], true);
        if !close_stdin {
            assert_eq!(rpc.response("stop")["success"], true);
        }
        assert!(rpc.child.wait().unwrap().success());
    }
}

#[cfg(unix)]
#[test]
fn shutdown_waits_for_mode_behind_busy_session_rename() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut rpc = start_input_gated_rpc(root, true);
    wait_for_callback_file(root, "startup", "start-entered", Duration::from_secs(20));
    std::fs::write(root.join("start-release"), "").unwrap();

    rpc.send(json!({"type":"set_session_name","id":"name","name":"Hold the journal owner"}));
    assert_eq!(rpc.response("name")["success"], true);
    wait_for_callback_file(root, "rename", "rename-entered", Duration::from_secs(20));
    // A running shell makes RPC send the second rename to the worker.
    rpc.send(json!({"type":"bash","id":"shell","command":"sleep 15","excludeFromContext":true}));
    rpc.send(json!({"type":"set_session_name","id":"busy-name","name":"Second name"}));
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort","id":"barrier"}));
    assert_eq!(rpc.response("barrier")["success"], true);

    std::thread::sleep(Duration::from_secs(6));
    std::fs::write(root.join("rename-release"), "").unwrap();
    let (mut name_seen, mut mode_seen) = (false, false);
    loop {
        let event = rpc.next();
        if event["type"] != "response" {
            continue;
        }
        match event["id"].as_str() {
            Some("busy-name") => name_seen = true,
            Some("mode") => mode_seen = true,
            Some("stop") => {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
            _ => continue,
        }
        assert_eq!(event["success"], true, "{event}");
    }
    assert!(
        name_seen && mode_seen,
        "shutdown overtook the rename or mode"
    );
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn startup_shutdown_waits_for_mode_with_clear_queued_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut rpc = start_input_gated_rpc(root, true);
    wait_for_callback_file(root, "startup", "start-entered", Duration::from_secs(20));
    rpc.send(json!({"type":"set_session_name","id":"name","name":"Hold the journal owner"}));
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort_bash","id":"startup-barrier"}));
    assert_eq!(rpc.response("startup-barrier")["success"], true);

    std::fs::write(root.join("start-release"), "").unwrap();
    assert_eq!(rpc.response("name")["success"], true);
    wait_for_callback_file(root, "rename", "rename-entered", Duration::from_secs(20));
    // The deferred mode and clear are dispatched before this abort is read.
    // The rename callback keeps the journal owner from processing either.
    rpc.send(json!({"type":"abort","id":"dispatch-barrier"}));
    assert_eq!(rpc.response("dispatch-barrier")["success"], true);

    // After the input grace would have expired, verify that the parent still
    // services abort while the mode is waiting for the unrelated callback.
    std::thread::sleep(Duration::from_secs(6));
    rpc.send(json!({"type":"abort","id":"late-abort"}));
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("shutdown stopped servicing abort while the rename callback was pending");
        if event["type"] == "response" {
            assert_eq!(event["id"], "late-abort", "{event}");
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }

    std::fs::write(root.join("rename-release"), "").unwrap();
    let (mut mode_seen, mut clear_seen) = (false, false);
    loop {
        let event = rpc.next();
        if event["type"] != "response" {
            continue;
        }
        assert_eq!(event["success"], true, "{event}");
        match event["id"].as_str() {
            Some("mode") => mode_seen = true,
            Some("clear") => clear_seen = true,
            Some("stop") => break,
            _ => panic!("unexpected response: {event}"),
        }
    }
    assert!(
        mode_seen && clear_seen,
        "shutdown overtook the mode or clear"
    );
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn deferred_shutdown_keeps_applied_mode_write_live_after_later_input_expires() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let settings_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("settings.lock"))
        .unwrap();
    settings_lock.lock().unwrap();
    let mut rpc = start_input_gated_rpc(root, true);
    wait_for_callback_file(root, "startup", "start-entered", Duration::from_secs(20));
    rpc.send(json!({"type":"get_state","id":"startup-state"}));
    rpc.send(json!({"type":"set_steering_mode","id":"first","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"applied"}));
    rpc.send(json!({"type":"steer","id":"input","message":"hold"}));
    rpc.send(json!({"type":"set_follow_up_mode","id":"second","mode":"all"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort_bash","id":"queued"}));
    assert_eq!(rpc.response("queued")["success"], true);
    std::fs::write(root.join("start-release"), "").unwrap();
    assert_eq!(rpc.response("applied")["data"]["steeringMode"], "all");
    wait_for_callback_file(root, "input hook", "hook-entered", Duration::from_secs(20));

    // The second mode is behind the hook. The first only needs a settings
    // write. Abort must remain available while that write holds up shutdown.
    std::thread::sleep(Duration::from_secs(6));
    rpc.send(json!({"type":"abort_bash","id":"after-grace"}));
    assert_eq!(rpc.response("after-grace")["success"], true);
    std::fs::write(root.join("hook-release"), "").unwrap();
    assert_eq!(rpc.response("input")["success"], true);
    settings_lock.unlock().unwrap();
    for id in ["first", "second", "stop"] {
        assert_eq!(rpc.response(id)["success"], true, "{id}");
    }
    assert!(rpc.child.wait().unwrap().success());
    let settings: Value =
        serde_json::from_slice(&std::fs::read(root.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["steeringMode"], "all");
    assert_eq!(settings["followUpMode"], "all");
}

#[cfg(unix)]
#[test]
fn deferred_shutdown_restarts_input_grace_after_mode_settings_wait() {
    restart_input_grace_after_mode_settings_wait(false);
}

#[cfg(unix)]
#[test]
fn eof_restarts_input_grace_after_clear_and_mode_settings_wait() {
    restart_input_grace_after_mode_settings_wait(true);
}

#[cfg(unix)]
fn restart_input_grace_after_mode_settings_wait(close_stdin: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let settings_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("settings.lock"))
        .unwrap();
    settings_lock.lock().unwrap();

    let mut rpc = start_input_gated_rpc(root, true);
    wait_for_callback_file(root, "startup", "start-entered", Duration::from_secs(20));
    rpc.send(json!({"type":"get_state","id":"startup-state"}));
    rpc.send(json!({"type":"steer","id":"first-input","message":"first"}));
    rpc.send(json!({"type":"set_steering_mode","id":"first-mode","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"applied"}));
    rpc.send(json!({"type":"clear_queue","id":"first-clear"}));
    rpc.send(json!({"type":"set_auto_retry","id":"settings","enabled":false}));
    rpc.send(json!({"type":"steer","id":"second-input","message":"second"}));
    rpc.send(json!({"type":"set_follow_up_mode","id":"second-mode","mode":"all"}));
    if !close_stdin {
        rpc.send(json!({"type":"shutdown","id":"stop"}));
    }
    rpc.send(json!({"type":"abort_bash","id":"startup-barrier"}));
    assert_eq!(rpc.response("startup-barrier")["success"], true);

    std::fs::write(root.join("start-release"), "").unwrap();
    assert_eq!(rpc.response("startup-state")["success"], true);
    wait_for_callback_file(
        root,
        "first input hook",
        "hook-entered",
        Duration::from_secs(20),
    );
    // The first mode and clear have been dispatched behind the held input
    // before abort can be read.
    rpc.send(json!({"type":"abort","id":"first-barrier"}));
    assert_eq!(rpc.response("first-barrier")["success"], true);
    if close_stdin {
        drop(rpc.input.take());
        // Let the parent observe EOF while the first hook and clear are held.
        std::thread::sleep(Duration::from_millis(250));
    }
    std::fs::write(root.join("hook-release"), "").unwrap();
    assert_eq!(rpc.response("first-input")["success"], true);
    assert_eq!(rpc.response("applied")["data"]["steeringMode"], "all");
    assert_eq!(rpc.response("first-clear")["success"], true);

    // Only the settings write is holding up the second pair. Keep the lock
    // through the first wait's original deadline.
    std::fs::remove_file(root.join("hook-entered")).unwrap();
    std::fs::remove_file(root.join("hook-release")).unwrap();
    std::thread::sleep(Duration::from_secs(6));
    settings_lock.unlock().unwrap();
    assert_eq!(rpc.response("first-mode")["success"], true);
    assert_eq!(rpc.response("settings")["success"], true);

    wait_for_callback_file(
        root,
        "second input hook",
        "hook-entered",
        Duration::from_secs(20),
    );
    if close_stdin {
        // Give the parent time to dispatch the deferred mode while the hook is held.
        std::thread::sleep(Duration::from_millis(250));
    } else {
        rpc.send(json!({"type":"abort","id":"second-barrier"}));
        assert_eq!(rpc.response("second-barrier")["success"], true);
    }
    std::fs::write(root.join("hook-release"), "").unwrap();
    assert_eq!(rpc.response("second-input")["success"], true);
    assert_eq!(rpc.response("second-mode")["success"], true);
    if !close_stdin {
        assert_eq!(rpc.response("stop")["success"], true);
    }
    assert!(rpc.child.wait().unwrap().success());
}

#[cfg(unix)]
fn shutdown_queued_at_startup_with_input_blocking_mode(release_hook: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut rpc = start_input_gated_rpc(root, true);
    wait_for_callback_file(root, "startup", "start-entered", Duration::from_secs(20));
    // Hold all three operations behind a snapshot. The barrier proves shutdown
    // was accepted before either the input or the mode could be dispatched.
    rpc.send(json!({"type":"get_state","id":"state"}));
    rpc.send(json!({"type":"steer","id":"steer","message":"hold"}));
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort_bash","id":"barrier"}));
    assert_eq!(rpc.response("barrier")["success"], true);
    let shutdown_started = Instant::now();
    std::fs::write(root.join("start-release"), "").unwrap();
    assert_eq!(rpc.response("state")["success"], true);
    wait_for_callback_file(root, "input hook", "hook-entered", Duration::from_secs(20));
    assert_input_and_mode_drain(rpc, root, shutdown_started, release_hook, false);
}

#[cfg(unix)]
fn shutdown_with_input_blocking_mode(release_hook: bool, close_stdin: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut rpc = start_input_gated_rpc(dir.path(), false);
    rpc.send(json!({"type":"steer","id":"steer","message":"hold"}));
    wait_for_callback_file(
        dir.path(),
        "input hook",
        "hook-entered",
        Duration::from_secs(20),
    );
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    let shutdown_started = Instant::now();
    if !close_stdin {
        rpc.send(json!({"type":"shutdown","id":"stop"}));
    }
    assert_input_and_mode_drain(rpc, dir.path(), shutdown_started, release_hook, close_stdin);
}

#[cfg(unix)]
fn assert_input_and_mode_drain(
    mut rpc: Rpc,
    root: &std::path::Path,
    shutdown_started: Instant,
    release_hook: bool,
    close_stdin: bool,
) {
    rpc.send(json!({"type":"abort","id":"abort"}));
    if close_stdin {
        drop(rpc.input.take());
    }
    let deadline = shutdown_started + Duration::from_secs(12);
    let mut replies = Vec::new();
    let mut abort_seen = false;
    loop {
        let event = match rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            Ok(event) => event,
            Err(mpsc::RecvTimeoutError::Disconnected) if close_stdin => break,
            Err(error) => panic!(
                "RPC exit did not drain input and mode: {error}; abort={abort_seen}; {replies:?}"
            ),
        };
        if event["type"] != "response" {
            continue;
        }
        if event["id"] == "abort" {
            assert_eq!(event["success"], true, "{event}");
            abort_seen = true;
            if release_hook {
                std::fs::write(root.join("hook-release"), "").unwrap();
            }
        } else if event["id"] == "stop" {
            assert!(!close_stdin, "{event}");
            assert_eq!(event["success"], true, "{event}");
            break;
        } else {
            if !release_hook {
                assert!(
                    shutdown_started.elapsed() >= Duration::from_secs(5),
                    "{event}"
                );
            }
            replies.push(event);
        }
    }
    if close_stdin {
        assert!(rpc.child.wait().unwrap().success());
    }
    assert!(abort_seen);
    assert_eq!(replies.len(), 2, "{replies:?}");
    if release_hook {
        assert_eq!(replies[0]["id"], "steer");
        assert_eq!(replies[1]["id"], "mode");
        assert!(
            replies.iter().all(|reply| reply["success"] == true),
            "{replies:?}"
        );
    } else {
        for (id, error) in [
            (
                "steer",
                "input worker exited before acknowledging the request",
            ),
            (
                "mode",
                "mode worker exited before acknowledging the request",
            ),
        ] {
            let reply = replies
                .iter()
                .find(|reply| reply["id"] == id)
                .unwrap_or_else(|| panic!("missing {id} reply: {replies:?}"));
            assert_eq!(reply["success"], false, "{reply}");
            assert_eq!(reply["error"], error, "{reply}");
        }
    }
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

fn loopback_model(root: &std::path::Path) -> std::net::TcpListener {
    loopback_model_with_input(root, &["text"])
}

fn loopback_model_with_input(root: &std::path::Path, input: &[&str]) -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        root.join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-model","input":input}]
        }}})
        .to_string(),
    )
    .unwrap();
    listener
}

#[cfg(unix)]
#[test]
fn rpc_balances_a_turn_triggered_by_agent_settled_after_preparation_failure() {
    use pi_rs::{Event, RunState, Session};
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let journal = root.join("session.jsonl");
    let extension = root.join("settled-trigger.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys
root = pathlib.Path(os.environ["PI_RS_HOME"])
triggered = root / "triggered"
if "--pi-rs-extension-v2" in sys.argv:
    request = json.loads(sys.stdin.readline())["request"]
    if request["event"]["type"] == "agent_settled" and not triggered.exists():
        assert (root / "failure-boundary").exists()
        assert not request["event"]["aborted"]
        triggered.touch()
        print(json.dumps({"type":"send_message","delivery":"triggerTurn",
                          "message":{"customType":"recovery","content":"settled trigger","display":True}}), flush=True)
        assert json.loads(sys.stdin.readline()) == {"Ok":None}
    print(json.dumps({"type":"complete","response":{"Ok":None}}), flush=True)
    sys.exit()

request = json.load(sys.stdin)
response = {"Ok":None}
if request["type"] == "describe":
    response = {"Ok":{"id":"settled-trigger","dependencies":[],"commands":[],"tools":[],
                      "lifecycle_hook":True,"lifecycle_host_calls":True,"agent_before_settle_hook":True}}
elif request["type"] == "context":
    response = {"Ok":request["request"]}
elif request["type"] == "before_request":
    response = {"Ok":request["request"]} if triggered.exists() else {"Err":"fixture preparation failed"}
elif request["type"] == "agent_before_settle":
    if request["event"]["outcome"] == "error":
        (root / "failure-boundary").touch()
    response = {"Ok":{}}
print(json.dumps({"version":1,"response":response}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = loopback_model(root);
    let server = std::thread::spawn(move || {
        let (socket, request) = read_loopback_request(&listener);
        assert_eq!(
            request["messages"]
                .to_string()
                .matches("settled trigger")
                .count(),
            1
        );
        write_loopback_response(
            socket,
            "200 OK",
            "text/event-stream",
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"recovered\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ),
        );
    });
    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"set_auto_retry","id":"retry","enabled":false}));
    assert_eq!(rpc.response("retry")["success"], true);
    rpc.send(json!({"type":"prompt","id":"prompt","message":"initial prompt"}));
    assert_eq!(rpc.response("prompt")["data"]["disposition"], "started");

    let mut order = Vec::new();
    let mut ends = Vec::new();
    loop {
        let event = rpc.next();
        match event["type"].as_str() {
            Some("agent_start") => order.push("agent_start"),
            Some("agent_end") => {
                order.push("agent_end");
                ends.push(event);
            }
            Some("agent_settled") => {
                assert_eq!(event["aborted"], false, "{event}");
                break;
            }
            _ => {}
        }
    }
    assert_eq!(
        order,
        ["agent_start", "agent_end", "agent_start", "agent_end"]
    );
    assert_eq!(ends[0]["success"], false);
    let failure = ends[0]["messages"].as_array().unwrap();
    assert_eq!(failure.len(), 1);
    assert_eq!(failure[0]["stopReason"], "error");
    assert!(
        failure[0]["errorMessage"]
            .as_str()
            .unwrap()
            .contains("fixture preparation failed")
    );
    assert_eq!(ends[1]["success"], true);
    let recovery = ends[1]["messages"].as_array().unwrap();
    assert_eq!(recovery.len(), 2);
    assert_eq!(recovery[0]["content"], "settled trigger");
    assert_eq!(recovery[1]["content"][0]["text"], "recovered");

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();

    let session = Session::snapshot(&journal).unwrap();
    let runs: Vec<_> = session
        .records()
        .iter()
        .filter_map(|record| match record.event {
            Event::Run {
                state: RunState::Running,
                ..
            } => record.run_id,
            _ => None,
        })
        .collect();
    assert_eq!(runs.len(), 2);
    assert_ne!(runs[0], runs[1]);
    assert!(session.pending_custom_trigger().is_none());
}

#[cfg(unix)]
#[test]
fn rpc_preserves_completed_run_when_its_settled_trigger_is_aborted_before_start() {
    use pi_rs::{Event, RunState, Session};
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let journal = root.join("session.jsonl");
    let extension = root.join("settled-trigger-abort.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
root = pathlib.Path(os.environ["PI_RS_HOME"])
triggered = root / "triggered"
if "--pi-rs-extension-v2" in sys.argv:
    request = json.loads(sys.stdin.readline())["request"]
    if request["event"]["type"] == "agent_settled" and not triggered.exists():
        assert not request["event"]["aborted"]
        triggered.touch()
        print(json.dumps({"type":"send_message","delivery":"triggerTurn",
                          "message":{"customType":"startup","content":"follow-up","display":True}}), flush=True)
        assert json.loads(sys.stdin.readline()) == {"Ok":None}
    print(json.dumps({"type":"complete","response":{"Ok":None}}), flush=True)
    sys.exit()

request = json.load(sys.stdin)
result = None
if request["type"] == "describe":
    result = {"id":"settled-trigger-abort","dependencies":[],"commands":[],"tools":[],
              "lifecycle_hook":True,"lifecycle_host_calls":True,"before_agent_start_hook":True}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
elif request["type"] == "before_agent_start":
    if triggered.exists():
        (root / "trigger-preflight-entered").touch()
        time.sleep(15)
    result = {}
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = loopback_model(root);
    let server = std::thread::spawn(move || {
        let (socket, request) = read_loopback_request(&listener);
        assert!(request["messages"].to_string().contains("initial prompt"));
        write_loopback_response(
            socket,
            "200 OK",
            "text/event-stream",
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ),
        );
    });
    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"prompt","message":"initial prompt"}));
    assert_eq!(rpc.response("prompt")["data"]["disposition"], "started");
    wait_for_callback_file(
        root,
        "trigger before_agent_start",
        "trigger-preflight-entered",
        Duration::from_secs(20),
    );
    rpc.send(json!({"type":"abort","id":"abort"}));

    let mut order = Vec::new();
    loop {
        let event = rpc.next();
        match event["type"].as_str() {
            Some("agent_start") => order.push("agent_start"),
            Some("agent_end") => {
                order.push("agent_end");
                assert_eq!(event["success"], true, "{event}");
                let messages = event["messages"].as_array().unwrap();
                assert_eq!(messages.len(), 2, "{event}");
                assert_eq!(messages[0]["content"][0]["text"], "initial prompt");
                assert_eq!(messages[1]["content"][0]["text"], "first answer");
                assert_eq!(messages[1]["stopReason"], "stop");
            }
            Some("agent_settled") => {
                order.push("agent_settled");
                assert_eq!(event["aborted"], true, "{event}");
            }
            Some("response") if event["id"] == "abort" => {
                assert_abort_response(&event, json!("abort"));
                break;
            }
            _ => {}
        }
    }
    assert_eq!(order, ["agent_start", "agent_end", "agent_settled"]);

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();

    let session = Session::snapshot(&journal).unwrap();
    let terminal_states: Vec<_> = session
        .records()
        .iter()
        .filter_map(|record| match record.event {
            Event::Run {
                state: RunState::Completed,
                ..
            } => Some(RunState::Completed),
            Event::Run {
                state: RunState::Cancelled,
                ..
            } => Some(RunState::Cancelled),
            _ => None,
        })
        .collect();
    assert_eq!(terminal_states, [RunState::Completed, RunState::Cancelled]);
    assert_eq!(
        session
            .records()
            .iter()
            .filter(|record| matches!(record.event, Event::ModelRequested { .. }))
            .count(),
        1
    );
}

#[test]
fn abort_retry_processes_queued_follow_up_before_rpc_settlement() {
    check_queued_follow_up_after_abort_retry(false);
}

#[test]
fn abort_retry_does_not_resend_a_failed_queued_turn() {
    check_queued_follow_up_after_abort_retry(true);
}

fn check_queued_follow_up_after_abort_retry(fail_queued_turn: bool) {
    const PREVIOUS: &str = "queued before backoff";
    const FOLLOW_UP: &str = "queued during backoff";
    const REPLY: &str = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"reply\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let listener = loopback_model(root);
    std::fs::write(
        root.join("settings.json"),
        json!({"retry":{"enabled":true,"maxRetries":1,"baseDelayMs":60000,
            "provider":{"maxRetries":0}}})
        .to_string(),
    )
    .unwrap();
    let (first_started, first_request) = mpsc::channel();
    let (release_first, first_queued) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (socket, request) = read_loopback_request(&listener);
        assert_eq!(
            request["messages"].as_array().unwrap().last().unwrap()["content"],
            "first"
        );
        let socket = if fail_queued_turn {
            first_started.send(()).unwrap();
            first_queued.recv_timeout(Duration::from_secs(10)).unwrap();
            write_loopback_response(socket, "200 OK", "text/event-stream", REPLY);
            let (socket, request) = read_loopback_request(&listener);
            assert_eq!(
                request["messages"].as_array().unwrap().last().unwrap()["content"],
                PREVIOUS,
                "{request}"
            );
            socket
        } else {
            socket
        };
        write_loopback_response(
            socket,
            "503 Service Unavailable",
            "application/json",
            r#"{"error":{"message":"fixture service temporarily unavailable"}}"#,
        );

        let (socket, request) = read_loopback_request(&listener);
        let messages = request["messages"].as_array().unwrap();
        assert_eq!(messages.last().unwrap()["content"], FOLLOW_UP, "{request}");
        let follow_ups = messages
            .iter()
            .filter(|message| message["role"] == "user" && message["content"] == FOLLOW_UP)
            .count();
        assert_eq!(follow_ups, 1, "{request}");
        write_loopback_response(socket, "200 OK", "text/event-stream", REPLY);
        listener
    });

    let mut rpc = Rpc::start_with_args(
        root,
        &[
            "--offline",
            "--no-extensions",
            "--no-tools",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
        ],
    );
    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    let mut lifecycle = Vec::new();
    let mut delivered = 0;
    let mut acknowledged_abort = false;
    if fail_queued_turn {
        first_request.recv_timeout(Duration::from_secs(10)).unwrap();
        rpc.send(json!({"type":"follow_up","id":"previous","message":PREVIOUS}));
    }
    loop {
        let event = rpc.next();
        let kind = event["type"].as_str().unwrap();
        match kind {
            "response" if event["id"] == "previous" => {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                release_first.send(()).unwrap();
            }
            "response" if event["id"] == "follow" => {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                rpc.send(json!({"type":"abort_retry","id":"cancel"}));
            }
            "response" if event["id"] == "cancel" => {
                assert_eq!(event["success"], true, "{event}");
                acknowledged_abort = true;
            }
            "response" if event["id"] == "shutdown" => {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
            "auto_retry_start" => {
                rpc.send(json!({"type":"follow_up","id":"follow","message":FOLLOW_UP}));
            }
            "auto_retry_end" => {
                assert_eq!(event["success"], false, "{event}");
                assert_eq!(event["finalError"], "Retry cancelled", "{event}");
            }
            "message_end"
                if event["message"]["role"] == "user"
                    && event["message"]["content"][0]["text"] == FOLLOW_UP =>
            {
                delivered += 1;
            }
            "agent_settled" => {
                assert_eq!(event["aborted"], false, "{event}");
                assert_eq!(delivered, 1, "settled before delivering the follow-up");
                rpc.send(json!({"type":"shutdown","id":"shutdown"}));
            }
            "error" => panic!("unexpected RPC error: {event}"),
            _ => {}
        }
        if matches!(
            kind,
            "agent_start" | "agent_end" | "auto_retry_start" | "auto_retry_end" | "agent_settled"
        ) {
            lifecycle.push(event);
        }
    }
    assert!(acknowledged_abort);
    assert_eq!(delivered, 1);
    let kinds: Vec<_> = lifecycle
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "agent_start",
            "agent_end",
            "auto_retry_start",
            "auto_retry_end",
            "agent_start",
            "agent_end",
            "agent_settled",
        ],
        "{lifecycle:?}"
    );
    assert_eq!(lifecycle[1]["willRetry"], true);
    assert_eq!(lifecycle[5]["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    let listener = server.join().unwrap();
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
fn command_boundary_fixture(
    root: &std::path::Path,
    hook: &str,
    gate_queue_resume: bool,
    expected_requests: usize,
) -> (Rpc, mpsc::Receiver<Value>, std::thread::JoinHandle<()>) {
    use std::os::unix::fs::PermissionsExt;

    let extension = root.join("boundary.py");
    std::fs::write(root.join("hook"), hook).unwrap();
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
root = pathlib.Path(os.environ["PI_RS_HOME"])
hook = (root / "hook").read_text()

def wait_for_release(name="hook"):
    (root / (name + "-started")).touch()
    deadline = time.monotonic() + 15
    while not (root / ("release-" + name)).exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("hook gate timed out")
        time.sleep(0.01)

if "--pi-rs-extension-v2" in sys.argv:
    r = json.loads(sys.stdin.readline())["request"]
    if r["event"]["type"] == "agent_end" and not (root / "hook-started").exists():
        wait_for_release()
        print(json.dumps({"type":"send_message","delivery":"triggerTurn",
                          "message":{"customType":"boundary","content":"late trigger","display":False}}),flush=True)
        assert json.loads(sys.stdin.readline()) == {"Ok":None}
    print(json.dumps({"type":"complete","response":{"Ok":None}}),flush=True)
    sys.exit()

r = json.load(sys.stdin)
result = None
if r["type"] == "describe":
    result = {"id":"boundary","dependencies":[],"commands":["send","ordinary"],"tools":[],
              "command_effects":True,"active_input_commands":["send"],
              "before_agent_start_hook":hook == "before_agent_start",
              "lifecycle_hook":hook in ("agent_end", "shutdown_trigger"),
              "lifecycle_host_calls":hook == "shutdown_trigger",
              "input_hook":hook in ("shutdown_trigger", "handled_prompt") or hook.startswith("late_prompt")}
elif r["type"] == "input":
    if hook.startswith("late_prompt"):
        if hook == "late_prompt_with_steer" and r["event"]["text"] == "steering":
            wait_for_release("steering")
        if r["event"]["text"] == "follow-up":
            with (root / "follow-up-calls").open("a") as calls:
                calls.write("called\n")
            wait_for_release("follow-up")
        result = {"action":"continue"}
    elif hook == "handled_prompt":
        text = r["event"]["text"]
        if text == "follow-up":
            with (root / "follow-up-calls").open("a") as calls:
                calls.write("called\n")
        if text in ("first", "follow-up"):
            wait_for_release(text)
        result = {"action":"continue" if text in ("follow-up", "probe", "after clear", "queued steering") else "handled"}
    elif r["event"]["text"] == "hold shutdown grace":
        wait_for_release("steer")
        result = {"action":"handled"}
    else:
        result = {"action":"continue"}
elif r["type"] == "before_agent_start":
    wait_for_release()
    result = {}
elif r["type"] == "lifecycle" and r["event"]["type"] == "agent_end":
    wait_for_release()
elif r["type"] == "command_effects":
    name = r["name"]
    with (root / (name + "-called")).open("a") as calls:
        calls.write("called\n")
    if name == "send":
        result = {"actions":[{"type":"send_user_message",
                              "message":{"content":r["arguments"],"deliverAs":"steer"}}]}
    else:
        result = {"actions":[{"type":"entry","entry":{"customType":"ordinary-command"}}]}
elif r["type"] in ("context", "before_request"):
    result = r["request"]
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = loopback_model(root);
    let models_path = root.join("models.json");
    let mut models: Value = serde_json::from_slice(&std::fs::read(&models_path).unwrap()).unwrap();
    let model = &mut models["providers"]["fixture"]["models"][0];
    model["reasoning"] = json!(false);
    model["contextWindow"] = json!(32_768);
    std::fs::write(models_path, models.to_string()).unwrap();

    let (send_request, requests) = mpsc::channel();
    let model_gate = hook.starts_with("late_prompt").then(|| root.to_path_buf());
    let gate_continuation = hook == "late_prompt_with_steer";
    let server = std::thread::spawn(move || {
        for index in 0..expected_requests {
            let (socket, request) = read_loopback_request(&listener);
            if index == 0
                && let Some(root) = &model_gate
            {
                std::fs::write(root.join("model-started"), "").unwrap();
                wait_for_callback_file(root, "model", "release-model", Duration::from_secs(20));
            }
            let hold_response = index == 1 && gate_continuation;
            if hold_response {
                send_request.send(request.clone()).unwrap();
                wait_for_callback_file(
                    model_gate.as_deref().unwrap(),
                    "continuation model",
                    "release-continuation",
                    Duration::from_secs(20),
                );
            }
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n",
                ),
            );
            if !hold_response {
                send_request.send(request).unwrap();
            }
        }
    });
    let journal = root.join("session.jsonl");
    let rpc = Rpc::start_with_gate(
        root,
        false,
        false,
        &[
            "--offline",
            "--no-skills",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
        gate_queue_resume.then_some(("PI_RS_TEST_RPC_QUEUE_RESUME_GATE", root)),
    );
    (rpc, requests, server)
}

#[cfg(unix)]
#[test]
fn mode_change_does_not_delay_clear_past_queue_resume() {
    clear_after_mode_before_queue_resume(&[]);
}

#[cfg(unix)]
#[test]
fn deferred_state_reads_queue_before_clear_without_delaying_clear() {
    clear_after_mode_before_queue_resume(&[json!({"type":"get_state"})]);
}

#[cfg(unix)]
#[test]
fn deferred_messages_do_not_delay_clear_past_queue_resume() {
    clear_after_mode_before_queue_resume(&[json!({"type":"get_messages","includeNative":true})]);
}

#[cfg(unix)]
#[test]
fn deferred_reads_respond_in_order_without_delaying_clear() {
    clear_after_mode_before_queue_resume(&[
        json!({"type":"get_messages","includeNative":true}),
        json!({"type":"get_commands"}),
        json!({"type":"get_available_thinking_levels"}),
        json!({"type":"get_entries","since":42}),
        json!({"type":"get_entries","includeNative":true}),
        json!({"type":"get_tree"}),
        json!({"type":"get_fork_messages"}),
        json!({"type":"get_last_assistant_text"}),
        json!({"type":"get_session_stats"}),
        json!({"type":"get_state"}),
    ]);
}

#[cfg(unix)]
#[test]
fn consecutive_modes_do_not_delay_reads_and_clear_past_queue_resume() {
    clear_after_modes_before_queue_resume(
        &[
            json!({"type":"get_messages","includeNative":true}),
            json!({"type":"get_state"}),
        ],
        true,
    );
}

#[cfg(unix)]
fn clear_after_mode_before_queue_resume(reads: &[Value]) {
    clear_after_modes_before_queue_resume(reads, false);
}

#[cfg(unix)]
fn clear_after_modes_before_queue_resume(reads: &[Value], change_steering: bool) {
    use pi_rs::{Event, Session};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(
        root.join("settings.json"),
        r#"{"steeringMode":"one-at-a-time","followUpMode":"one-at-a-time"}"#,
    )
    .unwrap();
    let (mut rpc, requests, server) = command_boundary_fixture(root, "late_prompt", false, 1);
    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    assert_eq!(rpc.response("first")["data"]["disposition"], "started");
    wait_for_callback_file(root, "model", "model-started", Duration::from_secs(20));
    rpc.send(json!({
        "type":"prompt","id":"late","message":"follow-up","streamingBehavior":"followUp"
    }));
    wait_for_callback_file(root, "input", "follow-up-started", Duration::from_secs(20));
    if change_steering {
        rpc.send(json!({"type":"set_steering_mode","id":"steer-mode","mode":"all"}));
    }
    rpc.send(json!({"type":"set_follow_up_mode","id":"mode","mode":"all"}));
    for request in reads {
        let mut request = request.clone();
        request["id"] = json!("read");
        rpc.send(request);
    }
    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    rpc.send(json!({"type":"abort_retry","id":"barrier"}));
    loop {
        let event = rpc.next();
        assert!(
            !matches!(
                event["id"].as_str(),
                Some("steer-mode" | "mode" | "read" | "clear")
            ),
            "{event}"
        );
        if event["id"] == "barrier" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    std::fs::write(root.join("release-model"), "").unwrap();
    while rpc.next()["type"] != "agent_settled" {}
    requests.recv_timeout(Duration::from_secs(20)).unwrap();

    // Keep the controller from seeing the mode application event until
    // the worker has committed the clear.
    let pid = rpc.child.id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let paused = PausedWorker(pid);
    std::fs::write(root.join("release-follow-up"), "").unwrap();
    let journal = root.join("session.jsonl");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(session) = Session::snapshot(&journal) {
            assert!(!session.records().iter().any(|record| {
                matches!(&record.event, Event::User { content, .. } if content == "follow-up")
            }));
            if let Some(clear_index) = session.records().iter().position(|record| {
                matches!(&record.event, Event::InputQueueCleared { ids } if !ids.is_empty())
            }) {
                assert!(
                    session.records()[..clear_index].iter().any(|record| {
                        matches!(
                            &record.event,
                            Event::QueueModeSelected {
                                kind: pi_rs::InputKind::FollowUp,
                                mode: pi_rs::QueueMode::All,
                            }
                        )
                    }),
                    "clear overtook the mode change"
                );
                break;
            }
        }
        assert!(Instant::now() < deadline, "clear waited for the controller");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(paused);

    let (mut mode, mut late, mut clear) = (false, false, false);
    let mut steering_applied = !change_steering;
    let mut remaining_reads = reads.iter();
    while !(steering_applied && mode && late && clear) {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        match event["id"].as_str() {
            Some("steer-mode") => {
                assert!(!steering_applied, "{event}");
                assert_eq!(event["success"], true, "{event}");
                steering_applied = true;
            }
            Some("mode") => {
                assert_eq!(event["success"], true, "{event}");
                mode = true;
            }
            Some("late") => {
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                late = true;
            }
            Some("read") => {
                assert!(!clear, "{event}");
                let request = remaining_reads.next().expect("unexpected read response");
                assert_eq!(event["command"], request["type"], "{event}");
                if request["type"] == "get_entries" && request.get("since").is_some() {
                    assert_eq!(event["success"], false, "{event}");
                    assert_eq!(event["error"], "Entry not found: 42", "{event}");
                    continue;
                }
                assert_eq!(event["success"], true, "{event}");
                let data = &event["data"];
                match request["type"].as_str().unwrap() {
                    "get_messages" => {
                        let roles: Vec<_> = data["messages"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .filter_map(|message| message["role"].as_str())
                            .filter(|role| matches!(*role, "user" | "assistant"))
                            .collect();
                        assert_eq!(roles, ["user", "assistant"], "{event}");
                        assert!(data["nativeMessages"].is_array(), "{event}");
                    }
                    "get_commands" => assert!(
                        data["commands"].as_array().unwrap().iter().any(|command| {
                            command["name"] == "ordinary" && command["source"] == "extension"
                        }),
                        "{event}"
                    ),
                    "get_available_thinking_levels" => {
                        assert_eq!(data["levels"], json!(["off"]), "{event}");
                    }
                    "get_entries" => assert!(data["nativeEntries"].is_array(), "{event}"),
                    "get_tree" => assert!(!data["tree"].as_array().unwrap().is_empty(), "{event}"),
                    "get_fork_messages" => {
                        assert_eq!(data["messages"][0]["text"], "first", "{event}");
                    }
                    "get_last_assistant_text" => assert_eq!(data["text"], "answer", "{event}"),
                    "get_session_stats" => {
                        assert_eq!(data["contextUsage"]["contextWindow"], 32_768, "{event}");
                    }
                    "get_state" => {
                        if change_steering {
                            assert_eq!(data["steeringMode"], "all", "{event}");
                        }
                        assert_eq!(data["followUpMode"], "all", "{event}");
                        assert_eq!(data["pendingMessageCount"], 1, "{event}");
                        assert_eq!(data["isStreaming"], false, "{event}");
                    }
                    command => panic!("unexpected command {command}: {event}"),
                }
            }
            Some("clear") => {
                assert!(remaining_reads.as_slice().is_empty() && !clear, "{event}");
                assert_eq!(event["data"]["followUp"], json!(["follow-up"]), "{event}");
                clear = true;
            }
            _ => {}
        }
    }
    assert_eq!(
        std::fs::read_to_string(root.join("follow-up-calls")).unwrap(),
        "called\n"
    );

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn eof_expires_clear_deferred_behind_mode_and_state_query() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) = command_boundary_fixture(root, "agent_end", false, 1);
    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    assert_eq!(rpc.response("first")["data"]["disposition"], "started");
    requests.recv_timeout(Duration::from_secs(20)).unwrap();
    wait_for_callback_file(root, "agent_end", "hook-started", Duration::from_secs(20));

    rpc.send(json!({"type":"set_follow_up_mode","id":"mode","mode":"all"}));
    // The state query needs the applied mode and is ahead of the clear.
    rpc.send(json!({"type":"get_state","id":"state"}));
    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    rpc.send(json!({"type":"abort_retry","id":"barrier"}));
    loop {
        let event = rpc.next();
        assert!(
            !matches!(event["id"].as_str(), Some("mode" | "state" | "clear")),
            "{event}"
        );
        if event["id"] == "barrier" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    drop(rpc.input.take());
    // Keep agent_end blocked beyond the five-second input grace. It can
    // finish before the worker's normal termination deadline.
    std::thread::sleep(Duration::from_secs(7));
    std::fs::write(root.join("release-hook"), "").unwrap();

    let clear = rpc.response("clear");
    assert_eq!(clear["success"], false, "{clear}");
    assert_eq!(
        clear["error"],
        "worker stopped before processing clear_queue"
    );
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn late_prompt_queued_while_steering_starts_the_continuation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) =
        command_boundary_fixture(root, "late_prompt_with_steer", false, 2);
    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    assert_eq!(rpc.response("first")["data"]["disposition"], "started");
    wait_for_callback_file(root, "model", "model-started", Duration::from_secs(20));

    rpc.send(json!({"type":"steer","id":"steer","message":"steering"}));
    wait_for_callback_file(root, "input", "steering-started", Duration::from_secs(20));
    rpc.send(json!({
        "type":"prompt","id":"late","message":"follow-up","streamingBehavior":"followUp"
    }));
    rpc.send(json!({"type":"abort_retry","id":"barrier"}));
    assert_eq!(rpc.response("barrier")["success"], true);
    std::fs::write(root.join("release-model"), "").unwrap();
    while rpc.next()["type"] != "agent_settled" {}
    requests.recv_timeout(Duration::from_secs(20)).unwrap();

    std::fs::write(root.join("release-steering"), "").unwrap();
    wait_for_callback_file(root, "input", "follow-up-started", Duration::from_secs(20));
    std::fs::write(root.join("release-follow-up"), "").unwrap();
    let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    let users: Vec<_> = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .map(|message| message["content"].as_str().unwrap())
        .collect();
    assert_eq!(users, ["first", "steering"], "{request}");
    let late = rpc.response("late");
    assert_eq!(late["data"]["disposition"], "queued", "{late}");

    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    let clear = rpc.response("clear");
    assert_eq!(clear["data"]["followUp"], json!(["follow-up"]), "{clear}");
    std::fs::write(root.join("release-continuation"), "").unwrap();
    loop {
        let event = rpc.next();
        assert_ne!(event["id"], "late", "{event}");
        if event["type"] == "agent_settled" {
            break;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn rpc_starts_prompt_when_input_hook_outlasts_model_turn() {
    for (behavior, control) in [
        ("followUp", None),
        ("steer", None),
        ("followUp", Some("clear_queue")),
        ("followUp", Some("shutdown")),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let expected_requests = if control.is_some() { 1 } else { 2 };
        let (mut rpc, requests, server) =
            command_boundary_fixture(root, "late_prompt", false, expected_requests);

        rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
        assert_eq!(rpc.response("first")["data"]["disposition"], "started");
        wait_for_callback_file(root, "model", "model-started", Duration::from_secs(20));
        rpc.send(json!({
            "type":"prompt","id":"late","message":"follow-up","streamingBehavior":behavior
        }));
        wait_for_callback_file(root, "input", "follow-up-started", Duration::from_secs(20));
        std::fs::write(root.join("release-model"), "").unwrap();
        while rpc.next()["type"] != "agent_settled" {}
        requests.recv_timeout(Duration::from_secs(20)).unwrap();

        if let Some(command) = control {
            rpc.send(json!({"type":command,"id":command}));
            rpc.send(json!({"type":"abort_retry","id":"barrier"}));
            assert_eq!(rpc.response("barrier")["success"], true);
        }
        std::fs::write(root.join("release-follow-up"), "").unwrap();

        let late = rpc.response("late");
        match control {
            Some("clear_queue") => {
                assert_eq!(late["data"]["disposition"], "queued", "{late}");
                assert_eq!(
                    rpc.response("clear_queue")["data"]["followUp"],
                    json!(["follow-up"])
                );
            }
            Some("shutdown") => {
                assert_eq!(late["success"], false, "{late}");
            }
            None => {
                assert_eq!(late["data"]["disposition"], "started", "{late}");
                let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
                let users: Vec<_> = request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|message| message["role"] == "user")
                    .map(|message| message["content"].as_str().unwrap())
                    .collect();
                assert_eq!(users, ["first", "follow-up"], "{request}");
                while rpc.next()["type"] != "agent_settled" {}
            }
            Some(command) => unreachable!("unexpected control {command}"),
        }

        let shutting_down = control == Some("shutdown");
        if !shutting_down {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        }
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "agent_start", "{event}");
            assert_ne!(event["id"], "late", "{event}");
            if event["id"] == "shutdown" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        assert!(rpc.child.wait().unwrap().success());
        server.join().unwrap();
        let session = pi_rs::Session::snapshot(root.join("session.jsonl")).unwrap();
        assert_eq!(session.queued_inputs().len(), usize::from(shutting_down));
        assert_eq!(
            session
                .records()
                .iter()
                .filter(|record| matches!(record.event, pi_rs::Event::ModelRequested { .. }))
                .count(),
            expected_requests,
        );
        assert_eq!(
            std::fs::read_to_string(root.join("follow-up-calls")).unwrap(),
            "called\n"
        );
    }
}

#[cfg(unix)]
#[test]
fn rpc_resumes_follow_up_after_input_hook_handles_initial_prompt() {
    use pi_rs::{Event, RunState};

    for (follow_up_prepared_first, run_ordinary_command) in
        [(true, false), (false, false), (false, true)]
    {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (mut rpc, requests, server) =
            command_boundary_fixture(root, "handled_prompt", false, 1);
        rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
        wait_for_callback_file(
            root,
            "first input",
            "first-started",
            Duration::from_secs(20),
        );
        rpc.send(json!({
            "type":"prompt","id":"follow-up","message":"follow-up","streamingBehavior":"followUp"
        }));
        wait_for_callback_file(
            root,
            "follow-up input",
            "follow-up-started",
            Duration::from_secs(20),
        );
        if follow_up_prepared_first {
            std::fs::write(root.join("release-follow-up"), "").unwrap();
            // The FIFO queue processor reaches this hook after it sends the
            // prepared follow-up to the still-busy journal owner.
            rpc.send(json!({"type":"steer","id":"barrier","message":"barrier"}));
            assert_eq!(rpc.response("barrier")["data"]["disposition"], "handled");
        }
        std::fs::write(root.join("release-first"), "").unwrap();
        assert_eq!(rpc.response("first")["data"]["disposition"], "handled");
        if run_ordinary_command {
            while rpc.next()["type"] != "agent_settled" {}
            rpc.send(json!({"type":"prompt","id":"ordinary","message":"/ordinary"}));
            assert_eq!(rpc.response("ordinary")["data"]["disposition"], "handled");
            while rpc.next()["type"] != "agent_settled" {}
            assert_eq!(
                std::fs::read_to_string(root.join("ordinary-called")).unwrap(),
                "called\n"
            );
        }
        if !follow_up_prepared_first {
            std::fs::write(root.join("release-follow-up"), "").unwrap();
        }
        let request = requests
            .recv_timeout(Duration::from_secs(20))
            .expect("queued follow-up did not reach the model");
        let users: Vec<_> = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "user")
            .map(|message| message["content"].as_str().unwrap())
            .collect();
        assert_eq!(users, ["follow-up"], "{request}");

        let mut acknowledged = false;
        let mut ended = false;
        while !acknowledged || !ended {
            let event = rpc.next();
            if event["type"] == "response" && event["id"] == "follow-up" {
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                assert!(!acknowledged, "{event}");
                acknowledged = true;
            }
            ended |= event["type"] == "agent_end";
        }
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
        assert!(rpc.child.wait().unwrap().success());
        server.join().unwrap();

        assert_eq!(
            std::fs::read_to_string(root.join("follow-up-calls")).unwrap(),
            "called\n"
        );
        let session = pi_rs::Session::snapshot(root.join("session.jsonl")).unwrap();
        assert!(session.queued_inputs().is_empty());
        assert_eq!(
            session
                .records()
                .iter()
                .filter(|record| matches!(
                    record.event,
                    Event::Run {
                        state: RunState::Running,
                        ..
                    }
                ))
                .count(),
            1
        );
        assert_eq!(
            session
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::User { content, .. } => Some(content.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            ["follow-up"]
        );
    }
}

#[cfg(unix)]
#[test]
fn explicit_queued_input_does_not_resume_a_handled_prompt() {
    for (command, queue) in [("steer", "steering"), ("follow_up", "followUp")] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (mut rpc, requests, server) =
            command_boundary_fixture(root, "handled_prompt", false, 1);

        rpc.send(json!({"type":command,"id":"explicit","message":"follow-up"}));
        wait_for_callback_file(root, command, "follow-up-started", Duration::from_secs(20));
        rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
        wait_for_callback_file(
            root,
            "first input",
            "first-started",
            Duration::from_secs(20),
        );

        std::fs::write(root.join("release-follow-up"), "").unwrap();
        rpc.send(json!({"type":"steer","id":"barrier","message":"barrier"}));
        assert_eq!(rpc.response("barrier")["data"]["disposition"], "handled");
        std::fs::write(root.join("release-first"), "").unwrap();
        // These two acknowledgements can arrive in either order.
        let mut first_handled = false;
        let mut explicit_queued = false;
        while !first_handled || !explicit_queued {
            let event = rpc.next();
            assert_ne!(event["type"], "agent_start", "{event}");
            if event["type"] == "response" && event["id"] == "first" {
                assert_eq!(event["data"]["disposition"], "handled", "{event}");
                assert!(!first_handled, "{event}");
                first_handled = true;
            }
            if event["type"] == "response" && event["id"] == "explicit" {
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                assert!(!explicit_queued, "{event}");
                explicit_queued = true;
            }
        }
        assert_eq!(
            requests.recv_timeout(Duration::from_secs(1)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );

        rpc.send(json!({"type":"clear_queue","id":"clear"}));
        assert_eq!(rpc.response("clear")["data"][queue], json!(["follow-up"]));
        rpc.send(json!({"type":"prompt","id":"probe","message":"probe"}));
        assert_eq!(rpc.response("probe")["data"]["disposition"], "started");
        let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
        assert!(
            request["messages"].to_string().contains("probe"),
            "{request}"
        );
        assert!(
            !request["messages"].to_string().contains("follow-up"),
            "{request}"
        );
        while rpc.next()["type"] != "agent_settled" {}
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
        assert!(rpc.child.wait().unwrap().success());
        server.join().unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("follow-up-calls")).unwrap(),
            "called\n"
        );
    }
}

#[cfg(unix)]
#[test]
fn pending_clear_applies_before_prompt_after_agent_settles() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) = command_boundary_fixture(root, "handled_prompt", false, 1);
    rpc.send(json!({"type":"steer","id":"steer","message":"queued steering"}));
    assert_eq!(rpc.response("steer")["data"]["disposition"], "queued");

    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    wait_for_callback_file(
        root,
        "first input",
        "first-started",
        Duration::from_secs(20),
    );
    rpc.send(json!({"type":"follow_up","id":"queued","message":"follow-up"}));
    wait_for_callback_file(
        root,
        "follow-up input",
        "follow-up-started",
        Duration::from_secs(20),
    );
    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    rpc.send(json!({"type":"abort_retry","id":"clear-barrier"}));
    assert_eq!(rpc.response("clear-barrier")["success"], true);

    std::fs::write(root.join("release-first"), "").unwrap();
    assert_eq!(rpc.response("first")["data"]["disposition"], "handled");
    while rpc.next()["type"] != "agent_settled" {}

    rpc.send(json!({"type":"prompt","id":"probe","message":"probe"}));
    rpc.send(json!({"type":"abort_retry","id":"probe-barrier"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["id"], "probe", "{event}");
        assert_ne!(event["id"], "clear", "{event}");
        if event["id"] == "probe-barrier" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert_eq!(
        requests.recv_timeout(Duration::from_secs(1)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    std::fs::write(root.join("release-follow-up"), "").unwrap();

    let (mut queued, mut cleared, mut started, mut settled) = (false, false, false, false);
    while !(queued && cleared && started && settled) {
        let event = rpc.next();
        if event["type"] == "agent_settled" {
            settled = true;
        }
        match event["id"].as_str() {
            Some("queued") => {
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                queued = true;
            }
            Some("clear") => {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(
                    event["data"]["steering"],
                    json!(["queued steering"]),
                    "{event}"
                );
                assert_eq!(event["data"]["followUp"], json!(["follow-up"]), "{event}");
                cleared = true;
            }
            Some("probe") => {
                assert_eq!(event["data"]["disposition"], "started", "{event}");
                started = true;
            }
            _ => {}
        }
    }
    let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    let users: Vec<_> = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .map(|message| message["content"].as_str().unwrap())
        .collect();
    assert_eq!(users, ["probe"], "{request}");

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(all(unix, debug_assertions))]
#[test]
fn clearing_a_concurrent_prompt_does_not_start_a_new_follow_up() {
    for concurrent_hook_finishes_first in [false, true] {
        clear_concurrent_prompt(concurrent_hook_finishes_first);
    }
}

#[cfg(all(unix, debug_assertions))]
fn clear_concurrent_prompt(concurrent_hook_finishes_first: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) = command_boundary_fixture(root, "handled_prompt", true, 1);
    rpc.send(json!({"type":"prompt","id":"first","message":"first"}));
    wait_for_callback_file(
        root,
        "first input",
        "first-started",
        Duration::from_secs(20),
    );
    rpc.send(json!({
        "type":"prompt","id":"concurrent","message":"follow-up","streamingBehavior":"followUp"
    }));
    wait_for_callback_file(
        root,
        "concurrent input",
        "follow-up-started",
        Duration::from_secs(20),
    );
    if concurrent_hook_finishes_first {
        std::fs::write(root.join("release-follow-up"), "").unwrap();
        // This later hook runs after the queue processor has sent the
        // concurrent prompt's enqueue to the journal owner.
        rpc.send(json!({"type":"steer","id":"barrier","message":"barrier"}));
        assert_eq!(rpc.response("barrier")["data"]["disposition"], "handled");
    }
    std::fs::write(root.join("release-first"), "").unwrap();
    assert_eq!(rpc.response("first")["data"]["disposition"], "handled");
    while rpc.next()["type"] != "agent_settled" {}
    if !concurrent_hook_finishes_first {
        std::fs::write(root.join("release-follow-up"), "").unwrap();
    }

    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    let mut queued = false;
    let mut cleared = false;
    while !queued || !cleared {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["type"] != "response" {
            continue;
        }
        match event["id"].as_str() {
            Some("concurrent") => {
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                queued = true;
            }
            Some("clear") => {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["followUp"], json!(["follow-up"]), "{event}");
                cleared = true;
            }
            _ => {}
        }
    }
    rpc.send(json!({"type":"follow_up","id":"fresh","message":"after clear"}));
    assert_eq!(rpc.response("fresh")["data"]["disposition"], "queued");
    std::fs::write(root.join("release-queue-resume"), "").unwrap();
    wait_for_callback_file(
        root,
        "queued resume",
        "queue-resume-settled",
        Duration::from_secs(20),
    );

    rpc.send(json!({"type":"clear_queue","id":"inspect"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["id"] == "inspect" {
            assert_eq!(event["data"]["followUp"], json!(["after clear"]), "{event}");
            break;
        }
    }
    rpc.send(json!({"type":"prompt","id":"probe","message":"probe"}));
    assert_eq!(rpc.response("probe")["data"]["disposition"], "started");
    let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    assert!(
        request["messages"].to_string().contains("probe"),
        "{request}"
    );
    while rpc.next()["type"] != "agent_settled" {}
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("follow-up-calls")).unwrap(),
        "called\n"
    );
}

#[cfg(unix)]
#[test]
fn rpc_opted_in_input_is_journaled_during_before_agent_start() {
    rpc_startup_steering(false);
}

#[cfg(unix)]
#[test]
fn rpc_abort_during_before_agent_start_resumes_steering_before_follow_up() {
    rpc_startup_steering(true);
}

#[cfg(unix)]
fn rpc_startup_steering(abort: bool) {
    use pi_rs::{Event, InputKind, RunState};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) =
        command_boundary_fixture(root, "before_agent_start", false, if abort { 2 } else { 1 });
    if abort {
        rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"one-at-a-time"}));
        assert_eq!(rpc.response("mode")["success"], true);
    }
    rpc.send(json!({"type":"prompt","id":"start","message":"initial prompt"}));
    wait_for_callback_file(
        root,
        "before_agent_start",
        "hook-started",
        Duration::from_secs(20),
    );

    if abort {
        rpc.send(json!({"type":"follow_up","id":"follow","message":"startup follow-up"}));
        assert_eq!(rpc.response("follow")["data"]["disposition"], "queued");
    }

    // Make the opted-in command the first prompt after startup, with no RPC
    // round trip to give the controller time to consume worker stdout.
    rpc.send(json!({"type":"prompt","id":"input","message":"/send startup steering"}));
    let input = rpc.response("input");
    assert_eq!(input["data"]["disposition"], "handled", "{input}");

    rpc.send(json!({"type":"prompt","id":"ordinary","message":"/ordinary"}));
    let ordinary = rpc.response("ordinary");
    assert_eq!(ordinary["success"], false, "{ordinary}");
    assert_eq!(
        ordinary["error"],
        "streamingBehavior is required while running"
    );
    assert!(!root.join("ordinary-called").exists());
    let journal = root.join("session.jsonl");
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    let running = session
        .records()
        .iter()
        .find(|record| {
            matches!(
                record.event,
                Event::Run {
                    state: RunState::Running,
                    ..
                }
            )
        })
        .unwrap();
    let run_id = running.run_id.unwrap();
    assert!(session.records().iter().any(|record| {
        record.run_id == Some(run_id)
            && matches!(&record.event, Event::InputQueued { input }
                if input.kind == InputKind::Steer && input.content == "startup steering")
    }));
    assert!(
        !session
            .records()
            .iter()
            .any(|record| matches!(record.event, Event::ModelRequested { .. }))
    );

    if abort {
        rpc.send(json!({"type":"abort","id":"abort"}));
        let start = rpc.response("start");
        assert_eq!(start["success"], false, "{start}");
        assert!(
            start["error"].as_str().unwrap().contains("cancel"),
            "{start}"
        );
        assert_abort_response(&rpc.response("abort"), json!("abort"));
    }

    std::fs::write(root.join("release-hook"), "").unwrap();
    if !abort {
        assert_eq!(rpc.response("start")["data"]["disposition"], "started");
    }
    let request = requests
        .recv_timeout(Duration::from_secs(20))
        .expect("startup steering did not reach the model");
    let messages = request["messages"].to_string();
    assert_eq!(messages.matches("startup steering").count(), 1, "{request}");
    assert_eq!(messages.contains("initial prompt"), !abort, "{request}");
    assert!(!messages.contains("startup follow-up"), "{request}");
    if abort {
        let request = requests
            .recv_timeout(Duration::from_secs(20))
            .expect("follow-up did not reach the model after steering");
        let messages = request["messages"].to_string();
        assert_eq!(
            messages.matches("startup follow-up").count(),
            1,
            "{request}"
        );
        assert!(!messages.contains("initial prompt"), "{request}");
    }
    while rpc.next()["type"] != "agent_settled" {}
    assert!(!root.join("ordinary-called").exists());
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();

    assert_eq!(
        std::fs::read_to_string(root.join("send-called")).unwrap(),
        "called\n"
    );
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    assert_eq!(
        session
            .records()
            .iter()
            .filter(|record| {
                matches!(
                    &record.event,
                    Event::InputQueued { input } if input.content == "startup steering"
                )
            })
            .count(),
        1
    );
    assert!(session.queued_inputs().is_empty());
    if abort {
        assert!(session.records().iter().any(|record| {
            record.run_id == Some(run_id)
                && matches!(
                    record.event,
                    Event::Run {
                        state: RunState::Cancelled,
                        ..
                    }
                )
        }));
    }
}

#[cfg(unix)]
#[test]
fn rpc_active_command_does_not_execute_during_terminal_agent_end() {
    use pi_rs::{Event, RunState};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) = command_boundary_fixture(root, "agent_end", false, 1);
    rpc.send(json!({"type":"prompt","id":"start","message":"finish the model turn"}));
    assert_eq!(rpc.response("start")["data"]["disposition"], "started");
    requests.recv_timeout(Duration::from_secs(20)).unwrap();
    wait_for_callback_file(root, "agent_end", "hook-started", Duration::from_secs(20));
    let journal = root.join("session.jsonl");
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    assert!(session.records().iter().any(|record| {
        matches!(
            record.event,
            Event::Run {
                state: RunState::Completed,
                ..
            }
        )
    }));

    rpc.send(json!({"type":"prompt","id":"ordinary","message":"/ordinary"}));
    let ordinary = rpc.response("ordinary");
    assert_eq!(ordinary["success"], false, "{ordinary}");
    assert!(!root.join("ordinary-called").exists());

    std::fs::write(root.join("release-hook"), "").unwrap();
    while rpc.next()["type"] != "agent_settled" {}
    assert!(!root.join("ordinary-called").exists());
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    assert!(!session.records().iter().any(|record| {
        matches!(&record.event, Event::CustomEntry { entry } if entry.custom_type == "ordinary-command")
    }));
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn shutdown_keeps_a_trigger_from_agent_end_pending() {
    use pi_rs::Event;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (mut rpc, requests, server) = command_boundary_fixture(root, "shutdown_trigger", false, 1);
    rpc.send(json!({"type":"prompt","id":"start","message":"finish the model turn"}));
    assert_eq!(rpc.response("start")["data"]["disposition"], "started");
    requests.recv_timeout(Duration::from_secs(20)).unwrap();
    wait_for_callback_file(root, "agent_end", "hook-started", Duration::from_secs(20));

    rpc.send(json!({"type":"steer","id":"steer","message":"hold shutdown grace"}));
    wait_for_callback_file(root, "steer", "steer-started", Duration::from_secs(20));
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    // This reply comes from the worker after it processes the shutdown signal.
    rpc.send(json!({"type":"abort_retry","id":"barrier"}));
    assert_eq!(rpc.response("barrier")["success"], true);
    std::fs::write(root.join("release-hook"), "").unwrap();

    loop {
        let event = rpc.next();
        assert_ne!(event["id"], "shutdown", "{event}");
        if event["type"] == "agent_settled" {
            assert_eq!(event["aborted"], false, "{event}");
            break;
        }
    }
    std::fs::write(root.join("release-steer"), "").unwrap();
    assert_eq!(rpc.response("steer")["data"]["disposition"], "handled");
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();

    let session = pi_rs::Session::snapshot(root.join("session.jsonl")).unwrap();
    assert!(session.pending_custom_trigger().is_some());
    assert_eq!(
        session
            .records()
            .iter()
            .filter(|record| matches!(record.event, Event::ModelRequested { .. }))
            .count(),
        1
    );
}

#[cfg(unix)]
#[test]
fn rpc_abort_stops_executable_commands_and_migration_on_resumed_queue() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let extension = root.join("probe.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
r = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])
result = None
if r["type"] == "describe":
    result = {"id":"probe","dependencies":[],"commands":["probe"],"tools":[],
              "command_effects":True,"command_failure_classification_v1":True}
elif r["type"] == "migrate" and (root / "gate-migrate").exists():
    (root / "migrate-started").touch()
    deadline = time.monotonic() + 30
    while not (root / "release-migrate").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("migration gate timed out")
        time.sleep(0.01)
elif r["type"] == "command_effects_classified_v1":
    if r["arguments"] == "interrupted":
        (root / "unexpected-callback").touch()
        result = {"Ok":{}}
    elif r["arguments"] == "empty":
        (root / "empty-pid").write_text(str(os.getpid()))
        (root / "empty-started").touch()
        deadline = time.monotonic() + 30
        while not (root / "release-empty").exists():
            if time.monotonic() >= deadline:
                raise RuntimeError("callback gate timed out")
            time.sleep(0.01)
        (root / "unexpected-write").touch()
        result = {"Ok":{}}
    else:
        assert r["arguments"] == "resumed"
        result = {"Ok":{"actions":[{"type":"entry","entry":{"customType":"resumed-command"}}]}}
elif r["type"] in ("context", "before_request"):
    result = r["request"]
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = loopback_model(root);
    let (release, releases) = mpsc::channel();
    let (send_request, requests) = mpsc::channel();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut socket, request) = read_loopback_request(&listener);
            write!(
                socket,
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                    "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"working\"}},\"finish_reason\":null}}]}}\n\n"
                )
            )
            .unwrap();
            socket.flush().unwrap();
            send_request.send(request).unwrap();
            releases.recv_timeout(Duration::from_secs(40)).unwrap();
        }
    });
    let journal = root.join("session.jsonl");
    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--no-skills",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--tool-timeout-secs",
            "45",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );

    rpc.send(json!({"type":"prompt","id":"first","message":"hold first response"}));
    let first = rpc.response("first");
    assert_eq!(first["data"]["disposition"], "started", "{first}");
    assert!(
        requests.recv_timeout(Duration::from_secs(20)).is_ok(),
        "first prompt never reached the model: {:?}",
        rpc.events.try_iter().collect::<Vec<_>>()
    );
    rpc.send(json!({"type":"follow_up","id":"queued","message":"automatically resumed input"}));
    assert_eq!(rpc.response("queued")["data"]["disposition"], "queued");
    rpc.send(json!({"type":"abort","id":"first-abort"}));
    assert_abort_response(&rpc.response("first-abort"), json!("first-abort"));
    release.send(()).unwrap();

    let resumed = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    assert!(
        resumed["messages"]
            .to_string()
            .contains("automatically resumed input")
    );
    rpc.send(json!({"type":"prompt","id":"resumed-command","message":"/probe resumed"}));
    assert_eq!(
        rpc.response("resumed-command")["data"]["disposition"],
        "handled"
    );
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    assert!(session.branch().iter().any(|record| {
        matches!(&record.event, pi_rs::Event::CustomEntry { entry } if entry.custom_type == "resumed-command")
    }));

    rpc.send(json!({"type":"prompt","id":"empty","message":"/probe empty"}));
    wait_for_callback_file(root, "command", "empty-started", Duration::from_secs(20));
    let pid: libc::pid_t = std::fs::read_to_string(root.join("empty-pid"))
        .unwrap()
        .parse()
        .unwrap();

    std::fs::write(root.join("gate-migrate"), "").unwrap();
    rpc.send(json!({"type":"prompt","id":"interrupted","message":"/probe interrupted"}));
    wait_for_callback_file(
        root,
        "migration",
        "migrate-started",
        Duration::from_secs(20),
    );
    rpc.send(json!({"type":"abort","id":"second-abort"}));
    let mut pending = std::collections::BTreeSet::from(["second-abort", "interrupted", "empty"]);
    while !pending.is_empty() {
        let event = rpc.next();
        assert_ne!(event["type"], "extension_error", "{event}");
        if event["type"] == "response"
            && let Some(id) = event["id"].as_str()
            && pending.remove(id)
        {
            if id == "second-abort" {
                assert_abort_response(&event, json!(id));
            } else {
                assert_eq!(event["command"], "prompt", "{event}");
                assert_eq!(event["success"], false, "{event}");
                assert_eq!(event["error"], "execution cancelled", "{event}");
            }
        }
    }
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "callback is still alive");
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
    std::fs::write(root.join("release-migrate"), "").unwrap();
    std::fs::write(root.join("release-empty"), "").unwrap();
    assert!(!root.join("unexpected-callback").exists());
    assert!(!root.join("unexpected-write").exists());

    release.send(()).unwrap();
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

fn rpc_at_manual_compaction(
    root: &std::path::Path,
    gate_queue_resume: bool,
    extension: Option<&std::path::Path>,
) -> (
    Rpc,
    mpsc::Receiver<Value>,
    mpsc::Sender<()>,
    std::thread::JoinHandle<std::net::TcpListener>,
) {
    let journal = root.join("session.jsonl");
    std::fs::write(
        root.join("settings.json"),
        r#"{"compaction":{"keepRecentTokens":1}}"#,
    )
    .unwrap();
    let listener = loopback_model(root);
    let (send_request, requests) = mpsc::channel();
    let (release_summary, summary_gate) = mpsc::channel();
    let model_requests = if gate_queue_resume || extension.is_some() {
        3
    } else {
        4
    };
    let server = std::thread::spawn(move || {
        for (turn, answer) in [
            "first answer",
            "second answer",
            "manual summary",
            "normal response",
        ]
        .into_iter()
        .take(model_requests)
        .enumerate()
        {
            let (socket, request) = read_loopback_request(&listener);
            send_request.send(request).unwrap();
            if turn == 2 {
                summary_gate.recv_timeout(Duration::from_secs(40)).unwrap();
            }
            let chunk =
                json!({"choices":[{"index":0,"delta":{"content":answer},"finish_reason":null}]});
            let finish = json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                &format!("data: {chunk}\n\ndata: {finish}\n\ndata: [DONE]\n\n"),
            );
        }
        listener
    });
    let mut args = vec![
        "--offline",
        "--no-skills",
        "--provider",
        "fixture",
        "--model",
        "fixture-model",
        "--session",
        journal.to_str().unwrap(),
    ];
    if let Some(extension) = extension {
        args.extend(["--extension", extension.to_str().unwrap()]);
    } else {
        args.push("--no-extensions");
    }
    let mut rpc = Rpc::start_with_gate(
        root,
        false,
        false,
        &args,
        gate_queue_resume.then_some(("PI_RS_TEST_RPC_QUEUE_RESUME_GATE", root)),
    );

    // Seed real model turns through the public RPC protocol, including the
    // normal session metadata used to decide which history can be compacted.
    for (id, message) in [
        ("seed-1", "earlier context"),
        ("seed-2", "more recent context"),
    ] {
        rpc.send(json!({"type":"prompt","id":id,"message":message}));
        assert_eq!(rpc.response(id)["data"]["disposition"], "started");
        let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
        assert!(
            request["messages"].to_string().contains(message),
            "{request}"
        );
        while rpc.next()["type"] != "agent_settled" {}
    }

    rpc.send(json!({"type":"compact","id":"compact"}));
    requests.recv_timeout(Duration::from_secs(20)).unwrap();
    (rpc, requests, release_summary, server)
}

#[test]
fn rpc_manual_compaction_rejects_ordinary_prompts_before_queueing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rpc, requests, release_summary, server) =
        rpc_at_manual_compaction(dir.path(), false, None);
    let journal = dir.path().join("session.jsonl");
    rpc.send(json!({"type":"get_state","id":"compacting"}));
    assert_eq!(rpc.response("compacting")["data"]["isCompacting"], true);
    for (id, behavior) in [
        ("plain", None),
        ("steer", Some("steer")),
        ("followup", Some("followUp")),
    ] {
        let mut prompt = json!({"type":"prompt","id":id,"message":format!("must reject {id}")});
        if let Some(behavior) = behavior {
            prompt["streamingBehavior"] = json!(behavior);
        }
        rpc.send(prompt);
        let response = rpc.response(id);
        assert_eq!(response["success"], false, "{response}");
        assert_eq!(
            response["error"],
            "Cannot submit a prompt while compaction is in progress. Wait for compaction to finish and retry.",
        );
    }
    release_summary.send(()).unwrap();
    assert_eq!(rpc.response("compact")["data"]["summary"], "manual summary");

    rpc.send(json!({"type":"prompt","id":"accepted","message":"after compaction"}));
    assert_eq!(rpc.response("accepted")["data"]["disposition"], "started");
    let next = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    assert!(next["messages"].to_string().contains("after compaction"));
    assert!(
        !next["messages"].to_string().contains("must reject"),
        "{next}"
    );
    while rpc.next()["type"] != "agent_settled" {}
    let journal = std::fs::read_to_string(journal).unwrap();
    assert!(!journal.contains("must reject"));

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(all(unix, debug_assertions))]
#[test]
fn clear_queue_before_automatic_resume_does_not_emit_agent_settled() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rpc, _, release_summary, server) = rpc_at_manual_compaction(dir.path(), true, None);
    rpc.send(json!({"type":"follow_up","id":"queued","message":"clear this follow-up"}));
    assert_eq!(rpc.response("queued")["data"]["disposition"], "queued");

    release_summary.send(()).unwrap();
    assert_eq!(rpc.response("compact")["data"]["summary"], "manual summary");
    rpc.send(json!({"type":"clear_queue","id":"clear"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["id"] == "clear" {
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["followUp"], json!(["clear this follow-up"]));
            break;
        }
    }

    // Journal a fresh explicit input before allowing the worker to select
    // the continuation that was scheduled for the input just cleared.
    rpc.send(json!({"type":"follow_up","id":"fresh","message":"after clear"}));
    assert_eq!(rpc.response("fresh")["data"]["disposition"], "queued");
    std::fs::write(dir.path().join("release-queue-resume"), "").unwrap();
    wait_for_callback_file(
        dir.path(),
        "queued resume",
        "queue-resume-settled",
        Duration::from_secs(20),
    );
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["id"] == "shutdown" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    assert!(rpc.child.wait().unwrap().success());
    let session = pi_rs::Session::snapshot(dir.path().join("session.jsonl")).unwrap();
    let queued: Vec<_> = session
        .queued_inputs()
        .into_iter()
        .map(|message| message.input.content)
        .collect();
    assert_eq!(queued, ["after clear"]);
    let model = server.join().unwrap();
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
#[test]
fn abort_during_resumed_message_start_settles_committed_follow_up() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let extension = root.join("gate-delivery.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
request = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])
result = None
if request["type"] == "describe":
    result = {"id":"gate-delivery","dependencies":[],"commands":[],"tools":[],
              "message_lifecycle_hook":True}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
elif request["type"] == "before_compaction":
    result = [request["summary"], request["keep_turns"], {"allow": True, "reason": None}]
elif request["type"] == "message_lifecycle":
    event = request["event"]
    message = event.get("message", {})
    text = message.get("content")
    if event["type"] == "message_start" and message.get("role") == "user" and text in ("first queued", "second queued"):
        (root / ("entered-" + text)).touch()
        deadline = time.monotonic() + 20
        while not (root / ("release-" + text)).exists():
            if time.monotonic() >= deadline:
                raise RuntimeError("message_start hook was not released")
            time.sleep(0.01)
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let (mut rpc, _, release_summary, server) =
        rpc_at_manual_compaction(root, false, Some(&extension));
    // The default one-at-a-time mode commits one message per resume.
    let messages = ["first queued", "second queued"];
    for text in messages {
        rpc.send(json!({"type":"follow_up","id":text,"message":text}));
        assert_eq!(rpc.response(text)["data"]["disposition"], "queued");
    }
    release_summary.send(()).unwrap();
    let compact = rpc.response("compact");
    assert_eq!(compact["data"]["summary"], "manual summary", "{compact}");
    // Neither cancellation should strand the remaining queue or start a model request.
    for text in messages {
        wait_for_callback_file(
            root,
            "message_start",
            &format!("entered-{text}"),
            Duration::from_secs(20),
        );

        // The worker control reader processes both commands in order.
        rpc.send(json!({"type":"abort","id":"abort"}));
        rpc.send(json!({"type":"abort_retry","id":"barrier"}));
        let mut settled = false;
        let mut user_events = Vec::new();
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "agent_start", "{event}");
            assert_ne!(event["type"], "turn_start", "{event}");
            assert_ne!(event["type"], "agent_end", "{event}");
            if event["message"]["role"] == "user" {
                assert_eq!(event["message"]["content"][0]["text"], text);
                user_events.push(event["type"].as_str().unwrap().to_owned());
            }
            if event["type"] == "agent_settled" {
                assert_eq!(event["aborted"], true, "{event}");
                assert_eq!(user_events, ["message_start", "message_end"]);
                settled = true;
            }
            match event["id"].as_str() {
                Some("barrier") => {
                    assert_eq!(event["success"], true, "{event}");
                    std::fs::write(root.join(format!("release-{text}")), "").unwrap();
                }
                Some("abort") => {
                    assert!(settled, "{event}");
                    assert_abort_response(&event, json!("abort"));
                    break;
                }
                _ => {}
            }
        }
    }

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());

    let session = pi_rs::Session::open(root.join("session.jsonl")).unwrap();
    let deliveries: Vec<_> = session
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            pi_rs::Event::User {
                content,
                input_id: Some(_),
            } if messages.contains(&content.as_str()) => Some(content.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(deliveries, messages);
    assert!(session.queued_inputs().is_empty());

    let model = server.join().unwrap();
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
#[test]
fn rpc_active_extension_commands_and_opted_in_user_input_share_one_dispatch() {
    use pi_rs::{Event, InputKind};
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let journal = root.join("session.jsonl");
    let extension = root.join("active.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys
r = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])
result = None
if r["type"] == "describe":
    result = {"id":"active", "dependencies":[], "tools":[], "commands":["state","send"],
              "active_input_commands":["send"], "input_hook":True, "command_effects":True,
              "command_failure_classification_v1":True}
elif r["type"] in ("command_effects_classified_v1", "command_effects"):
    name, argument = r["name"], r["arguments"]
    with (root / "commands").open("a") as log:
        log.write(f"{name} {argument} {r['type']}\n")
    if name == "state" and argument == "set":
        result = {"state":{"version":1,"data":"current"},
                  "actions":[{"type":"entry","entry":{"customType":"active-state"}}]}
    else:
        result = {"actions":[{"type":"send_user_message",
                              "message":{"content":"/state " + argument, "deliverAs":"followUp"}}]}
        if argument == "mixed":
            result["state"] = {"version":1,"data":"must not commit"}
    if r["type"] == "command_effects_classified_v1":
        result = {"Ok":result}
elif r["type"] == "input":
    event = r["event"]
    result = {"action":"continue"}
    if event["source"] == "extension":
        assert event["streamingBehavior"] == "follow_up"
        assert r["state"]["data"] == "current"
        result = {"action":"transform","text":event["text"] + " literal"}
elif r["type"] in ("context", "before_request"):
    result = r["request"]
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = loopback_model(root);
    let (send_request, requests) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let server = std::thread::spawn(move || {
        for turn in 0..2 {
            let (socket, request) = read_loopback_request(&listener);
            send_request.send(request).unwrap();
            if turn == 0 {
                gate.recv_timeout(Duration::from_secs(30)).unwrap();
            }
            let chunk =
                json!({"choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":null}]});
            let finish = json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                &format!("data: {chunk}\n\ndata: {finish}\n\ndata: [DONE]\n\n"),
            );
        }
    });
    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"start","message":"start run"}));
    assert_eq!(rpc.response("start")["data"]["disposition"], "started");
    requests.recv_timeout(Duration::from_secs(15)).unwrap();

    rpc.send(json!({"type":"prompt","id":"state","message":"/state set"}));
    assert_eq!(rpc.response("state")["data"]["disposition"], "handled");
    for kind in ["steer", "follow_up"] {
        rpc.send(json!({"type":kind,"id":kind,"message":"/send direct"}));
        let rejected = rpc.response(kind);
        assert_eq!(rejected["success"], false, "{rejected}");
        assert!(
            rejected["error"]
                .as_str()
                .unwrap()
                .contains("cannot be queued")
        );
    }
    for (id, message, error) in [
        (
            "unopted",
            "/state unopted",
            "supports user input submission",
        ),
        ("mixed", "/send mixed", "cannot update extension state"),
    ] {
        rpc.send(json!({"type":"prompt","id":id,"message":message}));
        let rejected = rpc.response(id);
        assert_eq!(rejected["success"], false, "{rejected}");
        assert!(rejected["error"].as_str().unwrap().contains(error));
    }
    rpc.send(json!({
        "type":"prompt","id":"send","message":"/send accepted","streamingBehavior":"steer"
    }));
    assert_eq!(rpc.response("send")["data"]["disposition"], "handled");

    let snapshot = pi_rs::Session::snapshot(&journal).unwrap();
    assert_eq!(snapshot.extension_states()["active"].data, "current");
    assert!(snapshot.records().iter().any(|record| matches!(
        &record.event,
        Event::CustomEntry { entry } if entry.custom_type == "active-state"
    )));
    let queued = snapshot.queued_inputs();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].input.kind, InputKind::FollowUp);
    assert_eq!(queued[0].input.content, "/state accepted literal");

    release.send(()).unwrap();
    let next = requests.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(
        next["messages"].as_array().unwrap().iter().any(|message| {
            message["role"] == "user" && message["content"] == "/state accepted literal"
        }),
        "{next}"
    );
    while rpc.next()["type"] != "agent_settled" {}
    let calls = std::fs::read_to_string(root.join("commands")).unwrap();
    assert_eq!(
        calls.lines().collect::<Vec<_>>(),
        [
            "state set command_effects_classified_v1",
            "state unopted command_effects_classified_v1",
            "send mixed command_effects_classified_v1",
            "send accepted command_effects_classified_v1",
        ]
    );

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[test]
fn rpc_queued_attachments_use_the_model_selected_before_delivery() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use image::GenericImageView;
    use pi_rs::{Event, InputKind, Session};
    use std::io::Cursor;
    use std::net::TcpListener;

    const CAPTION: &str = "RPC follow-up with images";
    const COMPLETION: &str = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let journal = root.join("session.jsonl");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        root.join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[
                {"id":"initial","input":["text","image"],"contextWindow":128000,
                 "inputLimits":{"images":{"resize":{"maxWidth":24,"maxHeight":24}}}},
                {"id":"narrow","input":["text","image"],"contextWindow":128000,
                 "inputLimits":{"images":{"resize":{"maxWidth":16,"maxHeight":24}}}}
            ]
        }}})
        .to_string(),
    )
    .unwrap();
    let args = [
        "--offline",
        "--no-skills",
        "--no-extensions",
        "--provider",
        "fixture",
        "--model",
        "initial",
        "--session",
        journal.to_str().unwrap(),
    ];

    let images = [(40, 20), (12, 36)].map(|(width, height)| {
        let rgba = image::RgbaImage::from_pixel(width, height, image::Rgba([10, 20, 30, 128]));
        let mut png = Cursor::new(Vec::new());
        rgba.write_to(&mut png, image::ImageFormat::Png).unwrap();
        json!({"type":"image","mimeType":"image/png","data":STANDARD.encode(png.into_inner())})
    });
    let dimensions = |data: &str| {
        image::load_from_memory(&STANDARD.decode(data).unwrap())
            .unwrap()
            .dimensions()
    };

    let mut rpc = Rpc::start_inner(root, false, &args);
    rpc.send(json!({"type":"follow_up","id":"attach","message":CAPTION,"images":images}));
    let reply = rpc.response("attach");
    assert_eq!(reply["success"], true, "{reply}");
    assert_eq!(reply["data"]["disposition"], "queued", "{reply}");
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());

    let admitted = Session::snapshot(&journal).unwrap().queued_inputs();
    let [queued] = admitted.as_slice() else {
        panic!("expected a single queued RPC follow-up");
    };
    assert_eq!(queued.input.kind, InputKind::FollowUp);
    assert_eq!(queued.input.content, CAPTION);
    let [landscape, portrait] = queued.images.as_slice() else {
        panic!("expected two admitted images");
    };
    assert_eq!(dimensions(&landscape.data), (24, 12));
    assert_eq!(dimensions(&portrait.data), (8, 24));

    // Public RPC model selection requires an idle worker. Reopen the admitted
    // queue with the terminal-managed worker to exercise its live selection.
    let mut worker_args = args.to_vec();
    worker_args.extend(["--terminal-managed-worker", "--stdin-control", "serve"]);
    let mut worker = Rpc::start_inner(root, false, &worker_args);
    let (wire, requests) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (first, request) = read_loopback_request(&listener);
        wire.send(request).unwrap();
        gate.recv_timeout(Duration::from_secs(20)).unwrap();
        write_loopback_response(first, "200 OK", "text/event-stream", COMPLETION);

        let (next, request) = read_loopback_request(&listener);
        wire.send(request).unwrap();
        write_loopback_response(next, "200 OK", "text/event-stream", COMPLETION);
    });

    worker.send(json!({"type":"prompt","content":"Start the run on the initial model"}));
    let first = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    assert_eq!(first["model"], "initial", "{first}");
    assert!(!first["messages"].to_string().contains(CAPTION), "{first}");
    let selection = uuid::Uuid::new_v4().to_string();
    worker.send(json!({
        "type":"select_live_model","id":selection,"provider":"fixture","model":"narrow",
        "reported_thinking":false
    }));
    let selected = worker.response(&selection);
    assert_eq!(selected["success"], true, "{selected}");
    release.send(()).unwrap();

    let second = requests.recv_timeout(Duration::from_secs(20)).unwrap();
    assert_eq!(second["model"], "narrow", "{second}");
    let user = second["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|message| message["role"] == "user")
        .unwrap();
    let [caption, first_image, second_image] = user["content"].as_array().unwrap().as_slice()
    else {
        panic!("expected a caption and two delivered images: {user}");
    };
    assert_eq!(caption["text"], CAPTION);
    let request_data = [first_image, second_image].map(|part| {
        part["image_url"]["url"]
            .as_str()
            .unwrap()
            .strip_prefix("data:image/png;base64,")
            .unwrap()
    });
    assert_eq!(dimensions(request_data[0]), (16, 8));
    assert_eq!(request_data[1], portrait.data);

    loop {
        let event = worker.next();
        assert_ne!(event["type"], "error", "{event}");
        if event["type"] == "agent_settled" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    worker.send(json!({"type":"shutdown"}));
    assert!(worker.child.wait().unwrap().success());
    server.join().unwrap();

    let session = Session::snapshot(&journal).unwrap();
    assert!(session.queued_inputs().is_empty());
    let delivered: Vec<_> = session
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            Event::UserWithImages {
                content,
                images,
                input_id: Some(id),
                ..
            } if *id == queued.input.id => {
                assert_eq!(content, CAPTION);
                Some(images.as_slice())
            }
            _ => None,
        })
        .collect();
    let [images] = delivered.as_slice() else {
        panic!("expected one delivery of the queued RPC follow-up");
    };
    assert_eq!(images.len(), 2);
    for (image, data) in images.iter().zip(request_data) {
        assert_eq!(image.mime_type, "image/png");
        assert_eq!(image.data, data);
    }
}

#[cfg(unix)]
#[test]
fn rpc_resumed_extension_follow_ups_notify_image_and_text_in_queue_order() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let journal = root.join("session.jsonl");
    std::fs::write(root.join("settings.json"), r#"{"followUpMode":"all"}"#).unwrap();
    let extension = root.join("mixed-follow-ups.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
result = None
if request["type"] == "describe":
    result = {"id":"mixed-follow-ups","dependencies":[],"commands":["mixed"],"tools":[],
              "active_input_commands":["mixed"],"command_effects":True,
              "command_failure_classification_v1":True}
elif request["type"] == "command_effects_classified_v1":
    # Synthetic 1x1 RGB PNG.
    image = {"type":"image","mimeType":"image/png",
             "data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC"}
    result = {"Ok":{"actions":[
        {"type":"send_user_message","message":{"deliverAs":"followUp",
            "content":[{"type":"text","text":"image follow-up"},image]}},
        {"type":"send_user_message","message":{"deliverAs":"followUp","content":"text follow-up"}}
    ]}}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = loopback_model_with_input(root, &["text", "image"]);
    let (first_request, first_started) = mpsc::channel();
    let (release_first, first_gate) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut first, _) = read_loopback_request(&listener);
        write!(
            first,
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"working\"}},\"finish_reason\":null}}]}}\n\n"
            )
        )
        .unwrap();
        first.flush().unwrap();
        first_request.send(()).unwrap();
        first_gate.recv_timeout(Duration::from_secs(40)).unwrap();
        drop(first);
        let (resumed, _) = read_loopback_request(&listener);
        write_loopback_response(
            resumed,
            "200 OK",
            "text/event-stream",
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ),
        );
    });
    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--no-skills",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"first","message":"hold the first response"}));
    assert_eq!(rpc.response("first")["data"]["disposition"], "started");
    first_started.recv_timeout(Duration::from_secs(20)).unwrap();
    rpc.send(json!({"type":"prompt","id":"mixed","message":"/mixed"}));
    assert_eq!(rpc.response("mixed")["data"]["disposition"], "handled");
    rpc.send(json!({"type":"abort","id":"abort"}));
    assert_abort_response(&rpc.response("abort"), json!("abort"));
    release_first.send(()).unwrap();

    let mut started = false;
    let mut committed = Vec::new();
    let mut user_events = Vec::new();
    let mut ended = Vec::new();
    loop {
        let event = rpc.next();
        match event["type"].as_str() {
            Some("record")
                if matches!(
                    event["record"]["event"]["type"].as_str(),
                    Some("user_with_images" | "user")
                ) =>
            {
                assert!(!started, "{event}");
                committed.push(event["record"]["event"]["content"].clone());
            }
            Some("agent_start") => {
                assert!(!started, "{event}");
                started = true;
            }
            Some("message_start" | "message_end") if event["message"]["role"] == "user" => {
                assert!(started, "{event}");
                user_events.push(event);
            }
            Some("agent_end") => {
                assert_eq!(event["success"], true, "{event}");
                ended.extend(
                    event["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|message| message["role"] == "user")
                        .cloned(),
                );
            }
            Some("agent_settled") => {
                assert_eq!(event["aborted"], false, "{event}");
                break;
            }
            _ => {}
        }
    }
    assert_eq!(
        committed,
        [json!("image follow-up"), json!("text follow-up")]
    );
    assert_eq!(ended.len(), 2);
    assert_eq!(ended[0]["content"][0]["text"], "image follow-up");
    assert_eq!(ended[0]["content"][1]["type"], "image");
    assert_eq!(
        ended[1]["content"],
        json!([{"type":"text","text":"text follow-up"}])
    );
    assert_eq!(user_events.len(), 4);
    for (pair, message) in user_events.chunks_exact(2).zip(ended) {
        assert_eq!(pair[0]["type"], "message_start");
        assert_eq!(pair[1]["type"], "message_end");
        assert_eq!(pair[0]["message"], message);
        assert_eq!(pair[1]["message"], message);
    }

    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn rpc_normal_commands_wait_for_agent_start_hooks_for_text_and_image_prompts() {
    use pi_rs::{Event, Session};
    use std::os::unix::fs::PermissionsExt;

    for with_image in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let extension = root.join("start-gate.py");
        let journal = root.join("session.jsonl");
        std::fs::write(
            &extension,
            r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time

request = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])

def wait_for_release(name):
    (root / (name + "-entered")).touch()
    deadline = time.monotonic() + 30
    while not (root / (name + "-release")).exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("callback gate timed out: " + name)
        time.sleep(0.01)

result = None
if request["type"] == "describe":
    result = {"id":"start-gate","dependencies":[],"commands":["probe","send"],"tools":[],
              "lifecycle_hook":True,"command_effects":True,"active_input_commands":["send"]}
elif request["type"] == "lifecycle" and request["event"]["type"] == "agent_start":
    wait_for_release("start")
elif request["type"] in ("context", "before_request"):
    result = request["request"]
elif request["type"] == "command_effects" and request["name"] == "send":
    result = {"actions":[{"type":"send_user_message",
                         "message":{"content":"accepted startup steering","deliverAs":"steer"}}]}
elif request["type"] == "command_effects":
    argument = request["arguments"]
    (root / (argument + "-called")).touch()
    if argument == "pending":
        wait_for_release("command")
    result = {"state":{"version":1,"data":argument},
              "actions":[{"type":"entry","entry":{"customType":argument}}]}
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
        )
        .unwrap();
        std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

        let listener = loopback_model_with_input(root, &["text", "image"]);
        let (send_request, requests) = mpsc::channel();
        let (release, model_gate) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, request) = read_loopback_request(&listener);
            write!(
                socket,
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                    "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"working\"}},\"finish_reason\":null}}]}}\n\n"
                )
            )
            .unwrap();
            socket.flush().unwrap();
            send_request.send(request).unwrap();
            let _ = model_gate.recv_timeout(Duration::from_secs(30));
        });
        let mut rpc = Rpc::start_inner(
            root,
            false,
            &[
                "--offline",
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                journal.to_str().unwrap(),
                "--extension",
                extension.to_str().unwrap(),
            ],
        );
        let mut prompt = json!({"type":"prompt","id":"start","message":"start run"});
        if with_image {
            // Synthetic 1x1 RGB PNG.
            const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";
            prompt["images"] = json!([{"type":"image","mimeType":"image/png","data":PNG}]);
        }
        rpc.send(prompt);
        wait_for_callback_file(
            root,
            "agent_start",
            "start-entered",
            Duration::from_secs(20),
        );
        if with_image {
            assert_eq!(rpc.response("start")["data"]["disposition"], "started");
        }

        rpc.send(json!({"type":"prompt","id":"early","message":"/probe early"}));
        let rejected = rpc.response("early");
        assert_eq!(rejected["success"], false, "{rejected}");
        assert_eq!(
            rejected["error"], "streamingBehavior is required while running",
            "{rejected}"
        );
        assert!(!root.join("early-called").exists());
        rpc.send(json!({"type":"prompt","id":"send","message":"/send"}));
        assert_eq!(rpc.response("send")["data"]["disposition"], "handled");

        std::fs::write(root.join("start-release"), "").unwrap();
        if !with_image {
            assert_eq!(rpc.response("start")["data"]["disposition"], "started");
        }
        let request = requests.recv_timeout(Duration::from_secs(20)).unwrap();
        assert!(
            request["messages"]
                .to_string()
                .contains("accepted startup steering")
        );
        rpc.send(json!({"type":"prompt","id":"committed","message":"/probe committed"}));
        assert_eq!(rpc.response("committed")["data"]["disposition"], "handled");

        rpc.send(json!({"type":"prompt","id":"pending","message":"/probe pending"}));
        wait_for_callback_file(root, "command", "command-entered", Duration::from_secs(20));
        rpc.send(json!({"type":"abort","id":"abort"}));
        let mut pending = std::collections::BTreeSet::from(["abort", "pending"]);
        while !pending.is_empty() {
            let event = rpc.next();
            if event["type"] == "response"
                && let Some(id) = event["id"].as_str()
                && pending.remove(id)
            {
                if id == "abort" {
                    assert_abort_response(&event, json!(id));
                } else {
                    assert_eq!(event["success"], false, "{event}");
                    assert_eq!(event["error"], "execution cancelled", "{event}");
                }
            }
        }

        let snapshot = Session::snapshot(&journal).unwrap();
        assert_eq!(snapshot.extension_states()["start-gate"].data, "committed");
        let entries: Vec<_> = snapshot
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::CustomEntry { entry } => Some(entry.custom_type.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(entries, ["committed"]);

        release.send(()).unwrap();
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
        assert!(rpc.child.wait().unwrap().success());
        server.join().unwrap();
    }
}

#[cfg(unix)]
#[test]
fn rpc_active_extension_commands_bypass_queue_without_interrupting_the_turn() {
    use pi_rs::Event;
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let extension = root.join("probe.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
r = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])

def wait_for_release(name):
    (root / (name + "-started")).touch()
    for _ in range(1500):
        if (root / ("release-" + name)).exists():
            return
        time.sleep(0.02)
    raise RuntimeError("gate timed out: " + name)

result = None
if r["type"] == "describe":
    result = {"id":"probe","dependencies":[],"commands":["probe"],"tools":[],
              "input_hook":True,"command_effects":True,"command_failure_classification_v1":True,
              "before_agent_start_hook":True}
elif r["type"] == "before_agent_start":
    wait_for_release("preflight")
    result = {}
elif r["type"] == "input":
    text = r["event"]["text"]
    with (root / "input.jsonl").open("a") as log:
        log.write(json.dumps(text) + "\n")
    if text == "gated input":
        wait_for_release("input")
    result = {"action":"continue"}
elif r["type"] == "command_effects_classified_v1":
    argument = r["arguments"]
    with (root / "command.jsonl").open("a") as log:
        log.write(json.dumps(argument) + "\n")
    if argument == "model":
        wait_for_release("command")
        result = {"Ok":{"state":{"version":1,"data":"committed during model"}}}
    elif argument == "tool":
        assert r["state"]["data"] == "committed during model"
        result = {"Ok":{"actions":[
            {"type":"entry","entry":{"customType":"tool-command"}},
            {"type":"message","message":{"customType":"probe","content":"context after tool","display":False}},
            {"type":"trigger_message","message":{"customType":"probe","content":"command steering","display":False}}
        ]}}
    elif argument == "callback":
        result = {"Err":{"Callback":"fixture callback failure"}}
    elif argument == "transport":
        result = {"Err":{"Transport":"fixture transport failure"}}
    elif argument == "state":
        result = {"Ok":{"state":{"version":1,"data":"unsafe tool-time state"}}}
    elif argument in ("late", "stalled"):
        wait_for_release(argument)
        result = {"Ok":{"actions":[{"type":"entry","entry":{"customType":"late-command"}}]}}
    else:
        raise RuntimeError("unexpected command: " + argument)
elif r["type"] == "before_tool":
    assert r["state"]["data"] == "committed during model"
    result = {"allow":True,"reason":None}
elif r["type"] in ("context", "before_request"):
    result = r["request"]
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        root.join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-model","inputLimits":{"images":{"resize":{"maxWidth":16}}}}]
        }}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        root.join("settings.json"),
        r#"{"steeringMode":"one-at-a-time","followUpMode":"all"}"#,
    )
    .unwrap();
    let (release_model, model_gate) = mpsc::channel();
    let (send_request, requests) = mpsc::channel();
    let server = std::thread::spawn(move || {
        for turn in 0..3 {
            let (socket, request) = read_loopback_request(&listener);
            send_request.send(request).unwrap();
            let (delta, finish) = if turn == 0 {
                model_gate.recv_timeout(Duration::from_secs(30)).unwrap();
                (
                    json!({"tool_calls":[{"index":0,"id":"held-tool","type":"function",
                        "function":{"name":"bash","arguments":json!({
                            "command":"touch tool-started; while [ ! -f release-tool ]; do sleep 0.02; done; echo tool-result-sentinel"
                        }).to_string()}}]}),
                    "tool_calls",
                )
            } else {
                (json!({"content":format!("reply {turn}")}), "stop")
            };
            let chunk = json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let end = json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}]});
            let events = format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n");
            write_loopback_response(socket, "200 OK", "text/event-stream", &events);
        }
    });

    let journal = root.join("session.jsonl");
    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--no-skills",
            "--tool-timeout-secs",
            "45",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            journal.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    let wait_file = |rpc: &Rpc, name: &str| {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !root.join(name).exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {name}: {:?}",
                rpc.events.try_iter().collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let release = |name: &str| std::fs::write(root.join(name), "").unwrap();
    let response = |rpc: &Rpc, events: &mut Vec<Value>, id: &str| {
        loop {
            let event = rpc
                .events
                .recv_timeout(Duration::from_secs(20))
                .unwrap_or_else(|error| {
                    let replies: Vec<_> = events
                        .iter()
                        .filter_map(|event| event["id"].as_str())
                        .collect();
                    panic!("RPC did not acknowledge {id}: {error}. Replies received: {replies:?}")
                });
            let is_response = event["type"] == "response" && event["id"] == id;
            events.push(event.clone());
            if is_response {
                return event;
            }
        }
    };
    let handled = |id: &str| json!({"type":"response","command":"prompt","id":id,"success":true,"data":{"disposition":"handled"}});

    let mut events = Vec::new();
    rpc.send(json!({"type":"prompt","id":"start","message":"start held model"}));
    wait_file(&rpc, "preflight-started");
    rpc.send(json!({"type":"prompt","id":"preflight-command","message":"/probe preflight"}));
    let preflight = response(&rpc, &mut events, "preflight-command");
    assert_eq!(preflight["success"], false, "{preflight}");
    assert_eq!(
        preflight["error"],
        "streamingBehavior is required while running"
    );
    release("release-preflight");
    assert_eq!(
        response(&rpc, &mut events, "start")["data"]["disposition"],
        "started"
    );
    let first = requests.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(first.to_string().contains("start held model"), "{first}");

    rpc.send(json!({"type":"get_state","id":"held-state"}));
    let held = response(&rpc, &mut events, "held-state");
    assert_eq!(held["data"]["isStreaming"], true, "{held}");
    rpc.send(json!({"type":"prompt","id":"gated-input","message":"gated input","streamingBehavior":"followUp"}));
    wait_file(&rpc, "input-started");
    rpc.send(json!({"type":"set_steering_mode","id":"gated-mode","mode":"all"}));
    rpc.send(json!({"type":"prompt","id":"gated-slash-text","message":"/unregistered"}));
    rpc.send(json!({"type":"prompt","id":"model-command","message":"/probe model"}));
    wait_file(&rpc, "command-started");

    // This control can reply while the input hook, mode update and command
    // callback are all held. The registered command alone bypasses the FIFO.
    rpc.send(json!({"type":"abort_bash","id":"control-barrier"}));
    assert_eq!(
        response(&rpc, &mut events, "control-barrier")["success"],
        true
    );
    let gated = [
        "model-command",
        "gated-input",
        "gated-mode",
        "gated-slash-text",
    ];
    assert!(
        !events
            .iter()
            .any(|event| { event["id"].as_str().is_some_and(|id| gated.contains(&id)) })
    );

    release("release-command");
    assert_eq!(
        response(&rpc, &mut events, "model-command"),
        handled("model-command")
    );
    release("release-input");
    let slash = response(&rpc, &mut events, "gated-slash-text");
    assert_eq!(
        slash["error"],
        "streamingBehavior is required while running"
    );
    for (id, disposition) in [("gated-input", Some("queued")), ("gated-mode", None)] {
        let reply = events
            .iter()
            .find(|event| event["type"] == "response" && event["id"] == id)
            .cloned();
        let reply = reply.unwrap_or_else(|| response(&rpc, &mut events, id));
        assert_eq!(reply["success"], true);
        assert_eq!(reply["data"]["disposition"].as_str(), disposition);
    }

    release_model.send(()).unwrap();
    wait_file(&rpc, "tool-started");
    // A command discards its images, so even undecodable data is not an error.
    rpc.send(json!({"type":"prompt","id":"tool-command","message":"/probe tool","streamingBehavior":"steer",
        "images":[{"type":"image","data":"aGVsbG8=","mimeType":"image/png"}]}));
    assert_eq!(
        response(&rpc, &mut events, "tool-command"),
        handled("tool-command")
    );
    assert!(events.iter().any(|event| {
        event["type"] == "entry_appended" && event["entry"]["customType"] == "tool-command"
    }));
    assert!(
        !events
            .iter()
            .any(|event| event["message"]["customType"] == "probe")
    );

    rpc.send(json!({"type":"prompt","id":"callback","message":"/probe callback","streamingBehavior":"followUp"}));
    assert_eq!(response(&rpc, &mut events, "callback"), handled("callback"));
    assert!(events[..events.len() - 1].iter().any(|event| {
        event["type"] == "extension_error"
            && event["extensionPath"] == "command:probe"
            && event["error"] == "fixture callback failure"
    }));
    for (id, diagnostic) in [
        ("transport", "fixture transport failure"),
        ("state", "cannot change state while tools are unsettled"),
    ] {
        rpc.send(json!({"type":"prompt","id":id,"message":format!("/probe {id}")}));
        let rejected = response(&rpc, &mut events, id);
        assert_eq!(rejected["success"], false, "{rejected}");
        assert!(
            rejected["error"].as_str().unwrap().contains(diagnostic),
            "{rejected}"
        );
    }

    for kind in ["steer", "follow_up"] {
        rpc.send(json!({"type":kind,"id":kind,"message":"/probe direct"}));
        let rejected = response(&rpc, &mut events, kind);
        assert_eq!(rejected["success"], false, "{rejected}");
        assert!(
            rejected["error"]
                .as_str()
                .unwrap()
                .contains("an extension command cannot be queued"),
            "{rejected}"
        );
    }
    rpc.send(json!({"type":"prompt","id":"unqualified","message":"ordinary input without mode"}));
    let rejected = response(&rpc, &mut events, "unqualified");
    assert_eq!(rejected["success"], false, "{rejected}");
    assert_eq!(
        rejected["error"],
        "streamingBehavior is required while running"
    );

    rpc.send(json!({"type":"prompt","id":"plain-slash","message":"/unregistered text","streamingBehavior":"steer"}));
    assert_eq!(
        response(&rpc, &mut events, "plain-slash")["data"]["disposition"],
        "queued"
    );
    rpc.send(json!({"type":"get_state","id":"queued-state"}));
    let queued = response(&rpc, &mut events, "queued-state");
    assert_eq!(queued["data"]["pendingMessageCount"], 2, "{queued}");
    assert_eq!(queued["data"]["steeringMode"], "all", "{queued}");
    rpc.send(json!({"type":"prompt","id":"late","message":"/probe late"}));
    wait_file(&rpc, "late-started");
    rpc.send(json!({"type":"prompt","id":"stalled","message":"/probe stalled"}));
    wait_file(&rpc, "stalled-started");

    assert!(
        !events.iter().any(|event| {
            matches!(
                event["type"].as_str(),
                Some("tool_execution_end" | "agent_settled")
            )
        }),
        "{events:?}"
    );
    release("release-tool");
    let after_tool = requests.recv_timeout(Duration::from_secs(15)).unwrap();
    let after_tool = after_tool["messages"].to_string();
    let tool = after_tool.find("tool-result-sentinel").expect(&after_tool);
    assert!(tool < after_tool.find("context after tool").expect(&after_tool));
    assert!(tool < after_tool.find("command steering").expect(&after_tool));
    assert!(after_tool.contains("/unregistered text"), "{after_tool}");
    assert!(!after_tool.contains("gated input"), "{after_tool}");
    let follow_up = requests.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(
        follow_up["messages"].to_string().contains("gated input"),
        "{follow_up}"
    );
    loop {
        let event = rpc.next();
        let settled = event["type"] == "agent_settled";
        if settled {
            assert_eq!(event["aborted"], false, "{event}");
        }
        events.push(event);
        if settled {
            break;
        }
    }
    assert!(
        events
            .iter()
            .any(|event| { event["type"] == "agent_end" && event["success"] == true })
    );
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    rpc.send(json!({"type":"abort_bash","id":"shutdown-barrier"}));
    assert_eq!(
        response(&rpc, &mut events, "shutdown-barrier")["success"],
        true
    );
    drop(rpc.input.take());
    release("release-late");
    let late = response(&rpc, &mut events, "late");
    assert_eq!(late["success"], false, "{late}");
    assert!(
        late["error"]
            .as_str()
            .unwrap()
            .contains("model run has settled"),
        "{late}"
    );

    // Leave the other callback blocked through the shutdown grace period.
    let stalled = response(&rpc, &mut events, "stalled");
    assert_eq!(stalled["success"], false, "{stalled}");
    assert_eq!(
        stalled["error"], "input worker exited before acknowledging the request",
        "{stalled}"
    );
    assert!(
        !events.iter().any(|event| event["id"] == "shutdown"),
        "{events:?}"
    );
    assert_eq!(response(&rpc, &mut events, "shutdown")["success"], true);

    for id in [
        "start",
        "gated-input",
        "gated-mode",
        "gated-slash-text",
        "model-command",
        "tool-command",
        "callback",
        "transport",
        "state",
        "late",
        "stalled",
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "response" && event["id"] == id)
                .count(),
            1,
            "{id}"
        );
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "agent_start")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "extension_error")
            .count(),
        1
    );
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    let branch = session.branch();
    assert!(!branch.iter().any(|record| {
        matches!(&record.event, Event::CustomEntry { entry } if entry.custom_type == "late-command")
    }));
    assert_eq!(
        session.extension_states()["probe"].data,
        "committed during model"
    );
    let inputs = std::fs::read_to_string(root.join("input.jsonl")).unwrap();
    assert_eq!(
        inputs
            .lines()
            .map(|line| serde_json::from_str::<String>(line).unwrap())
            .collect::<Vec<_>>(),
        ["start held model", "gated input", "/unregistered text"]
    );
    let commands = std::fs::read_to_string(root.join("command.jsonl")).unwrap();
    assert_eq!(
        commands
            .lines()
            .map(|line| serde_json::from_str::<String>(line).unwrap())
            .collect::<Vec<_>>(),
        [
            "model",
            "tool",
            "callback",
            "transport",
            "state",
            "late",
            "stalled"
        ]
    );
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn shutdown_cancels_prompt_mcp_discovery_and_saves_steer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let model = loopback_model(root);
    let gate = root.join("discovery-entered");
    let server = r#"
import json, pathlib, sys
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "initialize":
        result = {
            "protocolVersion": request["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fixture", "version": "1"},
        }
    elif request["method"] == "tools/list":
        pathlib.Path(sys.argv[1]).touch()
        continue
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
"#;
    std::fs::write(
        root.join("mcp.json"),
        json!({"mcpServers":{"fixture":{
            "command":"python3","args":["-c",server,gate.to_str().unwrap()],"timeout":60,"exposure":"direct"
        }}})
        .to_string(),
    )
    .unwrap();
    let session = root.join("session.jsonl");
    let mut rpc = Rpc::start_configured(
        root,
        false,
        true,
        &[
            "--offline",
            "--no-skills",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--session",
            session.to_str().unwrap(),
        ],
    );
    rpc.send(json!({"type":"prompt","id":"prompt","message":"blocked before preflight"}));
    wait_for_callback_file(
        root,
        "MCP tools/list",
        "discovery-entered",
        Duration::from_secs(20),
    );

    rpc.send(json!({"type":"steer","id":"steer","message":"save this steer"}));
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    // The fixture holds initial direct discovery. Require the journal reply
    // within the five-second shutdown grace.
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut prompt_seen = false;
    let mut steer_seen = false;
    while !(prompt_seen && steer_seen) {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("MCP discovery held prompt or steer through shutdown");
        assert_ne!(event["type"], "agent_start", "{event}");
        if event["type"] != "response" {
            continue;
        }
        match event["id"].as_str() {
            Some("prompt") => {
                assert!(!prompt_seen, "{event}");
                assert_eq!(event["success"], false, "{event}");
                assert!(
                    event["error"].as_str().unwrap().contains("cancel"),
                    "{event}"
                );
                prompt_seen = true;
            }
            Some("steer") => {
                assert!(!steer_seen, "{event}");
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "queued", "{event}");
                steer_seen = true;
            }
            _ => panic!("unexpected response before the prompt and steer replied: {event}"),
        }
    }
    loop {
        let event = rpc.next();
        if event["type"] == "response" {
            assert_eq!(
                event,
                json!({"type":"response","command":"shutdown","id":"shutdown","success":true})
            );
            break;
        }
    }
    assert!(rpc.child.wait().unwrap().success());
    let saved = pi_rs::Session::snapshot(&session).unwrap();
    let queued = saved.queued_inputs();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].input.kind, pi_rs::InputKind::Steer);
    assert_eq!(queued[0].input.content, "save this steer");
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
#[test]
fn shutdown_cancels_startup_trigger_waiting_for_direct_mcp() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let extension = startup_discovery_hook(root);
    let session = root.join("session.jsonl");
    let model = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/chat/completions", model.local_addr().unwrap());
    std::fs::write(
        root.join("models.json"),
        json!({"providers":{"fixture":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"loopback-fixture",
            "models":[{"id":"fixture-model","reasoning":true,"thinkingLevelMap":{"low":"low","high":"high"}}]
        }}})
        .to_string(),
    )
    .unwrap();
    let server = r#"
import json, pathlib, sys
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "initialize":
        result = {
            "protocolVersion": request["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fixture", "version": "1"},
        }
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
    elif request["method"] == "tools/list":
        pathlib.Path(sys.argv[1]).touch()
"#;
    std::fs::write(
        root.join("mcp.json"),
        json!({"mcpServers":{"fixture":{
            "command":"python3","args":["-c",server,root.join("tools-list-entered")],
            "timeout":60,"exposure":"direct"
        }}})
        .to_string(),
    )
    .unwrap();
    let mut rpc = Rpc::start_configured(
        root,
        false,
        true,
        &[
            "--offline",
            "--no-skills",
            "--provider",
            "fixture",
            "--model",
            "fixture-model",
            "--thinking",
            "low",
            "--model-timeout-secs",
            "60",
            "--session",
            session.to_str().unwrap(),
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    wait_for_callback_file(
        root,
        "startup resource hook",
        "discovery-started",
        Duration::from_secs(20),
    );
    wait_for_callback_file(
        root,
        "initial MCP tools/list",
        "tools-list-entered",
        Duration::from_secs(20),
    );
    std::fs::write(root.join("release-discovery"), "").unwrap();

    // Only the startup trigger can own an operation. A live selection has to
    // reach its journal owner while the first tools/list remains unanswered.
    let state = json!({"type":"get_state","id":"startup-state"});
    let deadline = Instant::now() + Duration::from_secs(4);
    rpc.send(state.clone());
    loop {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("startup trigger did not service a live selection during MCP discovery");
        assert!(
            !matches!(
                event["type"].as_str(),
                Some("agent_start" | "agent_settled")
            ),
            "{event}"
        );
        match event["id"].as_str() {
            Some("startup-state") => {
                assert_eq!(event["success"], true, "{event}");
                if event["data"]["isStreaming"] == true {
                    rpc.send(
                        json!({"type":"set_thinking_level","id":"live-selection","level":"high"}),
                    );
                } else {
                    rpc.send(state.clone());
                }
            }
            Some("live-selection") => {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
            _ => {}
        }
    }
    let waiting = pi_rs::Session::snapshot(&session).unwrap();
    let trigger = waiting
        .pending_custom_trigger()
        .expect("pending startup trigger");
    assert_eq!(
        waiting.model_selection().unwrap().1.as_deref(),
        Some("high")
    );

    rpc.send(json!({"type":"steer","id":"steer","message":"save this steer"}));
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("startup MCP wait held steer through shutdown");
        assert_ne!(event["type"], "agent_start", "{event}");
        if event["type"] == "response" {
            assert_eq!(event["id"], "steer", "{event}");
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(event["data"]["disposition"], "queued", "{event}");
            break;
        }
    }
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        if event["type"] == "response" {
            assert_eq!(
                event,
                json!({"type":"response","command":"shutdown","id":"shutdown","success":true})
            );
            break;
        }
    }
    assert!(rpc.child.wait().unwrap().success());

    let saved = pi_rs::Session::snapshot(&session).unwrap();
    assert_eq!(saved.pending_custom_trigger(), Some(trigger));
    let queued = saved.queued_inputs();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].input.kind, pi_rs::InputKind::Steer);
    assert_eq!(queued[0].input.content, "save this steer");
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
#[test]
fn shutdown_allows_prompt_input_hook_to_return_handled() {
    shutdown_during_prompt_hook("handled");
}

#[cfg(unix)]
#[test]
fn shutdown_prevents_a_late_input_continuation_from_starting_a_run() {
    shutdown_during_prompt_hook("continue");
}

#[cfg(unix)]
#[test]
fn shutdown_keeps_a_trigger_from_prompt_input_pending() {
    shutdown_during_prompt_hook("trigger");
}

#[cfg(unix)]
fn shutdown_during_prompt_hook(action: &str) {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let model = loopback_model(root);
    let script = root.join("hook.py");
    let journal = root.join("session.jsonl");
    let sends_trigger = action == "trigger";
    std::fs::write(root.join("action"), action).unwrap();
    std::fs::write(
        &script,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
root = pathlib.Path(os.environ["PI_RS_HOME"])
action = (root / "action").read_text()
duplex = "--pi-rs-extension-v2" in sys.argv
request = json.loads(sys.stdin.readline())["request"] if duplex else json.load(sys.stdin)

def wait_for_release(name):
    (root / (name + "-entered")).touch()
    deadline = time.monotonic() + 20
    while not (root / (name + "-release")).exists():
        if time.monotonic() >= deadline:
            raise RuntimeError(name + " input hook was not released")
        time.sleep(0.01)

result = None
if request["type"] == "describe":
    result = {"id":"gate","dependencies":[],"commands":[],"tools":[],"input_hook":True,
              "input_hook_host_calls":action == "trigger"}
elif request["type"] == "input":
    if request["event"]["text"] == "hold shutdown grace":
        wait_for_release("steer")
        result = {"action":"handled"}
    else:
        wait_for_release("hook")
        if action == "trigger":
            print(json.dumps({"type":"send_message","delivery":"triggerTurn",
                              "message":{"customType":"gate","content":"late input trigger",
                                         "display":False}}),flush=True)
            assert json.loads(sys.stdin.readline()) == {"Ok":None}
            result = {"action":"handled"}
        else:
            result = {"action":action}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
if duplex:
    print(json.dumps({"type":"complete","response":{"Ok":result}}),flush=True)
else:
    print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut args = vec![
        "--offline",
        "--no-skills",
        "--provider",
        "fixture",
        "--model",
        "fixture-model",
        "--extension",
        script.to_str().unwrap(),
    ];
    if sends_trigger {
        args.extend(["--session", journal.to_str().unwrap()]);
    }
    let mut rpc = Rpc::start_inner(root, !sends_trigger, &args);
    rpc.send(json!({"type":"prompt","id":"prompt","message":"pause in input hook"}));
    wait_for_callback_file(root, "input hook", "hook-entered", Duration::from_secs(20));
    if sends_trigger {
        // Keep the shutdown grace period open after the handled prompt replies.
        rpc.send(json!({"type":"steer","id":"steer","message":"hold shutdown grace"}));
        wait_for_callback_file(root, "steer", "steer-entered", Duration::from_secs(20));
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    // The worker reads abort_retry after the controller handles shutdown.
    rpc.send(json!({"type":"abort_retry","id":"barrier"}));
    loop {
        let event = rpc.next();
        if event["type"] == "response" {
            assert_eq!(event["id"], "barrier", "{event}");
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    std::fs::write(root.join("hook-release"), "").unwrap();
    let mut prompt_seen = false;
    let mut steer_seen = !sends_trigger;
    loop {
        let event = rpc.next();
        assert_ne!(event["type"], "agent_start", "{event}");
        assert_ne!(event["type"], "request", "{event}");
        if sends_trigger && event["type"] == "error" {
            // The journal owner reached the late trigger while shutdown is
            // still draining. Only then let the independent steer reply.
            assert!(
                event["message"].as_str().unwrap().contains("cancel"),
                "{event}"
            );
            std::fs::write(root.join("steer-release"), "").unwrap();
        }
        if event["type"] != "response" {
            continue;
        }
        match event["id"].as_str() {
            Some("prompt") => {
                assert!(!prompt_seen, "{event}");
                if action != "continue" {
                    assert_eq!(event["success"], true, "{event}");
                    assert_eq!(event["data"]["disposition"], "handled", "{event}");
                } else {
                    assert_eq!(event["success"], false, "{event}");
                    assert!(
                        event["error"].as_str().unwrap().contains("cancel"),
                        "{event}"
                    );
                }
                prompt_seen = true;
            }
            Some("steer") if sends_trigger => {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "handled", "{event}");
                steer_seen = true;
            }
            Some("shutdown") => {
                assert!(prompt_seen && steer_seen, "{event}");
                assert_eq!(event["success"], true, "{event}");
                break;
            }
            _ => panic!("unexpected response during shutdown: {event}"),
        }
    }
    assert!(rpc.child.wait().unwrap().success());
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    if sends_trigger {
        let session = pi_rs::Session::snapshot(&journal).unwrap();
        let trigger = session
            .pending_custom_trigger()
            .expect("pending input trigger");
        assert!(
            !session
                .records()
                .iter()
                .any(|record| matches!(record.event, pi_rs::Event::ModelRequested { .. }))
        );

        model.set_nonblocking(false).unwrap();
        let server = std::thread::spawn(move || {
            let (socket, request) = read_loopback_request(&model);
            assert!(
                request["messages"]
                    .to_string()
                    .contains("late input trigger")
            );
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"resumed\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n",
                ),
            );
        });
        let mut resumed = Rpc::start_inner(root, false, &args);
        resumed.send(json!({"type":"get_commands","id":"commands"}));
        loop {
            let event = resumed.next();
            if event["type"] == "agent_settled" {
                assert_eq!(event["aborted"], false, "{event}");
                break;
            }
        }
        resumed.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(resumed.response("shutdown")["success"], true);
        assert!(resumed.child.wait().unwrap().success());
        server.join().unwrap();

        let session = pi_rs::Session::snapshot(&journal).unwrap();
        assert!(session.pending_custom_trigger().is_none());
        let mut requests = session
            .records()
            .iter()
            .filter(|record| matches!(record.event, pi_rs::Event::ModelRequested { .. }));
        assert_eq!(requests.next().unwrap().run_id, Some(trigger));
        assert!(requests.next().is_none());
    }
}

#[cfg(unix)]
#[test]
fn shutdown_rejects_text_and_image_prompts_during_startup_hooks() {
    shutdown_during_run_hook("before_agent_start", false);
    shutdown_during_run_hook("before_agent_start", true);
    shutdown_during_run_hook("agent_start", false);
}

#[cfg(unix)]
#[test]
fn shutdown_rejects_an_image_prompt_during_message_end() {
    shutdown_during_run_hook("message_end", true);
}

#[cfg(unix)]
#[test]
fn abort_during_agent_start_retains_an_accepted_image_prompt() {
    shutdown_during_run_hook("agent_start", true);
}

#[cfg(unix)]
#[test]
fn shutdown_during_agent_start_retains_an_accepted_image_prompt() {
    shutdown_during_run_hook("agent_start_shutdown", true);
}

#[cfg(unix)]
#[test]
fn abort_during_migration_retains_an_accepted_image_prompt() {
    shutdown_during_run_hook("migrate", true);
    shutdown_during_run_hook("migrate_error", true);
}

#[cfg(unix)]
#[test]
fn interruption_during_migration_retains_an_accepted_text_prompt() {
    for hook in ["migrate", "migrate_error", "migrate_shutdown"] {
        shutdown_during_run_hook(hook, false);
    }
}

#[cfg(unix)]
#[test]
fn abort_during_admitted_message_end_saves_input_edits_and_supplements() {
    use pi_rs::{ContextContent, Event, Session};
    use std::os::unix::fs::PermissionsExt;

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";
    const HOOK: &str = r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
root = pathlib.Path(os.environ["PI_RS_HOME"])
name = pathlib.Path(sys.argv[0]).stem
request = json.load(sys.stdin)
result = None
if request["type"] == "describe":
    gate = name == "gate"
    result = {"id":name,"dependencies":["edit"] if gate else [],"tools":[],
              "commands":[] if gate else ["ask"],"command_effects":not gate,
              "before_agent_start_hook":not gate,"message_lifecycle_hook":True}
elif request["type"] == "command_effects":
    result = {"actions":[{"type":"send_user_message","message":{"content":[
        {"type":"text","text":"initial input"},
        {"type":"image","mimeType":"image/png","data":request["arguments"]},
    ]}}]}
elif request["type"] == "before_agent_start":
    result = {"message":{"customType":"startup","content":"saved supplement","display":True}}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
elif request["type"] == "message_lifecycle":
    event = request["event"]
    message = event["message"]
    if event["type"] == "message_end" and message["role"] in ("user", "user_with_images"):
        if name == "edit":
            result = dict(message, content="completed edit")
        else:
            assert message["content"] == "completed edit"
            (root / "message-end-entered").touch()
            time.sleep(15)
            result = dict(message, content="interrupted edit")
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#;

    for with_image in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let listener = loopback_model_with_input(root, &["text", "image"]);
        let journal = root.join("session.jsonl");
        let edit = root.join("edit.py");
        let gate = root.join("gate.py");
        for path in [&edit, &gate] {
            std::fs::write(path, HOOK).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mut rpc = Rpc::start_inner(
            root,
            false,
            &[
                "--offline",
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                journal.to_str().unwrap(),
                "--extension",
                edit.to_str().unwrap(),
                "--extension",
                gate.to_str().unwrap(),
            ],
        );
        let input = if with_image {
            format!("/ask {PNG}")
        } else {
            "initial input".into()
        };
        rpc.send(json!({"type":"prompt","id":"prompt","message":input}));
        assert_eq!(
            rpc.response("prompt")["data"]["disposition"],
            if with_image { "handled" } else { "started" },
        );
        wait_for_callback_file(
            root,
            "message_end",
            "message-end-entered",
            Duration::from_secs(20),
        );
        rpc.send(json!({"type":"abort","id":"abort"}));

        let mut order = Vec::new();
        let mut messages = Vec::new();
        loop {
            let event = rpc.next();
            let step = match event["type"].as_str() {
                Some(kind @ ("agent_start" | "turn_start" | "message_start")) => kind,
                Some("message_end") => {
                    messages.push(event["message"].clone());
                    "message_end"
                }
                Some("agent_end") => {
                    assert_eq!(event["success"], false, "{event}");
                    assert_eq!(event["messages"], json!(messages), "{event}");
                    "agent_end"
                }
                Some("agent_settled") => {
                    assert_eq!(event["aborted"], true, "{event}");
                    "agent_settled"
                }
                Some("response") if event["id"] == "abort" => {
                    assert_abort_response(&event, json!("abort"));
                    break;
                }
                Some("request") => {
                    panic!("unexpected request after an admitted input was aborted: {event}")
                }
                _ => continue,
            };
            order.push(step.to_owned());
        }
        assert_eq!(
            order,
            [
                "agent_start",
                "turn_start",
                "message_start",
                "message_end",
                "message_start",
                "message_end",
                "agent_end",
                "agent_settled",
            ]
        );
        assert_eq!(messages.len(), 2);
        let mut content = vec![json!({"type":"text","text":"completed edit"})];
        if with_image {
            content.push(json!({"type":"image","mimeType":"image/png","data":PNG}));
        }
        assert_eq!(messages[0]["role"], "user");
        assert_eq!(messages[0]["content"], json!(content));
        assert_eq!(messages[1]["role"], "custom");
        assert_eq!(messages[1]["customType"], "startup");
        assert_eq!(messages[1]["content"], "saved supplement");

        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
        assert!(rpc.child.wait().unwrap().success());

        let session = Session::snapshot(&journal).unwrap();
        let saved: Vec<_> = session
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::User { content, .. } if !with_image => Some(content.as_str()),
                Event::UserWithImages {
                    content, images, ..
                } if with_image => {
                    assert_eq!(images.len(), 1);
                    Some(content.as_str())
                }
                Event::CustomMessageDelivered { message, .. } => match &message.content {
                    ContextContent::Text(content) => Some(content.as_str()),
                    _ => panic!("unexpected startup supplement: {message:?}"),
                },
                Event::ModelRequested { .. } => {
                    panic!("interrupted run dispatched a model request")
                }
                _ => None,
            })
            .collect();
        assert_eq!(saved, ["completed edit", "saved supplement"]);
        listener.set_nonblocking(true).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[cfg(unix)]
#[test]
fn rpc_image_continuation_cannot_bypass_failed_migration() {
    shutdown_during_run_hook("migrate_error_continue", true);
}

#[cfg(unix)]
#[test]
fn rpc_extension_image_survives_failed_migration_and_retry() {
    shutdown_during_run_hook("migrate_error_extension", true);
}

#[cfg(unix)]
#[test]
fn rpc_abort_during_prestart_compaction_migration_publishes_the_admitted_image() {
    shutdown_during_run_hook("migrate_error_precompact", true);
}

#[cfg(unix)]
#[test]
fn rpc_prestart_migration_failure_settles_the_admitted_image_without_abort() {
    shutdown_during_run_hook("migrate_error_precompact_only", true);
}

#[cfg(unix)]
#[test]
fn rpc_history_leaves_finalized_image_preflight_pending_until_prompt() {
    use pi_rs::{Event, InputKind, QueueMode, Record, RunState, Session};

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let journal = root.join("pending-image.jsonl");
    let listener = loopback_model_with_input(root, &["text", "image"]);
    let run_id = uuid::Uuid::new_v4();
    let saved_text = "saved image prompt";
    let next_text = "new text prompt";

    let mut session = Session::open(&journal).unwrap();
    session.set_working_directory(root).unwrap();
    for kind in [InputKind::Steer, InputKind::FollowUp] {
        session.set_queue_mode(kind, QueueMode::OneAtATime).unwrap();
    }
    let last = session.records().last().unwrap();
    let mut checkpoint = Record {
        id: last.id + 1,
        parent: Some(last.id),
        version: last.version,
        timestamp: None,
        run_id: Some(run_id),
        event: Event::SourceEntry {
            format: "pi-rs:initial-images-v2".into(),
            entry: json!([{"mimeType":"image/png","data":PNG}]),
        },
    };
    drop(session);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&journal)
        .unwrap();
    writeln!(file, "{}", serde_json::to_string(&checkpoint).unwrap()).unwrap();
    checkpoint.parent = Some(checkpoint.id);
    checkpoint.id += 1;
    checkpoint.event = Event::Run {
        state: RunState::Running,
        initial: Some(saved_text.into()),
    };
    writeln!(file, "{}", serde_json::to_string(&checkpoint).unwrap()).unwrap();
    drop(file);
    assert_eq!(
        Session::snapshot(&journal)
            .unwrap()
            .pending_before_agent_start_run(),
        Some(run_id)
    );

    let args = [
        "--offline",
        "--no-extensions",
        "--no-tools",
        "--provider",
        "fixture",
        "--model",
        "fixture-model",
        "--session",
        journal.to_str().unwrap(),
    ];
    let read_history = || {
        let before = std::fs::read(&journal).unwrap();
        let mut rpc = Rpc::start_inner(root, false, &args);
        rpc.send(json!({"type":"get_messages","id":"history","includeNative":true}));
        let response = rpc.next();
        assert_eq!(response["id"], "history", "{response}");
        assert_eq!(response["success"], true, "{response}");
        // Inspect the controller while stdin is open, before EOF can stop a worker.
        let child_pid = rpc_child_pid(&rpc);
        assert_eq!(child_pid, None, "get_messages started a child process");
        drop(rpc.input.take());
        assert!(rpc.child.wait().unwrap().success());
        assert_eq!(
            rpc.events.recv_timeout(Duration::from_secs(5)).unwrap_err(),
            mpsc::RecvTimeoutError::Disconnected
        );
        assert_eq!(std::fs::read(&journal).unwrap(), before);
        response["data"].clone()
    };

    let history = read_history();
    assert_eq!(history["messages"], json!([]));
    assert_eq!(history["nativeMessages"], json!([]));
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    listener.set_nonblocking(false).unwrap();

    let server = std::thread::spawn(move || {
        for contains_new_prompt in [false, true] {
            let (socket, request) = read_loopback_request(&listener);
            let messages = request["messages"].to_string();
            assert_eq!(messages.matches(saved_text).count(), 1, "{request}");
            assert_eq!(messages.matches(PNG).count(), 1, "{request}");
            assert_eq!(
                messages.contains(next_text),
                contains_new_prompt,
                "{request}"
            );
            write_loopback_response(
                socket,
                "200 OK",
                "text/event-stream",
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n",
                ),
            );
        }
    });

    let mut rpc = Rpc::start_inner(root, false, &args);
    rpc.send(json!({"type":"prompt","id":"next","message":next_text}));
    let mut settled = 0;
    let mut acknowledged = false;
    while settled < 2 || !acknowledged {
        let event = rpc.next();
        if event["id"] == "next" {
            assert_eq!(event["data"]["disposition"], "started", "{event}");
            acknowledged = true;
        } else if event["type"] == "agent_settled" {
            assert_eq!(event["aborted"], false, "{event}");
            settled += 1;
        }
    }
    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(rpc.response("shutdown")["success"], true);
    assert!(rpc.child.wait().unwrap().success());
    server.join().unwrap();

    let session = Session::snapshot(&journal).unwrap();
    assert_eq!(session.pending_before_agent_start_run(), None);
    assert_eq!(
        session
            .records()
            .iter()
            .filter(|record| {
                record.run_id == Some(run_id)
                    && matches!(record.event, Event::ModelRequested { .. })
            })
            .count(),
        1
    );
    let history = read_history();
    let users: Vec<_> = history["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .map(|message| &message["content"])
        .collect();
    assert_eq!(
        users,
        [
            &json!([
                {"type":"text","text":saved_text},
                {"type":"image","mimeType":"image/png","data":PNG},
            ]),
            &json!([{"type":"text","text":next_text}]),
        ]
    );
}

#[cfg(unix)]
#[test]
fn rpc_aborts_resumed_preflight_with_ordered_supplements() {
    use pi_rs::{AgentInput, CustomMessage, CustomMessageDelivery, Event, QueuedCustomMessage};
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let model = loopback_model_with_input(root, &["text", "image"]);
    let script = root.join("preflight.py");
    let journal = root.join("session.jsonl");
    let entered = root.join("start-entered");
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";

    std::fs::write(
        &script,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
request = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])
result = None
if request["type"] == "describe":
    result = {"id":"preflight","dependencies":[],"commands":["ask"],"tools":[],
              "command_effects":True,"before_agent_start_hook":True,"lifecycle_hook":True}
elif request["type"] == "command_effects":
    result = {"actions":[{"type":"send_user_message","message":{"content":[
        {"type":"text","text":"start"},
        {"type":"image","mimeType":"image/png","data":request["arguments"]},
    ]}}]}
elif request["type"] == "before_agent_start":
    result = {"message":{"customType":"hook","content":"hook supplement","display":True}}
elif request["type"] == "lifecycle" and request["event"]["type"] == "agent_start":
    (root / "start-entered").touch()
    time.sleep(20)
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let next_turn = uuid::Uuid::new_v4();
    let mut session = pi_rs::Session::open(&journal).unwrap();
    let (reply, mut result) = tokio::sync::oneshot::channel();
    AgentInput::EnqueueCustom {
        message: QueuedCustomMessage {
            id: next_turn,
            delivery: CustomMessageDelivery::NextTurn,
            message: CustomMessage {
                custom_type: "queued".into(),
                content: pi_rs::ContextContent::Text("queued supplement".into()),
                display: true,
                details: Some(json!({"source":"test"})),
            },
        },
        reply,
    }
    .apply(&mut session, &mut |_| {})
    .unwrap();
    result.try_recv().unwrap().unwrap();
    drop(session);

    let start = |session: &std::path::Path| {
        Rpc::start_inner(
            root,
            false,
            &[
                "--offline",
                "--no-skills",
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--session",
                session.to_str().unwrap(),
                "--extension",
                script.to_str().unwrap(),
            ],
        )
    };
    let capture_abort = |rpc: &mut Rpc, expected: &[&str]| {
        wait_for_callback_file(
            root,
            "agent_start",
            "start-entered",
            Duration::from_secs(20),
        );
        rpc.send(json!({"type":"abort","id":"abort"}));
        let mut order = Vec::new();
        let mut messages = Vec::new();
        let mut ended = 0;
        loop {
            let event = rpc.next();
            let kind = event["type"].as_str().unwrap();
            match kind {
                "agent_start" | "turn_start" => {}
                "message_start" => {
                    let message = &event["message"];
                    let text = if message["role"] == "user" {
                        assert_eq!(message["content"][1]["data"], PNG, "{event}");
                        message["content"][0]["text"].as_str().unwrap()
                    } else {
                        assert_eq!(message["role"], "custom", "{event}");
                        assert_eq!(message["display"], true, "{event}");
                        if message["customType"] == "queued" {
                            assert_eq!(message["details"], json!({"source":"test"}), "{event}");
                        } else {
                            assert_eq!(message["customType"], "hook", "{event}");
                        }
                        message["content"].as_str().unwrap()
                    };
                    assert_eq!(Some(&text), expected.get(messages.len()), "{event}");
                    messages.push(message.clone());
                }
                "message_end" => {
                    assert_eq!(Some(&event["message"]), messages.get(ended), "{event}");
                    ended += 1;
                }
                "agent_end" => {
                    assert_eq!(event["messages"], json!(messages), "{event}");
                    assert_eq!(event["success"], false, "{event}");
                }
                "agent_settled" => assert_eq!(event["aborted"], true, "{event}"),
                "response" if event["id"] == "abort" => {
                    assert_abort_response(&event, json!("abort"));
                    break;
                }
                "request" => panic!("model request after startup abort: {event}"),
                _ => continue,
            }
            order.push(kind.to_owned());
        }
        let mut expected_order = vec!["agent_start", "turn_start"];
        for _ in expected {
            expected_order.extend(["message_start", "message_end"]);
        }
        expected_order.extend(["agent_end", "agent_settled"]);
        assert_eq!(order, expected_order);
        rpc.send(json!({"type":"get_messages","id":"history"}));
        let history = rpc.response("history");
        let saved = history["data"]["messages"].as_array().unwrap();
        assert_eq!(saved.len(), 3, "{history}");
        assert_eq!(saved[0]["content"][0]["text"], "start", "{history}");
        assert_eq!(saved[1]["content"], "queued supplement", "{history}");
        assert_eq!(saved[2]["content"], "hook supplement", "{history}");
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
        assert!(rpc.child.wait().unwrap().success());
    };

    let mut rpc = start(&journal);
    rpc.send(json!({"type":"prompt","id":"start","message":format!("/ask {PNG}")}));
    assert_eq!(rpc.response("start")["data"]["disposition"], "handled");
    capture_abort(&mut rpc, &["start", "queued supplement", "hook supplement"]);

    // Keep complete journal prefixes at two crash boundaries. Copy raw lines so
    // the resumed session retains the original input checkpoint and message IDs.
    let saved = std::fs::read_to_string(&journal).unwrap();
    for (file, partial, expected) in [
        (
            "before-delivery.jsonl",
            false,
            &["start", "queued supplement", "hook supplement"][..],
        ),
        (
            "after-first-supplement.jsonl",
            true,
            &["hook supplement"][..],
        ),
    ] {
        std::fs::remove_file(&entered).unwrap();
        let path = root.join(file);
        let mut prefix = String::new();
        for line in saved.lines() {
            let record: pi_rs::Record = serde_json::from_str(line).unwrap();
            if !partial && matches!(record.event, Event::UserWithImages { .. }) {
                break;
            }
            prefix.push_str(line);
            prefix.push('\n');
            if partial
                && matches!(record.event, Event::CustomMessageDelivered { id, .. } if id == next_turn)
            {
                break;
            }
        }
        std::fs::write(&path, prefix).unwrap();
        assert!(
            pi_rs::Session::snapshot(&path)
                .unwrap()
                .pending_before_agent_start_run()
                .is_some()
        );
        let mut rpc = start(&path);
        rpc.send(json!({"type":"get_state","id":"startup"}));
        assert_eq!(rpc.response("startup")["success"], true);
        capture_abort(&mut rpc, expected);
    }
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
fn shutdown_during_run_hook(hook: &str, with_image: bool) {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let model = loopback_model_with_input(root, &["text", "image"]);
    let script = root.join("hook.py");
    let journal = root.join("session.jsonl");
    let migrating = hook.starts_with("migrate");
    let migration_shutdown = hook == "migrate_shutdown";
    if migration_shutdown {
        // Shutdown must wait for a real thinking change while migration holds the journal.
        let models_path = root.join("models.json");
        let mut models: Value =
            serde_json::from_slice(&std::fs::read(&models_path).unwrap()).unwrap();
        let fixture = &mut models["providers"]["fixture"]["models"][0];
        fixture["reasoning"] = json!(true);
        fixture["thinkingLevelMap"] = json!({"high":"high"});
        std::fs::write(models_path, models.to_string()).unwrap();
    }
    let precompact_failure = hook.starts_with("migrate_error_precompact");
    let precompact_abort = hook == "migrate_error_precompact";
    let extension_image = hook == "migrate_error_extension" || precompact_failure;
    if precompact_failure {
        use pi_rs::{Event, Session, Usage};

        std::fs::write(
            root.join("settings.json"),
            r#"{"compaction":{"enabled":true,"reserveTokens":256,"keepRecentTokens":1}}"#,
        )
        .unwrap();
        for text in ["earlier context", "recent context"] {
            let mut session = Session::open(&journal).unwrap();
            session
                .append_user_with_images(text.into(), Vec::new(), None)
                .unwrap();
            let user = session.records().last().unwrap();
            let response = pi_rs::Record {
                version: user.version,
                id: user.id + 1,
                parent: Some(user.id),
                timestamp: None,
                run_id: None,
                event: Event::Assistant {
                    content: "previous answer".into(),
                    invocations: Vec::new(),
                    request_id: None,
                    usage: Some(Usage {
                        input_tokens: 3950,
                        output_tokens: 5,
                    }),
                },
            };
            drop(session);
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&journal)
                .unwrap();
            serde_json::to_writer(&mut file, &response).unwrap();
            writeln!(file).unwrap();
        }
        Session::open_existing(&journal).unwrap();
    }
    let retained_text = migrating && !with_image;
    if retained_text {
        std::fs::write(root.join("send-supplement"), "").unwrap();
    }
    let edited_text = "redacted text prompt";
    let admitted_start = with_image && hook.starts_with("agent_start");
    std::fs::write(root.join("gate"), hook).unwrap();
    std::fs::write(
        &script,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
request = json.load(sys.stdin)
root = pathlib.Path(os.environ["PI_RS_HOME"])
gate = (root / "gate").read_text()

def wait_for_release(name):
    (root / (name + "-entered")).touch()
    deadline = time.monotonic() + 20
    while not (root / "release").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError(name + " hook was not released")
        time.sleep(0.01)

result = None
if request["type"] == "describe":
    image_command = gate == "migrate_error_extension" or gate.startswith("migrate_error_precompact")
    result = {"id":"gate","dependencies":[],"commands":["ask"] if image_command else [],
              "command_effects":image_command,"tools":[],
              "before_agent_start_hook":gate == "before_agent_start" or (root / "send-supplement").exists(),
              "lifecycle_hook":gate.startswith(("agent_start", "migrate")),
              "agent_before_settle_hook":gate in ("migrate_error_continue", "migrate_error_extension"),
              "message_lifecycle_hook":gate == "message_end" or gate.startswith(("agent_start", "migrate")),
              "input_hook":True}
elif request["type"] == "command_effects":
    if gate.startswith("migrate_error_precompact"):
        (root / "precompact-input").touch()
    result = {"actions":[{"type":"send_user_message","message":{"content":[
        {"type":"text","text":"gated prompt"},
        {"type":"image","mimeType":"image/png","data":request["arguments"]},
    ]}}]}
elif request["type"] == "input":
    if request["event"]["text"] == "hold shutdown grace":
        wait_for_release("steer")
        result = {"action":"handled"}
    elif (root / "send-supplement").exists() and request["event"]["text"] == "gated prompt":
        result = {"action":"transform","text":"transformed text prompt"}
    else:
        result = {"action":"continue"}
elif request["type"] == "before_agent_start":
    if (root / "send-supplement").exists():
        result = {"message":{"customType":"hook","content":"text supplement","display":True}}
    else:
        wait_for_release("prompt")
        result = {}
elif request["type"] == "lifecycle" and request["event"]["type"] == "agent_start":
    if gate.startswith("migrate"):
        (root / "agent-start-returning").touch()
    else:
        wait_for_release("prompt")
elif request["type"] == "migrate" and gate.startswith("migrate") and (
    (root / "agent-start-returning").exists() or (root / "precompact-input").exists()
):
    wait_for_release("prompt")
    if gate.startswith("migrate_error"):
        if (root / "continuation-requested").exists():
            (root / "migration-retried").touch()
        print(json.dumps({"version":1,"response":{"Err":"fixture migration failed"}}))
        sys.exit(0)
elif request["type"] == "agent_before_settle":
    assert request["event"]["outcome"] == "error"
    (root / "continuation-requested").touch()
    result = {"entries":[], "continue":True}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
elif request["type"] == "message_lifecycle":
    event = request["event"]
    if event["type"] == "message_end" and event["message"]["role"] == "user_with_images":
        if gate == "message_end":
            wait_for_release("prompt")
        else:
            result = dict(event["message"], content="redacted image prompt")
    elif event["type"] == "message_end" and event["message"]["role"] == "user" and gate.startswith("migrate"):
        assert (root / "release").exists()
        if (root / "send-supplement").exists():
            assert event["message"]["content"] == "transformed text prompt"
        result = dict(event["message"], content="redacted text prompt")
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let args = [
        "--offline",
        "--no-skills",
        "--provider",
        "fixture",
        "--model",
        "fixture-model",
        "--session",
        journal.to_str().unwrap(),
    ];
    let mut fixture_args = [&args[..], &["--extension", script.to_str().unwrap()]].concat();
    if migration_shutdown {
        fixture_args.extend(["--thinking", "off"]);
    }
    if precompact_failure {
        fixture_args.extend(["--context-window", "4096"]);
    }
    let mut rpc = Rpc::start_inner(root, false, &fixture_args);
    // Synthetic 1x1 RGB PNG.
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC";
    let image_text = if precompact_abort {
        "gated prompt"
    } else {
        "redacted image prompt"
    };
    let expected_image = json!([
        {"type":"text","text":image_text},
        {"type":"image","mimeType":"image/png","data":PNG}
    ]);
    let mut prompt = json!({"type":"prompt","id":"prompt","message":"gated prompt"});
    if extension_image {
        prompt["message"] = json!(format!("/ask {PNG}"));
    } else if with_image {
        prompt["images"] = json!([{"type":"image","mimeType":"image/png","data":PNG}]);
    }
    rpc.send(prompt);
    wait_for_callback_file(root, hook, "prompt-entered", Duration::from_secs(20));
    if migrating && !precompact_failure {
        let reply = rpc.response("prompt");
        let disposition = if extension_image {
            "handled"
        } else {
            "started"
        };
        assert_eq!(reply["success"], true, "{reply}");
        assert_eq!(reply["data"]["disposition"], disposition, "{reply}");
        loop {
            let event = rpc.next();
            match event["type"].as_str() {
                Some("agent_start") => break,
                Some("request" | "message_start" | "agent_settled") => {
                    panic!("unexpected event before agent_start: {event}")
                }
                _ => {}
            }
        }
    }

    if precompact_failure {
        if precompact_abort {
            rpc.send(json!({"type":"abort","id":"abort"}));
            rpc.send(json!({"type":"abort_retry","id":"barrier"}));
        } else {
            std::fs::write(root.join("release"), "").unwrap();
        }
        let mut order = Vec::new();
        loop {
            let event = rpc.next();
            let stage = match event["type"].as_str() {
                Some("request" | "compaction_start") => panic!("unexpected model work: {event}"),
                Some("response") if event["id"] == "prompt" => {
                    assert_eq!(event["success"], true, "{event}");
                    assert_eq!(event["data"]["disposition"], "handled", "{event}");
                    "handled"
                }
                Some("response") if event["id"] == "barrier" => {
                    assert_eq!(event["success"], true, "{event}");
                    assert_eq!(order, ["handled"], "{event}");
                    std::fs::write(root.join("release"), "").unwrap();
                    "barrier"
                }
                Some("error") if !precompact_abort => {
                    assert!(
                        event["message"]
                            .as_str()
                            .unwrap()
                            .contains("fixture migration failed"),
                        "{event}"
                    );
                    "migration_error"
                }
                Some(kind @ ("agent_start" | "turn_start")) => kind,
                Some(kind @ ("message_start" | "message_end")) => {
                    assert_eq!(event["message"]["role"], "user", "{event}");
                    assert_eq!(event["message"]["content"], expected_image, "{event}");
                    kind
                }
                Some("agent_end") => {
                    assert_eq!(event["success"], false, "{event}");
                    let messages = event["messages"].as_array().unwrap();
                    assert_eq!(messages.len(), 1, "{event}");
                    assert_eq!(messages[0]["content"], expected_image, "{event}");
                    "agent_end"
                }
                Some("agent_settled") => {
                    assert_eq!(event["aborted"], precompact_abort, "{event}");
                    if !precompact_abort {
                        order.push("agent_settled".to_owned());
                        break;
                    }
                    "agent_settled"
                }
                Some("response") if event["id"] == "abort" => {
                    assert_abort_response(&event, json!("abort"));
                    break;
                }
                _ => continue,
            };
            order.push(stage.to_owned());
        }
        assert_eq!(
            order,
            [
                "handled",
                if precompact_abort {
                    "barrier"
                } else {
                    "migration_error"
                },
                "agent_start",
                "turn_start",
                "message_start",
                "message_end",
                "agent_end",
                "agent_settled",
            ]
        );
        rpc.send(json!({"type":"get_messages","id":"history"}));
        let history = rpc.response("history");
        assert_eq!(history["success"], true, "{history}");
        let messages = history["data"]["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 5, "{history}");
        assert_eq!(messages[4]["role"], "user", "{history}");
        assert_eq!(messages[4]["content"], expected_image, "{history}");
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
    } else if admitted_start {
        let abort_run = hook == "agent_start";
        let mut order = Vec::new();
        loop {
            let event = rpc.next();
            let stage = match event["type"].as_str() {
                Some("request") => panic!("model called during interrupted startup: {event}"),
                Some("extension_error") if event["event"] == "agent_start" => {
                    panic!("startup hook failed before interruption: {event}");
                }
                Some("response") if event["id"] == "prompt" => {
                    assert_eq!(event["success"], true, "{event}");
                    assert_eq!(event["data"]["disposition"], "started", "{event}");
                    "started"
                }
                Some("agent_start") => {
                    assert_eq!(order, ["started"]);
                    // Keep the hook blocked so interruption must drop it.
                    if abort_run {
                        rpc.send(json!({"type":"abort","id":"abort"}));
                    }
                    rpc.send(json!({"type":"shutdown","id":"shutdown"}));
                    "agent_start"
                }
                Some(kind @ ("message_start" | "message_end")) => {
                    let message = &event["message"];
                    assert_eq!(message["role"], "user", "{event}");
                    assert_eq!(
                        message["content"][0]["text"], "redacted image prompt",
                        "{event}"
                    );
                    assert_eq!(message["content"][1]["type"], "image", "{event}");
                    assert_eq!(message["content"][1]["mimeType"], "image/png", "{event}");
                    kind
                }
                Some("agent_settled") => {
                    assert_eq!(event["aborted"], true, "{event}");
                    "agent_settled"
                }
                Some("response") if event["id"] == "abort" => {
                    assert_abort_response(&event, json!("abort"));
                    "abort"
                }
                Some("response") if event["id"] == "shutdown" => {
                    assert_eq!(event["success"], true, "{event}");
                    break;
                }
                _ => continue,
            };
            order.push(stage.to_owned());
        }
        let mut expected = vec![
            "started",
            "agent_start",
            "message_start",
            "message_end",
            "agent_settled",
        ];
        expected.extend(abort_run.then_some("abort"));
        assert_eq!(order, expected);
    } else if hook == "migrate_error_continue" || extension_image {
        std::fs::write(root.join("release"), "").unwrap();
        let mut image_events = Vec::new();
        loop {
            let event = rpc.next();
            assert_ne!(
                event["type"], "request",
                "model called after failed migration"
            );
            match event["type"].as_str() {
                Some("agent_settled") => break,
                Some("turn_start") if extension_image => image_events.push("turn_start"),
                Some("message_start") if extension_image => {
                    assert_eq!(event["message"]["role"], "user", "{event}");
                    assert_eq!(event["message"]["content"], expected_image, "{event}");
                    image_events.push("message_start");
                }
                Some("message_end") if extension_image => {
                    assert_eq!(event["message"]["role"], "user", "{event}");
                    assert_eq!(event["message"]["content"], expected_image, "{event}");
                    image_events.push("message_end");
                }
                Some("agent_end") if extension_image => {
                    assert_eq!(event["success"], false, "{event}");
                    let messages = event["messages"].as_array().unwrap();
                    assert_eq!(messages.len(), 1, "{event}");
                    assert_eq!(messages[0]["role"], "user", "{event}");
                    assert_eq!(messages[0]["content"], expected_image, "{event}");
                    image_events.push("agent_end");
                }
                _ => {}
            }
        }
        if extension_image {
            assert_eq!(
                image_events,
                ["turn_start", "message_start", "message_end", "agent_end"]
            );
        }
        assert!(root.join("continuation-requested").exists());
        assert!(root.join("migration-retried").exists());
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
    } else if retained_text {
        let interruption = if migration_shutdown {
            // Shutdown cancels the run while an accepted thinking change is
            // waiting for the journal owner to apply it.
            rpc.send(json!({"type":"set_thinking_level","id":"thinking","level":"high"}));
            "shutdown"
        } else {
            "abort"
        };
        rpc.send(json!({"type":interruption,"id":interruption}));
        // This reply comes from the control reader after cancellation.
        rpc.send(json!({"type":"abort_retry","id":"barrier"}));
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "agent_settled", "{event}");
            if event["type"] == "response" {
                assert_eq!(event["id"], "barrier", "{event}");
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        std::fs::write(root.join("release"), "").unwrap();

        let content = json!([{"type":"text","text":edited_text}]);
        let mut order = Vec::new();
        let mut ended_messages = Vec::new();
        let mut thinking_acknowledged = false;
        loop {
            let event = rpc.next();
            let stage = match event["type"].as_str() {
                Some("request") => panic!("model called after interrupted migration: {event}"),
                Some("turn_start") => "turn_start",
                Some(kind @ ("message_start" | "message_end")) => {
                    let message = &event["message"];
                    if order.len() <= 2 {
                        assert_eq!(message["role"], "user", "{event}");
                        assert_eq!(message["content"], content, "{event}");
                    } else {
                        assert_eq!(message["role"], "custom", "{event}");
                        assert_eq!(message["content"], "text supplement", "{event}");
                    }
                    if kind == "message_end" {
                        ended_messages.push(message.clone());
                    }
                    kind
                }
                Some("agent_end") => {
                    assert_eq!(event["success"], false, "{event}");
                    let messages = event["messages"].as_array().unwrap();
                    assert_eq!(messages.len(), 2, "{event}");
                    assert_eq!(messages[0]["content"], content, "{event}");
                    assert_eq!(messages[1]["content"], "text supplement", "{event}");
                    assert_eq!(messages, &ended_messages, "{event}");
                    "agent_end"
                }
                Some("agent_settled") => {
                    assert_eq!(event["aborted"], true, "{event}");
                    "agent_settled"
                }
                Some("response") if migration_shutdown && event["id"] == "thinking" => {
                    assert!(!thinking_acknowledged, "{event}");
                    assert_eq!(event["success"], true, "{event}");
                    thinking_acknowledged = true;
                    continue;
                }
                Some("response") if event["id"] == interruption => {
                    if interruption == "abort" {
                        assert_abort_response(&event, json!("abort"));
                    } else {
                        assert!(thinking_acknowledged, "{event}");
                        assert_eq!(event["success"], true, "{event}");
                    }
                    break;
                }
                _ => continue,
            };
            order.push(stage.to_owned());
        }
        assert_eq!(
            order,
            [
                "turn_start",
                "message_start",
                "message_end",
                "message_start",
                "message_end",
                "agent_end",
                "agent_settled"
            ]
        );
        if interruption == "abort" {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
            assert_eq!(rpc.response("shutdown")["success"], true);
        }
    } else if migrating {
        // Migration occupies the worker runtime. Send cancellation directly
        // and use the control reader as a barrier before releasing the hook.
        rpc.send(json!({"type":"abort","id":"abort"}));
        rpc.send(json!({"type":"abort_retry","id":"barrier"}));
        assert_eq!(rpc.response("barrier")["success"], true);
        std::fs::write(root.join("release"), "").unwrap();
        let mut order = Vec::new();
        loop {
            let event = rpc.next();
            match event["type"].as_str() {
                Some(kind @ ("turn_start" | "message_start" | "message_end" | "agent_end")) => {
                    order.push(kind.to_owned());
                }
                Some("agent_settled") => {
                    assert_eq!(event["aborted"], true, "{event}");
                    order.push("agent_settled".into());
                }
                Some("response") if event["id"] == "abort" => {
                    assert_abort_response(&event, json!("abort"));
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(
            order,
            [
                "turn_start",
                "message_start",
                "message_end",
                "agent_end",
                "agent_settled"
            ]
        );
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        assert_eq!(rpc.response("shutdown")["success"], true);
    } else {
        if hook == "before_agent_start" {
            rpc.send(json!({"type":"steer","id":"saved","message":"save startup steering"}));
            let saved = rpc.response("saved");
            assert_eq!(saved["data"]["disposition"], "queued", "{saved}");
        }
        // Keep a separate input response pending so shutdown stays in its grace
        // period while the worker processes the barrier and the gated callbacks.
        rpc.send(json!({"type":"steer","id":"steer","message":"hold shutdown grace"}));
        wait_for_callback_file(root, "steer", "steer-entered", Duration::from_secs(20));
        rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        rpc.send(json!({"type":"abort_retry","id":"barrier"}));
        let mut prompt_seen = false;
        let mut steer_seen = false;
        loop {
            let event = rpc.next();
            assert_ne!(event["type"], "agent_start", "{event}");
            if event["type"] != "response" {
                continue;
            }
            match event["id"].as_str() {
                Some("barrier") => {
                    assert_eq!(event["success"], true, "{event}");
                    std::fs::write(root.join("release"), "").unwrap();
                }
                Some("prompt") => {
                    assert!(!prompt_seen, "{event}");
                    assert_eq!(event["success"], false, "{event}");
                    assert!(
                        event["error"].as_str().unwrap().contains("cancel"),
                        "{event}"
                    );
                    prompt_seen = true;
                }
                Some("steer") => {
                    assert_eq!(event["data"]["disposition"], "handled", "{event}");
                    steer_seen = true;
                }
                Some("shutdown") => {
                    assert!(prompt_seen && steer_seen, "{event}");
                    assert_eq!(event["success"], true, "{event}");
                    break;
                }
                _ => panic!("unexpected response during shutdown: {event}"),
            }
        }
    }
    assert!(rpc.child.wait().unwrap().success());
    model.set_nonblocking(true).unwrap();
    assert_eq!(
        model.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    if precompact_failure {
        return;
    }
    model.set_nonblocking(false).unwrap();
    if hook == "before_agent_start" {
        let session = pi_rs::Session::snapshot(&journal).unwrap();
        let queued = session.queued_inputs();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].input.kind, pi_rs::InputKind::Steer);
        assert_eq!(queued[0].input.content, "save startup steering");
    }

    let (send_request, requests) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (socket, request) = read_loopback_request(&model);
        send_request.send(request).unwrap();
        write_loopback_response(
            socket,
            "200 OK",
            "text/event-stream",
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ),
        );
    });
    let mut resumed = Rpc::start_inner(root, false, &args);
    if retained_text || extension_image {
        resumed.send(json!({"type":"get_messages","id":"history"}));
        let history = resumed.response("history");
        assert_eq!(history["success"], true, "{history}");
        let messages = history["data"]["messages"].as_array().unwrap();
        assert_eq!(
            messages.len(),
            if retained_text { 2 } else { 1 },
            "{history}"
        );
        assert_eq!(messages[0]["role"], "user", "{history}");
        if retained_text {
            assert_eq!(messages[1]["role"], "custom", "{history}");
            assert_eq!(messages[1]["customType"], "hook", "{history}");
            assert_eq!(messages[1]["content"], "text supplement", "{history}");
        }
        let expected = if extension_image {
            expected_image
        } else {
            json!([{"type":"text","text":edited_text}])
        };
        assert_eq!(messages[0]["content"], expected, "{history}");
    }
    resumed.send(json!({"type":"prompt","id":"next","message":"next prompt"}));
    let started = resumed.response("next");
    assert_eq!(started["data"]["disposition"], "started", "{started}");
    let request = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    let messages = request["messages"].to_string();
    assert!(messages.contains("next prompt"), "{request}");
    assert!(!messages.contains("gated prompt"), "{request}");
    assert_eq!(
        messages.matches(edited_text).count(),
        usize::from(retained_text),
        "{request}"
    );
    if retained_text {
        assert_eq!(messages.matches("text supplement").count(), 1, "{request}");
        assert!(
            messages.find(edited_text).unwrap() < messages.find("text supplement").unwrap(),
            "{request}"
        );
    }
    let retained_image = (migrating && with_image) || admitted_start;
    assert_eq!(
        messages.matches("redacted image prompt").count(),
        usize::from(retained_image),
        "{request}"
    );
    assert_eq!(messages.contains("image_url"), retained_image, "{request}");
    if extension_image {
        assert_eq!(messages.matches(PNG).count(), 1, "{request}");
    }
    while resumed.next()["type"] != "agent_settled" {}
    resumed.send(json!({"type":"shutdown","id":"shutdown"}));
    assert_eq!(resumed.response("shutdown")["success"], true);
    assert!(resumed.child.wait().unwrap().success());
    server.join().unwrap();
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
    elif request["type"] == "before_tool":
        result = {"allow":True,"reason":None}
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
fn rpc_thinking_and_shutdown_during_mcp_discovery() {
    use std::net::TcpListener;

    // Initial direct discovery can hold the prompt. Once the catalog is
    // published, a stalled recheck must allow the model and built-in tools to run.
    for (resume, pipelined_shutdown, stalled_recheck) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let gate = if stalled_recheck { 2 } else { 1 };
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
        let completes = resume || stalled_recheck;
        // Keep the post-publication listing blocked through the tool turn.
        let read_content = "built-in read during MCP recheck";
        let probe = if stalled_recheck {
            std::fs::write(dir.path().join("fixture.txt"), read_content).unwrap();
            Some((
                "read",
                "read-during-recheck",
                json!({"path":"fixture.txt"}),
                read_content,
            ))
        } else if resume && cfg!(unix) {
            Some((
                "bash",
                "shell-after-discovery",
                json!({"command":r#"printf '%s/%s/%s' "$PI_PROVIDER" "$PI_MODEL" "$PI_REASONING_LEVEL""#}),
                "fixture/fixture-thinking/high",
            ))
        } else {
            None
        };
        let model_thread = completes.then(|| std::thread::spawn(move || {
            let (mut socket, input) = read_loopback_request(&model);
            assert_eq!(input["reasoning_effort"], if resume { "high" } else { "low" });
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
            if let Some((tool, id, arguments, expected_output)) = probe {
                let chunk = json!({"choices":[{"index":0,"delta":{"tool_calls":[{
                    "index":0,"id":id,"type":"function",
                    "function":{"name":tool,"arguments":arguments.to_string()}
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
                            && message["tool_call_id"] == id
                            && message["content"].to_string().contains(expected_output)
                    }),
                    "missing {tool} result containing {expected_output:?}: {next}"
                );
                socket = next_socket;
            }
            write_loopback_response(socket, "200 OK", "text/event-stream", concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"updated\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ));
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
                            blocked.send(()).unwrap();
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
        let extension =
            (!pipelined_shutdown && !stalled_recheck).then(|| mcp_selection_usage_hook(dir.path()));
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
        if stalled_recheck {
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
        waiting
            .recv_timeout(Duration::from_secs(20))
            .unwrap_or_else(|error| {
                panic!(
                    "MCP listing {gate}, stalled recheck {stalled_recheck} did not reach gate: {error}; {:?}",
                    rpc.events
                        .try_iter()
                        .filter(|e| e["type"] == "error")
                        .collect::<Vec<_>>()
                )
            });
        if extension.is_some() {
            // An unrelated write is already queued when the selection hook asks to record usage.
            rpc.send(json!({"type":"set_session_name","id":"rename","name":"wait for MCP"}));
        }
        if !stalled_recheck {
            rpc.send(json!({"type":"set_thinking_level","id":"thinking","level":"high"}));
        }
        if pipelined_shutdown {
            rpc.send(json!({"type":"shutdown","id":"shutdown"}));
        }
        let wait_limit = if stalled_recheck {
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
            if stalled_recheck && event["type"] == "tool_execution_end" {
                assert_eq!(event["toolCallId"], "read-during-recheck", "{event}");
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
                assert_ne!(event["id"], "prompt", "prompt left MCP discovery: {event}");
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
                assert!(thinking || stalled_recheck, "{event}");
                assert!(
                    answered,
                    "MCP listing {gate}, stalled recheck {stalled_recheck}, read completed {read_completed} settled without the model answer: {event}, last message {last_message}"
                );
                assert!(!stalled_recheck || read_completed, "read did not complete");
                assert_eq!(event["aborted"], false, "{event}");
                rpc.send(json!({"type":"shutdown","id":"shutdown"}));
            }
            if event["type"] == "response" && event["id"] == "shutdown" {
                assert!(thinking || stalled_recheck, "shutdown overtook selection");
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
            Some(if stalled_recheck { "low" } else { "high" })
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

#[cfg(target_os = "macos")]
fn rpc_child_pid(rpc: &Rpc) -> Option<i32> {
    let parent = rpc.child.id().try_into().unwrap();
    let mut child: libc::pid_t = 0;
    let buffer_size = std::mem::size_of_val(&child) as libc::c_int;
    // A one-PID buffer suffices. libproc returns zero on both error and no match.
    let count = unsafe {
        *libc::__error() = 0;
        libc::proc_listchildpids(parent, std::ptr::from_mut(&mut child).cast(), buffer_size)
    };
    match count {
        1 => Some(child),
        0 if std::io::Error::last_os_error().raw_os_error() == Some(0) => None,
        _ => panic!(
            "could not list RPC children: {}",
            std::io::Error::last_os_error()
        ),
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn rpc_child_pid(rpc: &Rpc) -> Option<i32> {
    let parent_pid = rpc.child.id();
    let children = Command::new("pgrep")
        .arg("-P")
        .arg(parent_pid.to_string())
        .output()
        .expect("run pgrep to find RPC child processes");
    if children.status.code() == Some(1) && children.stdout.is_empty() && children.stderr.is_empty()
    {
        return None;
    }
    assert!(
        children.status.success(),
        "pgrep -P {parent_pid} failed ({}): {}",
        children.status,
        String::from_utf8_lossy(&children.stderr)
    );
    let pid = std::str::from_utf8(&children.stdout)
        .unwrap()
        .lines()
        .next()
        .expect("pgrep reported a match without a PID")
        .parse()
        .unwrap();
    Some(pid)
}

#[cfg(unix)]
fn pause_rpc_worker(rpc: &Rpc) -> PausedWorker {
    let pid = rpc_child_pid(rpc).expect("RPC worker process");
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
const RPC_MODEL_LISTING_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(unix)]
fn gated_rpc_model_listing() -> (
    String,
    mpsc::Receiver<std::net::TcpStream>,
    std::thread::JoinHandle<()>,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (send_listing, listing_ready) = mpsc::channel();
    let server = std::thread::spawn(move || {
        loop {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(RPC_MODEL_LISTING_TIMEOUT))
                .unwrap();
            let mut reader = BufReader::new(socket);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut header = String::new();
            while reader.read_line(&mut header).unwrap() != 0 && header != "\r\n" {
                header.clear();
            }
            let socket = reader.into_inner();
            if request.starts_with("GET /v1/models ") {
                send_listing.send(socket).unwrap();
                break;
            }
            assert!(request.starts_with("GET /api/ps "), "{request}");
            write_loopback_response(socket, "404 Not Found", "text/plain", "");
        }
    });
    (endpoint, listing_ready, server)
}

#[cfg(unix)]
fn ordered_listing_test_reply(rpc: &Rpc, id: &str, deadline: Instant) -> Value {
    loop {
        let event = rpc
            .events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| panic!("waiting for {id}: {error}"));
        if event["type"] == "response" {
            assert_eq!(event["id"], id, "{event}");
            return event;
        }
    }
}

#[cfg(unix)]
fn assert_listing_test_shutdown(rpc: &mut Rpc, deadline: Instant) {
    loop {
        assert!(Instant::now() < deadline, "RPC did not exit within 5s");
        if let Some(status) = rpc.child.try_wait().unwrap() {
            assert!(status.success(), "{status}");
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[test]
fn rpc_shutdown_queued_behind_mode_write_cancels_switch_waiting_for_models() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let target = root.join("target.jsonl");
    pi_rs::Session::open(&target)
        .unwrap()
        .set_working_directory(root)
        .unwrap();
    let settings_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("settings.lock"))
        .unwrap();
    settings_lock.lock().unwrap();
    let (endpoint, listing_ready, server) = gated_rpc_model_listing();
    let mut rpc = Rpc::start_with_args(
        root,
        &[
            "--offline",
            "--no-extensions",
            "--provider",
            "ollama",
            "--model",
            "fixture-model",
            "--thinking",
            "off",
            "--endpoint",
            &endpoint,
        ],
    );
    rpc.send(json!({"type":"set_steering_mode","id":"mode","mode":"all"}));
    rpc.send(json!({"type":"get_state","id":"applied"}));
    let applied =
        ordered_listing_test_reply(&rpc, "applied", Instant::now() + RPC_MODEL_LISTING_TIMEOUT);
    assert_eq!(applied["data"]["steeringMode"], "all", "{applied}");

    rpc.send(json!({"type":"get_available_models","id":"list"}));
    let listing = listing_ready
        .recv_timeout(RPC_MODEL_LISTING_TIMEOUT)
        .unwrap();
    server.join().unwrap();

    let deadline = Instant::now() + RPC_MODEL_LISTING_TIMEOUT;
    rpc.send(json!({"type":"switch_session","id":"switch","sessionPath":target}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    rpc.send(json!({"type":"abort_bash","id":"barrier"}));
    assert_eq!(
        ordered_listing_test_reply(&rpc, "barrier", deadline)["success"],
        true
    );
    settings_lock.unlock().unwrap();

    assert_eq!(
        ordered_listing_test_reply(&rpc, "mode", deadline)["success"],
        true
    );
    let switched = ordered_listing_test_reply(&rpc, "switch", deadline);
    assert_eq!(switched["success"], true, "{switched}");
    assert_eq!(switched["data"]["cancelled"], true, "{switched}");
    assert_eq!(
        ordered_listing_test_reply(&rpc, "stop", deadline)["success"],
        true
    );
    assert_listing_test_shutdown(&mut rpc, deadline);
    // Keep the model request and stdin open until explicit shutdown exits.
    drop(listing);
}

#[cfg(unix)]
enum StartupListing {
    Pending,
    Completed,
    CompletedWhileQueryPausesInput,
}

#[cfg(unix)]
#[test]
fn rpc_shutdown_queued_at_startup_cancels_switch_waiting_for_models() {
    check_rpc_shutdown_queued_at_startup("switch_session", StartupListing::Pending);
}

#[cfg(unix)]
#[test]
fn rpc_shutdown_queued_at_startup_cancels_new_session_when_models_finish() {
    check_rpc_shutdown_queued_at_startup("new_session", StartupListing::Completed);
}

#[cfg(unix)]
#[test]
fn rpc_startup_shutdown_cancels_switch_after_listing_replies_during_get_commands() {
    check_rpc_shutdown_queued_at_startup(
        "switch_session",
        StartupListing::CompletedWhileQueryPausesInput,
    );
}

#[cfg(unix)]
fn check_rpc_shutdown_queued_at_startup(command: &str, listing_state: StartupListing) {
    let command_query = matches!(
        listing_state,
        StartupListing::CompletedWhileQueryPausesInput
    );
    let finish_listing = !matches!(listing_state, StartupListing::Pending);

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let source = root.join("source.jsonl");
    let target = root.join("target.jsonl");
    pi_rs::Session::open(&target)
        .unwrap()
        .set_working_directory(root)
        .unwrap();
    let extension = startup_gate_extension(root);
    std::fs::write(root.join("hold"), "export_usage").unwrap();

    let (endpoint, listing_ready, server) = gated_rpc_model_listing();

    let mut rpc = Rpc::start_inner(
        root,
        false,
        &[
            "--offline",
            "--session",
            source.to_str().unwrap(),
            "--provider",
            "ollama",
            "--model",
            "fixture-model",
            "--thinking",
            "off",
            "--endpoint",
            &endpoint,
            "--extension",
            extension.to_str().unwrap(),
        ],
    );
    wait_for_callback_file(root, "startup", "waiting", Duration::from_secs(20));
    rpc.send(json!({"type":"get_available_models","id":"list"}));
    let mut listing = listing_ready
        .recv_timeout(RPC_MODEL_LISTING_TIMEOUT)
        .unwrap();
    server.join().unwrap();

    let deadline = Instant::now() + RPC_MODEL_LISTING_TIMEOUT;
    if command_query {
        rpc.send(json!({"type":"get_commands","id":"commands"}));
    }
    rpc.send(json!({"type":"get_messages","id":"before"}));
    let mut transition = json!({"type":command,"id":"switch"});
    if command == "switch_session" {
        transition["sessionPath"] = json!(target);
    }
    rpc.send(transition);
    rpc.send(json!({"type":"get_entries","id":"between"}));
    rpc.send(json!({"type":"shutdown","id":"stop"}));
    let next_reply = |rpc: &Rpc, id| ordered_listing_test_reply(rpc, id, deadline);
    if command_query {
        // The resource hook blocks get_commands. Fill more than the stdin
        // pipe can hold so its reader has accepted shutdown before HTTP completes.
        // Leave the padding unterminated so it does not become another command.
        let mut input = rpc.input.take().unwrap();
        let (send, written) = mpsc::channel();
        std::thread::spawn(move || {
            let result = input.write_all(&vec![b' '; 256 * 1024]);
            let _ = send.send((input, result));
        });
        let (input, result) = written
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("RPC did not read the startup input");
        rpc.input = Some(input);
        result.unwrap();
    } else {
        rpc.send(json!({"type":"abort_bash","id":"shutdown-barrier"}));
        assert_eq!(next_reply(&rpc, "shutdown-barrier")["success"], true);
    }
    if finish_listing {
        let body = r#"{"data":[]}"#;
        listing
            .set_write_timeout(Some(deadline.saturating_duration_since(Instant::now())))
            .unwrap();
        write!(
            listing,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        listing.shutdown(std::net::Shutdown::Write).unwrap();
        if command_query {
            assert_eq!(next_reply(&rpc, "list")["success"], true);
        } else {
            // Let the listing finish while all three requests still await startup.
            let quiet_until = deadline.min(Instant::now() + Duration::from_millis(250));
            while let Ok(event) = rpc
                .events
                .recv_timeout(quiet_until.saturating_duration_since(Instant::now()))
            {
                assert_ne!(event["type"], "response", "{command}: {event}");
            }
        }
    }
    std::fs::write(root.join("release"), "").unwrap();

    if command_query {
        assert_eq!(next_reply(&rpc, "commands")["success"], true);
    }
    assert_eq!(next_reply(&rpc, "before")["success"], true);
    let switched = next_reply(&rpc, "switch");
    assert_eq!(switched["success"], true, "{switched}");
    assert_eq!(switched["data"]["cancelled"], true, "{switched}");
    let between = next_reply(&rpc, "between");
    assert_eq!(between["success"], false, "{between}");
    assert_eq!(
        between["error"], "session transition cancelled",
        "{between}"
    );
    assert_eq!(next_reply(&rpc, "stop")["success"], true);
    assert_listing_test_shutdown(&mut rpc, deadline);
    drop(listing);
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
            Some(("PI_RS_TEST_RPC_TRIGGER_SETTLED_GATE", dir.path())),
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
    // Match RpcPhase's operation, ID counter, model run and catalog-ready words.
    // The worker appends its command names after this fixed prefix.
    let phase_len = 4 * std::mem::size_of::<u64>();
    phase_file.set_len(phase_len as u64).unwrap();
    // The mapped prefix stays allocated while the worker appends to the file.
    let phase = unsafe {
        memmap2::MmapOptions::new()
            .len(phase_len)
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
    assert!(phase_file.metadata().unwrap().len() > phase_len as u64);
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
    // Keep capability discovery off the host's Ollama endpoint.
    std::fs::write(
        root.join("models.json"),
        json!({"providers":{"ollama":{
            "baseUrl":"http://127.0.0.1:1/v1",
            "models":[
                {"id":"alpha","reasoning":true,"thinkingLevelMap":{"low":"low","medium":"medium"}},
                {"id":"beta","reasoning":true,"thinkingLevelMap":{"low":"low","medium":"medium"}}
            ]
        }}})
        .to_string(),
    )
    .unwrap();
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
        "--provider",
        "ollama",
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
