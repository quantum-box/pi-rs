#![cfg(feature = "text-cli")]

use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

struct Rpc {
    child: Child,
    input: Option<ChildStdin>,
    frames: mpsc::Receiver<Value>,
}
impl Rpc {
    fn start(db: &std::path::Path, endpoint: &str, args: &[&str]) -> Self {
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
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, frames) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if let Ok(line) = line {
                    if let Ok(value) = serde_json::from_str(&line) {
                        if tx.send(value).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        Self {
            child,
            input: Some(input),
            frames,
        }
    }
    fn send(&mut self, value: Value) {
        writeln!(self.input.as_mut().unwrap(), "{value}").unwrap();
    }
    fn until(&self, predicate: impl Fn(&Value) -> bool) -> Value {
        loop {
            let frame = self
                .frames
                .recv_timeout(Duration::from_secs(20))
                .expect("RPC frame timed out");
            if predicate(&frame) {
                return frame;
            }
        }
    }
    fn stop(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
    fn finish_after_eof(&mut self) {
        drop(self.input.take());
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "companion failed after EOF: {status}");
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "companion stayed alive after cancelled wait"
            );
            thread::sleep(Duration::from_millis(10));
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
fn rpc_compaction_recovers_killed_request_and_retries() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        for index in 0..14 {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            if matches!(index, 2 | 12) {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
                continue;
            }
            if matches!(index, 3 | 4 | 10 | 11) {
                let body = r#"{"error":{"code":"rate_limit_exceeded"}}"#;
                write!(socket, "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                continue;
            }
            let answer = if index == 5 {
                "compacted summary"
            } else {
                "answer"
            };
            let delta =
                json!({"type":"response.output_text.delta","output_index":0,"delta":answer});
            let end = json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":answer}]}],"usage":{"input_tokens":1,"output_tokens":1}}});
            let body = format!("data: {delta}\n\ndata: {end}\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("test.sqlite");
    let mut rpc = Rpc::start(&db, &endpoint, &["--model", "fixture"]);
    rpc.send(json!({"type":"get_state","id":"initial"}));
    let state = rpc.until(|v| v["id"] == "initial");
    assert_eq!(state["data"]["durableCompaction"]["version"], 1);
    assert_eq!(state["data"]["durableCompaction"]["cancelWaiting"], true);
    assert_eq!(
        state["data"]["durableCompaction"]["operationId"],
        Value::Null
    );
    let id = state["data"]["sessionId"].as_str().unwrap().to_owned();
    rpc.stop();
    // An owned root and child task must remain byte-for-byte unchanged by a
    // manual compaction cancellation; no task driver is attached in this fixture.
    let task_cut = {
        use pi_rs_durable::{
            task::{Checkpoint, Task, TaskOwner},
            task_store::{Save, TaskStore},
        };
        let store = durable_store::Store::open(&db).unwrap();
        let tasks = TaskStore::new(&store);
        let root_id = uuid::Uuid::new_v4();
        let root = Task::new(
            root_id,
            TaskOwner::Conversation(id.parse().unwrap()),
            Checkpoint {
                phase: "held".into(),
                data: json!({}),
            },
            3,
        )
        .unwrap();
        tasks.save(&[Save::Create(&root)]).unwrap();
        let child = Task::new(
            uuid::Uuid::new_v4(),
            TaskOwner::Task(root_id),
            Checkpoint {
                phase: "held-child".into(),
                data: json!({}),
            },
            3,
        )
        .unwrap();
        tasks.save(&[Save::Create(&child)]).unwrap();
        let saved = store.list(b"durable/task/").unwrap();
        assert_eq!(
            saved.len(),
            2,
            "owned task fixture must contain root and child"
        );
        saved
    };
    let mut rpc = Rpc::start(&db, &endpoint, &["--conversation", &id]);
    for prompt in ["first", "second"] {
        rpc.send(json!({"type":"prompt","message":prompt}));
        rpc.until(|v| v["type"] == "agent_end");
    }
    rpc.send(json!({"type":"durable_compact_with_retry","id":"compact"}));
    let ack = rpc.until(|v| v["id"] == "compact");
    assert_eq!(ack["success"], true, "{ack}");
    let operation = ack["data"]["operationId"]
        .as_str()
        .expect("operation admitted")
        .to_owned();
    started_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    rpc.send(
        json!({"type":"durable_cancel_compaction","id":"running-cancel","operationId":operation}),
    );
    let running = rpc.until(|v| v["id"] == "running-cancel");
    assert_eq!(running["success"], false, "{running}");
    rpc.send(json!({"type":"follow_up","id":"queued","message":"queued during compaction"}));
    let queued = rpc.until(|v| v["id"] == "queued");
    assert_eq!(queued["success"], true, "{queued}");
    assert_eq!(queued["data"]["disposition"], "queued");
    rpc.stop();
    release_tx.send(()).unwrap();
    let key = format!("runtime/conversation/{id}");
    let cut = || {
        let store = durable_store::Store::open(&db).unwrap();
        (
            store.get(key.as_bytes()).unwrap().unwrap(),
            store.commit_sequence().unwrap(),
        )
    };
    let before_wrong_route = cut();
    let rejected = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
        .env("OPENAI_API_KEY", "fixture-key")
        .args([
            "--db",
            db.to_str().unwrap(),
            "--endpoint",
            "http://127.0.0.1:1/v1/responses",
            "--rpc",
            "--conversation",
            &id,
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!rejected.status.success(), "wrong route was accepted");
    assert_eq!(
        cut(),
        before_wrong_route,
        "wrong route changed the pending conversation"
    );
    let mut reopened = Rpc::start(&db, &endpoint, &["--conversation", &id]);
    reopened.send(json!({"type":"get_state","id":"reopened"}));
    let state = reopened.until(|v| v["id"] == "reopened");
    assert_eq!(state["data"]["isCompacting"], true, "{state}");
    assert_eq!(state["data"]["durableCompaction"]["operationId"], operation);
    // Observe the real 429 accounting and persisted RetryWait, then kill while
    // it is active. A missed window is a failure, never a silent skip.
    let observe_deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut visible_retry = None;
    let mut saved_retry = None;
    let expected_wait = |window: &Value| {
        window["at"]
            .as_u64()
            .zip(window["from"].as_u64())
            .is_some_and(|(at, from)| at.saturating_sub(from) >= 4_000)
    };
    let retry = loop {
        assert!(
            std::time::Instant::now() < observe_deadline,
            "retry window did not appear"
        );
        reopened.send(json!({"type":"get_state","id":"retry-window"}));
        let frame = reopened
            .frames
            .recv_timeout(Duration::from_secs(20))
            .unwrap();
        assert_ne!(
            frame["type"], "durable_compaction_end",
            "missed the real retry window"
        );
        if frame["type"] == "durable_compaction_retry" && expected_wait(&frame["window"]) {
            assert_eq!(frame["operationId"], operation);
            visible_retry = Some(frame["window"].clone());
        }
        let window = &frame["data"]["durableCompactionRetry"];
        if frame["id"] == "retry-window" && expected_wait(window) {
            saved_retry = Some(window.clone());
        }
        if let (Some(visible), Some(saved)) = (&visible_retry, &saved_retry) {
            assert_eq!(visible, saved);
            break saved.clone();
        }
        thread::sleep(Duration::from_millis(10));
    };
    reopened.send(json!({"type":"durable_cancel_compaction","id":"stale-cancel","operationId":uuid::Uuid::new_v4()}));
    let stale = reopened.until(|v| v["id"] == "stale-cancel");
    assert_eq!(stale["success"], true, "{stale}");
    assert_eq!(stale["data"]["cancelled"], false, "{stale}");
    reopened.stop();
    {
        let store = durable_store::Store::open(&db).unwrap();
        let entry = store.get(key.as_bytes()).unwrap().unwrap();
        let value: Value = serde_json::from_slice(&entry.value).unwrap();
        let wait = &value["phase"]["CompactionRetryWait"]["retry"];
        assert_eq!(wait["started_at_ms"], retry["from"], "{value}");
        assert_eq!(wait["deadline_ms"], retry["at"], "{value}");
    }
    let mut reopened = Rpc::start(&db, &endpoint, &["--conversation", &id]);
    let end = reopened.until(|v| {
        assert_ne!(
            v["type"], "agent_start",
            "queued generation ran before compaction completion"
        );
        v["type"] == "durable_compaction_end"
    });
    assert_eq!(end["operationId"], operation);
    assert_eq!(end["status"], "Applied", "{end}");
    assert_eq!(end["error"], Value::Null, "{end}");
    reopened.send(json!({"type":"get_state","id":"queue-check"}));
    let queue = reopened.until(|v| v["id"] == "queue-check");
    assert_eq!(queue["success"], true, "{queue}");
    assert_eq!(queue["data"]["pendingMessageCount"], 1, "{queue}");
    reopened
        .send(json!({"type":"prompt","id":"release-queue","message":"release staged follow-up"}));
    let mut queued_visible = false;
    let mut release_frames = Vec::new();
    loop {
        let frame = reopened
            .frames
            .recv_timeout(Duration::from_secs(20))
            .unwrap();
        if frame["type"] == "message_end"
            && frame["message"]["role"] == "user"
            && frame["message"]
                .to_string()
                .contains("queued during compaction")
        {
            queued_visible = true;
        }
        let ended = frame["type"] == "agent_end";
        release_frames.push(frame);
        if ended && queued_visible {
            break;
        }
    }
    assert!(
        queued_visible,
        "staged input was not delivered after compaction: {release_frames:?}"
    );
    reopened.send(json!({"type":"get_messages","id":"messages"}));
    let messages = reopened.until(|v| v["id"] == "messages");
    assert!(
        messages.to_string().contains("compacted summary"),
        "{messages}"
    );
    for prompt in ["third", "fourth"] {
        reopened.send(json!({"type":"prompt","message":prompt}));
        reopened.until(|v| v["type"] == "agent_end");
    }
    reopened.send(json!({"type":"durable_compact_with_retry","id":"abortable"}));
    let ack = reopened.until(|v| v["id"] == "abortable");
    let abortable = ack["data"]["operationId"]
        .as_str()
        .expect("second operation admitted")
        .to_owned();
    reopened.send(json!({"type":"follow_up","id":"kept-on-abort","message":"must survive abort"}));
    let staged = reopened.until(|v| v["id"] == "kept-on-abort");
    assert_eq!(staged["success"], true, "{staged}");
    // Observe a second real, accounted 429 wait, then reopen it before
    // cancelling. The four-second window makes a missed boundary a failure.
    let observe_deadline = std::time::Instant::now() + Duration::from_secs(20);
    let observed = loop {
        assert!(
            std::time::Instant::now() < observe_deadline,
            "second retry window did not appear"
        );
        reopened.send(json!({"type":"get_state","id":"second-window"}));
        let frame = reopened
            .frames
            .recv_timeout(Duration::from_secs(20))
            .unwrap();
        assert_ne!(
            frame["type"], "durable_compaction_end",
            "missed second retry window"
        );
        let window = &frame["data"]["durableCompactionRetry"];
        if frame["id"] == "second-window"
            && window["at"]
                .as_u64()
                .zip(window["from"].as_u64())
                .is_some_and(|(at, from)| at.saturating_sub(from) >= 4_000)
        {
            break window.clone();
        }
        thread::sleep(Duration::from_millis(10));
    };
    reopened.stop();
    let mut waiting = Rpc::start(&db, &endpoint, &["--conversation", &id]);
    waiting.send(json!({"type":"get_state","id":"waiting"}));
    let state = waiting.until(|v| v["id"] == "waiting");
    assert_eq!(state["data"]["isCompacting"], true, "{state}");
    assert_eq!(state["data"]["durableCompactionRetry"], observed, "{state}");
    waiting.send(json!({"type":"durable_cancel_compaction","id":"abort","operationId":abortable}));
    let abort = waiting.until(|v| v["id"] == "abort");
    assert_eq!(abort["success"], true, "{abort}");
    assert_eq!(abort["data"]["cancelled"], true, "{abort}");
    let end = waiting.until(|v| v["type"] == "durable_compaction_end");
    assert_eq!(end["operationId"], abortable);
    assert_eq!(end["status"], "Aborted", "{end}");
    waiting.stop();
    let mut waiting = Rpc::start(&db, &endpoint, &["--conversation", &id]);
    waiting.send(json!({"type":"get_state","id":"after-cancel-reopen"}));
    let after = waiting.until(|v| v["id"] == "after-cancel-reopen");
    assert_eq!(after["data"]["isCompacting"], false, "{after}");
    assert_eq!(after["data"]["pendingMessageCount"], 1, "{after}");
    waiting.send(
        json!({"type":"durable_cancel_compaction","id":"repeat-cancel","operationId":abortable}),
    );
    let repeat = waiting.until(|v| v["id"] == "repeat-cancel");
    assert_eq!(repeat["data"]["cancelled"], false, "{repeat}");
    waiting.send(json!({"type":"clear_queue","id":"retained-after-abort"}));
    let queue = waiting.until(|v| v["id"] == "retained-after-abort");
    assert!(queue.to_string().contains("must survive abort"), "{queue}");
    waiting.send(json!({"type":"durable_compact_with_retry","id":"later-compaction"}));
    let later = waiting.until(|v| v["id"] == "later-compaction");
    let later_id = later["data"]["operationId"]
        .as_str()
        .expect("later compaction admitted")
        .to_owned();
    assert_ne!(later_id, abortable);
    started_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    waiting.send(
        json!({"type":"durable_cancel_compaction","id":"late-escape","operationId":abortable}),
    );
    let stale = waiting.until(|v| v["id"] == "late-escape");
    assert_eq!(stale["success"], true, "{stale}");
    assert_eq!(stale["data"]["cancelled"], false, "{stale}");
    waiting.send(json!({"type":"get_state","id":"later-state"}));
    let later = waiting.until(|v| v["id"] == "later-state");
    assert_eq!(
        later["data"]["durableCompaction"]["operationId"], later_id,
        "{later}"
    );
    waiting.stop();
    release_tx.send(()).unwrap();
    // A synthetic far-future wait makes prompt shutdown after cancellation
    // deterministic; the earlier cancellation above used a real 429 wait.
    {
        use durable_store::{Check, Expected, Mutation, Store};
        let store = Store::open(&db).unwrap();
        let entry = store.get(key.as_bytes()).unwrap().unwrap();
        let mut value: Value = serde_json::from_slice(&entry.value).unwrap();
        let running = &value["phase"]["CompactionRunning"];
        assert!(running.is_object(), "{value}");
        let preparation = running["preparation"].clone();
        let restarts = running["restarts"].clone();
        value["phase"] = json!({"CompactionRetryWait": {"preparation":preparation,"restarts":restarts,
            "retry":{"retries_scheduled":1,"started_at_ms":4102444798000_u64,"deadline_ms":4102444800000_u64}}});
        store
            .commit(
                &[Check {
                    key: key.as_bytes().to_vec(),
                    expected: Expected::Version(entry.version),
                }],
                &[Mutation::Put {
                    key: key.as_bytes().to_vec(),
                    value: serde_json::to_vec(&value).unwrap(),
                }],
            )
            .unwrap();
    }
    let mut final_wait = Rpc::start(&db, &endpoint, &["--conversation", &id]);
    final_wait.send(json!({"type":"get_state","id":"fixed-wait"}));
    let fixed = final_wait.until(|v| v["id"] == "fixed-wait");
    assert_eq!(fixed["data"]["isCompacting"], true, "{fixed}");
    assert_eq!(
        fixed["data"]["durableCompactionRetry"],
        json!({"from":4102444798000_u64,"at":4102444800000_u64}),
        "{fixed}"
    );
    final_wait.send(
        json!({"type":"durable_cancel_compaction","id":"final-cancel","operationId":later_id}),
    );
    let cancelled = final_wait.until(|v| v["id"] == "final-cancel");
    assert_eq!(cancelled["data"]["cancelled"], true, "{cancelled}");
    let end = final_wait.until(|v| v["type"] == "durable_compaction_end");
    assert_eq!(end["operationId"], later_id);
    assert_eq!(end["status"], "Aborted");
    final_wait
        .send(json!({"type":"prompt","id":"after-cancel","message":"continue after cancellation"}));
    let response = final_wait.until(|v| v["id"] == "after-cancel");
    assert_eq!(response["success"], true, "{response}");
    let end = final_wait.until(|v| v["type"] == "agent_end");
    assert_eq!(end["success"], true, "{end}");
    final_wait.finish_after_eof();
    let store = durable_store::Store::open(&db).unwrap();
    assert_eq!(
        store.list(b"durable/task/").unwrap(),
        task_cut,
        "owned task or child changed"
    );
    server.join().unwrap();
}
