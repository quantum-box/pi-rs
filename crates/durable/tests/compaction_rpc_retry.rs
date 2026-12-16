#![cfg(feature = "text-cli")]

use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

#[path = "support/compaction_rpc.rs"]
mod compaction_rpc;
use compaction_rpc::Rpc;

fn read_request(socket: &mut std::net::TcpStream) -> Value {
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reader = BufReader::new(socket);
    let mut length = 0;
    loop {
        let mut line = String::new();
        assert_ne!(
            reader.read_line(&mut line).unwrap(),
            0,
            "incomplete HTTP request headers"
        );
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn send_answer(socket: &mut std::net::TcpStream, answer: &str) {
    let delta = json!({"type":"response.output_text.delta","output_index":0,"delta":answer});
    let end = json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":answer}]}],"usage":{"input_tokens":1,"output_tokens":1}}});
    let body = format!("data: {delta}\n\ndata: {end}\n\n");
    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
}

#[cfg(feature = "experimental-compaction-deferred")]
#[test]
fn deferred_opt_in_recovers_running_text_cli_before_selecting_adapter() {
    recover_running_text_cli("127.0.0.1", true);
}

#[cfg(feature = "experimental-compaction-deferred")]
#[test]
fn deferred_opt_in_recovers_text_only_route_without_advertising_an_adapter() {
    recover_running_text_cli("localhost", false);
}

#[cfg(feature = "experimental-compaction-deferred")]
fn recover_running_text_cli(host: &str, adapter_available: bool) {
    fn saved_adapter(db: &std::path::Path, id: &str) -> Value {
        let store = durable_store::Store::open(db).unwrap();
        let key = format!("runtime/conversation/{id}");
        let entry = store.get(key.as_bytes()).unwrap().unwrap();
        let state: Value = serde_json::from_slice(&entry.value).unwrap();
        state["provider_adapter"].clone()
    }

    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let endpoint = format!(
        "http://{host}:{}/v1/responses",
        listener.local_addr().unwrap().port()
    );
    let (started_tx, started_rx) = mpsc::channel();
    let (reply_tx, reply_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut original, _) = listener.accept().unwrap();
        let original_request = read_request(&mut original);
        started_tx.send(()).unwrap();
        reply_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        drop(original);

        let (mut recovered, _) = listener.accept().unwrap();
        let request = read_request(&mut recovered);
        assert_eq!(request["model"], "fixture");
        assert_eq!(request["input"], original_request["input"]);
        send_answer(&mut recovered, "recovered answer");
        if !adapter_available {
            let (mut recent, _) = listener.accept().unwrap();
            let request = read_request(&mut recent);
            assert_eq!(request["model"], "fixture");
            assert!(
                request["input"]
                    .to_string()
                    .contains("second turn before compaction")
            );
            send_answer(&mut recent, "recent answer");

            let (mut compact, _) = listener.accept().unwrap();
            let request = read_request(&mut compact);
            assert_eq!(request["model"], "fixture");
            let input = request["input"].to_string();
            assert!(input.contains("resume this prompt"), "{request}");
            assert!(input.contains("recovered answer"), "{request}");
            send_answer(&mut compact, "summary after recovery");

            let (mut next, _) = listener.accept().unwrap();
            let request = read_request(&mut next);
            assert_eq!(request["model"], "fixture");
            assert!(
                request["input"]
                    .to_string()
                    .contains("ordinary text after restart")
            );
            send_answer(&mut next, "next answer");
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("deferred-reopen.sqlite");
    let mut original = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--db")
        .arg(&db)
        .args([
            "--endpoint",
            &endpoint,
            "--model",
            "fixture",
            "--json",
            "resume this prompt",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let mut line = String::new();
    BufReader::new(original.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let conversation: Value = serde_json::from_str(&line).unwrap();
    let id = conversation["id"].as_str().unwrap();
    original.kill().unwrap();
    assert!(!original.wait().unwrap().success());
    assert!(saved_adapter(&db, id).is_null());

    let mut rpc = Rpc::start(
        &db,
        &endpoint,
        &["--conversation", id, "--resume-deferred-compaction-inputs"],
    );
    rpc.send(json!({"type":"get_state", "id":"recovering"}));
    let state = rpc.until(|frame| frame["id"] == "recovering");
    assert_eq!(state["data"]["isStreaming"], true);
    assert!(
        state["data"]
            .get("durableDeferredCompactionInputs")
            .is_none()
    );
    assert!(saved_adapter(&db, id).is_null());

    rpc.send(json!({"type":"durable_compact_with_retry", "id":"blocked"}));
    let blocked = rpc.until(|frame| frame["id"] == "blocked");
    assert_eq!(blocked["success"], false);
    assert_eq!(
        blocked["error"],
        if adapter_available {
            "invalid operation: deferred compaction inputs are unavailable until the current run settles"
        } else {
            "invalid operation: foreground provider route unavailable"
        }
    );
    reply_tx.send(()).unwrap();

    let finished = rpc.until(|frame| frame["type"] == "agent_end");
    assert_eq!(finished["success"], true);
    rpc.send(json!({"type":"get_state", "id":"ready"}));
    let state = rpc.until(|frame| frame["id"] == "ready");
    assert_eq!(state["data"]["isStreaming"], false);
    if adapter_available {
        assert_eq!(
            state["data"]["durableDeferredCompactionInputs"]["version"],
            1
        );
        assert!(saved_adapter(&db, id).is_string());
    } else {
        assert!(
            state["data"]
                .get("durableDeferredCompactionInputs")
                .is_none()
        );
        assert!(saved_adapter(&db, id).is_null());
        rpc.send(json!({"type":"durable_get_deferred_compaction_status","id":"unavailable"}));
        let reply = rpc.until(|frame| frame["id"] == "unavailable");
        assert_eq!(reply["success"], false);
        assert_eq!(reply["error"], "foreground provider route unavailable");
        assert_eq!(state["data"]["durableCompaction"]["version"], 1);

        rpc.send(json!({"type":"prompt","message":"second turn before compaction"}));
        let end = rpc.until(|frame| frame["type"] == "agent_end");
        assert_eq!(end["success"], true, "{end}");
        rpc.send(json!({"type":"durable_compact_with_retry","id":"compact-after-recovery"}));
        let ack = rpc.until(|frame| frame["id"] == "compact-after-recovery");
        assert_eq!(ack["success"], true, "{ack}");
        let operation = ack["data"]["operationId"].as_str().unwrap();
        assert!(ack["data"].get("deferredInputAdmission").is_none(), "{ack}");

        let end = rpc.until(|frame| frame["type"] == "durable_compaction_end");
        assert_eq!(end["operationId"], operation, "{end}");
        assert_eq!(end["status"], "Applied", "{end}");
        assert_eq!(end["error"], Value::Null, "{end}");
        assert!(end.get("deferredInputs").is_none(), "{end}");
    }
    rpc.finish_after_eof();

    if !adapter_available {
        let mut reopened = Rpc::start(
            &db,
            &endpoint,
            &["--conversation", id, "--resume-deferred-compaction-inputs"],
        );
        reopened.send(json!({"type":"get_state", "id":"reopened"}));
        let state = reopened.until(|frame| frame["id"] == "reopened");
        assert_eq!(state["data"]["isStreaming"], false);
        assert!(
            state["data"]
                .get("durableDeferredCompactionInputs")
                .is_none()
        );
        reopened.send(json!({"type":"prompt","message":"ordinary text after restart"}));
        let done = reopened.until(|frame| frame["type"] == "agent_end");
        assert_eq!(done["success"], true);
        reopened.finish_after_eof();
        assert!(saved_adapter(&db, id).is_null());
    }
    server.join().unwrap();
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
            let _ = read_request(&mut socket);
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
            send_answer(&mut socket, answer);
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
        assert_eq!(retry["attempt"], wait["retries_scheduled"]);
        assert_eq!(retry["attempt"], 2);
        assert_eq!(retry["maxAttempts"], 3);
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
        json!({"from":4102444798000_u64,"at":4102444800000_u64,"attempt":1,"maxAttempts":3}),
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

#[cfg(feature = "experimental-compaction-deferred")]
#[test]
fn opted_in_rpc_compaction_resumes_the_deferred_image_and_preserves_older_input() {
    use base64::Engine;
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgba8(1, 1)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let image = base64::engine::general_purpose::STANDARD.encode(png.into_inner());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let expected_image_url = format!("data:image/png;base64,{image}");
    let server = thread::spawn(move || {
        for index in 0..4 {
            let (mut socket, _) = listener.accept().unwrap();
            let request = read_request(&mut socket);
            if index == 2 {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
            }
            let input = request["input"].to_string();
            assert!(!input.contains("unrelated held"), "{request}");
            if index == 3 {
                assert!(input.contains("scope image"), "{request}");
                assert!(input.contains(&expected_image_url), "{request}");
            } else {
                assert!(!input.contains(&expected_image_url), "{request}");
            }
            send_answer(&mut socket, if index == 2 { "summary" } else { "answer" });
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("test.sqlite");
    let mut control = Rpc::start(&db, &endpoint, &["--model", "gpt-4.1"]);
    control.send(json!({"type":"get_state","id":"control"}));
    let control_state = control.until(|frame| frame["id"] == "control");
    let id = control_state["data"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        control_state["data"]
            .get("durableDeferredCompactionInputs")
            .is_none()
    );
    control.send(json!({"type":"durable_defer_compaction_input","id":"unapproved"}));
    let unapproved = control.until(|frame| frame["id"] == "unapproved");
    assert_eq!(unapproved["success"], false);
    assert!(
        unapproved["error"]
            .as_str()
            .unwrap()
            .contains("explicit RPC opt-in")
    );
    control.send(
        json!({"type":"durable_list_detached_compaction_batches","id":"unapproved-list","limit":1}),
    );
    assert_eq!(
        control.until(|frame| frame["id"] == "unapproved-list")["success"],
        false
    );
    control.send(json!({"type":"durable_get_detached_compaction_input","id":"unapproved-read","operationId":uuid::Uuid::new_v4(),"submissionId":uuid::Uuid::new_v4()}));
    assert_eq!(
        control.until(|frame| frame["id"] == "unapproved-read")["success"],
        false
    );
    control.send(json!({"type":"durable_get_deferred_compaction_status","id":"unapproved-status"}));
    assert_eq!(
        control.until(|frame| frame["id"] == "unapproved-status")["success"],
        false
    );
    control.stop();

    let mut rpc = Rpc::start(
        &db,
        &endpoint,
        &["--conversation", &id, "--resume-deferred-compaction-inputs"],
    );
    rpc.send(json!({"type":"get_state","id":"capabilities"}));
    let state = rpc.until(|frame| frame["id"] == "capabilities");
    assert_eq!(
        state["data"]["durableDeferredCompactionInputs"]["version"],
        1
    );
    assert_eq!(
        state["data"]["durableDeferredCompactionInputs"]["statusQuery"],
        true
    );
    assert_eq!(
        state["data"]["durableDeferredCompactionInputs"]["detachedRecovery"],
        true
    );
    for prompt in ["old turn", "new turn"] {
        rpc.send(json!({"type":"prompt","message":prompt}));
        let end = rpc.until(|frame| frame["type"] == "agent_end");
        assert_eq!(end["success"], true, "{end}");
    }
    rpc.send(json!({"type":"follow_up","id":"held","message":"unrelated held"}));
    assert_eq!(rpc.until(|frame| frame["id"] == "held")["success"], true);
    rpc.send(json!({"type":"durable_compact_with_retry","id":"compaction"}));
    let ack = rpc.until(|frame| frame["id"] == "compaction");
    let operation = ack["data"]["operationId"].as_str().unwrap().to_owned();
    started_rx.recv_timeout(Duration::from_secs(20)).unwrap();

    // This request fits the wire limit and exceeds the durable text receipt limit.
    let oversized = uuid::Uuid::new_v4();
    rpc.send(json!({
        "type":"durable_defer_compaction_input", "id":"oversized",
        "operationId":operation, "submissionId":oversized,
        "message":"a".repeat(5 * 1024 * 1024 / 2),
    }));
    let rejection = rpc.until(|frame| frame["id"] == "oversized");
    assert_eq!(rejection["success"], false);
    assert_eq!(
        rejection["error"],
        "invalid operation: invalid deferred compaction input"
    );
    assert_eq!(
        rejection["data"],
        json!({"disposition":"rejected","operationId":operation,"submissionId":oversized})
    );

    let submission = uuid::Uuid::new_v4();
    let mut request = json!({
        "type":"durable_defer_compaction_input", "id":"image",
        "operationId":operation,"submissionId":submission,"message":"scope image",
        "images":[{"type":"image","mimeType":"image/png","data":image}]
    });
    let mut stale = request.clone();
    stale["id"] = json!("stale");
    stale["operationId"] = json!(uuid::Uuid::new_v4());
    rpc.send(stale);
    assert_eq!(rpc.until(|frame| frame["id"] == "stale")["success"], false);
    for token in ["image", "replay"] {
        request["id"] = json!(token);
        rpc.send(request.clone());
        let staged = rpc.until(|frame| frame["id"] == token);
        assert_eq!(staged["success"], true, "{staged}");
        assert_eq!(staged["data"]["disposition"], "deferred");
        assert_eq!(staged["data"]["submissionId"], json!(submission));
    }
    rpc.send(json!({"type":"durable_get_pending_inputs","id":"pending-image-preview"}));
    let preview = rpc.until(|frame| frame["id"] == "pending-image-preview");
    assert_eq!(preview["success"], true, "{preview}");
    assert_eq!(
        preview["data"]["inputs"],
        json!([
            {"inputMode":"followUp","text":"unrelated held","imageCount":0},
            {"inputMode":"followUp","text":"scope image","imageCount":1},
        ]),
    );
    assert_eq!(preview["data"]["total"], 2);
    rpc.send(
        json!({"type":"durable_get_deferred_compaction_status","id":"unknown-status",
        "operationId":uuid::Uuid::new_v4()}),
    );
    assert_eq!(
        rpc.until(|frame| frame["id"] == "unknown-status")["success"],
        false
    );
    rpc.send(
        json!({"type":"durable_get_deferred_compaction_status","id":"pending-status",
        "operationId":operation}),
    );
    assert_eq!(
        rpc.until(|frame| frame["id"] == "pending-status")["data"],
        json!({"operationId":operation,"submissionIds":[submission],"disposition":"pending"})
    );
    rpc.send(json!({"type":"durable_get_detached_compaction_input", "id":"pending-read", "operationId":operation, "submissionId":submission}));
    assert_eq!(
        rpc.until(|frame| frame["id"] == "pending-read")["data"]["payload"],
        Value::Null
    );
    rpc.send(
        json!({"type":"durable_list_detached_compaction_batches", "id":"bad-limit", "limit":65}),
    );
    assert_eq!(
        rpc.until(|frame| frame["id"] == "bad-limit")["success"],
        false
    );
    release_tx.send(()).unwrap();
    let compacted = rpc.until(|frame| frame["type"] == "durable_compaction_end");
    assert_eq!(compacted["operationId"], operation);
    assert_eq!(compacted["status"], "Applied");
    assert_eq!(
        compacted["deferredInputs"],
        json!({"operationId":operation,"submissionIds":[submission],"disposition":"activated"})
    );
    let end = rpc.until(|frame| frame["type"] == "agent_end");
    assert_eq!(end["success"], true, "{end}");
    rpc.send(json!({"type":"get_state","id":"queue"}));
    let state = rpc.until(|frame| frame["id"] == "queue");
    assert_eq!(state["data"]["pendingMessageCount"], 1, "{state}");
    rpc.send(json!({"type":"get_messages","id":"history"}));
    let messages = rpc.until(|frame| frame["id"] == "history")["data"]["messages"].to_string();
    assert_eq!(messages.matches("scope image").count(), 1, "{messages}");
    assert!(messages.contains("image/png"), "{messages}");
    assert!(!messages.contains("unrelated held"), "{messages}");
    rpc.stop();

    let mut reopened = Rpc::start(
        &db,
        &endpoint,
        &["--conversation", &id, "--resume-deferred-compaction-inputs"],
    );
    reopened.send(
        json!({"type":"durable_get_deferred_compaction_status","id":"activated-status",
        "operationId":operation}),
    );
    assert_eq!(
        reopened.until(|frame| frame["id"] == "activated-status")["data"],
        json!({"operationId":operation,"submissionIds":[submission],"disposition":"activated"})
    );
    reopened.send(json!({"type":"durable_get_detached_compaction_input", "id":"activated-read", "operationId":operation, "submissionId":submission}));
    assert_eq!(
        reopened.until(|frame| frame["id"] == "activated-read")["data"]["payload"],
        Value::Null
    );
    reopened.stop();
    server.join().unwrap();
}

#[cfg(feature = "experimental-compaction-deferred")]
#[test]
fn opted_in_rpc_resumes_deferred_input_once_after_compaction_retry_wait_is_killed() {
    const DEFERRED: &str = "deferred across compaction retry";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (resumed_tx, resumed_rx) = mpsc::channel();
    let (finish_tx, finish_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        for index in 0..6 {
            let (mut socket, _) = listener.accept().unwrap();
            let request = read_request(&mut socket);
            let occurrences = request["input"].to_string().matches(DEFERRED).count();
            assert_eq!(occurrences, usize::from(index == 5), "{request}");
            if index == 2 {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
            }
            match index {
                2 | 3 => {
                    let body = r#"{"error":{"code":"rate_limit_exceeded"}}"#;
                    write!(socket, "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                }
                4 => {
                    resumed_tx.send(()).unwrap();
                    finish_rx.recv_timeout(Duration::from_secs(20)).unwrap();
                    send_answer(&mut socket, "recovered summary");
                }
                5 => send_answer(&mut socket, "deferred answer"),
                _ => send_answer(&mut socket, "answer"),
            }
        }
        listener
    });

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("test.sqlite");
    let mut rpc = Rpc::start(
        &db,
        &endpoint,
        &["--model", "gpt-4.1", "--resume-deferred-compaction-inputs"],
    );
    rpc.send(json!({"type":"get_state","id":"initial"}));
    let state = rpc.until(|frame| frame["id"] == "initial");
    let id = state["data"]["sessionId"].as_str().unwrap().to_owned();
    for prompt in ["old turn", "new turn"] {
        rpc.send(json!({"type":"prompt","message":prompt}));
        let end = rpc.until(|frame| frame["type"] == "agent_end");
        assert_eq!(end["success"], true, "{end}");
    }
    rpc.send(json!({"type":"durable_compact_with_retry","id":"compact"}));
    let ack = rpc.until(|frame| frame["id"] == "compact");
    assert_eq!(ack["success"], true, "{ack}");
    let operation = ack["data"]["operationId"].as_str().unwrap().to_owned();
    started_rx.recv_timeout(Duration::from_secs(20)).unwrap();

    let submission = uuid::Uuid::new_v4();
    rpc.send(
        json!({"type":"durable_defer_compaction_input","id":"stage","operationId":operation,
        "submissionId":submission,"message":DEFERRED}),
    );
    let staged = rpc.until(|frame| frame["id"] == "stage");
    assert_eq!(staged["success"], true, "{staged}");
    assert_eq!(staged["data"]["disposition"], "deferred");
    rpc.send(json!({"type":"durable_get_pending_inputs","id":"pending-before-restart"}));
    let preview = rpc.until(|frame| frame["id"] == "pending-before-restart");
    let row = json!({"inputMode":"followUp","text":DEFERRED,"imageCount":0});
    assert_eq!(preview["success"], true, "{preview}");
    assert_eq!(
        preview["data"],
        json!({"sessionId":id,"total":1,"inputs":[row]}),
    );
    release_tx.send(()).unwrap();

    // The second 429 gives a four-second window to kill in the saved wait.
    let retry = rpc.until(|frame| {
        assert_ne!(frame["type"], "durable_compaction_end", "missed retry wait");
        frame["type"] == "durable_compaction_retry"
            && frame["window"]["at"]
                .as_u64()
                .zip(frame["window"]["from"].as_u64())
                .is_some_and(|(at, from)| at.saturating_sub(from) >= 4_000)
    });
    assert_eq!(retry["operationId"], operation);
    rpc.stop();
    {
        let store = durable_store::Store::open(&db).unwrap();
        let key = format!("runtime/conversation/{id}");
        let entry = store.get(key.as_bytes()).unwrap().unwrap();
        let saved: Value = serde_json::from_slice(&entry.value).unwrap();
        let wait = &saved["phase"]["CompactionRetryWait"]["retry"];
        assert_eq!(wait["started_at_ms"], retry["window"]["from"], "{saved}");
        assert_eq!(wait["deadline_ms"], retry["window"]["at"], "{saved}");
    }

    let mut reopened = Rpc::start(
        &db,
        &endpoint,
        &["--conversation", &id, "--resume-deferred-compaction-inputs"],
    );
    resumed_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    reopened.send(json!({"type":"durable_get_pending_inputs","id":"pending-after-restart"}));
    let preview = reopened.until(|frame| frame["id"] == "pending-after-restart");
    let mut retained = row;
    retained["editable"] = json!(false);
    assert_eq!(preview["success"], true, "{preview}");
    assert_eq!(
        preview["data"],
        json!({"sessionId":id,"total":1,"editable":0,"inputs":[retained]}),
    );
    reopened.send(
        json!({"type":"clear_queue","id":"try-withdraw","includeContent":true,
        "deferredCompaction":{"operationId":operation,"submissionIds":[submission]}}),
    );
    let withdrawal = reopened.until(|frame| frame["id"] == "try-withdraw");
    assert_eq!(withdrawal["success"], true, "{withdrawal}");
    assert_eq!(
        withdrawal["data"]["deferredCompaction"]["submissionIds"],
        json!([])
    );
    finish_tx.send(()).unwrap();
    let compacted = reopened.until(|frame| {
        assert_ne!(frame["type"], "agent_start", "deferred input started early");
        frame["type"] == "durable_compaction_end"
    });
    assert_eq!(compacted["operationId"], operation);
    assert_eq!(compacted["status"], "Applied", "{compacted}");
    assert_eq!(compacted["error"], Value::Null, "{compacted}");
    assert_eq!(
        compacted["deferredInputs"],
        json!({"operationId":operation,"submissionIds":[submission],"disposition":"activated"})
    );
    let end = reopened.until(|frame| frame["type"] == "agent_end");
    assert_eq!(end["success"], true, "{end}");
    assert_eq!(
        end["messages"][1]["content"][0]["text"], "deferred answer",
        "{end}"
    );
    reopened.send(json!({"type":"get_state","id":"settled"}));
    let settled = reopened.until(|frame| frame["id"] == "settled");
    assert_eq!(settled["data"]["isStreaming"], false, "{settled}");
    assert_eq!(settled["data"]["pendingMessageCount"], 0, "{settled}");
    reopened.send(json!({"type":"durable_get_pending_inputs","id":"pending-after-delivery"}));
    let preview = reopened.until(|frame| frame["id"] == "pending-after-delivery");
    assert_eq!(preview["success"], true, "{preview}");
    assert_eq!(
        preview["data"],
        json!({"sessionId":id,"total":0,"inputs":[]})
    );

    reopened.send(json!({"type":"get_messages","id":"history"}));
    let history = reopened.until(|frame| frame["id"] == "history");
    let messages = history["data"]["messages"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|msg| msg["role"] == "user" && msg["content"][0]["text"] == DEFERRED)
            .count(),
        1,
        "{history}"
    );
    reopened.finish_after_eof();

    let listener = server.join().unwrap();
    listener.set_nonblocking(true).unwrap();
    assert!(
        matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "unexpected extra provider request"
    );
}

#[cfg(feature = "experimental-compaction-deferred")]
#[test]
fn opted_in_rpc_recovers_only_selected_detached_input_after_abort_and_reopen() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        for index in 0..3 {
            let (mut socket, _) = listener.accept().unwrap();
            let _ = read_request(&mut socket);
            if index == 2 {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
                break;
            }
            send_answer(&mut socket, "answer");
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("test.sqlite");
    let mut rpc = Rpc::start(
        &db,
        &endpoint,
        &["--model", "gpt-4.1", "--resume-deferred-compaction-inputs"],
    );
    rpc.send(json!({"type":"get_state", "id":"state"}));
    let id = rpc.until(|f| f["id"] == "state")["data"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    for text in ["before", "after"] {
        rpc.send(json!({"type":"prompt", "message":text}));
        assert_eq!(rpc.until(|f| f["type"] == "agent_end")["success"], true);
    }
    rpc.send(json!({"type":"durable_compact_with_retry", "id":"compact"}));
    let operation = rpc.until(|f| f["id"] == "compact")["data"]["operationId"]
        .as_str()
        .unwrap()
        .to_owned();
    started_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    let submission = uuid::Uuid::new_v4();
    rpc.send(
        json!({"type":"durable_defer_compaction_input", "id":"stage", "operationId":operation,
        "submissionId":submission, "message":"private detached payload"}),
    );
    assert_eq!(rpc.until(|f| f["id"] == "stage")["success"], true);
    rpc.send(json!({"type":"abort", "id":"cancel"}));
    let cancelled = rpc.until(|f| f["id"] == "cancel");
    assert_eq!(cancelled["success"], true, "{cancelled}");
    rpc.send(json!({"type":"durable_get_deferred_compaction_status", "id":"after-abort", "operationId":operation}));
    let status = rpc.until(|f| f["id"] == "after-abort");
    assert_eq!(status["data"]["disposition"], "detached", "{status}");
    release_tx.send(()).unwrap();
    rpc.stop();
    let mut other = Rpc::start(
        &db,
        &endpoint,
        &["--model", "gpt-4.1", "--resume-deferred-compaction-inputs"],
    );
    other.send(json!({"type":"durable_get_detached_compaction_input", "id":"other", "operationId":operation, "submissionId":submission}));
    let missing = other.until(|f| f["id"] == "other");
    assert_eq!(missing["success"], true, "{missing}");
    assert_eq!(missing["data"].get("payload"), Some(&Value::Null));
    other.stop();
    let mut reopened = Rpc::start(
        &db,
        &endpoint,
        &["--conversation", &id, "--resume-deferred-compaction-inputs"],
    );
    reopened
        .send(json!({"type":"durable_list_detached_compaction_batches", "id":"list", "limit":1}));
    let page = reopened.until(|f| f["id"] == "list");
    assert_eq!(page["data"]["operationIds"], json!([operation]));
    assert_eq!(page["data"]["nextCursor"], Value::Null);
    reopened.send(json!({"type":"durable_get_detached_compaction_input", "id":"wrong", "operationId":operation, "submissionId":uuid::Uuid::new_v4()}));
    let missing = reopened.until(|f| f["id"] == "wrong");
    assert_eq!(missing["success"], true, "{missing}");
    assert_eq!(missing["data"].get("payload"), Some(&Value::Null));
    reopened.send(json!({"type":"durable_get_detached_compaction_input", "id":"read", "operationId":operation, "submissionId":submission}));
    let read = reopened.until(|f| f["id"] == "read");
    assert_eq!(read["data"]["operationId"], operation);
    assert_eq!(read["data"]["submissionId"], json!(submission));
    assert_eq!(
        read["data"]["payload"],
        json!({"type":"text", "content":"private detached payload"})
    );
    // Keep the same RPC connection. After a fork, list/read must refer to
    // the child, even for a receipt the client just read from its parent.
    reopened.send(json!({"type":"set_session_name", "name":"historical", "id":"name-historical"}));
    assert_eq!(
        reopened.until(|f| f["id"] == "name-historical")["success"],
        true
    );
    reopened.send(json!({"type":"get_entries", "id":"historical"}));
    let earlier = reopened.until(|f| f["id"] == "historical");
    let checkout = earlier["data"]["leafId"].as_str().unwrap();
    reopened.send(json!({"type":"set_session_name", "name":"latest", "id":"name-latest"}));
    assert_eq!(
        reopened.until(|f| f["id"] == "name-latest")["success"],
        true
    );
    reopened.send(json!({"type":"checkout_entry", "entryId":checkout, "id":"checkout"}));
    let checked_out = reopened.until(|f| f["id"] == "checkout");
    assert_eq!(checked_out["success"], true, "{checked_out}");
    assert_eq!(checked_out["data"]["sessionId"], id);
    assert_eq!(checked_out["data"]["sessionName"], "historical");
    reopened.send(
        json!({"type":"durable_list_detached_compaction_batches", "id":"same-list", "limit":1}),
    );
    let same = reopened.until(|f| f["id"] == "same-list");
    assert_eq!(same["success"], true, "{same}");
    assert_eq!(same["data"]["operationIds"], json!([operation]));
    reopened.send(json!({"type":"get_entries", "id":"source"}));
    let entries = reopened.until(|f| f["id"] == "source");
    let leaf = entries["data"]["leafId"].as_str().unwrap();
    reopened.send(json!({"type":"fork_at_entry", "entryId":leaf, "id":"switch"}));
    let switched = reopened.until(|f| f["id"] == "switch");
    assert_eq!(switched["success"], true, "{switched}");
    assert_ne!(switched["data"]["sessionId"].as_str().unwrap(), id);
    reopened.send(
        json!({"type":"durable_list_detached_compaction_batches","id":"child-list","limit":1}),
    );
    let child = reopened.until(|f| f["id"] == "child-list");
    assert_eq!(child["success"], true, "{child}");
    assert_eq!(child["data"]["operationIds"], json!([]));
    reopened.send(json!({"type":"durable_get_detached_compaction_input", "id":"child-read", "operationId":operation, "submissionId":submission}));
    let read = reopened.until(|f| f["id"] == "child-read");
    assert_eq!(read["success"], true, "{read}");
    assert_eq!(read["data"]["operationId"], operation);
    assert_eq!(read["data"]["submissionId"], json!(submission));
    assert_eq!(read["data"].get("payload"), Some(&Value::Null));
    reopened.stop();
    server.join().unwrap();
}
