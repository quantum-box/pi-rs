//! A terminal's worker asks before tools only in turns the phone started.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use serde_json::{Value, json};

/// Asks for one shell command per user message, then ends the turn.
fn model() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            if reader.read_exact(&mut body).is_err() {
                continue;
            }
            let body: Value = serde_json::from_slice(&body).unwrap_or_default();
            let last = body["messages"].as_array().and_then(|all| all.last());
            if last.is_some_and(|last| last.to_string().contains("slow failure")) {
                std::thread::sleep(Duration::from_secs(2));
                let _ = write!(
                    stream,
                    "HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                );
                continue;
            }
            let (delta, reason) = match last {
                Some(last) if last["role"] != "tool" => (
                    json!({"role":"assistant","tool_calls":[{
                        "index":0,"id":"call","type":"function",
                        "function":{"name":"bash","arguments":"{\"command\":\"echo ran >> ran\"}"}
                    }]}),
                    "tool_calls",
                ),
                _ => (json!({"role":"assistant","content":"done"}), "stop"),
            };
            let chunk = |delta: Value, reason: Value| {
                json!({"id":"x","object":"chat.completion.chunk","model":"m",
                    "choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
            };
            let text = format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                chunk(delta, Value::Null),
                chunk(json!({}), json!(reason))
            );
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    format!("http://{address}/v1")
}

struct Worker {
    child: Child,
    stdin: ChildStdin,
    events: Receiver<Value>,
}

impl Worker {
    fn start(root: &Path, endpoint: &str) -> Self {
        let home = root.join("home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(
            home.join("models.json"),
            json!({"providers":{"fake":{
                "baseUrl":endpoint,"api":"openai-completions","apiKey":"fixture","models":[{"id":"m"}]
            }}})
            .to_string(),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .args([
                "--provider",
                "fake",
                "--model",
                "m",
                "--allow-commands",
                "--trust",
            ])
            .args([
                "--terminal-managed-worker",
                "--stdin-control",
                "--remote-approvals",
            ])
            .arg("--session")
            .arg(root.join("session.jsonl"))
            .arg("serve")
            .current_dir(root)
            .env("PI_RS_HOME", &home)
            .env("HOME", &home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, events) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(value) = serde_json::from_str(&line)
                    && sender.send(value).is_err()
                {
                    return;
                }
            }
        });
        Self {
            child,
            stdin,
            events,
        }
    }

    fn send(&mut self, value: &Value) {
        writeln!(self.stdin, "{value}").unwrap();
        self.stdin.flush().unwrap();
    }

    /// Run a turn; answer its permission dialogs. Returns how many came.
    fn turn(&mut self, prompt: &Value, allow: bool) -> usize {
        self.send(prompt);
        let mut asked = 0;
        loop {
            let event = self
                .events
                .recv_timeout(Duration::from_secs(60))
                .expect("worker event");
            match event["type"].as_str() {
                Some("extension_ui_request") if event["method"] == "confirm" => {
                    asked += 1;
                    let message: Value =
                        serde_json::from_str(event["message"].as_str().unwrap()).unwrap();
                    assert_eq!(message["args"]["command"], "echo ran >> ran");
                    self.send(&json!({
                        "type":"extension_ui_response","id":event["id"],
                        "value":pi_rs::UiResponse::Confirmed(allow)
                    }));
                }
                Some("agent_settled") => return asked,
                _ => {}
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn the_phone_is_asked_and_the_terminal_is_not() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let mut worker = Worker::start(&root, &model());
    let ran = || {
        std::fs::read_to_string(root.join("ran"))
            .unwrap_or_default()
            .lines()
            .count()
    };
    let local = json!({"type":"prompt","content":"go"});
    let phone = json!({"type":"prompt","content":"go","remote":true});
    assert_eq!(worker.turn(&local, false), 0);
    assert_eq!(ran(), 1);
    assert_eq!(worker.turn(&phone, false), 1);
    assert_eq!(ran(), 1);
    assert_eq!(worker.turn(&phone, true), 1);
    assert_eq!(ran(), 2);
    // The next turn typed on the Mac runs as it always did.
    assert_eq!(worker.turn(&local, false), 0);
    assert_eq!(ran(), 3);
}

/// A message from the phone that a failed run left behind must not run as if
/// it had been typed on the Mac.
#[test]
fn input_the_phone_left_behind_still_asks() {
    let endpoint = model();
    for restart in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let mut worker = Worker::start(&root, &endpoint);
        worker.send(&json!({"type":"prompt","content":"slow failure"}));
        while worker
            .events
            .recv_timeout(Duration::from_secs(60))
            .expect("worker event")["type"]
            != "model_progress"
        {}
        worker.send(&json!({"type":"steer","content":"from the phone","remote":true}));
        while worker
            .events
            .recv_timeout(Duration::from_secs(60))
            .expect("worker event")["type"]
            != "agent_settled"
        {}
        if restart {
            drop(worker);
            // This Mac was paired once.
            std::fs::create_dir_all(root.join("home/remote")).unwrap();
            std::fs::write(root.join("home/remote/host.json"), "{}").unwrap();
            worker = Worker::start(&root, &endpoint);
        }
        let local = json!({"type":"prompt","content":"go"});
        assert!(worker.turn(&local, false) >= 1, "restart: {restart}");
        assert!(!root.join("ran").exists());
        // Nothing of the phone is left: the Mac's own turns run as before.
        assert_eq!(worker.turn(&local, false), 0, "restart: {restart}");
        assert!(root.join("ran").exists());
    }
}
