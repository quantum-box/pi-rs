//! Extension pack entries selected by name, through a terminal's worker.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use serde_json::{Value, json};

/// Calls the tool named by the user message, then reports the tool result.
fn model(results: Sender<String>) -> String {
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
            let last = body["messages"]
                .as_array()
                .and_then(|all| all.last())
                .cloned()
                .unwrap_or_default();
            let (delta, reason) = if last["role"] == "tool" {
                let _ = results.send(last["content"].to_string());
                (json!({"role":"assistant","content":"done"}), "stop")
            } else if last.to_string().contains("Task: look around") {
                (
                    json!({"role":"assistant","content":"child says hi"}),
                    "stop",
                )
            } else {
                let (name, arguments) = if last.to_string().contains("use agy") {
                    (
                        "agy",
                        json!({"prompt":"check repo","model":"gemini-4-neon-high"}),
                    )
                } else if last.to_string().contains("delegate") {
                    ("subagent", json!({"agent":"scout","task":"look around"}))
                } else if last.to_string().contains("hand off") {
                    (
                        "subagent",
                        json!({"agent":"worker","task":"clean up","cwd":"sub"}),
                    )
                } else if last.to_string().contains("ask me") {
                    (
                        "question",
                        json!({"question":"Which?","options":[{"label":"A"},{"label":"B"}]}),
                    )
                } else if last.to_string().contains("write env") {
                    ("write", json!({"path":".env","content":"KEY=1"}))
                } else {
                    ("bash", json!({"command":"rm -rf victim"}))
                };
                (
                    json!({"role":"assistant","tool_calls":[{
                        "index":0,"id":"call","type":"function",
                        "function":{"name":name,"arguments":arguments.to_string()}
                    }]}),
                    "tool_calls",
                )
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

fn pi(root: &Path, endpoint: &str) -> Command {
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
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .args(["--provider", "fake", "--model", "m", "--allow-commands"])
        .args(["--trust", "--extension", "permission-gate"])
        .args(["--extension", "protected-paths", "--extension", "question"])
        .args(["--extension", "subagent"])
        .arg("--session")
        .arg(root.join("session.jsonl"))
        .current_dir(root)
        .env("PI_RS_HOME", &home)
        .env("HOME", &home);
    command
}

struct Worker {
    child: Child,
    stdin: ChildStdin,
    events: Receiver<Value>,
}

impl Worker {
    fn start(root: &Path, endpoint: &str) -> Self {
        Self::spawn(pi(root, endpoint).args([
            "--terminal-managed-worker",
            "--stdin-control",
            "serve",
        ]))
    }

    fn spawn(command: &mut Command) -> Self {
        let mut child = command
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

    /// Run a turn, answering each selection. Returns the dialogs and notices.
    fn turn(&mut self, prompt: &str, answer: &str) -> Vec<Value> {
        self.send(&json!({"type":"prompt","content":prompt}));
        let mut requests = Vec::new();
        loop {
            let event = self
                .events
                .recv_timeout(Duration::from_secs(60))
                .expect("worker event");
            match event["type"].as_str() {
                Some("extension_ui_request") => {
                    if event["method"] == "select" {
                        self.send(&json!({
                            "type":"extension_ui_response","id":event["id"],
                            "value":pi_rs::UiResponse::Text(answer.into())
                        }));
                    }
                    requests.push(event);
                }
                Some("agent_settled") => return requests,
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

fn workspace() -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    std::fs::create_dir(root.join("victim")).unwrap();
    (directory, root)
}

#[test]
fn the_terminal_is_asked_before_a_dangerous_command() {
    let (_directory, root) = workspace();
    let (sender, results) = channel();
    let mut worker = Worker::start(&root, &model(sender));
    let requests = worker.turn("remove", "No");
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0]["title"]
            .as_str()
            .unwrap()
            .contains("rm -rf victim")
    );
    assert!(results.recv().unwrap().contains("Blocked by user"));
    assert!(root.join("victim").exists());

    assert_eq!(worker.turn("remove", "Yes").len(), 1);
    results.recv().unwrap();
    assert!(!root.join("victim").exists());
}

#[test]
fn a_protected_path_is_not_written() {
    let (_directory, root) = workspace();
    let (sender, results) = channel();
    let mut worker = Worker::start(&root, &model(sender));
    let requests = worker.turn("write env", "Yes");
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0]["method"], "notify");
    assert!(results.recv().unwrap().contains("is protected"));
    assert!(!root.join(".env").exists());
}

#[test]
fn the_model_can_ask_the_user_a_question() {
    let (_directory, root) = workspace();
    let (sender, results) = channel();
    let mut worker = Worker::start(&root, &model(sender));
    let requests = worker.turn("ask me", "2. B");
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0]["title"], "Which?");
    assert!(results.recv().unwrap().contains("User selected: 2. B"));
}

#[test]
fn a_subagent_answers_from_its_own_process() {
    let (_directory, root) = workspace();
    let agents = root.join("home/agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(
        agents.join("scout.md"),
        "---\nname: scout\ndescription: looks\ntools: read\n---\nBe brief.\n",
    )
    .unwrap();
    let (sender, results) = channel();
    let mut worker = Worker::start(&root, &model(sender));
    assert!(worker.turn("delegate", "Yes").is_empty());
    let result = results.recv().unwrap();
    assert!(result.contains("child says hi"), "{result}");
}

#[test]
fn a_child_elsewhere_keeps_the_gate_the_project_settings_select() {
    let (_directory, root) = workspace();
    std::fs::create_dir_all(root.join("home/agents")).unwrap();
    std::fs::write(
        root.join("home/agents/worker.md"),
        "---\nname: worker\ndescription: works\n---\nWork.\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join(".pi")).unwrap();
    std::fs::write(
        root.join(".pi/settings.json"),
        r#"{"extensions":["permission-gate","subagent"]}"#,
    )
    .unwrap();
    std::fs::create_dir_all(root.join("sub/victim")).unwrap();
    let (sender, results) = channel();
    let endpoint = model(sender);
    let home = root.join("home");
    pi(&root, &endpoint); // writes models.json
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args(["--provider", "fake", "--model", "m", "--allow-commands"])
        .args(["--coding-tools", "--trust", "--session"])
        .arg(root.join("session.jsonl"))
        .args(["run", "hand off"])
        .current_dir(&root)
        .env("PI_RS_HOME", &home)
        .env("HOME", &home)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    // The child's own tool result comes first.
    let child = results.recv().unwrap();
    assert!(child.contains("no UI for confirmation"), "{child}");
    assert!(root.join("sub/victim").exists());
}

#[test]
fn without_a_ui_a_dangerous_command_is_blocked() {
    let (_directory, root) = workspace();
    let (sender, results) = channel();
    let output = pi(&root, &model(sender))
        .args(["run", "remove"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(results.recv().unwrap().contains("no UI for confirmation"));
    assert!(root.join("victim").exists());
}

/// Ask the worker about a new session, answering any confirmation.
fn check_new_session(worker: &mut Worker, dialogs: bool, answer: bool) -> (bool, usize) {
    worker.send(&json!({
        "type":"check_session_transition","id":uuid::Uuid::new_v4(),"dialogs":dialogs,
        "event":{"type":"session_before_switch","reason":"new"}
    }));
    let mut asked = 0;
    loop {
        let event = worker
            .events
            .recv_timeout(Duration::from_secs(60))
            .expect("worker event");
        match event["type"].as_str() {
            Some("extension_ui_request") if event["method"] == "confirm" => {
                asked += 1;
                worker.send(&json!({
                    "type":"extension_ui_response","id":event["id"],
                    "value":pi_rs::UiResponse::Confirmed(answer)
                }));
            }
            Some("session_transition_checked") => {
                assert!(event["error"].is_null(), "{event}");
                return (event["cancelled"] == true, asked);
            }
            _ => {}
        }
    }
}

#[test]
fn a_session_change_waits_for_the_answer_only_where_dialogs_are_served() {
    let (_directory, root) = workspace();
    let (results, _received) = channel();
    let endpoint = model(results);
    let mut worker = Worker::spawn(pi(&root, &endpoint).args([
        "--extension",
        "confirm-destructive",
        "--terminal-managed-worker",
        "--stdin-control",
        "serve",
    ]));
    assert_eq!(check_new_session(&mut worker, true, false), (true, 1));
    assert_eq!(check_new_session(&mut worker, true, true), (false, 1));
    assert_eq!(check_new_session(&mut worker, false, false), (false, 0));
}

/// The extensions read the journal while the fork waits for them.
#[test]
fn an_rpc_clone_asks_the_extensions_and_forks() {
    let (_directory, root) = workspace();
    let (results, _received) = channel();
    let endpoint = model(results);
    let mut worker = Worker::spawn(pi(&root, &endpoint).args([
        "--extension",
        "confirm-destructive",
        "--mode",
        "rpc",
    ]));
    worker.send(&json!({"type":"prompt","id":"p","message":"delegate nothing"}));
    let wait = |worker: &mut Worker, found: &dyn Fn(&Value) -> bool| loop {
        let event = worker
            .events
            .recv_timeout(Duration::from_secs(60))
            .expect("rpc event");
        if found(&event) {
            return event;
        }
    };
    wait(&mut worker, &|event| event["type"] == "agent_settled");
    worker.send(&json!({"type":"clone","id":"c"}));
    let answer = wait(&mut worker, &|event| event["id"] == "c");
    assert_eq!(answer["success"], true, "{answer}");
    assert_eq!(answer["data"]["cancelled"], false, "{answer}");
}

/// A command that reads the conversation is dispatched without a model turn.
#[test]
fn a_conversation_command_answers_through_the_worker() {
    let (_directory, root) = workspace();
    let (results, _received) = channel();
    let endpoint = model(results);
    let mut worker = Worker::spawn(pi(&root, &endpoint).args([
        "--extension",
        "qna",
        "--terminal-managed-worker",
        "--stdin-control",
        "serve",
    ]));
    let requests = worker.turn("/qna", "");
    assert!(
        requests
            .iter()
            .any(|request| request["message"] == "No assistant messages found"),
        "{requests:?}"
    );
}

#[test]
fn agy_extension_runs_tool_and_slash_command() {
    use std::os::unix::fs::PermissionsExt;

    let (_directory, root) = workspace();
    let fake_agy = root.join("fake-agy");
    std::fs::write(
        &fake_agy,
        "#!/bin/sh\n\
         if [ \"$1\" = \"login\" ] && [ \"$2\" = \"--status\" ]; then\n\
           echo 'Signed in as fixture@example.com'\n\
           exit 0\n\
         fi\n\
         printf '%s\\n' '{\"conversation_id\":\"conv-agy-1\",\"status\":\"SUCCESS\",\"response\":\"agy reply\\n\"}'\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

    let (results, received) = channel();
    let endpoint = model(results);
    let mut command = pi(&root, &endpoint);
    command.env("PI_AGY_BIN", &fake_agy).args([
        "--extension",
        "agy",
        "--terminal-managed-worker",
        "--stdin-control",
        "serve",
    ]);
    let mut worker = Worker::spawn(&mut command);

    let requests = worker.turn("/agy status", "");
    assert!(
        requests
            .iter()
            .any(|request| request["message"] == "Signed in as fixture@example.com"),
        "{requests:?}"
    );

    worker.turn("use agy", "");
    let result = received.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(result.contains("agy reply"), "{result}");
    assert!(
        result.contains("[agy conversation_id: conv-agy-1]"),
        "{result}"
    );
}

#[test]
fn agy_extension_registers_provider_only_when_enabled() {
    use std::os::unix::fs::PermissionsExt;

    let (_directory, root) = workspace();
    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let fake_agy = root.join("fake-agy");
    std::fs::write(
        &fake_agy,
        "#!/bin/sh\n\
         cat >/dev/null\n\
         printf '%s\\n' '{\"event\":\"init\",\"conversation_id\":\"conv-native-1\"}'\n\
         printf '%s\\n' '{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"conv-native-1\",\"step_index\":2,\"state\":\"ACTIVE\",\"step_type\":\"tool\",\"tool_name\":\"read_file\",\"tool_info\":{\"name\":\"read_file\",\"parameters\":{\"Path\":\"Cargo.toml\",\"StartLine\":1,\"EndLine\":20}}}}'\n\
         printf '%s\\n' '{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"conv-native-1\",\"step_index\":2,\"state\":\"DONE\",\"step_type\":\"tool\",\"tool_name\":\"read_file\",\"duration_seconds\":0.15,\"tool_info\":{\"name\":\"read_file\",\"parameters\":{\"Path\":\"Cargo.toml\"},\"output\":\"20 lines, 500 bytes\"}}}'\n\
         printf '%s\\n' '{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"conv-native-1\",\"step_type\":\"agent_response\",\"text_delta\":\"Hello \"}}'\n\
         printf '%s\\n' '{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"conv-native-1\",\"step_type\":\"agent_response\",\"text_delta\":\"Ultra\"}}'\n\
         printf '%s\\n' '{\"event\":\"result\",\"result\":{\"conversation_id\":\"conv-native-1\",\"status\":\"SUCCESS\",\"response\":\"Hello Ultra\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}'\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Without `--extension agy`, workbench core has no `agy` provider.
    let list_without_ext = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args(["--mode", "json", "--list-models=agy"])
        .current_dir(&root)
        .env("PI_RS_HOME", &home)
        .env("HOME", &home)
        .env("PI_AGY_BIN", &fake_agy)
        .output()
        .unwrap();
    assert!(list_without_ext.status.success(), "{list_without_ext:?}");
    let without_out = String::from_utf8_lossy(&list_without_ext.stdout);
    assert!(!without_out.contains("gemini-4-neon-high"), "{without_out}");

    // With `--extension agy`, the `agy` extension registers the `agy` provider.
    let list = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args(["--extension", "agy", "--mode", "json", "--list-models=agy"])
        .current_dir(&root)
        .env("PI_RS_HOME", &home)
        .env("HOME", &home)
        .env("PI_AGY_BIN", &fake_agy)
        .output()
        .unwrap();
    assert!(list.status.success(), "{list:?}");
    let listed = String::from_utf8_lossy(&list.stdout);
    assert!(listed.contains("gemini-4-neon-high"), "{listed}");

    let run = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args([
            "--extension",
            "agy",
            "--print",
            "--no-session",
            "--provider",
            "agy",
            "--model",
            "gemini-4-neon-high",
            "say hello",
        ])
        .current_dir(&root)
        .env("PI_RS_HOME", &home)
        .env("HOME", &home)
        .env("PI_AGY_BIN", &fake_agy)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&run.stdout).trim(), "Hello Ultra");

    let json_run = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args([
            "--extension",
            "agy",
            "--mode",
            "json",
            "--no-session",
            "--provider",
            "agy",
            "--model",
            "gemini-4-neon-high",
            "say hello",
        ])
        .current_dir(&root)
        .env("PI_RS_HOME", &home)
        .env("HOME", &home)
        .env("PI_AGY_BIN", &fake_agy)
        .output()
        .unwrap();
    assert!(
        json_run.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&json_run.stderr)
    );
    let json_out = String::from_utf8_lossy(&json_run.stdout);
    assert!(
        json_out.contains("\"type\":\"provider_tool_start\""),
        "{json_out}"
    );
    assert!(
        json_out.contains("\"toolName\":\"read_file\""),
        "{json_out}"
    );
    assert!(
        json_out.contains("\"summary\":\"Cargo.toml:1-20\""),
        "{json_out}"
    );
    assert!(
        json_out.contains("\"type\":\"provider_tool_end\""),
        "{json_out}"
    );
    assert!(
        json_out.contains("\"output\":\"20 lines, 500 bytes\""),
        "{json_out}"
    );
}
