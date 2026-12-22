//! Drive `pi --mode acp` the way an ACP client does, against a local model.
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(60);

/// Answer by the newest content block: `WRITE <file>` calls the write tool,
/// `HANG` streams a partial reply and stays open, `FAIL` is refused, and
/// anything else replies.
fn model_reply(mut socket: TcpStream, call: usize) {
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let mut line = String::new();
    let mut length = 0;
    while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
        line.clear();
    }
    let mut body = vec![0; length];
    if reader.read_exact(&mut body).is_err() {
        return;
    }
    let Ok(request) = serde_json::from_slice::<Value>(&body) else {
        return;
    };
    let content = &request["messages"].as_array().unwrap().last().unwrap()["content"];
    let block = content
        .as_array()
        .map_or(content, |blocks| blocks.last().unwrap());
    let text = block.as_str().or(block["text"].as_str()).unwrap_or("");

    if text == "FAIL" {
        let body = r#"{"type":"error","error":{"type":"invalid_request_error","message":"fixture refused"}}"#;
        let _ = write!(
            socket,
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        return;
    }

    let mut events = vec![
        json!({"type":"message_start","message":{"id":"m","model":"MiniMax-M3","usage":{"input_tokens":5}}}),
    ];
    let mut stop = "end_turn";
    if let Some(file) = text.strip_prefix("WRITE ") {
        let arguments = json!({"path":file,"content":"written through ACP"}).to_string();
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":format!("call_{call}"),"name":"write","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":arguments}}),
        ]);
        stop = "tool_use";
    } else {
        let reply = if text == "HANG" {
            "partial"
        } else {
            "finished"
        };
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":reply}}),
        ]);
    }
    let _ = write!(
        socket,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
    );
    for event in &events {
        let _ = write!(socket, "data: {event}\n\n");
    }
    let _ = socket.flush();
    if text == "HANG" {
        // Returns once the cancelled request closes its connection.
        let _ = reader.read(&mut [0]);
        return;
    }
    for event in [
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ] {
        let _ = write!(socket, "data: {event}\n\n");
    }
}

fn model_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for (call, socket) in listener.incoming().flatten().enumerate() {
            std::thread::spawn(move || model_reply(socket, call));
        }
    });
    endpoint
}

fn agent(root: &Path, endpoint: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root)
        .env("PI_RS_HOME", root.join("home"))
        .env_remove("PI_CODING_AGENT_SESSION_DIR")
        .args([
            "--offline",
            "--no-mcp",
            "--no-trust",
            "--provider",
            "minimax",
            "--model",
            "MiniMax-M3",
            "--api-key",
            "fixture",
            "--endpoint",
            endpoint,
            "--mode",
            "acp",
        ]);
    command
}

struct Client {
    child: Child,
    input: Option<ChildStdin>,
    output: mpsc::Receiver<Value>,
    next: u64,
    /// Every message received so far, in order.
    seen: Vec<Value>,
}

impl Client {
    fn start(root: &Path, endpoint: &str) -> Self {
        let mut child = agent(root, endpoint)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let input = child.stdin.take();
        let output = child.stdout.take().unwrap();
        let (send, receive) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                // Clients drop the connection on anything but JSON-RPC.
                let value =
                    serde_json::from_str(&line).unwrap_or_else(|_| json!({"not_json_rpc": line}));
                if send.send(value).is_err() {
                    break;
                }
            }
        });
        let mut client = Self {
            child,
            input,
            output: receive,
            next: 0,
            seen: Vec::new(),
        };
        let initialized = client.call(
            "initialize",
            json!({"protocolVersion":1,"clientCapabilities":{}}),
        );
        assert_eq!(initialized["result"]["protocolVersion"], 1);
        assert!(
            initialized["result"]["agentCapabilities"]["sessionCapabilities"]["resume"].is_object()
        );
        client
    }

    fn send(&mut self, message: Value) {
        let input = self.input.as_mut().unwrap();
        writeln!(input, "{message}").unwrap();
        input.flush().unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> u64 {
        self.next += 1;
        self.send(json!({"jsonrpc":"2.0","id":self.next,"method":method,"params":params}));
        self.next
    }

    fn until(&mut self, predicate: impl Fn(&Value) -> bool) -> Value {
        loop {
            let message = self
                .output
                .recv_timeout(TIMEOUT)
                .unwrap_or_else(|error| panic!("{error}; received {:#?}", self.seen));
            assert_eq!(message["jsonrpc"], "2.0", "{message}");
            self.seen.push(message.clone());
            if predicate(&message) {
                return message;
            }
        }
    }

    fn response(&mut self, id: u64) -> Value {
        self.until(|message| message["id"] == id && message.get("method").is_none())
    }

    fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.request(method, params);
        self.response(id)
    }

    fn prompt(&mut self, session: &str, text: &str) -> u64 {
        self.request(
            "session/prompt",
            json!({"sessionId":session,"prompt":[{"type":"text","text":text}]}),
        )
    }

    fn permission(&mut self) -> Value {
        self.until(|message| message["method"] == "session/request_permission")
    }

    fn answer(&mut self, permission: &Value, outcome: Value) {
        self.send(json!({"jsonrpc":"2.0","id":permission["id"],"result":{"outcome":outcome}}));
    }

    fn updates(&self, kind: &str) -> Vec<&Value> {
        self.seen
            .iter()
            .map(|message| &message["params"]["update"])
            .filter(|update| update["sessionUpdate"] == kind)
            .collect()
    }

    fn close(mut self) {
        drop(self.input.take());
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success());
                return;
            }
            assert!(Instant::now() < deadline, "ACP did not exit on stdin EOF");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn session_files(root: &Path) -> Vec<String> {
    std::fs::read_dir(root.join("home/sessions"))
        .into_iter()
        .flatten()
        .flat_map(|group| std::fs::read_dir(group.unwrap().path()).unwrap())
        .map(|file| file.unwrap().path())
        .filter(|path| path.extension().is_some_and(|value| value == "jsonl"))
        .map(|path| path.file_stem().unwrap().to_string_lossy().into_owned())
        .collect()
}

#[test]
fn acp_client_prompts_approves_tools_cancels_and_resumes() {
    let root = tempfile::tempdir().unwrap();
    let endpoint = model_server();
    let workspace = root.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let new = json!({"cwd":workspace,"mcpServers":[]});
    let selected = |option: &str| json!({"outcome":"selected","optionId":option});

    let mut client = Client::start(root.path(), &endpoint);
    let created = client.call("session/new", new.clone());
    let session = created["result"]["sessionId"].as_str().unwrap().to_owned();
    assert_eq!(created["result"]["configOptions"][0]["category"], "model");
    assert_eq!(
        created["result"]["configOptions"][0]["currentValue"],
        "minimax/MiniMax-M3"
    );
    client.until(|message| {
        message["params"]["update"]["sessionUpdate"] == "available_commands_update"
    });

    // A write waits for approval, then runs in the session's directory.
    let turn = client.prompt(&session, "WRITE allowed.txt");
    let permission = client.permission();
    let call = permission["params"]["toolCall"]["toolCallId"].clone();
    assert_eq!(permission["params"]["toolCall"]["kind"], "edit");
    assert_eq!(
        permission["params"]["toolCall"]["content"][0]["type"],
        "diff"
    );
    assert!(!workspace.join("allowed.txt").exists());
    client.answer(&permission, selected("allow_once"));
    assert_eq!(client.response(turn)["result"]["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(workspace.join("allowed.txt")).unwrap(),
        "written through ACP"
    );
    assert_eq!(client.updates("tool_call")[0]["toolCallId"], call);
    let finished = client.updates("tool_call_update");
    assert_eq!(finished.last().unwrap()["status"], "completed");
    assert!(
        client
            .updates("agent_message_chunk")
            .iter()
            .any(|update| update["content"]["text"] == "finished")
    );

    // A rejected call does not run, and the model still gets to answer.
    let turn = client.prompt(&session, "WRITE rejected.txt");
    let permission = client.permission();
    client.answer(&permission, selected("reject_once"));
    assert_eq!(client.response(turn)["result"]["stopReason"], "end_turn");
    assert!(!workspace.join("rejected.txt").exists());
    let last = client.updates("tool_call_update");
    assert_eq!(last.last().unwrap()["status"], "failed");

    // Stop while the client is being asked, as T3 Code does.
    let turn = client.prompt(&session, "WRITE cancelled.txt");
    let permission = client.permission();
    client.answer(&permission, json!({"outcome":"cancelled"}));
    client.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":session}}));
    assert_eq!(client.response(turn)["result"]["stopReason"], "cancelled");
    assert!(!workspace.join("cancelled.txt").exists());

    // Stop while the reply is streaming.
    let turn = client.prompt(&session, "HANG");
    client.until(|message| message["params"]["update"]["content"]["text"] == "partial");
    client.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":session}}));
    assert_eq!(client.response(turn)["result"]["stopReason"], "cancelled");

    // The session takes prompts again, and "always" stops asking.
    let turn = client.prompt(&session, "WRITE first.txt");
    let permission = client.permission();
    client.answer(&permission, selected("allow_always"));
    assert_eq!(client.response(turn)["result"]["stopReason"], "end_turn");
    let turn = client.prompt(&session, "WRITE second.txt");
    let response = client.until(|message| {
        message["id"] == turn || message["method"] == "session/request_permission"
    });
    assert_eq!(response["result"]["stopReason"], "end_turn", "{response}");
    assert!(workspace.join("second.txt").exists());

    // A provider failure is an error response, not a normal end of turn.
    let turn = client.prompt(&session, "FAIL");
    let failed = client.response(turn);
    assert!(
        failed["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("HTTP 400")),
        "{failed}"
    );

    // A session that never receives a prompt, like a client's probe.
    let unused = client.call("session/new", new)["result"]["sessionId"].clone();
    assert_ne!(unused, session.as_str());
    client.close();
    assert_eq!(session_files(root.path()), std::slice::from_ref(&session));

    let mut client = Client::start(root.path(), &endpoint);
    let resume = |id: &str| json!({"sessionId":id,"cwd":workspace,"mcpServers":[]});
    let missing = client.call(
        "session/resume",
        resume("00000000-0000-4000-8000-000000000000"),
    );
    assert_eq!(missing["error"]["code"], -32002, "{missing}");
    let resumed = client.call("session/resume", resume(&session));
    assert!(resumed["result"]["configOptions"].is_array(), "{resumed}");
    let turn = client.prompt(&session, "after resume");
    assert_eq!(client.response(turn)["result"]["stopReason"], "end_turn");
    client.close();
    assert_eq!(session_files(root.path()), [session]);
}

#[test]
fn acp_rejects_session_and_prompt_arguments() {
    let root = tempfile::tempdir().unwrap();
    for argument in ["--continue", "--no-session", "a prompt"] {
        let output = agent(root.path(), "http://127.0.0.1:9/v1/messages")
            .arg(argument)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{argument}");
        assert!(output.stdout.is_empty(), "{argument}");
    }
}
