#![cfg(feature = "text-cli")]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

fn accept(listener: &TcpListener) -> (TcpStream, String, Value) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "provider request timed out");
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("accept provider request: {error}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut headers = String::new();
    let mut length = None;
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let line = line.to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length:") {
            length = Some(value.trim().parse().unwrap());
        }
        headers.push_str(&line);
    }
    let mut body = vec![0; length.unwrap()];
    reader.read_exact(&mut body).unwrap();
    (socket, headers, serde_json::from_slice(&body).unwrap())
}

fn respond(mut socket: TcpStream, block: Value, delta: Value, stop_reason: &str) {
    let events = [
        json!({"type":"message_start","message":{"id":"msg_fixture","usage":{"input_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":block}),
        json!({"type":"content_block_delta","index":0,"delta":delta}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop_reason},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ];
    let response: String = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
}

fn respond_tools(mut socket: TcpStream, calls: &[(&str, &str)]) {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"msg_tools","usage":{"input_tokens":1}}}),
    ];
    for (index, (name, input)) in calls.iter().enumerate() {
        events.extend([
            json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":format!("toolu_{name}"),"name":name,"input":{}}}),
            json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":input}}),
            json!({"type":"content_block_stop","index":index}),
        ]);
    }
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]);
    let response: String = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
}

fn carries_file_content(request: &Value) -> bool {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| {
            message["content"].as_array().is_some_and(|blocks| {
                blocks.iter().any(|block| {
                    block["type"] == "tool_result"
                        && block["tool_use_id"] == "toolu_fixture"
                        && block["content"]
                            .to_string()
                            .contains("durable-file-content")
                })
            })
        })
}

#[test]
fn claude_resumes_a_killed_conversation_after_a_tool_call() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    std::fs::write(dir.path().join("fixture.txt"), "durable-file-content").unwrap();
    let command = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .env_remove("OPENAI_API_KEY")
            .args(["--provider", "anthropic", "--endpoint", &endpoint])
            .arg("--db")
            .arg(&db)
            .arg("--coding-tools")
            .arg(dir.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    let mut first = command(&["--model", "claude-fixture", "--json", "Read the fixture"])
        .spawn()
        .unwrap();
    let mut line = String::new();
    // Keep the pipe open: a closed stdout ends the run.
    let mut events = BufReader::new(first.stdout.take().unwrap());
    events.read_line(&mut line).unwrap();
    let id = serde_json::from_str::<Value>(&line).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (socket, headers, request) = accept(&listener);
    assert!(headers.contains("x-api-key: fixture-key"));
    assert!(headers.contains("anthropic-version: 2023-06-01"));
    assert_eq!(request["model"], "claude-fixture");
    assert_eq!(request["tools"].as_array().unwrap().len(), 4);
    respond(
        socket,
        json!({"type":"tool_use","id":"toolu_fixture","name":"read","input":{}}),
        json!({"type":"input_json_delta","partial_json":r#"{"path":"fixture.txt"}"#}),
        "tool_use",
    );
    // Kill the process while the request that carries the tool result is open.
    let (unanswered, _, request) = accept(&listener);
    assert!(carries_file_content(&request));
    first.kill().unwrap();
    first.wait().unwrap();
    drop(unanswered);
    // The resumed process must use the stored result, not read the file again.
    std::fs::remove_file(dir.path().join("fixture.txt")).unwrap();

    let mut resumed = command(&["--conversation", &id, "--rpc"]).spawn().unwrap();
    writeln!(
        resumed.stdin.take().unwrap(),
        r#"{{"type":"get_state","id":"state"}}"#
    )
    .unwrap();
    let (socket, _, request) = accept(&listener);
    assert_eq!(request["model"], "claude-fixture");
    assert!(carries_file_content(&request));
    respond(
        socket,
        json!({"type":"text","text":""}),
        json!({"type":"text_delta","text":"Resumed answer."}),
        "end_turn",
    );
    let output = resumed.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains(r#""provider":"anthropic""#), "{stdout}");
    assert!(stdout.contains(r#""api":"anthropic-messages""#));
    assert!(stdout.contains("Resumed answer."));

    // The saved route names the provider, so another one cannot take it over.
    let other = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
        .env("OPENAI_API_KEY", "fixture-key")
        .args(["--provider", "openai", "--endpoint", &endpoint, "--db"])
        .arg(&db)
        .arg("--coding-tools")
        .arg(dir.path())
        .args(["--conversation", &id, "--rpc"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!other.status.success());
    assert!(String::from_utf8_lossy(&other.stderr).contains("different provider route"));
}

#[test]
fn claude_resumes_after_grep_find_and_ls() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let workspace = tempfile::tempdir().unwrap();
    std::fs::write(workspace.path().join("fixture.txt"), "durable-needle").unwrap();
    let command = |tools: &str, args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .args(["--provider", "anthropic", "--endpoint", &endpoint])
            .arg("--db")
            .arg(&db)
            .arg("--coding-tools")
            .arg(workspace.path())
            .args(["--tools", tools])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    let mut first = command(
        "grep,find,ls",
        &["--model", "claude-fixture", "--json", "Look around"],
    )
    .spawn()
    .unwrap();
    let mut line = String::new();
    // Keep the pipe open: a closed stdout ends the run.
    let mut events = BufReader::new(first.stdout.take().unwrap());
    events.read_line(&mut line).unwrap();
    let id = serde_json::from_str::<Value>(&line).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (socket, _, request) = accept(&listener);
    let mut names: Vec<_> = request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["find", "grep", "ls"]);
    respond_tools(
        socket,
        &[
            ("grep", r#"{"pattern":"needle"}"#),
            ("find", r#"{"pattern":"*.txt"}"#),
            ("ls", "{}"),
        ],
    );
    let results = |request: &Value| {
        let results: Vec<String> = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .filter(|block| block["type"] == "tool_result")
            .map(|block| block["content"].to_string())
            .collect();
        assert_eq!(results.len(), 3, "{results:?}");
        assert!(results[0].contains("durable-needle"), "{results:?}");
        assert!(results[1].contains("fixture.txt"), "{results:?}");
        assert!(results[2].contains("fixture.txt"), "{results:?}");
    };
    let (unanswered, _, request) = accept(&listener);
    results(&request);
    first.kill().unwrap();
    first.wait().unwrap();
    drop(unanswered);
    // A different selection is a different route.
    let other = command("read,grep", &["--conversation", &id, "--rpc"])
        .output()
        .unwrap();
    assert!(!other.status.success());

    let mut resumed = command("ls,grep,find", &["--conversation", &id, "--rpc"])
        .spawn()
        .unwrap();
    drop(resumed.stdin.take());
    let (socket, _, request) = accept(&listener);
    results(&request);
    respond(
        socket,
        json!({"type":"text","text":""}),
        json!({"type":"text_delta","text":"Resumed answer."}),
        "end_turn",
    );
    let output = resumed.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("Resumed answer."));
}

#[test]
fn the_same_session_and_request_run_once() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let workspace = dir.path().join("project");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(workspace.join("AGENTS.md"), "project-rule-fixture").unwrap();
    let command = |model: &str, request_id: &str, prompt: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .env("PI_RS_HOME", dir.path().join("agent"))
            .args(["--provider", "anthropic", "--endpoint", &endpoint])
            .args(["--model", model, "--session-id", "nightly-1"])
            .args(["--request-id", request_id, "--json"])
            .args(["--system-prompt", prompt])
            .args(["--append-system-prompt", "appended-fixture"])
            .args(["--max-output-tokens", "1234"])
            .arg("--db")
            .arg(&db)
            .arg("--coding-tools")
            .arg(&workspace)
            .arg("Record a line")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    let first = command("claude-fixture", "request-1", "base-fixture")
        .spawn()
        .unwrap();
    let (socket, _, request) = accept(&listener);
    let system = request["system"].to_string();
    let order = ["base-fixture", "appended-fixture", "project-rule-fixture"]
        .map(|text| system.find(text).unwrap_or_else(|| panic!("{system}")));
    assert!(order.is_sorted(), "{system}");
    assert_eq!(request["max_tokens"], 1234);
    respond_tools(socket, &[("bash", r#"{"command":"echo line >> runs"}"#)]);
    let (socket, _, _) = accept(&listener);
    respond(
        socket,
        json!({"type":"text","text":""}),
        json!({"type":"text_delta","text":"Recorded."}),
        "end_turn",
    );
    let first = first.wait_with_output().unwrap();
    let second = command("claude-fixture", "request-1", "base-fixture")
        .output()
        .unwrap();
    for output in [&first, &second] {
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let last = |output: &std::process::Output| -> Vec<Value> {
        let lines: Vec<Value> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        vec![lines[0].clone(), lines.last().unwrap().clone()]
    };
    // Same conversation, same submission, no further model request or effect.
    assert_eq!(last(&first), last(&second));
    assert!(listener.accept().is_err());
    assert_eq!(
        std::fs::read_to_string(workspace.join("runs")).unwrap(),
        "line\n"
    );

    // A later run with a new prompt replaces the saved one.
    let later = command("claude-fixture", "request-2", "newer-fixture")
        .spawn()
        .unwrap();
    let (socket, _, request) = accept(&listener);
    assert!(request["system"].to_string().contains("newer-fixture"));
    assert!(!request["system"].to_string().contains("base-fixture"));
    respond(
        socket,
        json!({"type":"text","text":""}),
        json!({"type":"text_delta","text":"Again."}),
        "end_turn",
    );
    assert!(later.wait_with_output().unwrap().status.success());
    let changed = command("claude-other", "request-1", "base-fixture")
        .output()
        .unwrap();
    assert!(!changed.status.success());
}

#[test]
fn json_reports_tool_execution_and_exit_statuses() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let command = |request_id: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .env("PI_RS_HOME", dir.path().join("agent"))
            .args(["--provider", "anthropic", "--endpoint", &endpoint])
            .args(["--model", "claude-fixture", "--session-id", "statuses"])
            .args(["--request-id", request_id, "--json"])
            .arg("--db")
            .arg(&db)
            .arg("--coding-tools")
            .arg(dir.path())
            .arg("Go")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    let first = command("one").spawn().unwrap();
    let (socket, _, _) = accept(&listener);
    respond_tools(
        socket,
        &[("bash", r#"{"command":"echo before; sleep 1; echo after"}"#)],
    );
    let (held, _, _) = accept(&listener);
    // Another process owns the database: try again later.
    let busy = command("one").output().unwrap();
    assert_eq!(busy.status.code(), Some(75), "{busy:?}");
    respond(
        held,
        json!({"type":"text","text":""}),
        json!({"type":"text_delta","text":"Done."}),
        "end_turn",
    );
    let first = first.wait_with_output().unwrap();
    assert_eq!(first.status.code(), Some(0), "{first:?}");
    let events: Vec<Value> = String::from_utf8_lossy(&first.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut kinds: Vec<_> = events
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .filter(|kind| *kind != "progress")
        .collect();
    kinds.dedup();
    assert_eq!(
        kinds,
        [
            "conversation",
            "tool_execution_start",
            "tool_execution_update",
            "tool_execution_end",
            "result"
        ]
    );

    // A rejected request settles the submission, so the same command repeats it.
    let failing = command("two").spawn().unwrap();
    let (mut socket, _, _) = accept(&listener);
    write!(
        socket,
        "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    drop(socket);
    assert_eq!(failing.wait_with_output().unwrap().status.code(), Some(1));
    assert_eq!(command("two").output().unwrap().status.code(), Some(1));

    #[cfg(unix)]
    {
        let interrupted = command("three").spawn().unwrap();
        let (_held, _, _) = accept(&listener);
        assert!(
            Command::new("kill")
                .args(["-INT", &interrupted.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        let output = interrupted.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(75), "{output:?}");
    }
}

#[cfg(unix)]
#[test]
fn bash_runs_through_the_given_executor_and_resume_requires_it() {
    use std::os::unix::fs::PermissionsExt;

    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("durable.sqlite");
    let executor = |name: &str| {
        let path = dir.path().join(name);
        // The first command runs; the second one finds a broken executor.
        std::fs::write(
            &path,
            "#!/bin/sh\necho \"$2\" >> calls\ncase $2 in *crash*) kill -9 $$ ;; esac\necho from-executor\n",
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    };
    let used = executor("used");
    let other = executor("other");
    let command = |request_id: &str, program: Option<&std::path::Path>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"));
        command
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .env("PI_RS_HOME", dir.path().join("agent"))
            .args(["--provider", "anthropic", "--endpoint", &endpoint])
            .args(["--model", "claude-fixture", "--session-id", "executor"])
            .args(["--request-id", request_id])
            .arg("--db")
            .arg(&db)
            .arg("--coding-tools")
            .arg(dir.path());
        if let Some(program) = program {
            command.arg("--bash-executor").arg(program);
        }
        command
            .arg("Go")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    for (request_id, line, expected) in [
        ("one", "first", "from-executor"),
        ("two", "crash", "exited with code"),
    ] {
        let run = command(request_id, Some(&used)).spawn().unwrap();
        let (socket, _, _) = accept(&listener);
        respond_tools(socket, &[("bash", &format!(r#"{{"command":"{line}"}}"#))]);
        let (socket, _, request) = accept(&listener);
        let results = request["messages"].to_string();
        assert!(results.contains(expected), "{results}");
        respond(
            socket,
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":"Done."}),
            "end_turn",
        );
        assert!(run.wait_with_output().unwrap().status.success());
    }
    // A broken executor's command is not run again.
    assert_eq!(
        std::fs::read_to_string(dir.path().join("calls")).unwrap(),
        "first\ncrash\n"
    );

    for program in [Some(other.as_path()), None] {
        let output = command("three", program).output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("different provider route"));
    }
}
