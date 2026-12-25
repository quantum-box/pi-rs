//! A reply that hits the output limit in the middle of a tool call must not end the run.
use std::{
    io::{Read, Write},
    net::TcpListener,
    process::Command,
};

use serde_json::{Value, json};

fn read_body(socket: &mut std::net::TcpStream) -> Value {
    let mut bytes = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        let count = socket.read(&mut buffer).unwrap();
        assert!(count > 0, "request ended early");
        bytes.extend_from_slice(&buffer[..count]);
        let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") else {
            continue;
        };
        let headers = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
        let length: usize = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .and_then(|value| value.trim().parse().ok())
            .unwrap();
        if bytes.len() >= end + 4 + length {
            return serde_json::from_slice(&bytes[end + 4..end + 4 + length]).unwrap();
        }
    }
}

fn chat_reply(delta: Value, finish: &str) -> String {
    [
        json!({"choices":[{"index":0,"delta":delta}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}]}),
        json!({"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":64}}),
    ]
    .iter()
    .map(|event| format!("data: {event}\n\n"))
    .chain(["data: [DONE]\n\n".into()])
    .collect()
}

/// Answers a truncated `write` call, then plain text, and returns the second request.
fn run(api: &str, replies: [String; 2]) -> Value {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"fixture":{
            "api":api,"baseUrl":format!("http://{address}/v1"),"apiKey":"fixture-key",
            "models":[{"id":"fixture","contextWindow":200_000,"maxTokens":64}]
        }}})
        .to_string(),
    )
    .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args(["--no-mcp", "--no-trust", "--no-extensions", "--no-session"])
        .args(["--provider", "fixture", "--model", "fixture"])
        .args(["--mode", "json", "write a file"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut requests = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut child = child;
    for reply in replies {
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(_) if child.try_wait().unwrap().is_some() => {
                    let output = child.wait_with_output().unwrap();
                    panic!(
                        "the run ended after {} requests: {}",
                        requests.len(),
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                Err(_) => {
                    assert!(std::time::Instant::now() < deadline, "no request arrived");
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
        };
        socket.set_nonblocking(false).unwrap();
        requests.push(read_body(&mut socket));
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        )
        .unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("asked again"));
    assert!(!root.path().join("a.txt").exists());
    requests.pop().unwrap()
}

#[test]
fn chat_completions_run_continues_after_a_truncated_tool_call() {
    let second = run(
        "openai-completions",
        [
            chat_reply(
                json!({"role":"assistant","content":"writing","tool_calls":[{
                    "index":0,"id":"call_1","type":"function",
                    "function":{"name":"write","arguments":"{\"path\":\"a.txt\",\"content\":\"1 "}
                }]}),
                "length",
            ),
            chat_reply(json!({"role":"assistant","content":"asked again"}), "stop"),
        ],
    );
    let messages = second["messages"].as_array().unwrap();
    let call = messages
        .iter()
        .find_map(|message| message["tool_calls"].get(0))
        .unwrap();
    assert_eq!(call["function"]["arguments"], "{}");
    let result = messages
        .iter()
        .find(|message| message["role"] == "tool")
        .unwrap();
    assert_eq!(result["tool_call_id"], "call_1");
    assert!(result["content"].to_string().contains("output token limit"));
}
