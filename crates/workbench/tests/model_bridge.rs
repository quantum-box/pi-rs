//! `pi --internal-model-bridge`, which `pi-rs-durable` asks for models.
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    thread,
};

use serde_json::{Value, json};

/// Run one bridge process against an OpenAI-compatible endpoint.
fn bridge(home: &std::path::Path, endpoint: &str, request: &Value) -> Vec<Value> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-rs"))
        .current_dir(home)
        .env("PI_RS_HOME", home)
        .args([
            "--provider",
            "ollama",
            "--model",
            "fixture",
            "--endpoint",
            endpoint,
            "--internal-model-bridge",
            "--no-session",
            "--no-tools",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{request}").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn prompts_files_and_commands_are_prepared_like_pi() {
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join("prompts")).unwrap();
    std::fs::write(
        home.path().join("prompts/review.md"),
        "Please review $1 carefully.\n",
    )
    .unwrap();
    std::fs::write(home.path().join("AGENTS.md"), "fixture project rule\n").unwrap();
    std::fs::write(home.path().join("note.txt"), "attached words\n").unwrap();
    std::fs::write(
        home.path().join("mcp.json"),
        r#"{"mcpServers":{"fixture":{"command":"fixture-server"}}}"#,
    )
    .unwrap();
    // Preparing needs no model request, so nothing listens here.
    let endpoint = "http://127.0.0.1:1/v1/chat/completions";
    let text = |request: Value| {
        let replies = bridge(home.path(), endpoint, &request);
        assert_eq!(replies[0]["type"], "prepared", "{replies:?}");
        replies[0]["text"].as_str().unwrap().to_owned()
    };

    let prompt = text(json!({"op":"prompt","tools":[
        {"name":"read","description":"Read a file","parameters":{}}]}));
    assert!(prompt.contains("- read: Read a file"), "{prompt}");
    let expanded = text(json!({"op":"input","parts":["/review main.rs"]}));
    assert_eq!(expanded.trim(), "Please review main.rs carefully.");
    let attached = text(json!({"op":"input","parts":["@note.txt","summarize"]}));
    assert!(attached.contains("attached words"), "{attached}");
    assert!(attached.ends_with("summarize"), "{attached}");
    let servers: Value = serde_json::from_str(&text(json!({"op":"mcpServers"}))).unwrap();
    assert_eq!(servers["fixture"]["command"], "fixture-server", "{servers}");
}

#[test]
fn a_request_is_resolved_and_streamed_like_any_other_pi_request() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = thread::spawn(move || {
        loop {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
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
            // Capability probes are not the completion request.
            if !first.starts_with("POST /v1/chat/completions") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                continue;
            }
            let chunk = json!({"id":"x","model":"fixture","choices":[{"index":0,
                "delta":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]});
            let events = format!("data: {chunk}\n\ndata: [DONE]\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            return serde_json::from_slice::<Value>(&body).unwrap();
        }
    });

    let info = bridge(home.path(), &endpoint, &json!({"op":"info"}));
    assert_eq!(info.len(), 1, "{info:?}");
    assert_eq!(info[0]["type"], "info");
    assert_eq!(info[0]["provider"], "ollama");
    assert_eq!(info[0]["model"], "fixture");
    assert!(info[0]["maxOutputTokens"].as_u64().unwrap() > 0);

    let replies = bridge(
        home.path(),
        &endpoint,
        &json!({"op":"stream","request":{"model":"saved|pi:ollama",
            "messages":[{"role":"user","content":"hi"}],"tools":[],"max_output_tokens":64}}),
    );
    assert!(
        replies.contains(&json!({"type":"text","text":"hello"})),
        "{replies:?}"
    );
    assert_eq!(replies.last().unwrap()["type"], "complete");
    let sent = server.join().unwrap();
    // The saved identifier never reaches the provider.
    assert_eq!(sent["model"], "fixture");
    assert_eq!(sent["max_tokens"], 64);
}
