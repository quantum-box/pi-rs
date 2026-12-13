use std::{collections::BTreeMap, time::Duration};

use pi_rs_core::{Error, Model, ModelRequest, ToolDeclaration, ToolSpec};
use pi_rs_ollama::{ChatCompatibility, LlamaTemplateThinking, Ollama};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};

#[tokio::test]
async fn prepared_llama_thinking_rejects_other_request_models_before_dispatch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let compat: ChatCompatibility = serde_json::from_value(json!({
        "thinkingFormat":"chat-template", "chatTemplateKwargs":{"configured":true}
    }))
    .unwrap();
    let explicit = Ollama::new(&endpoint, Some("fixture".into()))
        .unwrap()
        .with_chat_compatibility(compat, Some(true), false, true);
    let settings = [
        (
            "a".into(),
            LlamaTemplateThinking::Effort {
                enabled: true,
                effort: Some("high".into()),
            },
        ),
        (
            "b".into(),
            LlamaTemplateThinking::Effort {
                enabled: true,
                effort: Some("low".into()),
            },
        ),
    ];
    let client = explicit
        .clone()
        .with_llama_template_thinking(BTreeMap::from(settings.clone()));
    let prepared = client.clone().for_request_model("a");
    let unknown = client.clone().for_request_model("unknown");
    let attempted_rebind = prepared
        .clone()
        .with_llama_template_thinking(BTreeMap::from(settings))
        .for_request_model("b");
    let declaration = ToolDeclaration {
        spec: ToolSpec {
            name: "read".into(),
            description: "Read".into(),
            parameters: json!({"type":"object"}),
        },
        constrained_sampling: None,
    };
    let request = |model: &str, tools| ModelRequest {
        model: model.into(),
        messages: Vec::new(),
        tools,
        max_output_tokens: 16,
    };
    let with_tools = |model: &str| request(model, vec![declaration.spec.clone()]);
    let expected_error = |error: Error| {
        assert!(
            matches!(error, Error::Config(message) if message.contains("bound to a different request model"))
        );
    };
    for (bound, model) in [
        (&prepared, "b"),
        (&prepared, "unknown"),
        (&unknown, "a"),
        (&attempted_rebind, "b"),
    ] {
        let plain = timeout(
            Duration::from_secs(3),
            bound.stream(request(model, Vec::new())),
        )
        .await
        .expect("mismatched stream must fail before sending");
        expected_error(plain.err().expect("mismatched stream was accepted"));
        let tools = timeout(
            Duration::from_secs(3),
            bound.stream_detailed_with_tool_declarations(
                uuid::Uuid::nil(),
                uuid::Uuid::nil(),
                "fixture",
                with_tools(model),
                std::slice::from_ref(&declaration),
            ),
        )
        .await
        .expect("mismatched tool stream must fail before sending");
        expected_error(tools.err().expect("mismatched tool stream was accepted"));
    }
    assert!(
        timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );

    let server = tokio::spawn(async move {
        for (model, kwargs, tool_count) in [
            (
                "a",
                json!({"enable_thinking":true,"reasoning_effort":"high"}),
                0,
            ),
            (
                "a",
                json!({"enable_thinking":true,"reasoning_effort":"high"}),
                1,
            ),
            (
                "b",
                json!({"enable_thinking":true,"reasoning_effort":"low"}),
                0,
            ),
            ("unknown", json!({"configured":true}), 0),
            ("b", json!({"configured":true}), 0),
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line, "POST /v1/chat/completions HTTP/1.1\r\n");
            let mut length = None;
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.trim_end().split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-length") {
                    length = Some(value.trim().parse().unwrap());
                }
            }
            let mut body = vec![0; length.unwrap()];
            socket.read_exact(&mut body).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], model);
            assert_eq!(body["chat_template_kwargs"], kwargs);
            assert!(body.get("reasoning_effort").is_none());
            assert_eq!(body["tools"].as_array().map_or(0, Vec::len), tool_count);
            let reply = "data: [DONE]\n\n";
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}", reply.len()).as_bytes()).await.unwrap();
        }
    });
    timeout(Duration::from_secs(8), async {
        drop(
            prepared
                .clone()
                .for_request_model("a")
                .stream(request("a", Vec::new()))
                .await
                .unwrap(),
        );
        drop(
            prepared
                .stream_detailed_with_tool_declarations(
                    uuid::Uuid::nil(),
                    uuid::Uuid::nil(),
                    "fixture",
                    with_tools("a"),
                    std::slice::from_ref(&declaration),
                )
                .await
                .unwrap(),
        );
        for (bound, model) in [
            (client.for_request_model("b"), "b"),
            (unknown, "unknown"),
            (explicit.for_request_model("a"), "b"),
        ] {
            drop(bound.stream(request(model, Vec::new())).await.unwrap());
        }
        server.await.unwrap();
    })
    .await
    .unwrap();
}
