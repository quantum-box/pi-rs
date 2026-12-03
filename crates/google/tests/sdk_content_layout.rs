use pi_rs_core::{ModelToolCallUpdate, SessionBuilder};
use pi_rs_google::Google;
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::Arc,
    time::Duration,
};

async fn run_layout(count: usize, subscribe: bool, with_tool: bool) {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let send = |parts: Vec<Value>| {
            let (mut socket, _) = server.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&socket);
            let mut content_length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; content_length]).unwrap();
            let body = format!(
                "data: {}\n\n",
                json!({"candidates":[{"content":{"parts":parts},"finishReason":"STOP"}]})
            );
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        };
        let mut parts: Vec<_> = (0..count)
            .map(|i| json!({"text":"","thought":i % 2 == 0}))
            .collect();
        if with_tool {
            parts.push(
                json!({"functionCall":{"id":"fixture-call","name":"fixture","args":{"a":1}}}),
            );
            send(parts);
            send(vec![json!({"text":"done"})]);
        } else {
            parts.push(json!({"text":"done"}));
            send(parts);
        }
    });
    let model = Google::new(&endpoint, "test")
        .unwrap()
        .with_context_probe(false);
    let mut session = SessionBuilder::new(Arc::new(model), "gemini-3.5-flash")
        .in_memory()
        .unwrap();
    let mut events = subscribe.then(|| session.subscribe_model_tool_calls());
    let result = tokio::time::timeout(Duration::from_secs(10), session.prompt("hello"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, "done");
    worker.join().unwrap();

    if let Some(events) = &mut events {
        if with_tool {
            let start = events.try_recv().unwrap();
            let delta = events.try_recv().unwrap();
            let end = events.try_recv().unwrap();
            for event in [&start, &delta, &end] {
                assert_eq!(event.request_id, start.request_id);
                assert_eq!((event.index, event.content_index), (0, count as u64));
            }
            assert!(
                matches!(&start.update, ModelToolCallUpdate::Start { id, name }
                if id == "fixture-call" && name == "fixture")
            );
            assert!(
                matches!(&delta.update, ModelToolCallUpdate::Delta { id, name, arguments }
                if id.is_empty() && name.is_empty() && arguments == r#"{"a":1}"#)
            );
            assert!(matches!(&end.update, ModelToolCallUpdate::End { call }
                if call.id == "fixture-call" && call.arguments == r#"{"a":1}"#));
        }
        assert_eq!(
            events.try_recv().unwrap_err(),
            tokio::sync::broadcast::error::TryRecvError::Empty
        );
    }
}

#[tokio::test]
async fn empty_alternating_parts_preserve_answer_with_and_without_a_subscriber() {
    for subscribe in [false, true] {
        run_layout(257, subscribe, false).await;
    }
}

#[tokio::test]
async fn empty_alternating_parts_preserve_tool_positions_across_the_tracking_limit() {
    for count in [255, 256, 257, 1024] {
        for subscribe in [false, true] {
            run_layout(count, subscribe, true).await;
        }
    }
}
