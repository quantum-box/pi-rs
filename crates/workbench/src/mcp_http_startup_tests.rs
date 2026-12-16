use super::*;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};

struct Request {
    stream: BufReader<TcpStream>,
    method: String,
    headers: HashMap<String, String>,
    body: Value,
}

impl Request {
    async fn accept(listener: &TcpListener) -> Self {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        let mut parts = line.split_whitespace();
        let method = parts.next().unwrap().to_owned();
        assert_eq!(parts.next(), Some("/mcp"));
        let mut headers = HashMap::new();
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        let length = headers
            .get("content-length")
            .map_or(0, |value| value.parse().unwrap());
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let body = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        };
        Self {
            stream,
            method,
            headers,
            body,
        }
    }

    async fn send(&mut self, response: &str) {
        self.stream.write_all(response.as_bytes()).await.unwrap();
    }

    fn session(&self) -> Option<&str> {
        self.headers.get("mcp-session-id").map(String::as_str)
    }

    fn check_auth(&self, auth: &str) {
        assert_eq!(self.headers["authorization"], auth);
        assert_eq!(self.headers["x-fixture"], "startup");
    }
}

struct HeaderNotifications {
    response: mpsc::UnboundedReceiver<()>,
    saved: mpsc::UnboundedReceiver<()>,
}

async fn cancelled_attempt<C: StreamableHttpClient + Sync>(
    listener: &TcpListener,
    client: C,
    config: StreamableHttpClientTransportConfig,
    notifications: &mut HeaderNotifications,
    response: Option<(&str, &str)>,
    expected: Option<&str>,
    auth: &str,
) {
    let mut close_startup = None;
    let mut request = {
        let status = AtomicU16::new(0);
        let mut start = std::pin::pin!(start_http_service(
            NativeClient::default(),
            client,
            config,
            Protocol::Implicit,
            &status,
            &mut close_startup,
        ));
        let mut request = tokio::select! {
            request = Request::accept(listener) => request,
            _ = &mut start => panic!("startup ended before the fixture received initialize"),
        };
        assert_eq!(request.method, "POST");
        assert_eq!(request.body["method"], "initialize");
        assert_eq!(request.session(), None);
        request.check_auth(auth);
        if let Some((status, headers)) = response {
            request.send(&format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n{headers}\r\n"
            )).await;
            assert_eq!(notifications.response.recv().await, Some(()));
            if expected.is_some() {
                assert_eq!(notifications.saved.recv().await, Some(()));
            } else {
                assert!(notifications.saved.try_recv().is_err());
            }
        }
        request
    }; // Drop the startup future, as Connection does on interruption.

    let mut close = close_startup.expect("startup cleanup");
    if let Some(id) = expected {
        let mut delete = tokio::select! {
            _ = &mut close => panic!("cleanup finished before DELETE was sent"),
            delete = async {
                assert_eq!(request.stream.read(&mut [0]).await.unwrap(), 0);
                Request::accept(listener).await
            } => delete,
        };
        assert_eq!(delete.method, "DELETE");
        assert_eq!(delete.session(), Some(id));
        assert!(!delete.headers.contains_key("mcp-protocol-version"));
        delete.check_auth(auth);
        assert!(
            futures_util::poll!(&mut close).is_pending(),
            "cleanup must await DELETE"
        );
        delete
            .send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await;
        close.await;
    } else {
        tokio::join!(close, async {
            assert_eq!(request.stream.read(&mut [0]).await.unwrap(), 0);
        });
    }
}

async fn disconnected_body_attempt<C: StreamableHttpClient + Sync>(
    listener: &TcpListener,
    client: C,
    config: StreamableHttpClientTransportConfig,
    notifications: &mut HeaderNotifications,
    auth: &str,
) {
    let mut close_startup = None;
    let status = AtomicU16::new(0);
    let mut start = std::pin::pin!(start_http_service(
        NativeClient::default(),
        client,
        config,
        Protocol::Implicit,
        &status,
        &mut close_startup,
    ));
    let mut initialize = tokio::select! {
        request = Request::accept(listener) => request,
        _ = &mut start => panic!("startup ended before initialize"),
    };
    assert_eq!(initialize.method, "POST");
    assert_eq!(initialize.body["method"], "initialize");
    assert_eq!(initialize.session(), None);
    initialize.check_auth(auth);
    initialize
        .send(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\
             Mcp-Session-Id: fixture-truncated\r\n\r\n{\"jsonrpc\":",
        )
        .await;
    assert_eq!(notifications.response.recv().await, Some(()));
    assert_eq!(notifications.saved.recv().await, Some(()));
    drop(initialize);

    let mut delete = tokio::select! {
        _ = &mut start => panic!("startup reported the body error before sending DELETE"),
        request = Request::accept(listener) => request,
    };
    assert_eq!(delete.method, "DELETE");
    assert_eq!(delete.session(), Some("fixture-truncated"));
    delete.check_auth(auth);
    assert!(futures_util::poll!(&mut start).is_pending());
    delete
        .send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
        .await;
    assert!(start.await.is_err());
}

async fn completed_attempt<C: StreamableHttpClient + Sync>(
    listener: &TcpListener,
    client: C,
    config: StreamableHttpClientTransportConfig,
    auth: &str,
    provisional: bool,
) {
    let mut close_startup = None;
    let status = AtomicU16::new(0);
    let (get_answered, wait_for_get) = oneshot::channel();
    let app = async {
        let native = NativeClient::default();
        let service = if provisional {
            // Let the worker finish its handshake, but leave ownership of the
            // provisional session with the startup tracker.
            let (tracked, close) =
                HttpStartupClient::track(client, config.clone(), Arc::new(Mutex::default()));
            close_startup = Some(close);
            let transport = http_transport(&native, tracked, config);
            native
                .serve_with_lifecycle(transport, Protocol::Implicit.lifecycle())
                .await
                .unwrap()
        } else {
            let service = start_http_service(
                native,
                client,
                config,
                Protocol::Implicit,
                &status,
                &mut close_startup,
            )
            .await
            .unwrap();
            assert!(close_startup.is_none());
            service
        };
        wait_for_get.await.unwrap();
        service.cancel().await.unwrap();
        if let Some(mut close) = close_startup {
            assert!(
                futures_util::poll!(&mut close).is_ready(),
                "cleanup tried a second DELETE after the worker deleted the provisional session"
            );
        }
    };
    let fixture = async {
        let mut initialize = Request::accept(listener).await;
        assert_eq!(initialize.method, "POST");
        assert_eq!(initialize.body["method"], "initialize");
        initialize.check_auth(auth);
        let version = "2025-11-25";
        let body = json!({
            "jsonrpc": "2.0",
            "id": initialize.body["id"],
            "result": {
                "protocolVersion": version,
                "capabilities": {},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        })
        .to_string();
        initialize.send(&format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: fixture-ready\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        )).await;
        let mut initialized = Request::accept(listener).await;
        assert_eq!(initialized.method, "POST");
        assert_eq!(initialized.body["method"], "notifications/initialized");
        assert_eq!(initialized.session(), Some("fixture-ready"));
        initialized
            .send("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        let mut get = Request::accept(listener).await;
        assert_eq!(get.method, "GET");
        assert_eq!(get.session(), Some("fixture-ready"));
        get.send(
            "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
        get_answered.send(()).unwrap();

        let mut delete = Request::accept(listener).await;
        assert_eq!(delete.method, "DELETE");
        assert_eq!(delete.session(), Some("fixture-ready"));
        delete.check_auth(auth);
        assert_eq!(delete.headers["mcp-protocol-version"], version);
        delete
            .send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await;
    };
    tokio::join!(app, fixture);
}

async fn check_attempts<C: StreamableHttpClient + Sync>(
    listener: &TcpListener,
    client: C,
    config: StreamableHttpClientTransportConfig,
    notifications: &mut HeaderNotifications,
    auth: &str,
) {
    for (response, expected) in [
        (None, None),
        (Some(("200 OK", "")), None),
        (
            Some(("401 Unauthorized", "Mcp-Session-Id: fixture-rejected\r\n")),
            None,
        ),
        (
            Some((
                "200 OK",
                "Mcp-Session-Id: fixture-duplicate-a\r\nMcp-Session-Id: fixture-duplicate-b\r\n",
            )),
            None,
        ),
        (
            Some(("200 OK", "Mcp-Session-Id: fixture-first\r\n")),
            Some("fixture-first"),
        ),
        (
            Some(("200 OK", "Mcp-Session-Id: fixture-next\r\n")),
            Some("fixture-next"),
        ),
    ] {
        cancelled_attempt(
            listener,
            client.clone(),
            config.clone(),
            notifications,
            response,
            expected,
            auth,
        )
        .await;
    }
    disconnected_body_attempt(
        listener,
        client.clone(),
        config.clone(),
        notifications,
        auth,
    )
    .await;
    completed_attempt(listener, client.clone(), config.clone(), auth, true).await;
    completed_attempt(listener, client, config, auth, false).await;
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "unexpected additional request after cleanup"
    );
}

async fn check_startup_cleanup(oauth: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (status_sent, response) = mpsc::unbounded_channel();
    let (saved_sent, saved) = mpsc::unbounded_channel();
    let mut notifications = HeaderNotifications { response, saved };
    let client = reqwest_mcp::Client::builder()
        .no_proxy()
        .redirect(reqwest_mcp::redirect::Policy::none())
        .observe_post_status(move |_| {
            let _ = status_sent.send(());
        })
        .observe_initialize_session(reqwest_mcp::Url::parse(&url).unwrap(), move |id| {
            if crate::mcp_lifecycle::observe_initialize_session(id) {
                let _ = saved_sent.send(());
            }
        })
        .build()
        .unwrap();
    let config =
        StreamableHttpClientTransportConfig::with_uri(url.clone()).custom_headers(HashMap::from([
            (
                reqwest_mcp::header::HeaderName::from_static("x-fixture"),
                reqwest_mcp::header::HeaderValue::from_static("startup"),
            ),
        ]));
    if oauth {
        let scratch = tempfile::tempdir().unwrap();
        let mut oauth = crate::mcp_auth::test_oauth_client(
            scratch.path().join("fixture.json"),
            &url,
            &format!("{url}/token"),
        )
        .await;
        oauth.client.http_client = client;
        check_attempts(&listener, oauth, config, &mut notifications, "Bearer old").await;
    } else {
        let mut config = config;
        config.custom_headers.insert(
            reqwest_mcp::header::AUTHORIZATION,
            reqwest_mcp::header::HeaderValue::from_static("Bearer fixture"),
        );
        check_attempts(
            &listener,
            client,
            config,
            &mut notifications,
            "Bearer fixture",
        )
        .await;
    }
}

#[tokio::test]
async fn cancelled_http_initialize_closes_only_the_observed_session() {
    timeout(Duration::from_secs(15), check_startup_cleanup(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn cancelled_oauth_initialize_closes_only_the_observed_session() {
    timeout(Duration::from_secs(15), check_startup_cleanup(true))
        .await
        .unwrap();
}

#[tokio::test]
async fn initialized_http_close_joins_delete_after_response_drain() {
    use tokio::time::{Instant, sleep_until};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = serde_json::from_value(json!({
        "url": format!("http://{}/mcp", listener.local_addr().unwrap()),
        "oauth": false,
    }))
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let (reply_seen, wait_for_reply) = oneshot::channel();
    let (closing, wait_for_close) = oneshot::channel();
    let (delete_released, wait_for_delete) = oneshot::channel();

    let app = async {
        let server = McpExtension::connect("fixture", &config, workspace.path())
            .await
            .unwrap();
        wait_for_reply.await.unwrap();
        closing.send(Instant::now()).unwrap();
        let close = server.close();
        tokio::pin!(close);
        tokio::select! {
            biased;
            result = wait_for_delete => result.unwrap(),
            _ = &mut close => panic!("close returned while DELETE was still pending"),
        }
        close.await;
    };
    let fixture = async {
        let mut initialize = Request::accept(&listener).await;
        assert_eq!(initialize.method, "POST");
        assert_eq!(initialize.body["method"], "initialize");
        let body = json!({
            "jsonrpc": "2.0",
            "id": initialize.body["id"],
            "result": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        })
        .to_string();
        initialize
            .send(&format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: draining\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            ))
            .await;
        let mut initialized = Request::accept(&listener).await;
        assert_eq!(initialized.body["method"], "notifications/initialized");
        initialized
            .send("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        let mut events = Request::accept(&listener).await;
        assert_eq!(events.method, "GET");
        assert_eq!(events.session(), Some("draining"));
        events
            .send(concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                "event: message\ndata: ",
                r#"{"jsonrpc":"2.0","id":"fixture-roots","method":"roots/list","params":{}}"#,
                "\n\n",
            ))
            .await;

        // Keep the reply POST unanswered during rmcp's two-second response drain.
        let reply = Request::accept(&listener).await;
        assert_eq!(reply.method, "POST");
        assert_eq!(reply.body["id"], "fixture-roots");
        assert!(reply.body["result"]["roots"].is_array(), "{:?}", reply.body);
        reply_seen.send(()).unwrap();
        let started = wait_for_close.await.unwrap();
        let mut delete = Request::accept(&listener).await;
        assert_eq!(delete.method, "DELETE");
        assert_eq!(delete.session(), Some("draining"));

        // Cross the old service-level deadline while the worker still owns
        // its DELETE. Its own five-second budget starts after draining.
        sleep_until(started + Duration::from_millis(5_300)).await;
        delete_released.send(()).unwrap();
        delete
            .send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await;
    };

    timeout(Duration::from_secs(20), async {
        tokio::join!(app, fixture);
    })
    .await
    .expect("HTTP shutdown fixture did not settle");
}
