use super::*;
use futures_util::StreamExt;
use rmcp::{
    model::{ClientJsonRpcMessage, ClientRequest, ListToolsRequest},
    service::PeerRequestOptions,
    transport::{
        async_rw::AsyncRwTransport,
        streamable_http_client::{SseError, StreamableHttpPostResponse},
    },
};
use sse_stream::Sse;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::{mpsc, oneshot},
};

struct UiPrompt {
    title: String,
    reply: oneshot::Sender<pi_rs::UiResponse>,
}

struct UiHost(mpsc::UnboundedSender<UiPrompt>);

#[async_trait::async_trait]
impl pi_rs::ToolHost for UiHost {
    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    fn has_ui(&self) -> bool {
        true
    }

    async fn ui(&self, request: pi_rs::UiRequest) -> pi_rs::ExtensionResult<pi_rs::UiResponse> {
        let pi_rs::UiRequest::Editor { title, .. } = request else {
            panic!("unexpected elicitation UI");
        };
        let (reply, response) = oneshot::channel();
        self.0.send(UiPrompt { title, reply }).unwrap();
        Ok(response.await.unwrap())
    }

    async fn call(&self, _: &str, _: Value) -> Outcome {
        panic!("unexpected nested tool call")
    }
}

type HttpReply = oneshot::Sender<StreamableHttpPostResponse>;
type RecordedMessage = (Value, Option<HttpReply>);
type Headers = HashMap<reqwest_mcp::header::HeaderName, reqwest_mcp::header::HeaderValue>;

#[derive(Clone)]
struct HttpPeer(mpsc::UnboundedSender<RecordedMessage>);

impl StreamableHttpClient for HttpPeer {
    type Error = std::io::Error;

    async fn post_message(
        &self,
        _uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session: Option<Arc<str>>,
        _auth: Option<String>,
        headers: Headers,
    ) -> std::result::Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        assert!(session.is_none());
        assert_eq!(
            headers[&reqwest_mcp::header::AUTHORIZATION],
            "Bearer fixture"
        );
        let (reply, response) = oneshot::channel();
        self.0
            .send((serde_json::to_value(message).unwrap(), Some(reply)))
            .unwrap();
        response
            .await
            .map_err(|_| StreamableHttpError::TransportChannelClosed)
    }

    async fn delete_session(
        &self,
        _uri: Arc<str>,
        _session: Arc<str>,
        _auth: Option<String>,
        _headers: Headers,
    ) -> std::result::Result<(), StreamableHttpError<Self::Error>> {
        panic!("stateless fixture must not create an HTTP session");
    }

    async fn get_stream(
        &self,
        _uri: Arc<str>,
        _session: Option<Arc<str>>,
        _last_event: Option<String>,
        _auth: Option<String>,
        _headers: Headers,
    ) -> std::result::Result<
        futures_util::stream::BoxStream<'static, std::result::Result<Sse, SseError>>,
        StreamableHttpError<Self::Error>,
    > {
        panic!("stateless fixture uses only POST response streams");
    }
}

enum Events {
    Stdio(mpsc::UnboundedSender<Value>),
    Http(mpsc::UnboundedSender<Sse>),
}

impl Events {
    fn send(&self, message: Value) {
        match self {
            Self::Stdio(sender) => sender.send(message).unwrap(),
            Self::Http(sender) => sender
                .send(Sse {
                    data: Some(message.to_string()),
                    event: None,
                    id: None,
                    retry: None,
                })
                .unwrap(),
        }
    }
}

struct Wire {
    requests: mpsc::UnboundedReceiver<RecordedMessage>,
    stdio: Option<mpsc::UnboundedSender<Value>>,
}

impl Wire {
    async fn next(&mut self) -> RecordedMessage {
        self.requests.recv().await.expect("peer message")
    }

    fn stream(&self, reply: Option<HttpReply>) -> Events {
        if let Some(reply) = reply {
            let (events, mut rx) = mpsc::unbounded_channel();
            let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx)).map(Ok);
            reply
                .send(StreamableHttpPostResponse::Sse(stream.boxed(), None))
                .unwrap();
            Events::Http(events)
        } else {
            Events::Stdio(self.stdio.as_ref().unwrap().clone())
        }
    }

    fn reply(&self, reply: Option<HttpReply>, response: Value) {
        if let Some(reply) = reply {
            reply
                .send(StreamableHttpPostResponse::Json(
                    serde_json::from_value(response).unwrap(),
                    None,
                ))
                .unwrap();
        } else {
            self.stdio.as_ref().unwrap().send(response).unwrap();
        }
    }

    fn accept(reply: Option<HttpReply>) {
        if let Some(reply) = reply {
            reply.send(StreamableHttpPostResponse::Accepted).unwrap();
        }
    }
}

fn stdio_wire(
    incoming: mpsc::UnboundedSender<RecordedMessage>,
) -> (tokio::io::DuplexStream, mpsc::UnboundedSender<Value>) {
    let (server, client) = tokio::io::duplex(8192);
    let (server_read, mut server_write) = tokio::io::split(server);
    let (outgoing, mut messages) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let mut lines = BufReader::new(server_read).lines();
        while let Some(line) = lines.next_line().await.unwrap() {
            if incoming
                .send((serde_json::from_str(&line).unwrap(), None))
                .is_err()
            {
                break;
            }
        }
    });
    tokio::spawn(async move {
        while let Some(message) = messages.recv().await {
            if server_write
                .write_all(format!("{message}\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
    });
    (client, outgoing)
}

fn elicit(id: Value, title: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{
        "mode":"form","message":title,"requestedSchema":{"type":"object","properties":{}}
    }})
}

fn cancel(id: Value) -> Value {
    json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id}})
}

fn empty_tools(id: &Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":{"tools":[]}})
}

async fn test_directions(http: bool) {
    let (incoming, requests) = mpsc::unbounded_channel();
    let (prompts, mut ui) = mpsc::unbounded_channel();
    let native = NativeClient::default();
    *native.interaction.lock().unwrap() = Some(Interaction {
        host: Arc::new(UiHost(prompts)),
        cancellation: pi_rs::CancellationToken::new(),
    });

    let (stdio_client, stdio) = if http {
        (None, None)
    } else {
        let (client, writer) = stdio_wire(incoming.clone());
        (Some(client), Some(writer))
    };
    let mut wire = Wire { requests, stdio };
    let (server_ready, can_cancel) = oneshot::channel();
    let (change_seen, can_end_subscription) = oneshot::channel();
    let client = async {
        let service = if let Some(io) = stdio_client {
            let io = Mutex::new(Some(io));
            start_stdio_service(native, Protocol::Implicit, Duration::from_secs(5), || {
                let (reader, writer) = tokio::io::split(io.lock().unwrap().take().unwrap());
                Ok((AsyncRwTransport::new(reader, writer), None))
            })
            .await
            .unwrap()
        } else {
            let headers = HashMap::from([(
                reqwest_mcp::header::AUTHORIZATION,
                reqwest_mcp::header::HeaderValue::from_static("Bearer fixture"),
            )]);
            start_http_service(
                native,
                HttpPeer(incoming),
                StreamableHttpClientTransportConfig::with_uri("http://127.0.0.1/mcp")
                    .custom_headers(headers),
                Protocol::Implicit,
                &AtomicU16::new(0),
            )
            .await
            .unwrap()
        };
        let mut subscription = service
            .listen(SubscriptionFilter::builder().tools_list_changed().build())
            .await
            .unwrap();
        assert!(
            matches!(
                subscription.next().await.unwrap(),
                Some(rmcp::model::ServerNotification::ToolListChangedNotification(_))
            ),
            "a noncanonical string cancelled subscription 2"
        );
        assert!(subscription.next().await.unwrap().is_none());
        assert!(matches!(
            subscription.end(),
            Some(rmcp::service::SubscriptionEnd::Cancelled)
        ));
        for _ in 0..3 {
            service.list_tools(None).await.unwrap();
        }
        let handle = service
            .peer()
            .send_cancellable_request(
                ClientRequest::ListToolsRequest(ListToolsRequest::default()),
                PeerRequestOptions::no_options(),
            )
            .await
            .unwrap();
        can_cancel.await.unwrap();
        handle
            .cancel(Some("fixture client cancellation".into()))
            .await
            .unwrap();
        service.list_tools(None).await.unwrap();

        let mut subscription = service
            .listen(SubscriptionFilter::builder().tools_list_changed().build())
            .await
            .unwrap();
        assert!(matches!(
            subscription.next().await.unwrap(),
            Some(rmcp::model::ServerNotification::ToolListChangedNotification(_))
        ));
        change_seen.send(()).unwrap();
        assert!(subscription.next().await.unwrap().is_none());
        assert!(matches!(
            subscription.end(),
            Some(rmcp::service::SubscriptionEnd::Cancelled)
        ));
    };
    let server = async {
        let (init, reply) = wire.next().await;
        assert_eq!(init["method"], "initialize");
        assert_eq!(init["id"], 0);
        wire.reply(
            reply,
            json!({"jsonrpc":"2.0","id":0,"error":{"code":-32601,"message":"stateless only"}}),
        );
        let (discover, reply) = wire.next().await;
        assert_eq!(discover["method"], "server/discover");
        assert_eq!(discover["id"], 1);
        wire.reply(
            reply,
            json!({"jsonrpc":"2.0","id":1,"result":{
                "resultType":"complete","ttlMs":0,"cacheScope":"private",
                "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}
            }}),
        );
        let (subscribe, reply) = wire.next().await;
        assert_eq!(subscribe["method"], "subscriptions/listen");
        assert_eq!(subscribe["id"], 2);
        let subscription = wire.stream(reply);
        let sub_meta = json!({"io.modelcontextprotocol/subscriptionId": 2});
        subscription.send(
            json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged",
            "params":{"notifications":{"toolsListChanged":true},"_meta":sub_meta}}),
        );
        for id in ["02", "+2", "-0"] {
            subscription.send(cancel(json!(id)));
        }
        let mut bad_tag = cancel(json!(2));
        bad_tag["params"]["_meta"] = json!({"io.modelcontextprotocol/subscriptionId": "02"});
        subscription.send(bad_tag);
        let mut bad_id = cancel(json!("02"));
        bad_id["params"]["_meta"] = sub_meta.clone();
        subscription.send(bad_id);
        subscription.send(
            json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed",
            "params":{"_meta":sub_meta}}),
        );
        subscription.send(cancel(json!("2")));

        for id in 3..5 {
            let (list, reply) = wire.next().await;
            assert_eq!(list["method"], "tools/list");
            assert_eq!(list["id"], id);
            wire.reply(reply, empty_tools(&list["id"]));
        }

        let (list, reply) = wire.next().await;
        assert_eq!(list["id"], 5);
        let events = wire.stream(reply);
        events.send(elicit(json!(4), "keep"));
        events.send(elicit(json!(5), "cancel"));
        events.send(elicit(json!("5"), "keep string"));
        events.send(elicit(json!("+5"), "keep sign"));
        events.send(elicit(json!("05"), "keep padding"));
        events.send(elicit(json!(0), "keep numeric zero"));
        events.send(elicit(json!("-0"), "cancel negative zero"));
        let mut pending = HashMap::new();
        for _ in 0..7 {
            let prompt = ui.recv().await.unwrap();
            pending.insert(
                prompt.title.lines().next().unwrap().to_owned(),
                prompt.reply,
            );
        }
        events.send(elicit(json!(5), "duplicate"));
        events.send(cancel(json!(5)));

        let (cancelled, reply) = wire.next().await;
        assert_eq!(cancelled["id"], 5, "{cancelled}");
        assert_eq!(cancelled["result"]["action"], "cancel");
        Wire::accept(reply);
        assert!(pending.remove("cancel").unwrap().is_closed());
        events.send(cancel(json!("-0")));
        let (cancelled, reply) = wire.next().await;
        assert_eq!(cancelled["id"], "-0");
        assert_eq!(cancelled["result"]["action"], "cancel");
        Wire::accept(reply);
        assert!(pending.remove("cancel negative zero").unwrap().is_closed());
        for title in [
            "keep",
            "keep string",
            "keep sign",
            "keep padding",
            "keep numeric zero",
        ] {
            pending
                .remove(title)
                .unwrap()
                .send(pi_rs::UiResponse::Text("{}".into()))
                .unwrap();
        }
        let mut accepted = BTreeSet::new();
        for _ in 0..5 {
            let (response, reply) = wire.next().await;
            assert_eq!(response["result"]["action"], "accept");
            accepted.insert(response["id"].to_string());
            Wire::accept(reply);
        }
        assert_eq!(
            accepted,
            BTreeSet::from([
                "0".into(),
                "4".into(),
                "\"5\"".into(),
                "\"+5\"".into(),
                "\"05\"".into()
            ])
        );
        assert!(ui.try_recv().is_err());
        // The simultaneous outbound tools/list with wire ID 5 still completes.
        events.send(empty_tools(&list["id"]));

        let (request, reply) = wire.next().await;
        assert_eq!(request["id"], 6);
        let events = wire.stream(reply);
        server_ready.send(()).unwrap();
        if let Events::Http(stream) = events {
            // Modern Streamable HTTP cancels the correct response body and
            // does not send a notifications/cancelled POST.
            stream.closed().await;
        } else {
            let (cancelled, _) = wire.next().await;
            assert_eq!(cancelled["method"], "notifications/cancelled");
            assert_eq!(cancelled["params"]["requestId"], 6);
        }
        let (next, reply) = wire.next().await;
        assert_eq!(next["method"], "tools/list");
        assert_eq!(next["id"], 7);
        wire.reply(reply, empty_tools(&next["id"]));

        let (subscribe, reply) = wire.next().await;
        assert_eq!(subscribe["method"], "subscriptions/listen");
        assert_eq!(subscribe["id"], 8);
        let events = wire.stream(reply);
        let sub_meta = json!({"io.modelcontextprotocol/subscriptionId":"8"});
        events.send(
            json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged",
            "params":{"notifications":{"toolsListChanged":true},"_meta":sub_meta}}),
        );
        events.send(cancel(json!("+8")));
        let mut bad_tag = cancel(json!(8));
        bad_tag["params"]["_meta"] = json!({"io.modelcontextprotocol/subscriptionId": "+8"});
        events.send(bad_tag);
        events.send(elicit(json!("8"), "subscription overlap"));
        let prompt = ui.recv().await.unwrap();
        assert!(prompt.title.starts_with("subscription overlap"));
        events.send(cancel(json!("8")));
        let (response, reply) = wire.next().await;
        assert_eq!(response["id"], "8");
        assert_eq!(response["result"]["action"], "cancel");
        assert!(prompt.reply.is_closed());
        Wire::accept(reply);
        events.send(cancel(json!("8"))); // a repeated server-request cancellation
        events.send(
            json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed",
            "params":{"_meta":sub_meta}}),
        );
        can_end_subscription.await.unwrap();
        let mut end = cancel(json!("8"));
        end["params"]["_meta"] = sub_meta;
        events.send(end);
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(client, server);
    })
    .await
    .expect("MCP cancellation fixture timed out");
}

#[tokio::test]
async fn stdio_fallback_keeps_client_and_server_cancellation_ids_separate() {
    test_directions(false).await;
}

#[tokio::test]
async fn http_fallback_keeps_client_and_server_cancellation_ids_separate() {
    test_directions(true).await;
}
