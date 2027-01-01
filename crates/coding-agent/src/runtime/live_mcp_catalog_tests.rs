use super::*;
use clap::Parser;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

async fn wait_for_catalog_polls(catalog: &LiveMcpCatalog) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if catalog
                .startups
                .lock()
                .unwrap()
                .catalog_polls
                .values()
                .all(|poll| poll.task.is_finished())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("finish catalog rechecks");
}

// The fixture has just changed its definitions. Leave its new recheck ready
// for the model or dispatch boundary to adopt.
async fn prepare_catalog_recheck(catalog: &LiveMcpCatalog) {
    wait_for_catalog_polls(catalog).await;
    for server in catalog.servers() {
        let pending = catalog
            .startups
            .lock()
            .unwrap()
            .catalog_polls
            .contains_key(&server.server_name);
        if pending {
            catalog.poll_server(&server);
        }
        catalog.poll_server(&server);
    }
    wait_for_catalog_polls(catalog).await;
}

#[derive(Default)]
struct FixtureChanges {
    hide_old: AtomicBool,
    reject_listing: AtomicBool,
    ineligible: AtomicBool,
    replace_widget: AtomicBool,
    exclusive_session: Option<ExclusiveSession>,
    old_listing_stalled: Option<CancellationToken>,
    old_listing_disconnected: CancellationToken,
}

#[derive(Default)]
struct ExclusiveSession {
    stalled_initialized: Option<CancellationToken>,
    deleting: CancellationToken,
    release_delete: CancellationToken,
    deleted: AtomicBool,
    reinitializing: CancellationToken,
}

async fn reply_to_mcp(
    socket: TcpStream,
    initialized: Arc<std::sync::Mutex<Vec<String>>>,
    changes: Arc<FixtureChanges>,
) -> std::io::Result<()> {
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    if socket.read_line(&mut line).await? == 0 {
        return Ok(());
    }
    let mut request_line = line.split_ascii_whitespace();
    let method = request_line.next().unwrap_or_default().to_owned();
    let path = request_line.next().unwrap_or_default().to_owned();
    let mut length = 0;
    let mut session_id = String::new();
    loop {
        line.clear();
        if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap();
            } else if name.eq_ignore_ascii_case("mcp-session-id") {
                session_id = value.trim().to_owned();
            }
        }
    }
    if let Some(session) = &changes.exclusive_session {
        if method == "DELETE" {
            if session_id == "fixture-old" {
                session.deleting.cancel();
                session.release_delete.cancelled().await;
                session.deleted.store(true, Ordering::SeqCst);
            } else {
                assert_eq!(session_id, "fixture-new");
            }
            return socket
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .await;
        }
        if method == "GET" {
            return socket
                .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
        }
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    let request: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    if request["method"] == "tools/list"
        && path == "/old"
        && let Some(stalled) = &changes.old_listing_stalled
    {
        stalled.cancel();
        // Discovery has to cancel this request before replacing the connection.
        assert_eq!(socket.read(&mut [0; 1]).await?, 0);
        changes.old_listing_disconnected.cancel();
        return Ok(());
    }
    if request["method"] == "tools/list" && changes.reject_listing.load(Ordering::SeqCst) {
        initialized
            .lock()
            .unwrap()
            .push(format!("{path}:list-error"));
        let body = json!({
            "jsonrpc":"2.0",
            "id":request["id"],
            "error":{"code":-32603,"message":"fixture rejected the tool catalog recheck"}
        })
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        );
        return socket.write_all(response.as_bytes()).await;
    }
    if request["method"] == "notifications/initialized"
        && session_id == "fixture-old"
        && let Some(stalled) = changes
            .exclusive_session
            .as_ref()
            .and_then(|session| session.stalled_initialized.as_ref())
    {
        stalled.cancel();
        // Wait for the cancelled HTTP request to close its side of the socket.
        assert_eq!(socket.read(&mut [0; 1]).await?, 0);
        return Ok(());
    }
    let mut session_header = "";
    let result = match request["method"].as_str() {
        Some("initialize") => {
            let replacing = {
                let mut initialized = initialized.lock().unwrap();
                let replacing = !initialized.is_empty();
                initialized.push(path.clone());
                replacing
            };
            if let Some(session) = &changes.exclusive_session {
                if replacing {
                    session.reinitializing.cancel();
                    if !session.deleted.load(Ordering::SeqCst) {
                        return socket
                            .write_all(b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                    session_header = "Mcp-Session-Id: fixture-new\r\n";
                } else {
                    session_header = "Mcp-Session-Id: fixture-old\r\n";
                }
            }
            let capabilities = if matches!(path.as_str(), "/image-resource" | "/exclusion-names")
                || path.starts_with("/link-")
            {
                json!({"tools":{},"resources":{}})
            } else {
                json!({"tools":{}})
            };
            Some(json!({
                "protocolVersion":request["params"]["protocolVersion"],
                "capabilities":capabilities,
                "serverInfo":{"name":"fixture","version":"1"}
            }))
        }
        Some("tools/list") => {
            let schema = if changes.ineligible.load(Ordering::SeqCst) {
                json!({"type":"object","properties":{"payload":{
                    "type":"object","properties":{"$value":{"type":"string"}}
                }}})
            } else {
                json!({"type":"object"})
            };
            let mut tools = vec![json!({"name":"shared","inputSchema":schema})];
            if let Some(name) = match path.as_str() {
                "/docs" => Some("v2😀search"),
                "/docs-v2" => Some("search"),
                _ => None,
            } {
                tools.push(json!({"name":name,"inputSchema":{"type":"object"}}));
            }
            if !changes.hide_old.load(Ordering::SeqCst)
                && let Some(name) = match path.as_str() {
                    "/link-docs" => Some("v2__lookup"),
                    "/link-lookup" => Some("lookup"),
                    _ => None,
                }
            {
                tools.push(json!({"name":name,"inputSchema":{"type":"object"}}));
            }
            let collision = match path.as_str() {
                "/docs" => Some(format!("v2__{}", "a".repeat(60))),
                "/docs-v2" => Some(format!("{}_35d47bf0", "a".repeat(40))),
                _ => None,
            };
            if let Some(name) = collision {
                tools.push(json!({"name":name,"inputSchema":{"type":"object"}}));
            }
            if let Some(name) = match path.as_str() {
                "/search-names" => Some("get_widget"),
                "/search-unicode" => Some("get😀widget"),
                _ => None,
            } {
                tools.push(json!({
                    "name":name,"description":"Fixture","inputSchema":{"type":"object"}
                }));
            }
            if path == "/shared-long-exclusion" {
                tools.push(json!({"name":"get-widget","inputSchema":{"type":"object"}}));
                if !changes.hide_old.load(Ordering::SeqCst) {
                    let name = if changes.replace_widget.load(Ordering::SeqCst) {
                        "get.widget"
                    } else {
                        "get_widget"
                    };
                    tools.push(json!({"name":name,"inputSchema":{"type":"object"}}));
                }
            }
            if path == "/exclusion-names" {
                tools.extend(
                    ["A😀B", "A__B", "read😀resource"]
                        .map(|name| json!({"name":name,"inputSchema":{"type":"object"}})),
                );
                if changes.hide_old.load(Ordering::SeqCst) {
                    tools.push(json!({"name":"A_B","inputSchema":{"type":"object"}}));
                }
            }
            if path == "/gone" {
                tools.push(json!({"name":"legacy😀name","inputSchema":{"type":"object"}}));
            }
            if path == "/schemas" {
                tools.extend([
                    json!({"name":"late","inputSchema":schema}),
                    json!({"name":"eligible","inputSchema":{"type":"object"}}),
                    json!({"name":"hidden_bad","inputSchema":schema}),
                ]);
            }
            if path != "/old" || !changes.hide_old.load(Ordering::SeqCst) {
                tools.push(
                    json!({"name":path.trim_start_matches('/'),"inputSchema":{"type":"object"}}),
                );
            }
            Some(json!({"tools":tools}))
        }
        Some("resources/read") if path == "/image-resource" => {
            assert_eq!(request["params"]["uri"], "mock://image");
            Some(json!({
                "contents":[{"uri":"mock://image","mimeType":"image/png","blob":"YQ=="}]
            }))
        }
        Some("tools/call") if path.starts_with("/link-") => Some(json!({
            "content":[{"type":"resource_link","uri":"mock://notes","name":"Notes"}]
        })),
        Some("tools/call") => {
            initialized.lock().unwrap().push(format!("{path}:call"));
            Some(json!({
                "content":[],
                "structuredContent":{"received":request["params"]["arguments"]}
            }))
        }
        _ => None,
    };
    let (status, body) = match result {
        Some(result) => (
            "200 OK",
            json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string(),
        ),
        None => ("202 Accepted", String::new()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\n{session_header}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    socket.write_all(response.as_bytes()).await
}

fn serve_mcp_fixture(
    listener: TcpListener,
    events: Arc<std::sync::Mutex<Vec<String>>>,
    changes: Arc<FixtureChanges>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let events = events.clone();
            let changes = changes.clone();
            tokio::spawn(async move {
                let _ = reply_to_mcp(socket, events, changes).await;
            });
        }
    })
}

#[tokio::test]
async fn live_mcp_catalog_connects_replaces_and_retires_declared_tools() {
    struct Owner;
    impl pi_rs::Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let initialized = Arc::new(std::sync::Mutex::new(Vec::new()));
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, initialized.clone(), changes.clone());

    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let mut registry = Registry::default();
    registry.register(Arc::new(Owner)).unwrap();
    let server = |name: &str| pi_rs::McpServerDeclaration {
        name: "sample".into(),
        config: json!({"url":format!("{url}/{name}"),"oauth":false,"exposure":"direct"}),
    };

    use pi_rs::RegistryRefresher as _;
    let scenario = async {
        assert!(catalog.refresh(&registry).await.unwrap().is_none());
        catalog.first_model_wait_deadline(Duration::from_secs(8));
        registry
            .register_mcp_server("fixture-owner", server("old"))
            .unwrap();
        let updated = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(updated.has_tool("mcp__sample__old"));
        let old_connection = catalog.servers()[0].clone();
        let old_namespace = old_connection.startup_namespace().unwrap().clone();
        assert!(
            catalog
                .ready_tool_namespace(&registry, &old_namespace)
                .unwrap()
                .unwrap()
                .registry
                .has_tool("mcp__sample__shared")
        );
        assert!(updated.has_tool("mcp__sample__shared"));
        changes.hide_old.store(true, Ordering::SeqCst);
        let reused = catalog.refresh(&updated).await.unwrap().unwrap();
        assert!(reused.registry.has_tool("mcp__sample__old"));
        wait_for_catalog_polls(&catalog).await;

        let mut updated = catalog
            .refresh_for_dispatch(&reused.registry)
            .await
            .unwrap()
            .unwrap()
            .registry;
        assert!(!updated.has_tool("mcp__sample__old"));
        assert!(updated.has_tool("mcp__sample__shared"));

        // The caller still holds the pre-refresh registry and startup handle.
        let resolved = catalog
            .ready_tool_namespace(&reused.registry, &old_namespace)
            .unwrap()
            .expect("the refreshed server retains its startup namespace");
        assert_eq!(
            resolved.registry.callable_tool_names(),
            ["mcp__sample__shared"]
        );

        updated
            .register_mcp_server("fixture-owner", server("new"))
            .unwrap();
        let dispatch = catalog
            .refresh_for_dispatch(&updated)
            .await
            .unwrap()
            .unwrap();
        assert!(!dispatch.registry.has_tool("mcp__sample__shared"));
        assert!(old_connection.is_retired());
        let original_tool = old_connection
            .tools()
            .into_iter()
            .find(|tool| tool.spec().name == "mcp__sample__shared")
            .unwrap();
        let outcome = original_tool
            .invoke(
                json!({}),
                pi_rs::ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: CancellationToken::new(),
                },
            )
            .await;
        assert!(outcome.is_error());
        assert_eq!(*initialized.lock().unwrap(), ["/old"]);
        let mut updated = catalog.refresh(&updated).await.unwrap().unwrap().registry;
        assert!(!updated.has_tool("mcp__sample__old"));
        assert!(updated.has_tool("mcp__sample__new"));
        assert!(updated.has_tool("mcp__sample__shared"));
        assert!(old_connection.is_retired());
        assert!(
            catalog
                .ready_tool_namespace(&registry, &old_namespace)
                .unwrap()
                .is_none()
        );
        assert!(
            catalog
                .wait_for_tool_namespace(&registry, &old_namespace)
                .await
                .err()
                .unwrap()
                .contains("no longer available")
        );

        assert!(updated.unregister_mcp_server("fixture-owner", "sample"));
        let removed = catalog.refresh(&updated).await.unwrap().unwrap();
        assert!(!removed.registry.has_tool("mcp__sample__new"));
        assert!(catalog.servers().is_empty());
        // The caller may still hold a stale registry from a previous turn.
        let stale = catalog.refresh(&updated).await.unwrap().unwrap();
        assert!(!stale.registry.has_tool("mcp__sample__new"));
        assert_eq!(*initialized.lock().unwrap(), ["/old", "/new"]);
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn live_mcp_catalog_keeps_published_tools_when_a_recheck_fails() {
    use pi_rs::{Message, ModelEvent, RegistryRefresher as _, SessionBuilder};

    const TOOL: &str = "mcp__sample__old";

    struct FixtureModel;

    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: pi_rs::ModelRequest) -> Result<pi_rs::ModelStream> {
            assert!(request.tools.iter().any(|tool| tool.name == TOOL));
            let mut events = Vec::new();
            let calls = if let Some(Message::Tool {
                content, is_error, ..
            }) = request
                .messages
                .iter()
                .find(|message| matches!(message, Message::Tool { .. }))
            {
                assert!(
                    !is_error && content.contains("catalog fallback"),
                    "{content}"
                );
                events.push(Ok(ModelEvent::Text("done".into())));
                vec![]
            } else {
                vec![pi_rs::ToolCall {
                    id: "published-tool".into(),
                    name: TOOL.into(),
                    arguments: json!({"value":"catalog fallback"}).to_string(),
                }]
            };
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/old", listener.local_addr().unwrap());
    let trace = Arc::new(std::sync::Mutex::new(Vec::new()));
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, trace.clone(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();

    let scenario = async {
        let config = serde_json::from_value(json!({
            "url":url,"oauth":false,"exposure":"direct"
        }))
        .unwrap();
        let server = Arc::new(
            McpExtension::connect("sample", &config, workspace.path())
                .await
                .unwrap(),
        );
        let mut registry = Registry::default();
        registry.register(server.clone()).unwrap();
        let catalog = Arc::new(LiveMcpCatalog {
            args,
            builtin_tool_search: false,
            resources: Default::default(),
            configured_namespaces: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                installed_ids: [server.id().to_owned()].into(),
                servers: vec![server],
                declarations: Default::default(),
            }),
            startups: Default::default(),
            allow_background: true,
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        registry.set_refresher(catalog.clone());
        let mut session = SessionBuilder::new(Arc::new(FixtureModel), "fixture")
            .registry(registry.clone())
            .limits(Limits {
                model_timeout: Duration::from_secs(5),
                ..Limits::default()
            })
            .in_memory()
            .unwrap();

        changes.reject_listing.store(true, Ordering::SeqCst);
        assert_eq!(
            session.prompt("Use the published tool").await.unwrap(),
            "done"
        );
        wait_for_catalog_polls(&catalog).await;
        {
            let trace = trace.lock().unwrap();
            assert_eq!(trace.first().unwrap(), "/old");
            assert!(trace.iter().any(|entry| entry == "/old:call"), "{trace:?}");
            assert!(
                trace.iter().any(|entry| entry == "/old:list-error"),
                "{trace:?}"
            );
        }

        changes.hide_old.store(true, Ordering::SeqCst);
        changes.reject_listing.store(false, Ordering::SeqCst);
        prepare_catalog_recheck(&catalog).await;
        let updated = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(!updated.has_tool(TOOL));
        assert!(updated.has_tool("mcp__sample__shared"));
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(10), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn live_mcp_catalog_waits_for_session_close_before_reregistering() {
    for allow_background in [true, false] {
        check_reregister_waits_for_close(allow_background, false).await;
    }
}

#[tokio::test]
async fn live_mcp_catalog_waits_for_withdrawn_namespace_under_its_new_spelling() {
    for allow_background in [true, false] {
        check_reregister_waits_for_close(allow_background, true).await;
    }
}

async fn check_reregister_waits_for_close(allow_background: bool, rename: bool) {
    struct Owner;
    impl pi_rs::Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/exclusive", listener.local_addr().unwrap());
    let initialized = Arc::new(std::sync::Mutex::new(Vec::new()));
    let changes = Arc::new(FixtureChanges {
        exclusive_session: Some(ExclusiveSession::default()),
        ..Default::default()
    });
    let peer = serve_mcp_fixture(listener, initialized.clone(), changes.clone());
    let session = changes.exclusive_session.as_ref().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let register = |registry: &mut Registry, name: &str, timeout: u64| {
        registry
            .register_mcp_server(
                "fixture-owner",
                pi_rs::McpServerDeclaration {
                    name: name.into(),
                    config: json!({
                        "url":url,"oauth":false,"exposure":"direct","timeout":timeout
                    }),
                },
            )
            .unwrap();
    };

    use pi_rs::RegistryRefresher as _;
    let scenario = async {
        let mut registry = Registry::default();
        registry.register(Arc::new(Owner)).unwrap();
        register(&mut registry, "sample-old", 3);
        registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        if allow_background {
            catalog.next_startup().await;
            registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        }
        let old_tool = "mcp__sample_old__exclusive";
        assert!(registry.has_tool(old_tool));
        let old = catalog.servers()[0].clone();

        let replacement_name = if rename {
            assert!(registry.unregister_mcp_server("fixture-owner", "sample-old"));
            registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
            assert!(!registry.has_tool(old_tool));
            "sample_old"
        } else {
            "sample-old"
        };
        register(&mut registry, replacement_name, 4);
        let (update, ()) = tokio::join!(catalog.refresh(&registry), async {
            session.deleting.cancelled().await;
            assert!(old.is_retired());
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(250),
                    session.reinitializing.cancelled(),
                )
                .await
                .is_err(),
                "replacement initialized while the old DELETE response was held"
            );
            session.release_delete.cancel();
        });
        registry = update.unwrap().unwrap().registry;
        if allow_background {
            assert!(!registry.has_tool(old_tool));
            catalog.next_startup().await;
            registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        }
        let connected = catalog.servers();
        assert_eq!(connected.len(), 1);
        let replacement = &connected[0];
        assert_eq!(replacement.server_name, replacement_name);
        assert!(!old.shares_connection(replacement));
        let (name, _, _) = replacement
            .model_content_tools()
            .find(|(_, member, _)| *member == "exclusive")
            .unwrap();
        assert!(registry.has_tool(name));
        assert_eq!(registry.has_tool(old_tool), !rename);
        assert_eq!(*initialized.lock().unwrap(), ["/exclusive", "/exclusive"]);
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(8), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn manager_reconnect_publishes_the_updated_registration() {
    struct Owner;
    impl pi_rs::Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }
    }
    use pi_rs::RegistryRefresher as _;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        configured_namespaces: Default::default(),
        resources: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: vec![],
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let name = format!("manager_{}", uuid::Uuid::new_v4().simple());
    let register = |registry: &mut Registry, path: &str| {
        let config = json!({"url":format!("{url}/{path}"),"oauth":false,"exposure":"direct"});
        registry
            .register_mcp_server(
                "fixture-owner",
                pi_rs::McpServerDeclaration {
                    name: name.clone(),
                    config: config.clone(),
                },
            )
            .unwrap();
        serde_json::from_value(config).unwrap()
    };

    let scenario = async {
        let mut registry = Registry::default();
        registry.register(Arc::new(Owner)).unwrap();
        let _: pi_rs_coding_agent::mcp::ServerConfig = register(&mut registry, "old");
        catalog.first_model_wait_deadline(Duration::from_secs(5));
        registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        let old_tool = format!("mcp__{name}__old");
        assert!(registry.has_tool(&old_tool));

        let config = register(&mut registry, "new");
        // The manager sees the new declaration before the next model refresh.
        assert!(
            catalog
                .publish_startups(&registry, false)
                .await
                .unwrap()
                .is_none()
        );
        catalog.queue_manager_reconnect(
            &catalog.args,
            &name,
            &config,
            &registry.registered_mcp_servers(),
        );
        let update = match catalog.publish_startups(&registry, false).await.unwrap() {
            Some(update) => update,
            None => {
                assert_eq!(
                    catalog.startups.lock().unwrap().status(&name),
                    Some("connecting")
                );
                catalog.next_startup().await;
                catalog
                    .publish_startups(&registry, false)
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        assert!(!update.registry.has_tool(&old_tool));
        assert!(update.registry.has_tool(&format!("mcp__{name}__new")));
        assert!(
            catalog
                .publish_startups(&update.registry, false)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(catalog.current_servers(&update.registry).len(), 1);
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(8), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn live_mcp_catalog_keeps_tool_names_with_their_owners_across_servers() {
    check_live_mcp_tool_name_owners(false).await;
}

#[tokio::test]
async fn live_mcp_catalog_keeps_tool_names_when_a_server_joins_in_background() {
    check_live_mcp_tool_name_owners(true).await;
}

async fn check_live_mcp_tool_name_owners(allow_background: bool) {
    use pi_rs::RegistryRefresher as _;

    const PLAIN: &str = "mcp__docs__v2__search";
    const ALIAS: &str = "mcp__docs__v2__search_2c9336d2";
    const EXTENSION_TOOL: &str = "mcp__docs__v2__shared";
    const SHARED_ALIAS: &str = "mcp__docs__v2__shared_0b62d739";
    const SIBLING: &str = "mcp__docs__v2__docs_v2";

    let published_hash = format!("mcp__docs__v2__{}_35d47bf0", "a".repeat(40));
    let late_alias = format!("mcp__docs__v2__{}_626ac1d2", "a".repeat(40));

    struct Owner;
    #[async_trait::async_trait]
    impl pi_rs::Tool for Owner {
        fn spec(&self) -> pi_rs::ToolSpec {
            pi_rs::ToolSpec {
                name: EXTENSION_TOOL.into(),
                description: "Existing extension tool".into(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: serde_json::Value, _: pi_rs::ToolContext) -> pi_rs::Outcome {
            pi_rs::Outcome::Succeeded("extension tool".into())
        }
    }
    impl Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }

        fn tools(&self) -> Vec<Arc<dyn pi_rs::Tool>> {
            vec![Arc::new(Owner)]
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let docs = || pi_rs::McpServerDeclaration {
        name: "docs".into(),
        config: json!({"url":format!("{url}/docs"),"oauth":false,"exposure":"direct"}),
    };
    let docs_v2 = || pi_rs::McpServerDeclaration {
        name: "docs__v2".into(),
        config: json!({
            "url":format!("{url}/docs-v2"),"oauth":false,"exposure":"direct",
            "toolExposure":{"search":"deferred"}
        }),
    };

    async fn refresh_ready(catalog: &LiveMcpCatalog, registry: &Registry) -> Registry {
        let registry = catalog.refresh(registry).await.unwrap().unwrap().registry;
        catalog
            .wait_for_startups(&registry, Duration::from_secs(5))
            .await;
        match catalog.publish_startups(&registry, false).await.unwrap() {
            Some(update) => update.registry,
            None => registry,
        }
    }

    let scenario = async {
        let mut registry = Registry::default();
        registry.register(Arc::new(Owner)).unwrap();
        registry
            .register_mcp_server("fixture-owner", docs())
            .unwrap();
        // Publish the first owner before declaring the late server.
        registry = refresh_ready(&catalog, &registry).await;
        assert!(registry.has_tool(PLAIN));
        assert!(registry.has_tool(&published_hash));
        assert!(!registry.has_tool(ALIAS));
        let first_snapshot = catalog.servers()[0].clone();
        registry
            .register_mcp_server("fixture-owner", docs_v2())
            .unwrap();
        let in_flight = registry.clone();
        let registry = refresh_ready(&catalog, &registry).await;
        wait_for_catalog_polls(&catalog).await;
        let registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        if allow_background {
            let current = catalog
                .servers()
                .into_iter()
                .find(|server| server.server_name == "docs")
                .unwrap();
            assert!(first_snapshot.shares_connection(&current));
            assert!(!Arc::ptr_eq(&first_snapshot, &current));
            let dispatch = catalog
                .refresh_for_dispatch(&in_flight)
                .await
                .unwrap()
                .unwrap()
                .registry;
            assert!(dispatch.has_tool(&published_hash));
            assert!(!dispatch.has_tool(&late_alias));
            assert!(!dispatch.has_tool(SIBLING));
        }
        for (name, owner) in [(&published_hash, "mcp-docs"), (&late_alias, "mcp-docs__v2")] {
            assert_eq!(registry.registered_tool(name).unwrap().extension_id, owner);
        }
        assert_eq!(
            registry.registered_tool(PLAIN).unwrap().extension_id,
            "mcp-docs"
        );
        assert_eq!(
            registry
                .registered_tool(EXTENSION_TOOL)
                .unwrap()
                .extension_id,
            "fixture-owner"
        );
        for name in [ALIAS, SHARED_ALIAS, SIBLING] {
            assert_eq!(
                registry.registered_tool(name).unwrap().extension_id,
                "mcp-docs__v2"
            );
        }
        let mut registry = catalog
            .refresh_for_dispatch(&registry)
            .await
            .unwrap()
            .unwrap()
            .registry;
        assert!(registry.has_tool(ALIAS));
        let servers = catalog.servers();
        for (allow, denied) in [
            (PLAIN, ALIAS),
            (ALIAS, PLAIN),
            (EXTENSION_TOOL, SHARED_ALIAS),
            (published_hash.as_str(), late_alias.as_str()),
        ] {
            let mut args = catalog.args.clone();
            args.tools = Some(format!("codemode,{allow}"));
            let (selection, _, _) = tool_discovery(&args, &registry, &servers, &[]).unwrap();
            assert!(selection.includes(allow) && selection.callable(allow));
            assert!(!selection.includes(denied) && !selection.callable(denied));
            args.tools = None;
            args.exclude_tools = Some(allow.to_owned());
            let (selection, _, _) = tool_discovery(&args, &registry, &servers, &[]).unwrap();
            assert!(!selection.callable(allow));
            assert!(selection.callable(denied));
        }
        let server = catalog
            .servers()
            .into_iter()
            .find(|server| server.server_name == "docs__v2")
            .unwrap();
        let deferred = server.deferred_tools();
        assert_eq!(deferred.len(), 1);
        assert_eq!(deferred[0].name, ALIAS);
        assert_eq!(
            server
                .tools()
                .into_iter()
                .find(|tool| tool.spec().name == ALIAS)
                .unwrap()
                .script_tool_namespace()
                .as_deref(),
            Some("mcp__docs__v2")
        );

        assert!(registry.unregister_mcp_server("fixture-owner", "docs"));
        assert!(registry.unregister_mcp_server("fixture-owner", "docs__v2"));
        let mut registry = refresh_ready(&catalog, &registry).await;
        assert!(!registry.has_tool(PLAIN));
        assert!(!registry.has_tool(ALIAS));

        registry
            .register_mcp_server("fixture-owner", docs_v2())
            .unwrap();
        let mut registry = refresh_ready(&catalog, &registry).await;
        assert!(registry.has_tool(ALIAS));
        assert!(!registry.has_tool(PLAIN));
        assert!(registry.has_tool(&late_alias));
        assert!(!registry.has_tool(&published_hash));
        registry
            .register_mcp_server("fixture-owner", docs())
            .unwrap();
        let registry = refresh_ready(&catalog, &registry).await;
        assert_eq!(
            registry.registered_tool(PLAIN).unwrap().extension_id,
            "mcp-docs"
        );
        assert_eq!(
            registry.registered_tool(ALIAS).unwrap().extension_id,
            "mcp-docs__v2"
        );
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn live_mcp_catalog_retires_an_unfinished_registration_before_replacement() {
    struct Owner;
    impl pi_rs::Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }
    }
    use pi_rs::RegistryRefresher as _;

    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pending_url = format!("http://{}/pending", stalled.local_addr().unwrap());
    let (initialized, initializing) = tokio::sync::oneshot::channel();
    let stalled_peer = tokio::spawn(async move {
        let (mut socket, _) = stalled.accept().await.unwrap();
        assert!(socket.read(&mut [0; 1024]).await.unwrap() > 0);
        initialized.send(()).unwrap();
        // Keep initialize pending until the registration is withdrawn.
        std::future::pending::<()>().await;
        drop(socket);
    });

    let ready = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ready_url = format!("http://{}/replacement", ready.local_addr().unwrap());
    let ready_peer = serve_mcp_fixture(ready, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let register = |registry: &mut Registry, url: String, exposure: &str| {
        registry
            .register_mcp_server(
                "fixture-owner",
                pi_rs::McpServerDeclaration {
                    name: "sample".into(),
                    config: json!({"url":url,"oauth":false,"exposure":exposure}),
                },
            )
            .unwrap();
    };

    let scenario = async {
        let mut registry = Registry::default();
        registry.register(Arc::new(Owner)).unwrap();
        register(&mut registry, pending_url, "codemode");
        let registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(!registry.has_tool("mcp__sample__pending"));
        initializing.await.unwrap();
        assert_eq!(
            catalog.startups.lock().unwrap().status("sample"),
            Some("connecting")
        );

        let obsolete = catalog.startups.lock().unwrap().pending["sample"]
            .namespace
            .clone();
        let mut replacement = registry.clone();
        register(&mut replacement, ready_url, "direct");
        let (wait, ()) = tokio::join!(
            catalog.wait_for_tool_namespace(&registry, &obsolete),
            async {
                assert!(
                    catalog
                        .refresh_for_dispatch(&replacement)
                        .await
                        .unwrap()
                        .is_none()
                );
                assert!(catalog.startup_rows().is_empty());
            },
        );
        assert!(wait.err().unwrap().contains("no longer available"));

        catalog.first_model_wait_deadline(Duration::from_secs(8));
        let updated = catalog
            .refresh(&replacement)
            .await
            .unwrap()
            .unwrap()
            .registry;
        assert!(
            catalog
                .ready_tool_namespace(&updated, &obsolete)
                .unwrap()
                .is_none()
        );
        assert!(!updated.has_tool("mcp__sample__pending"));
        assert!(updated.has_tool("mcp__sample__replacement"));
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(8), scenario).await;
    stalled_peer.abort();
    ready_peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn codemode_pending_mcp_dispatches_through_hooks_and_survives_next_script() {
    verify_pending_mcp_dispatch(true).await;
}

#[tokio::test]
async fn codemode_pending_mcp_stays_script_only_without_tool_search() {
    verify_pending_mcp_dispatch(false).await;
}

async fn verify_pending_mcp_dispatch(builtin_tool_search: bool) {
    use pi_rs::{
        Decision, ExtensionState, LifecycleEvent, Message, ModelEvent, ModelRequest, ModelStream,
        Outcome, RegistryRefresher as _, SessionBuilder, Tool, ToolCall, ToolContext, ToolHost,
        ToolSpec,
    };
    use serde_json::Value;
    use std::sync::Mutex;
    use tokio::sync::Notify;

    const REMOTE: &str = "mcp__slow_docs__shared";
    const EXCLUDED: &str = "mcp__slow_docs__legacy__name";

    #[derive(Default)]
    struct Fixture {
        release: Arc<Notify>,
        lifecycle: Mutex<Vec<&'static str>>,
    }

    #[async_trait::async_trait]
    impl Extension for Fixture {
        fn id(&self) -> &str {
            "codemode"
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![
                Arc::new(Script(Some(self.release.clone()))),
                Arc::new(Script(None)),
            ]
        }
        async fn tool_call(
            &self,
            name: &str,
            args: &mut Value,
            _: &ToolContext,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<Decision> {
            if name == REMOTE {
                if args["deny"] == true {
                    return Ok(Decision::Deny("fixture denial".into()));
                }
                args["allowed"] = json!("hook");
            }
            Ok(Decision::Allow)
        }
        fn handles_tool_result(&self) -> bool {
            true
        }
        async fn tool_result(
            &self,
            call: &ToolCall,
            outcome: &Outcome,
            _: &ToolContext,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<Option<Outcome>> {
            if call.name == REMOTE && !outcome.is_error() {
                assert!(outcome.tool_content().contains("hook"));
                return Ok(Some(Outcome::Succeeded("transformed".into())));
            }
            Ok(None)
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_tool_execution_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &LifecycleEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<()> {
            match event {
                LifecycleEvent::ToolExecutionStart {
                    tool_name,
                    parent_tool_call_id,
                    ..
                } if tool_name == REMOTE && parent_tool_call_id.is_some() => {
                    assert!(matches!(
                        parent_tool_call_id.as_deref(),
                        Some("script" | "again")
                    ));
                    self.lifecycle.lock().unwrap().push("start");
                }
                LifecycleEvent::ToolExecutionEnd {
                    tool_name,
                    parent_tool_call_id,
                    ..
                } if tool_name == REMOTE && parent_tool_call_id.is_some() => {
                    assert!(matches!(
                        parent_tool_call_id.as_deref(),
                        Some("script" | "again")
                    ));
                    self.lifecycle.lock().unwrap().push("end");
                }
                _ => {}
            }
            Ok(())
        }
    }

    struct Script(Option<Arc<Notify>>);

    #[async_trait::async_trait]
    impl Tool for Script {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: if self.0.is_some() {
                    "codemode"
                } else {
                    "ready"
                }
                .into(),
                description: "Fixture tool".into(),
                parameters: json!({"type":"object"}),
            }
        }
        fn reaches_tools(&self) -> bool {
            self.0.is_some()
        }
        fn resolves_pending_tool_namespaces(&self) -> bool {
            self.0.is_some()
        }
        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("ready".into())
        }
        async fn invoke_with_host(
            &self,
            args: Value,
            context: ToolContext,
            state: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> Outcome {
            let Some(release) = &self.0 else {
                return self.invoke_with_state(args, context, state).await;
            };
            let namespaces = host.pending_tool_namespaces();
            assert_eq!(namespaces.len(), 2);
            let target = namespaces
                .iter()
                .find(|namespace| namespace.name == "mcp__slow_docs")
                .unwrap();
            assert_eq!(target.aliases, ["slow-docs"]);
            let blocked = namespaces
                .iter()
                .find(|namespace| namespace.name == "mcp__blocked")
                .unwrap();
            if args["again"] == true {
                let ready = host.ready_tool_namespace(target).unwrap().unwrap();
                assert_eq!(ready.tools.len(), 1);
                assert_eq!(ready.tools[0].name, REMOTE);
                assert!(host.ready_tool_namespace(blocked).unwrap().is_none());
                assert_eq!(
                    host.call_pending_tool(target, "shared", json!({}), context.cancellation)
                        .await,
                    Outcome::Succeeded("transformed".into())
                );
                return Outcome::Succeeded("reused".into());
            }
            assert!(host.ready_tool_namespace(target).unwrap().is_none());
            let (catalog, result, ()) = tokio::join!(
                host.wait_for_tool_namespace(target, context.cancellation.clone()),
                host.call_pending_tool(target, "SHARED", json!({}), context.cancellation.clone()),
                async {
                    assert_eq!(
                        host.call("ready", json!({})).await,
                        Outcome::Succeeded("ready".into())
                    );
                    assert!(host.ready_tool_namespace(blocked).unwrap().is_none());
                    release.notify_one();
                },
            );
            let catalog = catalog.unwrap();
            assert_eq!(
                catalog
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                [REMOTE]
            );
            assert!(catalog.output_schemas.contains_key(REMOTE));
            assert_eq!(result, Outcome::Succeeded("transformed".into()));
            assert!(host.ready_tool_namespace(blocked).unwrap().is_none());
            let excluded = host
                .call_pending_tool_exact(target, EXCLUDED, json!({}), context.cancellation.clone())
                .await;
            assert!(matches!(
                excluded,
                Outcome::Skipped(reason)
                    if reason == format!("mcp__slow_docs has no callable tool named {EXCLUDED}")
            ));
            let denied = host
                .call_pending_tool(
                    target,
                    "shared",
                    json!({"deny":true}),
                    context.cancellation.clone(),
                )
                .await;
            assert!(matches!(denied, Outcome::Skipped(reason) if reason == "fixture denial"));
            let hidden = host
                .call_pending_tool(target, "gone", json!({}), context.cancellation)
                .await;
            assert!(
                matches!(hidden, Outcome::Skipped(reason) if reason.contains("no callable tool"))
            );
            Outcome::Succeeded("checked".into())
        }
    }

    struct FixtureModel;
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert!(request.tools.iter().any(|tool| tool.name == "codemode"));
            // Even after a script installs the tool, the model must not see it
            // without a tool_search result authorizing its declaration.
            assert!(!request.tools.iter().any(|tool| tool.name == REMOTE));
            let mut events = Vec::new();
            let calls = if request.messages.iter().any(|message| {
                matches!(
                    message, Message::Tool { call_id, content, is_error: false, .. }
                        if call_id == "script" && content == "checked"
                )
            }) {
                assert!(request.messages.iter().any(|message| matches!(
                    message, Message::Tool { call_id, content, is_error: false, .. }
                        if call_id == "again" && content == "reused"
                )));
                assert!(request.messages.iter().any(|message| matches!(
                    message, Message::Tool { call_id, content, is_error: true, .. }
                        if call_id == "guessed" && content.contains("not registered or advertised")
                )));
                events.push(Ok(ModelEvent::Text("done".into())));
                vec![]
            } else {
                [
                    ("script", "codemode", json!({})),
                    ("again", "codemode", json!({"again":true})),
                    ("guessed", REMOTE, json!({})),
                ]
                .map(|(id, name, arguments)| ToolCall {
                    id: id.into(),
                    name: name.into(),
                    arguments: arguments.to_string(),
                })
                .to_vec()
            };
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_url = format!("http://{}/gone", target.local_addr().unwrap());
    let blocked_url = format!("http://{}/blocked", blocked.local_addr().unwrap());
    let fixture = Arc::new(Fixture::default());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let peer = tokio::spawn({
        let release = fixture.release.clone();
        let requests = requests.clone();
        async move {
            release.notified().await;
            let changes = Arc::new(FixtureChanges::default());
            while let Ok((socket, _)) = target.accept().await {
                let _ = reply_to_mcp(socket, requests.clone(), changes.clone()).await;
            }
        }
    });

    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from([
        "pi",
        "--offline",
        "--no-trust",
        "--tools",
        "+codemode",
        "--exclude-tools",
        "mcp__slow_docs__legacy_name",
    ])
    .unwrap();
    args.workspace = workspace.path().into();
    let catalog = Arc::new(LiveMcpCatalog {
        args,
        builtin_tool_search,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    });

    let scenario = async {
        let mut registry = Registry::default();
        registry.register(fixture.clone()).unwrap();
        if builtin_tool_search {
            registry
                .register(Arc::new(pi_rs_extensions::tool_search::ToolSearch::new(
                    vec![],
                )))
                .unwrap();
        }
        for (name, url) in [("slow-docs", target_url), ("blocked", blocked_url)] {
            registry
                .register_mcp_server(
                    "codemode",
                    pi_rs::McpServerDeclaration {
                        name: name.into(),
                        config: json!({
                            "url": url, "oauth": false, "exposure": "codemode",
                            "toolExposure":{"gone":"hidden"}
                        }),
                    },
                )
                .unwrap();
        }
        let initial = catalog.refresh(&registry).await.unwrap().unwrap();
        let blocked_namespace = catalog
            .pending_tool_namespaces(&initial.registry, "codemode")
            .into_iter()
            .find(|namespace| namespace.name == "mcp__blocked")
            .unwrap();
        let mut registry = initial.registry;
        registry.set_refresher(catalog.clone());
        let mut session = SessionBuilder::new(Arc::new(FixtureModel), "fixture")
            .registry(registry.clone())
            .system_prompt(initial.system_prompt.unwrap())
            .in_memory()
            .unwrap();
        assert_eq!(
            session.prompt("Check late MCP tools").await.unwrap(),
            "done"
        );
        assert_eq!(
            *fixture.lifecycle.lock().unwrap(),
            ["start", "end", "start", "end", "start", "end"]
        );
        assert_eq!(
            *requests.lock().unwrap(),
            ["/gone", "/gone:call", "/gone:call"]
        );
        let update = catalog.refresh(&registry).await.unwrap().unwrap();
        assert!(update.registry.has_tool(REMOTE));
        assert!(!update.registry.has_tool(EXCLUDED));
        assert!(!update.registry.has_tool("mcp__slow_docs__gone"));
        assert!(catalog.servers().iter().any(|server| {
            server
                .deferred_tools()
                .iter()
                .any(|tool| tool.name == REMOTE)
        }));
        if !builtin_tool_search {
            assert!(
                !update
                    .registry
                    .active_tool_specs()
                    .iter()
                    .any(|tool| tool.name == REMOTE)
            );
        }

        // The existing disable path removes and aborts this still-pending attempt.
        catalog.stop_startup("blocked");
        let error = catalog
            .wait_for_tool_namespace(&registry, &blocked_namespace)
            .await
            .err()
            .unwrap();
        assert!(error.contains("no longer available"));
        drop(blocked);
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(8), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn codemode_search_sees_a_finished_startup_without_waiting_for_other_servers() {
    use pi_rs::{Message, ModelEvent, ModelRequest, ModelStream, SessionBuilder, ToolCall};
    use std::sync::Mutex;
    use tokio::sync::oneshot;

    struct FixtureModel {
        catalog: Arc<LiveMcpCatalog>,
        release: Mutex<Option<oneshot::Sender<()>>>,
    }

    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let release = self.release.lock().unwrap().take();
            let events = if let Some(release) = release {
                // The startup completes during the model request. At script
                // entry it still has no tools in the dispatch registry.
                assert!(
                    !request
                        .tools
                        .iter()
                        .any(|tool| tool.name == "mcp__docs__shared")
                );
                let ready = {
                    let startups = self.catalog.startups.lock().unwrap();
                    assert_eq!(startups.status("Docs"), Some("failed"));
                    assert_eq!(startups.status("docs"), Some("connecting"));
                    assert_eq!(startups.status("blocked"), Some("connecting"));
                    startups.pending["docs"].readiness()
                };
                release.send(()).unwrap();
                ready.await;
                {
                    let startups = self.catalog.startups.lock().unwrap();
                    assert!(matches!(startups.pending["docs"].result(), Some(Ok(_))));
                    assert_eq!(startups.status("blocked"), Some("connecting"));
                }
                vec![Ok(ModelEvent::Complete {
                    calls: vec![ToolCall {
                        id: "search".into(),
                        name: "codemode".into(),
                        arguments: json!({"code":r#"
                            const found = await searchTools("shared");
                            if (!found.some(tool => tool.name === "mcp__docs__shared")) throw Error(JSON.stringify(found));
                            const apiText = await api("mcp__docs");
                            if (!apiText.includes("mcp__docs__shared") || apiText.includes("mcp__docs__excluded")) throw Error(apiText);
                            const catalog = await api({query:"shared"});
                            if (!catalog.includes("still connecting: mcp__blocked") ||
                                catalog.includes("mcp__Docs") || catalog.includes("mcp__DOCS")) throw Error(catalog);
                            const scoped = await searchTools("shared", {namespace:"docs"});
                            if (scoped[0]?.name !== "mcp__docs__shared") throw Error(JSON.stringify(scoped));
                            if ((await searchTools("shared", {namespace:"Docs"})).length) {
                                throw Error("failed server resolved to the ready peer");
                            }
                            if (await describeNamespace("Docs")) throw Error("failed namespace listed");
                            const failed = await api("Docs", {query:"shared", namespace:"Docs"});
                            if (failed.includes("tools.mcp__docs__") || failed.includes("still connecting")) {
                                throw Error(failed);
                            }
                            let error;
                            try { await tools.mcp.Docs.shared(); } catch (caught) { error = caught; }
                            if (!error?.message.includes("mcp__Docs failed to connect")) throw Error(String(error));
                            let folded;
                            try { await tools.mcp.DOCS.shared(); } catch (caught) { folded = caught; }
                            if (!folded?.message.includes("Ambiguous namespace")) throw Error(String(folded));
                            text("found ready docs");
                        "#}).to_string(),
                    }],
                    usage: None,
                })]
            } else {
                assert!(
                    request.messages.iter().any(|message| matches!(
                        message, Message::Tool { call_id, content, is_error: false, .. }
                            if call_id == "search" && content.contains("found ready docs")
                    )),
                    "{:?}",
                    request.messages.last()
                );
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from([
        "pi",
        "--offline",
        "--no-trust",
        "--tools",
        "+codemode",
        "--exclude-tools",
        "mcp__docs__excluded",
    ])
    .unwrap();
    args.workspace = workspace.path().into();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/excluded", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let config: pi_rs_coding_agent::mcp::ServerConfig = serde_json::from_value(json!({
        "url":url, "oauth":false, "exposure":"codemode"
    }))
    .unwrap();
    let (release, gate) = oneshot::channel();
    let target = mcp_config::BackgroundDiscovery::spawn("docs".into(), config.clone(), false, {
        let args = args.clone();
        let config = config.clone();
        |_| async move {
            gate.await.unwrap();
            mcp_config::connect(&args, "docs", &config, &pi_rs::CancellationToken::new()).await
        }
    });
    let mut startups = McpStartups::default();
    for (name, exposure) in [("Docs", "codemode"), ("DOCS", "hidden")] {
        let mut config = config.clone();
        config.exposure = Some(exposure.into());
        let failed =
            mcp_config::BackgroundDiscovery::spawn(name.into(), config, false, |_| async {
                Err(pi_rs::Error::Config("fixture connection failure".into()))
            });
        failed.readiness().await;
        startups.pending.insert(name.into(), failed);
    }
    assert!(startups.take_ready(None, |_, _, result| result).is_empty());
    let blocked = mcp_config::BackgroundDiscovery::spawn("blocked".into(), config, false, |_| {
        std::future::pending()
    });
    startups.pending.insert("docs".into(), target);
    startups.pending.insert("blocked".into(), blocked);
    let catalog = Arc::new(LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Mutex::new(startups),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    });
    let mut registry = Registry::default();
    registry
        .register(Arc::new(pi_rs_extensions::codemode::Codemode::default()))
        .unwrap();
    let system_prompt = catalog.select_mcp_tools(&mut registry, &[], None).unwrap();
    registry.set_refresher(catalog.clone());
    let mut session = SessionBuilder::new(
        Arc::new(FixtureModel {
            catalog: catalog.clone(),
            release: Mutex::new(Some(release)),
        }),
        "fixture",
    )
    .registry(registry)
    .system_prompt(system_prompt)
    .in_memory()
    .unwrap();
    let result =
        tokio::time::timeout(Duration::from_secs(8), session.prompt("Search ready tools")).await;
    assert_eq!(
        catalog.startups.lock().unwrap().status("blocked"),
        Some("connecting")
    );
    catalog.close().await;
    peer.abort();
    assert_eq!(result.unwrap().unwrap(), "done");
}

#[tokio::test]
async fn codemode_excludes_failed_direct_only_startups_from_namespace_candidates() {
    use mcp_config::BackgroundDiscovery;
    use pi_rs::RegistryRefresher as _;

    let mut startups = McpStartups::default();
    for (name, tool_exposure) in [
        ("docs", json!({})),
        ("mixed_code", json!({"lookup": "codemode"})),
        ("mixed_deferred", json!({"lookup": "deferred"})),
    ] {
        let config = serde_json::from_value(json!({
            "command": "fixture-not-spawned",
            "exposure": "direct",
            "toolExposure": tool_exposure,
        }))
        .unwrap();
        let failed = BackgroundDiscovery::spawn(name.into(), config, false, |_| async {
            Err(pi_rs::Error::Config("fixture connection failure".into()))
        });
        failed.readiness().await;
        assert!(matches!(failed.result(), Some(Err(_))));
        startups.pending.insert(name.into(), failed);
    }
    let connecting = serde_json::from_value(json!({
        "command": "fixture-not-spawned",
        "exposure": "codemode",
    }))
    .unwrap();
    startups.pending.insert(
        "docs__v2".into(),
        BackgroundDiscovery::spawn("docs__v2".into(), connecting, false, |_| {
            std::future::pending()
        }),
    );
    let catalog = LiveMcpCatalog {
        args: Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap(),
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: std::sync::Mutex::new(startups),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let mut registry = Registry::default();
    registry
        .register(Arc::new(pi_rs_extensions::codemode::Codemode::default()))
        .unwrap();

    // Check completed failures both before and after the catalog records them.
    for recorded in [false, true] {
        if recorded {
            let mut startups = catalog.startups.lock().unwrap();
            assert!(startups.take_ready(None, |_, _, result| result).is_empty());
            assert_eq!(startups.status("docs"), Some("failed"));
        }
        let mut namespaces: Vec<_> = catalog
            .pending_tool_namespaces(&registry, "codemode")
            .into_iter()
            .map(|namespace| namespace.name)
            .collect();
        namespaces.sort();
        assert_eq!(
            namespaces,
            ["mcp__docs__v2", "mcp__mixed_code", "mcp__mixed_deferred"],
            "recorded failures: {recorded}",
        );
    }
    catalog.close().await;
}

#[tokio::test]
async fn tool_search_loads_mcp_tools_published_by_codemode_in_the_same_reply() {
    verify_same_reply_mcp_discovery(false, Some(false), None).await;
    verify_same_reply_mcp_discovery(false, Some(true), None).await;
}

#[tokio::test]
async fn codemode_only_keeps_mcp_tools_script_only_after_same_reply_search() {
    verify_same_reply_mcp_discovery(true, Some(true), None).await;
    verify_same_reply_mcp_discovery(true, Some(false), None).await;
}

#[tokio::test]
async fn codemode_advises_after_same_reply_api_without_tool_search() {
    verify_same_reply_mcp_discovery(false, None, None).await;
}

#[tokio::test]
async fn codemode_advice_after_same_reply_api_uses_restored_tool_search_state() {
    for (only, search_first, tools) in [
        (false, true, "+codemode,+tool_search"),
        (false, true, "codemode,tool_search,mcp__docs__shared"),
        (true, true, "codemode,tool_search"),
        (true, false, "+codemode,+tool_search"),
    ] {
        verify_same_reply_mcp_discovery(only, Some(search_first), Some(tools)).await;
    }
}

async fn verify_same_reply_mcp_discovery(
    only: bool,
    search_first: Option<bool>,
    restored_tools: Option<&str>,
) {
    use pi_rs::{
        Message, ModelEvent, ModelRequest, ModelStream, RegistryRefresher as _, SessionBuilder,
        ToolCall,
    };
    use std::sync::Mutex;
    use tokio::sync::oneshot;

    const REMOTE: &str = "mcp__docs__shared";
    const DIRECT: &str = "mcp__docs__docs";
    const EXCLUDED: &str = "mcp__docs__v2__search";
    const UNAVAILABLE: &str = "Tool did not start: tool is not registered or advertised";

    fn script_advice(name: &str) -> String {
        format!(
            "Tool did not start: Tool {name} is not available as a direct tool call: call it from a codemode script, as `await tools.{name}(args)`"
        )
    }

    struct FixtureModel {
        release: Mutex<Option<oneshot::Sender<()>>>,
        use_tool_search: bool,
        restored: bool,
        allows_unloaded: bool,
        script_only: bool,
    }
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let declares = |name| request.tools.iter().any(|tool| tool.name == name);
            let result = |id: &str| {
                request.messages.iter().find_map(|message| match message {
                    Message::Tool {
                        call_id,
                        content,
                        is_error,
                        ..
                    } if call_id == id => Some((content.as_str(), *is_error)),
                    _ => None,
                })
            };
            let call = |id: &str, name: &str, args: serde_json::Value| ToolCall {
                id: id.into(),
                name: name.into(),
                arguments: args.to_string(),
            };
            let release = self.release.lock().unwrap().take();
            let mut events = Vec::new();
            let calls = if let Some(release) = release {
                assert!(declares("codemode"));
                assert_eq!(declares("tool_search"), self.use_tool_search);
                assert!(!declares(REMOTE));
                release.send(()).unwrap();
                let mut calls = Vec::new();
                if !self.use_tool_search {
                    calls.push(call("before-api", REMOTE, json!({})));
                }
                calls.push(call(
                    "script",
                    "codemode",
                    json!({"code":r#"
                        const declaration = await api("docs");
                        if (!declaration.includes("mcp__docs__shared")) throw Error(declaration);
                        text("docs published");
                    "#}),
                ));
                if self.use_tool_search && !self.restored {
                    calls.push(call("load", "tool_search", json!({"query":"shared"})));
                    calls.push(call("repeat", "tool_search", json!({"query":"shared"})));
                }
                calls.push(call("guessed", REMOTE, json!({})));
                if self.restored {
                    calls.push(call("guessed-unloaded", DIRECT, json!({})));
                    calls.push(call("guessed-excluded", EXCLUDED, json!({})));
                }
                if !self.use_tool_search {
                    calls.push(call("guessed-direct", DIRECT, json!({})));
                    calls.push(call("guessed-excluded", EXCLUDED, json!({})));
                    calls.push(call(
                        "script-retry",
                        "codemode",
                        json!({"code": format!("return await tools.{REMOTE}({{}})")}),
                    ));
                }
                calls
            } else if let Some((output, is_error)) = result("actual") {
                assert!(!is_error && output.contains("received"), "{output}");
                events.push(Ok(ModelEvent::Text("done".into())));
                vec![]
            } else {
                let (script, is_error) = result("script").unwrap();
                assert!(!is_error && script.contains("docs published"), "{script}");
                if self.use_tool_search && !self.restored {
                    for (id, expected) in [("load", json!([REMOTE])), ("repeat", json!([]))] {
                        let (output, is_error) = result(id).unwrap();
                        assert!(!is_error, "{output}");
                        let output: serde_json::Value = serde_json::from_str(output).unwrap();
                        assert_eq!(output["data"]["loaded"], expected);
                    }
                }
                if self.restored {
                    let expected = if self.allows_unloaded {
                        script_advice(DIRECT)
                    } else {
                        UNAVAILABLE.to_owned()
                    };
                    assert_eq!(result("guessed-unloaded"), Some((expected.as_str(), true)));
                    assert_eq!(result("guessed-excluded"), Some((UNAVAILABLE, true)));
                    assert!(!declares(DIRECT));
                    assert!(!declares(EXCLUDED));
                }
                if self.script_only {
                    let expected = script_advice(REMOTE);
                    assert_eq!(result("guessed"), Some((expected.as_str(), true)));
                    assert!(!declares(REMOTE));
                    if self.use_tool_search {
                        vec![call(
                            "actual",
                            "codemode",
                            json!({"code": format!("return await tools.{REMOTE}({{}})")}),
                        )]
                    } else {
                        for id in ["before-api", "guessed-direct", "guessed-excluded"] {
                            assert_eq!(result(id), Some((UNAVAILABLE, true)), "{id}");
                        }
                        let (output, is_error) = result("script-retry").unwrap();
                        assert!(!is_error && output.contains("received"), "{output}");
                        events.push(Ok(ModelEvent::Text("done".into())));
                        vec![]
                    }
                } else {
                    assert_eq!(result("guessed"), Some((UNAVAILABLE, true)));
                    assert!(declares(REMOTE));
                    vec![call("actual", REMOTE, json!({}))]
                }
            };
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/docs", listener.local_addr().unwrap());
    let mcp_events = Arc::new(Mutex::new(Vec::new()));
    let peer = serve_mcp_fixture(listener, mcp_events.clone(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let use_tool_search = search_first.is_some();
    let mut options = vec!["pi", "--offline", "--no-trust", "--tools"];
    if let Some(tools) = restored_tools {
        options.extend([tools, "--exclude-tools", EXCLUDED]);
    } else if use_tool_search {
        options.push("+codemode,+tool_search");
    } else {
        options.extend(["+codemode", "--exclude-tools", EXCLUDED]);
    }
    let mut args = Cli::try_parse_from(options).unwrap();
    args.workspace = workspace.path().into();

    let mut config = json!({"url":url, "oauth":false, "exposure":"codemode"});
    if !use_tool_search || restored_tools == Some("codemode,tool_search") {
        config["toolExposure"] = json!({"docs":"direct"});
    }
    let config: pi_rs_coding_agent::mcp::ServerConfig = serde_json::from_value(config).unwrap();
    let (release, gate) = oneshot::channel();
    let startup = mcp_config::BackgroundDiscovery::spawn("docs".into(), config.clone(), false, {
        let args = args.clone();
        |_| async move {
            gate.await.unwrap();
            mcp_config::connect(&args, "docs", &config, &pi_rs::CancellationToken::new()).await
        }
    });
    let catalog = Arc::new(LiveMcpCatalog {
        args,
        builtin_tool_search: use_tool_search,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Mutex::new(McpStartups {
            pending: [("docs".into(), startup)].into(),
            ..Default::default()
        }),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    });
    let mut registry = Registry::default();
    let codemode = Arc::new(pi_rs_extensions::codemode::Codemode {
        only,
        ..pi_rs_extensions::codemode::Codemode::default()
    });
    if let Some(search_first) = search_first {
        let search: Arc<dyn Extension> =
            Arc::new(pi_rs_extensions::tool_search::ToolSearch::new(vec![]));
        let extensions: [Arc<dyn Extension>; 2] = if search_first {
            [search, codemode]
        } else {
            [codemode, search]
        };
        for extension in extensions {
            registry.register(extension).unwrap();
        }
    } else {
        registry.register(codemode).unwrap();
    }
    let system_prompt = catalog.select_mcp_tools(&mut registry, &[], None).unwrap();
    // The first model call releases discovery. Simulate an exhausted startup
    // budget so a direct override cannot make that call wait on its own gate.
    catalog.wait_for_model(Duration::ZERO).await;
    registry.set_refresher(catalog.clone());
    let model = Arc::new(FixtureModel {
        release: Mutex::new(Some(release)),
        use_tool_search,
        restored: restored_tools.is_some(),
        allows_unloaded: restored_tools.is_none_or(|tools| !tools.contains("mcp__")),
        script_only: !use_tool_search || (only && search_first == Some(true)),
    });
    let builder = SessionBuilder::new(model, "fixture")
        .registry(registry.clone())
        .system_prompt(system_prompt);
    let mut session = if restored_tools.is_some() {
        let journal = pi_rs::Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut records = journal.records().to_vec();
        let mut saved = records.last().unwrap().clone();
        saved.parent = Some(saved.id);
        saved.id += 1;
        saved.event = pi_rs::Event::ExtensionStates {
            states: [(
                "tool-search".into(),
                pi_rs::ExtensionState {
                    version: 1,
                    data: json!({"loaded": [REMOTE, EXCLUDED]}),
                },
            )]
            .into(),
        };
        records.push(saved);
        let path = workspace.path().join("restored.jsonl");
        pi_rs::Session::from_records(records)
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        builder.open(&path).unwrap()
    } else {
        builder.in_memory().unwrap()
    };
    let result =
        tokio::time::timeout(Duration::from_secs(8), session.prompt("Find the tool")).await;
    let has_pending = !catalog.startups.lock().unwrap().pending.is_empty();
    let refreshes_stale_registry = catalog.refreshes_before_call(&registry, "tool_search");
    catalog.close().await;
    peer.abort();
    assert_eq!(result.unwrap().unwrap(), "done");
    assert!(!has_pending);
    assert_eq!(refreshes_stale_registry, use_tool_search);
    if !use_tool_search {
        let mcp_events = mcp_events.lock().unwrap();
        assert_eq!(
            mcp_events
                .iter()
                .filter(|event| *event == "/docs:call")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn tool_search_with_current_catalog_keeps_reads_parallel() {
    use pi_rs::{
        Message, ModelEvent, ModelRequest, ModelStream, Outcome, SessionBuilder, Tool, ToolCall,
        ToolContext, ToolExecution, ToolSpec,
    };
    use tokio::sync::Barrier;

    #[derive(Clone)]
    struct BarrierRead(Arc<Barrier>);

    impl Extension for BarrierRead {
        fn id(&self) -> &str {
            "barrier-read"
        }

        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(self.clone())]
        }
    }

    #[async_trait::async_trait]
    impl Tool for BarrierRead {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "barrier_read".into(),
                description: "Wait for the other read to start".into(),
                parameters: json!({"type":"object"}),
            }
        }

        fn execution(&self) -> ToolExecution {
            ToolExecution::ParallelRead
        }

        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            self.0.wait().await;
            Outcome::Succeeded("both reads started".into())
        }
    }

    struct FixtureModel;

    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let mut events = Vec::new();
            let has_results = request
                .messages
                .iter()
                .any(|message| matches!(message, Message::Tool { .. }));
            let calls = if has_results {
                for id in ["a", "search", "b"] {
                    assert!(
                        request.messages.iter().any(|message| matches!(
                            message, Message::Tool { call_id, is_error: false, .. } if call_id == id
                        )),
                        "expected a successful result for {id}"
                    );
                }
                events.push(Ok(ModelEvent::Text("done".into())));
                vec![]
            } else {
                [
                    ("a", "barrier_read", json!({})),
                    ("search", "tool_search", json!({"query":"fixture"})),
                    ("b", "barrier_read", json!({})),
                ]
                .into_iter()
                .map(|(id, name, args)| ToolCall {
                    id: id.into(),
                    name: name.into(),
                    arguments: args.to_string(),
                })
                .collect()
            };
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let mut registry = Registry::default();
    registry
        .register(Arc::new(BarrierRead(Arc::new(Barrier::new(2)))))
        .unwrap();
    registry
        .register(Arc::new(pi_rs_extensions::tool_search::ToolSearch::new(
            vec![],
        )))
        .unwrap();
    registry.set_refresher(Arc::new(LiveMcpCatalog {
        args: Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap(),
        builtin_tool_search: true,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    }));
    let mut session = SessionBuilder::new(Arc::new(FixtureModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(2), session.prompt("Read and search"))
        .await
        .expect("the reads must start in the same group")
        .unwrap();
    assert_eq!(answer, "done");
}

#[tokio::test(start_paused = true)]
async fn mcp_startup_auth_notice_excludes_reconnects_and_reports_initial_failures() {
    use mcp_config::BackgroundDiscovery;
    use pi_rs::Error;

    let config: pi_rs_coding_agent::mcp::ServerConfig =
        serde_json::from_value(json!({"command":"fixture-not-spawned"})).unwrap();
    let sign_in_required = || Error::AuthorizationRequired {
        message: "fixture sign-in requirement".into(),
        challenge: None,
    };
    for publish_reconnect in [false, true] {
        let args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        let catalog = Arc::new(LiveMcpCatalog {
            args,
            builtin_tool_search: false,
            resources: Default::default(),
            configured_namespaces: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                servers: Vec::new(),
                declarations: Default::default(),
                installed_ids: Default::default(),
            }),
            startups: Default::default(),
            allow_background: true,
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        let first =
            BackgroundDiscovery::spawn("retrying".into(), config.clone(), false, |_| async {
                Err(Error::Config("fixture connection failure".into()))
            });
        let first_ready = first.readiness();
        let (finish_initial, initial_gate) = tokio::sync::oneshot::channel();
        {
            let mut startups = catalog.startups.lock().unwrap();
            startups.pending.insert("retrying".into(), first);
            startups.pending.insert(
                "initial".into(),
                BackgroundDiscovery::spawn(
                    "initial".into(),
                    config.clone(),
                    false,
                    move |_| async move {
                        initial_gate.await.unwrap();
                        Err(sign_in_required())
                    },
                ),
            );
        }
        let notice = catalog.startup_auth_notice();
        first_ready.await;
        {
            let mut startups = catalog.startups.lock().unwrap();
            assert!(startups.take_ready(None, |_, _, result| result).is_empty());
            assert_eq!(startups.status("retrying"), Some("failed"));
        }

        catalog.stop_startup("retrying");
        let retry = BackgroundDiscovery::spawn(
            "retrying".into(),
            config.clone(),
            true,
            move |_| async move { Err(sign_in_required()) },
        );
        let retry_ready = retry.readiness();
        catalog
            .startups
            .lock()
            .unwrap()
            .pending
            .insert("retrying".into(), retry);
        retry_ready.await;
        if publish_reconnect {
            let mut startups = catalog.startups.lock().unwrap();
            assert!(startups.take_ready(None, |_, _, result| result).is_empty());
            assert_eq!(startups.status("retrying"), Some("needs sign-in"));
        }
        finish_initial.send(()).unwrap();

        let message = tokio::time::timeout(Duration::from_secs(1), notice)
            .await
            .unwrap();
        assert_eq!(
            message.as_deref(),
            Some("MCP servers need attention:\n  initial: needs sign-in\nRun /mcp to fix."),
            "reconnect result published: {publish_reconnect}",
        );
        catalog.close().await;
    }
}

#[tokio::test]
async fn first_model_request_uses_current_direct_mcp_registrations() {
    use pi_rs::{ModelEvent, ModelRequest, SessionBuilder};

    struct Owner;
    impl Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }
    }

    struct FixtureModel {
        replacement: bool,
        called: AtomicBool,
    }
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<pi_rs::ModelStream> {
            assert!(!self.called.swap(true, Ordering::SeqCst));
            let has_tool = |name| request.tools.iter().any(|tool| tool.name == name);
            assert!(!has_tool("mcp__sample__old"));
            assert_eq!(has_tool("mcp__sample__replacement"), self.replacement);
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }

    for replacement in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stalled = CancellationToken::new();
        let changes = Arc::new(FixtureChanges {
            exclusive_session: Some(ExclusiveSession {
                stalled_initialized: Some(stalled.clone()),
                ..Default::default()
            }),
            ..Default::default()
        });
        let peer = serve_mcp_fixture(listener, Default::default(), changes.clone());
        let transport = changes.exclusive_session.as_ref().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        args.workspace = workspace.path().into();
        let catalog = Arc::new(LiveMcpCatalog {
            args,
            builtin_tool_search: false,
            resources: Default::default(),
            configured_namespaces: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                servers: Vec::new(),
                declarations: Default::default(),
                installed_ids: Default::default(),
            }),
            startups: Default::default(),
            allow_background: true,
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        let register = |registry: &mut Registry, path: &str| {
            registry
                .register_mcp_server(
                    "fixture-owner",
                    pi_rs::McpServerDeclaration {
                        name: "sample".into(),
                        config: json!({
                            "url":format!("{url}/{path}"),"oauth":false,
                            "exposure":"direct","timeout":30
                        }),
                    },
                )
                .unwrap();
        };

        use pi_rs::RegistryRefresher as _;
        let scenario = async {
            let mut registry = Registry::default();
            registry.register(Arc::new(Owner)).unwrap();
            registry.set_refresher(catalog.clone());
            register(&mut registry, "old");
            registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
            stalled.cancelled().await;

            assert!(registry.unregister_mcp_server("fixture-owner", "sample"));
            if replacement {
                register(&mut registry, "replacement");
            }
            let model = Arc::new(FixtureModel {
                replacement,
                called: AtomicBool::new(false),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .registry(registry)
                .limits(Limits {
                    model_timeout: Duration::from_secs(10),
                    ..Limits::default()
                })
                .in_memory()
                .unwrap();
            let (answer, ()) = tokio::join!(session.prompt("First prompt"), async {
                transport.deleting.cancelled().await;
                transport.release_delete.cancel();
            });
            assert_eq!(answer.unwrap(), "done");
            assert!(model.called.load(Ordering::SeqCst));
            assert_eq!(transport.reinitializing.is_cancelled(), replacement);
        };
        // The stale initialized POST never completes on its own before the
        // discovery deadline. Cancellation has to start the old session's DELETE.
        let result = tokio::time::timeout(Duration::from_secs(7), scenario).await;
        transport.release_delete.cancel();
        catalog.close().await;
        peer.abort();
        result.expect("first prompt waited for a withdrawn MCP registration");
        assert!(transport.deleted.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn first_prompt_keeps_a_configured_startup_when_a_declaration_changes_during_the_wait() {
    check_first_prompt_replaces_a_startup_during_the_wait(false).await;
}

#[tokio::test]
async fn first_prompt_replaces_a_stalled_direct_startup_without_reconnecting_its_peer() {
    check_first_prompt_replaces_a_startup_during_the_wait(true).await;
}

async fn check_first_prompt_replaces_a_startup_during_the_wait(stall_old: bool) {
    use pi_rs::{LifecycleEvent, McpServerDeclaration, ModelEvent, ModelRequest, SessionBuilder};

    const PLAIN: &str = "mcp__docs__v2__search";
    const ALIAS: &str = "mcp__docs__v2__search_2c9336d2";
    const OLD: &str = "mcp__docs__v2__old";

    struct ReplaceOnThinking(McpServerDeclaration);
    #[async_trait::async_trait]
    impl Extension for ReplaceOnThinking {
        fn id(&self) -> &str {
            "replace-on-thinking"
        }

        fn handles_lifecycle(&self) -> bool {
            true
        }

        fn handles_model_selection(&self) -> bool {
            true
        }

        fn handles_mcp_registry(&self) -> bool {
            true
        }

        async fn lifecycle_with_mcp_registry(
            &self,
            event: &LifecycleEvent,
            _: Option<&pi_rs::ExtensionState>,
            _: Arc<dyn pi_rs::ToolHost>,
            mcp: Arc<dyn pi_rs::McpRegistryHost>,
        ) -> pi_rs::ExtensionResult<()> {
            if matches!(event, LifecycleEvent::ThinkingLevelSelect { .. }) {
                mcp.register_mcp_server(self.0.clone()).await?;
            }
            Ok(())
        }
    }

    struct FixtureModel;
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<pi_rs::ModelStream> {
            let has_tool = |name| request.tools.iter().any(|tool| tool.name == name);
            assert!(has_tool(PLAIN));
            assert!(has_tool(ALIAS));
            assert!(!has_tool(OLD));
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let changes = Arc::new(FixtureChanges {
        old_listing_stalled: stall_old.then(CancellationToken::new),
        ..Default::default()
    });
    let peer = serve_mcp_fixture(listener, events.clone(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let config = |path: &str| json!({"url":format!("http://{address}/{path}"),"oauth":false,"exposure":"direct"});
    let old = McpServerDeclaration {
        name: "docs__v2".into(),
        config: config("old"),
    };
    let replacement = McpServerDeclaration {
        config: config("docs-v2"),
        ..old.clone()
    };
    let mut registry = Registry::default();
    registry
        .register(Arc::new(ReplaceOnThinking(replacement.clone())))
        .unwrap();
    registry
        .register_mcp_server("replace-on-thinking", old.clone())
        .unwrap();

    let release = CancellationToken::new();
    let attempt = |name: &str, config: serde_json::Value| {
        let name = name.to_owned();
        let config: pi_rs_coding_agent::mcp::ServerConfig = serde_json::from_value(config).unwrap();
        let workspace = args.workspace.clone();
        let release = release.clone();
        mcp_config::BackgroundDiscovery::spawn(
            name.clone(),
            config.clone(),
            false,
            move |startup| async move {
                release.cancelled().await;
                McpExtension::connect_with_startup_tracking(
                    &name,
                    &config,
                    &workspace,
                    None,
                    None,
                    None,
                    Some(startup),
                )
                .await
            },
        )
    };
    let mut old_attempt = attempt(&old.name, old.config.clone());
    old_attempt.declaration = Some(old.config.clone());
    let docs_attempt = attempt("docs", config("docs"));
    let docs_ready = docs_attempt.readiness();
    let old_ready = old_attempt.readiness();
    let pending = [
        ("docs".into(), docs_attempt),
        (old.name.clone(), old_attempt),
    ]
    .into_iter()
    .collect();
    let catalog = Arc::new(LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: ["docs".into()].into_iter().collect(),
        state: Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: [(old.name, old.config)].into_iter().collect(),
            installed_ids: Default::default(),
        }),
        startups: Mutex::new(McpStartups {
            pending,
            ..Default::default()
        }),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    });
    registry.set_refresher(catalog.clone());

    let budget = Duration::from_secs(5);
    let scenario = async {
        // Fail the test before a superseded attempt exhausts the startup deadline.
        catalog.first_model_wait_deadline(mcp_config::STARTUP_WAIT_LIMIT);
        let mut started = BTreeMap::new();
        let mut refresh =
            Box::pin(catalog.reconcile(&registry, McpRefresh::FirstPrompt(&mut started)));
        // Both direct attempts are gated, so this poll reaches the discovery wait.
        assert!(futures_util::poll!(&mut refresh).is_pending());
        release.cancel();
        docs_ready.await;
        if let Some(stalled) = &changes.old_listing_stalled {
            stalled.cancelled().await;
            assert!(futures_util::poll!(&mut refresh).is_pending());
        } else {
            old_ready.await;
        }
        pi_rs::notify_extension_lifecycle_with_outcome(
            &registry,
            LifecycleEvent::ThinkingLevelSelect {
                level: "high".into(),
                previous_level: "low".into(),
            },
            &Default::default(),
            budget,
            &mut |event| {
                if let pi_rs::Notification::ExtensionLifecycleError { message, .. } = event {
                    panic!("{message}");
                }
            },
        )
        .await;
        assert_eq!(registry.registered_mcp_servers()[0].server, replacement);
        let update = refresh.await.unwrap().unwrap();
        if stall_old {
            changes.old_listing_disconnected.cancelled().await;
        }
        assert_eq!(
            update.registry.registered_tool(PLAIN).unwrap().extension_id,
            "mcp-docs"
        );
        assert_eq!(
            update.registry.registered_tool(ALIAS).unwrap().extension_id,
            "mcp-docs__v2"
        );
        assert!(!update.registry.has_tool(OLD));

        let mut session = SessionBuilder::new(Arc::new(FixtureModel), "fixture")
            .registry(update.registry)
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("First prompt").await.unwrap(), "done");
        assert_eq!(session.prompt("Next prompt").await.unwrap(), "done");
        let events = events.lock().unwrap();
        for path in ["/docs", "/old", "/docs-v2"] {
            assert_eq!(
                events.iter().filter(|event| event.as_str() == path).count(),
                1
            );
        }
    };
    let result = tokio::time::timeout(budget, scenario).await;
    catalog.close().await;
    peer.abort();
    result.expect("both MCP catalogs should publish before the test deadline");
}

#[tokio::test]
async fn first_prompt_retries_earlier_attempt_but_not_failed_replacement() {
    use pi_rs::{LifecycleEvent, McpServerDeclaration, RegistryRefresher as _};

    struct Owner;
    #[async_trait::async_trait]
    impl Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }

        fn handles_lifecycle(&self) -> bool {
            true
        }

        fn handles_model_selection(&self) -> bool {
            true
        }

        fn handles_mcp_registry(&self) -> bool {
            true
        }

        async fn lifecycle_with_mcp_registry(
            &self,
            event: &LifecycleEvent,
            _: Option<&pi_rs::ExtensionState>,
            _: Arc<dyn pi_rs::ToolHost>,
            mcp: Arc<dyn pi_rs::McpRegistryHost>,
        ) -> pi_rs::ExtensionResult<()> {
            if let LifecycleEvent::ThinkingLevelSelect { level, .. } = event {
                mcp.register_mcp_server(McpServerDeclaration {
                    name: format!("wake-{level}"),
                    config: json!({"command":"fixture","enabled":false}),
                })
                .await?;
            }
            Ok(())
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let events = Arc::new(Mutex::new(Vec::new()));
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, events.clone(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };

    let declaration = |name: &str, path: &str| pi_rs::McpServerDeclaration {
        name: name.into(),
        config: json!({
            "url": format!("{url}/{path}"),
            "oauth": false,
            "exposure": "direct"
        }),
    };
    let attempts = |path: &str| {
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.as_str() == path)
            .count()
    };

    let scenario = async {
        let mut registry = Registry::default();
        registry.register(Arc::new(Owner)).unwrap();
        registry
            .register_mcp_server("fixture-owner", declaration("sample", "old"))
            .unwrap();
        registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        catalog.next_startup().await;
        registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(registry.has_tool("mcp__sample__old"));

        changes.reject_listing.store(true, Ordering::SeqCst);
        registry
            .register_mcp_server("fixture-owner", declaration("earlier", "earlier"))
            .unwrap();
        registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        catalog.next_startup().await;
        assert_eq!(attempts("/earlier"), 1);

        registry
            .register_mcp_server("fixture-owner", declaration("sample", "replacement"))
            .unwrap();
        let release_replacement = CancellationToken::new();
        let _release_on_drop = release_replacement.clone().drop_guard();
        catalog.spawn_close_task(
            "sample".into(),
            release_replacement.clone().cancelled_owned(),
        );
        let release_peer = CancellationToken::new();
        let peer_gate = release_peer.clone();
        let stalled_peer = mcp_config::BackgroundDiscovery::spawn(
            "stalled-peer".into(),
            serde_json::from_value(declaration("stalled-peer", "unused").config).unwrap(),
            false,
            move |_| async move {
                peer_gate.cancelled().await;
                Err(pi_rs::Error::Cancelled)
            },
        );
        catalog
            .startups
            .lock()
            .unwrap()
            .pending
            .insert("stalled-peer".into(), stalled_peer);

        catalog.first_model_wait_deadline(mcp_config::STARTUP_WAIT_LIMIT);
        let mut started = BTreeMap::new();
        let update = {
            let register_wake = async |level: &str| {
                pi_rs::notify_extension_lifecycle_with_outcome(
                    &registry,
                    LifecycleEvent::ThinkingLevelSelect {
                        level: level.into(),
                        previous_level: "low".into(),
                    },
                    &Default::default(),
                    Duration::from_secs(5),
                    &mut |event| {
                        if let pi_rs::Notification::ExtensionLifecycleError { message, .. } = event
                        {
                            panic!("{message}");
                        }
                    },
                )
                .await;
            };
            let mut refresh =
                Box::pin(catalog.reconcile(&registry, McpRefresh::FirstPrompt(&mut started)));
            assert!(futures_util::poll!(&mut refresh).is_pending());

            // Move the gated replacement into the catalog without completing the prompt.
            register_wake("medium").await;
            assert!(futures_util::poll!(&mut refresh).is_pending());
            let replacement_ready = catalog.startups.lock().unwrap().pending["sample"].readiness();
            assert!(futures_util::poll!(&mut refresh).is_pending());

            // Ensure the replacement has failed while the other direct server is still pending.
            release_replacement.cancel();
            replacement_ready.await;
            assert_eq!(attempts("/replacement"), 1);
            register_wake("high").await;
            release_peer.cancel();
            refresh.await.unwrap().unwrap()
        };
        registry = update.registry;
        assert_eq!(attempts("/replacement"), 1);
        assert_eq!(
            catalog.startups.lock().unwrap().status("sample"),
            Some("failed")
        );

        registry = catalog
            .reconcile(&registry, McpRefresh::RetryMissing(&started))
            .await
            .unwrap()
            .unwrap()
            .registry;
        assert_eq!(attempts("/replacement"), 1);
        assert_eq!(attempts("/earlier"), 2);
        assert!(!registry.has_tool("mcp__sample__old"));
        assert!(!registry.has_tool("mcp__sample__replacement"));

        changes.reject_listing.store(false, Ordering::SeqCst);
        let updated = catalog
            .reconcile(&registry, McpRefresh::RetryMissing(&BTreeMap::new()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(attempts("/replacement"), 2);
        assert!(updated.registry.has_tool("mcp__sample__replacement"));
    };
    let result = tokio::time::timeout(Duration::from_secs(7), scenario).await;
    catalog.close().await;
    peer.abort();
    result.expect("MCP prompt preparation did not finish");
}

#[tokio::test(start_paused = true)]
async fn live_mcp_catalog_direct_registrations_share_first_prompt_deadline() {
    use pi_rs::{LifecycleEvent, McpServerDeclaration, ModelEvent, SessionBuilder};

    struct RegisterOnStart(McpServerDeclaration);
    #[async_trait::async_trait]
    impl Extension for RegisterOnStart {
        fn id(&self) -> &str {
            "register-on-start"
        }

        fn handles_lifecycle(&self) -> bool {
            true
        }

        fn handles_mcp_registry(&self) -> bool {
            true
        }

        async fn lifecycle_with_mcp_registry(
            &self,
            event: &LifecycleEvent,
            _: Option<&pi_rs::ExtensionState>,
            _: Arc<dyn pi_rs::ToolHost>,
            mcp: Arc<dyn pi_rs::McpRegistryHost>,
        ) -> pi_rs::ExtensionResult<()> {
            if matches!(event, LifecycleEvent::AgentStart { .. }) {
                mcp.register_mcp_server(self.0.clone()).await?;
            }
            Ok(())
        }
    }

    struct FixtureModel;
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: pi_rs::ModelRequest) -> Result<pi_rs::ModelStream> {
            assert!(
                !request
                    .tools
                    .iter()
                    .any(|tool| tool.name.starts_with("mcp__"))
            );
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }

    // An open socket accepts connections, but neither initialize receives a reply.
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = |name: &str| McpServerDeclaration {
        name: name.into(),
        config: json!({
            "url": format!("http://{}/{name}", stalled.local_addr().unwrap()),
            "oauth": false,
            "exposure": "direct",
        }),
    };
    let workspace = tempfile::tempdir().unwrap();
    let mut args =
        Cli::try_parse_from(["pi", "--offline", "--no-trust", "--model-timeout-secs", "2"])
            .unwrap();
    args.workspace = workspace.path().into();
    let limits = effective_limits(&args);
    let catalog = Arc::new(LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    });

    let mut registry = Registry::default();
    registry
        .register(Arc::new(RegisterOnStart(server("second"))))
        .unwrap();
    registry
        .register_mcp_server("register-on-start", server("first"))
        .unwrap();
    registry.set_refresher(catalog.clone());
    let initial = mcp_config::discover_registered(
        &catalog.args,
        &registry.registered_mcp_servers(),
        &catalog.configured_namespaces,
        false,
        None,
        true,
        |name| catalog.wait_for_close(name),
    )
    .await
    .unwrap();
    catalog.startups.lock().unwrap().pending = initial.background;
    catalog.state.lock().unwrap().declarations = catalog.declared_configs(&registry);
    assert_eq!(
        catalog.startups.lock().unwrap().status("first"),
        Some("connecting")
    );
    let mut session = SessionBuilder::new(Arc::new(FixtureModel), "fixture")
        .registry(registry.clone())
        .limits(limits.clone())
        .in_memory()
        .unwrap();

    // The worker spends its budget before AgentStart registers the second server.
    // Allow for timer granularity, but fail if either later stage waits again.
    let started = tokio::time::Instant::now();
    let deadline = started + limits.model_timeout + Duration::from_millis(250);
    let answer = tokio::time::timeout_at(deadline, async {
        use pi_rs::RegistryRefresher as _;
        catalog.first_model_wait_deadline(limits.model_timeout);
        let _ = catalog.refresh(&registry).await.unwrap();
        assert!(started.elapsed() >= limits.model_timeout);
        session.prompt("Continue while MCP connects").await
    })
    .await;
    let (first, second) = {
        let startups = catalog.startups.lock().unwrap();
        (startups.status("first"), startups.status("second"))
    };
    catalog.close().await;
    let answer = answer.expect("first prompt exceeded the shared discovery deadline");
    assert_eq!(first, Some("connecting"));
    assert_eq!(second, Some("connecting"));
    assert_eq!(answer.unwrap(), "done");
}

#[tokio::test]
async fn live_mcp_catalog_search_waits_for_query_normalized_by_extension() {
    use pi_rs::{Decision, Message, ModelEvent, SessionBuilder};

    struct NormalizeSearch(std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>);
    #[async_trait::async_trait]
    impl Extension for NormalizeSearch {
        fn id(&self) -> &str {
            "normalize-search"
        }

        async fn tool_call(
            &self,
            name: &str,
            args: &mut serde_json::Value,
            _: &pi_rs::ToolContext,
            _: Option<&pi_rs::ExtensionState>,
        ) -> pi_rs::ExtensionResult<Decision> {
            if name == "tool_search" {
                assert_eq!(args["query"], " ");
                args["query"] = json!("replacement");
                self.0.lock().unwrap().take().unwrap().send(()).unwrap();
            }
            Ok(Decision::Allow)
        }
    }

    struct FixtureModel;
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: pi_rs::ModelRequest) -> Result<pi_rs::ModelStream> {
            let declares = |name: &str| request.tools.iter().any(|tool| tool.name == name);
            let mut events = Vec::new();
            let calls = if let Some(Message::Tool {
                content, is_error, ..
            }) = request
                .messages
                .iter()
                .find(|message| matches!(message, Message::Tool { .. }))
            {
                assert!(
                    !is_error && content.contains("mcp__sample__replacement"),
                    "{content}"
                );
                assert!(declares("mcp__sample__replacement"));
                events.push(Ok(ModelEvent::Text("done".into())));
                vec![]
            } else {
                assert!(declares("tool_search"));
                assert!(!declares("mcp__sample__replacement"));
                vec![pi_rs::ToolCall {
                    id: "search".into(),
                    name: "tool_search".into(),
                    arguments: json!({"query":" "}).to_string(),
                }]
            };
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/replacement", listener.local_addr().unwrap());
    let (release, ready) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        if ready.await.is_ok() {
            while let Ok((socket, _)) = listener.accept().await {
                let _ = reply_to_mcp(socket, Default::default(), Default::default()).await;
            }
        }
    });
    let workspace = tempfile::tempdir().unwrap();
    let mut args =
        Cli::try_parse_from(["pi", "--offline", "--no-trust", "--tools", "tool_search"]).unwrap();
    args.workspace = workspace.path().into();
    let catalog = Arc::new(LiveMcpCatalog {
        args,
        builtin_tool_search: true,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            servers: Vec::new(),
            declarations: Default::default(),
            installed_ids: Default::default(),
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    });
    let mut registry = Registry::default();
    registry
        .register(Arc::new(NormalizeSearch(std::sync::Mutex::new(Some(
            release,
        )))))
        .unwrap();
    registry
        .register(Arc::new(pi_rs_extensions::tool_search::ToolSearch::new(
            vec![],
        )))
        .unwrap();
    registry
        .register_mcp_server(
            "normalize-search",
            pi_rs::McpServerDeclaration {
                name: "sample".into(),
                config: json!({"url":url,"oauth":false,"exposure":"codemode"}),
            },
        )
        .unwrap();
    registry.set_refresher(catalog.clone());
    let mut session = SessionBuilder::new(Arc::new(FixtureModel), "fixture")
        .registry(registry)
        .limits(Limits {
            model_timeout: Duration::from_secs(2),
            ..Limits::default()
        })
        .in_memory()
        .unwrap();
    let answer =
        tokio::time::timeout(Duration::from_secs(8), session.prompt("Find the tool")).await;
    catalog.close().await;
    peer.abort();
    assert_eq!(answer.unwrap().unwrap(), "done");
}

#[tokio::test]
async fn live_mcp_catalog_projects_links_using_removed_tool_assignments() {
    use pi_rs::{Message, ModelRequest, RegistryRefresher as _, ToolCall, ToolContext};

    struct Owner;
    impl Extension for Owner {
        fn id(&self) -> &str {
            "fixture-owner"
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, Default::default(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();

    let long_server = format!("docs--{}", "x".repeat(48));
    let shortened = format!("mcp__docs__{}_6485a6d8", "x".repeat(44));
    let scenario = async {
        for (owner, path, other, lookup) in [
            ("docs", "link-docs", "docs__v2", "mcp__docs__v2__lookup"),
            ("docs__v2", "link-lookup", "docs", "mcp__docs__v2__lookup"),
            ("docs--v2", "link-lookup", "docs", "mcp__docs__v2__lookup"),
            (
                long_server.as_str(),
                "link-lookup",
                "docs",
                shortened.as_str(),
            ),
        ] {
            changes.hide_old.store(false, Ordering::SeqCst);
            let catalog = LiveMcpCatalog {
                args: args.clone(),
                builtin_tool_search: false,
                resources: Default::default(),
                configured_namespaces: Default::default(),
                state: std::sync::Mutex::new(McpCatalogState {
                    servers: Vec::new(),
                    declarations: Default::default(),
                    installed_ids: Default::default(),
                }),
                startups: Default::default(),
                allow_background: false,
                refresh: tokio::sync::Mutex::new(()),
                closing: Default::default(),
            };
            let mut registry = Registry::default();
            registry.register(Arc::new(Owner)).unwrap();
            for (name, path) in [(owner, path), (other, "link-reader")] {
                registry
                    .register_mcp_server(
                        "fixture-owner",
                        pi_rs::McpServerDeclaration {
                            name: name.into(),
                            config: json!({
                                "url":format!("{url}/{path}"),"oauth":false,"exposure":"direct"
                            }),
                        },
                    )
                    .unwrap();
            }
            let registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
            assert!(registry.has_tool(lookup));
            let tool = catalog
                .servers()
                .into_iter()
                .find(|entry| entry.server_name == owner)
                .unwrap()
                .tools()
                .into_iter()
                .find(|tool| tool.spec().name == lookup)
                .unwrap();
            let outcome = tool
                .invoke(
                    json!({}),
                    ToolContext {
                        operation_id: uuid::Uuid::new_v4(),
                        cancellation: CancellationToken::new(),
                    },
                )
                .await;
            assert!(!outcome.is_error(), "{outcome:?}");
            let source = vec![
                Message::Assistant {
                    content: String::new(),
                    replay: None,
                    calls: vec![ToolCall {
                        id: "link".into(),
                        name: lookup.into(),
                        arguments: "{}".into(),
                    }],
                },
                Message::Tool {
                    call_id: "link".into(),
                    content: outcome.tool_content(),
                    is_error: false,
                    is_structured: Some(outcome.is_structured()),
                },
            ];

            changes.hide_old.store(true, Ordering::SeqCst);
            prepare_catalog_recheck(&catalog).await;
            let registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
            assert!(!registry.has_tool(lookup));
            let read_tool = |server: &str| {
                catalog
                    .servers()
                    .into_iter()
                    .find(|entry| entry.server_name == server)
                    .unwrap()
                    .tools()
                    .into_iter()
                    .map(|tool| tool.spec())
                    .find(|spec| {
                        spec.description == pi_rs_coding_agent::mcp::READ_RESOURCE_DESCRIPTION
                    })
                    .unwrap()
            };
            let reader = read_tool(owner);
            let other_reader = read_tool(other);
            assert!(registry.has_tool(&reader.name));
            assert!(registry.has_tool(&other_reader.name));

            let project = |tools| {
                let mut request = ModelRequest {
                    model: "fixture".into(),
                    max_output_tokens: 1,
                    tools,
                    messages: source.clone(),
                };
                catalog.project_model_results(&mut request);
                let Message::Tool { content, .. } = request.messages.pop().unwrap() else {
                    panic!("expected projected link");
                };
                content
            };
            assert_eq!(
                project(vec![reader.clone(), other_reader.clone()]),
                format!(
                    r#"[Resource mock://notes "Notes". Read it with {} (server "{owner}")]"#,
                    reader.name
                ),
            );
            assert_eq!(
                project(vec![other_reader]),
                r#"[Resource mock://notes "Notes"]"#
            );
            catalog.close().await;
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn live_mcp_catalog_projects_images_from_a_shortened_resource_tool_name() {
    check_shortened_resource_projection(false).await;
}

#[tokio::test]
async fn live_mcp_catalog_projects_images_after_background_discovery() {
    check_shortened_resource_projection(true).await;
}

async fn check_shortened_resource_projection(allow_background: bool) {
    use pi_rs::{ImageContent, Message, Model, ModelEvent, ModelRequest, ModelStream, ToolCall};

    const READ_TOOL: &str = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5ef8d296";

    struct ReadImageModel(Arc<LiveMcpCatalog>);

    #[async_trait::async_trait]
    impl Model for ReadImageModel {
        async fn stream(&self, mut request: ModelRequest) -> Result<ModelStream> {
            self.0.project_model_results(&mut request);
            let result = request.messages.iter().find_map(|message| match message {
                Message::Tool { content, .. } => Some(content),
                _ => None,
            });
            let events = if let Some(content) = result {
                assert_eq!(
                    pi_rs::extract_tool_images(content.clone()).1,
                    [ImageContent {
                        data: "YQ==".into(),
                        mime_type: "image/png".into(),
                    }]
                );
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else {
                assert!(request.tools.iter().any(|tool| tool.name == READ_TOOL));
                vec![Ok(ModelEvent::Complete {
                    calls: vec![ToolCall {
                        id: "read".into(),
                        name: READ_TOOL.into(),
                        arguments: json!({"uri":"mock://image"}).to_string(),
                    }],
                    usage: None,
                })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/image-resource", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let scenario = async {
        let server_name = "s".repeat(54);
        let config: pi_rs_coding_agent::mcp::ServerConfig = serde_json::from_value(json!({
            "url":url,"oauth":false,"exposure":"direct"
        }))
        .unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        args.workspace = workspace.path().into();
        let catalog = Arc::new(LiveMcpCatalog {
            args,
            builtin_tool_search: false,
            resources: Default::default(),
            configured_namespaces: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                installed_ids: Default::default(),
                servers: Vec::new(),
                declarations: Default::default(),
            }),
            startups: Default::default(),
            allow_background,
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        // Model adapters keep this handle while discovery publishes a new snapshot.
        let model_catalog = catalog.clone();
        let workspace_path = workspace.path().to_owned();
        let name = server_name.clone();
        let server_config = config.clone();
        let connect =
            async move { McpExtension::connect(&name, &server_config, &workspace_path).await };
        let mut registry = Registry::default();
        if allow_background {
            let attempt =
                mcp_config::BackgroundDiscovery::spawn(server_name.clone(), config, false, |_| {
                    connect
                });
            let ready = attempt.readiness();
            catalog
                .startups
                .lock()
                .unwrap()
                .pending
                .insert(server_name, attempt);
            assert!(!registry.has_tool(READ_TOOL));
            ready.await;
            registry = catalog
                .publish_startups(&registry, false)
                .await
                .unwrap()
                .unwrap()
                .registry;
        } else {
            let server = Arc::new(connect.await.unwrap());
            registry.register(server.clone()).unwrap();
            let mut names = McpToolNameOwners::default();
            names.remember(&server);
            catalog.record_publication(names);
            let mut state = catalog.state.lock().unwrap();
            state.installed_ids.insert(server.id().to_owned());
            state.servers.push(server);
        }
        assert!(registry.has_tool(READ_TOOL));
        let session_path = workspace.path().join("reader.jsonl");
        let model = Arc::new(ReadImageModel(model_catalog));
        let mut sdk = pi_rs::SessionBuilder::new(model.clone(), "fixture")
            .registry(registry)
            .open(&session_path)
            .unwrap();
        assert_eq!(sdk.prompt("Read the image").await.unwrap(), "done");
        {
            let journal = sdk.journal().unwrap();
            let result = journal
                .records()
                .iter()
                .find(|record| matches!(&record.event, pi_rs::Event::ToolFinished { .. }))
                .unwrap();
            let pi_rs::Event::ToolFinished { outcome, .. } = &result.event else {
                unreachable!();
            };
            let body: serde_json::Value = serde_json::from_str(&outcome.tool_content()).unwrap();
            assert_eq!(body["data"]["contents"][0]["blob"], "YQ==");
            assert!(body["data"].get("piRsResourceReader").is_none());
            assert_eq!(
                journal.record_metadata(result.id).unwrap()["piRsResourceReader"],
                READ_TOOL
            );
        }
        drop(sdk);

        catalog.close().await;
        // Reopen without the server or its registry. The saved execution still identifies the read.
        let mut reopened = pi_rs::SessionBuilder::new(model, "fixture")
            .open(&session_path)
            .unwrap();
        assert_eq!(
            reopened.prompt("Review the earlier image").await.unwrap(),
            "done"
        );
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn shortened_mcp_tools_respect_exclusions_at_startup_and_catalog_refresh() {
    const READ_TOOL: &str = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5ef8d296";

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/image-resource", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let scenario = async {
        let server_name = "s".repeat(54);
        let server_pattern = format!("mcp__{server_name}__*");
        let logical_name = format!("mcp__{server_name}__read_resource");
        let config = serde_json::from_value(json!({
            "url":url,"oauth":false,"exposure":"direct"
        }))
        .unwrap();
        let direct = Arc::new(
            McpExtension::connect(&server_name, &config, workspace.path())
                .await
                .unwrap(),
        );
        let deferred = Arc::new(direct.with_exposure("deferred".into()));
        for pattern in [server_pattern.as_str(), logical_name.as_str(), READ_TOOL] {
            let mut args =
                Cli::try_parse_from(["pi", "--offline", "--no-trust", "--exclude-tools", pattern])
                    .unwrap();
            args.workspace = workspace.path().into();
            let mut configured = [direct.clone()];
            let (mut registry, names) = compose_startup_extensions(
                vec![],
                &Default::default(),
                true,
                &mut configured,
                &mut [],
            )
            .unwrap();
            let previous = McpCatalogState {
                installed_ids: [configured[0].id().to_owned()].into(),
                servers: configured.to_vec(),
                declarations: Default::default(),
            };
            let catalog = LiveMcpCatalog {
                args,
                builtin_tool_search: false,
                resources: Default::default(),
                configured_namespaces: Default::default(),
                state: std::sync::Mutex::new(previous.clone()),
                startups: Default::default(),
                allow_background: true,
                refresh: tokio::sync::Mutex::new(()),
                closing: Default::default(),
            };
            catalog.record_publication(names);
            let check_registry = |registry: &Registry| {
                let callable = registry.callable_tool_names();
                assert!(!callable.iter().any(|name| name == READ_TOOL), "{pattern}");
                assert_eq!(callable.is_empty(), pattern == server_pattern, "{pattern}");
            };

            assert!(registry.has_tool(READ_TOOL));
            catalog
                .select_mcp_tools(&mut registry, &configured, None)
                .unwrap();
            check_registry(&registry);

            // An already connected server can change exposure and re-register its tools.
            let updated = catalog
                .prepare_refresh(&registry, &previous, vec![deferred.clone()], &[])
                .unwrap();
            check_registry(&updated.update.registry);

            // A server that connects later enters through the added catalog.
            let pending = McpCatalogState {
                servers: vec![],
                declarations: Default::default(),
                installed_ids: Default::default(),
            };
            let added = [deferred.clone()];
            let late = catalog
                .prepare_refresh(&Registry::default(), &pending, vec![], &added)
                .unwrap();
            check_registry(&late.update.registry);

            for prepared in [updated, late] {
                assert!(prepared.servers[0].has_deferred());
                let (_, documents, _) = tool_discovery(
                    &catalog.args,
                    &prepared.update.registry,
                    &prepared.servers,
                    &[],
                )
                .unwrap();
                assert!(
                    documents.iter().all(|doc| doc.tool.name != READ_TOOL),
                    "{pattern}"
                );
                assert_eq!(documents.is_empty(), pattern == server_pattern, "{pattern}");
            }
        }
        direct.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn tool_search_loads_the_published_name_for_an_unshortened_utf16_query() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let name = "s".repeat(54);
    let mut servers = Vec::new();
    let mut registry = Registry::default();
    for (server, endpoint) in [("other", "search-names"), (name.as_str(), "search-unicode")] {
        let config = serde_json::from_value(json!({
            "url":format!("{url}/{endpoint}"),"oauth":false,"exposure":"deferred"
        }))
        .unwrap();
        let server = Arc::new(
            McpExtension::connect(server, &config, workspace.path())
                .await
                .unwrap(),
        );
        registry.register(server.clone()).unwrap();
        servers.push(server);
    }
    let published = servers[1]
        .model_content_tools()
        .find(|(_, member, _)| *member == "get😀widget")
        .unwrap()
        .0;
    assert_eq!(published.len(), 64);
    assert!(!published.contains("widget"));

    let args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    let (_, documents, _) = tool_discovery(&args, &registry, &servers, &[]).unwrap();
    let search = mcp_tool_search(documents, &registry, &servers);
    let result = search.tools()[0]
        .invoke(
            json!({"query":"get😀widget","limit":1}),
            pi_rs::ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: CancellationToken::new(),
            },
        )
        .await;
    let pi_rs::Outcome::Structured { data, .. } = result else {
        panic!("expected a tool_search result");
    };
    assert_eq!(data["loaded"], json!([published]));
    assert_eq!(data["tools"][0]["name"], published);
    for server in servers {
        server.close().await;
    }
    peer.abort();
}

#[tokio::test]
async fn shared_unshortened_mcp_names_filter_every_colliding_member() {
    use pi_rs::RegistryRefresher as _;

    async fn search_widgets(
        args: &Cli,
        registry: &Registry,
        servers: &[Arc<McpExtension>],
        limit: usize,
    ) -> serde_json::Value {
        let (_, documents, _) = tool_discovery(args, registry, servers, &[]).unwrap();
        let search = mcp_tool_search(documents, registry, servers);
        let result = search.tools()[0]
            .invoke(
                json!({"query":"get_widget","limit":limit}),
                pi_rs::ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: CancellationToken::new(),
                },
            )
            .await;
        let pi_rs::Outcome::Structured { data, .. } = result else {
            panic!("expected a tool_search result");
        };
        data
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, Default::default(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let server_name = "s".repeat(47);
    let shared = format!("mcp__{server_name}__get_widget");
    let wildcard = format!("mcp__{}*__get_widget", "s".repeat(10));
    let individual = [
        format!("{shared}_7ce8120f"), // get-widget
        format!("{shared}_6bd8f149"), // get_widget
    ];
    assert_eq!(shared.len(), 64);
    let mut servers = Vec::new();
    for (name, endpoint) in [
        (server_name.as_str(), "shared-long-exclusion"),
        ("other", "search-names"),
    ] {
        let config = serde_json::from_value(json!({
            "url":format!("{url}/{endpoint}"),"oauth":false,"exposure":"deferred"
        }))
        .unwrap();
        servers.push(Arc::new(
            McpExtension::connect(name, &config, workspace.path())
                .await
                .unwrap(),
        ));
    }
    let (registry, names) =
        compose_startup_extensions(vec![], &Default::default(), true, &mut servers, &mut [])
            .unwrap();
    let members = |server: &McpExtension| {
        server
            .model_content_tools()
            .filter(|(_, member, _)| matches!(*member, "get-widget" | "get_widget" | "get.widget"))
            .map(|(published, _, _)| published.to_owned())
            .collect::<Vec<_>>()
    };
    let shortened = members(&servers[0]);
    let unrelated = members(&servers[1]);
    assert_eq!(shortened.len(), 2);
    assert_eq!(unrelated, ["mcp__other__get_widget"]);
    assert!(
        shortened
            .iter()
            .all(|name| name.len() == 64 && name != &shared)
    );
    assert_ne!(shortened[0], shortened[1]);

    let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
    args.workspace = workspace.path().into();
    let results = search_widgets(&args, &registry, &servers, 2).await;
    let loaded = results["loaded"].as_array().unwrap();
    assert_eq!(loaded.len(), 2);
    assert!(shortened.iter().all(|name| loaded.contains(&json!(name))));
    assert_eq!(
        results["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| &tool["name"])
            .collect::<Vec<_>>(),
        loaded.iter().collect::<Vec<_>>(),
    );

    let check_individual_exclusions = |servers: &[Arc<McpExtension>]| {
        let mut registry = Registry::default();
        for server in servers {
            registry.register(server.clone()).unwrap();
        }
        for (key, excluded) in individual.iter().zip(&shortened) {
            let mut args = args.clone();
            args.exclude_tools = Some(key.clone());
            let (selection, documents, _) = tool_discovery(&args, &registry, servers, &[]).unwrap();
            for tool in registry.tool_specs() {
                let expected = tool.name != *excluded;
                assert_eq!(
                    selection.callable(&tool.name),
                    expected,
                    "{key}: {}",
                    tool.name
                );
                assert_eq!(
                    documents.iter().any(|doc| doc.tool.name == tool.name),
                    expected,
                    "{key}: {}",
                    tool.name,
                );
            }
        }
    };
    check_individual_exclusions(&servers);

    for (flag, pattern, expected) in [
        ("--exclude-tools", shared.as_str(), [false, false]),
        ("--exclude-tools", wildcard.as_str(), [false, false]),
        ("--exclude-tools", shortened[0].as_str(), [false, true]),
        ("--tools", shared.as_str(), [false, false]),
        ("--tools", wildcard.as_str(), [false, false]),
        ("--tools", shortened[0].as_str(), [true, false]),
    ] {
        let mut args =
            Cli::try_parse_from(["pi", "--offline", "--no-trust", flag, pattern]).unwrap();
        args.workspace = workspace.path().into();
        let mut registry = registry.clone();
        let (selection, documents, hidden) =
            tool_discovery(&args, &registry, &servers, &[]).unwrap();
        select_tools(
            &mut registry,
            &selection,
            &hidden,
            &Default::default(),
            &args,
            &servers,
            &[],
        )
        .unwrap();
        let cases = shortened.iter().zip(expected).chain(
            unrelated
                .iter()
                .map(|name| (name, flag == "--exclude-tools")),
        );
        for (name, visible) in cases {
            assert_eq!(registry.has_tool(name), visible, "{flag} {pattern}: {name}");
            assert_eq!(
                documents.iter().any(|doc| doc.tool.name == *name),
                visible,
                "{flag} {pattern}: {name}"
            );
        }
    }

    let retained = servers[0]
        .model_content_tools()
        .find(|(_, member, _)| *member == "get-widget")
        .unwrap()
        .0
        .to_owned();
    let mut excluded = args.clone();
    excluded.exclude_tools = Some(shared.clone());
    let catalog = LiveMcpCatalog {
        args: excluded,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(McpCatalogState {
            installed_ids: servers
                .iter()
                .map(|server| server.id().to_owned())
                .collect(),
            declarations: Default::default(),
            servers,
        }),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    catalog.record_publication(names);
    let mut registry = registry;
    catalog
        .select_mcp_tools(&mut registry, &catalog.servers(), None)
        .unwrap();
    assert!(shortened.iter().all(|name| !registry.has_tool(name)));

    changes.hide_old.store(true, Ordering::SeqCst);
    prepare_catalog_recheck(&catalog).await;
    let refreshed = catalog
        .refresh_for_dispatch(&registry)
        .await
        .unwrap()
        .unwrap();
    let servers = catalog.servers();
    assert_eq!(members(&servers[0]), [retained.as_str()]);
    assert!(!refreshed.registry.has_tool(&retained));
    assert!(refreshed.registry.has_tool(&unrelated[0]));
    let (_, documents, _) =
        tool_discovery(&catalog.args, &refreshed.registry, &servers, &[]).unwrap();
    assert!(documents.iter().all(|doc| doc.tool.name != retained));
    check_individual_exclusions(&servers);

    // Search the same refreshed catalog with the exclusion cleared.
    let mut registry = Registry::default();
    for server in &servers {
        registry.register(server.clone()).unwrap();
    }
    assert!(registry.has_tool(&retained));
    let results = search_widgets(&args, &registry, &servers, 1).await;
    assert_eq!(results["loaded"], json!([retained]));
    assert_eq!(results["tools"][0]["name"], retained);

    changes.hide_old.store(false, Ordering::SeqCst);
    let mut registry = refreshed.registry;
    for replaced in [true, false] {
        changes.replace_widget.store(replaced, Ordering::SeqCst);
        prepare_catalog_recheck(&catalog).await;
        registry = catalog
            .refresh_for_dispatch(&registry)
            .await
            .unwrap()
            .unwrap()
            .registry;
        let servers = catalog.servers();
        let current = members(&servers[0]);
        assert_eq!(current.len(), 2);
        assert_eq!(current[0], retained);
        // A new spelling in the same collision has its own public name and
        // individual exclusion key. The returning owner gets its old name.
        assert_eq!(current[1] == shortened[1], !replaced);
        assert!(current.iter().all(|name| !registry.has_tool(name)));
        assert!(registry.has_tool(&unrelated[0]));
        check_individual_exclusions(&servers);
    }
    catalog.close().await;
    peer.abort();
}

#[tokio::test]
async fn legacy_mcp_exclusions_survive_startup_and_late_registration() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/exclusion-names", listener.local_addr().unwrap());
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, Default::default(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let config = serde_json::from_value(json!({
        "url":url,"oauth":false,"exposure":"deferred"
    }))
    .unwrap();
    let server = Arc::new(
        McpExtension::connect("docs", &config, workspace.path())
            .await
            .unwrap(),
    );
    let args = Cli::try_parse_from([
        "pi",
        "--offline",
        "--no-trust",
        "--exclude-tools",
        "mcp__docs__A_B,mcp__docs__read_resource_resource",
    ])
    .unwrap();
    let mut configured = [server.clone()];
    let (mut registry, names) =
        compose_startup_extensions(vec![], &Default::default(), true, &mut configured, &mut [])
            .unwrap();
    let previous = McpCatalogState {
        installed_ids: [configured[0].id().to_owned()].into(),
        declarations: Default::default(),
        servers: configured.to_vec(),
    };
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(previous),
        startups: Default::default(),
        allow_background: true,
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    catalog.record_publication(names);
    let check = |registry: &Registry, servers: &[Arc<McpExtension>]| {
        let (_, documents, _) = tool_discovery(&catalog.args, registry, servers, &[]).unwrap();
        for (published, member, _) in servers[0].model_content_tools() {
            let included = !matches!(member, "A😀B" | "read_resource");
            assert_eq!(registry.has_tool(published), included, "{published}");
            assert_eq!(
                documents.iter().any(|doc| doc.tool.name == published),
                included,
                "{published}",
            );
        }
    };
    catalog
        .select_mcp_tools(&mut registry, &configured, None)
        .unwrap();
    check(&registry, &configured);

    let empty = McpCatalogState {
        installed_ids: Default::default(),
        declarations: Default::default(),
        servers: vec![],
    };
    let late = catalog
        .prepare_refresh(
            &Registry::default(),
            &empty,
            vec![],
            std::slice::from_ref(&server),
        )
        .unwrap();
    check(&late.update.registry, &late.servers);

    let mut args = catalog.args.clone();
    args.exclude_tools = Some("mcp__docs__A_B_aacfb663".into());
    let retained = |server: &McpExtension| {
        server
            .model_content_tools()
            .find(|(_, member, _)| *member == "A😀B")
            .unwrap()
            .0
            .to_owned()
    };
    let published = retained(&configured[0]);
    let mut names = catalog.tool_name_owners();
    // A_B creates a collision only in the old normalization. The old
    // suffixed spelling must keep excluding just its owner after A_B leaves.
    for colliding in [true, false] {
        changes.hide_old.store(colliding, Ordering::SeqCst);
        let refreshed = Arc::new(server.refresh().await.unwrap());
        let refreshed = assign_mcp_tool_names(&registry, &names, refreshed);
        assert_eq!(retained(&refreshed), published);
        assert!(registry.replace(refreshed.clone()).unwrap());
        names.remember(&refreshed);
        let (selection, documents, _) =
            tool_discovery(&args, &registry, std::slice::from_ref(&refreshed), &[]).unwrap();
        for (name, _, _) in refreshed.model_content_tools() {
            assert_eq!(
                selection.callable(name),
                name != published.as_str(),
                "{name}"
            );
            assert_eq!(
                documents.iter().any(|doc| doc.tool.name == name),
                name != published.as_str(),
                "{name}",
            );
        }
    }

    server.close().await;
    peer.abort();
}

#[tokio::test]
async fn startup_mcp_short_names_outrank_hashes_and_live_owners_keep_their_names() {
    let short = format!("{}_35d47bf0", "a".repeat(40));
    let shared = format!("mcp__docs__v2__{short}");
    let long_alias = format!("mcp__docs__v2__{}_ba0652cd", "a".repeat(40));
    let short_alias = format!("mcp__docs__v2__{}_626ac1d2", "a".repeat(40));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let peer = serve_mcp_fixture(listener, Default::default(), Default::default());
    let workspace = tempfile::tempdir().unwrap();
    let scenario = async {
        let mut servers = Vec::new();
        for (name, path) in [("docs", "docs"), ("docs__v2", "docs-v2")] {
            let config = serde_json::from_value(json!({
                "url": format!("{url}/{path}"), "oauth": false, "exposure": "deferred"
            }))
            .unwrap();
            servers.push(Arc::new(
                McpExtension::connect(name, &config, workspace.path())
                    .await
                    .unwrap(),
            ));
        }
        for server in &servers {
            assert!(server.tools().iter().any(|tool| tool.spec().name == shared));
        }
        for configured_count in [1, 2] {
            let mut startup = servers.clone();
            let (configured, declared) = startup.split_at_mut(configured_count);
            let (mut registry, names) = compose_startup_extensions(
                Vec::new(),
                &Default::default(),
                true,
                configured,
                declared,
            )
            .unwrap();
            for server in declared {
                registry.register(server.clone()).unwrap();
            }
            assert_eq!(
                registry.registered_tool(&shared).unwrap().extension_id,
                "mcp-docs__v2"
            );
            assert_eq!(
                registry.registered_tool(&long_alias).unwrap().extension_id,
                "mcp-docs"
            );
            assert!(
                startup[0]
                    .deferred_tools()
                    .iter()
                    .any(|tool| tool.name == long_alias)
            );
            // Both servers have an ordinary tool that sanitizes to this name.
            // There is only one exact spelling to keep.
            assert_eq!(
                registry
                    .registered_tool("mcp__docs__v2__search")
                    .unwrap()
                    .extension_id,
                "mcp-docs"
            );
            assert_eq!(
                registry
                    .registered_tool("mcp__docs__v2__search_2c9336d2")
                    .unwrap()
                    .extension_id,
                "mcp-docs__v2"
            );

            let refreshed = Arc::new(servers[0].with_exposure("direct".into()));
            let refreshed = assign_mcp_tool_names(&registry, &names, refreshed);
            assert!(registry.replace(refreshed).unwrap());
            assert_eq!(
                registry.registered_tool(&long_alias).unwrap().extension_id,
                "mcp-docs"
            );
        }

        let (mut registry, mut names) = compose_startup_extensions(
            Vec::new(),
            &Default::default(),
            true,
            &mut [servers[0].clone()],
            &mut [],
        )
        .unwrap();
        let late = assign_mcp_tool_names(&registry, &names, servers[1].clone());
        registry.register(late.clone()).unwrap();
        names.remember(&late);
        assert_eq!(
            registry.registered_tool(&shared).unwrap().extension_id,
            "mcp-docs"
        );
        assert_eq!(
            registry.registered_tool(&short_alias).unwrap().extension_id,
            "mcp-docs__v2"
        );
        assert!(registry.try_unregister("mcp-docs").unwrap());
        let reconnected = assign_mcp_tool_names(&registry, &names, servers[0].clone());
        registry.register(reconnected).unwrap();
        assert_eq!(
            registry.registered_tool(&shared).unwrap().extension_id,
            "mcp-docs"
        );

        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        args.workspace = workspace.path().into();
        let catalog = LiveMcpCatalog {
            args,
            builtin_tool_search: false,
            configured_namespaces: Default::default(),
            resources: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                servers: vec![],
                declarations: Default::default(),
                installed_ids: Default::default(),
            }),
            startups: Default::default(),
            allow_background: true,
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        };
        let mut ready = Vec::new();
        for server in &servers {
            let name = server.server_name.clone();
            let server = server.as_ref().clone();
            let attempt = mcp_config::BackgroundDiscovery::spawn(
                name.clone(),
                serde_json::from_value(json!({"url":url,"oauth":false})).unwrap(),
                false,
                |_| async move { Ok(server) },
            );
            ready.push(attempt.readiness());
            catalog
                .startups
                .lock()
                .unwrap()
                .pending
                .insert(name, attempt);
        }
        futures_util::future::join_all(ready).await;
        let registry = catalog
            .publish_startups(&Registry::default(), false)
            .await
            .unwrap()
            .unwrap()
            .registry;
        assert_eq!(
            registry.registered_tool(&shared).unwrap().extension_id,
            "mcp-docs__v2"
        );
        assert_eq!(
            registry.registered_tool(&long_alias).unwrap().extension_id,
            "mcp-docs"
        );
        let mut args = catalog.args.clone();
        args.exclude_tools = Some(shared.clone());
        let (selection, _, _) = tool_discovery(&args, &registry, &catalog.servers(), &[]).unwrap();
        assert!(!selection.callable(&shared));
        assert!(selection.callable(&long_alias));
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn live_mcp_catalog_demotes_ineligible_schemas_before_dispatch() {
    use pi_rs::{Message, ModelEvent, ModelRequest, ModelStream, SessionBuilder, ToolCall};

    const DIRECT: &str = "mcp__sample__shared";
    const DEFERRED: &str = "mcp__sample__late";
    const HIDDEN: &str = "mcp__sample__hidden_bad";

    struct FixtureModel(Arc<FixtureChanges>, Arc<LiveMcpCatalog>);
    #[async_trait::async_trait]
    impl pi_rs::Model for FixtureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let declares = |name: &str| request.tools.iter().any(|tool| tool.name == name);
            let result = |id: &str| {
                request.messages.iter().find_map(|message| match message {
                    Message::Tool {
                        call_id,
                        content,
                        is_error,
                        ..
                    } if call_id == id => Some((content.as_str(), *is_error)),
                    _ => None,
                })
            };
            let call = |id: &str, name: &str, args: serde_json::Value| ToolCall {
                id: id.into(),
                name: name.into(),
                arguments: args.to_string(),
            };
            assert!(!declares(HIDDEN));
            let mut events = Vec::new();
            let calls = if let Some((output, is_error)) = result("script") {
                assert!(!is_error && output.contains("original value"), "{output}");
                for id in ["stale-direct", "stale-deferred"] {
                    let (output, is_error) = result(id).expect("stale tool result");
                    assert!(
                        is_error && output.contains("not registered or advertised"),
                        "{output}"
                    );
                }
                assert!(!declares(DIRECT));
                assert!(!declares(DEFERRED));
                events.push(Ok(ModelEvent::Text("done".into())));
                vec![]
            } else if result("load").is_some() {
                assert!(declares(DIRECT));
                assert!(declares(DEFERRED));
                self.0.ineligible.store(true, Ordering::SeqCst);
                prepare_catalog_recheck(&self.1).await;
                vec![
                    call("stale-direct", DIRECT, json!({})),
                    call("stale-deferred", DEFERRED, json!({})),
                    call(
                        "script",
                        "codemode",
                        json!({"code":r#"
                        const tool = await describeTool("mcp__sample__shared");
                        if (!tool.declaration.includes('"$value"?: string')) throw Error(tool.declaration);
                        const result = await tools.mcp__sample__shared({payload: {"$value": "original value"}});
                        text(result.structuredContent.received.payload.$value);
                    "#}),
                    ),
                ]
            } else {
                assert!(declares(DIRECT));
                assert!(!declares(DEFERRED));
                assert!(declares("codemode"));
                vec![call(
                    "load",
                    "tool_search",
                    json!({"query":"late","limit":1}),
                )]
            };
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/schemas", listener.local_addr().unwrap());
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let changes = Arc::new(FixtureChanges::default());
    let peer = serve_mcp_fixture(listener, events.clone(), changes.clone());
    let workspace = tempfile::tempdir().unwrap();
    let scenario = async {
        let config = serde_json::from_value(json!({
            "url":url, "oauth":false, "exposure":"direct",
            "toolExposure":{"late":"deferred", "eligible":"deferred", "hidden*":"hidden"}
        }))
        .unwrap();
        let server = Arc::new(
            pi_rs_coding_agent::mcp::McpExtension::connect("sample", &config, workspace.path())
                .await
                .unwrap(),
        );
        let mut registry = Registry::default();
        registry.register(server.clone()).unwrap();
        registry
            .register(Arc::new(pi_rs_extensions::codemode::Codemode::default()))
            .unwrap();
        registry
            .register(Arc::new(pi_rs_extensions::tool_search::ToolSearch::new(
                vec![],
            )))
            .unwrap();

        let mut args =
            Cli::try_parse_from(["pi", "--offline", "--no-trust", "--tools", "+codemode"]).unwrap();
        args.workspace = workspace.path().into();
        let catalog = Arc::new(LiveMcpCatalog {
            args,
            builtin_tool_search: true,
            resources: Default::default(),
            configured_namespaces: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                installed_ids: [server.id().to_owned()].into(),
                servers: vec![server],
                declarations: Default::default(),
            }),
            startups: Default::default(),
            allow_background: true,
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        let system_prompt = catalog
            .select_mcp_tools(&mut registry, &catalog.servers(), None)
            .unwrap();
        registry.set_refresher(catalog.clone());
        let mut session = SessionBuilder::new(
            Arc::new(FixtureModel(changes.clone(), catalog.clone())),
            "fixture",
        )
        .registry(registry)
        .system_prompt(system_prompt)
        .in_memory()
        .unwrap();
        assert_eq!(
            session
                .prompt("Check the MCP schema transition")
                .await
                .unwrap(),
            "done"
        );
        assert_eq!(*events.lock().unwrap(), ["/schemas", "/schemas:call"]);

        let servers = catalog.servers();
        assert!(servers[0].has_codemode());
        assert!(servers[0].has_deferred());
        for options in [None, Some("codemode,tool_search")] {
            let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
            args.tools = options.map(str::to_owned);
            let (_, documents, _) =
                tool_discovery(&args, &Registry::default(), &servers, &[]).unwrap();
            assert!(
                documents
                    .iter()
                    .any(|document| document.tool.name == "mcp__sample__eligible")
            );
            assert!(documents.iter().all(|document| {
                ![DIRECT, DEFERRED, HIDDEN].contains(&document.tool.name.as_str())
            }));
        }
        catalog.close().await;
    };
    let result = tokio::time::timeout(Duration::from_secs(15), scenario).await;
    peer.abort();
    result.unwrap();
}

#[tokio::test]
async fn mcp_demotion_auto_activates_only_a_tool_that_reaches_mcp() {
    struct NameOnly;
    #[async_trait::async_trait]
    impl pi_rs::Tool for NameOnly {
        fn spec(&self) -> pi_rs::ToolSpec {
            pi_rs::ToolSpec {
                name: "codemode".into(),
                description: "An unrelated extension tool".into(),
                parameters: json!({"type": "object"}),
            }
        }

        async fn invoke(&self, _: serde_json::Value, _: pi_rs::ToolContext) -> pi_rs::Outcome {
            pi_rs::Outcome::Succeeded("unrelated tool".into())
        }
    }
    impl Extension for NameOnly {
        fn id(&self) -> &str {
            "name-only"
        }
        fn tools(&self) -> Vec<Arc<dyn pi_rs::Tool>> {
            vec![Arc::new(NameOnly)]
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/old", listener.local_addr().unwrap());
    let changes = Arc::new(FixtureChanges::default());
    changes.ineligible.store(true, Ordering::SeqCst);
    let peer = serve_mcp_fixture(listener, Default::default(), changes);
    let workspace = tempfile::tempdir().unwrap();
    let project = workspace.path().join(".pi");
    std::fs::create_dir(&project).unwrap();
    let mcp_config = project.join("mcp.json");
    let set_auto = |enabled| {
        std::fs::write(
            &mcp_config,
            json!({"autoEnableCodemode": enabled}).to_string(),
        )
        .unwrap();
    };
    set_auto(true);

    let config = serde_json::from_value(json!({
        "url": url, "oauth": false, "exposure": "direct"
    }))
    .unwrap();
    let server = Arc::new(
        pi_rs_coding_agent::mcp::McpExtension::connect("sample", &config, workspace.path())
            .await
            .unwrap(),
    );
    let mut args = Cli::try_parse_from(["pi", "--offline", "--trust"]).unwrap();
    args.workspace = workspace.path().into();
    args.trusted = true;
    let servers = [server.clone()];
    let selected = |registry: &Registry, tools: Option<&str>| {
        let mut args = args.clone();
        args.tools = tools.map(str::to_owned);
        let (selection, _, _) = tool_discovery(&args, registry, &servers, &[]).unwrap();
        selection.includes("codemode")
    };

    assert_eq!(server.demoted_direct_tools().len(), 1);
    assert!(server.demoted_direct_tools().contains("shared"));
    let mut registry = Registry::default();
    registry.register(server.clone()).unwrap();
    assert!(!selected(&registry, None));

    // Simulate a disabled built-in with another extension using its name.
    registry.register(Arc::new(NameOnly)).unwrap();
    assert!(!selected(&registry, None));
    assert!(selected(&registry, Some("+codemode")));

    registry.try_unregister("name-only").unwrap();
    registry
        .register(Arc::new(pi_rs_extensions::codemode::Codemode::default()))
        .unwrap();
    assert!(selected(&registry, None));
    assert!(!selected(&registry, Some("-codemode")));
    set_auto(false);
    assert!(!selected(&registry, None));
    assert!(selected(&registry, Some("+codemode")));

    server.close().await;
    peer.abort();
}
