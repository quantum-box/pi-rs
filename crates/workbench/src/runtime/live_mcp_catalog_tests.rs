use super::*;
use clap::Parser;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Default)]
struct FixtureChanges {
    hide_old: AtomicBool,
    ineligible: AtomicBool,
    replace_widget: AtomicBool,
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
    let path = line
        .split_ascii_whitespace()
        .nth(1)
        .unwrap_or_default()
        .to_owned();
    let mut length = 0;
    loop {
        line.clear();
        if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    let request: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let result = match request["method"].as_str() {
        Some("initialize") => {
            initialized.lock().unwrap().push(path.clone());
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
                tools.extend(["A😀B", "A__B", "read😀resource"].map(|name| {
                    json!({"name":name,"inputSchema":{"type":"object"}})
                }));
                if changes.hide_old.load(Ordering::SeqCst) {
                    tools.push(json!({"name":"A_B","inputSchema":{"type":"object"}}));
                }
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
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
            names: Default::default(),
        }),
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
        registry
            .register_mcp_server("fixture-owner", server("old"))
            .unwrap();
        let updated = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(updated.has_tool("mcp__sample__old"));
        let old_connection = catalog.servers()[0].clone();
        assert!(updated.has_tool("mcp__sample__shared"));
        let reused = catalog.refresh(&updated).await.unwrap().unwrap();
        assert!(reused.registry.has_tool("mcp__sample__old"));

        changes.hide_old.store(true, Ordering::SeqCst);
        let mut updated = catalog
            .refresh_for_dispatch(&reused.registry)
            .await
            .unwrap()
            .unwrap()
            .registry;
        assert!(!updated.has_tool("mcp__sample__old"));
        assert!(updated.has_tool("mcp__sample__shared"));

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
async fn live_mcp_catalog_keeps_tool_names_with_their_owners_across_servers() {
    use pi_rs::RegistryRefresher as _;

    const PLAIN: &str = "mcp__docs__v2__search";
    const ALIAS: &str = "mcp__docs__v2__search_2c9336d2";
    const EXTENSION_TOOL: &str = "mcp__docs__v2__shared";
    const SHARED_ALIAS: &str = "mcp__docs__v2__shared_0b62d739";
    const SIBLING: &str = "mcp__docs__v2__docs_v2";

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
            names: Default::default(),
        }),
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

    let scenario = async {
        let mut registry = Registry::default();
        registry.register(Arc::new(Owner)).unwrap();
        registry
            .register_mcp_server("fixture-owner", docs())
            .unwrap();
        registry
            .register_mcp_server("fixture-owner", docs_v2())
            .unwrap();
        let registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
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
        ] {
            let mut args = catalog.args.clone();
            args.tools = Some(format!("codemode,{allow}"));
            let (selection, _, _) = tool_discovery(&args, &registry, &servers).unwrap();
            assert!(selection.includes(allow) && selection.callable(allow));
            assert!(!selection.includes(denied) && !selection.callable(denied));
            args.tools = None;
            args.exclude_tools = Some(allow.to_owned());
            let (selection, _, _) = tool_discovery(&args, &registry, &servers).unwrap();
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

        assert!(registry.unregister_mcp_server("fixture-owner", "docs"));
        assert!(registry.unregister_mcp_server("fixture-owner", "docs__v2"));
        let mut registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(!registry.has_tool(PLAIN));
        assert!(!registry.has_tool(ALIAS));

        registry
            .register_mcp_server("fixture-owner", docs_v2())
            .unwrap();
        let mut registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
        assert!(registry.has_tool(ALIAS));
        assert!(!registry.has_tool(PLAIN));
        registry
            .register_mcp_server("fixture-owner", docs())
            .unwrap();
        let registry = catalog.refresh(&registry).await.unwrap().unwrap().registry;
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
            (long_server.as_str(), "link-lookup", "docs", shortened.as_str()),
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
                    names: Default::default(),
                }),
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
                        spec.description == pi_rs_workbench::mcp::READ_RESOURCE_DESCRIPTION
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
        let config = serde_json::from_value(json!({
            "url":url,"oauth":false,"exposure":"direct"
        }))
        .unwrap();
        let server = Arc::new(
            McpExtension::connect(&server_name, &config, workspace.path())
                .await
                .unwrap(),
        );
        let mut registry = Registry::default();
        let mut names = McpToolNames::default();
        let server = assign_mcp_tool_names(&registry, &mut names, &server);
        registry.register(server.clone()).unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        args.workspace = workspace.path().into();
        let catalog = Arc::new(LiveMcpCatalog {
            args,
            builtin_tool_search: false,
            resources: Default::default(),
            configured_namespaces: Default::default(),
            state: std::sync::Mutex::new(McpCatalogState {
                installed_ids: [server.id().to_owned()].into(),
                servers: vec![server],
                declarations: Default::default(),
                names,
            }),
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        let session_path = workspace.path().join("reader.jsonl");
        let model = Arc::new(ReadImageModel(catalog.clone()));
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
                names,
            };
            let catalog = LiveMcpCatalog {
                args,
                builtin_tool_search: false,
                resources: Default::default(),
                configured_namespaces: Default::default(),
                state: std::sync::Mutex::new(previous.clone()),
                refresh: tokio::sync::Mutex::new(()),
                closing: Default::default(),
            };
            let check_registry = |registry: &Registry| {
                let callable = registry.callable_tool_names();
                assert!(!callable.iter().any(|name| name == READ_TOOL), "{pattern}");
                assert_eq!(callable.is_empty(), pattern == server_pattern, "{pattern}");
            };

            assert!(registry.has_tool(READ_TOOL));
            catalog.select_mcp_tools(&mut registry, &configured).unwrap();
            check_registry(&registry);

            // An already connected server can change exposure and re-register its tools.
            let updated = catalog
                .prepare_refresh(&registry, &previous, vec![deferred.clone()], &mut [])
                .unwrap();
            check_registry(&updated.update.registry);

            // A server that connects later enters through the added catalog.
            let pending = McpCatalogState {
                servers: vec![],
                declarations: Default::default(),
                names: Default::default(),
                installed_ids: Default::default(),
            };
            let mut added = [deferred.clone()];
            let late = catalog
                .prepare_refresh(&Registry::default(), &pending, vec![], &mut added)
                .unwrap();
            check_registry(&late.update.registry);

            for prepared in [updated, late] {
                assert!(prepared.servers[0].has_deferred());
                let (_, documents, _) =
                    tool_discovery(&catalog.args, &prepared.update.registry, &prepared.servers)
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
    let (_, documents, _) = tool_discovery(&args, &registry, &servers).unwrap();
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
        let (_, documents, _) = tool_discovery(args, registry, servers).unwrap();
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
            let (selection, documents, _) = tool_discovery(&args, &registry, servers).unwrap();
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
        let (selection, documents, hidden) = tool_discovery(&args, &registry, &servers).unwrap();
        select_tools(
            &mut registry,
            &selection,
            &hidden,
            &Default::default(),
            &args,
            &servers,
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
            names,
        }),
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let mut registry = registry;
    catalog
        .select_mcp_tools(&mut registry, &catalog.servers())
        .unwrap();
    assert!(shortened.iter().all(|name| !registry.has_tool(name)));

    changes.hide_old.store(true, Ordering::SeqCst);
    let refreshed = catalog
        .refresh_for_dispatch(&registry)
        .await
        .unwrap()
        .unwrap();
    let servers = catalog.servers();
    assert_eq!(members(&servers[0]), [retained.as_str()]);
    assert!(!refreshed.registry.has_tool(&retained));
    assert!(refreshed.registry.has_tool(&unrelated[0]));
    let (_, documents, _) = tool_discovery(&catalog.args, &refreshed.registry, &servers).unwrap();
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
        McpExtension::connect("docs", &config, workspace.path()).await.unwrap(),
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
        declarations: Default::default(),
        servers: configured.to_vec(),
        names,
    };
    let catalog = LiveMcpCatalog {
        args,
        builtin_tool_search: false,
        resources: Default::default(),
        configured_namespaces: Default::default(),
        state: std::sync::Mutex::new(previous),
        refresh: tokio::sync::Mutex::new(()),
        closing: Default::default(),
    };
    let check = |registry: &Registry, servers: &[Arc<McpExtension>]| {
        let (_, documents, _) = tool_discovery(&catalog.args, registry, servers).unwrap();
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
    catalog.select_mcp_tools(&mut registry, &configured).unwrap();
    check(&registry, &configured);

    let empty = McpCatalogState {
        installed_ids: Default::default(),
        declarations: Default::default(),
        servers: vec![],
        names: Default::default(),
    };
    let late = catalog
        .prepare_refresh(&Registry::default(), &empty, vec![], &mut [server.clone()])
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
    let mut names = catalog.snapshot().names;
    // A_B creates a collision only in the old normalization. The old
    // suffixed spelling must keep excluding just its owner after A_B leaves.
    for colliding in [true, false] {
        changes.hide_old.store(colliding, Ordering::SeqCst);
        let refreshed = Arc::new(server.refresh().await.unwrap());
        let refreshed = assign_mcp_tool_names(&registry, &mut names, &refreshed);
        assert_eq!(retained(&refreshed), published);
        assert!(registry.replace(refreshed.clone()).unwrap());
        let (selection, documents, _) =
            tool_discovery(&args, &registry, std::slice::from_ref(&refreshed)).unwrap();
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
            let (mut registry, mut names) = compose_startup_extensions(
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
            let refreshed = assign_mcp_tool_names(&registry, &mut names, &refreshed);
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
        let late = assign_mcp_tool_names(&registry, &mut names, &servers[1]);
        registry.register(late).unwrap();
        assert_eq!(
            registry.registered_tool(&shared).unwrap().extension_id,
            "mcp-docs"
        );
        assert_eq!(
            registry.registered_tool(&short_alias).unwrap().extension_id,
            "mcp-docs__v2"
        );
        assert!(registry.try_unregister("mcp-docs").unwrap());
        let reconnected = assign_mcp_tool_names(&registry, &mut names, &servers[0]);
        registry.register(reconnected).unwrap();
        assert_eq!(
            registry.registered_tool(&shared).unwrap().extension_id,
            "mcp-docs"
        );

        for server in servers {
            server.close().await;
        }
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

    struct FixtureModel(Arc<FixtureChanges>);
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
            pi_rs_workbench::mcp::McpExtension::connect("sample", &config, workspace.path())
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
                names: Default::default(),
            }),
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        let system_prompt = catalog
            .select_mcp_tools(&mut registry, &catalog.servers())
            .unwrap();
        registry.set_refresher(catalog.clone());
        let mut session = SessionBuilder::new(Arc::new(FixtureModel(changes.clone())), "fixture")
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
            let (_, documents, _) = tool_discovery(&args, &Registry::default(), &servers).unwrap();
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
        pi_rs_workbench::mcp::McpExtension::connect("sample", &config, workspace.path())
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
        let (selection, _, _) = tool_discovery(&args, registry, &servers).unwrap();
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
