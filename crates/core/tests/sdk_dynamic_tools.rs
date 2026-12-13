use pi_rs_core::{
    Agent, CancellationToken, CommandCallbackFailure, Extension, ExtensionCommandEffects,
    ExtensionResult, ExtensionState, LifecycleEvent, Limits, MemoryStore, Message, Model,
    ModelEvent, ModelRequest, ModelStream, OperationState, Outcome, Registry, RegistryUpdate,
    Result, Session, SessionBuilder, Tool, ToolCall, ToolContext, ToolExecution, ToolHost,
    ToolSpec,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

struct Echo {
    name: String,
    prefix: &'static str,
    schema: Value,
}

impl Echo {
    fn new(name: &str, prefix: &'static str) -> Self {
        Self {
            name: name.into(),
            prefix,
            schema: json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"],
            }),
        }
    }
}

#[async_trait::async_trait]
impl Tool for Echo {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.clone(),
            description: if self.name == "my_echo" {
                "Echo a string".into()
            } else {
                self.prefix.into()
            },
            parameters: self.schema.clone(),
        }
    }

    fn execution(&self) -> ToolExecution {
        if self.prefix == "[read-only] " {
            ToolExecution::ParallelRead
        } else {
            ToolExecution::Sequential
        }
    }

    async fn invoke(&self, arguments: Value, _: ToolContext) -> Outcome {
        Outcome::Succeeded(format!(
            "{}{}",
            self.prefix,
            arguments["text"].as_str().unwrap()
        ))
    }
}

#[derive(Default)]
struct DynamicExtension {
    startup_host: Mutex<Option<Arc<dyn ToolHost>>>,
    command_host: Mutex<Option<Arc<dyn ToolHost>>>,
}

fn startup_usage() -> pi_rs_core::UsageRecord {
    serde_json::from_value(json!({
        "kind":"classifier", "provider":"fixture", "model":"startup",
        "usage":{"input":1,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":1,
                 "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
    }))
    .unwrap()
}

#[async_trait::async_trait]
impl Extension for DynamicExtension {
    fn id(&self) -> &str {
        "echo_extension"
    }

    fn command_source(&self) -> Option<&Path> {
        Some(Path::new("echo-extension"))
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    fn supports_tool_registration_on_start(&self) -> bool {
        true
    }

    async fn lifecycle_with_host(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<()> {
        if matches!(event, LifecycleEvent::SessionStart { .. }) {
            assert!(host.supports_tool_registration());
            host.register_tool(Arc::new(Echo::new("echo_session", "[startup] ")))?;
            assert!(host.tools().iter().any(|tool| tool.name == "echo_session"));
            if host.supports_usage_records() {
                host.append_usage(startup_usage()).await?;
            }
            *self.startup_host.lock().unwrap() = Some(host);
        }
        Ok(())
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(Echo::new("echo_session", "[static] "))]
    }

    fn command_names(&self) -> Vec<&str> {
        vec!["add-echo-tool"]
    }

    fn supports_dynamic_tool_commands(&self) -> bool {
        true
    }

    fn command_effects_with_tool_registration(
        &self,
        _: &str,
        arguments: &str,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> std::result::Result<ExtensionCommandEffects, CommandCallbackFailure> {
        let (name, prefix) = match arguments {
            "replace_my_echo" => ("my_echo", "[replacement] "),
            "read_only_echo" => ("echo_session", "[read-only] "),
            name => (name, "[command] "),
        };
        let mut echo = Echo::new(name, prefix);
        if arguments == "bad_schema" {
            echo.schema = json!({"type":"object","properties":{"text":{"type":42}}});
        }
        host.register_tool(Arc::new(echo))
            .map_err(CommandCallbackFailure::Callback)?;
        assert!(host.tools().iter().any(|tool| tool.name == name));
        *self.command_host.lock().unwrap() = Some(host);
        Ok(ExtensionCommandEffects {
            state: None,
            actions: vec![],
        })
    }
}

struct OtherExtension;

impl Extension for OtherExtension {
    fn id(&self) -> &str {
        "other_extension"
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(Echo::new("occupied", "[other] "))]
    }
}

struct EchoModel;

#[async_trait::async_trait]
impl Model for EchoModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        let concluded = request
            .messages
            .iter()
            .any(|message| matches!(message, Message::Tool { .. }));
        assert_eq!(
            request
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["echo_session", "my_echo", "occupied"]
        );
        let mut events = Vec::new();
        let calls = if concluded {
            events.push(Ok(ModelEvent::Text("done".into())));
            vec![]
        } else {
            [
                ("echo_session", "startup"),
                ("my_echo", "command"),
                ("my_echo", "invalid"),
            ]
            .into_iter()
            .map(|(name, text)| ToolCall {
                id: text.into(),
                name: name.into(),
                arguments: if text == "invalid" {
                    "{}".into()
                } else {
                    json!({"text": text}).to_string()
                },
            })
            .collect()
        };
        events.push(Ok(ModelEvent::Complete { calls, usage: None }));
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[tokio::test]
async fn startup_and_command_tools_are_discoverable_and_dispatch_through_the_sdk() {
    let extension = Arc::new(DynamicExtension::default());
    let mut registry = Registry::default();
    registry.register(extension.clone()).unwrap();
    registry.register(Arc::new(OtherExtension)).unwrap();
    let mut sibling = SessionBuilder::new(Arc::new(EchoModel), "fixture")
        .registry(registry.clone())
        .in_memory()
        .unwrap();
    let mut session = SessionBuilder::new(Arc::new(EchoModel), "fixture")
        .registry(registry.clone())
        .in_memory()
        .unwrap();

    assert_eq!(session.callable_tool_names(), ["echo_session", "occupied"]);
    session.start().await.unwrap();
    assert_eq!(session.active_tool_names(), ["echo_session", "occupied"]);
    session
        .invoke_registered_command("add-echo-tool", "my_echo")
        .await
        .unwrap();
    assert_eq!(
        session.active_tool_names(),
        ["echo_session", "my_echo", "occupied"]
    );
    let registered = session.registered_tool("my_echo").unwrap();
    assert_eq!(registered.extension_id, "echo_extension");
    assert_eq!(
        registered.extension_source_path.as_deref(),
        Some(Path::new("echo-extension"))
    );

    for (name, message) in [
        ("bad name", "invalid or duplicate tool name"),
        ("bad_schema", "invalid JSON Schema"),
        ("occupied", "invalid or duplicate tool name"),
    ] {
        let error = session
            .invoke_registered_command("add-echo-tool", name)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
    for host in [&extension.startup_host, &extension.command_host] {
        let host = host.lock().unwrap().take().unwrap();
        assert!(!host.supports_tool_registration());
        assert!(!host.supports_usage_records());
        assert!(host.append_usage(startup_usage()).await.is_err());
        assert!(
            host.register_tool(Arc::new(Echo::new("stale", "")))
                .is_err()
        );
    }

    assert_eq!(
        session.prompt("exercise dynamic tools").await.unwrap(),
        "done"
    );
    let journal = session.journal().unwrap();
    let usage = journal
        .records()
        .iter()
        .filter_map(|entry| match &entry.event {
            pi_rs_core::Event::UsageRecorded { record } => Some(record),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(usage, [&startup_usage()]);
    let operations = journal.operations();
    let result = |id: &str| {
        &operations
            .iter()
            .find(|(call, _)| call.call.id == id)
            .unwrap()
            .1
    };
    assert!(
        matches!(result("startup"), OperationState::Finished(Outcome::Succeeded(text)) if text == "[startup] startup")
    );
    assert!(
        matches!(result("command"), OperationState::Finished(Outcome::Succeeded(text)) if text == "[command] command")
    );
    assert!(matches!(
        result("invalid"),
        OperationState::Finished(Outcome::Skipped(_))
    ));
    drop(journal);

    assert_eq!(registry.callable_tool_names(), ["echo_session", "occupied"]);
    sibling.start().await.unwrap();
    assert_eq!(sibling.callable_tool_names(), ["echo_session", "occupied"]);
}

#[tokio::test]
async fn reload_uses_an_isolated_registry_without_prior_command_tools() {
    let mut session = SessionBuilder::new(Arc::new(EchoModel), "fixture")
        .in_memory()
        .unwrap();
    session.start().await.unwrap();
    // A full reload starts a fresh extension instance and drops command registrations.
    let mut replacement = Registry::default();
    replacement
        .register(Arc::new(DynamicExtension::default()))
        .unwrap();
    let update = RegistryUpdate {
        registry: replacement,
        system_prompt: None,
    };
    session.reload(&update).await.unwrap();
    assert_eq!(session.callable_tool_names(), ["echo_session"]);
    session
        .invoke_registered_command("add-echo-tool", "only_this_load")
        .await
        .unwrap();
    assert_eq!(update.registry.callable_tool_names(), ["echo_session"]);
    assert_eq!(
        update
            .registry
            .registered_tool("echo_session")
            .unwrap()
            .spec
            .description,
        "[static] "
    );
    session.reload(&update).await.unwrap();
    assert_eq!(session.callable_tool_names(), ["echo_session"]);
}

#[tokio::test]
async fn runtime_registrations_preserve_host_selection_and_allow_owned_replacement() {
    let mut registry = Registry::default();
    registry
        .register(Arc::new(DynamicExtension::default()))
        .unwrap();
    registry.register(Arc::new(OtherExtension)).unwrap();
    registry.retain_tools(|spec| spec.name != "occupied");
    registry.set_active_tools([]).unwrap();
    registry.set_dynamic_tool_selection(|spec| match spec.name.as_str() {
        "excluded" => None,
        "private" => Some(false),
        _ => Some(true),
    });

    let mut session = SessionBuilder::new(Arc::new(EchoModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();
    session.start().await.unwrap();
    assert_eq!(session.active_tool_names(), ["echo_session"]);
    session
        .invoke_registered_command("add-echo-tool", "echo_session")
        .await
        .unwrap();
    assert_eq!(
        session
            .registered_tool("echo_session")
            .unwrap()
            .spec
            .description,
        "[command] "
    );
    session
        .invoke_registered_command("add-echo-tool", "private")
        .await
        .unwrap();
    assert!(!session.registered_tool("private").unwrap().active);
    session.set_active_tools([]).unwrap();
    for excluded in ["excluded", "occupied"] {
        let error = session
            .invoke_registered_command("add-echo-tool", excluded)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("excluded by the host"));
    }
    assert_eq!(session.callable_tool_names(), ["echo_session", "private"]);
    assert!(session.active_tool_names().is_empty());
}

struct PausingModel {
    requested: tokio::sync::Notify,
    replaced: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Model for PausingModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        let events = if matches!(request.messages.last(), Some(Message::Tool { .. })) {
            vec![
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ]
        } else {
            assert!(
                request
                    .tools
                    .iter()
                    .any(|spec| spec.name == "my_echo" && spec.description == "Echo a string")
            );
            self.requested.notify_one();
            self.replaced.notified().await;
            vec![Ok(ModelEvent::Complete {
                calls: vec![ToolCall {
                    id: "in-flight".into(),
                    name: "my_echo".into(),
                    arguments: r#"{"text":"first"}"#.into(),
                }],
                usage: None,
            })]
        };
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[tokio::test]
async fn another_session_cannot_replace_a_tool_already_offered_to_the_model() {
    let model = PausingModel {
        requested: tokio::sync::Notify::new(),
        replaced: tokio::sync::Notify::new(),
    };
    let mut registry = Registry::default();
    registry
        .register(Arc::new(DynamicExtension::default()))
        .unwrap();
    let agent = Agent {
        model: &model,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "",
        limits: Limits::default(),
    };
    let mut first = Session::with_store(MemoryStore::default()).unwrap();
    let mut second = Session::with_store(MemoryStore::default()).unwrap();
    let command = |session: &mut Session, name| {
        agent
            .extension_command(
                session,
                "echo_extension",
                "add-echo-tool",
                name,
                &mut |_| {},
            )
            .unwrap();
    };
    command(&mut first, "my_echo");
    let replace = async {
        model.requested.notified().await;
        command(&mut second, "replace_my_echo");
        model.replaced.notify_one();
    };
    let (_, mut input) = tokio::sync::mpsc::channel(1);
    let cancel = CancellationToken::new();
    let mut observe = |_: pi_rs_core::Notification<'_>| {};
    let (answer, ()) = tokio::join!(
        agent.run(
            &mut first,
            Some("echo first".into()),
            &mut input,
            &cancel,
            &mut observe
        ),
        replace,
    );
    assert_eq!(answer.unwrap(), "done");
    assert!(matches!(
        &first.operations()[0].1,
        OperationState::Finished(Outcome::Succeeded(result)) if result == "[command] first"
    ));
}

#[test]
fn clearing_runtime_tools_cannot_broaden_a_read_only_profile() {
    let mut registry = Registry::default();
    registry
        .register(Arc::new(DynamicExtension::default()))
        .unwrap();
    let agent = Agent {
        model: &EchoModel,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "",
        limits: Limits::default(),
    };
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    agent
        .extension_command(
            &mut session,
            "echo_extension",
            "add-echo-tool",
            "read_only_echo",
            &mut |_| {},
        )
        .unwrap();
    let mut restricted = registry
        .read_only_subset(&["echo_session".into()].into())
        .unwrap();
    restricted.clear_dynamic_tools();
    assert!(restricted.is_read_only());
    registry.clear_dynamic_tools();
    assert_eq!(
        registry
            .registered_tool("echo_session")
            .unwrap()
            .spec
            .description,
        "[static] "
    );
}

#[test]
fn rpc_submission_classifies_dynamic_registration_errors_as_callback_failures() {
    let mut registry = Registry::default();
    registry
        .register(Arc::new(DynamicExtension::default()))
        .unwrap();
    let agent = Agent {
        model: &EchoModel,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "",
        limits: Limits::default(),
    };
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    let error = agent
        .try_extension_command_with_submission(
            &mut session,
            "/add-echo-tool bad name",
            true,
            &mut |_| {},
        )
        .unwrap_err();
    assert!(matches!(error,
        pi_rs_core::CommandDispatchError::Callback { id, message }
        if id == "echo_extension" && message.contains("invalid or duplicate tool name")
    ));
    assert_eq!(registry.callable_tool_names(), ["echo_session"]);
}
