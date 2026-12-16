use pi_rs_core::{
    Extension, ExtensionResult, ExtensionState, Message, Model, ModelEvent, ModelRequest,
    ModelStream, Notification, Outcome, Registry, Result, SessionBuilder, Tool, ToolCall,
    ToolContext, ToolHost, ToolLoadout, ToolSpec,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::Arc,
};

struct FixtureExtension {
    id: &'static str,
    names: Vec<&'static str>,
    source: Option<PathBuf>,
}
impl Extension for FixtureExtension {
    fn id(&self) -> &str {
        self.id
    }
    fn command_source(&self) -> Option<&Path> {
        self.source.as_deref()
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        self.names
            .iter()
            .map(|&name| Arc::new(FixtureTool(name)) as Arc<dyn Tool>)
            .collect()
    }
}
struct FixtureTool(&'static str);
#[async_trait::async_trait]
impl Tool for FixtureTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.0.into(),
            description: format!("description for {}", self.0),
            parameters: json!({"type":"object"}),
        }
    }
    fn is_model_declarable(&self) -> bool {
        self.0 != "script_only"
    }
    fn direct_call_error(&self, name: &str, loadout: &ToolLoadout<'_>) -> Option<String> {
        if self.0 == "a_panicking_advisor" && matches!(name, "boom" | "mistyped") {
            panic!("advisor failed");
        }
        if self.0 != "advisor" || name != "mistyped" {
            return None;
        }
        assert!(loadout.declared.contains("advisor"));
        assert!(!loadout.declared.contains("script_only"));
        assert!(
            loadout
                .callable
                .iter()
                .any(|tool| tool.name == "script_only")
        );
        Some("Use plain for this operation".into())
    }
    fn reaches_tools(&self) -> bool {
        self.0 == "probe"
    }
    fn script_output_schema(&self) -> Option<Arc<Value>> {
        (self.0 != "plain").then(|| Arc::new(json!({"type":"string","title":self.0})))
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        Outcome::Succeeded("ok".into())
    }
    async fn invoke_with_host(
        &self,
        arguments: Value,
        context: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        if self.0 == "probe" {
            return Outcome::Succeeded(host.call("mistyped", json!({})).await.tool_content());
        }
        self.invoke(arguments, context).await
    }
}
struct UnusedModel;
#[async_trait::async_trait]
impl Model for UnusedModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        unreachable!()
    }
}
fn extension(
    id: &'static str,
    names: Vec<&'static str>,
    source: Option<&str>,
) -> Arc<dyn Extension> {
    Arc::new(FixtureExtension {
        id,
        names,
        source: source.map(PathBuf::from),
    })
}

#[tokio::test]
async fn registry_and_sdk_report_owners_sources_and_active_selection() {
    let mut registry = Registry::default();
    registry
        .register(extension(
            "remote",
            vec!["zeta", "alpha"],
            Some("/extension/path"),
        ))
        .unwrap();
    registry
        .register(extension("builtin", vec!["beta"], None))
        .unwrap();
    registry
        .set_active_tools(["alpha".into(), "beta".into()])
        .unwrap();
    let info = registry.registered_tool_info();
    assert_eq!(
        info.iter()
            .map(|item| item.spec.name.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "beta", "zeta"]
    );
    assert_eq!(info[0].extension_id, "remote");
    assert_eq!(
        info[0].extension_source_path.as_deref(),
        Some(Path::new("/extension/path"))
    );
    assert_eq!(info[0].spec.description, "description for alpha");
    assert!(info[0].active && info[1].active && !info[2].active);
    assert_eq!(info[1].extension_id, "builtin");
    assert!(info[1].extension_source_path.is_none());
    assert!(registry.has_tool("zeta"));
    for item in &info {
        assert_eq!(
            registry.registered_tool(&item.spec.name).as_ref(),
            Some(item)
        );
    }
    for unknown in ["Zeta", " zeta", "missing", ""] {
        assert_eq!(registry.registered_tool(unknown), None);
    }
    assert_eq!(
        registry
            .active_tool_specs()
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "beta"]
    );
    assert!(registry.set_active_tools(["missing".into()]).is_err());
    assert_eq!(registry.registered_tool_info(), info);
    let session = SessionBuilder::new(Arc::new(UnusedModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();
    assert_eq!(session.registered_tool_info(), info);
    assert_eq!(session.tools().len(), 3);
    assert_eq!(session.registered_tool("alpha").as_ref(), Some(&info[0]));
    assert_eq!(session.registered_tool("zeta").as_ref(), Some(&info[2]));
    assert_eq!(session.registered_tool("missing"), None);
}

#[test]
fn callable_inventory_includes_programmatic_tools_and_tracks_selection_independently() {
    let mut registry = Registry::default();
    assert!(registry.callable_tool_names().is_empty());
    assert!(registry.script_output_schemas().is_empty());
    registry
        .register(extension(
            "provider",
            vec!["script_only", "plain", "alpha"],
            None,
        ))
        .unwrap();
    let names = ["alpha", "plain", "script_only"];
    let schemas = registry.script_output_schemas();
    assert_eq!(registry.callable_tool_names(), names);
    assert_eq!(schemas.len(), 2);
    assert_eq!(
        *schemas["script_only"],
        json!({"type":"string","title":"script_only"})
    );
    assert_eq!(*schemas["alpha"], json!({"type":"string","title":"alpha"}));
    let mut session = SessionBuilder::new(Arc::new(UnusedModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();
    assert_eq!(session.active_tool_names(), ["alpha", "plain"]);
    session.set_active_tools(["plain".into()]).unwrap();
    assert_eq!(session.active_tool_names(), ["plain"]);
    assert_eq!(session.callable_tool_names(), names);
    assert_eq!(session.script_output_schemas(), schemas);
    session.set_active_tools([]).unwrap();
    assert!(session.active_tool_names().is_empty());
    assert_eq!(session.callable_tool_names(), names);
    assert_eq!(session.script_output_schemas(), schemas);
}

#[test]
fn metadata_tracks_replacement_and_retain_without_stale_owners() {
    let mut registry = Registry::default();
    registry
        .register(extension("first", vec!["old"], Some("/old")))
        .unwrap();
    registry
        .register(extension("other", vec!["keep"], None))
        .unwrap();
    registry
        .set_active_tools(["old".into(), "keep".into()])
        .unwrap();
    assert!(
        registry
            .replace(extension("first", vec!["new"], Some("/new")))
            .unwrap()
    );
    let info = registry.registered_tool_info();
    assert_eq!(info.len(), 2);
    assert_eq!(info[1].spec.name, "new");
    assert_eq!(info[1].extension_id, "first");
    assert_eq!(
        info[1].extension_source_path.as_deref(),
        Some(Path::new("/new"))
    );
    assert!(!info[1].active);
    assert!(info[0].active);
    assert_eq!(registry.registered_tool("old"), None);
    assert_eq!(registry.callable_tool_names(), ["keep", "new"]);
    assert!(!registry.script_output_schemas().contains_key("old"));
    assert_eq!(registry.registered_tool("new").as_ref(), Some(&info[1]));
    registry.retain_tools(|tool| tool.name == "new");
    assert_eq!(registry.registered_tool_info().len(), 1);
    assert_eq!(registry.registered_tool_info()[0].spec.name, "new");
    assert_eq!(registry.registered_tool("keep"), None);
    assert_eq!(registry.callable_tool_names(), ["new"]);
    assert_eq!(registry.script_output_schemas().len(), 1);
    assert_eq!(registry.script_output_schemas()["new"]["title"], "new");
    assert_eq!(registry.registered_tool("new").as_ref(), Some(&info[1]));
}

struct AdviceModel(bool);

#[async_trait::async_trait]
impl Model for AdviceModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        const UNAVAILABLE: &str = "Tool did not start: tool is not registered or advertised";
        let result = |id: &str| {
            request.messages.iter().find_map(|message| match message {
                Message::Tool {
                    call_id, content, ..
                } if call_id == id => Some(content.as_str()),
                _ => None,
            })
        };
        let events = if let Some(direct) = result("mistyped") {
            let expected = if self.0 {
                "Tool did not start: Use plain for this operation"
            } else {
                UNAVAILABLE
            };
            assert_eq!(direct, expected);
            assert_eq!(result("boom"), Some(UNAVAILABLE));
            assert_eq!(result("probe"), Some(UNAVAILABLE));
            assert_eq!(result("plain"), Some("ok"));
            vec![
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ]
        } else {
            assert_eq!(
                request.tools.iter().any(|tool| tool.name == "advisor"),
                self.0
            );
            let calls = ["mistyped", "boom", "probe", "plain"]
                .into_iter()
                .map(|name| ToolCall {
                    id: name.into(),
                    name: name.into(),
                    arguments: "{}".into(),
                })
                .collect();
            vec![Ok(ModelEvent::Complete { calls, usage: None })]
        };
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[tokio::test]
async fn advertised_tool_can_explain_missing_direct_calls_without_intercepting_nested_calls() {
    for advisor_active in [true, false] {
        let mut registry = Registry::default();
        registry
            .register(extension(
                "fixtures",
                vec!["advisor", "plain", "probe", "script_only"],
                None,
            ))
            .unwrap();
        if !advisor_active {
            registry
                .set_active_tools(["plain".into(), "probe".into()])
                .unwrap();
        }
        let mut session = SessionBuilder::new(Arc::new(AdviceModel(advisor_active)), "fixture")
            .registry(registry)
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("Try the tools").await.unwrap(), "done");
    }
}

#[tokio::test]
async fn a_panicking_advisor_reports_an_error_and_keeps_dispatching() {
    let mut session = SessionBuilder::new(Arc::new(AdviceModel(true)), "fixture")
        .extension(extension("broken", vec!["a_panicking_advisor"], None))
        .unwrap()
        .extension(extension(
            "fixtures",
            vec!["advisor", "plain", "probe", "script_only"],
            None,
        ))
        .unwrap()
        .in_memory()
        .unwrap();
    let mut diagnostics = Vec::new();
    let reply = session
        .prompt_with_observer("Try the tools", &mut |event| {
            if let Notification::ExtensionLifecycleError {
                extension,
                event,
                message,
            } = event
            {
                diagnostics.push((extension.to_owned(), event, message.to_owned()));
            }
        })
        .await
        .unwrap();
    assert_eq!(reply, "done");
    assert_eq!(
        diagnostics,
        vec![
            (
                "broken".to_owned(),
                "direct_call_error",
                "advisor failed".to_owned()
            );
            2
        ]
    );
}

struct PanickingDeclarationProjection;

impl Extension for PanickingDeclarationProjection {
    fn id(&self) -> &str {
        "broken-projection"
    }

    fn update_tool_declarations_with_request_inputs(
        &self,
        tools: &mut Vec<ToolSpec>,
        _: Option<&ExtensionState>,
        _: Option<&BTreeSet<String>>,
    ) -> ExtensionResult<()> {
        // Reusing a partially updated projection would let the inactive advisor answer.
        tools.push(FixtureTool("advisor").spec());
        panic!("declaration projection failed");
    }
}

#[tokio::test]
async fn a_panicking_projection_reports_an_error_and_keeps_dispatching() {
    let mut registry = Registry::default();
    registry
        .register(extension(
            "fixtures",
            vec!["advisor", "plain", "probe", "script_only"],
            None,
        ))
        .unwrap();
    registry
        .register(Arc::new(PanickingDeclarationProjection))
        .unwrap();
    registry
        .set_active_tools(["plain".into(), "probe".into()])
        .unwrap();
    let mut session = SessionBuilder::new(Arc::new(AdviceModel(false)), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();
    let mut diagnostics = Vec::new();
    let reply = session
        .prompt_with_observer("Try the tools", &mut |event| {
            if let Notification::ExtensionLifecycleError {
                extension,
                event,
                message,
            } = event
            {
                diagnostics.push((extension.to_owned(), event, message.to_owned()));
            }
        })
        .await
        .unwrap();
    assert_eq!(reply, "done");
    assert_eq!(
        diagnostics,
        vec![
            (
                "broken-projection".to_owned(),
                "update_tool_declarations_with_request_inputs",
                "declaration projection failed".to_owned()
            );
            2
        ]
    );
}
