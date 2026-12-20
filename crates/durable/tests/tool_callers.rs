use futures_util::{StreamExt, stream};
use pi_rs_core::{
    CancellationToken, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool,
    ToolCall, ToolContext, ToolSpec,
};
use pi_rs_durable::{
    extension::{Context, Extension, GenerationDecision, GenerationEvent, Hook},
    keyed_tool::{KeyedHost, KeyedTool, KeyedToolAdapter},
    recovery::{ReplayPolicy, UncertainPolicy},
    reset::ToolControl,
    runtime::{Config, Harness, Options, RegisteredTool, ToolCallers},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct TestModel {
    first: &'static str,
    arguments: &'static str,
    follow_hint: bool,
    requests: Mutex<Vec<Vec<String>>>,
    latest_messages: Mutex<Vec<Message>>,
    attempts: AtomicUsize,
}
#[async_trait::async_trait]
impl Model for TestModel {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        self.requests
            .lock()
            .unwrap()
            .push(request.tools.iter().map(|s| s.name.clone()).collect());
        let calls = match self.attempts.fetch_add(1, Ordering::SeqCst) {
            0 => vec![ToolCall {
                id: "one".into(),
                name: self.first.into(),
                arguments: self.arguments.into(),
            }],
            1 if self.follow_hint => {
                let hint = tool_message(&request.messages, "one");
                let (_, example) = hint.split_once("script, as `").expect(hint);
                let (expression, _) = example.split_once('`').expect(hint);
                let callee = expression.strip_suffix("(args)").expect(hint);
                vec![ToolCall {
                    id: "script".into(),
                    name: "codemode".into(),
                    arguments: serde_json::json!({ "code": format!("return {callee}({{}});") })
                        .to_string(),
                }]
            }
            _ => vec![],
        };
        *self.latest_messages.lock().unwrap() = request.messages;
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("answer".into())),
            Ok(ModelEvent::Complete { calls, usage: None }),
        ])
        .boxed())
    }
}
struct Child(&'static str, Arc<AtomicUsize>);
#[async_trait::async_trait]
impl Tool for Child {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.0.into(),
            description: String::new(),
            parameters: serde_json::json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
        self.1.fetch_add(1, Ordering::SeqCst);
        Outcome::Succeeded("child ran".into())
    }
}
struct Parent {
    target: &'static str,
    seen: Arc<Mutex<Vec<String>>>,
    add: bool,
}
#[async_trait::async_trait]
impl KeyedTool for Parent {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "parent".into(),
            description: String::new(),
            parameters: serde_json::json!({"type":"object"}),
        }
    }
    async fn invoke(
        &self,
        _: serde_json::Value,
        _: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        _: KeyedHost,
    ) -> pi_rs_core::ToolReply {
        unreachable!()
    }
    async fn invoke_controlled(
        &self,
        _: serde_json::Value,
        _: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        host: KeyedHost,
    ) -> (pi_rs_core::ToolReply, ToolControl) {
        *self.seen.lock().unwrap() = host
            .ordinary()
            .tools()
            .iter()
            .map(|s| s.name.clone())
            .collect();
        let result = host
            .call_keyed("child", self.target, serde_json::json!({}))
            .await;
        (
            Outcome::Succeeded(format!("{result:?}")).into(),
            ToolControl {
                add_tools: if self.add {
                    vec!["hidden".into()]
                } else {
                    vec![]
                },
                ..Default::default()
            },
        )
    }
}
struct SnapshotHook(Arc<Mutex<Vec<serde_json::Value>>>);
#[async_trait::async_trait]
impl Hook for SnapshotHook {
    async fn generation(
        &self,
        event: GenerationEvent,
        _: &serde_json::Value,
        context: &Context<'_>,
    ) -> Result<GenerationDecision, String> {
        if event == GenerationEvent::BeforeRequest {
            self.0
                .lock()
                .unwrap()
                .push(context.snapshot["tool_filters"]["callers"].clone());
        }
        Ok(GenerationDecision::Pass)
    }
}
fn options(
    model: Arc<TestModel>,
    target: &'static str,
    seen: Arc<Mutex<Vec<String>>>,
    effects: Arc<AtomicUsize>,
) -> Options {
    let mut tools: Vec<RegisteredTool> = ["hidden", "modelonly", "neither"]
        .into_iter()
        .map(|name| RegisteredTool {
            tool: Arc::new(Child(name, effects.clone())),
            replay: ReplayPolicy::Safe,
        })
        .collect();
    tools.push(
        Arc::new(KeyedToolAdapter::new(Parent {
            target,
            seen,
            add: true,
        }))
        .register(ReplayPolicy::Safe),
    );
    Options {
        model,
        tools,
        restart_limit: 3,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    }
}
fn config() -> Config {
    Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 64,
    }
}
fn model(first: &'static str) -> Arc<TestModel> {
    model_with_arguments(first, "{}")
}

fn model_with_arguments(first: &'static str, arguments: &'static str) -> Arc<TestModel> {
    test_model(first, arguments, false)
}

fn test_model(first: &'static str, arguments: &'static str, follow_hint: bool) -> Arc<TestModel> {
    Arc::new(TestModel {
        first,
        arguments,
        follow_hint,
        requests: Mutex::new(vec![]),
        latest_messages: Mutex::new(vec![]),
        attempts: AtomicUsize::new(0),
    })
}
fn configure(h: &mut Harness, id: uuid::Uuid) {
    h.set_tool_callers(id, "parent".into(), Some(ToolCallers::ModelOnly))
        .unwrap();
    h.set_tool_callers(id, "modelonly".into(), Some(ToolCallers::ModelOnly))
        .unwrap();
    h.set_tool_callers(id, "hidden".into(), Some(ToolCallers::ToolsOnly))
        .unwrap();
    h.set_tool_callers(id, "neither".into(), Some(ToolCallers::Neither))
        .unwrap();
}

#[tokio::test]
async fn caller_permissions_filter_model_and_nested_context_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let m = model("parent");
    let seen = Arc::new(Mutex::new(vec![]));
    let effects = Arc::new(AtomicUsize::new(0));
    let snapshots = Arc::new(Mutex::new(vec![]));
    let id;
    {
        let mut h = Harness::open_paused(
            &path,
            options(m.clone(), "hidden", seen.clone(), effects.clone()),
        )
        .unwrap();
        h.install_extension(Extension {
            name: "observe".into(),
            hooks: vec![Arc::new(SnapshotHook(snapshots.clone()))],
            ..Default::default()
        })
        .unwrap();
        id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["observe".into()]).unwrap();
        configure(&mut h, id);
        h.set_deferred_tools(id, vec!["hidden".into()]).unwrap();
        h.select_model_tools(
            id,
            Some(vec![
                "hidden".into(),
                "parent".into(),
                "modelonly".into(),
                "neither".into(),
            ]),
        )
        .unwrap();
        h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            *m.requests.lock().unwrap(),
            vec![vec!["parent", "modelonly"], vec!["parent", "modelonly"]]
        );
        assert_eq!(*seen.lock().unwrap(), vec!["hidden"]);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert_eq!(
            snapshots.lock().unwrap()[0]["hidden"],
            serde_json::json!("tools_only")
        );
        assert!(
            h.conversation(id)
                .unwrap()
                .tool_filters
                .model_add
                .is_empty()
        );
        let fork = h.fork(id).unwrap();
        assert_eq!(
            h.conversation(fork).unwrap().tool_filters.callers,
            h.conversation(id).unwrap().tool_filters.callers
        );
    }
    let mut h = Harness::open_paused(
        &path,
        options(m.clone(), "hidden", seen.clone(), effects.clone()),
    )
    .unwrap();
    h.install_extension(Extension {
        name: "observe".into(),
        hooks: vec![Arc::new(SnapshotHook(snapshots.clone()))],
        ..Default::default()
    })
    .unwrap();
    h.submit_and_run(id, None, "again".into(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        m.requests.lock().unwrap().last().unwrap(),
        &vec!["parent", "modelonly"]
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    h.select_model_tools_patch(id, vec![], vec!["hidden".into()])
        .unwrap();
    h.submit_and_run(
        id,
        None,
        "cannot load hidden".into(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        m.requests.lock().unwrap().last().unwrap(),
        &vec!["modelonly", "parent"]
    );
    h.select_model_tools(
        id,
        Some(vec!["hidden".into(), "parent".into(), "modelonly".into()]),
    )
    .unwrap();
    h.set_tool_callers(id, "hidden".into(), None).unwrap();
    h.submit_and_run(
        id,
        None,
        "default restored".into(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        m.requests.lock().unwrap().last().unwrap(),
        &vec!["hidden", "parent", "modelonly"]
    );
}

#[tokio::test]
async fn unoffered_model_call_cannot_bypass_caller_policy() {
    let dir = tempfile::tempdir().unwrap();
    let m = model("hidden");
    let seen = Arc::new(Mutex::new(vec![]));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut h = Harness::open_paused(
        dir.path().join("db"),
        options(m.clone(), "hidden", seen, effects.clone()),
    )
    .unwrap();
    let id = h.create_conversation(config()).unwrap();
    configure(&mut h, id);
    h.select_model_tools(id, Some(vec!["hidden".into(), "parent".into()]))
        .unwrap();
    h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(m.requests.lock().unwrap()[0], vec!["parent"]);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert!(h.conversation(id).unwrap().messages.iter().any(|message| matches!(message, Message::Tool { content, .. } if content.contains("unavailable"))));
}

#[tokio::test]
async fn denied_nested_call_never_executes_and_requires_reconciliation() {
    let dir = tempfile::tempdir().unwrap();
    let m = model("parent");
    let seen = Arc::new(Mutex::new(vec![]));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut options = options(m, "modelonly", seen.clone(), effects.clone());
    options.tools.push(RegisteredTool {
        tool: script_tool(),
        replay: ReplayPolicy::Safe,
    });
    let mut h = Harness::open_paused(dir.path().join("db"), options).unwrap();
    let id = h.create_conversation(config()).unwrap();
    configure(&mut h, id);
    h.set_tool_callers(id, "codemode".into(), Some(ToolCallers::ModelOnly))
        .unwrap();
    h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec!["hidden"]);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert!(h.blocked(id).unwrap().is_some());
    assert!(h.conversation(id).unwrap().tool_results.is_empty());
}

#[test]
fn invalid_caller_selection_is_rejected_without_changing_state() {
    let dir = tempfile::tempdir().unwrap();
    let m = model("parent");
    let mut h = Harness::open_paused(
        dir.path().join("db"),
        options(
            m,
            "hidden",
            Arc::new(Mutex::new(vec![])),
            Arc::new(AtomicUsize::new(0)),
        ),
    )
    .unwrap();
    let id = h.create_conversation(config()).unwrap();
    assert!(
        h.set_tool_callers(id, "".into(), Some(ToolCallers::Both))
            .is_err()
    );
    assert!(
        h.set_tool_callers(id, "missing".into(), Some(ToolCallers::Both))
            .is_err()
    );
    assert!(serde_json::from_str::<ToolCallers>("\"root\"").is_err());
    assert!(h.conversation(id).unwrap().tool_filters.callers.is_empty());
    h.submit(id, None, "queued".into()).unwrap();
    assert!(
        h.set_tool_callers(id, "hidden".into(), Some(ToolCallers::ToolsOnly))
            .is_err()
    );
    assert!(h.conversation(id).unwrap().tool_filters.callers.is_empty());
}

#[tokio::test]
async fn scheduler_enforces_persisted_caller_policy_after_reopen() {
    use pi_rs_durable::runtime::Scheduler;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let m = model("parent");
    let seen = Arc::new(Mutex::new(vec![]));
    let effects = Arc::new(AtomicUsize::new(0));
    let id;
    {
        let mut scheduler = Scheduler::open(
            &path,
            options(m.clone(), "hidden", seen.clone(), effects.clone()),
        )
        .unwrap();
        id = scheduler.create_conversation(config()).unwrap();
        scheduler
            .set_tool_callers(id, "parent".into(), Some(ToolCallers::ModelOnly))
            .unwrap();
        scheduler
            .set_tool_callers(id, "hidden".into(), Some(ToolCallers::ToolsOnly))
            .unwrap();
        scheduler.submit(id, None, "go".into()).unwrap();
        scheduler.wait(id).await.unwrap();
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert!(!m.requests.lock().unwrap()[0].contains(&"hidden".into()));
        scheduler.shutdown().await.unwrap();
    }
    let mut scheduler =
        Scheduler::open(&path, options(m.clone(), "hidden", seen, effects.clone())).unwrap();
    scheduler.submit(id, None, "again".into()).unwrap();
    scheduler.wait(id).await.unwrap();
    assert!(
        !m.requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .contains(&"hidden".into())
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    scheduler.shutdown().await.unwrap();
}

fn script_tool() -> Arc<dyn Tool> {
    use pi_rs_core::Extension as _;

    pi_rs_extensions::codemode::Codemode::default()
        .tools()
        .pop()
        .unwrap()
}

struct UnrelatedToolNamedCodemode;

#[async_trait::async_trait]
impl Tool for UnrelatedToolNamedCodemode {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "codemode".into(),
            description: String::new(),
            parameters: serde_json::json!({"type":"object"}),
        }
    }

    fn reaches_tools(&self) -> bool {
        true
    }

    async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
        Outcome::Succeeded("unrelated nested-tool runner".into())
    }
}

fn script_options(model: Arc<TestModel>, effects: Arc<AtomicUsize>) -> Options {
    let mut options = options(
        model,
        "modelonly",
        Arc::new(Mutex::new(vec![])),
        effects.clone(),
    );
    options.tools.push(RegisteredTool {
        tool: script_tool(),
        replay: ReplayPolicy::Safe,
    });
    for name in [
        "mcp__files__look-up",
        "mcp__files__look_up",
        "report-status",
    ] {
        options.tools.push(RegisteredTool {
            tool: Arc::new(Child(name, effects.clone())),
            replay: ReplayPolicy::Safe,
        });
    }
    options
}

fn tool_message<'a>(messages: &'a [Message], id: &str) -> &'a str {
    messages
        .iter()
        .find_map(|message| match message {
            Message::Tool {
                call_id, content, ..
            } if call_id == id => Some(content.as_str()),
            _ => None,
        })
        .unwrap()
}

fn assert_hint(messages: &[Message], hint: &str) {
    let content = tool_message(messages, "one");
    assert_eq!(content.matches(hint).count(), 1, "{content}");
    assert!(content.contains(&format!("<harness>\n[error] {hint}\n</harness>")));
}

#[tokio::test]
async fn script_only_diagnostic_is_saved_and_replayed_once() {
    for (name, callee, with_extension) in [
        ("report-status", "tools.report_status", false),
        (
            "mcp__files__look-up",
            "tools[\"mcp__files__look-up\"]",
            true,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        // Tool availability is checked before validating a model's arguments.
        let m = test_model(name, if with_extension { "{" } else { "{}" }, true);
        let effects = Arc::new(AtomicUsize::new(0));
        let options = script_options(m.clone(), effects.clone());
        let hint = format!(
            "Tool {name} is not available as a direct tool call: call it from a codemode script, as `await {callee}(args)`"
        );
        let (id, history_head, results) = {
            let mut h = Harness::open_paused(&path, options.clone()).unwrap();
            let id = h.create_conversation(config()).unwrap();
            if with_extension {
                h.install_extension(Extension {
                    name: "observe".into(),
                    hooks: vec![Arc::new(SnapshotHook(Arc::new(Mutex::new(vec![]))))],
                    ..Default::default()
                })
                .unwrap();
                h.select_extensions(id, vec!["observe".into()]).unwrap();
                h.set_tool_callers(id, name.into(), Some(ToolCallers::ToolsOnly))
                    .unwrap();
            } else {
                h.set_deferred_tools(id, vec![name.into()]).unwrap();
            }
            h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
                .await
                .unwrap();
            let request = &m.requests.lock().unwrap()[0];
            assert!(request.iter().any(|tool| tool == "codemode"));
            assert!(!request.iter().any(|tool| tool == name));
            assert_eq!(effects.load(Ordering::SeqCst), 1);
            let messages = m.latest_messages.lock().unwrap();
            assert_hint(&messages, &hint);
            assert!(tool_message(&messages, "script").contains("child ran"));
            let results = h.conversation(id).unwrap().tool_results;
            assert_eq!(results.len(), 2);
            assert!(!results[1].is_error);
            assert!(results[0].is_error);
            assert_eq!(results[0].diagnostics.len(), 1);
            assert_eq!(
                results[0].diagnostics[0].code.as_deref(),
                Some("tool_unavailable")
            );
            assert_eq!(results[0].diagnostics[0].message, hint);
            (id, h.history_head(id).unwrap(), results)
        };

        let reopened = Harness::open_paused(&path, options).unwrap();
        let conversation = reopened.conversation(id).unwrap();
        assert_eq!(conversation.tool_results, results);
        assert_hint(&conversation.messages, &hint);
        let history = reopened
            .history_through(
                id,
                pi_rs_durable::observer::Cursor(0),
                history_head,
                std::num::NonZeroUsize::new(100).unwrap(),
            )
            .unwrap();
        assert!(!history.has_more);
        assert_eq!(
            history.records.last().unwrap().value["tool_results"],
            serde_json::to_value(&results).unwrap(),
        );
    }
}

struct PanickingCodemodeAdvisor(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl Tool for PanickingCodemodeAdvisor {
    fn spec(&self) -> ToolSpec {
        UnrelatedToolNamedCodemode.spec()
    }

    fn direct_call_error(&self, _: &str, _: &pi_rs_core::ToolLoadout<'_>) -> Option<String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("codemode advisor failed");
    }

    async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
        panic!("the advisor tool should not be dispatched");
    }
}

struct InterruptAfterToolResult {
    model: Arc<TestModel>,
    cancel: CancellationToken,
}

#[async_trait::async_trait]
impl Model for InterruptAfterToolResult {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        if request
            .messages
            .iter()
            .any(|message| matches!(message, Message::Tool { call_id, .. } if call_id == "one"))
        {
            self.cancel.cancel();
            return Err(pi_rs_core::Error::Cancelled);
        }
        self.model.stream(request).await
    }
}

#[tokio::test]
async fn panicking_codemode_advisor_saves_fallback_once_across_resume() {
    for with_extension in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let model = model("report-status");
        let effects = Arc::new(AtomicUsize::new(0));
        let advice_attempts = Arc::new(AtomicUsize::new(0));
        let mut options = script_options(model.clone(), effects.clone());
        options
            .tools
            .iter_mut()
            .find(|entry| entry.tool.spec().name == "codemode")
            .unwrap()
            .tool = Arc::new(PanickingCodemodeAdvisor(advice_attempts.clone()));

        let install_observer = |h: &mut Harness| {
            if with_extension {
                h.install_extension(Extension {
                    name: "observe".into(),
                    hooks: vec![Arc::new(SnapshotHook(Arc::new(Mutex::new(vec![]))))],
                    ..Default::default()
                })
                .unwrap();
            }
        };
        let id = {
            let cancel = CancellationToken::new();
            let mut interrupting = options.clone();
            interrupting.model = Arc::new(InterruptAfterToolResult {
                model: model.clone(),
                cancel: cancel.clone(),
            });
            let mut h = Harness::open_paused(&path, interrupting).unwrap();
            let id = h.create_conversation(config()).unwrap();
            install_observer(&mut h);
            if with_extension {
                h.select_extensions(id, vec!["observe".into()]).unwrap();
            }
            h.set_deferred_tools(id, vec!["report-status".into()])
                .unwrap();
            assert!(matches!(
                h.submit_and_run(id, None, "go".into(), &cancel).await,
                Err(pi_rs_durable::runtime::Error::Interrupted)
            ));
            assert_eq!(advice_attempts.load(Ordering::SeqCst), 1);
            id
        };

        let mut reopened = Harness::open_paused(&path, options).unwrap();
        install_observer(&mut reopened);
        let recorded = reopened.conversation(id).unwrap().tool_results;
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0].is_error);
        assert_eq!(recorded[0].diagnostics.len(), 1);
        let diagnostic = &recorded[0].diagnostics[0];
        assert_eq!(diagnostic.code.as_deref(), Some("tool_skipped"));
        assert_eq!(diagnostic.message, "tool unavailable");

        reopened
            .resume_conversation(id, &CancellationToken::new())
            .await
            .unwrap();
        let conversation = reopened.conversation(id).unwrap();
        assert_eq!(conversation.tool_results, recorded);
        let messages = model.latest_messages.lock().unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|message| {
                    matches!(message, Message::Tool { call_id, .. } if call_id == "one")
                })
                .count(),
            1
        );
        assert!(tool_message(&messages, "one").contains("tool unavailable"));
        assert_eq!(model.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(advice_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn unrelated_denials_and_declared_tool_validation_keep_their_diagnostics() {
    for (target, scenario) in [
        ("report-status", "no codemode"),
        ("report-status", "unrelated tool named codemode"),
        ("report-status", "codemode not declared"),
        ("report-status", "globally excluded"),
        ("report-status", "neither caller"),
        ("report-status", "direct only"),
        ("report-status", "declared with malformed arguments"),
        ("pi_model_operation", "internal"),
        ("unregistered", "unregistered"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let validation = scenario == "declared with malformed arguments";
        let m = model_with_arguments(target, if validation { "{" } else { "{}" });
        let effects = Arc::new(AtomicUsize::new(0));
        let mut options = script_options(m.clone(), effects.clone());
        if scenario == "internal" {
            options.tools.push(RegisteredTool {
                tool: Arc::new(Child(target, effects.clone())),
                replay: ReplayPolicy::Safe,
            });
        } else if scenario == "no codemode" {
            options
                .tools
                .retain(|entry| entry.tool.spec().name != "codemode");
        } else if scenario == "unrelated tool named codemode" {
            options
                .tools
                .iter_mut()
                .find(|entry| entry.tool.spec().name == "codemode")
                .unwrap()
                .tool = Arc::new(UnrelatedToolNamedCodemode);
        }
        let mut h = Harness::open_paused(dir.path().join("db"), options).unwrap();
        let id = h.create_conversation(config()).unwrap();
        if !validation {
            h.set_deferred_tools(id, vec![target.into()]).unwrap();
        }
        match scenario {
            "codemode not declared" => h.select_model_tools(id, Some(vec![])).unwrap(),
            "globally excluded" => h.select_tools_except(id, vec![target.into()]).unwrap(),
            "neither caller" => h
                .set_tool_callers(id, target.into(), Some(ToolCallers::Neither))
                .unwrap(),
            "direct only" => h
                .set_tool_callers(id, target.into(), Some(ToolCallers::ModelOnly))
                .unwrap(),
            _ => {}
        }
        h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(effects.load(Ordering::SeqCst), 0, "{scenario}");
        let c = h.conversation(id).unwrap();
        assert_eq!(c.tool_results.len(), 1, "{scenario}");
        let result = &c.tool_results[0];
        assert!(result.is_error, "{scenario}");
        assert_eq!(result.diagnostics.len(), 1, "{scenario}");
        let diagnostic = &result.diagnostics[0];
        assert_eq!(
            diagnostic.code.as_deref(),
            Some("tool_skipped"),
            "{scenario}"
        );
        if validation {
            assert!(
                m.requests.lock().unwrap()[0]
                    .iter()
                    .any(|name| name == target)
            );
            assert!(
                diagnostic.message.starts_with("invalid tool arguments:"),
                "{}",
                diagnostic.message
            );
        } else {
            assert_eq!(diagnostic.message, "tool unavailable", "{scenario}");
        }
        if scenario == "codemode not declared" {
            let head = h.history_head(id).unwrap();
            h.select_model_tools(id, None).unwrap();
            let history = h
                .history_through(
                    id,
                    pi_rs_durable::observer::Cursor(0),
                    head,
                    std::num::NonZeroUsize::new(100).unwrap(),
                )
                .unwrap();
            assert_eq!(
                history.records.last().unwrap().value["tool_results"],
                serde_json::to_value(&c.tool_results).unwrap(),
            );
        }
    }
}

struct ImageOperation(Arc<AtomicUsize>);

impl ImageOperation {
    fn image() -> serde_json::Value {
        use base64::{Engine, engine::general_purpose::STANDARD};

        // A one-pixel GIF with a comment extension large enough to cross 64 KiB.
        let mut gif = STANDARD
            .decode("R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==")
            .unwrap();
        assert_eq!(gif.pop(), Some(0x3b));
        gif.extend([0x21, 0xfe]);
        for _ in 0..200 {
            gif.push(255);
            gif.extend([b'x'; 255]);
        }
        gif.extend([0, 0x3b]);
        serde_json::json!({"type":"image","mimeType":"image/gif","data":STANDARD.encode(gif)})
    }
}

#[async_trait::async_trait]
impl Tool for ImageOperation {
    fn spec(&self) -> ToolSpec {
        Child(pi_rs_core::CODE_MODE_MODEL_OPERATION, self.0.clone()).spec()
    }

    async fn invoke(&self, input: serde_json::Value, _: ToolContext) -> Outcome {
        let data = match input["action"].as_str() {
            Some("resolve") => serde_json::json!(true),
            Some("generateImages") => {
                self.0.fetch_add(1, Ordering::SeqCst);
                serde_json::json!({"provider":"local","model":"test","stopReason":"stop",
                    "timestamp":0,"output":[Self::image()]})
            }
            _ => panic!("unexpected model operation"),
        };
        Outcome::Structured {
            data,
            attachments: vec![],
        }
    }
}

// Even with a valid startup snapshot, an ordinary nested call must not
// inherit the allowance for a journalled Code Mode generation.
struct OrdinaryImageCall;

#[async_trait::async_trait]
impl Tool for OrdinaryImageCall {
    fn spec(&self) -> ToolSpec {
        UnrelatedToolNamedCodemode.spec()
    }
    fn reaches_tools(&self) -> bool {
        true
    }
    async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
    async fn invoke_with_host(
        &self,
        _: serde_json::Value,
        _: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        host: Arc<dyn pi_rs_core::ToolHost>,
    ) -> Outcome {
        host.code_mode_start(pi_rs_core::CodeModeStart {
            fingerprint: "ordinary".into(),
            registered_discovery: false,
            mcp_search_names: None,
            script_tool_namespaces: None,
            started_at_millis: 1,
            random_seed: 0,
            timeout_millis: None,
            max_output_tokens: 64,
            tools: host.tools(),
            namespaces: vec![],
            output_schemas: Default::default(),
            store: serde_json::json!({}),
        })
        .await
        .unwrap();
        host.call(
            pi_rs_core::CODE_MODE_MODEL_OPERATION,
            serde_json::json!({"action":"generateImages"}),
        )
        .await
    }
}

#[tokio::test]
async fn ordinary_nested_model_call_keeps_the_durable_result_limit() {
    check_generated_image(Arc::new(OrdinaryImageCall), true, false).await;
}

#[tokio::test]
async fn checkpointable_codemode_preserves_large_generated_image_and_unsafe_receipt() {
    for replay_safe in [true, false] {
        check_generated_image(script_tool(), replay_safe, true).await;
    }
}

async fn check_generated_image(parent: Arc<dyn Tool>, replay_safe: bool, journalled: bool) {
    use pi_rs_durable::{
        async_task_tool::{
            ReplaySafeAuthorization, UnsafeDurableAuthorization, checkpointable_leaf,
            checkpointable_tool, read_unsafe_durable_receipts,
            register_conversation_replay_safe_durable_tool,
            register_conversation_unsafe_durable_tool,
        },
        runtime::Scheduler,
        task_scheduler::Registry,
        task_store::TaskStore,
    };
    use std::time::Duration;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db");
    let m = model_with_arguments(
        "codemode",
        r#"{"code":"const r = await models.generateImages({provider:'local',id:'test'}, {input:[{type:'text',text:'draw'}]}); image(r.output[0]);"}"#,
    );
    let mut registry = Registry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let tool = checkpointable_leaf(Arc::new(ImageOperation(calls.clone())));
    let operation = if replay_safe {
        register_conversation_replay_safe_durable_tool(
            &mut registry,
            tool,
            "fixture-image",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
    } else {
        register_conversation_unsafe_durable_tool(
            &mut registry,
            tool,
            "fixture-image",
            1,
            vec![],
            UnsafeDurableAuthorization::interruption_requires_reconciliation(),
        )
    }
    .unwrap();
    let root = register_conversation_replay_safe_durable_tool(
        &mut registry,
        checkpointable_tool(parent, Duration::from_secs(30)),
        "image-script",
        1,
        vec![operation.clone()],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let mut scheduler = Scheduler::open_paused(
        &path,
        Options {
            model: m,
            tools: vec![root.register(), operation.register()],
            restart_limit: 3,
            max_turns: 2,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
    )
    .unwrap();
    let _driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler.create_conversation(config()).unwrap();
    scheduler
        .select_model_tools(id, Some(vec!["codemode".into()]))
        .unwrap();
    scheduler.submit(id, None, "go".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let store = durable_store::Store::open(path).unwrap();
    let child = TaskStore::new(&store)
        .list()
        .unwrap()
        .into_iter()
        .find(|entry| entry.task.input()["action"] == "generateImages")
        .unwrap();
    if !journalled {
        assert!(
            matches!(child.task.state(), pi_rs_durable::task::TaskState::Failed(reason) if reason == "durable result too large")
        );
        return;
    }
    let [result] = conversation.tool_results.as_slice() else {
        panic!("expected one tool result")
    };
    let message = tool_message(&conversation.messages, "one");
    assert!(
        !result.is_error,
        "{}",
        message.chars().take(560).collect::<String>()
    );
    assert!(result.metadata_truncated && result.structured_output.is_none());
    let output = pi_rs_core::project_tool_output_images(message, Some(true)).unwrap();
    let (envelope, _) = pi_rs_core::tool_output_envelope(message).unwrap();
    let saved = envelope["data"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .flat_map(str::lines)
        .find_map(|line| line.strip_prefix("Image saved to "))
        .unwrap();
    std::fs::remove_file(saved).unwrap();
    let image = ImageOperation::image();
    assert!(output.blocks.contains(&image));
    let receipts = read_unsafe_durable_receipts(&store, child.task.id()).unwrap();
    if replay_safe {
        assert!(receipts.is_empty());
        return;
    }
    let [receipt] = receipts.as_slice() else {
        panic!("expected one generation receipt")
    };
    let Outcome::Structured { data, .. } = &receipt.outcome else {
        panic!("missing image receipt")
    };
    assert!(data["output"][0] == image);
}

#[tokio::test]
async fn checkpointable_codemode_uses_its_authorized_namespace_catalog() {
    use pi_rs_durable::{
        async_task_tool::{
            ReplaySafeAuthorization, checkpointable_tool,
            register_conversation_replay_safe_durable_tool,
        },
        runtime::Scheduler,
        task::Task,
        task_scheduler::{Handler, Registry, Step},
        task_tool::TaskTool,
    };
    use std::time::Duration;

    for (name, real_codemode, use_allowlist, expect_hint) in [
        ("files__lookup", true, true, true),
        ("files__lookup", true, false, true),
        ("files__absent", true, true, false),
        ("files__lookup", false, true, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::default();
        let effects = Arc::new(AtomicUsize::new(0));
        let calls = effects.clone();
        let handler: Arc<dyn Handler> = Arc::new(move |_: &Task| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Step::Succeed(serde_json::json!("namespace child ran")))
        });
        assert!(registry.register_shared("files-lookup", true, handler.clone()));
        let leaf = Arc::new(TaskTool::new(
            Child("files__lookup", effects.clone()).spec(),
            "files-lookup",
            true,
            1,
            handler,
        ));
        let tool = if real_codemode {
            script_tool()
        } else {
            Arc::new(UnrelatedToolNamedCodemode)
        };
        let root = register_conversation_replay_safe_durable_tool(
            &mut registry,
            checkpointable_tool(tool, Duration::from_secs(5)),
            "script-root",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        registry
            .set_child_namespace(&root, "files", true, vec![leaf])
            .unwrap();
        let m = test_model(name, "{}", expect_hint);
        let options = Options {
            model: m.clone(),
            tools: vec![root.register()],
            restart_limit: 3,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let id = scheduler.create_conversation(config()).unwrap();
        if use_allowlist {
            scheduler
                .select_tools(id, Some(vec!["codemode".into()]))
                .unwrap();
        } else {
            scheduler
                .select_tools_except(id, vec![name.into()])
                .unwrap();
        }
        scheduler.submit(id, None, "go".into()).unwrap();
        tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
            .await
            .unwrap()
            .unwrap();

        let requests = m.requests.lock().unwrap();
        assert_eq!(requests.len(), if expect_hint { 3 } else { 2 });
        assert!(
            requests
                .iter()
                .all(|tools| tools.len() == 1 && tools[0] == "codemode")
        );
        let conversation = scheduler.conversation(id).unwrap();
        let result = &conversation.tool_results[0];
        assert!(result.is_error);
        if expect_hint {
            assert_eq!(effects.load(Ordering::SeqCst), 1);
            assert_eq!(conversation.tool_results.len(), 2);
            assert!(!conversation.tool_results[1].is_error);
            assert_eq!(
                result.diagnostics[0].code.as_deref(),
                Some("tool_unavailable")
            );
            let hint = "Tool files__lookup is not available as a direct tool call: call it from a codemode script, as `await tools.files__lookup(args)`";
            assert_hint(&m.latest_messages.lock().unwrap(), hint);
            assert!(tool_message(&conversation.messages, "script").contains("namespace child ran"));
        } else {
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            assert_eq!(conversation.tool_results.len(), 1);
            assert_eq!(result.diagnostics[0].code.as_deref(), Some("tool_skipped"));
            assert_eq!(result.diagnostics[0].message, "tool unavailable");
        }
        assert!(driver.shutdown_with_pending().unwrap().failure().is_none());
    }
}
