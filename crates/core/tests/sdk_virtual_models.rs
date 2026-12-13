use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use pi_rs_core::{
    AgentSession, Error, Event, Extension, Message, Model, ModelCatalogBuilder, ModelEvent,
    ModelFailure, ModelRequest, ModelRoute, ModelRouteReason, ModelRouteRequest, ModelRouteTarget,
    ModelStream, Outcome, ResolvedModelIdentity, Result, RetrySettings, SessionBuilder, Tool,
    ToolCall, ToolContext, ToolSpec, Usage, VirtualModel, VirtualModelInfo, VirtualModelRouter,
};
use serde_json::{Value, json};

const VIRTUAL_PROVIDER: &str = "router";
const PHYSICAL_PROVIDER: &str = "faux";
const VIRTUAL_ID: &str = "auto";

#[derive(Clone, Copy)]
enum Response {
    Say(&'static str),
    Write { id: &'static str, succeeds: bool },
    Retry,
    Overflow,
}

struct Provider {
    id: &'static str,
    responses: Mutex<VecDeque<Response>>,
    seen: Arc<Mutex<Vec<String>>>,
    overflow_settlements: Mutex<Vec<uuid::Uuid>>,
    fail_first_overflow_settlement: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl Model for Provider {
    async fn record_usage_with_metadata(
        &self,
        id: uuid::Uuid,
        _: &pi_rs_core::UsageReport,
        metadata: &pi_rs_core::ModelMetadata,
    ) -> Result<()> {
        if metadata.finish_reason.as_deref() == Some("pi-rs:context-overflow") {
            self.overflow_settlements.lock().unwrap().push(id);
            if self
                .fail_first_overflow_settlement
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                return Err(Error::Session("temporary settlement failure".into()));
            }
        }
        Ok(())
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        assert_eq!(request.model, self.id);
        self.seen.lock().unwrap().push(request.model);
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected {} request", self.id));
        let (text, calls) = match response {
            Response::Retry => return Err(Error::RetryableModel("overloaded".into())),
            Response::Overflow => return Err(Error::Model("prompt is too long".into())),
            Response::Say(text) => (text, vec![]),
            Response::Write { id, succeeds } => (
                "",
                vec![ToolCall {
                    id: id.into(),
                    name: "write".into(),
                    arguments: json!({"succeeds": succeeds}).to_string(),
                }],
            ),
        };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(text.into())),
            Ok(ModelEvent::Complete {
                calls,
                usage: Some(Usage {
                    input_tokens: 30,
                    output_tokens: 5,
                }),
            }),
        ])))
    }
}

#[derive(Debug, PartialEq)]
struct SeenRoute {
    reason: ModelRouteReason,
    thinking: String,
    state: Option<Value>,
    previous: Option<String>,
    failed: Option<(String, Option<ModelFailure>, Option<String>)>,
}

#[derive(Default)]
struct Router {
    seen: Mutex<Vec<SeenRoute>>,
}

#[async_trait::async_trait]
impl VirtualModelRouter for Router {
    async fn route(&self, request: ModelRouteRequest<'_>) -> Result<ModelRoute> {
        assert_eq!(request.selected.id, VIRTUAL_ID);
        assert!(!request.cancellation.is_cancelled());
        let saw_user = |text: &str| {
            request.messages.iter().any(|message| {
                matches!(message,
                Message::User { content } if content == text)
            })
        };
        let last_user = request.messages.iter().rposition(|message| {
            matches!(
                message,
                Message::User { .. } | Message::UserWithImages { .. }
            )
        });
        let edited = request.messages[last_user.map_or(0, |i| i + 1)..]
            .iter()
            .any(|message| {
                matches!(
                    message,
                    Message::Tool {
                        is_error: false,
                        ..
                    }
                )
            });
        let seen = SeenRoute {
            reason: request.reason,
            thinking: request.thinking_level.into(),
            state: request.state.clone(),
            previous: request.previous.map(|target| target.model.model),
            failed: request
                .failed
                .map(|f| (f.target.model.model, f.failure, f.error)),
        };
        self.seen.lock().unwrap().push(seen);
        let (provider, model, state) = if request.reason == ModelRouteReason::Direct {
            (PHYSICAL_PROVIDER, "summary", Some(json!("ignored")))
        } else if saw_user("unauthorized") {
            return Ok(ModelRoute {
                target: ModelRouteTarget {
                    model: ResolvedModelIdentity {
                        provider: VIRTUAL_PROVIDER.into(),
                        model: VIRTUAL_ID.into(),
                    },
                    thinking_level: Some("high".into()),
                },
                state: Some(json!("discarded")),
            });
        } else if saw_user("router error") {
            return Err(Error::Model("router unavailable".into()));
        } else if edited || request.state == Some(json!("implementation")) || saw_user("switch") {
            (PHYSICAL_PROVIDER, "fast", Some(json!("implementation")))
        } else {
            (PHYSICAL_PROVIDER, "plan", Some(json!("planning")))
        };
        Ok(ModelRoute {
            target: ModelRouteTarget {
                model: ResolvedModelIdentity {
                    provider: provider.into(),
                    model: model.into(),
                },
                thinking_level: Some(request.thinking_level.into()),
            },
            state,
        })
    }
}

struct RouterExtension(Arc<Router>);
impl Extension for RouterExtension {
    fn id(&self) -> &str {
        "router"
    }

    fn virtual_models(&self) -> Vec<VirtualModel> {
        vec![VirtualModel {
            info: VirtualModelInfo {
                provider: VIRTUAL_PROVIDER.into(),
                id: VIRTUAL_ID.into(),
                name: "Auto".into(),
                thinking_levels: vec!["high".into(), "low".into()],
                context_window: Some(1024),
            },
            router: self.0.clone(),
        }]
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(Write)]
    }
}

struct Write;

#[async_trait::async_trait]
impl Tool for Write {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write".into(),
            description: "Report a simulated file edit".into(),
            parameters: json!({"type": "object", "required": ["succeeds"],
                "properties": {"succeeds": {"type": "boolean"}}}),
        }
    }

    async fn invoke(&self, arguments: Value, _: ToolContext) -> Outcome {
        if arguments["succeeds"] == true {
            Outcome::Succeeded("file edited".into())
        } else {
            Outcome::Failed("simulated failure".into())
        }
    }
}

struct Harness {
    router: Arc<Router>,
    seen: Arc<Mutex<Vec<String>>>,
    bindings: Arc<Mutex<Vec<(String, String)>>>,
    plan: Arc<Provider>,
    fast: Arc<Provider>,
    summary: Arc<Provider>,
}

impl Harness {
    fn new() -> Self {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let provider = |id| {
            Arc::new(Provider {
                id,
                responses: Mutex::default(),
                seen: seen.clone(),
                overflow_settlements: Mutex::default(),
                fail_first_overflow_settlement: Default::default(),
            })
        };
        Self {
            router: Arc::default(),
            plan: provider("plan"),
            fast: provider("fast"),
            summary: provider("summary"),
            bindings: Arc::default(),
            seen,
        }
    }

    fn builder(&self) -> SessionBuilder {
        self.builder_with_fast_window(24_000)
    }

    fn builder_with_fast_window(&self, window: u32) -> SessionBuilder {
        let mut catalog = ModelCatalogBuilder::new();
        for (client, window) in [
            (&self.plan, 50_000),
            (&self.fast, window),
            (&self.summary, 50_000),
        ] {
            catalog
                .register_with_info(
                    PHYSICAL_PROVIDER,
                    client.id,
                    client.clone(),
                    pi_rs_core::CatalogModelInfo {
                        context_window: Some(window),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let catalog = catalog.build();
        let bound_catalog = catalog.clone();
        let bindings = self.bindings.clone();
        catalog
            .session_builder(PHYSICAL_PROVIDER, "plan")
            .unwrap()
            .virtual_model_thinking_resolver(move |provider, model, level| {
                assert_eq!(provider, PHYSICAL_PROVIDER);
                bindings
                    .lock()
                    .unwrap()
                    .push((model.to_owned(), level.to_owned()));
                Ok(bound_catalog.get(provider, model))
            })
            .extension(Arc::new(RouterExtension(self.router.clone())))
            .unwrap()
    }

    async fn select(session: &mut AgentSession) {
        let info = session.virtual_models().next().unwrap();
        assert_eq!(info.name, "Auto");
        assert_eq!(info.thinking_levels, ["high", "low"]);
        assert!(
            session
                .select_virtual_model(VIRTUAL_PROVIDER, VIRTUAL_ID, Some("off"))
                .await
                .is_err()
        );
        session
            .select_virtual_model(VIRTUAL_PROVIDER, VIRTUAL_ID, Some("high"))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn routes_retry_and_successful_edit_within_turn_and_restores_branch_state() {
    let h = Harness::new();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("route.jsonl");
    let mut session = h.builder().open(&file).unwrap();
    Harness::select(&mut session).await;
    session
        .controls()
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 2,
            base_delay_ms: 1,
            max_agent_delay_ms: 1,
        })
        .unwrap();
    h.plan.responses.lock().unwrap().extend([
        Response::Say("plan"),
        Response::Retry,
        Response::Write {
            id: "failed",
            succeeds: false,
        },
        Response::Write {
            id: "completed",
            succeeds: true,
        },
    ]);
    h.fast
        .responses
        .lock()
        .unwrap()
        .extend([Response::Say("done"), Response::Say("reopened")]);
    assert_eq!(session.prompt("plan first").await.unwrap(), "plan");
    assert_eq!(
        session
            .context_usage()
            .await
            .unwrap()
            .unwrap()
            .context_window,
        50_000
    );
    let before_edit = session.journal().unwrap().head();
    assert_eq!(session.prompt("make the edit").await.unwrap(), "done");
    assert_eq!(session.model_name(), VIRTUAL_ID);
    assert_eq!(session.model_provider().unwrap(), Some(VIRTUAL_PROVIDER));
    assert_eq!(session.thinking_level().unwrap(), "high");
    assert_eq!(
        session
            .context_usage()
            .await
            .unwrap()
            .unwrap()
            .context_window,
        24_000
    );
    assert_eq!(
        *h.seen.lock().unwrap(),
        ["plan", "plan", "plan", "plan", "fast"]
    );
    {
        let routes = h.router.seen.lock().unwrap();
        assert_eq!(
            routes.iter().map(|r| r.reason).collect::<Vec<_>>(),
            [
                ModelRouteReason::User,
                ModelRouteReason::User,
                ModelRouteReason::Retry,
                ModelRouteReason::Continuation,
                ModelRouteReason::Continuation,
            ]
        );
        assert_eq!(routes[0].state, None);
        assert_eq!(routes[2].state, Some(json!("planning")));
        assert_eq!(
            routes[2].failed,
            Some((
                "plan".into(),
                Some(ModelFailure::Retryable),
                Some("overloaded".into())
            ))
        );
        assert_eq!(routes[4].previous.as_deref(), Some("plan"));
        assert!(routes.iter().all(|r| r.thinking == "high"));
    }
    let completions: Vec<_> = session
        .journal()
        .unwrap()
        .branch()
        .iter()
        .filter_map(|record| match &record.event {
            Event::ModelFinished {
                metadata,
                failure: None,
                ..
            } => metadata.resolved_model.as_ref().map(|id| id.model.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(completions, ["plan", "plan", "plan", "fast"]);
    let after_edit = session.journal().unwrap().head();
    let mut fork = session.fork_at(before_edit).unwrap();
    h.plan
        .responses
        .lock()
        .unwrap()
        .extend([Response::Say("fork"), Response::Say("checkout")]);
    assert_eq!(fork.prompt("check fork").await.unwrap(), "fork");
    fork.close().await.unwrap();
    session.checkout(before_edit).unwrap();
    assert_eq!(
        session.prompt("check old branch").await.unwrap(),
        "checkout"
    );
    session.checkout(after_edit).unwrap();

    h.summary
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("summary"));
    session.summarize(1).await.unwrap();
    {
        let routes = h.router.seen.lock().unwrap();
        assert_eq!(routes.last().unwrap().reason, ModelRouteReason::Direct);
        assert_eq!(routes.last().unwrap().state, None);
    }
    session.close().await.unwrap();
    let mut reopened = h.builder().open(&file).unwrap();
    assert_eq!(reopened.model_name(), VIRTUAL_ID);
    assert_eq!(
        reopened.prompt("check reopened branch").await.unwrap(),
        "reopened"
    );
    assert_eq!(
        h.router.seen.lock().unwrap().last().unwrap().state,
        Some(json!("implementation"))
    );
    assert!(
        h.bindings
            .lock()
            .unwrap()
            .iter()
            .all(|(_, level)| level == "high")
    );
}

#[tokio::test]
async fn failed_or_untrusted_routes_dispatch_nothing_and_keep_last_physical_limits() {
    let h = Harness::new();
    let mut session = h.builder().in_memory().unwrap();
    Harness::select(&mut session).await;
    h.plan
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("first"));
    session.prompt("first").await.unwrap();
    let anchor = session.journal().unwrap().head();
    let error = session.prompt("unauthorized").await.unwrap_err();
    assert!(error.to_string().contains("host catalog client"));
    assert_eq!(*h.seen.lock().unwrap(), ["plan"]);
    assert_eq!(h.bindings.lock().unwrap().len(), 1);
    assert_eq!(session.model_name(), VIRTUAL_ID);
    assert_eq!(
        session
            .context_usage()
            .await
            .unwrap()
            .unwrap()
            .context_window,
        50_000
    );
    session.checkout(anchor).unwrap();
    let error = session.prompt("router error").await.unwrap_err();
    assert!(error.to_string().contains("router unavailable"));
    assert_eq!(*h.seen.lock().unwrap(), ["plan"]);
}

#[test]
fn a_virtual_identity_cannot_replace_a_host_model() {
    let h = Harness::new();
    let mut catalog = ModelCatalogBuilder::new();
    catalog
        .register(VIRTUAL_PROVIDER, VIRTUAL_ID, h.plan.clone())
        .unwrap();
    let result = catalog
        .build()
        .session_builder(VIRTUAL_PROVIDER, VIRTUAL_ID)
        .unwrap()
        .extension(Arc::new(RouterExtension(h.router.clone())))
        .unwrap()
        .in_memory();
    assert!(
        matches!(result, Err(Error::Config(message)) if message.contains("duplicate model router/auto"))
    );
}

#[tokio::test]
async fn compacts_against_the_new_physical_window_and_keeps_the_prepared_route() {
    let h = Harness::new();
    let limits = pi_rs_core::Limits {
        output_tokens_per_request: 64,
        ..Default::default()
    };
    let mut session = h
        .builder_with_fast_window(512)
        .limits(limits)
        .in_memory()
        .unwrap();
    Harness::select(&mut session).await;
    session
        .controls()
        .set_compaction_tokens(pi_rs_core::CompactionTokens {
            keep_recent_tokens: Some(1),
            reserve_tokens: Some(128),
        })
        .unwrap();
    h.plan
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("first"));
    h.summary
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("previous context"));
    h.fast
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("done"));
    session.prompt("old context ".repeat(1000)).await.unwrap();
    assert_eq!(session.prompt("switch").await.unwrap(), "done");
    assert_eq!(*h.seen.lock().unwrap(), ["plan", "summary", "fast"]);
    let seen = h.router.seen.lock().unwrap();
    assert_eq!(
        seen.iter().map(|route| route.reason).collect::<Vec<_>>(),
        [
            ModelRouteReason::User,
            ModelRouteReason::User,
            ModelRouteReason::Direct,
        ]
    );
    assert_eq!(seen[2].state, None);
}

#[tokio::test]
async fn retries_a_provider_overflow_after_direct_compaction() {
    let h = Harness::new();
    let mut session = h.builder().in_memory().unwrap();
    Harness::select(&mut session).await;
    session
        .controls()
        .set_compaction_tokens(pi_rs_core::CompactionTokens {
            keep_recent_tokens: Some(1),
            reserve_tokens: None,
        })
        .unwrap();
    h.plan.responses.lock().unwrap().extend([
        Response::Say("first"),
        Response::Overflow,
        Response::Say("recovered"),
    ]);
    h.summary
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("previous context"));
    session.prompt("old context ".repeat(100)).await.unwrap();
    assert_eq!(session.prompt("continue").await.unwrap(), "recovered");
    assert_eq!(*h.seen.lock().unwrap(), ["plan", "plan", "summary", "plan"]);
    let seen = h.router.seen.lock().unwrap();
    assert_eq!(
        seen.iter().map(|route| route.reason).collect::<Vec<_>>(),
        [
            ModelRouteReason::User,
            ModelRouteReason::User,
            ModelRouteReason::Direct,
            ModelRouteReason::Retry,
        ]
    );
    assert_eq!(seen[3].previous.as_deref(), Some("plan"));
    assert_eq!(seen[3].failed.as_ref().unwrap().0, "plan");
    assert_eq!(seen[3].state, Some(json!("planning")));
}

#[tokio::test]
async fn reopen_settles_the_recorded_physical_attempt_before_extension_reconciliation() {
    let h = Harness::new();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("recovery.jsonl");
    let mut session = h.builder().open(&file).unwrap();
    Harness::select(&mut session).await;
    h.plan
        .fail_first_overflow_settlement
        .store(true, std::sync::atomic::Ordering::Relaxed);
    h.plan
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Overflow);
    let error = session.prompt("recover this").await.unwrap_err();
    assert!(error.to_string().contains("temporary settlement failure"));
    session.close().await.unwrap();

    let mut reopened = h.builder().open(&file).unwrap();
    let error = reopened.resume().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("requires reconciliation after extensions changed")
    );
    let settled = h.plan.overflow_settlements.lock().unwrap();
    assert_eq!(settled.len(), 2);
    assert_eq!(settled[0], settled[1]);
    assert_eq!(*h.seen.lock().unwrap(), ["plan"]);
}

#[tokio::test]
async fn an_older_registry_snapshot_cannot_override_the_virtual_binding() {
    let h = Harness::new();
    let registry = pi_rs_core::Registry::default();
    let old_snapshot = registry.clone();
    let mut session = h
        .builder()
        .registry(registry)
        .extension(Arc::new(RouterExtension(h.router.clone())))
        .unwrap()
        .in_memory()
        .unwrap();
    Harness::select(&mut session).await;
    let session_id = session.journal().unwrap().session_id();
    old_snapshot
        .register_session_provider_model(session_id, VIRTUAL_PROVIDER, VIRTUAL_ID, h.fast.clone())
        .unwrap();
    h.plan
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("routed"));
    assert_eq!(
        session.prompt("use the virtual model").await.unwrap(),
        "routed"
    );
    assert_eq!(*h.seen.lock().unwrap(), ["plan"]);
}

struct ReplaceToolRegistry;

#[async_trait::async_trait]
impl pi_rs_core::RegistryRefresher for ReplaceToolRegistry {
    async fn refresh(
        &self,
        _: &pi_rs_core::Registry,
    ) -> Result<Option<pi_rs_core::RegistryUpdate>> {
        Ok(Some(pi_rs_core::RegistryUpdate {
            registry: pi_rs_core::Registry::default(),
            system_prompt: None,
        }))
    }
}

#[tokio::test]
async fn refreshing_tools_keeps_the_registered_virtual_route() {
    let h = Harness::new();
    let mut registry = pi_rs_core::Registry::default();
    registry.set_refresher(Arc::new(ReplaceToolRegistry));
    let mut session = h
        .builder()
        .registry(registry)
        .extension(Arc::new(RouterExtension(h.router.clone())))
        .unwrap()
        .in_memory()
        .unwrap();
    Harness::select(&mut session).await;
    h.plan
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("routed"));
    assert_eq!(
        session
            .prompt("refresh tools before routing")
            .await
            .unwrap(),
        "routed"
    );
    assert_eq!(*h.seen.lock().unwrap(), ["plan"]);
}
