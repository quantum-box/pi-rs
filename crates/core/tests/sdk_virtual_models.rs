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
    SayWithInputUsage(&'static str, u64),
    Write { id: &'static str, succeeds: bool },
    Retry,
    RetryWithPartial,
    Overflow,
    Length(u64),
    SummaryUntilAborted,
}

struct Provider {
    id: &'static str,
    responses: Mutex<VecDeque<Response>>,
    seen: Arc<Mutex<Vec<String>>>,
    overflow_settlements: Mutex<Vec<uuid::Uuid>>,
    summary_settlements: Mutex<Vec<uuid::Uuid>>,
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
        if self.id == "summary" {
            let resolved = metadata
                .resolved_model
                .as_ref()
                .expect("routed summary identity");
            assert_eq!(resolved.provider, PHYSICAL_PROVIDER);
            assert_eq!(resolved.model, "summary");
            self.summary_settlements.lock().unwrap().push(id);
        }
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
        let (text, calls, input_tokens) = match response {
            Response::Retry => return Err(Error::RetryableModel("overloaded".into())),
            Response::RetryWithPartial => {
                return Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("partial".into())),
                    Err(Error::RetryableModel("overloaded".into())),
                ])));
            }
            Response::Overflow => return Err(Error::Model("prompt is too long".into())),
            Response::SummaryUntilAborted => {
                use futures_util::StreamExt as _;

                return Ok(Box::pin(
                    futures_util::stream::once(async {
                        Ok(ModelEvent::Text("summary started".into()))
                    })
                    .chain(futures_util::stream::pending()),
                ));
            }
            Response::Length(output_tokens) => {
                assert_eq!(request.max_output_tokens, 16);
                return Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("length-limited".into())),
                    Ok(ModelEvent::Metadata(pi_rs_core::ModelMetadata {
                        finish_reason: Some("length".into()),
                        ..Default::default()
                    })),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: Some(Usage {
                            input_tokens: 30,
                            output_tokens,
                        }),
                    }),
                ])));
            }
            Response::Say(text) => (text, vec![], 30),
            Response::SayWithInputUsage(text, input_tokens) => (text, vec![], input_tokens),
            Response::Write { id, succeeds } => (
                "",
                vec![ToolCall {
                    id: id.into(),
                    name: "write".into(),
                    arguments: json!({"succeeds": succeeds}).to_string(),
                }],
                30,
            ),
        };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(text.into())),
            Ok(ModelEvent::Complete {
                calls,
                usage: Some(Usage {
                    input_tokens,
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
    compaction_hooks: Mutex<Vec<String>>,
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
        let failed_plan = matches!(&seen.failed,
            Some((model, Some(ModelFailure::Retryable), _)) if model == "plan");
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
        } else if edited
            || request.state == Some(json!("implementation"))
            || saw_user("switch")
            || (saw_user("fallback after failure")
                && request.reason == ModelRouteReason::Retry
                && failed_plan)
        {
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

    fn before_compaction(
        &self,
        compaction: &mut pi_rs_core::Compaction,
        _: Option<&pi_rs_core::ExtensionState>,
    ) -> pi_rs_core::ExtensionResult<pi_rs_core::Decision> {
        self.0
            .compaction_hooks
            .lock()
            .unwrap()
            .push(compaction.summary.clone());
        Ok(pi_rs_core::Decision::Allow)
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
                summary_settlements: Mutex::default(),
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
        self.builder_with_fast_limits(window, None)
    }

    fn builder_with_fast_limits(&self, window: u32, max_output: Option<u32>) -> SessionBuilder {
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
                        max_output_tokens: if client.id == "fast" {
                            max_output
                        } else {
                            None
                        },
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
async fn length_recovery_uses_the_routed_output_ceiling() {
    for output in [16, 5] {
        let h = Harness::new();
        let mut session = h
            .builder_with_fast_limits(24_000, Some(16))
            .limits(pi_rs_core::Limits {
                output_tokens_per_request: 64,
                ..Default::default()
            })
            .in_memory()
            .unwrap();
        Harness::select(&mut session).await;
        session
            .controls()
            .set_compaction_tokens(pi_rs_core::CompactionTokens {
                keep_recent_tokens: Some(1),
                reserve_tokens: None,
            })
            .unwrap();
        h.plan
            .responses
            .lock()
            .unwrap()
            .push_back(Response::Say("first"));
        h.fast
            .responses
            .lock()
            .unwrap()
            .extend([Response::Length(output), Response::Say("recovered")]);
        h.summary
            .responses
            .lock()
            .unwrap()
            .push_back(Response::Say("previous context"));
        session.prompt("old context ".repeat(100)).await.unwrap();
        let answer = session.prompt("switch").await.unwrap();
        let seen = h.seen.lock().unwrap();
        if output == 16 {
            assert_eq!(answer, "length-limited");
            assert_eq!(seen.as_slice(), ["plan", "fast"]);
        } else {
            assert_eq!(answer, "recovered");
            assert_eq!(seen.as_slice(), ["plan", "fast", "summary", "fast"]);
        }
    }
}

#[tokio::test]
async fn reopen_routes_a_scheduled_retry_to_the_fallback() {
    for (response, legacy_marker) in [(Response::Retry, false), (Response::RetryWithPartial, true)]
    {
        let h = Harness::new();
        let dir = tempfile::tempdir().unwrap();
        let limits = pi_rs_core::Limits {
            output_tokens_per_request: 64,
            output_tokens_per_run: 64,
            ..Default::default()
        };
        let mut session = h.builder().limits(limits.clone()).in_memory().unwrap();
        Harness::select(&mut session).await;
        let controls = session.controls();
        controls
            .set_retry_settings(RetrySettings {
                enabled: true,
                max_retries: 1,
                base_delay_ms: 60_000,
                max_agent_delay_ms: 60_000,
            })
            .unwrap();
        h.plan.responses.lock().unwrap().push_back(response);
        assert!(matches!(
            session
                .prompt_with_observer("fallback after failure", &mut |event| {
                    if matches!(
                        event,
                        pi_rs_core::Notification::Retry(pi_rs_core::RetryEvent::Start { .. })
                    ) {
                        controls.abort_retry().unwrap();
                    }
                })
                .await,
            Err(Error::Cancelled)
        ));

        // Reopen the exact journal prefix that a process exit during backoff
        // leaves behind, before cancellation was recorded.
        let records = session.journal().unwrap().records().to_vec();
        let marker = records
            .iter()
            .position(|record| {
                matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:retry-scheduled")
            })
            .unwrap();
        let run_id = records[marker].run_id;
        let mut interrupted = records[..=marker].to_vec();
        if legacy_marker && let Event::SourceEntry { entry, .. } = &mut interrupted[marker].event {
            entry.as_object_mut().unwrap().remove("attempt").unwrap();
        }
        let path = dir.path().join("interrupted.jsonl");
        pi_rs_core::Session::from_records(interrupted)
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        h.fast
            .responses
            .lock()
            .unwrap()
            .push_back(Response::Say("fallback"));
        let mut reopened = h.builder().limits(limits.clone()).open(&path).unwrap();
        assert_eq!(reopened.resume().await.unwrap(), "fallback");
        assert!(reopened.journal().unwrap().records().iter().any(|record| {
            record.run_id == run_id
                && matches!(&record.event, Event::ModelRequested {
                    model, max_output_tokens: 64, ..
                } if model == "fast")
        }));
        assert!(reopened.journal().unwrap().records().iter().any(|record| {
            record.run_id == run_id
                && matches!(
                    record.event,
                    Event::Run {
                        state: pi_rs_core::RunState::Completed,
                        ..
                    }
                )
        }));
        assert_eq!(*h.seen.lock().unwrap(), ["plan", "fast"]);
        {
            let routes = h.router.seen.lock().unwrap();
            assert_eq!(routes[1].reason, ModelRouteReason::Retry);
            assert_eq!(
                routes[1].failed,
                Some(("plan".into(), Some(ModelFailure::Retryable), None))
            );
        }

        // The same marker on a branch checked out from the cancelled history
        // cannot carry retry routing into a fresh run.
        let path = dir.path().join("cancelled.jsonl");
        let marker_id = records[marker].id;
        let mut cancelled = pi_rs_core::Session::from_records(records).unwrap();
        cancelled.checkout(marker_id).unwrap();
        cancelled.export_jsonl(&path).unwrap();
        h.plan
            .responses
            .lock()
            .unwrap()
            .push_back(Response::Say("fresh"));
        let mut reopened = h.builder().limits(limits).open(&path).unwrap();
        assert_eq!(reopened.resume().await.unwrap(), "fresh");
        let routes = h.router.seen.lock().unwrap();
        assert_eq!(routes[2].reason, ModelRouteReason::User);
        assert_eq!(routes[2].failed, None);
    }
}

#[tokio::test]
async fn reopen_restores_output_budget_only_for_validated_scheduled_attempts() {
    let h = Harness::new();
    let dir = tempfile::tempdir().unwrap();
    let limits = pi_rs_core::Limits {
        model_requests: 3,
        output_tokens_per_request: 64,
        output_tokens_per_run: 64,
        ..Default::default()
    };
    let mut session = h.builder().limits(limits.clone()).in_memory().unwrap();
    Harness::select(&mut session).await;
    let controls = session.controls();
    controls
        .set_retry_settings(RetrySettings {
            enabled: true,
            max_retries: 2,
            base_delay_ms: 1,
            max_agent_delay_ms: 60_000,
        })
        .unwrap();
    h.plan.responses.lock().unwrap().push_back(Response::Retry);
    h.fast
        .responses
        .lock()
        .unwrap()
        .extend([Response::Retry, Response::Say("fallback")]);
    assert!(matches!(
        session
            .prompt_with_observer("fallback after failure", &mut |event| {
                if matches!(
                    event,
                    pi_rs_core::Notification::Retry(pi_rs_core::RetryEvent::Start {
                        attempt: 2,
                        ..
                    })
                ) {
                    controls.abort_retry().unwrap();
                }
            })
            .await,
        Err(Error::Cancelled)
    ));
    let records = session.journal().unwrap().records().to_vec();
    let markers: Vec<_> = records
        .iter()
        .enumerate()
        .filter_map(|(index, record)| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:retry-scheduled")
            .then_some(index)
        })
        .collect();
    let &[first, last] = markers.as_slice() else {
        panic!("expected two scheduled retries");
    };
    let interrupted = records[..=last].to_vec();

    // Keep the final retry resumable, but make the earlier failure's
    // reservation invalid so its unconfirmed usage still spends the allowance.
    let mut unverified = interrupted.clone();
    let Event::SourceEntry { entry, .. } = &mut unverified[first].event else {
        unreachable!();
    };
    entry["requestId"] = json!(uuid::Uuid::nil());
    let path = dir.path().join("unverified.jsonl");
    pi_rs_core::Session::from_records(unverified)
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let mut reopened = h.builder().limits(limits.clone()).open(&path).unwrap();
    assert!(matches!(reopened.resume().await, Err(Error::Budget)));
    assert_eq!(h.router.seen.lock().unwrap().len(), 2);

    let path = dir.path().join("interrupted.jsonl");
    pi_rs_core::Session::from_records(interrupted)
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let mut reopened = h.builder().limits(limits).open(&path).unwrap();
    assert_eq!(reopened.resume().await.unwrap(), "fallback");
    assert_eq!(*h.seen.lock().unwrap(), ["plan", "fast", "fast"]);
}

#[tokio::test(start_paused = true)]
async fn reopen_keeps_retry_output_budget_after_aborted_threshold_compaction() {
    for legacy_checkpoint in [false, true] {
        for steer in [false, true] {
            assert_reopened_retry_after_aborted_threshold_compaction(
                64,
                false,
                32,
                legacy_checkpoint,
                steer,
            )
            .await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn reopen_keeps_retry_attempt_after_aborted_threshold_compaction() {
    for steer in [false, true] {
        assert_reopened_retry_after_aborted_threshold_compaction(192, true, 64, false, steer).await;
    }
}

async fn assert_reopened_retry_after_aborted_threshold_compaction(
    output_tokens_per_run: u32,
    fail_after_reopen: bool,
    expected_allowance: u32,
    legacy_checkpoint: bool,
    steer: bool,
) {
    use pi_rs_core::{
        CompactionTokens, ImageContent, Limits, Notification, RetryEvent, SessionEvent, UsageReport,
    };

    let h = Harness::new();
    let dir = tempfile::tempdir().unwrap();
    let limits = Limits {
        model_requests: 4,
        output_tokens_per_request: 64,
        output_tokens_per_run,
        compaction_tokens: Some(CompactionTokens {
            keep_recent_tokens: Some(1),
            reserve_tokens: Some(2_000),
        }),
        ..Default::default()
    };
    let retry_settings = RetrySettings {
        enabled: true,
        max_retries: 1,
        base_delay_ms: 1,
        max_agent_delay_ms: 60_000,
    };
    let mut session = h
        .builder_with_fast_window(2_000)
        .limits(limits.clone())
        .in_memory()
        .unwrap();
    Harness::select(&mut session).await;
    let controls = session.controls();
    controls.set_retry_settings(retry_settings).unwrap();
    h.plan
        .responses
        .lock()
        .unwrap()
        .extend([Response::Say("first"), Response::Retry]);
    h.summary
        .responses
        .lock()
        .unwrap()
        .push_back(Response::SummaryUntilAborted);
    h.fast
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("uninterrupted"));
    session.prompt("old context ".repeat(100)).await.unwrap();
    let retry_started = tokio::sync::Notify::new();
    let mut observe = |event: Notification<'_>| match event {
        Notification::Retry(RetryEvent::Start { attempt: 1, .. }) => retry_started.notify_one(),
        Notification::Text("summary started") => controls.abort_compaction(),
        _ => {}
    };
    let (result, steering_id) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            session.prompt_with_observer("fallback after failure", &mut observe),
            async {
                retry_started.notified().await;
                assert!(controls.is_retrying().unwrap());
                if !steer {
                    return None;
                }
                Some(controls
                    .steer_with_images(
                        "steering",
                        vec![ImageContent {
                            mime_type: "image/png".into(),
                            data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jV1sAAAAASUVORK5CYII=".into(),
                        }],
                    )
                    .await
                    .unwrap())
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap(), "uninterrupted");

    // Reopen immediately after the optional skip was committed, before
    // the fallback response was dispatched.
    let records = session.journal().unwrap().records().to_vec();
    let cutoff = records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:threshold-compaction-aborted-v1")
        })
        .unwrap();
    let run_id = records[cutoff].run_id.unwrap();
    let retry = records
        .iter()
        .position(|record| {
            matches!(&record.event, Event::SourceEntry { format, .. }
                if format == "pi-rs:retry-scheduled")
        })
        .unwrap();
    if let Some(steering_id) = steering_id {
        assert!(records[retry + 1..cutoff].iter().any(|record| {
            record.run_id == Some(run_id)
                && matches!(record.event, Event::UserWithImages { input_id: Some(id), .. }
                    if id == steering_id)
        }));
    }
    let summary_id = h.summary.summary_settlements.lock().unwrap()[0];
    assert!(records[..cutoff].iter().any(|record| {
        record.run_id == Some(run_id)
            && matches!(record.event, Event::ModelFinished {
                request_id, usage: UsageReport::Unconfirmed,
                failure: Some(ModelFailure::Cancelled), ..
            } if request_id == summary_id)
    }));
    let mut interrupted = records[..=cutoff].to_vec();
    let Event::SourceEntry { entry, .. } = &mut interrupted[cutoff].event else {
        unreachable!();
    };
    assert_eq!(entry["summaryRequestIds"], json!([summary_id]));
    if legacy_checkpoint {
        entry.as_object_mut().unwrap().remove("summaryRequestIds");
    }
    let path = dir.path().join("interrupted.jsonl");
    pi_rs_core::Session::from_records(interrupted)
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let mut reopened = h
        .builder_with_fast_window(2_000)
        .limits(limits)
        .open(&path)
        .unwrap();
    reopened
        .controls()
        .set_retry_settings(retry_settings)
        .unwrap();
    h.plan
        .responses
        .lock()
        .unwrap()
        .push_back(Response::Say("unexpected fresh run"));
    if fail_after_reopen {
        // The request and output caps would permit another retry. Only
        // restoring attempt 1 prevents it when the fallback fails.
        h.fast
            .responses
            .lock()
            .unwrap()
            .extend([Response::Retry, Response::Say("unexpected retry")]);
    } else {
        h.fast
            .responses
            .lock()
            .unwrap()
            .push_back(Response::Say("resumed"));
    }
    let mut events = reopened.subscribe();
    let result = reopened.resume().await;
    let attempts: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
        .filter_map(|event| match event {
            SessionEvent::Retry(RetryEvent::Start { attempt, .. }) => Some(attempt),
            _ => None,
        })
        .collect();
    if fail_after_reopen {
        assert!(matches!(result, Err(Error::RetryableModel(message)) if message == "overloaded"));
    } else {
        assert_eq!(result.unwrap(), "resumed");
    }
    assert_eq!(attempts, [1]);

    // The retry releases the plan failure's allowance. The cancelled
    // summary keeps its own charge and is already settled.
    let journal = reopened.journal().unwrap();
    let requests: Vec<_> = journal.records()[cutoff + 1..]
        .iter()
        .filter_map(|record| match &record.event {
            Event::ModelRequested {
                model,
                max_output_tokens,
                ..
            } => Some((record.run_id, model.as_str(), *max_output_tokens)),
            _ => None,
        })
        .collect();
    assert_eq!(requests, [(Some(run_id), "fast", expected_allowance)]);
    assert_eq!(*h.summary.summary_settlements.lock().unwrap(), [summary_id]);
    assert_eq!(
        *h.seen.lock().unwrap(),
        ["plan", "plan", "summary", "fast", "fast"]
    );
    assert!(!journal.records().iter().any(|record| {
        record.run_id == Some(run_id) && matches!(record.event, Event::Compacted { .. })
    }));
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
async fn routed_overflow_summary_recovery_respects_the_compaction_hook_boundary() {
    for silent in [false, true] {
        let h = Harness::new();
        let dir = tempfile::tempdir().unwrap();
        let mut session = h.builder().in_memory().unwrap();
        Harness::select(&mut session).await;
        session
            .controls()
            .set_compaction_tokens(pi_rs_core::CompactionTokens {
                keep_recent_tokens: Some(1),
                reserve_tokens: None,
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
        if silent {
            h.plan
                .responses
                .lock()
                .unwrap()
                .push_back(Response::SayWithInputUsage("answer", 60_000));
        } else {
            h.plan
                .responses
                .lock()
                .unwrap()
                .extend([Response::Overflow, Response::Say("answer")]);
        }
        session.prompt("old context ".repeat(100)).await.unwrap();
        assert_eq!(session.prompt("continue").await.unwrap(), "answer");
        let records = session.journal().unwrap().records().to_vec();
        let (requested, summary_id) = records
            .iter()
            .find_map(|record| match &record.event {
                Event::ModelRequested {
                    model,
                    request_id: Some(id),
                    ..
                } if model == "summary" => Some((record, *id)),
                _ => None,
            })
            .unwrap();
        let finished = records
            .iter()
            .position(|record| {
                matches!(&record.event, Event::ModelFinished {
                    request_id, partial, failure: None, reply: None, ..
                } if *request_id == summary_id && partial == "previous context")
            })
            .expect("the physical summary body must be saved");
        let hooks = records
            .iter()
            .position(|record| {
                matches!(&record.event, Event::SourceEntry { format, .. }
                    if format == "pi-rs:overflow-compaction-hooks-started-v1")
            })
            .unwrap();
        assert!(finished < hooks);
        assert_eq!(
            *h.router.compaction_hooks.lock().unwrap(),
            ["previous context"]
        );
        assert!(
            matches!(session.fork_at(records[finished].id), Err(Error::Session(message))
                if message.contains("fork target omits the overflow compaction hooks marker"))
        );
        drop(session.fork_at(records.last().unwrap().id).unwrap());

        let mut branched = pi_rs_core::Session::from_records(records.clone()).unwrap();
        branched.checkout(records[finished].id).unwrap();
        branched
            .append_user_with_images("new turn".into(), Vec::new(), None)
            .unwrap();
        let mut fork = branched.fork_session(branched.head()).unwrap();
        assert!(matches!(
            fork.conversation_at(fork.head()).unwrap().last(),
            Some(Message::User { content }) if content == "new turn"
        ));
        let fork_finished = fork
            .records()
            .iter()
            .find(|record| {
                matches!(&record.event, Event::ModelFinished { request_id, .. }
                    if *request_id == summary_id)
            })
            .unwrap()
            .id;
        assert!(
            matches!(fork.fork_session(fork_finished), Err(Error::Session(message))
                if message.contains("fork target omits the overflow compaction hooks marker"))
        );

        // Checkout exposes the stored summary, but recovery must still see the
        // marker after reopening the exported fork.
        fork.checkout(fork_finished).unwrap();
        let fork_path = dir.path().join("fork-checkout.jsonl");
        fork.export_jsonl(&fork_path).unwrap();
        let mut checked_out = h.builder().open(&fork_path).unwrap();
        assert!(
            matches!(checked_out.resume().await, Err(Error::Session(message))
                if message.contains("requires reconciliation"))
        );
        assert_eq!(
            *h.router.compaction_hooks.lock().unwrap(),
            ["previous context"]
        );

        // Reopen the exact prefixes before and after the first callback could run.
        let reopen = |end, name| {
            let path = dir.path().join(name);
            pi_rs_core::Session::from_records(records[..=end].to_vec())
                .unwrap()
                .export_jsonl(&path)
                .unwrap();
            h.builder().open(&path).unwrap()
        };
        let previous_routes = h.router.seen.lock().unwrap().len();
        let mut blocked = reopen(hooks, "hooks-started.jsonl");
        assert!(
            matches!(blocked.resume().await, Err(Error::Session(message))
                if message.contains("requires reconciliation"))
        );
        assert_eq!(
            *h.summary.summary_settlements.lock().unwrap(),
            [summary_id, summary_id, summary_id],
        );

        let previous_calls = h.seen.lock().unwrap().len();
        if !silent {
            h.plan
                .responses
                .lock()
                .unwrap()
                .push_back(Response::Say("answer"));
        }
        assert_eq!(
            *h.router.compaction_hooks.lock().unwrap(),
            ["previous context"]
        );
        let mut reopened = reopen(finished, "summary-saved.jsonl");
        drop(reopened.fork_at(records[finished].id).unwrap());
        assert_eq!(reopened.resume().await.unwrap(), "answer");
        assert_eq!(
            *h.router.compaction_hooks.lock().unwrap(),
            ["previous context", "previous context"],
        );
        assert_eq!(
            *h.summary.summary_settlements.lock().unwrap(),
            [summary_id, summary_id, summary_id, summary_id],
        );
        let seen = h.seen.lock().unwrap();
        let expected: &[&str] = if silent { &[] } else { &["plan"] };
        assert_eq!(&seen[previous_calls..], expected);
        assert!(
            h.router.seen.lock().unwrap()[previous_routes..]
                .iter()
                .all(|route| route.reason != ModelRouteReason::Direct)
        );

        let journal = reopened.journal().unwrap();
        assert!(journal.records().iter().any(|record| {
            record.run_id == requested.run_id
                && matches!(&record.event, Event::Compacted { summary, usage: Some(_), .. }
                    if summary.starts_with("previous context"))
        }));
        assert!(journal.records().iter().any(|record| {
            record.run_id == requested.run_id
                && matches!(
                    record.event,
                    Event::Run {
                        state: pi_rs_core::RunState::Completed,
                        ..
                    }
                )
        }));
    }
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
