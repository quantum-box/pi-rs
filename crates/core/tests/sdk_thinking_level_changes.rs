use std::sync::{Arc, Mutex};

use pi_rs_core::{
    Error, Event, Extension, ExtensionState, LifecycleEvent, MemoryStore, Model,
    ModelCycleDirection, ModelCycleEntry, ModelRequest, ModelStream, Record, Registry, Session,
    SessionBuilder, SessionEvent, SessionStore, ThinkingLevelBinding, ThinkingLevelCapabilities,
    ThinkingLevelChanged, ToolHost,
};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

struct UnusedModel;

#[async_trait::async_trait]
impl Model for UnusedModel {
    async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        panic!("selecting a thinking level must not call the model");
    }
}

fn builder() -> SessionBuilder {
    SessionBuilder::new(Arc::new(UnusedModel), "first")
        .provider("fixture")
        .unwrap()
}

const CAPABILITIES: ThinkingLevelCapabilities<'static> = ThinkingLevelCapabilities {
    provider: "fixture",
    model: "first",
    levels: &["off", "high", "low"],
};

fn bind(provider: &str, model: &str, level: &str) -> pi_rs_core::Result<ThinkingLevelBinding> {
    Ok(ThinkingLevelBinding {
        provider: provider.into(),
        model: model.into(),
        level: level.into(),
        client: Arc::new(UnusedModel),
    })
}

#[tokio::test]
async fn emits_only_effective_changes_without_extensions() {
    let mut session = builder().in_memory().unwrap();
    let mut changes = session.subscribe_thinking_level_changes();
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));

    let changed = session
        .set_thinking_level(CAPABILITIES, "max", |provider, model, requested| {
            assert_eq!(requested, "max");
            bind(provider, model, "high")
        })
        .await
        .unwrap();
    assert_eq!(changed.as_deref(), Some("high"));
    assert_eq!(changes.try_recv().unwrap().level, "high");

    assert_eq!(
        session
            .set_thinking_level(CAPABILITIES, "max", |provider, model, _| {
                bind(provider, model, "high")
            })
            .await
            .unwrap(),
        None
    );
    assert!(
        session
            .set_thinking_level(CAPABILITIES, "low", |provider, model, _| {
                bind(provider, model, "unavailable")
            })
            .await
            .is_err()
    );
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(
        session.journal().unwrap().model_selection(),
        Some(("first".into(), Some("high".into())))
    );

    session
        .cycle_thinking_level(CAPABILITIES, bind)
        .await
        .unwrap();
    assert_eq!(changes.try_recv().unwrap().level, "low");

    let models = ["first", "second"].map(|model| ModelCycleEntry {
        provider: "fixture",
        model,
        thinking: Some("high"),
    });
    session
        .cycle_model(
            ModelCycleDirection::Forward,
            &models,
            &[],
            None,
            |_, _, level| Ok((Arc::new(UnusedModel), level.into())),
        )
        .await
        .unwrap();
    assert_eq!(session.model_name(), "second");
    assert_eq!(changes.try_recv().unwrap().level, "high");

    session
        .set_provider_model(Arc::new(UnusedModel), "fixture", "third")
        .unwrap();
    assert_eq!(changes.try_recv().unwrap().level, "off");
    session.set_model(Arc::new(UnusedModel), "fourth").unwrap();
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
}

struct RevokingStore {
    inner: MemoryStore,
    registry: Registry,
    session_id: Option<uuid::Uuid>,
}

impl SessionStore for RevokingStore {
    fn load(&mut self) -> pi_rs_core::Result<Vec<Record>> {
        self.inner.load()
    }

    fn supports_record_metadata(&self) -> bool {
        true
    }

    fn append(&mut self, record: &Record) -> pi_rs_core::Result<()> {
        self.append_with_metadata(record, None)
    }

    fn append_with_metadata(
        &mut self,
        record: &Record,
        metadata: Option<&serde_json::Value>,
    ) -> pi_rs_core::Result<()> {
        self.inner.append_with_metadata(record, metadata)?;
        match &record.event {
            Event::Created { session_id } => self.session_id = Some(*session_id),
            Event::ModelSelected { model, .. } if model == "revoked" => {
                self.registry
                    .remove_session_branch_models(self.session_id.unwrap());
            }
            _ => {}
        }
        Ok(())
    }
}

struct UsageHook(Mutex<Receiver<ThinkingLevelChanged>>);

#[async_trait::async_trait]
impl Extension for UsageHook {
    fn id(&self) -> &str {
        "recovery-usage-hook"
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_model_selection(&self) -> bool {
        true
    }

    async fn lifecycle_with_host(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> pi_rs_core::ExtensionResult<()> {
        if let LifecycleEvent::ThinkingLevelSelect {
            previous_level,
            level,
        } = event
        {
            assert_eq!(&self.0.lock().unwrap().try_recv().unwrap().level, level);
            assert!(host.supports_usage_records());
            let record = serde_json::from_value(serde_json::json!({
                "kind":"cache_warm", "provider":"fixture", "model":"restored",
                "note":format!("{previous_level} -> {level}"),
                "usage":{"input":1,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":1,
                         "cost":{"input":0.25,"output":0,"cacheRead":0,"cacheWrite":0,"total":0.25}}
            }))
            .unwrap();
            host.append_usage(record).await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn recovery_compares_with_the_level_before_revocation() {
    for recovery_level in ["low", "high"] {
        let registry = Registry::default();
        let journal = Session::with_store(RevokingStore {
            inner: MemoryStore::default(),
            registry: registry.clone(),
            session_id: None,
        })
        .unwrap();
        let mut session = builder().registry(registry).build(journal).unwrap();
        let mut changes = session.subscribe_thinking_level_changes();
        session
            .set_thinking_level(CAPABILITIES, "high", bind)
            .await
            .unwrap();
        assert_eq!(changes.try_recv().unwrap().level, "high");
        session
            .register_extension(Arc::new(UsageHook(Mutex::new(changes.resubscribe()))))
            .unwrap();

        let models = [
            ("first", "high"),
            ("revoked", "low"),
            ("restored", recovery_level),
            ("next", recovery_level),
        ]
        .map(|(model, level)| ModelCycleEntry {
            provider: "fixture",
            model,
            thinking: Some(level),
        });
        let bind_model = |_: &str, _: &str, level: &str| {
            Ok((Arc::new(UnusedModel) as Arc<dyn Model>, level.to_owned()))
        };

        let error = session
            .cycle_model(ModelCycleDirection::Forward, &models, &[], None, bind_model)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Config(message) if message == "model client was revoked during selection"
        ));
        assert_eq!(
            session.journal().unwrap().model_selection(),
            Some(("revoked".into(), Some("low".into())))
        );
        assert!(session.model_provider().is_err());
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        assert!(
            !session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| { matches!(record.event, Event::UsageRecorded { .. }) })
        );

        let restored = session
            .cycle_model(ModelCycleDirection::Forward, &models, &[], None, bind_model)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (restored.model.as_str(), restored.thinking.as_str()),
            ("restored", recovery_level)
        );
        assert_eq!(session.model_provider().unwrap(), Some("fixture"));
        if recovery_level == "low" {
            assert_eq!(changes.try_recv().unwrap().level, "low");
        }
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));

        let next = session
            .cycle_model(ModelCycleDirection::Forward, &models, &[], None, bind_model)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.model, "next");
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        let journal = session.journal().unwrap();
        let usage = journal
            .records()
            .iter()
            .filter_map(|entry| match &entry.event {
                Event::UsageRecorded { record } => {
                    Some((record.note.as_deref(), record.usage.cost.reported_total()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if recovery_level == "low" {
            assert_eq!(usage, [(Some("high -> low"), Some(0.25))]);
        } else {
            assert!(usage.is_empty());
        }
    }
}

struct FailingHook(Mutex<Receiver<ThinkingLevelChanged>>);

#[async_trait::async_trait]
impl Extension for FailingHook {
    fn id(&self) -> &str {
        "failing-thinking-hook"
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_model_selection(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> pi_rs_core::ExtensionResult<()> {
        if let LifecycleEvent::ThinkingLevelSelect { level, .. } = event {
            assert_eq!(&self.0.lock().unwrap().try_recv().unwrap().level, level);
            return Err("fixture hook failure".into());
        }
        Ok(())
    }
}

#[tokio::test]
async fn publishes_before_a_failing_selection_hook() {
    let mut session = builder().in_memory().unwrap();
    session
        .set_thinking_level(CAPABILITIES, "high", bind)
        .await
        .unwrap();
    let mut changes = session.subscribe_thinking_level_changes();
    let mut events = session.subscribe();
    session
        .register_extension(Arc::new(FailingHook(Mutex::new(changes.resubscribe()))))
        .unwrap();
    session
        .set_model_with_hooks(
            Arc::new(UnusedModel),
            "second",
            serde_json::json!({"provider": "fixture", "id": "second"}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(changes.try_recv().unwrap().level, "off");
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(
        session.journal().unwrap().model_selection(),
        Some(("second".into(), None))
    );
    assert!(
        std::iter::from_fn(|| events.try_recv().ok()).any(|event| matches!(
            event,
            SessionEvent::ExtensionLifecycleError {
                event: "thinking_level_select",
                message,
                ..
            } if message == "fixture hook failure"
        ))
    );
}

#[tokio::test]
async fn slow_receivers_can_drain_after_close_and_drop() {
    let mut session = builder().in_memory().unwrap();
    let mut changes = session.subscribe_thinking_level_changes();
    for _ in 0..40 {
        session
            .cycle_thinking_level(CAPABILITIES, bind)
            .await
            .unwrap();
    }
    assert_eq!(changes.try_recv(), Err(TryRecvError::Lagged(8)));
    session.close().await.unwrap();
    for index in 8..40 {
        assert_eq!(
            changes.try_recv().unwrap().level,
            ["high", "low", "off"][index % 3]
        );
    }
    assert_eq!(changes.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(
        session.subscribe_thinking_level_changes().try_recv(),
        Err(TryRecvError::Closed)
    );

    let mut session = builder().in_memory().unwrap();
    let mut changes = session.subscribe_thinking_level_changes();
    session
        .cycle_thinking_level(CAPABILITIES, bind)
        .await
        .unwrap();
    drop(session);
    assert_eq!(changes.try_recv().unwrap().level, "high");
    assert_eq!(changes.try_recv(), Err(TryRecvError::Closed));
}
