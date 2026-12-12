use std::sync::{Arc, Mutex};

use pi_rs_core::{
    Extension, ExtensionState, LifecycleEvent, Model, ModelCycleDirection, ModelCycleEntry,
    ModelRequest, ModelStream, SessionBuilder, SessionEvent, ThinkingLevelBinding,
    ThinkingLevelCapabilities, ThinkingLevelChanged,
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
