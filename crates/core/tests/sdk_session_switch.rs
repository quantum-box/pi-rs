use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use pi_rs_core::{
    BeforeSessionTransition, ContextContent, CustomMessage, CustomMessageDelivery, Error,
    Extension, ExtensionResult, ExtensionState, LifecycleEvent, Model, ModelEvent, ModelRequest,
    ModelStream, Result, Session, SessionBuilder, SessionControl, SessionEvent,
    SessionShutdownReason, ToolHost,
};
use serde_json::{Value, json};

struct UnusedModel;

#[async_trait::async_trait]
impl Model for UnusedModel {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        panic!("switching an idle session must not call the model")
    }
}

fn builder() -> SessionBuilder {
    SessionBuilder::new(Arc::new(UnusedModel), "host-model")
}

#[derive(Default)]
struct ShutdownGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

struct Hooks {
    id: &'static str,
    events: Arc<Mutex<Vec<Value>>>,
    veto: AtomicBool,
    gate: Option<Arc<ShutdownGate>>,
}

impl Hooks {
    fn new(id: &'static str, events: &Arc<Mutex<Vec<Value>>>) -> Self {
        Self {
            id,
            events: events.clone(),
            veto: AtomicBool::new(false),
            gate: None,
        }
    }

    fn record(&self, event: impl serde::Serialize) {
        self.events
            .lock()
            .unwrap()
            .push(json!({ "extension": self.id, "event": event }));
    }
}

#[async_trait::async_trait]
impl Extension for Hooks {
    fn id(&self) -> &str {
        self.id
    }

    fn handles_session_transitions(&self) -> bool {
        true
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    async fn before_session_transition(
        &self,
        event: &BeforeSessionTransition,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<bool> {
        self.record(event);
        Ok(self.veto.load(Ordering::Relaxed))
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        self.record(event);
        if let (
            Some(gate),
            LifecycleEvent::SessionShutdown {
                reason: SessionShutdownReason::New,
                ..
            },
        ) = (&self.gate, event)
        {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        Ok(())
    }
}

fn recorded(extension: &str, event: Value) -> Value {
    json!({ "extension": extension, "event": event })
}

fn absolute(path: &Path) -> std::path::PathBuf {
    std::path::absolute(path).unwrap()
}

#[tokio::test]
async fn switching_uses_outgoing_hooks_and_starts_the_host_supplied_session() {
    let dir = tempfile::tempdir().unwrap();
    let original = absolute(&dir.path().join("original.jsonl"));
    let fresh = absolute(&dir.path().join("fresh.jsonl"));
    let events = Arc::default();
    let mut session = builder()
        .extension(Arc::new(Hooks::new("original", &events)))
        .unwrap()
        .open(&original)
        .unwrap();
    session.set_name("kept in the original").unwrap();
    let original_id = session.session_id().unwrap();
    let old_control = session.controls();
    let mut old_events = session.subscribe();

    session
        .new_session_with_hooks(
            builder()
                .extension(Arc::new(Hooks::new("fresh", &events)))
                .unwrap(),
            Some(&fresh),
        )
        .await
        .unwrap();
    assert_eq!(session.session_file(), Some(fresh.as_path()));
    assert_ne!(session.session_id().unwrap(), original_id);
    assert_eq!(session.session_name().unwrap(), None);
    assert!(old_control.follow_up("stale").await.is_err());
    assert!(matches!(
        old_events.try_recv().unwrap(),
        SessionEvent::Closed
    ));
    assert_eq!(
        *events.lock().unwrap(),
        [
            recorded(
                "original",
                json!({"type": "session_start", "reason": "startup", "previousSessionFile": null})
            ),
            recorded(
                "original",
                json!({"type": "session_before_switch", "reason": "new", "targetSessionFile": null})
            ),
            recorded(
                "original",
                json!({"type": "session_shutdown", "reason": "new", "targetSessionFile": fresh})
            ),
            recorded(
                "fresh",
                json!({"type": "session_start", "reason": "new", "previousSessionFile": original})
            ),
        ]
    );

    events.lock().unwrap().clear();
    session
        .switch_session_with_hooks(
            builder()
                .extension(Arc::new(Hooks::new("resumed", &events)))
                .unwrap(),
            &original,
        )
        .await
        .unwrap();
    assert_eq!(session.session_file(), Some(original.as_path()));
    assert_eq!(session.session_id().unwrap(), original_id);
    assert_eq!(
        session.session_name().unwrap().as_deref(),
        Some("kept in the original"),
    );
    assert_eq!(
        *events.lock().unwrap(),
        [
            recorded(
                "fresh",
                json!({"type": "session_before_switch", "reason": "resume", "targetSessionFile": original})
            ),
            recorded(
                "fresh",
                json!({"type": "session_shutdown", "reason": "resume", "targetSessionFile": original})
            ),
            recorded(
                "resumed",
                json!({"type": "session_start", "reason": "resume", "previousSessionFile": fresh})
            ),
        ]
    );
    assert!(Session::open_existing(&fresh).is_ok());
    session.close().await.unwrap();
}

#[tokio::test]
async fn veto_preserves_the_source_and_precedes_destination_io() {
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("uncreated").join("next.jsonl");
    let events = Arc::default();
    let hooks = Arc::new(Hooks::new("guard", &events));
    hooks.veto.store(true, Ordering::Relaxed);
    let mut session = builder().extension(hooks).unwrap().in_memory().unwrap();
    let original_id = session.session_id().unwrap();
    session.set_name("original").unwrap();
    session.start().await.unwrap();
    events.lock().unwrap().clear();

    assert!(matches!(
        session
            .new_session_with_hooks(builder(), Some(&destination))
            .await,
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        session
            .switch_session_with_hooks(builder(), &destination)
            .await,
        Err(Error::Cancelled)
    ));
    assert!(!destination.parent().unwrap().exists());
    assert_eq!(session.session_id().unwrap(), original_id);
    assert_eq!(session.session_name().unwrap().as_deref(), Some("original"));
    assert_eq!(
        *events.lock().unwrap(),
        [
            recorded(
                "guard",
                json!({"type": "session_before_switch", "reason": "new", "targetSessionFile": null})
            ),
            recorded(
                "guard",
                json!({"type": "session_before_switch", "reason": "resume", "targetSessionFile": destination})
            ),
        ]
    );
    session.set_name("still writable").unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn destination_failures_leave_the_source_active_and_allow_retry() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.jsonl");
    let occupied = dir.path().join("occupied.jsonl");
    let mut destination = SessionBuilder::new(Arc::new(UnusedModel), "other-model")
        .provider("host")
        .unwrap()
        .open(&occupied)
        .unwrap();
    let events = Arc::default();
    let mut session = builder()
        .extension(Arc::new(Hooks::new("source", &events)))
        .unwrap()
        .in_memory()
        .unwrap();
    let original_id = session.session_id().unwrap();

    assert!(matches!(
        session.switch_session_with_hooks(builder(), &missing).await,
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
    ));
    assert!(
        session
            .switch_session_with_hooks(builder(), &occupied)
            .await
            .is_err()
    );
    assert!(
        session
            .new_session_with_hooks(builder(), Some(&occupied))
            .await
            .is_err()
    );
    destination.close().await.unwrap();
    assert!(matches!(
        session.switch_session_with_hooks(builder(), &occupied).await,
        Err(Error::Config(message)) if message.contains("other-model")
    ));
    assert!(!missing.exists());
    assert_eq!(session.session_id().unwrap(), original_id);
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .all(|item| { item["event"]["type"] != "session_shutdown" })
    );

    session
        .switch_session_with_hooks(
            builder()
                .provider_branch_model("host", "other-model", Arc::new(UnusedModel))
                .unwrap(),
            &occupied,
        )
        .await
        .unwrap();
    assert_eq!(session.model_name(), "other-model");
    session.close().await.unwrap();
}

#[tokio::test]
async fn dropping_an_accepted_switch_keeps_the_replacement_and_orders_startup() {
    let events = Arc::default();
    let gate = Arc::new(ShutdownGate::default());
    let mut hooks = Hooks::new("outgoing", &events);
    hooks.gate = Some(gate.clone());
    let mut session = builder()
        .extension(Arc::new(hooks))
        .unwrap()
        .in_memory()
        .unwrap();
    let original_id = session.session_id().unwrap();

    let mut switch = Box::pin(
        session.new_session_with_hooks(
            builder()
                .extension(Arc::new(Hooks::new("incoming", &events)))
                .unwrap(),
            None,
        ),
    );
    tokio::select! {
        () = gate.entered.notified() => {}
        result = &mut switch => panic!("switch ended during shutdown: {result:?}"),
    }
    drop(switch);
    assert_ne!(session.session_id().unwrap(), original_id);

    let mut start = Box::pin(session.start());
    assert!(futures_util::poll!(&mut start).is_pending());
    gate.release.notify_one();
    start.await.unwrap();
    assert_eq!(
        events.lock().unwrap().last().unwrap(),
        &recorded(
            "incoming",
            json!({"type": "session_start", "reason": "new", "previousSessionFile": null})
        ),
    );
    session.close().await.unwrap();
}

struct TriggerBeforeSwitch;

#[async_trait::async_trait]
impl Extension for TriggerBeforeSwitch {
    fn id(&self) -> &str {
        "trigger-before-switch"
    }

    fn handles_session_transitions(&self) -> bool {
        true
    }

    async fn before_session_transition_with_host(
        &self,
        _: &BeforeSessionTransition,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<bool> {
        host.send_message(
            CustomMessage {
                custom_type: "notice".into(),
                content: ContextContent::Text("finish before switching".into()),
                display: false,
                details: None,
            },
            CustomMessageDelivery::TriggerTurn,
        )
        .await?;
        Ok(false)
    }
}

#[derive(Default)]
struct RenameOnRequest(std::sync::OnceLock<SessionControl>);

#[async_trait::async_trait]
impl Model for RenameOnRequest {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        self.0
            .get()
            .unwrap()
            .set_session_name("renamed by the outgoing run")
            .await?;
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text("finished".into())),
            Ok(ModelEvent::Complete {
                calls: Vec::new(),
                usage: None,
            }),
        ])))
    }
}

#[tokio::test]
async fn a_hook_triggered_run_can_use_the_outgoing_session_controls() {
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original.jsonl");
    let model = Arc::new(RenameOnRequest::default());
    let mut session = SessionBuilder::new(model.clone(), "renamer")
        .extension(Arc::new(TriggerBeforeSwitch))
        .unwrap()
        .open(&original)
        .unwrap();
    assert!(model.0.set(session.controls()).is_ok());

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        session.new_session_with_hooks(builder(), None),
    )
    .await
    .expect("the outgoing run must be able to rename its session")
    .unwrap();
    let journal = Session::open_existing(original).unwrap();
    assert_eq!(journal.name(), Some("renamed by the outgoing run"));
    session.close().await.unwrap();
}
