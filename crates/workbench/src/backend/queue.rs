//! Prepare queue submissions in order without blocking cancellation or extension UI replies.
#[path = "mode_coordinator.rs"]
mod mode_coordinator;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_rs::{
    AgentInput, Error, InputEvent, InputKind, InputSource, QueueMode, QueuedInput, QueuedMessage,
    Registry, Result, Session,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use super::{ControlState, Request, RpcSelectionHooks, SessionSnapshot, control_response, output};

pub(super) struct Processor {
    pub commands: mpsc::Sender<Request>,
    pub inputs: mpsc::Sender<AgentInput>,
    pub active: Arc<Mutex<ControlState>>,
    pub snapshot: Arc<Mutex<SessionSnapshot>>,
    pub resources: Arc<Mutex<crate::resources::Resources>>,
    pub resources_ready: tokio::sync::watch::Receiver<bool>,
    pub command_slots: Arc<tokio::sync::Semaphore>,
    pub registry: Registry,
    pub lifecycle_timeout: Duration,
    pub(super) rpc_selection_hooks: Option<RpcSelectionHooks>,
    pub trace: bool,
}

impl Processor {
    pub async fn run(self: Arc<Self>, mut requests: mpsc::Receiver<Request>) {
        let mut coordinator = None;
        while let Some(request) = requests.recv().await {
            if let Request::SetQueueMode { kind, mode, id } = request {
                self.set_mode(kind, mode, id, &mut coordinator);
            } else {
                self.handle(request).await;
            }
        }
    }

    pub async fn handle(&self, request: Request) {
        let steering = matches!(&request, Request::Steer { .. });
        match request {
            Request::Steer { content, images } | Request::Followup { content, images } => {
                let message = QueuedMessage {
                    input: QueuedInput {
                        id: Uuid::new_v4(),
                        kind: if steering {
                            InputKind::Steer
                        } else {
                            InputKind::FollowUp
                        },
                        content,
                    },
                    images,
                };
                let result = async {
                    if let Some(message) = self.prepare(message, InputSource::Interactive).await? {
                        self.inputs
                            .try_send(message.into())
                            .map_err(|_| queue_full())?;
                    }
                    Ok::<(), Error>(())
                }
                .await;
                if let Err(error) = result {
                    output(json!({"type":"input_rejected","reason":error.to_string()}));
                }
            }
            Request::QueueInput {
                message,
                command,
                id,
                ..
            } => match self.prepare(message, InputSource::Rpc).await {
                Ok(Some(message)) => self.queue_rpc(message, command, id),
                Ok(None) => control_response(&command, id, Ok(json!({"disposition":"handled"}))),
                Err(error) => control_response(&command, id, Err(error)),
            },
            Request::ClearQueue { id } => self.clear(id),
            Request::SetSessionName { name, id } => self.rename(name, id),
            Request::SetSessionLabel { target, label, id } => self.set_label(target, label, id),
            Request::SetQueueMode { kind, mode, id } => {
                // The direct path runs on the dedicated stdin reader thread.
                // Its coordinator dies with that thread and is never reused by
                // another worker or runtime.
                thread_local! {
                    static MODE: std::cell::RefCell<Option<mode_coordinator::Coordinator>> = const { std::cell::RefCell::new(None) };
                }
                MODE.with(|coordinator| {
                    self.set_mode(kind, mode, id, &mut coordinator.borrow_mut())
                });
            }
            _ => unreachable!("only queue requests are routed to this task"),
        }
    }

    pub(super) fn start_command(
        &self,
        runtime: &tokio::runtime::Handle,
        run_generation: u64,
        content: &str,
        id: Option<Value>,
    ) -> bool {
        let run = self
            .active
            .lock()
            .expect("worker control")
            .rpc_model_run(run_generation)
            .cloned();
        let Some(run) = run else {
            return false;
        };
        let Some((command, arguments)) = self.registry.resolve_command(content) else {
            return false;
        };
        let admission = match run.scope.admit(run.id) {
            Ok(admission) => admission,
            Err(error) => {
                control_response("prompt", id, Err(error));
                return true;
            }
        };
        let Ok(slot) = self.command_slots.clone().try_acquire_owned() else {
            control_response(
                "prompt",
                id,
                Err(Error::Config("too many active extension commands".into())),
            );
            return true;
        };
        let snapshot = self.snapshot.clone();
        let registry = self.registry.clone();
        let arguments = arguments.to_owned();
        let invocation = command.invocation_name.clone();
        let active = self.active.clone();
        let inputs = self.inputs.clone();
        runtime.spawn(async move {
            let _slot = slot;
            let control = active.clone();
            let settled = || Error::Session("extension command's model run has settled".into());
            let callback = tokio::task::spawn_blocking(move || {
                let records = snapshot.lock().expect("session snapshot").records.clone();
                let previous = Session::from_records(records)?
                    .extension_states()
                    .remove(&command.extension_id);
                registry.active_extension_command(&command, &arguments, admission, previous, || {
                    control.lock().expect("worker control").rpc_model_run(run_generation).is_some()
                })
            })
            .await;
            let result = match callback {
                Ok(Ok(Some(command))) => {
                    let (reply, receiver) = oneshot::channel();
                    let delivery = {
                        let state = active.lock().expect("worker control");
                        if state.rpc_model_run(run_generation).is_some() {
                            inputs
                                .try_send(AgentInput::ApplyExtensionCommand { command, reply })
                                .map_err(|_| queue_full())
                        } else {
                            Err(settled())
                        }
                    };
                    match delivery {
                        Ok(()) => receiver
                            .await
                            .map_err(|_| channel_closed())
                            .and_then(|result| result),
                        Err(error) => Err(error),
                    }
                }
                Ok(Ok(None)) => Ok(()),
                Ok(Err(pi_rs::CommandDispatchError::Callback { id, message })) => {
                    output(json!({"type":"extension_error","extension":id,"extensionPath":format!("command:{invocation}"),"event":"command","message":message}));
                    Ok(())
                }
                Ok(Err(pi_rs::CommandDispatchError::Other(error))) => Err(error),
                Err(error) => Err(Error::Session(format!("extension command task failed: {error}"))),
            };
            control_response(
                "prompt",
                id,
                result.map(|()| json!({"disposition":"handled"})),
            );
        });
        true
    }

    async fn prepare(
        &self,
        mut message: QueuedMessage,
        source: InputSource,
    ) -> Result<Option<QueuedMessage>> {
        let mut ready = self.resources_ready.clone();
        while !*ready.borrow_and_update() {
            ready
                .changed()
                .await
                .map_err(|_| Error::Config("resource discovery stopped".into()))?;
        }
        if let Some(name) = message
            .input
            .content
            .strip_prefix('/')
            .and_then(|text| text.split_whitespace().next())
            && self
                .registry
                .registered_commands()
                .iter()
                .any(|command| command.invocation_name == name)
        {
            return Err(Error::Config(
                "an extension command cannot be queued".into(),
            ));
        }
        if self.registry.has_input_hooks() {
            let streaming = {
                let active = self.active.lock().expect("worker control");
                active.token.is_some() || active.queued > 0
            };
            let records = self
                .snapshot
                .lock()
                .expect("session snapshot")
                .records
                .clone();
            let states = Session::from_records(records)?.extension_states();
            let event = InputEvent {
                text: message.input.content,
                images: message.images,
                source,
                streaming_behavior: streaming.then_some(message.input.kind),
            };
            let Some(prepared) = self.registry.prepare_input(event, &states).await? else {
                return Ok(None);
            };
            message.input.content = prepared.text;
            message.images = prepared.images;
        }
        if let Some(expanded) = self
            .resources
            .lock()
            .expect("resource catalog")
            .expand(&message.input.content)
        {
            message.input.content = expanded;
        }
        message.validate()?;
        Ok(Some(message))
    }

    fn queue_rpc(&self, message: QueuedMessage, command: String, id: Option<Value>) {
        let delivery = {
            let state = self.active.lock().expect("worker control");
            if state.token.is_some() || state.queued > 0 {
                let (reply, receiver) = oneshot::channel();
                self.inputs
                    .try_send(AgentInput::Enqueue { message, reply })
                    .map(|()| Some(receiver))
                    .map_err(|_| queue_full())
            } else {
                self.commands
                    .try_send(Request::QueueInput {
                        message,
                        command: command.clone(),
                        id: id.clone(),
                    })
                    .map(|()| None)
                    .map_err(|_| queue_full())
            }
        };
        match delivery {
            Ok(Some(receiver)) => {
                tokio::spawn(async move {
                    let result = receiver
                        .await
                        .map_err(|_| channel_closed())
                        .and_then(|result| result)
                        .map(|()| json!({"disposition":"queued"}));
                    control_response(&command, id, result);
                });
            }
            Ok(None) => {}
            Err(error) => control_response(&command, id, Err(error)),
        }
    }

    fn clear(&self, id: Option<Value>) {
        let delivery = {
            let state = self.active.lock().expect("worker control");
            if state.token.is_none() && state.queued == 0 {
                self.commands
                    .try_send(Request::ClearQueue { id: id.clone() })
                    .map(|()| None)
                    .map_err(|_| queue_full())
            } else {
                let (reply, receiver) = oneshot::channel();
                self.inputs
                    .try_send(AgentInput::ClearQueue { reply })
                    .map(|()| Some(receiver))
                    .map_err(|_| queue_full())
            }
        };
        match delivery {
            Ok(Some(receiver)) => {
                tokio::spawn(async move {
                    let result = receiver
                        .await
                        .map_err(|_| channel_closed())
                        .and_then(|result| result)
                        .map(clear_payload);
                    control_response("clear_queue", id, result);
                });
            }
            Ok(None) => {}
            Err(error) => control_response("clear_queue", id, Err(error)),
        }
    }

    fn set_label(&self, target: u64, label: Option<String>, id: Option<Value>) {
        let (reply, receiver) = oneshot::channel();
        if self
            .inputs
            .try_send(AgentInput::SetSessionLabel {
                target,
                label,
                reply,
            })
            .is_err()
        {
            control_response("set_session_label", id, Err(queue_full()));
            return;
        }
        tokio::spawn(async move {
            let result = receiver
                .await
                .map_err(|_| channel_closed())
                .and_then(|result| result);
            control_response("set_session_label", id, result.map(|()| Value::Null));
        });
    }

    fn rename(&self, name: String, id: Option<Value>) {
        let (reply, receiver) = oneshot::channel();
        if self
            .inputs
            .try_send(AgentInput::SetSessionName {
                name: name.clone(),
                reply,
            })
            .is_err()
        {
            control_response("set_session_name", id, Err(queue_full()));
            return;
        }
        let registry = self.registry.clone();
        let snapshot = self.snapshot.clone();
        let timeout = self.lifecycle_timeout;
        let trace = self.trace;
        tokio::spawn(async move {
            let result = receiver
                .await
                .map_err(|_| channel_closed())
                .and_then(|result| result);
            let changed = result.is_ok();
            control_response("set_session_name", id, result.map(|()| Value::Null));
            if changed && registry.has_session_lifecycle_hooks() {
                let records = snapshot.lock().expect("session snapshot").records.clone();
                match Session::from_records(records) {
                    Ok(session) if session.host_binding().is_none() => {
                        pi_rs::notify_extension_lifecycle(
                            &registry,
                            pi_rs::LifecycleEvent::SessionInfoChanged { name: Some(name) },
                            &session.extension_states(),
                            timeout,
                            &mut |event| crate::observe(event, trace),
                        )
                        .await;
                    }
                    Ok(_) => {}
                    Err(error) => output(json!({"type":"error","message":error.to_string()})),
                }
            }
        });
    }

    fn set_mode(
        &self,
        kind: InputKind,
        mode: QueueMode,
        id: Option<Value>,
        slot: &mut Option<mode_coordinator::Coordinator>,
    ) {
        if id
            .as_ref()
            .is_some_and(|id| id.get("_rpc_mode_token").is_some())
        {
            if slot
                .as_ref()
                .is_some_and(|coordinator| !coordinator.matches(&self.inputs))
            {
                *slot = None;
            }
            let coordinator = slot
                .get_or_insert_with(|| mode_coordinator::Coordinator::start(self.inputs.clone()).0);
            if let Err(error) = coordinator.submit(kind, mode, id.clone()) {
                control_response(mode_command(kind), id, Err(error));
            }
            return;
        }
        let (reply, receiver) = oneshot::channel();
        let _ = self
            .inputs
            .try_send(AgentInput::SetQueueMode { kind, mode, reply });
        tokio::spawn(async move {
            let result = async {
                receiver.await.map_err(|_| channel_closed())??;
                tokio::task::spawn_blocking(move || {
                    let key = if kind == InputKind::Steer {
                        "steeringMode"
                    } else {
                        "followUpMode"
                    };
                    crate::config::update_object(
                        &crate::config::agent_dir().join("settings.json"),
                        |settings| {
                            settings.insert(key.into(), json!(mode));
                            Ok(())
                        },
                    )
                })
                .await
                .map_err(|error| Error::Config(error.to_string()))??;
                Ok(Value::Null)
            }
            .await;
            control_response(mode_command(kind), id, result);
        });
    }
}

pub(super) fn clear_payload(messages: Vec<QueuedMessage>) -> Value {
    let steering: Vec<_> = messages
        .iter()
        .filter(|message| message.input.kind == InputKind::Steer)
        .map(|message| message.input.content.as_str())
        .collect();
    let follow_up: Vec<_> = messages
        .iter()
        .filter(|message| message.input.kind == InputKind::FollowUp)
        .map(|message| message.input.content.as_str())
        .collect();
    json!({"steering":steering,"followUp":follow_up,"messages":messages})
}

pub(super) fn reject(request: Request) {
    match request {
        Request::QueueInput { command, id, .. } => {
            control_response(&command, id, Err(queue_full()))
        }
        Request::ClearQueue { id } => control_response("clear_queue", id, Err(queue_full())),
        Request::SetSessionName { id, .. } => {
            control_response("set_session_name", id, Err(queue_full()))
        }
        Request::SetSessionLabel { id, .. } => {
            control_response("set_session_label", id, Err(queue_full()))
        }
        Request::SetQueueMode { kind, id, .. } => {
            control_response(mode_command(kind), id, Err(queue_full()))
        }
        _ => output(json!({"type":"input_rejected","reason":queue_full().to_string()})),
    }
}

fn mode_command(kind: InputKind) -> &'static str {
    if kind == InputKind::Steer {
        "set_steering_mode"
    } else {
        "set_follow_up_mode"
    }
}

fn queue_full() -> Error {
    Error::Config("queue control channel is full or closed".into())
}

fn channel_closed() -> Error {
    Error::Config("queue control channel closed".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::RpcPhase;

    struct ProbeCommand;

    #[async_trait::async_trait]
    impl pi_rs::Extension for ProbeCommand {
        fn id(&self) -> &str {
            "probe"
        }

        fn command_names(&self) -> Vec<&str> {
            vec!["probe"]
        }

        fn command_effects(
            &self,
            _: &str,
            arguments: &str,
            _: Option<&pi_rs::ExtensionState>,
        ) -> pi_rs::ExtensionResult<pi_rs::ExtensionCommandEffects> {
            assert_eq!(arguments, "current");
            Ok(pi_rs::ExtensionCommandEffects {
                state: None,
                actions: vec![pi_rs::ExtensionCommandAction::Entry {
                    entry: pi_rs::CustomEntry {
                        custom_type: "probe".into(),
                        data: None,
                    },
                }],
            })
        }
    }

    #[tokio::test]
    async fn rpc_active_prompt_rejects_the_previous_run_in_the_same_operation() {
        let session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let phase = RpcPhase::create().unwrap();
        let operation = phase.begin();
        let scope = session.active_extension_command_scope(pi_rs::CancellationToken::new());
        let mut control = ControlState {
            rpc_operation: Some(operation),
            ..Default::default()
        };
        control.start_rpc_model_run(&phase, Uuid::new_v4(), scope.clone());
        // Capture the generation carried by a prompt before the worker reads it.
        let previous = phase.model_run_generation();
        control.clear_rpc_model_run(&phase);
        assert_eq!(phase.model_run_generation(), 0);
        control.start_rpc_model_run(&phase, Uuid::new_v4(), scope);
        let current = phase.model_run_generation();
        assert_ne!(previous, current);
        assert_eq!(phase.snapshot(), (operation, 1));

        let mut registry = Registry::default();
        registry.register(Arc::new(ProbeCommand)).unwrap();
        let (inputs, mut receive) = mpsc::channel(1);
        let processor = Processor {
            commands: mpsc::channel(1).0,
            inputs,
            active: Arc::new(Mutex::new(control)),
            snapshot: Arc::new(Mutex::new(SessionSnapshot::new(
                session.records().to_vec(),
                false,
            ))),
            resources: Arc::default(),
            resources_ready: tokio::sync::watch::channel(true).1,
            command_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            registry,
            lifecycle_timeout: Duration::from_secs(5),
            rpc_selection_hooks: None,
            trace: false,
        };
        let runtime = tokio::runtime::Handle::current();
        assert!(!processor.start_command(&runtime, previous, "/probe stale", None));
        assert!(!processor.start_command(&runtime, 0, "/probe preflight", None));
        assert!(processor.start_command(&runtime, current, "/probe current", None));
        let input = tokio::time::timeout(Duration::from_secs(5), receive.recv())
            .await
            .unwrap()
            .unwrap();
        let AgentInput::ApplyExtensionCommand { reply, .. } = input else {
            panic!("expected current run's command effects");
        };
        reply.send(Ok(())).unwrap();
    }
}
