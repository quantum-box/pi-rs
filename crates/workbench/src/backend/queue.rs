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
                    // Keep the original draft for the queue when command lookup misses.
                    let command = message.input.content.trim_matches(crate::resources::is_prompt_space);
                    if message.images.is_empty() && self.active_input_command(command).await? {
                        return Ok(());
                    }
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
            Request::ActiveInputCommand { content, fallback, id } => {
                match self.active_input_command(&content).await {
                    Ok(true) => control_response("prompt", id, Ok(json!({"disposition":"handled"}))),
                    Ok(false) => match fallback {
                        Some(message) => match self.prepare(message, InputSource::Rpc).await {
                            Ok(Some(message)) => self.queue_rpc(message, "prompt".into(), id),
                            Ok(None) => control_response("prompt", id, Ok(json!({"disposition":"handled"}))),
                            Err(error) => control_response("prompt", id, Err(error)),
                        },
                        None => control_response("prompt", id, Err(Error::Config(
                            "streamingBehavior is required while running".into(),
                        ))),
                    },
                    Err(error) => control_response("prompt", id, Err(error)),
                }
            }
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

    async fn active_input_command(&self, content: &str) -> Result<bool> {
        if !content.starts_with('/') || !self.registry.has_active_input_commands() {
            return Ok(false);
        }
        let (generation, cancellation) = {
            let state = self.active.lock().expect("worker control");
            let Some(cancellation) = &state.agent_input_scope else {
                return Ok(false);
            };
            (state.operation_generation, cancellation.clone())
        };
        let records = self.snapshot.lock().expect("session snapshot").records.clone();
        let (session_id, managed, states) = {
            let session = Session::from_records(records)?;
            (session.session_id(), session.host_binding().is_some(), session.extension_states())
        };
        let registry = self.registry.clone();
        let command_states = states.clone();
        let content = content.to_owned();
        let command = tokio::task::spawn_blocking(move || registry.active_input_command(&content, &command_states));
        let events = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            result = tokio::time::timeout(self.lifecycle_timeout, command) => result
                .map_err(|_| Error::Config("active input command timed out".into()))?
                .map_err(|error| Error::Config(format!("active input command failed: {error}")))??,
        };
        let Some(events) = events else {
            return Ok(false);
        };
        let mut submissions = Vec::with_capacity(events.len());
        for event in events {
            let kind = event.streaming_behavior.expect("active command delivery");
            let prepare = async {
                if managed {
                    self.registry.prepare_input(event, &states).await
                } else {
                    self.registry.prepare_queued_input(
                        event,
                        &states,
                        self.inputs.clone(),
                        session_id,
                        cancellation.clone(),
                    ).await
                }
            };
            let prepared = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(Error::Cancelled),
                result = tokio::time::timeout(self.lifecycle_timeout, prepare) => result
                    .map_err(|_| Error::Config("active extension input preparation timed out".into()))??,
            };
            if let Some(input) = prepared {
                let message = QueuedMessage {
                    input: QueuedInput { id: Uuid::new_v4(), kind, content: input.text },
                    images: input.images,
                };
                message.validate()?;
                submissions.push(message);
            }
        }
        let replies = {
            let state = self.active.lock().expect("worker control");
            if state.operation_generation != generation || cancellation.is_cancelled() {
                return Err(Error::Config("the active run finished before the extension command submitted input".into()));
            }
            let permits = self.inputs.try_reserve_many(submissions.len()).map_err(|_| queue_full())?;
            permits.zip(submissions).map(|(permit, message)| {
                let (reply, response) = oneshot::channel();
                permit.send(AgentInput::EnqueueAndContinue { message, reply });
                response
            }).collect::<Vec<_>>()
        };
        for reply in replies {
            reply.await.map_err(|_| Error::Config("user message acknowledgement was lost".into()))??;
        }
        Ok(true)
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
            let (session_id, managed, states) = {
                let session = Session::from_records(records)?;
                (session.session_id(), session.host_binding().is_some(), session.extension_states())
            };
            let event = InputEvent {
                text: message.input.content,
                images: message.images,
                source,
                streaming_behavior: streaming.then_some(message.input.kind),
            };
            let prepared = if !managed {
                self.registry.prepare_queued_input(
                    event,
                    &states,
                    self.inputs.clone(),
                    session_id,
                    pi_rs::CancellationToken::new(),
                ).await?
            } else {
                self.registry.prepare_input(event, &states).await?
            };
            let Some(prepared) = prepared else {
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
        let inputs = self.inputs.clone();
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
                        let session_id = session.session_id();
                        let inputs = &inputs;
                        pi_rs::notify_extension_lifecycle_with_usage(
                            &registry,
                            pi_rs::LifecycleEvent::SessionInfoChanged { name: Some(name) },
                            &session.extension_states(),
                            timeout,
                            &mut |event| crate::observe(event, trace),
                            false,
                            |usage, scope| async move {
                                AgentInput::request_usage(inputs, usage, Some(session_id), &scope, None).await
                            },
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
        Request::ActiveInputCommand { id, .. } => control_response("prompt", id, Err(queue_full())),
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
