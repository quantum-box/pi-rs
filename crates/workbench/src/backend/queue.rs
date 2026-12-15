//! Prepare queue submissions in order without blocking cancellation or extension UI replies.
#[path = "mode_coordinator.rs"]
mod mode_coordinator;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_rs::{
    AgentInput, CancellationToken, Error, Event, ExtensionStates, InputEvent, InputKind, InputSource,
    QueueMode, QueuedInput, QueuedMessage, Record, Registry, Result, Session,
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

// Queue preparation is serialized. Each hook batch watches the branch of the
// same snapshot it uses for extension state, until the batch returns or is dropped.
pub(super) struct InputUsageWatch {
    session_id: Uuid,
    anchor: Arc<Record>,
    scope: CancellationToken,
}

impl InputUsageWatch {
    pub(super) fn refresh(&self, session: &Session) {
        if self.scope.is_cancelled() {
            return;
        }
        let anchor_index = (self.anchor.id - 1) as usize;
        let same_branch = session.session_id() == self.session_id
            && session
                .records()
                .get(anchor_index..)
                .is_some_and(|records| {
                    records.first().is_some_and(|anchor| {
                        matches!(
                            (serde_json::to_vec(self.anchor.as_ref()), serde_json::to_vec(anchor)),
                            (Ok(old), Ok(new)) if old == new
                        )
                    }) && !records
                        .windows(2)
                        .any(|pair| Self::switches_branch(Some(&pair[0]), &pair[1]))
                });
        if !same_branch {
            self.scope.cancel();
        }
    }

    pub(super) fn observe(&self, records: &[Record], record: &Record) {
        if self.scope.is_cancelled() || record.id <= self.anchor.id {
            return;
        }
        let previous = records
            .get((record.id - 2) as usize)
            .filter(|previous| previous.id == record.id - 1);
        if Self::switches_branch(previous, record) {
            self.scope.cancel();
        }
    }

    fn switches_branch(previous: Option<&Record>, record: &Record) -> bool {
        match record.event {
            Event::Checkout { target } => record.parent != Some(target),
            Event::BranchModelSelected { target, .. }
            | Event::BranchSummary {
                target: Some(target),
                ..
            } => {
                let previous_head = previous.map(|previous| match previous.event {
                    Event::Checkout { target } => target,
                    _ => previous.id,
                });
                previous_head != Some(target)
            }
            _ => false,
        }
    }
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
        let usage = cancellation.child_token();
        let _usage_scope = usage.clone().drop_guard();
        let (session_id, managed, states) = self.input_hook_snapshot(&usage)?;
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
                    self.prepare_queued_input(event, &states, session_id, &cancellation, &usage)
                        .await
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
        let content = message.input.content.as_str();
        let command = if source == InputSource::Interactive {
            content.trim_matches(crate::resources::is_prompt_space)
        } else {
            content
        };
        if let Some(name) = command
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
        // Match idle TUI submission before running input hooks. Unknown commands
        // and RPC messages must retain their original text, including whitespace.
        if command != content
            && self
                .resources
                .lock()
                .expect("resource catalog")
                .has_prompt_command(command)
        {
            message.input.content = command.to_owned();
        }
        if self.registry.has_input_hooks() {
            let streaming = {
                let active = self.active.lock().expect("worker control");
                active.token.is_some() || active.queued > 0
            };
            let run = CancellationToken::new();
            let usage = run.child_token();
            let _usage_scope = usage.clone().drop_guard();
            let (session_id, managed, states) = self.input_hook_snapshot(&usage)?;
            let event = InputEvent {
                text: message.input.content,
                images: message.images,
                source,
                streaming_behavior: streaming.then_some(message.input.kind),
            };
            let prepared = if !managed {
                self.prepare_queued_input(event, &states, session_id, &run, &usage)
                    .await?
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

    fn input_hook_snapshot(
        &self,
        usage: &CancellationToken,
    ) -> Result<(Uuid, bool, ExtensionStates)> {
        let records = {
            let mut snapshot = self.snapshot.lock().expect("session snapshot");
            snapshot.input_usage = Some(InputUsageWatch {
                session_id: snapshot.session_id(),
                anchor: snapshot
                    .share_records
                    .last()
                    .expect("session header")
                    .clone(),
                scope: usage.clone(),
            });
            snapshot.records.clone()
        };
        let session = Session::from_records(records)?;
        Ok((
            session.session_id(),
            session.host_binding().is_some(),
            session.extension_states(),
        ))
    }

    async fn prepare_queued_input(
        &self,
        event: InputEvent,
        states: &ExtensionStates,
        session_id: Uuid,
        run: &CancellationToken,
        usage: &CancellationToken,
    ) -> Result<Option<InputEvent>> {
        // Only this hook's usage requests get the branch token. Keep the
        // original run and callback lifetimes for the hook and its other work.
        let (inputs, mut writes) = mpsc::channel(32);
        let prepare =
            self.registry
                .prepare_queued_input(event, states, inputs, session_id, run.clone());
        tokio::pin!(prepare);
        let forward = async {
            while let Some(mut input) = writes.recv().await {
                let AgentInput::AppendUsage { run, .. } = &mut input else {
                    unreachable!("queued input hosts can only send usage");
                };
                *run = usage.clone();
                if self.inputs.send(input).await.is_err() {
                    break;
                }
            }
        };
        tokio::select! {
            biased;
            result = &mut prepare => return result,
            () = forward => {}
            () = self.inputs.closed() => {}
        }
        drop(writes);
        prepare.await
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct UsageHook {
        started: Notify,
        release: Notify,
        result: Mutex<Option<pi_rs::ExtensionResult<()>>>,
    }

    #[async_trait::async_trait]
    impl pi_rs::Extension for UsageHook {
        fn id(&self) -> &str {
            "queued-input-usage"
        }

        fn handles_input(&self) -> bool {
            true
        }

        async fn input_with_host(
            &self,
            event: &InputEvent,
            _: Option<&pi_rs::ExtensionState>,
            host: Arc<dyn pi_rs::ToolHost>,
        ) -> pi_rs::ExtensionResult<pi_rs::InputAction> {
            assert_eq!(event.streaming_behavior, Some(InputKind::Steer));
            let record = serde_json::from_value(json!({
                "kind":"classifier", "provider":"fixture", "model":"input-check",
                "usage":{"input":1,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":1,
                         "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
            }))
            .unwrap();
            self.started.notify_one();
            self.release.notified().await;
            let result = host.append_usage(record).await;
            *self.result.lock().unwrap() = Some(result);
            Ok(pi_rs::InputAction::Continue)
        }
    }

    #[tokio::test]
    async fn queued_commands_expand_only_recognized_interactive_drafts() {
        let root = tempfile::tempdir().unwrap();
        let prompt = root.path().join("greet.md");
        let skill = root.path().join("sample/SKILL.md");
        std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
        std::fs::write(&skill, "---\nname: sample\ndescription: Example\n---\nRead carefully").unwrap();
        std::fs::write(&prompt, "Hello $1").unwrap();
        let mut args = <crate::Cli as clap::Parser>::parse_from([
            "pi", "--no-skills", "--no-prompt-templates", "--no-themes",
        ]);
        args.workspace = root.path().into();
        args.session = root.path().join("session.jsonl");
        let session = args.open_session().unwrap();
        let resources = crate::resources::Resources::load_with_discovered(
            &args,
            &pi_rs::DiscoveredResources {
                skill_paths: vec![skill],
                prompt_paths: vec![prompt],
                theme_paths: vec![],
            },
        ).unwrap();
        let (_ready, resources_ready) = tokio::sync::watch::channel(true);
        let processor = Processor {
            commands: mpsc::channel(1).0,
            inputs: mpsc::channel(1).0,
            active: Default::default(),
            snapshot: Arc::new(Mutex::new(SessionSnapshot::from_session(&session, false))),
            resources: Arc::new(Mutex::new(resources)),
            resources_ready,
            registry: Registry::default(),
            lifecycle_timeout: Duration::from_secs(5),
            rpc_selection_hooks: None,
            trace: false,
        };
        for kind in [InputKind::Steer, InputKind::FollowUp] {
            for (source, draft, expected) in [
                (InputSource::Interactive, " /greet \"two words\"  ", "Hello two words"),
                (InputSource::Interactive, " /skill:sample  ", "Read carefully"),
                (InputSource::Interactive, " /skill:missing  ", " /skill:missing  "),
                (InputSource::Rpc, " /greet world  ", " /greet world  "),
            ] {
                let message = QueuedMessage {
                    input: QueuedInput { id: Uuid::new_v4(), kind, content: draft.into() },
                    images: vec![],
                };
                let actual = processor.prepare(message, source).await.unwrap().unwrap();
                if draft.contains("skill:sample") {
                    assert!(actual.input.content.contains(expected), "{:?}", actual.input.content);
                } else {
                    assert_eq!(actual.input.content, expected);
                }
            }
        }
    }

    #[tokio::test]
    async fn queued_hook_usage_survives_branch_progress_but_cannot_cross_checkout() {
        enum Change {
            Append,
            SameHead,
            Checkout,
            RoundTrip,
            ObservedCheckout,
        }

        for change in [
            Change::Append,
            Change::SameHead,
            Change::Checkout,
            Change::RoundTrip,
            Change::ObservedCheckout,
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut args = <crate::Cli as clap::Parser>::parse_from(["pi"]);
            args.session = root.path().join("session.jsonl");
            let mut session = args.open_session().unwrap();
            let common = session.head();
            session.set_name("Branch B").unwrap();
            let branch_b = session.head();
            session.checkout(common).unwrap();
            session.set_name("Branch A").unwrap();

            let hook = Arc::new(UsageHook::default());
            let mut registry = Registry::default();
            registry.register(hook.clone()).unwrap();
            let (inputs, mut received) = mpsc::channel(4);
            let (_ready, resources_ready) = tokio::sync::watch::channel(true);
            let processor = Processor {
                commands: mpsc::channel(1).0,
                inputs,
                active: Arc::new(Mutex::new(ControlState {
                    token: Some(pi_rs::CancellationToken::new()),
                    ..ControlState::default()
                })),
                snapshot: Arc::new(Mutex::new(SessionSnapshot::from_session(&session, false))),
                resources: Default::default(),
                resources_ready,
                registry,
                lifecycle_timeout: Duration::from_secs(5),
                rpc_selection_hooks: None,
                trace: false,
            };
            let processing = processor.handle(Request::Steer {
                content: "while working".into(),
                images: Vec::new(),
            });
            let settle = async {
                hook.started.notified().await;
                session.set_name("Branch A progressed").unwrap();
                if matches!(change, Change::ObservedCheckout) {
                    let mut observer = |event: pi_rs::Notification<'_>| {
                        super::super::observe_snapshot(event, args.trace, &processor.snapshot);
                    };
                    observer(pi_rs::Notification::Committed(
                        session.records().last().unwrap(),
                    ));
                    hook.release.notify_one();
                    let usage = received.recv().await.unwrap();
                    session.checkout(branch_b).unwrap();
                    observer(pi_rs::Notification::Committed(
                        session.records().last().unwrap(),
                    ));
                    usage.apply(&mut session, &mut observer).unwrap();
                    return branch_b;
                }

                processor.active.lock().unwrap().token = None;
                let progressed = session.head();
                drop(session);
                hook.release.notify_one();
                let usage = received.recv().await.unwrap();
                assert!(matches!(usage, AgentInput::AppendUsage { .. }));

                // Checkout happens after the write is queued and before the
                // idle owner opens the journal. It never updates the worker snapshot.
                let mut selected = args.open_session().unwrap();
                match change {
                    Change::Append => {}
                    Change::SameHead => selected.checkout(progressed).unwrap(),
                    Change::Checkout => selected.checkout(branch_b).unwrap(),
                    Change::RoundTrip => {
                        selected.checkout(branch_b).unwrap();
                        selected.checkout(progressed).unwrap();
                    }
                    Change::ObservedCheckout => unreachable!(),
                }
                let head = selected.head();
                drop(selected);
                super::super::apply_idle_inputs(&args, &processor.snapshot, [usage]).unwrap();
                head
            };
            let ((), head) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(processing, settle)
            })
            .await
            .unwrap();

            assert!(matches!(received.try_recv(), Ok(AgentInput::Message(_))));
            let result = hook.result.lock().unwrap().take().unwrap();
            let journal = Session::snapshot(&args.session).unwrap();
            if matches!(
                change,
                Change::Checkout | Change::RoundTrip | Change::ObservedCheckout
            ) {
                assert_eq!(result.unwrap_err(), Error::Cancelled.to_string());
                assert_eq!(journal.head(), head);
                assert!(
                    !journal
                        .records()
                        .iter()
                        .any(|entry| matches!(entry.event, pi_rs::Event::UsageRecorded { .. }))
                );
            } else {
                result.unwrap();
                let entry = journal.records().last().unwrap();
                assert!(matches!(entry.event, pi_rs::Event::UsageRecorded { .. }));
                assert_eq!(entry.parent, Some(head));
            }
        }
    }
}
