//! Prepare queue submissions in order without blocking cancellation or extension UI replies.
#[path = "mode_coordinator.rs"]
mod mode_coordinator;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_rs::{
    ActiveExtensionCommandAdmission, AgentInput, CancellationToken, CommandDispatchError, Error,
    Event, ExtensionStates, InputEvent, InputKind, InputSource, QueueMode, QueuedInput,
    QueuedMessage, Record, RegisteredCommand, Registry, Result, Session,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::{
    ActiveModelRun, ControlState, Request, RpcPromptPreflight, RpcQueuedPrompt, RpcSelectionHooks,
    SessionSnapshot, control_response, output, respond_to_read,
};
use crate::process::{RpcModelRun, RpcPhase};

pub(super) struct PendingActiveInput {
    run: ActiveModelRun,
    admission: Result<ActiveExtensionCommandAdmission>,
    command: RegisteredCommand,
    arguments: String,
}

#[derive(Default)]
pub(super) struct RpcCommands {
    stopping: CancellationToken,
    tasks: Mutex<JoinSet<()>>,
}

impl RpcCommands {
    fn spawn(
        &self,
        runtime: &tokio::runtime::Handle,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        let mut tasks = self.tasks.lock().expect("RPC commands");
        if self.stopping.is_cancelled() {
            return Err(Error::Cancelled);
        }
        while tasks.try_join_next().is_some() {}
        tasks.spawn_on(task, runtime);
        Ok(())
    }

    pub(super) fn stop_callbacks(&self) {
        self.stopping.cancel();
    }

    pub(super) async fn drain(&self) {
        self.stop_callbacks();
        let mut tasks = std::mem::take(&mut *self.tasks.lock().expect("RPC commands"));
        while tasks.join_next().await.is_some() {}
    }
}

type JournalReply = oneshot::Receiver<Result<()>>;

pub(super) struct Processor {
    pub inputs: mpsc::Sender<AgentInput>,
    pub active: Arc<Mutex<ControlState>>,
    pub snapshot: Arc<Mutex<SessionSnapshot>>,
    pub resources: Arc<Mutex<crate::resources::Resources>>,
    pub resources_ready: tokio::sync::watch::Receiver<bool>,
    pub command_catalog: Arc<Mutex<Value>>,
    pub command_slots: Arc<tokio::sync::Semaphore>,
    pub(super) rpc_commands: Arc<RpcCommands>,
    pub(super) mode_coordinator: ModeCoordinator,
    pub registry: Registry,
    pub lifecycle_timeout: Duration,
    pub(super) rpc_selection_hooks: Option<RpcSelectionHooks>,
    pub trace: bool,
}

// RPC commands and the queue dispatcher can prepare input simultaneously.
// Each hook batch watches the same branch snapshot it uses for extension state.
#[derive(Default)]
pub(super) struct InputUsageWatch(Vec<InputUsageBatch>);

impl InputUsageWatch {
    fn push(&mut self, batch: InputUsageBatch) {
        self.0.retain(|pending| !pending.scope.is_cancelled());
        if !batch.scope.is_cancelled() {
            self.0.push(batch);
        }
    }

    pub(super) fn refresh(&self, session: &Session) {
        for batch in &self.0 {
            batch.refresh(session);
        }
    }

    pub(super) fn observe(&self, records: &[Record], record: &Record) {
        for batch in &self.0 {
            batch.observe(records, record);
        }
    }
}

struct InputUsageBatch {
    session_id: Uuid,
    anchor: Arc<Record>,
    scope: CancellationToken,
}

impl InputUsageBatch {
    fn refresh(&self, session: &Session) {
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

    fn observe(&self, records: &[Record], record: &Record) {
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

#[derive(Default)]
pub(super) struct ModeCoordinator(Mutex<Option<mode_coordinator::Coordinator>>);

#[derive(serde::Deserialize, Default)]
pub(super) struct ClearQueue {
    id: Option<Value>,
    read_before: Option<PreClearReads>,
    #[serde(skip)]
    pub phase: Option<Arc<RpcPhase>>,
}

#[derive(Clone, serde::Deserialize)]
struct PreClearReads {
    requests: Vec<Value>,
    path: std::path::PathBuf,
    context_window: Option<u32>,
    state: Value,
    thinking_levels: Option<Vec<String>>,
}

impl ClearQueue {
    fn respond(self, reads: Option<Vec<Result<Value>>>, result: Result<Vec<QueuedMessage>>) {
        if let Some(before) = self.read_before {
            let mut reads = reads.into_iter().flatten();
            for request in before.requests {
                let result = reads.next().unwrap_or_else(|| {
                    Err(Error::Config("session read did not reach the journal owner".into()))
                });
                respond_to_read(&request, result);
            }
        }
        control_response("clear_queue", self.id, result.map(clear_payload));
    }
}

enum Work {
    Request(Box<(Request, Option<PendingActiveInput>)>),
    IdleClear(oneshot::Sender<oneshot::Sender<()>>),
    ActiveClear(Box<ClearQueue>, oneshot::Sender<()>),
}

pub(super) struct Dispatcher {
    requests: mpsc::Sender<(Work, Arc<()>)>,
    pending: Arc<()>,
}

impl Dispatcher {
    pub fn start(
        processor: &Arc<Processor>,
        runtime: &tokio::runtime::Handle,
    ) -> (Self, tokio::task::JoinHandle<()>) {
        let (requests, queue) = mpsc::channel(32);
        let task = runtime.spawn(processor.clone().run(queue));
        (
            Self {
                requests,
                pending: Arc::new(()),
            },
            task,
        )
    }

    pub fn has_pending(&self) -> bool {
        // The reader can use the direct path once the processor finishes
        // the last control submitted to it.
        Arc::strong_count(&self.pending) > 1
    }

    pub fn submit(&self, request: Request, active_input: Option<PendingActiveInput>) {
        let work = Work::Request(Box::new((request, active_input)));
        if let Err(error) = self.requests.try_send((work, self.pending.clone()))
            && let (Work::Request(input), _) = error.into_inner()
        {
            let (request, _) = *input;
            reject(request);
        }
    }

    pub fn submit_clear(
        &self,
        commands: &mpsc::Sender<Request>,
        clear: ClearQueue,
        idle: bool,
    ) {
        // Reserve both slots so a rejected clear leaves neither FIFO waiting.
        let (Ok(command), Ok(work)) = (commands.try_reserve(), self.requests.try_reserve()) else {
            reject(Request::ClearQueue(clear));
            return;
        };
        let item = if idle && clear.read_before.is_none() {
            let (ready, wait) = oneshot::channel();
            command.send(Request::IdleClearQueue { id: clear.id, ready: wait });
            Work::IdleClear(ready)
        } else {
            // The input lane orders the clear with earlier queue controls.
            // Reserve the journal owner through the clear even if the run
            // settles before those controls reach it.
            let (ready, wait) = oneshot::channel();
            command.send(Request::WaitForQueueClear { ready: wait });
            Work::ActiveClear(Box::new(clear), ready)
        };
        work.send((item, self.pending.clone()));
    }
}

impl Processor {
    async fn run(self: Arc<Self>, mut requests: mpsc::Receiver<(Work, Arc<()>)>) {
        while let Some((work, _pending)) = requests.recv().await {
            match work {
                Work::Request(input) => {
                    let (request, active_input) = *input;
                    self.handle(request, active_input).await;
                }
                Work::IdleClear(ready) => {
                    let (applied, wait) = oneshot::channel();
                    if ready.send(applied).is_ok() {
                        let _ = wait.await;
                    }
                }
                Work::ActiveClear(clear, ready) => {
                    self.clear(*clear);
                    let _ = ready.send(());
                }
            }
        }
    }

    pub async fn handle(&self, request: Request, active_input: Option<PendingActiveInput>) {
        let steering = matches!(&request, Request::Steer { .. });
        let source = match &request {
            Request::Steer { source, .. } => *source,
            _ => None,
        };
        match request {
            Request::Steer {
                content, images, ..
            }
            | Request::Followup { content, images } => {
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
                    if let Some(active_input) = active_input {
                        let replies = self
                            .dispatch_active_input(active_input, false)
                            .await
                            .map_err(CommandDispatchError::into_error)?;
                        return wait_for_journal(replies).await;
                    }
                    if let Some(message) = self
                        .prepare(message, source.unwrap_or(InputSource::Interactive))
                        .await?
                    {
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
                preflight,
                ..
            } => match self.prepare(message, InputSource::Rpc).await {
                Ok(Some(message)) => self.queue_rpc(message, command, id, preflight),
                Ok(None) => control_response(&command, id, Ok(json!({"disposition":"handled"}))),
                Err(error) => control_response(&command, id, Err(error)),
            },
            Request::ClearQueue(clear) => self.clear(clear),
            Request::SetSessionName { name, id } => self.rename(name, id),
            Request::SetSessionLabel { target, label, id } => self.set_label(target, label, id),
            Request::SetQueueMode { kind, mode, id } => self.set_mode(kind, mode, id),
            _ => unreachable!("only queue requests are routed to this task"),
        }
    }

    pub(super) fn admit_interactive_command(
        &self,
        request: &Request,
    ) -> Option<PendingActiveInput> {
        let (Request::Steer {
            content, images, ..
        }
        | Request::Followup { content, images }) = request
        else {
            return None;
        };
        // Use the trimmed text only for lookup. Queue the original draft on a miss.
        let content = content.trim_matches(crate::resources::is_prompt_space);
        if !images.is_empty() || !content.starts_with('/') {
            return None;
        }
        let run = self
            .active
            .lock()
            .expect("worker control")
            .interactive_model_run()?
            .clone();
        let admission = run.scope.admit(run.id);
        let (command, arguments) = self.registry.resolve_extension_command(content)?;
        self.registry
            .command_accepts_active_input(&command)
            .then(|| PendingActiveInput {
                run,
                admission,
                command,
                arguments: arguments.into(),
            })
    }

    pub(super) fn start_command(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        submitted: RpcModelRun,
        content: &str,
        streaming_kind: Option<InputKind>,
        id: Option<Value>,
    ) -> Result<()> {
        let unavailable = || {
            Error::Config(
                if streaming_kind.is_some() {
                    "an extension command cannot be queued"
                } else {
                    crate::rpc::STREAMING_BEHAVIOR_REQUIRED
                }
                .into(),
            )
        };
        if submitted.generation == 0 {
            return Err(unavailable());
        }
        let run = self
            .active
            .lock()
            .expect("worker control")
            .rpc_model_run(submitted.generation)
            .cloned()
            .ok_or_else(|| Error::Config(MODEL_RUN_SETTLED.into()))?;
        let admission = run.scope.admit(run.id)?;
        let (command, arguments) = self
            .registry
            .resolve_extension_command(content)
            .ok_or_else(unavailable)?;
        let active_input = self.registry.command_accepts_active_input(&command);
        // A prompt captured during preflight cannot acquire broader permissions
        // just because the worker reads it after the start hooks finish.
        if !submitted.started && !active_input {
            return Err(unavailable());
        }
        let slot = self
            .command_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Config("too many active extension commands".into()))?;
        let processor = self.clone();
        let arguments = arguments.to_owned();
        self.rpc_commands.spawn(runtime, async move {
            let _slot = slot;
            if let Some(result) = processor
                .rpc_command_response(run, admission, command, arguments, active_input)
                .await
            {
                control_response("prompt", id, result);
            }
        })
    }

    async fn rpc_command_response(
        &self,
        run: ActiveModelRun,
        admission: ActiveExtensionCommandAdmission,
        command: RegisteredCommand,
        arguments: String,
        active_input: bool,
    ) -> Option<Result<Value>> {
        let invocation = command.invocation_name.clone();
        let _cancel_on_drop = admission.cancellation().clone().drop_guard();
        let dispatch = async {
            if active_input {
                self.dispatch_active_input(
                    PendingActiveInput {
                        run,
                        admission: Ok(admission),
                        command,
                        arguments,
                    },
                    true,
                )
                .await
            } else {
                self.dispatch_rpc_command(run, admission, command, arguments)
                    .await
            }
        };
        // Dispatch returns the journal receivers in the same poll that sends
        // the inputs. Shutdown only cancels work before that handoff. Dropping
        // the admission guard then stops the blocking callback, and the parent
        // reports the missing reply after the worker exits.
        let dispatched = tokio::select! {
            biased;
            _ = self.rpc_commands.stopping.cancelled() => return None,
            result = dispatch => result,
        };
        let result = match dispatched {
            Ok(replies) => wait_for_journal(replies).await,
            Err(CommandDispatchError::Callback { id, message }) => {
                output(json!({
                    "type":"extension_error", "extension":id,
                    "extensionPath":format!("command:{invocation}"), "event":"command",
                    "message":message
                }));
                Ok(())
            }
            Err(error) => Err(error.into_error()),
        };
        Some(result.map(|()| json!({"disposition":"handled"})))
    }

    async fn dispatch_rpc_command(
        &self,
        run: ActiveModelRun,
        admission: ActiveExtensionCommandAdmission,
        command: RegisteredCommand,
        arguments: String,
    ) -> std::result::Result<Vec<JournalReply>, CommandDispatchError> {
        let snapshot = self.snapshot.clone();
        let registry = self.registry.clone();
        let control = self.active.clone();
        let callback_run = run.clone();
        let callback_admission = admission.clone();
        let command = tokio::task::spawn_blocking(move || {
            let records = snapshot.lock().expect("session snapshot").records.clone();
            let previous = Session::from_records(records)?
                .extension_states()
                .remove(&command.extension_id);
            registry.active_extension_command(
                &command,
                &arguments,
                callback_admission,
                previous,
                || {
                    control
                        .lock()
                        .expect("worker control")
                        .command_run_is_active(&callback_run)
                },
            )
        })
        .await
        .map_err(|error| Error::Session(format!("extension command task failed: {error}")))??;
        let Some(command) = command else {
            return Ok(Vec::new());
        };
        let (reply, receiver) = oneshot::channel();
        {
            let state = self.active.lock().expect("worker control");
            check_command_dispatch(&state, &run, &admission)?;
            self.inputs
                .try_send(AgentInput::ApplyExtensionCommand { command, reply })
                .map_err(|_| queue_full())?;
        }
        Ok(vec![receiver])
    }

    async fn dispatch_active_input(
        &self,
        pending: PendingActiveInput,
        rpc: bool,
    ) -> std::result::Result<Vec<JournalReply>, CommandDispatchError> {
        let PendingActiveInput {
            run,
            admission,
            command,
            arguments,
        } = pending;
        let admission = admission?;
        let cancellation = admission.cancellation();
        let input_scope = {
            let state = self.active.lock().expect("worker control");
            check_command_dispatch(&state, &run, &admission)?;
            state.agent_input_scope.clone().ok_or_else(settled)?
        };
        let usage = input_scope.child_token();
        let _usage_scope = usage.clone().drop_guard();
        let snapshot = self.snapshot.clone();
        let registry = self.registry.clone();
        let control = self.active.clone();
        let callback_run = run.clone();
        let callback_admission = admission.clone();
        let callback_usage = usage.clone();
        let callback = tokio::task::spawn_blocking(move || {
            let (session_id, managed, states) = Self::input_hook_snapshot(&snapshot, &callback_usage)?;
            check_command_dispatch(
                &control.lock().expect("worker control"),
                &callback_run,
                &callback_admission,
            )?;
            let events = registry
                .dispatch_active_input_command(
                    &command,
                    &arguments,
                    &states,
                    rpc,
                    rpc.then(|| callback_admission.cancellation()),
                )?
                .ok_or_else(|| {
                    Error::Config("extension command does not accept active user input".into())
                })?;
            Ok::<_, CommandDispatchError>((events, session_id, managed, states))
        });
        let (events, session_id, managed, states) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled.into()),
            _ = input_scope.cancelled() => return Err(settled().into()),
            result = tokio::time::timeout(self.lifecycle_timeout, callback) => result
                .map_err(|_| Error::Config("active input command timed out".into()))?
                .map_err(|error| Error::Config(format!("active input command failed: {error}")))??,
        };
        let mut submissions = Vec::with_capacity(events.len());
        for event in events {
            admission.check()?;
            if !self
                .active
                .lock()
                .expect("worker control")
                .command_run_is_active(&run)
            {
                return Err(settled().into());
            }
            let kind = event.streaming_behavior.expect("active command delivery");
            let prepare = async {
                if managed {
                    self.registry.prepare_input(event, &states).await
                } else {
                    self.prepare_queued_input(event, &states, session_id, &input_scope, &usage)
                        .await
                }
            };
            let prepared = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(Error::Cancelled.into()),
                _ = input_scope.cancelled() => return Err(settled().into()),
                result = tokio::time::timeout(self.lifecycle_timeout, prepare) => result
                    .map_err(|_| Error::Config("active extension input preparation timed out".into()))??,
            };
            if let Some(input) = prepared {
                let message = QueuedMessage {
                    input: QueuedInput {
                        id: Uuid::new_v4(),
                        kind,
                        content: input.text,
                    },
                    images: input.images,
                };
                message.validate()?;
                submissions.push(message);
            }
        }
        let state = self.active.lock().expect("worker control");
        check_command_dispatch(&state, &run, &admission)?;
        if submissions.is_empty() {
            return if self.inputs.is_closed() {
                Err(queue_full().into())
            } else {
                Ok(Vec::new())
            };
        }
        let reply = admission
            .try_enqueue_user_inputs(&self.inputs, submissions)
            .ok_or_else(queue_full)?;
        Ok(vec![reply])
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
            let (session_id, managed, states) = Self::input_hook_snapshot(&self.snapshot, &usage)?;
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
        snapshot: &Mutex<SessionSnapshot>,
        usage: &CancellationToken,
    ) -> Result<(Uuid, bool, ExtensionStates)> {
        let records = {
            let mut snapshot = snapshot.lock().expect("session snapshot");
            let batch = InputUsageBatch {
                session_id: snapshot.session_id(),
                anchor: snapshot
                    .share_records
                    .last()
                    .expect("session header")
                    .clone(),
                scope: usage.clone(),
            };
            snapshot
                .input_usage
                .get_or_insert_with(InputUsageWatch::default)
                .push(batch);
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

    fn queue_rpc(
        &self,
        message: QueuedMessage,
        command: String,
        id: Option<Value>,
        preflight: Option<Arc<RpcPromptPreflight>>,
    ) {
        let input_id = message.input.id;
        let tracked = preflight.is_some();
        let (reply, receiver) = oneshot::channel();
        let delivery = {
            let mut state = self.active.lock().expect("worker control");
            let idle_when_prepared = state.token.is_none() && state.queued == 0;
            self.inputs
                .try_send(AgentInput::Enqueue { message, reply })
                .map(|()| {
                    if let Some(preflight) = preflight {
                        state.rpc_queued_prompts.insert(
                            input_id,
                            RpcQueuedPrompt {
                                preflight,
                                id: id.clone(),
                                idle_when_prepared,
                            },
                        );
                    }
                })
        };
        if delivery.is_err() {
            control_response(&command, id, Err(queue_full()));
            return;
        }
        let active = self.active.clone();
        tokio::spawn(async move {
            let result = receiver
                .await
                .map_err(|_| channel_closed())
                .and_then(|result| result)
                .map(|()| json!({"disposition":"queued"}));
            if !tracked
                || active
                    .lock()
                    .expect("worker control")
                    .rpc_queued_prompts
                    .remove(&input_id)
                    .is_some()
            {
                control_response(&command, id, result);
            }
        });
    }

    fn clear(&self, clear: ClearQueue) {
        let (reply, receiver) = oneshot::channel();
        let (input, reads) = if let Some(before) = clear.read_before.clone() {
            let (send, receive) = oneshot::channel();
            let phase = clear.phase.clone();
            let catalog = self.command_catalog.clone();
            let read = Box::new(move |session: &Session| {
                let mut state = before.state;
                if let Some(phase) = phase {
                    let busy = phase.snapshot().1 != 0;
                    let compacting = busy && state["isCompacting"] == true;
                    state["isCompacting"] = json!(compacting);
                    state["isStreaming"] = json!(busy && !compacting);
                }
                let reads = before
                    .requests
                    .iter()
                    .map(|request| match request["type"].as_str() {
                        Some("get_commands") => Ok(catalog.lock().expect("command catalog").clone()),
                        Some("get_available_thinking_levels") => {
                            let levels = before.thinking_levels.as_ref().ok_or_else(|| {
                                Error::Config("thinking levels require discovery".into())
                            })?;
                            Ok(json!({"levels":levels}))
                        }
                        _ => crate::rpc::snapshot_response(
                            request,
                            session,
                            &before.path,
                            before.context_window,
                            state.clone(),
                        ),
                    })
                    .collect();
                let _ = send.send(reads);
            });
            (AgentInput::ClearQueueWithRead { read, reply }, Some(receive))
        } else {
            (AgentInput::ClearQueue { reply }, None)
        };
        let delivery = {
            // Keep clear ordered with active command batch admission.
            let _state = self.active.lock().expect("worker control");
            self.inputs.try_send(input)
        };
        if delivery.is_err() {
            clear.respond(None, Err(queue_full()));
            return;
        }
        tokio::spawn(async move {
            let result = receiver
                .await
                .map_err(|_| channel_closed())
                .and_then(|result| result);
            let reads = match reads {
                Some(reads) => reads.await.ok(),
                None => None,
            };
            clear.respond(reads, result);
        });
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
                                AgentInput::request_usage(
                                    inputs,
                                    usage,
                                    Some(session_id),
                                    &scope,
                                    None,
                                )
                                .await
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

    fn set_mode(&self, kind: InputKind, mode: QueueMode, id: Option<Value>) {
        if id
            .as_ref()
            .is_some_and(|id| id.get("_rpc_mode_token").is_some())
        {
            let mut slot = self
                .mode_coordinator
                .0
                .lock()
                .expect("RPC mode coordinator");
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

fn reject(request: Request) {
    match request {
        Request::QueueInput { command, id, .. } => {
            control_response(&command, id, Err(queue_full()))
        }
        Request::ClearQueue(clear) => clear.respond(None, Err(queue_full())),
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

async fn wait_for_journal(replies: Vec<JournalReply>) -> Result<()> {
    let mut result = Ok(());
    for reply in replies {
        let written = reply
            .await
            .map_err(|_| channel_closed())
            .and_then(|result| result);
        result = result.and(written);
    }
    result
}

fn check_command_dispatch(
    state: &ControlState,
    run: &ActiveModelRun,
    admission: &ActiveExtensionCommandAdmission,
) -> Result<()> {
    // A cancelled run can also have settled while the callback was returning.
    admission.check()?;
    if !state.command_run_is_active(run) {
        return Err(settled());
    }
    Ok(())
}

fn queue_full() -> Error {
    Error::Config("queue control channel is full or closed".into())
}

const MODEL_RUN_SETTLED: &str = "extension command's model run has settled";

fn settled() -> Error {
    Error::Session(MODEL_RUN_SETTLED.into())
}

pub(super) fn channel_closed() -> Error {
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

    struct ProbeCommand;

    #[async_trait::async_trait]
    impl pi_rs::Extension for ProbeCommand {
        fn id(&self) -> &str {
            "probe"
        }

        fn command_names(&self) -> Vec<&str> {
            vec!["probe", "probe-input"]
        }

        fn command_accepts_active_input(&self, name: &str) -> bool {
            name == "probe-input"
        }

        fn command_effects(
            &self,
            name: &str,
            arguments: &str,
            _: Option<&pi_rs::ExtensionState>,
        ) -> pi_rs::ExtensionResult<pi_rs::ExtensionCommandEffects> {
            assert_eq!(arguments, "current");
            let actions = if name == "probe-input" {
                [arguments, "next"]
                    .into_iter()
                    .map(|text| pi_rs::ExtensionCommandAction::SendUserMessage {
                        message: pi_rs::ExtensionUserMessage {
                            content: pi_rs::ContextContent::Text(text.into()),
                            deliver_as: Some(pi_rs::UserMessageDelivery::Steer),
                        },
                    })
                    .collect()
            } else {
                vec![pi_rs::ExtensionCommandAction::Entry {
                    entry: pi_rs::CustomEntry {
                        custom_type: "probe".into(),
                        data: None,
                    },
                }]
            };
            Ok(pi_rs::ExtensionCommandEffects {
                state: None,
                actions,
            })
        }
    }

    fn probe_processor(
        session: &Session,
        control: ControlState,
    ) -> (Arc<Processor>, mpsc::Receiver<AgentInput>) {
        let mut registry = Registry::default();
        registry.register(Arc::new(ProbeCommand)).unwrap();
        let (inputs, receive) = mpsc::channel(2);
        let processor = Arc::new(Processor {
            inputs,
            active: Arc::new(Mutex::new(control)),
            snapshot: Arc::new(Mutex::new(SessionSnapshot::new(
                session.records().to_vec(),
                false,
            ))),
            resources: Arc::default(),
            resources_ready: tokio::sync::watch::channel(true).1,
            command_catalog: Arc::default(),
            command_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            rpc_commands: Arc::default(),
            mode_coordinator: ModeCoordinator::default(),
            registry,
            lifecycle_timeout: Duration::from_secs(5),
            rpc_selection_hooks: None,
            trace: false,
        });
        (processor, receive)
    }

    #[test]
    fn idle_clear_and_configure_use_one_request_fifo() {
        for clear_first in [true, false] {
            let (commands, mut requests) = mpsc::channel(2);
            let (jobs, _pending) = mpsc::channel(1);
            let work = Dispatcher {
                requests: jobs,
                pending: Arc::new(()),
            };
            let configure = Request::Configure {
                model: "fixture-model".into(),
                relay_model_override: None,
                thinking: None,
                reported_thinking: false,
                reported_reasoning: None,
                session: "second.jsonl".into(),
            };
            if clear_first {
                work.submit_clear(&commands, ClearQueue::default(), true);
                assert!(commands.try_send(configure).is_ok());
            } else {
                assert!(commands.try_send(configure).is_ok());
                work.submit_clear(&commands, ClearQueue::default(), true);
            }
            let first = requests.try_recv().unwrap();
            let second = requests.try_recv().unwrap();
            let (clear, configure) = if clear_first {
                (first, second)
            } else {
                (second, first)
            };
            assert!(matches!(clear, Request::IdleClearQueue { .. }));
            assert!(matches!(configure, Request::Configure { .. }));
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
            inputs: mpsc::channel(1).0,
            active: Default::default(),
            snapshot: Arc::new(Mutex::new(SessionSnapshot::from_session(&session, false))),
            resources: Arc::new(Mutex::new(resources)),
            resources_ready,
            command_catalog: Arc::default(),
            command_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            rpc_commands: Arc::default(),
            mode_coordinator: ModeCoordinator::default(),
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
                inputs,
                active: Arc::new(Mutex::new(ControlState {
                    token: Some(pi_rs::CancellationToken::new()),
                    ..ControlState::default()
                })),
                snapshot: Arc::new(Mutex::new(SessionSnapshot::from_session(&session, false))),
                resources: Default::default(),
                resources_ready,
                command_catalog: Arc::default(),
                command_slots: Arc::new(tokio::sync::Semaphore::new(1)),
                rpc_commands: Arc::default(),
                mode_coordinator: ModeCoordinator::default(),
                registry,
                lifecycle_timeout: Duration::from_secs(5),
                rpc_selection_hooks: None,
                trace: false,
            };
            let processing = processor.handle(
                Request::Steer {
                    content: "while working".into(),
                    images: Vec::new(),
                    source: None,
                },
                None,
            );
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
                let mut resume_inputs = super::super::ResumeInputs::default();
                super::super::apply_idle_inputs(
                    &args,
                    &processor.snapshot,
                    &processor.active,
                    [usage],
                    &mut resume_inputs,
                    None,
                )
                .unwrap();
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

    #[test]
    fn overlapping_input_usage_watches_are_cancelled_on_checkout() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let initial = session.head();
        session.set_name("Before checkout").unwrap();
        let (processor, _received) = probe_processor(&session, ControlState::default());
        let first = CancellationToken::new();
        let second = CancellationToken::new();
        Processor::input_hook_snapshot(&processor.snapshot, &first).unwrap();
        Processor::input_hook_snapshot(&processor.snapshot, &second).unwrap();

        session.set_name("Same branch").unwrap();
        super::super::refresh_snapshot(&processor.snapshot, &session);
        assert!(!first.is_cancelled());
        assert!(!second.is_cancelled());

        session.checkout(initial).unwrap();
        super::super::refresh_snapshot(&processor.snapshot, &session);
        assert!(first.is_cancelled());
        assert!(second.is_cancelled());

        let next = CancellationToken::new();
        Processor::input_hook_snapshot(&processor.snapshot, &next).unwrap();
        session.set_name("New branch").unwrap();
        super::super::refresh_snapshot(&processor.snapshot, &session);
        assert!(!next.is_cancelled());
    }

    #[tokio::test]
    async fn idle_clear_follows_enqueue_waiting_for_its_journal_reply() {
        use std::sync::atomic::Ordering;

        let root = tempfile::tempdir().unwrap();
        let mut args = <super::super::Cli as clap::Parser>::parse_from(["pi"]);
        args.session = root.path().join("session.jsonl");
        let session = Session::open(&args.session).unwrap();
        let (processor, mut queued) = probe_processor(
            &session,
            ControlState {
                token: Some(CancellationToken::new()),
                ..Default::default()
            },
        );
        drop(session);
        let preflight = Arc::new(RpcPromptPreflight::new(Some(1)));
        let message = |content: &str| QueuedMessage {
            input: QueuedInput {
                id: Uuid::new_v4(),
                kind: InputKind::FollowUp,
                content: content.into(),
            },
            images: vec![],
        };
        let concurrent = message("concurrent prompt");
        let concurrent_id = concurrent.input.id;
        // Submit the concurrent hook's prepared input while the first hook
        // still owns the journal. Leave the enqueue and its reply untouched.
        processor.queue_rpc(concurrent, "prompt".into(), None, Some(preflight.clone()));
        assert_eq!(queued.len(), 1);

        processor.active.lock().unwrap().token = None;
        preflight.handled.store(true, Ordering::Release);

        let (commands, mut requests) = mpsc::channel(1);
        let (work, dispatch) = Dispatcher::start(&processor, &tokio::runtime::Handle::current());
        work.submit_clear(&commands, ClearQueue::default(), true);
        let fresh = message("after clear");
        let fresh_id = fresh.input.id;
        work.submit(
            Request::QueueInput {
                message: fresh,
                command: "follow_up".into(),
                id: None,
                prompt_operation: None,
                preflight: None,
            },
            None,
        );
        work.submit(
            Request::Followup {
                content: "start after clear".into(),
                images: vec![],
            },
            None,
        );
        let Request::IdleClearQueue { ready, .. } = requests.try_recv().unwrap() else {
            panic!("idle clear must use the request FIFO");
        };
        let mut resume_inputs = super::super::ResumeInputs::default();
        let mut pending_trigger = None;
        let result = super::super::clear_idle_queue(
            &args,
            &processor.snapshot,
            &processor.active,
            super::super::IdleQueue {
                queued: &mut queued,
                resume_inputs: &mut resume_inputs,
                pending_trigger: &mut pending_trigger,
            },
            ready,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(result["followUp"], json!(["concurrent prompt"]));

        drop(work);
        dispatch.await.unwrap();
        let fresh = queued.try_recv().unwrap();
        let start = queued.try_recv().unwrap();
        let AgentInput::Message(start_message) = &start else {
            panic!("interactive follow-up should request an automatic start");
        };
        let start_id = start_message.input.id;
        assert_eq!(
            super::super::apply_idle_inputs(
                &args,
                &processor.snapshot,
                &processor.active,
                [fresh, start],
                &mut resume_inputs,
                None,
            )
            .unwrap(),
            (true, None)
        );
        assert_eq!(
            resume_inputs.ids,
            [concurrent_id, start_id].into_iter().collect()
        );
        let session = Session::snapshot(&args.session).unwrap();
        assert!(session.records().iter().any(|record| {
            matches!(&record.event, pi_rs::Event::InputQueueCleared { ids } if ids == &[concurrent_id])
        }));
        let queued: Vec<_> = session
            .queued_inputs()
            .into_iter()
            .map(|message| message.input.id)
            .collect();
        assert_eq!(queued, [fresh_id, start_id]);
    }

    fn session_with_follow_up(path: &std::path::Path) -> Session {
        let mut session = Session::open(path).unwrap();
        AgentInput::from(QueuedInput {
            id: Uuid::new_v4(),
            kind: InputKind::FollowUp,
            content: "already queued".into(),
        })
        .apply(&mut session, &mut |_| {})
        .unwrap();
        session
    }

    #[tokio::test]
    async fn idle_clear_drains_past_a_rejected_label() {
        for ready_on_entry in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut args = <super::super::Cli as clap::Parser>::parse_from(["pi"]);
            args.session = root.path().join("session.jsonl");
            let session = session_with_follow_up(&args.session);
            let (processor, mut queued) = probe_processor(&session, ControlState::default());
            drop(session);

            let (label, mut label_result) = oneshot::channel();
            let (enqueue, mut enqueue_result) = oneshot::channel();
            assert!(
                processor
                    .inputs
                    .try_send(AgentInput::SetSessionLabel {
                        target: u64::MAX,
                        label: Some("missing record".into()),
                        reply: label,
                    })
                    .is_ok()
            );
            assert!(
                processor
                    .inputs
                    .try_send(AgentInput::Enqueue {
                        message: QueuedInput {
                            id: Uuid::new_v4(),
                            kind: InputKind::FollowUp,
                            content: "after rejected label".into(),
                        }
                        .into(),
                        reply: enqueue,
                    })
                    .is_ok()
            );

            let (reserve, ready) = oneshot::channel();
            let (applied, mut completion) = oneshot::channel();
            let stop = CancellationToken::new();
            let mut resume_inputs = super::super::ResumeInputs::default();
            let mut pending_trigger = None;
            let clear = super::super::clear_idle_queue(
                &args,
                &processor.snapshot,
                &processor.active,
                super::super::IdleQueue {
                    queued: &mut queued,
                    resume_inputs: &mut resume_inputs,
                    pending_trigger: &mut pending_trigger,
                },
                ready,
                &stop,
            );
            tokio::pin!(clear);
            let mut assert_replies = || {
                assert!(
                    label_result
                        .try_recv()
                        .unwrap()
                        .unwrap_err()
                        .to_string()
                        .contains("invalid label target")
                );
                enqueue_result.try_recv().unwrap().unwrap();
            };
            // Exercise both the drain during the wait and the final drain
            // after the dispatcher has reached its reservation.
            if !ready_on_entry {
                assert!(futures_util::poll!(clear.as_mut()).is_pending());
                assert_replies();
            }
            reserve.send(applied).unwrap();
            let result = clear.await.unwrap();

            if ready_on_entry {
                assert_replies();
            }
            assert_eq!(
                result["followUp"],
                json!(["already queued", "after rejected label"])
            );
            completion.try_recv().unwrap();
            assert!(
                Session::snapshot(&args.session)
                    .unwrap()
                    .queued_inputs()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn idle_clear_releases_its_reservation_on_stop() {
        for ready_at_stop in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut args = <super::super::Cli as clap::Parser>::parse_from(["pi"]);
            args.session = root.path().join("session.jsonl");
            let session = session_with_follow_up(&args.session);
            let (processor, mut queued) = probe_processor(&session, ControlState::default());
            drop(session);
            let before = std::fs::read(&args.session).unwrap();

            let (reserve, ready) = oneshot::channel();
            let mut reserve = Some(reserve);
            let (applied, mut completion) = oneshot::channel();
            let stop = CancellationToken::new();
            let mut resume_inputs = super::super::ResumeInputs::default();
            let mut pending_trigger = None;
            {
                let clear = super::super::clear_idle_queue(
                    &args,
                    &processor.snapshot,
                    &processor.active,
                    super::super::IdleQueue {
                        queued: &mut queued,
                        resume_inputs: &mut resume_inputs,
                        pending_trigger: &mut pending_trigger,
                    },
                    ready,
                    &stop,
                );
                tokio::pin!(clear);
                assert!(futures_util::poll!(clear.as_mut()).is_pending());

                assert!(
                    processor
                        .inputs
                        .try_send(AgentInput::from(QueuedInput {
                            id: Uuid::new_v4(),
                            kind: InputKind::FollowUp,
                            content: "pending at stop".into(),
                        }))
                        .is_ok()
                );
                if ready_at_stop {
                    reserve.take().unwrap().send(applied).unwrap();
                }
                stop.cancel();
                assert!(matches!(
                    futures_util::poll!(clear.as_mut()),
                    std::task::Poll::Ready(Err(Error::Cancelled))
                ));
            }
            if let Some(reserve) = reserve {
                assert!(reserve.is_closed());
            } else {
                assert!(matches!(
                    completion.try_recv(),
                    Err(oneshot::error::TryRecvError::Closed)
                ));
            }
            assert_eq!(queued.len(), 1);
            assert_eq!(std::fs::read(&args.session).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn rpc_active_prompt_rejects_the_previous_run_in_the_same_operation() {
        let session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let phase = RpcPhase::create().unwrap();
        let operation = phase.begin();
        let cancel = pi_rs::CancellationToken::new();
        let scope = session.active_extension_command_scope(cancel.clone());
        let mut control = ControlState {
            rpc_operation: Some(operation),
            ..Default::default()
        };
        control.begin_model_run(Some(&phase), Uuid::new_v4(), scope.clone());
        phase.mark_model_run_started(phase.model_run().generation);
        // Capture the generation carried by a prompt before the worker reads it.
        let previous = phase.model_run();
        control.clear_model_run(Some(&phase));
        assert_eq!(phase.model_run().generation, 0);
        control.begin_model_run(Some(&phase), Uuid::new_v4(), scope);
        let preflight = phase.model_run();
        phase.mark_model_run_started(preflight.generation);
        let current = phase.model_run();
        assert_ne!(previous.generation, current.generation);
        assert_eq!(preflight.generation, current.generation);
        assert_eq!(phase.snapshot(), (operation, 1));

        let (processor, mut receive) = probe_processor(&session, control);
        let runtime = tokio::runtime::Handle::current();
        assert!(
            processor
                .start_command(&runtime, previous, "/probe stale", None, None)
                .is_err()
        );
        assert!(
            processor
                .start_command(&runtime, preflight, "/probe preflight", None, None)
                .is_err()
        );
        processor
            .start_command(&runtime, current, "/probe current", None, None)
            .unwrap();
        let input = tokio::time::timeout(Duration::from_secs(5), receive.recv())
            .await
            .unwrap()
            .unwrap();
        let AgentInput::ApplyExtensionCommand { reply, .. } = input else {
            panic!("expected current run's command effects");
        };
        reply.send(Ok(())).unwrap();

        let run = processor
            .active
            .lock()
            .unwrap()
            .rpc_model_run(current.generation)
            .unwrap()
            .clone();
        let admission = run.scope.admit(run.id).unwrap();
        let before_send = run.scope.admit(run.id).unwrap();
        let (command, _) = processor
            .registry
            .resolve_extension_command("/probe current")
            .unwrap();
        let response = {
            let processor = processor.clone();
            let run = run.clone();
            tokio::spawn(async move {
                processor
                    .rpc_command_response(run, admission, command, "current".into(), false)
                    .await
            })
        };
        let input = tokio::time::timeout(Duration::from_secs(5), receive.recv())
            .await
            .unwrap()
            .unwrap();
        let AgentInput::ApplyExtensionCommand { reply, .. } = input else {
            panic!("expected a second command");
        };
        // No yield between the journal acknowledgement and abort. The task
        // consumes the reply only after the originating run has stopped.
        reply.send(Ok(())).unwrap();
        cancel.cancel();
        {
            let mut state = processor.active.lock().unwrap();
            state.clear_model_run(Some(&phase));
            assert!(matches!(
                check_command_dispatch(&state, &run, &before_send),
                Err(Error::Cancelled)
            ));
        }
        assert_eq!(
            response.await.unwrap().unwrap().unwrap(),
            json!({"disposition":"handled"})
        );
    }

    #[tokio::test]
    async fn rpc_shutdown_drains_commands_already_received_by_the_journal_owner() {
        for (prompt, active_input, write_succeeds) in [
            ("/probe current", false, true),
            ("/probe-input current", true, true),
            ("/probe current", false, false),
        ] {
            let session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            let phase = RpcPhase::create().unwrap();
            let cancel = CancellationToken::new();
            let mut control = ControlState {
                token: Some(cancel.clone()),
                rpc_operation: Some(phase.begin()),
                ..Default::default()
            };
            control.set_agent_input_active(true);
            control.begin_model_run(
                Some(&phase),
                Uuid::new_v4(),
                session.active_extension_command_scope(cancel.clone()),
            );
            let run = control
                .rpc_model_run(phase.model_run().generation)
                .unwrap()
                .clone();
            let admission = run.scope.admit(run.id).unwrap();
            let (processor, mut receive) = probe_processor(&session, control);
            let (command, arguments) = processor
                .registry
                .resolve_extension_command(prompt)
                .unwrap();
            let arguments = arguments.to_owned();
            let (respond, mut response) = oneshot::channel();
            let commands = processor.rpc_commands.clone();
            commands
                .spawn(&tokio::runtime::Handle::current(), async move {
                    let result = processor
                        .rpc_command_response(run, admission, command, arguments, active_input)
                        .await;
                    let _ = respond.send(result);
                })
                .unwrap();
            let input = tokio::time::timeout(Duration::from_secs(5), receive.recv())
                .await
                .unwrap()
                .unwrap();
            let AgentInput::ApplyExtensionCommand { command, reply } = input else {
                panic!("unexpected journal input for {prompt}");
            };
            assert!(
                receive.is_empty(),
                "unexpected second journal input for {prompt}"
            );

            // The owner has taken the input but its write is still in progress
            // when the parent ends the shutdown grace period.
            commands.stop_callbacks();
            cancel.cancel();
            drop(receive);
            let drain = commands.drain();
            tokio::pin!(drain);
            tokio::select! {
                biased;
                _ = &mut drain => panic!("worker drained before the journal replied for {prompt}"),
                _ = std::future::ready(()) => {}
            }
            assert!(matches!(
                response.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));

            let written = if write_succeeds {
                Ok(())
            } else {
                Err(Error::Session("probe journal write failed".into()))
            };
            drop(command);
            assert!(
                reply.send(written).is_ok(),
                "{prompt} lost its journal receiver"
            );
            tokio::time::timeout(Duration::from_secs(5), drain)
                .await
                .expect("shutdown did not finish after the journal replied");
            let result = response.try_recv().unwrap().unwrap();
            if write_succeeds {
                assert_eq!(
                    result.unwrap(),
                    json!({"disposition":"handled"}),
                    "{prompt}"
                );
            } else {
                assert!(
                    matches!(result, Err(Error::Session(message)) if message == "probe journal write failed"),
                    "{prompt} did not return the journal error"
                );
            }
        }
    }
}
