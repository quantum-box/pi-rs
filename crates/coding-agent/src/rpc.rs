//! JSONL control over the same subprocess and journal as the terminal UI.
use std::collections::VecDeque;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

#[cfg(test)]
use pi_rs::JSON_DIAGNOSTIC_RETRY_LIMIT;
use pi_rs::{Error, Result, Session, json_syntax_diagnostic};
use serde_json::{Value, json};

#[cfg(test)]
use super::SelectionDiscovery;
use super::model_selection::{CycleCandidates, keeps_relay_catalog, restorable_catalog};
use super::{Cli, CompleteCatalog, Provider, interactive, process::Worker, sessions};

const CLEAR_STOPPED: &str = "worker stopped before processing clear_queue";
const SHUTDOWN_INPUT_GRACE: Duration = Duration::from_secs(5);

struct PreparedTransition {
    next: Cli,
    resume_id: Option<uuid::Uuid>,
}

enum TransitionPreparation {
    WaitingForCatalog,
    Running(mpsc::Receiver<Result<PreparedTransition>>),
}

impl TransitionPreparation {
    fn start(args: &Cli, path: Option<PathBuf>) -> Self {
        let mut next = args.clone();
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            let result = if let Some(path) = path {
                switch_session(&mut next, &path).map(Some)
            } else {
                prepare_new_session_draft(&mut next).map(|()| None)
            }
            .map(|resume_id| PreparedTransition { next, resume_id });
            let _ = sender.send(result);
        });
        Self::Running(receiver)
    }

    fn poll(&self) -> Option<Result<PreparedTransition>> {
        let Self::Running(receiver) = self else {
            return None;
        };
        match receiver.try_recv() {
            Ok(result) => Some(result),
            Err(mpsc::TryRecvError::Disconnected) => Some(Err(Error::Config(
                "session transition worker stopped".into(),
            ))),
            Err(mpsc::TryRecvError::Empty) => None,
        }
    }
}

pub(super) fn run(
    mut args: Cli,
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<()> {
    if args.command.is_some() {
        return Err(Error::Config("RPC accepts prompts through stdin".into()));
    }
    // Pi prepares positional messages at startup but does not submit them in
    // RPC mode. Keep stdin exclusively for RPC commands.
    args.prompt.clear();
    if let Some(parent) = args
        .session
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    // Validate and release the journal before starting any child process.
    let mut session = Session::open(&args.session)?;
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "a managed session must be opened by its host".into(),
        ));
    }
    if session.working_directory().is_none() {
        session.set_working_directory(&args.workspace)?;
    }
    let previous_warnings = args.settings.diagnostics().to_vec();
    for warning in super::backend::initialize_queue_modes(&mut session, &mut args)? {
        if !previous_warnings.contains(&warning) {
            eprintln!("{warning}");
        }
    }
    if let Some(name) = &args.name {
        session.set_name(name)?;
    }
    drop(session);
    let reported_settings = args.settings.diagnostics().to_vec();
    interactive::restore_workspace_cancellable(&mut args, &cancelled)?;
    args.load_selected_llama_chat_catalog(super::operation_models::LlamaCachePolicy::ReadWrite);
    if args.uses_llama_chat_router() {
        super::thinking::adjust(&mut args);
    }
    for warning in args.settings.diagnostics() {
        if !reported_settings.contains(warning) {
            eprintln!("{warning}");
        }
    }
    let (sender, receiver) = mpsc::channel();
    let accepted = std::sync::Arc::new(AtomicUsize::new(0));
    let input_count = accepted.clone();
    let input_eof = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_eof = input_eof.clone();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut input = stdin.lock();
        loop {
            match read_rpc_line(&mut input) {
                Ok(Some(line)) => {
                    input_count.fetch_add(1, Ordering::Release);
                    if sender.send(Ok(line)).is_err() {
                        break;
                    }
                }
                Ok(None) => {
                    reader_eof.store(true, Ordering::Release);
                    break;
                }
                Err(error) => {
                    let _ = sender.send(Err(error));
                    break;
                }
            }
        }
    });
    let mut worker: Option<Worker> = None;
    let mut pending_aborts: Vec<(u64, Value)> = Vec::new();
    let mut pending_bash: Option<Value> = None;
    let mut pending_compact: Option<Value> = None;
    let mut pending_queries: Vec<Value> = Vec::new();
    let mut pending_inputs = Vec::<PendingInput>::new();
    let mut pending_modes: Vec<PendingMode> = Vec::new();
    // Subscribe before an extension can append entries, even if the first
    // command will be a read that normally never starts a worker.
    let _ = Worker::extension_worker(&mut worker, &args)?;
    let mut pending_start = None;
    let mut pending_thinking: Option<PendingThinking> = None;
    let mut live_prompt = false;
    let mut shutdown_deadline = None;
    let mut input_grace_mode_order = None;
    let mut eof_clear_timed_out = false;
    let mut shutdown_state = ShutdownState::None;
    let mut worker_pid = None;
    let mut model_queries = Vec::<PendingModelListing>::new();
    let mut transition: Option<(Value, TransitionPreparation)> = None;
    let mut deferred = VecDeque::<Value>::new();
    let mut received = 0usize;
    let mut dispatch_order = 0u64;
    let mut startup_drain = None;
    let mut early_startup_listing_boundary = 0;
    let mut stream = super::rpc_events::Stream::compact_json();
    let shutdown = 'run: loop {
        if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
            if let Some(active) = &mut worker {
                active.interrupt_shutdown();
            }
            return Err(Error::Cancelled);
        }
        // Drain accepted input before committing a completed transition. This
        // lets cancellation controls overtake commands queued during preparation.
        if transition.is_some() {
            // Startup or a pending settings write can queue shutdown before
            // the switch reaches the catalog wait.
            let mut queued_shutdown = None;
            if matches!(
                &transition,
                Some((_, TransitionPreparation::WaitingForCatalog))
            ) && let Some(index) = shutdown_state.queued_shutdown_index(&deferred)
            {
                queued_shutdown = deferred.remove(index);
            }

            let boundary = accepted.load(Ordering::Acquire);
            while queued_shutdown.is_some() || received < boundary {
                let from_startup_queue = queued_shutdown.is_some()
                    && matches!(shutdown_state, ShutdownState::QueuedAtStartup { .. });
                let request = if let Some(request) = queued_shutdown.take() {
                    request
                } else {
                    let Ok(line) = receiver.recv() else { break; };
                    received += 1;
                    match parse_request(&line?) {
                        Ok(request) => request,
                        Err(error) => {
                            response(&json!({"type":"parse"}), Err(error))?;
                            continue;
                        }
                    }
                };
                if matches!(request["type"].as_str(), Some("abort" | "shutdown")) {
                    let (pending, _) = transition.take().expect("pending transition");
                    cancel_transition(&pending, &mut deferred, &mut shutdown_state, response)?;
                    shutdown_deadline = None;
                    input_grace_mode_order = None;
                    if request["type"] == "shutdown" {
                        shutdown_state = if from_startup_queue {
                            ShutdownState::CancellingStartupSwitch(request)
                        } else {
                            ShutdownState::Pending(request)
                        };
                        continue 'run;
                    }
                    response(&request, Ok(None))?;
                    continue 'run;
                }
                defer_transition_request(request, &mut deferred)?;
            }
        }
        if model_queries.is_empty()
            && matches!(
                &transition,
                Some((_, TransitionPreparation::WaitingForCatalog))
            )
        {
            // The listing replies have been emitted. Recheck idleness before
            // running the hook and keep the transition ahead of later commands.
            let (request, _) = transition.take().expect("pending transition");
            deferred.push_front(request);
        }
        if let Some((_, preparation)) = &transition {
            let result = preparation.poll();
            if let Some(result) = result {
                let (request, _) = transition.take().expect("pending transition");
                let result = result.and_then(
                    |PreparedTransition {
                         mut next,
                         resume_id,
                     }| {
                        let (reason, session_id) = match resume_id {
                            Some(id) => (pi_rs::SessionStartReason::Resume, id),
                            None => {
                                let parent = request["parentSession"]
                                    .as_str()
                                    .filter(|path| !path.is_empty());
                                (
                                    pi_rs::SessionStartReason::New,
                                    finish_new_session(&mut next, parent)?,
                                )
                            }
                        };
                        let replaced = Worker::transition_rpc(
                            &mut worker,
                            &args,
                            &next,
                            reason,
                            Some(session_id),
                        )?;
                        if !replaced {
                            super::backend::check_startup_session(
                                &Session::snapshot(&next.session)?,
                                Some(session_id),
                            )?;
                        }
                        let previous = std::mem::replace(&mut args, next);
                        Ok((replaced, previous))
                    },
                );
                match result {
                    Ok((replaced, previous)) => {
                        let start = PendingStart::Replacement {
                            request,
                            data: Some(json!({"cancelled":false})),
                            previous: Box::new(previous),
                        };
                        if replaced {
                            pending_start = Some(start);
                        } else {
                            startup_drain = Some(start.complete(&args, &accepted, response)?);
                        }
                    }
                    Err(error) => {
                        startup_drain = Some(fail_transition(
                            &request,
                            error,
                            &accepted,
                            &mut deferred,
                            &mut shutdown_state,
                        )?);
                    }
                }
            }
        }
        let listing_reply_boundary = poll_model_listings(
            &mut model_queries,
            &mut args,
            || {
                model_listing_startup_boundary(
                    &accepted,
                    pending_start.as_ref(),
                    startup_drain.as_ref(),
                )
            },
            // Worker queries such as get_commands can pause stdin dispatch.
            pending_queries.is_empty().then_some(received),
            &shutdown_state,
            &deferred,
            response,
        )?;
        if received < listing_reply_boundary {
            // The reply can bypass a paused worker query. Keep its input
            // boundary so a shutdown already accepted at startup can cancel
            // the switch even though the listing has answered.
            early_startup_listing_boundary =
                early_startup_listing_boundary.max(listing_reply_boundary);
        }
        if startup_drain
            .as_ref()
            .is_some_and(|drain| !drain.contains(received))
        {
            startup_drain = None;
        }
        if let Some(active) = &mut worker {
            if worker_pid != Some(active.child.id()) {
                // Any command that needs a worker can start one. Track its
                // readiness before processing events or dispatching more input.
                pending_start.get_or_insert(PendingStart::Current);
                if let Ok(session) = Session::snapshot(&args.session) {
                    reconcile_worker_queue_modes(
                        &session,
                        &mut active.steering_mode,
                        &mut active.follow_up_mode,
                    );
                }
                worker_pid = Some(active.child.id());
            }
            for mut event in active.drain_events() {
                if session_start_event(
                    &mut pending_start,
                    &mut startup_drain,
                    &accepted,
                    &event,
                    active.child.id(),
                    &args,
                )? || live_thinking_event(&mut pending_thinking, &mut args, &event)?
                    || mode_event(&mut pending_modes, active, &mut event)
                {
                    continue;
                }
                acknowledge(&mut pending_queries, &event);
                acknowledge_input(&mut pending_inputs, &mut event, eof_clear_timed_out);
                match event["type"].as_str() {
                    Some("agent_preparing") => live_prompt = true,
                    Some("agent_settled") => live_prompt = false,
                    Some("compaction_start") => active.compacting = true,
                    Some("compaction_end") => active.compacting = false,
                    Some("bash_execution_end") => active.bashing = false,
                    _ => {}
                }
                let settled_operation = match event["type"].as_str() {
                    Some("agent_settled")
                        if !is_compaction_operation(
                            &pending_compact,
                            event["_rpc_operation"].as_u64(),
                        ) =>
                    {
                        event["_rpc_operation"].as_u64()
                    }
                    Some("response")
                        if event["command"] == "compact"
                            && is_compaction_operation(
                                &pending_compact,
                                event["_rpc_operation"].as_u64(),
                            ) =>
                    {
                        event["_rpc_operation"].as_u64()
                    }
                    _ => None,
                };
                forward_event(
                    event,
                    &mut active.busy,
                    &mut pending_aborts,
                    &mut pending_bash,
                    &mut pending_compact,
                    &mut stream,
                    &args,
                )?;
                if let Some(operation) = settled_operation {
                    active.observe_rpc_settlement(operation);
                }
            }
            if let Some(status) = active.child.try_wait()? {
                worker_pid = None;
                live_prompt = false;
                let mut finished = worker.take().expect("active worker");
                for reader in finished.readers.drain(..) {
                    let _ = reader.join();
                }
                for mut event in finished.drain_events() {
                    if session_start_event(
                        &mut pending_start,
                        &mut startup_drain,
                        &accepted,
                        &event,
                        finished.child.id(),
                        &args,
                    )? || live_thinking_event(&mut pending_thinking, &mut args, &event)?
                        || mode_event(&mut pending_modes, &mut finished, &mut event)
                    {
                        continue;
                    }
                    acknowledge(&mut pending_queries, &event);
                    acknowledge_input(&mut pending_inputs, &mut event, eof_clear_timed_out);
                    forward_event(
                        event,
                        &mut finished.busy,
                        &mut pending_aborts,
                        &mut pending_bash,
                        &mut pending_compact,
                        &mut stream,
                        &args,
                    )?;
                }
                if let Some(start) = pending_start.take() {
                    // The final event drain has confirmed that this worker
                    // exited without reporting readiness.
                    let boundary = accepted.load(Ordering::Acquire);
                    startup_drain = Some(fail_startup(
                        start,
                        &mut args,
                        boundary,
                        &mut deferred,
                        &mut shutdown_state,
                        response,
                    )?);
                }
                if pending_thinking
                    .as_ref()
                    .is_some_and(|pending| matches!(pending.stage, ThinkingStage::Sent(_)))
                {
                    let pending = pending_thinking.take().expect("pending thinking");
                    response(
                        &pending.request,
                        Err(Error::Config(
                            "thinking selection worker exited before acknowledging the request"
                                .into(),
                        )),
                    )?;
                }
                for pending in pending_modes.drain(..) {
                    response(
                        &pending.request,
                        Err(Error::Config(
                            "mode worker exited before acknowledging the request".into(),
                        )),
                    )?;
                }
                for request in pending_queries.drain(..) {
                    response(
                        &request,
                        Err(Error::Config(
                            "session query worker exited before returning a result".into(),
                        )),
                    )?;
                }
                for pending in pending_inputs.drain(..) {
                    let message = if eof_clear_timed_out && pending.clears_after_read {
                        CLEAR_STOPPED
                    } else {
                        "input worker exited before acknowledging the request"
                    };
                    response(&pending.request, Err(Error::Config(message.into())))?;
                }
                if let Some(request) = pending_compact.take() {
                    finished.busy = false;
                    let event = response_value(
                        &request,
                        Err(Error::Config(
                            "compaction worker exited before returning a result".into(),
                        )),
                    );
                    emit(manual_compaction_end(&event, false))?;
                    emit(event)?;
                }
                for event in stream.flush_rpc_initial_messages() {
                    emit(event)?;
                }
                if finished.busy && stream.rpc_agent_active() {
                    for event in stream.settle_rpc_operation(&args, false, status.success(), None) {
                        emit(event)?;
                    }
                    emit(json!({"type":"agent_settled","aborted":stream.aborted()}))?;
                }
                stream.reset();
                for (_, request) in pending_aborts.drain(..) {
                    response(&request, Ok(None))?;
                }
                if let Some(request) = pending_bash.take() {
                    response(
                        &request,
                        Err(Error::Config(
                            "shell worker exited before returning a result".into(),
                        )),
                    )?;
                }
            }
        } else {
            worker_pid = None;
        }
        // Check the fixed stdin boundary before sending any deferred command.
        let draining = startup_drain
            .as_ref()
            .filter(|drain| drain.contains(received));
        let last_unapplied_mode = pending_modes.iter().rfind(|pending| !pending.applied);
        let mode_application_pending = last_unapplied_mode.is_some();
        let first_queue_input = pending_inputs.iter().find(|input| {
            matches!(
                input.request["type"].as_str(),
                Some("prompt" | "steer" | "follow_up" | "clear_queue")
            )
        });
        // Start mode input grace after worker readiness, for queue work
        // dispatched before the unapplied mode.
        let blocked_mode_order = last_unapplied_mode
            .filter(|mode| {
                pending_start.is_none()
                    && first_queue_input
                        .is_some_and(|input| input.dispatch_order < mode.dispatch_order)
            })
            .map(|mode| mode.dispatch_order);
        let input_pending_before_mode = blocked_mode_order.is_some();
        let clear_with_reads_pending = pending_inputs.iter().any(|pending| pending.clears_after_read);
        let clear_pending = pending_inputs
            .iter()
            .any(|pending| pending.request["type"] == "clear_queue")
            || deferred.iter().any(|request| request["type"] == "clear_queue");
        // Wait until every stdin line has been routed before starting EOF grace.
        let eof_waiting_for_clear = clear_pending
            && input_eof.load(Ordering::Acquire)
            && received == accepted.load(Ordering::Acquire);
        let shutting_down = shutdown_state.is_pending();
        if let Some(order) = blocked_mode_order {
            input_grace_mode_order = input_grace_mode_order.max(Some(order));
        } else if !shutting_down
            && !eof_waiting_for_clear
            && first_queue_input.is_none_or(|input| {
                input_grace_mode_order.is_some_and(|order| input.dispatch_order >= order)
            })
        {
            // Settings writes can outlast the input wait on either exit path.
            shutdown_deadline = None;
            input_grace_mode_order = None;
        }
        if draining.is_none() && pending_aborts.is_empty() {
            if let Some(active) = &mut worker {
                // Shutdown may have been queued during startup, before the input
                // and mode were dispatched. Arm grace once the input holds the
                // mode, even if shutdown itself is still behind that mode.
                let blocked_shutdown = shutdown_state.rejects_new_requests() && input_pending_before_mode;
                if shutting_down || eof_waiting_for_clear || blocked_shutdown {
                    shutdown_deadline.get_or_insert_with(|| {
                        let _ = active.send(json!({"type":"stop_prompt_preparation"}));
                        Instant::now() + SHUTDOWN_INPUT_GRACE
                    });
                }
                // A prior mode may have applied while its settings write is
                // still pending. Keep draining that write before stopping for
                // a later input timeout. Its response can arrive independently.
                let stop_for_input =
                    input_pending_before_mode && !pending_modes.iter().any(|mode| mode.applied);
                if (shutting_down && pending_inputs.is_empty())
                    || ((shutting_down || eof_waiting_for_clear || stop_for_input)
                        && shutdown_deadline.is_some_and(|deadline| Instant::now() >= deadline))
                {
                    // Use the exit drain for replies and committed shutdown entries.
                    eof_clear_timed_out |= eof_waiting_for_clear;
                    active.stop();
                    continue;
                }
            } else if let ShutdownState::Pending(request)
            | ShutdownState::CancellingStartupSwitch(request)
            | ShutdownState::PendingAfterFailedStartup(request) = shutdown_state
            {
                break Some(request);
            }
        }
        // Keep a following session change from replacing the discovery worker.
        if !pending_queries.is_empty() {
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        if pending_thinking
            .as_ref()
            .is_some_and(|pending| match pending.stage {
                ThinkingStage::Starting => live_prompt || !busy(&worker),
                ThinkingStage::Settling => !busy(&worker),
                ThinkingStage::Sent(_) => false,
            })
        {
            deferred.push_front(pending_thinking.take().expect("pending thinking").request);
        }
        let can_dispatch_deferred = draining.is_none()
            && transition.is_none()
            && pending_start.is_none()
            && pending_thinking.is_none()
            && !clear_with_reads_pending;
        let read_prefix = if can_dispatch_deferred && mode_application_pending {
            let mut thinking_levels_are_local = None;
            deferred
                .iter()
                .take_while(|request| match request["type"].as_str() {
                    Some("get_commands") => true,
                    Some("get_available_thinking_levels") => {
                        *thinking_levels_are_local.get_or_insert_with(|| {
                            super::thinking::available_without_discovery(&mut args.clone()).is_some()
                        })
                    }
                    Some(name) => snapshot_command(name),
                    None => false,
                })
                .count()
        } else {
            0
        };
        let deferred_clear = read_prefix > 0
            && deferred
                .get(read_prefix)
                .is_some_and(|request| request["type"] == "clear_queue");
        let from_deferred = can_dispatch_deferred
            && (deferred_clear
                || deferred.front().is_some_and(|request| {
                    !mode_blocks_dispatch(request, mode_application_pending)
                        && (pending_modes.is_empty() || !mode_waits_for_settings(request, &worker))
                }));
        let request = if from_deferred {
            let index = if deferred_clear { read_prefix } else { 0 };
            deferred.remove(index).expect("deferred request")
        } else {
            let line = match receiver.recv_timeout(Duration::from_millis(20)) {
                Ok(line) => {
                    received += 1;
                    line?
                },
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected)
                    if model_queries.is_empty()
                        && !clear_pending
                        && transition.is_none()
                        && pending_start.is_none()
                        && deferred.is_empty()
                        && pending_modes.is_empty()
                        && pending_thinking.is_none()
                        && pending_aborts.is_empty()
                        && !shutdown_state.is_pending() =>
                {
                    if let Some(active) = &mut worker {
                        // Even an idle worker can commit usage in session_shutdown.
                        // Rejoin the normal exit path to forward its final events.
                        active.stop();
                        continue;
                    }
                    break None;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    // A mode behind an input hook can keep the normal EOF
                    // drain from reaching the worker stop path.
                    if input_pending_before_mode {
                        shutdown_deadline.get_or_insert_with(|| {
                            if let Some(active) = &mut worker {
                                let _ = active.send(json!({"type":"stop_prompt_preparation"}));
                            }
                            Instant::now() + SHUTDOWN_INPUT_GRACE
                        });
                    }
                    // Do not drop accepted model-list requests when a batch client
                    // closes stdin before discovery finishes.
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
            };
            match parse_request(&line) {
                Ok(request) => request,
                Err(error) => {
                    response(&json!({"type":"parse"}), Err(error))?;
                    continue;
                }
            }
        };
        if shutdown_state.rejects_new_requests()
            && !from_deferred
            && !bypasses_deferred(&request)
            && !draining.is_some_and(|drain| drain.failed)
        {
            response(
                &request,
                Err(Error::Config("worker is shutting down".into())),
            )?;
            continue;
        }
        let listing_replied_early = received <= early_startup_listing_boundary;
        let request = if let Some(drain) = draining {
            let Some(request) = drain.route(
                request,
                &mut deferred,
                &mut shutdown_state,
                listing_replied_early,
                response,
            )?
            else {
                continue;
            };
            request
        } else {
            request
        };
        if pending_start.is_some() {
            cancel_startup_operations(&request, &mut deferred, response)?;
        }
        // Registered commands can bypass input hooks and outstanding queue
        // controls. Ordinary prompts, including slash text, still obey the FIFO.
        let startup_blocked = pending_start
            .as_ref()
            .is_some_and(|start| start.blocks(&request));
        let active_command = if transition.is_none()
            && !startup_blocked
            && request["type"] == "prompt"
            && let (Some(message), Some(active)) = (request["message"].as_str(), &mut worker)
        {
            match active.active_extension_command(message) {
                Ok(run) => run,
                Err(error) => {
                    response(&request, Err(error))?;
                    continue;
                }
            }
        } else {
            None
        };
        if transition.is_none()
            && !startup_blocked
            && request["type"] == "prompt"
            && active_command.is_none()
            && pending_compact.is_some()
            && worker.as_ref().is_some_and(|active| {
                let (operation, phase) = active.rpc_phase();
                phase == 0 || is_compaction_operation(&pending_compact, Some(operation))
            })
        {
            response(
                &request,
                Err(Error::Config(
                    "Cannot submit a prompt while compaction is in progress. Wait for compaction to finish and retry."
                        .into(),
                )),
            )?;
            continue;
        }
        // Reserve the clear with its preceding synchronous reads so the
        // journal owner cannot resume queued input between them.
        let clear_after_reads = request["type"] == "clear_queue"
            && read_prefix > 0
            && (deferred_clear || read_prefix == deferred.len());
        if transition.is_none()
            && active_command.is_none()
            && (startup_blocked
                || pending_thinking.is_some()
                || clear_with_reads_pending
                || mode_blocks_dispatch(&request, mode_application_pending)
                || (mode_waits_for_settings(&request, &worker) && !pending_modes.is_empty())
                || (!from_deferred && !deferred.is_empty() && !clear_after_reads))
            && !bypasses_deferred(&request)
        {
            let shutdown = request["type"] == "shutdown";
            let limit_error = if pending_start.is_some() {
                "too many commands waiting for session startup"
            } else {
                "too many commands waiting for mode application"
            };
            if defer_request(request, &mut deferred, limit_error, response)? && shutdown {
                shutdown_state = if pending_start.is_some() {
                    ShutdownState::QueuedAtStartup {
                        listing_replied_early,
                    }
                } else {
                    ShutdownState::Queued
                };
                if input_pending_before_mode {
                    // An input hook can hold the mode and the deferred shutdown.
                    shutdown_deadline.get_or_insert_with(|| Instant::now() + SHUTDOWN_INPUT_GRACE);
                }
                if let Some(active) = &mut worker {
                    if pending_thinking.is_some() {
                        // Retain FIFO acknowledgement of the accepted selection.
                        let _ = active.send(json!({"type":"cancel"}));
                    } else if !startup_blocked {
                        // Unblock the journal owner so an earlier mode can apply.
                        let _ = active.send(json!({"type":"stop_prompt_preparation"}));
                    }
                }
            }
            continue;
        }
        if transition.is_some() && matches!(request["type"].as_str(), Some("abort" | "shutdown")) {
            let (pending, _) = transition.take().expect("pending transition");
            cancel_transition(&pending, &mut deferred, &mut shutdown_state, response)?;
            shutdown_deadline = None;
            input_grace_mode_order = None;
            if request["type"] == "shutdown" {
                shutdown_state = ShutdownState::Pending(request);
                continue;
            }
            response(&request, Ok(None))?;
            continue;
        }
        if transition.is_some() {
            defer_transition_request(request, &mut deferred)?;
            continue;
        }
        // Deferred commands can share the same received count, and a clear
        // can carry several reads. Record the order in which work is dispatched.
        dispatch_order += 1;
        if request["type"] == "get_available_models" {
            if model_queries.len() >= 16 {
                response(
                    &request,
                    Err(Error::Config("too many pending model queries".into())),
                )?;
            } else {
                model_queries.push(PendingModelListing {
                    request,
                    configuration: Some(ModelListingConfiguration::capture(&args)),
                    receiver: start_model_listing(&args),
                    completed: None,
                });
            }
            continue;
        }
        if request["type"] == "switch_session" || request["type"] == "new_session" {
            let prepared = (|| {
                if !pending_inputs.is_empty() || !pending_modes.is_empty() || busy(&worker) {
                    return Err(Error::Config(
                        "wait for the current operation before switching sessions".into(),
                    ));
                }
                let is_new = request["type"] == "new_session";
                let path = if is_new {
                    None
                } else {
                    Some(
                        args.workspace.join(
                            request["sessionPath"]
                                .as_str()
                                .ok_or_else(|| Error::Config("sessionPath is required".into()))?,
                        ),
                    )
                };
                match request.get("parentSession") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(path)) => Some(path.clone()).filter(|path| !path.is_empty()),
                    Some(_) if is_new => {
                        return Err(Error::Config("parentSession must be a string".into()));
                    }
                    Some(_) => None,
                };
                // Reserve the switch before running its hook. A queued startup
                // shutdown retains this cancellation point if a listing replied
                // while the input that contained shutdown was still unread.
                if (!model_queries.is_empty()
                    || matches!(
                        shutdown_state,
                        ShutdownState::QueuedAtStartup {
                            listing_replied_early: true
                        }
                    ))
                    && transition_uses_model_catalog(&args)
                {
                    return Ok(Some(TransitionPreparation::WaitingForCatalog));
                }
                if Worker::check_session_transition_cancellable(
                    Some(&cancelled),
                    Some(&mut worker),
                    &args,
                    pi_rs::BeforeSessionTransition::Switch {
                        reason: if is_new {
                            pi_rs::SessionSwitchReason::New
                        } else {
                            pi_rs::SessionSwitchReason::Resume
                        },
                        target_session_file: path.clone(),
                    },
                )? {
                    return Ok(None);
                }
                Ok(Some(TransitionPreparation::start(&args, path)))
            })();
            match prepared {
                Ok(Some(preparation)) => transition = Some((request, preparation)),
                Ok(None) => response(&request, Ok(Some(json!({"cancelled":true}))))?,
                Err(error) => {
                    startup_drain = Some(fail_transition(
                        &request,
                        error,
                        &accepted,
                        &mut deferred,
                        &mut shutdown_state,
                    )?);
                }
            }
            continue;
        }
        if matches!(
            request["type"].as_str(),
            Some("prompt" | "steer" | "follow_up")
        ) {
            let pending = PendingInput::new(request, dispatch_order);
            match submit_prompt(&pending, &args, &mut worker, active_command) {
                Ok(()) => pending_inputs.push(pending),
                Err(error) => response(&pending.request, Err(error))?,
            }
            continue;
        }
        if request["type"] == "clear_queue" {
            if eof_clear_timed_out {
                // This request was still deferred when EOF grace expired.
                response(&request, Err(Error::Config(CLEAR_STOPPED.into())))?;
                continue;
            }
            let mut pending = PendingInput::new(request, dispatch_order);
            let mut control = json!({"type":"clear_queue","id":pending.worker_id});
            let reads: Vec<_> = if clear_after_reads {
                deferred
                    .iter()
                    .take(read_prefix)
                    .cloned()
                    .map(|request| PendingInput::new(request, dispatch_order))
                    .collect()
            } else {
                Vec::new()
            };
            if !reads.is_empty() {
                let requests: Vec<_> = reads
                    .iter()
                    .map(|read| {
                        let mut request = read.request.clone();
                        request["id"] = read.worker_id.clone();
                        request
                    })
                    .collect();
                let thinking_levels = requests
                    .iter()
                    .any(|request| request["type"] == "get_available_thinking_levels")
                    .then(|| super::thinking::available_without_discovery(&mut args))
                    .flatten();
                control["read_before"] = json!({
                    "requests":requests,
                    "path":args.session,
                    "context_window":args.effective_context_window(),
                    "state":state_flags(&args, &worker)?,
                    "thinking_levels":thinking_levels,
                });
                pending.clears_after_read = true;
            }
            let result = Worker::control(&mut worker, &args, control);
            drop(deferred.drain(..reads.len()));
            match result {
                Ok(()) => {
                    pending_inputs.extend(reads);
                    pending_inputs.push(pending);
                }
                Err(error) => {
                    for read in reads {
                        response(
                            &read.request,
                            Err(Error::Config(format!("could not send session read: {error}"))),
                        )?;
                    }
                    response(&pending.request, Err(error))?;
                }
            }
            continue;
        }
        if request["type"] == "set_session_name" && busy(&worker) {
            let pending = PendingInput::new(request, dispatch_order);
            let result = session_name(&pending.request).and_then(|name| {
                Worker::control(
                    &mut worker,
                    &args,
                    json!({
                        "type":"set_session_name","name":name,"id":pending.worker_id
                    }),
                )
            });
            match result {
                Ok(()) => pending_inputs.push(pending),
                Err(error) => response(&pending.request, Err(error))?,
            }
            continue;
        }
        let live_thinking = request["type"] == "set_thinking_level" && busy(&worker);
        if (!pending_inputs.is_empty() || !pending_modes.is_empty())
            && requires_idle(request["type"].as_str().unwrap_or_default())
            && !live_thinking
        {
            response(
                &request,
                Err(Error::Config(
                    "wait for queued input to be acknowledged".into(),
                )),
            )?;
            continue;
        }
        if request["type"] == "extension_ui_response" {
            if let Some(active) = &mut worker {
                let value = if request["cancelled"] == true {
                    Value::Null
                } else {
                    request
                        .get("confirmed")
                        .unwrap_or(&request["value"])
                        .clone()
                };
                active.send(
                    json!({"type":"extension_ui_response","id":request["id"],"value":value}),
                )?;
            }
            continue;
        }
        if matches!(
            request["type"].as_str(),
            Some("set_steering_mode" | "set_follow_up_mode")
        ) {
            let result = (|| {
                let command = request["type"].as_str().expect("queue command");
                let mode: pi_rs::QueueMode = serde_json::from_value(request["mode"].clone())?;
                let kind = if command == "set_steering_mode" {
                    pi_rs::InputKind::Steer
                } else {
                    pi_rs::InputKind::FollowUp
                };
                let token = uuid::Uuid::new_v4().to_string();
                let control = json!({"type":"set_queue_mode","kind":kind,"mode":mode,"id":{"_rpc_mode_token":token}});
                Worker::control(&mut worker, &args, control)?;
                pending_modes.push(PendingMode {
                    token,
                    request: request.clone(),
                    dispatch_order,
                    applied: false,
                });
                Ok::<_, Error>(())
            })();
            if let Err(error) = result {
                response(&request, Err(error))?;
            }
            continue;
        }
        if request["type"] == "get_commands" {
            match Worker::control(&mut worker, &args, request.clone()) {
                Ok(()) => pending_queries.push(request),
                Err(error) => response(&request, Err(error))?,
            }
            continue;
        }
        if request["type"] == "set_auto_retry" || request["type"] == "abort_retry" {
            let result = (|| {
                if request["type"] == "abort_retry" && draining.is_some_and(|drain| drain.failed) {
                    // Cancellation at the failure boundary can only reach a surviving worker.
                    return worker
                        .as_mut()
                        .ok_or_else(|| Error::Config("session startup failed".into()))?
                        .send(request.clone());
                }
                let mut control = request.clone();
                if request["type"] == "set_auto_retry" {
                    let enabled = request["enabled"]
                        .as_bool()
                        .ok_or_else(|| Error::Config("enabled must be a boolean".into()))?;
                    args.settings.set_auto_retry_enabled(enabled)?;
                    control =
                        json!({"type":"set_auto_retry","enabled":enabled,"id":request.get("id")});
                }
                Worker::control(&mut worker, &args, control)
            })();
            if let Err(error) = result {
                response(&request, Err(error))?;
            }
            continue;
        }
        if request["type"] == "set_auto_compaction" {
            let result = (|| {
                let enabled = request["enabled"]
                    .as_bool()
                    .ok_or_else(|| Error::Config("enabled must be a boolean".into()))?;
                args.settings.set_auto_compaction_enabled(enabled)?;
                Worker::control(
                    &mut worker,
                    &args,
                    json!({
                        "type":"set_auto_compaction", "enabled":enabled, "id":request.get("id"),
                    }),
                )
            })();
            if let Err(error) = result {
                response(&request, Err(error))?;
            }
            continue;
        }
        if request["type"] == "compact" {
            let result = (|| {
                if busy(&worker) {
                    return Err(Error::Config(
                        "wait for the current operation before compacting".into(),
                    ));
                }
                let instructions = request
                    .get("customInstructions")
                    .map(|value| {
                        value.as_str().ok_or_else(|| {
                            Error::Config("customInstructions must be a string".into())
                        })
                    })
                    .transpose()?;
                Worker::submit(
                    &mut worker,
                    &args,
                    json!({"type":"compact","summary":null,"keep_turns":1,"use_token_settings":true,"instructions":instructions,"rpc":true,"id":request.get("id")}),
                )
            })();
            match result {
                Ok(()) => {
                    let mut request = request;
                    request["_rpc_operation"] =
                        json!(worker.as_ref().map_or(0, Worker::rpc_submitted_operation));
                    pending_compact = Some(request);
                }
                Err(error) => response(&request, Err(error))?,
            }
            continue;
        }
        if request["type"] == "bash" {
            let result = (|| {
                let command = request["command"]
                    .as_str()
                    .ok_or_else(|| Error::Config("command must be a string".into()))?;
                Worker::start_bash(
                    &mut worker,
                    &args,
                    json!({"type":"bash","command":command,"exclude_from_context":request["excludeFromContext"] == true,"request_id":request.get("id")}),
                )
            })();
            match result {
                Ok(()) => pending_bash = Some(request),
                Err(error) => response(&request, Err(error))?,
            }
            continue;
        }
        if request["type"] == "abort_bash" {
            let result = worker
                .as_mut()
                .filter(|worker| worker.bashing)
                .map_or(Ok(()), |active| active.send(json!({"type":"abort_bash"})));
            response(&request, result.map(|()| None))?;
            continue;
        }
        if request["type"] == "abort"
            && let Some(active) = worker.as_mut()
        {
            let (operation, phase) = active.rpc_phase();
            if phase == 2 && !is_compaction_operation(&pending_compact, Some(operation)) {
                response(&request, Ok(None))?;
                continue;
            }
            let reserved = active.rpc_pending_submission();
            if phase == 0
                && active.rpc_settlement_pending(operation)
                && reserved.is_none_or(|reserved| reserved == operation)
            {
                pending_aborts.push((operation, request));
                continue;
            }
            let operation = if phase == 0 {
                reserved.unwrap_or(operation)
            } else {
                operation
            };
            if phase != 0 || reserved == Some(operation) {
                if !pending_aborts.iter().any(|(id, _)| *id == operation)
                    && let Err(error) =
                        active.send(json!({"type":"cancel_rpc","operation":operation}))
                {
                    response(&request, Err(error))?;
                } else {
                    pending_aborts.push((operation, request));
                }
                continue;
            }
        }
        if request["type"] == "shutdown" {
            if let Some(active) = &mut worker {
                let _ = active.send(json!({"type":"stop_prompt_preparation"}));
            }
            shutdown_state = ShutdownState::Pending(request);
            shutdown_deadline.get_or_insert_with(|| Instant::now() + SHUTDOWN_INPUT_GRACE);
            continue;
        }
        if busy(&worker) && snapshot_command(request["type"].as_str().unwrap_or_default()) {
            let state = state_flags(&args, &worker)?;
            let control = json!({"type":"read_session","request":request,"path":args.session,"context_window":args.effective_context_window(),"state":state});
            match Worker::control(&mut worker, &args, control) {
                Ok(()) => pending_queries.push(request),
                Err(error) => response(&request, Err(error))?,
            }
            continue;
        }
        if request["type"] == "set_thinking_level"
            && let Some(active) = worker
                .as_mut()
                .filter(|active| active.operation_busy() && pending_compact.is_none())
        {
            match begin_live_thinking(&request, active, &mut args, live_prompt) {
                Ok(pending) => pending_thinking = pending,
                Err(error) => response(&request, Err(error))?,
            }
            continue;
        }
        let previous_thinking = args.thinking.clone();
        let previous_records = if !busy(&worker)
            && matches!(
                request["type"].as_str(),
                Some(
                    "set_model"
                        | "cycle_model"
                        | "set_thinking_level"
                        | "cycle_thinking_level"
                        | "set_session_name"
                        | "edit_context"
                )
            ) {
            Session::snapshot(&args.session)
                .ok()
                .map(|session| session.records().len())
        } else {
            None
        };
        let previous = matches!(request["type"].as_str(), Some("fork" | "clone"))
            .then(|| Box::new(args.clone()));
        let mut replaced = false;
        let mut result = command_cancellable(&request, &mut args, &mut worker, Some(&cancelled))
            .and_then(|(data, fork_session_id)| {
                if let (Some(prior), Some(session_id)) = (&previous, fork_session_id) {
                    replaced = Worker::transition_rpc(
                        &mut worker,
                        prior,
                        &args,
                        pi_rs::SessionStartReason::Fork,
                        Some(session_id),
                    )?;
                    if !replaced {
                        super::backend::check_startup_session(
                            &Session::snapshot(&args.session)?,
                            Some(session_id),
                        )?;
                    }
                }
                Ok(data)
            });
        if result.is_ok()
            && let Some(previous) = previous_records
            && let Ok(session) = Session::snapshot(&args.session)
        {
            for entry in super::rpc_entries::changes(&session, previous)? {
                emit(json!({"type":"entry_appended","entry":entry}))?;
            }
        }
        if result.is_ok()
            && !replaced
            && previous_thinking.as_deref().unwrap_or("off")
                != args.thinking.as_deref().unwrap_or("off")
        {
            emit(
                json!({"type":"thinking_level_changed","level":args.thinking.as_deref().unwrap_or("off")}),
            )?;
        }
        for event in std::mem::take(&mut args.selection_events) {
            if let Err(error) =
                Worker::notify_selection_cancellable(Some(&cancelled), &mut worker, &args, &event)
            {
                if matches!(event, pi_rs::LifecycleEvent::ModelSelect { .. }) && result.is_ok() {
                    result = Err(error);
                } else {
                    eprintln!("Extension selection notification: {error}");
                }
            }
        }
        match (previous, result) {
            (Some(prior), Err(error)) => {
                args = *prior;
                startup_drain = Some(fail_transition(
                    &request,
                    error,
                    &accepted,
                    &mut deferred,
                    &mut shutdown_state,
                )?);
            }
            (Some(previous), Ok(data)) if replaced => {
                pending_start = Some(PendingStart::Replacement { request, data, previous });
            }
            (_, result) => response(&request, result)?,
        }
    };
    if let Some(worker) = worker {
        // The worker handles retry cancellation before the following shutdown
        // on its stdin. Forward replies that arrived after the last event drain.
        for event in worker.shutdown_responses("abort_retry") {
            emit(event)?;
        }
    }
    if let Some(request) = shutdown {
        response(&request, Ok(None))?;
    }
    Ok(())
}

enum PendingStart {
    Current,
    Replacement {
        request: Value,
        data: Option<Value>,
        previous: Box<Cli>,
    },
}

impl PendingStart {
    fn blocks(&self, request: &Value) -> bool {
        // Keep reserving operations during discovery for the current session
        // so active prompts and compactions can be aborted before it ends.
        let name = request["type"].as_str().unwrap_or_default();
        matches!(self, Self::Replacement { .. })
            || name == "export_html"
            || snapshot_command(name)
            || requires_idle(name)
    }

    fn complete(
        self,
        args: &Cli,
        accepted: &AtomicUsize,
        respond: impl FnOnce(&Value, Result<Option<Value>>) -> Result<()>,
    ) -> Result<StartupDrain> {
        // Include stdin accepted during completion, even if no worker was
        // started and no command has been deferred yet.
        let drain = StartupDrain {
            boundary: accepted.load(Ordering::Acquire),
            failed: false,
        };
        if let Self::Replacement {
            request,
            data,
            previous,
        } = self
        {
            emit_thinking_change(&previous, args)?;
            respond(&request, Ok(data))?;
        }
        Ok(drain)
    }
}

struct StartupDrain {
    boundary: usize,
    failed: bool,
}

fn model_listing_startup_boundary(
    accepted: &AtomicUsize,
    pending_start: Option<&PendingStart>,
    startup_drain: Option<&StartupDrain>,
) -> usize {
    if pending_start.is_some() {
        accepted.load(Ordering::Acquire)
    } else {
        startup_drain.map_or(0, |drain| drain.boundary)
    }
}

// A transition clones the catalogs before resolving its model scope and defaults.
fn transition_uses_model_catalog(args: &Cli) -> bool {
    args.ollama_catalog_scope().is_some()
        || args
            .model_profiles
            .providers()
            .any(|provider| keeps_relay_catalog(args, &provider))
}

#[derive(Debug, PartialEq, Eq)]
enum ShutdownState {
    None,
    Queued,
    QueuedAtStartup { listing_replied_early: bool },
    Pending(Value),
    CancellingStartupSwitch(Value),
    PendingAfterFailedStartup(Value),
}

impl ShutdownState {
    fn is_pending(&self) -> bool {
        matches!(
            self,
            Self::Pending(_)
                | Self::CancellingStartupSwitch(_)
                | Self::PendingAfterFailedStartup(_)
        )
    }

    fn rejects_new_requests(&self) -> bool {
        !matches!(self, Self::None | Self::PendingAfterFailedStartup(_))
    }

    fn queued_shutdown_index(&self, deferred: &VecDeque<Value>) -> Option<usize> {
        if !matches!(self, Self::Queued | Self::QueuedAtStartup { .. }) {
            return None;
        }
        deferred
            .iter()
            .position(|request| request["type"] == "shutdown")
    }

    fn startup_switch_precedes_shutdown(&self, deferred: &VecDeque<Value>) -> bool {
        matches!(self, Self::QueuedAtStartup { .. })
            && self.queued_shutdown_index(deferred).is_some_and(|index| {
                deferred.iter().take(index).any(|request| {
                    matches!(
                        request["type"].as_str(),
                        Some("switch_session" | "new_session")
                    )
                })
            })
    }
}

fn bypasses_deferred(request: &Value) -> bool {
    matches!(
        request["type"].as_str(),
        Some("abort" | "abort_bash" | "abort_retry" | "extension_ui_response")
    )
}

impl StartupDrain {
    fn contains(&self, received: usize) -> bool {
        received < self.boundary
    }

    // Requests accepted at startup still use the startup ordering, including
    // the controls that can overtake deferred work.
    fn route(
        &self,
        request: Value,
        deferred: &mut VecDeque<Value>,
        shutdown_state: &mut ShutdownState,
        listing_replied_early: bool,
        mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
    ) -> Result<Option<Value>> {
        if self.failed {
            // The destination's queued operations are rejected. Cancellation
            // can still reach an operation already running in the source.
            if matches!(
                request["type"].as_str(),
                Some("abort" | "abort_bash" | "abort_retry")
            ) {
                return Ok(Some(request));
            }
            reject_failed_startup_request(request, shutdown_state, respond)?;
            return Ok(None);
        }
        let shutdown = request["type"] == "shutdown";
        cancel_startup_operations(&request, deferred, &mut respond)?;
        if bypasses_deferred(&request) {
            return Ok(Some(request));
        }
        if defer_request(
            request,
            deferred,
            "too many commands waiting for session startup",
            respond,
        )? && shutdown
        {
            *shutdown_state = ShutdownState::QueuedAtStartup {
                listing_replied_early,
            };
        }
        Ok(None)
    }
}

fn defer_transition_request(request: Value, deferred: &mut VecDeque<Value>) -> Result<()> {
    if request["type"] == "abort_bash" {
        // Transitions start from idle, so only buffered shells can be cancelled.
        cancel_startup_operations(&request, deferred, response)?;
        return response(&request, Ok(None));
    }
    defer_request(
        request,
        deferred,
        "too many commands waiting for session transition",
        response,
    )?;
    Ok(())
}

fn defer_request(
    request: Value,
    deferred: &mut VecDeque<Value>,
    limit_error: &str,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<bool> {
    if deferred.len() >= 256 {
        respond(&request, Err(Error::Config(limit_error.into())))?;
        return Ok(false);
    }
    deferred.push_back(request);
    Ok(true)
}

fn fail_startup(
    start: PendingStart,
    args: &mut Cli,
    boundary: usize,
    deferred: &mut VecDeque<Value>,
    shutdown_state: &mut ShutdownState,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<StartupDrain> {
    if let PendingStart::Replacement {
        request, previous, ..
    } = start
    {
        *args = *previous;
        respond(
            &request,
            Err(Error::Config(
                "session worker exited before completing session_start".into(),
            )),
        )?;
    }
    reject_failed_startup(boundary, deferred, shutdown_state, respond)
}

fn fail_transition(
    request: &Value,
    error: Error,
    accepted: &AtomicUsize,
    deferred: &mut VecDeque<Value>,
    shutdown_state: &mut ShutdownState,
) -> Result<StartupDrain> {
    let boundary = accepted.load(Ordering::Acquire);
    response(request, Err(error))?;
    reject_failed_startup(boundary, deferred, shutdown_state, response)
}

fn reject_failed_startup(
    boundary: usize,
    deferred: &mut VecDeque<Value>,
    shutdown_state: &mut ShutdownState,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<StartupDrain> {
    for queued in deferred.drain(..) {
        reject_failed_startup_request(queued, shutdown_state, &mut respond)?;
    }
    Ok(StartupDrain {
        boundary,
        failed: true,
    })
}

fn reject_failed_startup_request(
    request: Value,
    shutdown_state: &mut ShutdownState,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<()> {
    match request["type"].as_str() {
        Some("shutdown") if !shutdown_state.is_pending() => {
            // Preserve input admission when shutdown first arrives in a failed drain.
            *shutdown_state = if shutdown_state.rejects_new_requests() {
                ShutdownState::Pending(request)
            } else {
                ShutdownState::PendingAfterFailedStartup(request)
            };
            Ok(())
        }
        Some("extension_ui_response") => Ok(()),
        Some("abort" | "abort_bash") => respond(&request, Ok(None)),
        _ => respond(
            &request,
            Err(Error::Config("session startup failed".into())),
        ),
    }
}

fn cancel_startup_operations(
    control: &Value,
    deferred: &mut VecDeque<Value>,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<()> {
    let cancelled: &[&str] = match control["type"].as_str() {
        Some("abort" | "shutdown") => &["prompt", "compact"],
        Some("abort_bash") => &["bash"],
        _ => return Ok(()),
    };
    for _ in 0..deferred.len() {
        let request = deferred.pop_front().expect("buffered command");
        if request["type"]
            .as_str()
            .is_some_and(|name| cancelled.contains(&name))
        {
            respond(&request, Err(Error::Cancelled))?;
        } else {
            deferred.push_back(request);
        }
    }
    Ok(())
}

fn emit_thinking_change(previous: &Cli, args: &Cli) -> Result<()> {
    if previous.thinking.as_deref().unwrap_or("off") != args.thinking.as_deref().unwrap_or("off") {
        emit(json!({"type":"thinking_level_changed","level":args.thinking.as_deref().unwrap_or("off")}))?;
    }
    Ok(())
}

fn session_start_event(
    pending: &mut Option<PendingStart>,
    startup_drain: &mut Option<StartupDrain>,
    accepted: &AtomicUsize,
    event: &Value,
    pid: u32,
    args: &Cli,
) -> Result<bool> {
    if event["type"] != "worker_session_started" {
        return Ok(false);
    }
    if event["pid"] == pid
        && let Some(start) = pending.take()
    {
        let drain = start.complete(args, accepted, response)?;
        // A source worker started by a transition check can report ready
        // after preparation fails. Preserve the outstanding rejection boundary.
        if startup_drain.as_ref().is_none_or(|pending| !pending.failed) {
            *startup_drain = Some(drain);
        }
    }
    Ok(true)
}

struct PendingThinking {
    stage: ThinkingStage,
    request: Value,
    level: String,
}

enum ThinkingStage {
    Starting,
    Sent(uuid::Uuid),
    Settling,
}

fn begin_live_thinking(
    request: &Value,
    worker: &mut Worker,
    args: &mut Cli,
    live_prompt: bool,
) -> Result<Option<PendingThinking>> {
    let requested = request["level"]
        .as_str()
        .ok_or_else(|| Error::Config("invalid thinking level".into()))?;
    let level = super::thinking::resolve(args, requested)?;
    if level == args.thinking.as_deref().unwrap_or("off") {
        response(request, Ok(None))?;
        return Ok(None);
    }
    if !live_prompt {
        return Ok(Some(PendingThinking {
            stage: ThinkingStage::Starting,
            request: request.clone(),
            level,
        }));
    }
    let token = uuid::Uuid::new_v4();
    worker.send(json!({
        "type":"select_live_model", "id":token, "provider":args.provider.id(),
        "model":args.model, "thinking":level,
        "reported_thinking":super::thinking::reported(args).is_some(),
        "reported_reasoning":super::thinking::adopted_reasoning(args),
    }))?;
    Ok(Some(PendingThinking {
        stage: ThinkingStage::Sent(token),
        request: request.clone(),
        level,
    }))
}

fn live_thinking_event(
    pending: &mut Option<PendingThinking>,
    args: &mut Cli,
    event: &Value,
) -> Result<bool> {
    if event["type"] != "response" || event["command"] != "select_live_model" {
        return Ok(false);
    }
    let Some(selection) = pending.as_mut().filter(|selection| {
        matches!(selection.stage, ThinkingStage::Sent(token) if event["id"] == json!(token))
    }) else {
        return Ok(true);
    };
    if event["retryWhenIdle"] == true {
        // The worker settled before staging the change. Use the idle journal
        // path once the run releases its session, with the same public ID.
        selection.stage = ThinkingStage::Settling;
        return Ok(true);
    }
    let selection = pending.take().expect("pending thinking");
    if event["success"] == true {
        let reported = event["data"]["thinking"].as_str();
        let level = reported.map_or(selection.level, str::to_owned);
        let changed = args.thinking.as_deref().unwrap_or("off") != level;
        args.thinking = Some(level);
        if changed {
            emit(json!({"type":"thinking_level_changed","level":args.thinking}))?;
        }
        response(
            &selection.request,
            Ok(reported.map(|_| json!({"level":args.thinking}))),
        )?;
    } else {
        let mut event = event.clone();
        event["command"] = selection.request["type"].clone();
        event.as_object_mut().expect("worker response").remove("id");
        if let Some(id) = selection.request.get("id") {
            event["id"] = id.clone();
        }
        emit(event)?;
    }
    Ok(true)
}

struct PendingMode {
    token: String,
    request: Value,
    dispatch_order: u64,
    applied: bool,
}

fn cancel_transition(
    pending: &Value,
    deferred: &mut std::collections::VecDeque<Value>,
    shutdown_state: &mut ShutdownState,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<()> {
    respond(pending, Ok(Some(json!({"cancelled":true}))))?;
    for queued in deferred.drain(..) {
        respond(
            &queued,
            Err(Error::Config("session transition cancelled".into())),
        )?;
    }
    *shutdown_state = ShutdownState::None;
    Ok(())
}

// A fresh or legacy session may have no mode record for one or both kinds.
// In that case Worker::start already resolved the configured fallback.
fn reconcile_worker_queue_modes(
    session: &Session,
    steering: &mut pi_rs::QueueMode,
    follow_up: &mut pi_rs::QueueMode,
) {
    for record in session.branch() {
        if let pi_rs::Event::QueueModeSelected { kind, mode } = &record.event {
            match kind {
                pi_rs::InputKind::Steer => *steering = *mode,
                pi_rs::InputKind::FollowUp => *follow_up = *mode,
            }
        }
    }
}

fn mode_blocks_dispatch(request: &Value, application_pending: bool) -> bool {
    // Each mode and clear reserves its place in the worker's FIFO. Forward
    // consecutive changes now, or a later clear can miss the resume boundary.
    application_pending
        && !matches!(
            request["type"].as_str(),
            Some("set_steering_mode" | "set_follow_up_mode" | "clear_queue")
        )
}

fn mode_waits_for_settings(request: &Value, worker: &Option<Worker>) -> bool {
    let command = request["type"].as_str().unwrap_or_default();
    (requires_idle(command) && !(command == "set_session_name" && busy(worker)))
        || matches!(
            command,
            "shutdown" | "set_auto_retry" | "set_auto_compaction"
        )
}

// Worker identifiers are private and unique even when RPC ids are missing or repeated.
fn mode_event(pending: &mut Vec<PendingMode>, worker: &mut Worker, event: &mut Value) -> bool {
    let Some(token) = event
        .get("id")
        .and_then(|id| id.get("_rpc_mode_token"))
        .and_then(Value::as_str)
    else {
        return false;
    };
    let Some(index) = pending.iter().position(|item| item.token == token) else {
        return event["type"] == "internal_queue_mode_applied";
    };
    if event["type"] == "internal_queue_mode_applied" {
        if let Ok(mode) = serde_json::from_value::<pi_rs::QueueMode>(event["mode"].clone()) {
            if event["kind"] == "steer" {
                worker.steering_mode = mode;
            } else {
                worker.follow_up_mode = mode;
            }
            pending[index].applied = true;
        }
        return true;
    }
    if event["type"] == "response"
        && matches!(
            event["command"].as_str(),
            Some("set_steering_mode" | "set_follow_up_mode")
        )
    {
        let request = pending.remove(index).request;
        if let Some(id) = request.get("id") {
            event["id"] = id.clone();
        } else if let Some(object) = event.as_object_mut() {
            object.remove("id");
        }
    }
    false
}

fn acknowledge(pending: &mut Vec<Value>, event: &Value) {
    if event["type"] == "response"
        && let Some(index) = pending
            .iter()
            .position(|request| request["id"] == event["id"] && request["type"] == event["command"])
    {
        pending.remove(index);
    }
}

struct PendingInput {
    request: Value,
    worker_id: Value,
    dispatch_order: u64,
    clears_after_read: bool,
}

impl PendingInput {
    fn new(request: Value, dispatch_order: u64) -> Self {
        Self {
            request,
            worker_id: json!({"_rpc_input_token": uuid::Uuid::new_v4()}),
            dispatch_order,
            clears_after_read: false,
        }
    }
}

fn acknowledge_input(
    pending: &mut Vec<PendingInput>,
    event: &mut Value,
    eof_clear_timed_out: bool,
) {
    if event["type"] == "response"
        && let Some(index) = pending.iter().position(|pending| {
            pending.worker_id == event["id"] && pending.request["type"] == event["command"]
        })
    {
        let pending = pending.remove(index);
        if eof_clear_timed_out && pending.clears_after_read && event["success"] == false {
            event["error"] = json!(CLEAR_STOPPED);
        }
        if let Some(id) = pending.request.get("id") {
            event["id"] = id.clone();
        } else {
            event.as_object_mut().expect("worker response").remove("id");
        }
    }
}

pub(super) const STREAMING_BEHAVIOR_REQUIRED: &str = "streamingBehavior is required while running";

fn submit_prompt(
    pending: &PendingInput,
    args: &Cli,
    worker: &mut Option<Worker>,
    active_command: Option<super::process::RpcModelRun>,
) -> Result<()> {
    use pi_rs::{InputKind, QueuedInput, QueuedMessage};
    let request = &pending.request;
    let name = request["type"].as_str().expect("prompt command");
    let images: Vec<pi_rs::ImageContent> = request
        .get("images")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()?
        .unwrap_or_default();
    for image in &images {
        image.validate()?;
    }
    let message = request["message"].as_str().unwrap_or_default();
    if request["message"].as_str().is_none() && images.is_empty() {
        return Err(Error::Config("message or images are required".into()));
    }
    let streaming_kind = match request["streamingBehavior"].as_str() {
        Some("steer") => Some(InputKind::Steer),
        Some("followUp") => Some(InputKind::FollowUp),
        _ => None,
    };
    if let Some(run) = active_command {
        return worker
            .as_mut()
            .expect("active command worker")
            .send_active_prompt(
                args,
                json!({
                    "type":"active_prompt","run":run,"content":message,
                    "images":images,"kind":streaming_kind,"id":pending.worker_id
                }),
            );
    }
    let queue_kind = match name {
        "steer" => Some(InputKind::Steer),
        "follow_up" => Some(InputKind::FollowUp),
        _ if worker
            .as_ref()
            .is_some_and(|worker| worker.operation_busy()) =>
        {
            Some(streaming_kind.ok_or_else(|| Error::Config(STREAMING_BEHAVIOR_REQUIRED.into()))?)
        }
        _ => None,
    };
    if let Some(kind) = queue_kind {
        // Keep the originating operation even for a worker-started continuation.
        // A reserved submission can still be settling when its phase turns idle.
        let prompt_operation = if name == "prompt" {
            worker.as_ref().and_then(|worker| {
                let (operation, phase) = worker.rpc_phase();
                let operation = if phase == 0 {
                    worker.rpc_pending_submission().unwrap_or(operation)
                } else {
                    operation
                };
                (operation != 0).then_some(operation)
            })
        } else {
            None
        };
        let queued = QueuedMessage {
            input: QueuedInput {
                id: uuid::Uuid::new_v4(),
                kind,
                content: message.into(),
            },
            images,
        };
        Worker::control(
            worker,
            args,
            json!({
                "type":"queue_input","message":queued,"command":name,"id":pending.worker_id,
                "_rpc_prompt_operation":prompt_operation
            }),
        )
    } else {
        Worker::submit(
            worker,
            args,
            json!({"type":"prompt","content":message,"images":images,"rpc":true,"id":pending.worker_id}),
        )
    }
}

// Pi's JSONL reader decodes malformed UTF-8 with replacement and splits only
// on LF. A trailing CR is removed even on the final unterminated record.
fn read_rpc_line(input: &mut impl BufRead) -> std::io::Result<Option<String>> {
    let mut bytes = Vec::new();
    if input.read_until(b'\n', &mut bytes)? == 0 {
        return Ok(None);
    }
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    if bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
}

#[cfg(test)]
mod jsonl_framing_tests {
    use super::{parse_request, read_rpc_line};
    use std::io::BufReader;

    #[test]
    fn unescaped_control_characters_use_v8_error_positions() {
        for (input, expected) in [
            (
                "{\"x\":\"a\tb\"}",
                "Bad control character in string literal in JSON at position 7 (line 1 column 8)",
            ),
            (
                "{\"x\":\"\u{1}\"}",
                "Bad control character in string literal in JSON at position 6 (line 1 column 7)",
            ),
            (
                "{\"x\":\"😀\rb\"}",
                "Bad control character in string literal in JSON at position 8 (line 1 column 9)",
            ),
            (
                "{\"x\":\"\\q\t\"}",
                "Bad escaped character in JSON at position 7 (line 1 column 8)",
            ),
            (
                "\"\\ud800\t\"",
                "Bad control character in string literal in JSON at position 7 (line 1 column 8)",
            ),
            (
                "\"\\udc00\t\"",
                "Bad control character in string literal in JSON at position 7 (line 1 column 8)",
            ),
            (
                "\"x\n\\q\"",
                "Bad control character in string literal in JSON at position 2 (line 1 column 3)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        let error = parse_request("\"\\ud800\\q\t\"").unwrap_err().to_string();
        assert!(!error.contains("Bad control character"), "{error}");
    }

    #[test]
    fn reads_lossy_utf8_with_lf_framing_and_final_cr() {
        let bytes =
            b"{\"id\":\"\xe3\x81\x82\xff\"}\r\n\n{\"id\":\"\xe2\x80\xa8\"}\n{\"id\":\"last\"}\r";
        let mut input = BufReader::with_capacity(1, &bytes[..]);
        assert_eq!(
            read_rpc_line(&mut input).unwrap().unwrap(),
            "{\"id\":\"あ�\"}"
        );
        assert_eq!(read_rpc_line(&mut input).unwrap().unwrap(), "");
        assert_eq!(
            read_rpc_line(&mut input).unwrap().unwrap(),
            "{\"id\":\"\u{2028}\"}"
        );
        assert_eq!(
            read_rpc_line(&mut input).unwrap().unwrap(),
            "{\"id\":\"last\"}"
        );
        assert!(read_rpc_line(&mut input).unwrap().is_none());
    }
    #[test]
    fn minus_at_eof_uses_v8_positions_without_masking_errors() {
        for (input, expected) in [
            ("{\"n\":-", "position 6 (line 1 column 7)"),
            ("[ -", "position 3 (line 1 column 4)"),
            ("{\"😀\":-", "position 7 (line 1 column 8)"),
            ("[\r\n -", "position 5 (line 2 column 3)"),
            ("-", "position 1 (line 1 column 2)"),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains("No number after minus sign in JSON"),
                "{input:?}: {error}"
            );
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        for (input, expected) in [
            ("[1e-", "Exponent part is missing a number in JSON"),
            ("{\"n\":1.", "Unterminated fractional number in JSON"),
            ("[1,] -", "Unexpected token ']'"),
            ("{\"bad\":,\"n\":-", "Unexpected token ','"),
            ("[01,-", "Unexpected number in JSON"),
            ("[1e400,-", "number out of range"),
            (r#"["\ud800",-"#, "unexpected end of hex escape"),
            ("{\"n\":\"-", "Unterminated string in JSON"),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        for (input, expected) in [
            (r#"{"n":-2}"#, serde_json::json!({"n":-2})),
            (r#"{"n":-2.5e-3}"#, serde_json::json!({"n":-0.0025})),
            (r#"{"n":"-"}"#, serde_json::json!({"n":"-"})),
        ] {
            assert_eq!(parse_request(input).unwrap(), expected, "{input:?}");
        }
    }

    #[test]
    fn unfinished_fractions_at_eof_use_v8_positions_without_masking_errors() {
        for (input, expected) in [
            ("{\"n\":1.", "position 7 (line 1 column 8)"),
            ("{\"😀\":-2.", "position 9 (line 1 column 10)"),
            ("[0.", "position 3 (line 1 column 4)"),
            ("[\r\n -12.", "position 8 (line 2 column 6)"),
            ("1.", "position 2 (line 1 column 3)"),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains("Unterminated fractional number in JSON"),
                "{input:?}: {error}"
            );
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        for (input, expected) in [
            ("[1,] 1.", "Unexpected token ']'"),
            ("{\"bad\":,\"n\":1.", "Unexpected token ','"),
            ("[01.", "Unexpected number in JSON"),
            ("[1e400,1.", "number out of range"),
            (r#"["\ud800",1."#, "unexpected end of hex escape"),
            ("{\"n\":\"1.", "Unterminated string in JSON"),
            (
                "{\"n\":1.0",
                "Expected ',' or '}' after property value in JSON",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        for (input, expected) in [
            (r#"{"n":1.0}"#, serde_json::json!({"n":1.0})),
            (r#"{"n":-2.5e-3}"#, serde_json::json!({"n":-0.0025})),
            (r#"{"n":"1."}"#, serde_json::json!({"n":"1."})),
        ] {
            assert_eq!(parse_request(input).unwrap(), expected, "{input:?}");
        }
    }

    #[test]
    fn unfinished_exponents_at_eof_use_v8_positions_without_masking_errors() {
        for (input, expected) in [
            ("{\"n\":1e", "position 7 (line 1 column 8)"),
            ("{\"n\":1e+", "position 8 (line 1 column 9)"),
            ("{\"n\":1e-", "position 8 (line 1 column 9)"),
            ("{\"😀\":-2E-", "position 10 (line 1 column 11)"),
            ("[\r\n 1e+", "position 7 (line 2 column 5)"),
            ("[\r1E", "position 4 (line 2 column 3)"),
            ("1e", "position 2 (line 1 column 3)"),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains("Exponent part is missing a number in JSON"),
                "{input:?}: {error}"
            );
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        for input in [
            "[1,] 1e",
            r#"["\ud800",1e"#,
            "[1e400,1e",
            "{\"bad\":,\"n\":1e",
            "{\"n\":\"1e",
            "{\"n\":01e",
            "{\"n\":1e2",
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                !error.contains("Exponent part is missing a number"),
                "{input:?}: {error}"
            );
        }
        for input in [r#"{"n":1e2}"#, r#"{"n":-2E-3}"#, r#"{"n":"1e+"}"#] {
            assert!(parse_request(input).is_ok(), "{input:?}");
        }
    }

    #[test]
    fn truncated_json_objects_and_nested_commas_report_pi_diagnostics() {
        for (input, expected) in [
            (
                r#"{"x""#,
                "Expected ':' after property name in JSON at position 4 (line 1 column 5)",
            ),
            (
                r#"{"x": "y""#,
                "Expected ',' or '}' after property value in JSON at position 9 (line 1 column 10)",
            ),
            (
                r#"{"x": 1,"#,
                "Expected double-quoted property name in JSON at position 8 (line 1 column 9)",
            ),
            (r#"{"x":[1,"#, "Unexpected end of JSON input"),
            (r#"[{"x":0},"#, "Unexpected end of JSON input"),
            (
                r#"{"x":[{"nested""#,
                "Expected ':' after property name in JSON at position 15 (line 1 column 16)",
            ),
            (
                r#"{"a": { "b": 2 }"#,
                "Expected ',' or '}' after property value in JSON at position 16 (line 1 column 17)",
            ),
            (
                "{\"😀\":1,\r\n ",
                "Expected double-quoted property name in JSON at position 11 (line 2 column 2)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.ends_with(&format!("Failed to parse command: {expected}")),
                "{input:?}: {error}"
            );
        }

        let too_long = format!(r#"{{"{}""#, "x".repeat(super::JSON_DIAGNOSTIC_RETRY_LIMIT));
        let error = parse_request(&too_long).unwrap_err().to_string();
        assert!(error.contains("EOF while parsing an object"), "{error}");
    }

    #[test]
    fn malformed_json_structure_reports_pi_diagnostics() {
        for (input, expected) in [
            (
                "{x:1}",
                "Expected property name or '}' in JSON at position 1 (line 1 column 2)",
            ),
            (
                r#"{"é":0, bad:1}"#,
                "Expected double-quoted property name in JSON at position 8 (line 1 column 9)",
            ),
            (
                "{\r\n \"😀\":1,\r  }",
                "Expected double-quoted property name in JSON at position 14 (line 3 column 3)",
            ),
            (
                r#"{"😀":1,}"#,
                "Expected double-quoted property name in JSON at position 8 (line 1 column 9)",
            ),
            (
                r#"{"a" 1}"#,
                "Expected ':' after property name in JSON at position 5 (line 1 column 6)",
            ),
            (
                r#"{"a":1 "b":2}"#,
                "Expected ',' or '}' after property value in JSON at position 7 (line 1 column 8)",
            ),
            (
                "[\r\n 1 2]",
                "Expected ',' or ']' after array element in JSON at position 6 (line 2 column 4)",
            ),
            (
                "true false",
                "Unexpected non-whitespace character after JSON at position 5 (line 1 column 6)",
            ),
            (
                r#""😀"🚧"#,
                "Unexpected non-whitespace character after JSON at position 4 (line 1 column 5)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.ends_with(&format!("Failed to parse command: {expected}")),
                "{input:?}: {error}"
            );
        }
    }

    #[test]
    fn malformed_json_numbers_report_pi_diagnostics_at_the_first_invalid_character() {
        for (input, expected) in [
            (
                "-x",
                "No number after minus sign in JSON at position 1 (line 1 column 2)",
            ),
            (
                "[-\n1]",
                "No number after minus sign in JSON at position 2 (line 1 column 3)",
            ),
            (
                r#"{"😀": -}"#,
                "No number after minus sign in JSON at position 8 (line 1 column 9)",
            ),
            (
                "1. ",
                "Unterminated fractional number in JSON at position 2 (line 1 column 3)",
            ),
            (
                r#"{"😀":1.💥}"#,
                "Unterminated fractional number in JSON at position 8 (line 1 column 9)",
            ),
            (
                "1e--1",
                "Exponent part is missing a number in JSON at position 3 (line 1 column 4)",
            ),
            (
                "[\r\n1e+]",
                "Exponent part is missing a number in JSON at position 6 (line 2 column 4)",
            ),
            (
                "-01",
                "Unexpected number in JSON at position 2 (line 1 column 3)",
            ),
            (
                r#"{"n":01}"#,
                "Unexpected number in JSON at position 6 (line 1 column 7)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.ends_with(&format!("Failed to parse command: {expected}")),
                "{input:?}: {error}"
            );
        }
    }

    #[test]
    fn truncated_json_reports_pi_eof_diagnostics() {
        for (input, expected) in [
            ("[", "Unexpected end of JSON input"),
            ("[1,", "Unexpected end of JSON input"),
            (
                "[1",
                "Expected ',' or ']' after array element in JSON at position 2 (line 1 column 3)",
            ),
            (
                "{",
                "Expected property name or '}' in JSON at position 1 (line 1 column 2)",
            ),
            (
                "\"😺",
                "Unterminated string in JSON at position 3 (line 1 column 4)",
            ),
            (
                "[\n1",
                "Expected ',' or ']' after array element in JSON at position 3 (line 2 column 2)",
            ),
            (
                "\"😺\\ntext",
                "Unterminated string in JSON at position 9 (line 1 column 10)",
            ),
            (
                "\"a\\\\",
                "Unterminated string in JSON at position 4 (line 1 column 5)",
            ),
            (
                "\"\\uDC00",
                "Unterminated string in JSON at position 7 (line 1 column 8)",
            ),
            (
                "\"\\uDC00\\uDC00",
                "Unterminated string in JSON at position 13 (line 1 column 14)",
            ),
            (
                "{\"a\":\"\\uD800hello",
                "Unterminated string in JSON at position 17 (line 1 column 18)",
            ),
            (
                "[\r\n1",
                "Expected ',' or ']' after array element in JSON at position 4 (line 2 column 2)",
            ),
            (
                "[\r1",
                "Expected ',' or ']' after array element in JSON at position 3 (line 2 column 2)",
            ),
            (
                "[1\r",
                "Expected ',' or ']' after array element in JSON at position 3 (line 2 column 1)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains(&format!("Failed to parse command: {expected}")),
                "{input:?}: {error}"
            );
        }
    }

    #[test]
    fn unfinished_escapes_report_v8_diagnostic() {
        for (input, expected) in [
            ("\"a\\", "Unexpected end of JSON input"),
            (
                "\"a\\u",
                "Bad Unicode escape in JSON at position 4 (line 1 column 5)",
            ),
            (
                "\"a\\u1",
                "Bad Unicode escape in JSON at position 5 (line 1 column 6)",
            ),
            (
                "\"a\\u12",
                "Bad Unicode escape in JSON at position 6 (line 1 column 7)",
            ),
            (
                "\"a\\u123",
                "Bad Unicode escape in JSON at position 7 (line 1 column 8)",
            ),
            (
                "{\"x\":\"😺\\u1",
                "Bad Unicode escape in JSON at position 11 (line 1 column 12)",
            ),
            (
                "[\r\n\"x\\u12",
                "Bad Unicode escape in JSON at position 9 (line 2 column 7)",
            ),
            ("[\"a\\\\u12\\", "Unexpected end of JSON input"),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains(&format!("Failed to parse command: {expected}")),
                "{input:?}: {error}"
            );
        }
    }

    #[test]
    fn incomplete_escape_does_not_hide_earlier_syntax_errors() {
        let input = "[false,] \"x\\u1";
        let error = serde_json::from_str::<serde_json::Value>(input).unwrap_err();
        assert_eq!(
            super::json_syntax_diagnostic(input, &error),
            format!("Unexpected token ']', \"{input}\" is not valid JSON")
        );
    }

    #[test]
    fn invalid_escapes_report_v8_diagnostics() {
        for (input, expected) in [
            (
                "\"\\x\"",
                "Bad escaped character in JSON at position 2 (line 1 column 3)",
            ),
            (
                "\"\\q\"",
                "Bad escaped character in JSON at position 2 (line 1 column 3)",
            ),
            (
                "\"\\u12x4\"",
                "Bad Unicode escape in JSON at position 5 (line 1 column 6)",
            ),
            (
                "\"\\u1\"",
                "Bad Unicode escape in JSON at position 4 (line 1 column 5)",
            ),
            (
                "{\"x\":\"😺\\x\"}",
                "Bad escaped character in JSON at position 9 (line 1 column 10)",
            ),
            (
                "[\r\n\"\\u12z4\"]",
                "Bad Unicode escape in JSON at position 8 (line 2 column 6)",
            ),
            (
                "\"x\\q\\u1",
                "Bad escaped character in JSON at position 3 (line 1 column 4)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains(&format!("Failed to parse command: {expected}")),
                "{input:?}: {error}"
            );
        }
        let input = "[false,] \"x\\q\"";
        let error = serde_json::from_str::<serde_json::Value>(input).unwrap_err();
        assert_eq!(
            super::json_syntax_diagnostic(input, &error),
            format!("Unexpected token ']', \"{input}\" is not valid JSON")
        );

        let input = r#""\uDC00\x""#;
        let error = serde_json::from_str::<serde_json::Value>(input).unwrap_err();
        assert_eq!(
            super::json_syntax_diagnostic(input, &error),
            error.to_string()
        );
    }

    #[test]
    fn controls_after_surrogates_in_other_strings_match_v8() {
        for (input, expected) in [
            ("[\"\\ud800\",\"a\t\"]", "position 12 (line 1 column 13)"),
            (
                "{\"あ\":\"\\udc00\",\"x\":\"😺\r\"}",
                "position 21 (line 1 column 22)",
            ),
            (
                "[\"\\ud800\",\"\\ud83d\\ude00\",\"\t\"]",
                "position 26 (line 1 column 27)",
            ),
            (
                "[\"\\ud800\",\"\\\\ud800\t\"]",
                "position 18 (line 1 column 19)",
            ),
            (
                "[\"\\\\ud800\",\"\\udc00\",\"x\\\"y\t\"]",
                "position 25 (line 1 column 26)",
            ),
            (
                "{\r\n\"😀\":\"\\ud800\",\r\n\"other\":\"x\u{1}\"}",
                "position 29 (line 3 column 11)",
            ),
            (
                "[\"\\ud800\",\"\\udbff\\udfff\",\"\\udc00\",\"\t\"]",
                "position 35 (line 1 column 36)",
            ),
        ] {
            let error = parse_request(input).unwrap_err().to_string();
            assert!(
                error.contains("Bad control character"),
                "{input:?}: {error}"
            );
            assert!(error.contains(expected), "{input:?}: {error}");
        }
        // A successful sanitized parse is diagnostic-only; the actual RPC
        // request still rejects a lone surrogate and does not change values.
        let input = r#"{"type":"\ud800"}"#;
        let original = serde_json::from_str::<serde_json::Value>(input).unwrap_err();
        assert_eq!(
            super::json_syntax_diagnostic(input, &original),
            original.to_string()
        );
        assert!(parse_request(input).is_err());
        let valid = parse_request(r#"{"type":"\ud83d\ude00"}"#).unwrap();
        assert_eq!(valid["type"], "😀");
    }

    #[test]
    fn surrogate_retry_respects_first_error_and_resource_boundaries() {
        for input in [
            "[\"\\ud800\" false,\"\t\"]",
            "[\"\\ud800\",\"\\q\",\"\t\"]",
            "[\"\\ud800\",\"\\u12xz\",\"\t\"]",
            "[\"\\ud800\",1e400,\"\t\"]",
            "[\"\\ud800\",]",
        ] {
            let error = serde_json::from_str::<serde_json::Value>(input).unwrap_err();
            assert_eq!(
                super::json_syntax_diagnostic(input, &error),
                error.to_string(),
                "{input:?}"
            );
        }
        let deep = format!(
            "[\"\\ud800\",{}0{},\"\t\"]",
            "[".repeat(130),
            "]".repeat(130)
        );
        let error = serde_json::from_str::<serde_json::Value>(&deep).unwrap_err();
        assert_eq!(
            super::json_syntax_diagnostic(&deep, &error),
            error.to_string()
        );
        let prefix = "[\"\\ud800\",\"";
        let suffix = "\t\"]";
        for (size, mapped) in [
            (super::JSON_DIAGNOSTIC_RETRY_LIMIT, true),
            (super::JSON_DIAGNOSTIC_RETRY_LIMIT + 1, false),
        ] {
            let input = format!(
                "{prefix}{}{suffix}",
                "a".repeat(size - prefix.len() - suffix.len())
            );
            let error = serde_json::from_str::<serde_json::Value>(&input).unwrap_err();
            let actual = super::json_syntax_diagnostic(&input, &error);
            assert_eq!(
                actual.contains("Bad control character"),
                mapped,
                "size={size}: {actual}"
            );
            if !mapped {
                assert_eq!(actual, error.to_string());
            }
        }
    }

    #[test]
    fn surrogate_errors_do_not_hide_other_syntax_errors() {
        for input in [
            "\"\\uDC00\"",
            "\"\\uDC00\" trailing \"unfinished",
            "\"\\uDC00\\x",
            "\"\\uDC00\\u12",
            "[\"\\ud800\" false,\"\t\"]",
        ] {
            let error = serde_json::from_str::<serde_json::Value>(input).unwrap_err();
            assert_eq!(
                super::json_syntax_diagnostic(input, &error),
                error.to_string(),
                "{input:?}"
            );
        }
    }
}

fn parse_request(line: &str) -> Result<Value> {
    match serde_json::from_str(line) {
        Ok(Value::Null) => Err(Error::Config(
            "Failed to parse command: expected a JSON object".into(),
        )),
        Ok(request) => Ok(request),
        Err(error) => Err(Error::Config(format!(
            "Failed to parse command: {}",
            json_syntax_diagnostic(line, &error)
        ))),
    }
}

fn requires_idle(name: &str) -> bool {
    matches!(
        name,
        "new_session"
            | "switch_session"
            | "fork"
            | "clone"
            | "set_model"
            | "cycle_model"
            | "set_thinking_level"
            | "cycle_thinking_level"
            | "set_session_name"
            | "edit_context"
    )
}

#[cfg(test)]
fn command(request: &Value, args: &mut Cli, worker: &mut Option<Worker>) -> Result<Option<Value>> {
    command_cancellable(request, args, worker, None).map(|(data, _)| data)
}
fn command_cancellable(
    request: &Value,
    args: &mut Cli,
    worker: &mut Option<Worker>,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> Result<(Option<Value>, Option<uuid::Uuid>)> {
    let name = request["type"].as_str().unwrap_or_default();
    if requires_idle(name) && busy(worker) {
        return Err(Error::Config(format!(
            "command {name:?} is unavailable in the current state"
        )));
    }
    let data: Result<Option<Value>> = match name {
        "abort" | "abort_bash" => Ok(None),
        name if snapshot_command(name) => {
            let session = Session::snapshot(&args.session)?;
            Ok(Some(snapshot_response(
                request,
                &session,
                &args.session,
                args.effective_context_window(),
                state_flags(args, worker)?,
            )?))
        }

        "get_available_models" => {
            let models = available_models(args, true)?;
            Ok(Some(models.list_response(args)))
        }
        "cycle_model" => cycle_model(args, cancelled),
        "get_available_thinking_levels" => {
            Ok(Some(json!({"levels":super::thinking::available(args)})))
        }
        "set_thinking_level" => {
            let level = request["level"]
                .as_str()
                .ok_or_else(|| Error::Config("invalid thinking level".into()))?;
            super::thinking::set(args, level)?;
            Ok(None)
        }
        "cycle_thinking_level" => Ok(Some(
            super::thinking::cycle(args)?.map_or(Value::Null, |level| json!({"level":level})),
        )),

        "switch_session" => {
            let path = request["sessionPath"]
                .as_str()
                .ok_or_else(|| Error::Config("sessionPath is required".into()))?;
            let path = args.workspace.join(path);
            if Worker::check_session_transition_cancellable(
                cancelled,
                Some(worker),
                args,
                pi_rs::BeforeSessionTransition::Switch {
                    reason: pi_rs::SessionSwitchReason::Resume,
                    target_session_file: Some(path.clone()),
                },
            )? {
                return Ok((Some(json!({"cancelled":true})), None));
            }
            switch_session(args, &path)?;
            Ok(Some(json!({"cancelled":false})))
        }
        "fork" | "clone" => {
            let session = Session::open(&args.session)?;
            let entries = super::rpc_entries::Entries::new(&session);
            entries.ensure_valid()?;
            let (entry_id, position, target, text) = if name == "fork" {
                let invalid = || Error::Config("Invalid entry ID for forking".into());
                let entry = record_id(&request["entryId"]).map_err(|_| invalid())?;
                if !entries.is_user_message(entry) {
                    return Err(invalid());
                }
                let id = super::rpc_entries::editable_record(&session, entry)?;
                let record = session
                    .records()
                    .iter()
                    .find(|record| record.id == id)
                    .ok_or_else(invalid)?;
                match &record.event {
                    pi_rs::Event::User { content, .. }
                    | pi_rs::Event::UserWithImages { content, .. } => {
                        let source = &session.records()[entry as usize - 1];
                        (
                            entry,
                            pi_rs::ForkPosition::Before,
                            source.parent.unwrap_or(1),
                            Some(content.clone()),
                        )
                    }
                    _ => return Err(invalid()),
                }
            } else {
                if !entries.has_leaf() {
                    return Err(Error::Config(
                        "Cannot clone session: no current entry selected".into(),
                    ));
                }
                (
                    session.head(),
                    pi_rs::ForkPosition::At,
                    session.head(),
                    None,
                )
            };
            // The worker opens the journal to ask its extensions.
            drop(entries);
            drop(session);
            if Worker::check_session_transition_cancellable(
                cancelled,
                Some(worker),
                args,
                pi_rs::BeforeSessionTransition::Fork { entry_id, position },
            )? {
                return Ok((Some(json!({"cancelled":true})), None));
            }
            let session = Session::open(&args.session)?;
            let destination = if args.no_session {
                args.session
                    .with_file_name(format!("{}.jsonl", uuid::Uuid::new_v4()))
            } else {
                interactive::session_path(&args.workspace, args.session_dir.as_deref())
            };
            let session_id = sessions::fork(
                &session,
                &args.session,
                target,
                &destination,
                &args.workspace,
            )?;
            drop(session);
            let retry_discovery = std::mem::take(&mut args.selection_discovery_retry);
            let switched = switch_session_with_id(args, &destination, Some(session_id));
            args.selection_discovery_retry = retry_discovery;
            switched?;
            let mut data = json!({"cancelled":false});
            if let Some(text) = text {
                data["text"] = json!(text);
            }
            if request["includeNative"] == true {
                data["sessionFile"] = json!(args.session);
            }
            return Ok((Some(data), Some(session_id)));
        }

        "new_session" => {
            let parent = match request.get("parentSession") {
                None | Some(Value::Null) => None,
                Some(Value::String(path)) => Some(path.as_str()).filter(|path| !path.is_empty()),
                Some(_) => return Err(Error::Config("parentSession must be a string".into())),
            };
            if Worker::check_session_transition_cancellable(
                cancelled,
                Some(worker),
                args,
                pi_rs::BeforeSessionTransition::Switch {
                    reason: pi_rs::SessionSwitchReason::New,
                    target_session_file: None,
                },
            )? {
                return Ok((Some(json!({"cancelled":true})), None));
            }
            prepare_new_session(args, parent)?;
            Ok(Some(json!({"cancelled":false})))
        }
        "set_model" => {
            let provider_value = request.get("provider");
            let model_field = request.get("modelId");
            let current_provider = args.provider.clone();
            let (Some(provider_id), Some(model)) = (
                provider_value.map_or(Some(current_provider.id()), Value::as_str),
                model_field.and_then(Value::as_str),
            ) else {
                let display = |value: Option<&Value>| match value {
                    Some(value) => js_command_string(value),
                    None => Ok("undefined".into()),
                };
                return Err(Error::Config(format!(
                    "Model not found: {}/{}",
                    match provider_value {
                        Some(value) => display(Some(value))?,
                        None => args.provider.id().to_owned(),
                    },
                    display(model_field)?
                )));
            };
            let not_found = || Error::Config(format!("Model not found: {provider_id}/{model}"));
            let provider = args
                .model_profiles
                .provider(provider_id)
                .filter(|provider| provider.id() == provider_id)
                .ok_or_else(not_found)?;
            if model.is_empty() {
                return Err(not_found());
            }
            let (value, llama_chat) = if args
                .model_profiles
                .model_ids(&provider)
                .iter()
                .any(|id| id == model)
            {
                (model_value(args, &provider, model), None)
            } else {
                if provider_id == "openrouter" && !args.model_profiles.has_openrouter_catalog() {
                    // The active model can suspend the account filter. Check the
                    // requested route's snapshot before considering live discovery.
                    let mut destination = args.clone();
                    destination.provider = provider.clone();
                    destination.model = model.to_owned();
                    destination.model_is_literal = true;
                    let profiles =
                        crate::openrouter_catalog::reuse(&destination, args.model_profiles.clone());
                    if profiles.has_openrouter_catalog()
                        && !profiles.has_model_definition(&provider, model)
                    {
                        return Err(not_found());
                    }
                }
                // Keep exact IDs from the last successful relay discovery.
                // Before the first success, allow a saved retired ID retained in the scope.
                let retained = keeps_relay_catalog(args, &provider)
                    && args.advertised_models(&provider).map_or_else(
                        || {
                            args.is_retired_qwen_relay_model(&provider, model)
                                && (args.model_scope.iter().any(|choice| {
                                    choice.provider == provider && choice.model == model
                                }) || args.initial_selection.as_ref().is_some_and(|initial| {
                                    initial.provider == provider
                                        && initial.model == model
                                        && initial.endpoint == args.endpoint_for(&provider)
                                }))
                        },
                        |ids| ids.iter().any(|id| id == model),
                    );
                let generation = next_model_generation(args);
                let mut current = args.clone();
                current.model_profiles.relay_model_override = None;
                let selected = provider.clone();
                let candidate = model.to_owned();
                let discovered = super::model_selection::discover_models(move || async move {
                    let probe = current.allow_endpoint_probes(current.endpoint_for(&selected));
                    let generated_router = selected.id() == "llama.cpp"
                        && current
                            .model_profiles
                            .llama_router(current.endpoint_for(&selected))
                            .is_some();
                    let retained =
                        retained.then(|| (model_value(&current, &selected, &candidate), None));
                    if !probe && !generated_router {
                        return Ok((retained, None));
                    }
                    let catalog =
                        super::model_selection::catalog(&current, selected, probe).await?;
                    let retained = retained.filter(|_| catalog.advertised_models.is_none());
                    let restore_catalog = restorable_catalog(&current, &catalog, generation);
                    if !catalog.models.contains(&candidate) {
                        return Ok((retained, restore_catalog));
                    }
                    let details = catalog
                        .details(std::slice::from_ref(&candidate), &current)
                        .await;
                    let radius = catalog.discovered_radius_catalog().await;
                    let metadata = radius
                        .as_ref()
                        .and_then(|radius| radius.metadata(&candidate));
                    remember_model_metadata(
                        &current,
                        &catalog.provider,
                        &candidate,
                        details.get(&candidate),
                        metadata,
                        generation,
                    );
                    let mut model =
                        model_value_without_cache(&current, &catalog.provider, &candidate);
                    apply_radius_metadata(
                        &current,
                        &catalog.provider,
                        &candidate,
                        metadata,
                        &mut model,
                    );
                    Ok((
                        Some((
                            model_with_input_details(model, details.get(&candidate)),
                            catalog.llama_chat,
                        )),
                        restore_catalog,
                    ))
                });
                let (selection, restore_catalog) = discovered?;
                if let Some(catalog) = restore_catalog {
                    args.remember_advertised_models(catalog);
                }
                selection.ok_or_else(not_found)?
            };
            let mode = if let Some(catalog) = llama_chat {
                args.llama_chat_catalog = Some(catalog);
                crate::ModelChangeMode::IdleWithFreshCatalog
            } else {
                crate::ModelChangeMode::Idle
            };
            let selected = args.prepare_model_change(
                provider,
                model.to_owned(),
                None,
                pi_rs::ModelSelectSource::Set,
                mode,
            )?;
            // Preparing the selection can restore the destination account catalog.
            if provider_id == "openrouter"
                && selected.model_profiles.has_openrouter_catalog()
                && !selected
                    .model_profiles
                    .has_model_definition(&selected.provider, &selected.model)
            {
                return Err(not_found());
            }
            selected.record_model_selection(&mut selected.open_session()?)?;
            let cleared_alias = args.provider == selected.provider
                && args.model == selected.model
                && args.saved_relay_model().is_some();
            let value = if !cleared_alias
                && args.model_profiles.revision() == selected.model_profiles.revision()
            {
                value
            } else {
                model_value(&selected, &selected.provider, &selected.model)
            };
            *args = selected;
            Ok(Some(value))
        }
        "edit_context" => {
            let session = &mut Session::open(&args.session)?;
            let target = super::rpc_entries::editable_record(
                session,
                record_id(request.get("targetId").unwrap_or(&request["target"]))?,
            )?;
            let replacement = request
                .get("replacement")
                .ok_or_else(|| Error::Config("replacement is required".into()))?;
            let replacement = if replacement.is_null() {
                None
            } else {
                Some(serde_json::from_value(
                    replacement.get("content").unwrap_or(replacement).clone(),
                )?)
            };
            session.edit_context(target, replacement)?;
            Ok(None)
        }
        "set_session_name" => {
            let name = session_name(request)?;
            let mut session = Session::open(&args.session)?;
            session.set_name(&name)?;
            drop(session);
            emit(json!({"type":"session_info_changed","name":name}))?;
            Worker::notify_session_name(worker, args, Some(name))?;
            Ok(None)
        }
        "export_html" => {
            if args.no_session {
                return Err(Error::Config(
                    "Cannot export in-memory session to HTML".into(),
                ));
            }
            let session = Session::snapshot(&args.session)?;
            if !session.records().iter().any(|record| {
                matches!(
                    record.event,
                    pi_rs::Event::User { .. }
                        | pi_rs::Event::UserWithImages { .. }
                        | pi_rs::Event::Assistant { .. }
                )
            }) {
                return Err(Error::Config(
                    "Nothing to export yet - start a conversation first".into(),
                ));
            }
            let path = request["outputPath"]
                .as_str()
                .filter(|path| !path.is_empty())
                .map(pi_rs_coding_agent::normalize_path)
                .transpose()?
                .unwrap_or_else(|| sessions::default_html_destination(&args.session));
            sessions::export_html(&session, &args.session, &path)?;
            Ok(Some(json!({"path":path})))
        }

        _ => {
            let command = match request.get("type") {
                Some(value) => js_command_string(value)?,
                None => "undefined".into(),
            };
            Err(Error::Config(format!("Unknown command: {command}")))
        }
    };
    Ok((data?, None))
}

// The upstream diagnostic interpolates the unvalidated JSON value in a JS
// template literal. Array joining treats null elements as empty strings.
fn js_command_string(value: &Value) -> Result<String> {
    match value {
        Value::Null => Ok("null".into()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Number(value) => Ok(ryu_js::Buffer::new()
            .format(value.as_f64().expect("JSON number"))
            .to_owned()),
        Value::String(value) => Ok(value.clone()),
        Value::Array(values) => values
            .iter()
            .map(|value| {
                if value.is_null() {
                    Ok(String::new())
                } else {
                    js_command_string(value)
                }
            })
            .collect::<Result<Vec<_>>>()
            .map(|values| values.join(",")),
        Value::Object(value) if value.contains_key("toString") => Err(Error::Config(
            "Cannot convert object to primitive value".into(),
        )),
        Value::Object(_) => Ok("[object Object]".into()),
    }
}

pub(super) fn snapshot_command(name: &str) -> bool {
    matches!(
        name,
        "get_state"
            | "get_entries"
            | "get_tree"
            | "get_fork_messages"
            | "get_last_assistant_text"
            | "get_messages"
            | "get_session_stats"
    )
}

fn state_flags(args: &Cli, worker: &Option<Worker>) -> Result<Value> {
    let mut state = json!({
        "isStreaming": worker.as_ref().is_some_and(|worker| worker.operation_busy() && !worker.compacting),
        "isCompacting": worker.as_ref().is_some_and(|worker| worker.busy && worker.compacting),
        "isBashRunning": worker.as_ref().is_some_and(|worker| worker.bashing),
        "model": model_value(args, &args.provider, &args.model),
        "thinkingLevel": args.thinking.as_deref().unwrap_or("off"),
    });
    if !args.no_session {
        state["sessionFile"] = json!(args.session);
    }
    state["autoCompactionEnabled"] = json!(args.settings.auto_compaction_enabled());
    state["steeringMode"] = json!(
        worker
            .as_ref()
            .map(|worker| worker.steering_mode)
            .unwrap_or(super::backend::configured_queue_mode(args, "steeringMode")?)
    );
    state["followUpMode"] = json!(
        worker
            .as_ref()
            .map(|worker| worker.follow_up_mode)
            .unwrap_or(super::backend::configured_queue_mode(args, "followUpMode")?)
    );
    Ok(state)
}

pub(super) fn snapshot_response(
    request: &Value,
    session: &Session,
    path: &std::path::Path,
    context_window: Option<u32>,
    mut state: Value,
) -> Result<Value> {
    let pending_request = || {
        (state["isStreaming"] == true)
            .then(|| super::rpc_messages::pending_request(session))
            .flatten()
    };
    match request["type"].as_str().unwrap_or_default() {
        "get_state" => {
            let pending = pending_request();
            for record in session.branch() {
                if let pi_rs::Event::QueueModeSelected { kind, mode } = &record.event {
                    let key = match kind {
                        pi_rs::InputKind::Steer => "steeringMode",
                        pi_rs::InputKind::FollowUp => "followUpMode",
                    };
                    state[key] = json!(mode);
                }
            }
            state["sessionId"] = json!(session.external_session_id());
            if let Some(name) = session.name() {
                state["sessionName"] = json!(name);
            }
            if request["includeNative"] == true && state.get("sessionFile").is_none() {
                state["sessionFile"] = json!(path);
            }
            state["messageCount"] = json!(super::rpc_messages::count(session));
            state["pendingMessageCount"] = json!(session.queued_inputs().len());
            if let Some(pending) = pending {
                state["_streamRequestId"] = json!(pending);
            }
            Ok(state)
        }
        "get_entries" => {
            if let Some(since) = request.get("since")
                && !since.is_string()
            {
                return Err(Error::Config(format!(
                    "Entry not found: {}",
                    js_command_string(since)?
                )));
            }
            let mut result =
                super::rpc_entries::Entries::new(session).after(request.get("since"))?;
            if request["includeNative"] == true {
                result["nativeEntries"] = json!(session.records());
                result["nativeLeafId"] = json!(session.head().to_string());
            }
            Ok(result)
        }
        "get_tree" => {
            let entries = super::rpc_entries::Entries::new(session);
            entries.ensure_valid()?;
            let mut result = entries.tree();
            if request["includeNative"] == true {
                result["nativeTree"] = json!(session_tree(session));
                result["nativeLeafId"] = json!(session.head().to_string());
            }
            Ok(result)
        }
        "get_fork_messages" => super::rpc_entries::fork_messages(session),
        "get_last_assistant_text" => Ok(session
            .last_assistant_text()
            .map_or_else(|| json!({}), |text| json!({"text":text}))),
        "get_messages" => {
            let (messages, native) = super::rpc_messages::snapshot(session);
            let mut data = json!({"messages":messages});
            if request["includeNative"] == true {
                data["nativeMessages"] = json!(native);
            }
            if let Some(pending) = pending_request() {
                data["_streamRequestId"] = json!(pending);
            }
            Ok(data)
        }
        "get_session_stats" => {
            let mut native = session.statistics();
            let entries = super::rpc_entries::Entries::new(session);
            entries.ensure_valid()?;
            entries.apply_message_counts(&mut native);
            let operations = super::sessions::model_operation_usage(session.records());
            if let Some(operations) = &operations {
                native.tokens.input = native.tokens.input.saturating_add(operations.input);
                native.tokens.output = native.tokens.output.saturating_add(operations.output);
                native.tokens.cache_read = native
                    .tokens
                    .cache_read
                    .saturating_add(operations.cache_read);
                native.tokens.cache_write = native
                    .tokens
                    .cache_write
                    .saturating_add(operations.cache_write);
                native.tokens.total = native.tokens.total.saturating_add(operations.total_tokens);
                native.cost = native.cost.map(|cost| cost + operations.cost.total);
            }
            let mut stats = serde_json::to_value(native)?;
            stats["sessionId"] = json!(session.external_session_id());
            if let Some(operations) = operations {
                stats["operationUsage"] = serde_json::to_value(operations)?;
            }
            if state.get("sessionFile").is_some() || request["includeNative"] == true {
                stats["sessionFile"] = json!(path);
            }
            if let Some(usage) = context_window.and_then(|window| session.context_usage(window)) {
                stats["contextUsage"] = serde_json::to_value(usage)?;
            }
            Ok(stats)
        }
        _ => Err(Error::Config("unsupported snapshot command".into())),
    }
}

pub(super) fn model_value(args: &Cli, provider: &super::Provider, model: &str) -> Value {
    let mut value = model_value_without_cache(args, provider, model);
    let Some(key) = model_cache_key(args, provider, model) else {
        return value;
    };
    let entry = args
        .rpc_model_images
        .lock()
        .unwrap()
        .entries
        .get(&key)
        .cloned();
    let Some(entry) = entry else {
        return value;
    };
    apply_radius_metadata(args, provider, model, entry.radius.as_ref(), &mut value);
    if value.get("input").is_some() {
        return value;
    }
    model_with_input_details(
        value,
        entry
            .images
            .map(|images| pi_rs::ollama::ModelDetails {
                images: Some(images),
                ..Default::default()
            })
            .as_ref(),
    )
}

fn apply_radius_metadata(
    args: &Cli,
    provider: &super::Provider,
    model: &str,
    metadata: Option<&super::radius_catalog::Metadata>,
    value: &mut Value,
) {
    if let Some(metadata) = metadata {
        let configured = args.model_profiles.model(provider, model);
        metadata.apply(configured.as_ref(), value);
    }
}

fn model_value_without_cache(args: &Cli, provider: &super::Provider, model: &str) -> Value {
    let configured = args.model_metadata(provider, model);
    let name = configured
        .as_ref()
        .and_then(|metadata| metadata.name.as_deref())
        .unwrap_or(model);
    let adapter = args.model_profiles.model_adapter(provider, model);
    let mut value = json!({"id":model,"name":name,"provider":provider.id(),"api":adapter.api()});
    if let Some(router) = args.llama_chat_model_for(provider, model) {
        value["reasoning"] = json!(router.reasoning());
    }
    if let Some(configured) = configured {
        configured.apply_catalog_metadata(&mut value);
        if let Some(input) = configured.input_modalities() {
            value["input"] = json!(input);
        }
        let mut details = pi_rs::ollama::ModelDetails::default();
        configured.apply(adapter, &mut details);
        super::model_listing::with_details(value, Some(&details))
    } else {
        value
    }
}

#[derive(Default)]
pub(super) struct ModelImageCache {
    generation: u64,
    eviction_floor: u64,
    entries: std::collections::BTreeMap<ModelCacheKey, ModelImageEntry>,
    completed: std::collections::BTreeMap<ModelCacheScope, u64>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ModelCacheKey {
    scope: ModelCacheScope,
    model: String,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ModelCacheScope {
    provider: String,
    endpoint: String,
    discovery_endpoint: String,
    adapter: String,
    profiles_revision: String,
    auth_revision: String,
    proxy_fingerprint: Option<String>,
    credential_hash: Option<String>,
    discovery_credential_hash: Option<String>,
}

#[derive(Clone)]
struct ModelImageEntry {
    generation: u64,
    images: Option<bool>,
    radius: Option<super::radius_catalog::Metadata>,
}

const MAX_MODEL_IMAGE_ENTRIES: usize = 1024;
const MAX_MODEL_IMAGE_SCOPES: usize = 128;

impl ModelImageCache {
    fn evict(&mut self) {
        while self.entries.len() > MAX_MODEL_IMAGE_ENTRIES {
            let (key, generation) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.generation)
                .map(|(key, entry)| (key.clone(), entry.generation))
                .expect("nonempty cache");
            self.entries.remove(&key);
            self.eviction_floor = self.eviction_floor.max(generation);
        }
        while self.completed.len() > MAX_MODEL_IMAGE_SCOPES {
            let (scope, generation) = self
                .completed
                .iter()
                .min_by_key(|(_, generation)| *generation)
                .map(|(scope, generation)| (scope.clone(), *generation))
                .expect("nonempty cache");
            self.completed.remove(&scope);
            self.eviction_floor = self.eviction_floor.max(generation);
        }
    }
}

pub(super) fn next_model_generation(args: &Cli) -> u64 {
    let mut cache = args.rpc_model_images.lock().unwrap();
    cache.generation = cache
        .generation
        .checked_add(1)
        .expect("model discovery generation overflow");
    cache.generation
}

fn model_cache_key(args: &Cli, provider: &super::Provider, model: &str) -> Option<ModelCacheKey> {
    Some(ModelCacheKey {
        scope: model_cache_scope(args, provider, Some(model))?,
        model: model.to_owned(),
    })
}

pub(super) fn model_cache_scope(
    args: &Cli,
    provider: &super::Provider,
    model: Option<&str>,
) -> Option<ModelCacheScope> {
    use sha2::{Digest, Sha256};
    let endpoint = args.model_endpoint_for(provider, model);
    let discovery_endpoint = args.model_endpoint_for(provider, None);
    let credential = args.model_credential_for(provider, endpoint);
    let discovery_credential = args.model_credential_for(provider, discovery_endpoint);
    // Resolving a command, OAuth credential, or dynamic header merely to make a
    // cache key can run external code and may yield a different account than
    // the request. Do not reuse capabilities when identity is unknowable.
    if credential
        .as_ref()
        .is_some_and(super::model_auth::Credential::requires_resolution)
        || discovery_credential
            .as_ref()
            .is_some_and(super::model_auth::Credential::requires_resolution)
        || args
            .model_profiles
            .header_settings(provider, endpoint, model)
            .has_dynamic_values()
        || args
            .model_profiles
            .header_settings(provider, discovery_endpoint, None)
            .has_dynamic_values()
    {
        return None;
    }
    let digest = |credential: super::model_auth::Credential| {
        credential
            .literal()
            .map(|value| format!("{:x}", Sha256::digest(value.as_bytes())))
    };
    let credential_hash = credential.and_then(digest);
    let discovery_credential_hash = discovery_credential.and_then(digest);
    let adapter = model.map_or_else(
        || provider.adapter(),
        |model| args.model_profiles.model_adapter(provider, model),
    );
    Some(ModelCacheScope {
        provider: provider.id().to_owned(),
        endpoint: endpoint.to_owned(),
        discovery_endpoint: discovery_endpoint.to_owned(),
        adapter: adapter.api().to_owned(),
        profiles_revision: if provider.id() == "openrouter" {
            args.model_profiles.revision()
        } else {
            args.model_profiles.base_revision()
        }
        .to_owned(),
        auth_revision: args.model_keys.revision().to_owned(),
        proxy_fingerprint: super::http_proxy::fingerprint(&args.settings),
        credential_hash,
        discovery_credential_hash,
    })
}

#[cfg(test)]
fn remember_model_images(
    args: &Cli,
    provider: &super::Provider,
    model: &str,
    details: Option<&pi_rs::ollama::ModelDetails>,
    generation: u64,
) {
    remember_model_metadata(args, provider, model, details, None, generation);
}

fn remember_model_metadata(
    args: &Cli,
    provider: &super::Provider,
    model: &str,
    details: Option<&pi_rs::ollama::ModelDetails>,
    radius: Option<&super::radius_catalog::Metadata>,
    generation: u64,
) {
    let Some(key) = model_cache_key(args, provider, model) else {
        return;
    };
    let mut cache = args.rpc_model_images.lock().unwrap();
    if generation < cache.eviction_floor {
        return;
    }
    if cache
        .completed
        .get(&key.scope)
        .is_some_and(|completed| *completed > generation)
    {
        return;
    }
    if cache
        .entries
        .get(&key)
        .is_none_or(|entry| entry.generation <= generation)
    {
        // Keep unknown as a tombstone so an older discovery cannot revive it.
        // Radius OAuth is resolved outside model_credential_for. Only reuse
        // account metadata when the discovery credential is identified here.
        let radius = radius
            .filter(|_| key.scope.discovery_credential_hash.is_some())
            .cloned();
        cache.entries.insert(
            key,
            ModelImageEntry {
                generation,
                images: details.and_then(|details| details.images),
                radius,
            },
        );
        cache.evict();
    }
}

// A complete newer catalog also invalidates models it no longer lists. The
// scope watermark prevents an older in-flight catalog from reintroducing them.
fn complete_model_catalog(
    args: &Cli,
    provider: &super::Provider,
    models: &[String],
    generation: u64,
) {
    let Some(key) = model_cache_key(args, provider, "") else {
        return;
    };
    let scope = key.scope;
    let models: std::collections::HashSet<&str> = models.iter().map(String::as_str).collect();
    let mut cache = args.rpc_model_images.lock().unwrap();
    if generation < cache.eviction_floor {
        return;
    }
    if cache
        .completed
        .get(&scope)
        .is_some_and(|completed| *completed > generation)
    {
        return;
    }
    for (key, entry) in &mut cache.entries {
        if key.scope == scope
            && entry.generation <= generation
            && !models.contains(key.model.as_str())
        {
            entry.generation = generation;
            entry.images = None;
            entry.radius = None;
        }
    }
    cache.completed.insert(scope, generation);
    cache.evict();
}

#[derive(Clone, PartialEq, Eq)]
struct ModelListingConfiguration {
    workspace: std::path::PathBuf,
    profiles_revision: String,
    auth_revision: String,
    proxy_fingerprint: Option<String>,
    provider: Provider,
    endpoint: String,
}

impl ModelListingConfiguration {
    fn capture(args: &Cli) -> Self {
        Self {
            workspace: args.workspace.clone(),
            profiles_revision: args.model_profiles.revision().to_owned(),
            auth_revision: args.model_keys.revision().to_owned(),
            proxy_fingerprint: super::http_proxy::fingerprint(&args.settings),
            provider: args.provider.clone(),
            endpoint: args.endpoint.clone(),
        }
    }
}

fn poll_model_listings(
    model_queries: &mut Vec<PendingModelListing>,
    args: &mut Cli,
    startup_boundary: impl Fn() -> usize,
    input_received: Option<usize>,
    shutdown_state: &ShutdownState,
    deferred: &VecDeque<Value>,
    mut respond: impl FnMut(&Value, Result<Option<Value>>) -> Result<()>,
) -> Result<usize> {
    if model_queries.is_empty()
        || matches!(shutdown_state, ShutdownState::CancellingStartupSwitch(_))
    {
        return Ok(0);
    }
    // Publish the catalog for earlier commands while the startup switch still
    // needs its queued shutdown to cancel it.
    let hold_reply = shutdown_state.startup_switch_precedes_shutdown(deferred)
        && transition_uses_model_catalog(args);
    let configuration = ModelListingConfiguration::capture(args);
    let mut reply_boundary = 0;
    let mut index = 0;
    while index < model_queries.len() {
        if let Some((boundary, result)) = model_queries[index].poll(
            args,
            &configuration,
            &startup_boundary,
            input_received,
            hold_reply,
            start_model_listing,
        ) {
            let listing = model_queries.swap_remove(index);
            respond(&listing.request, result.map(Some))?;
            reply_boundary = reply_boundary.max(boundary);
        } else {
            index += 1;
        }
    }
    Ok(reply_boundary)
}

struct PendingModelListing {
    request: Value,
    configuration: Option<ModelListingConfiguration>,
    receiver: mpsc::Receiver<Result<AvailableModels>>,
    completed: Option<(usize, Result<AvailableModels>)>,
}

impl PendingModelListing {
    fn poll(
        &mut self,
        args: &mut Cli,
        current: &ModelListingConfiguration,
        startup_boundary: impl FnOnce() -> usize,
        input_received: Option<usize>,
        hold_reply: bool,
        restart: impl FnOnce(&Cli) -> mpsc::Receiver<Result<AvailableModels>>,
    ) -> Option<(usize, Result<Value>)> {
        if self.configuration.as_ref() != Some(current) {
            // Remember the change even if the settings revert before the lookup finishes.
            self.configuration = None;
        }
        if self.completed.is_none() {
            let result = match self.receiver.try_recv() {
                Ok(result) => result,
                Err(mpsc::TryRecvError::Empty) => return None,
                Err(mpsc::TryRecvError::Disconnected) => {
                    Err(Error::Config("model discovery worker stopped".into()))
                }
            };
            // Unread startup input can still contain shutdown behind a switch.
            self.completed = Some((startup_boundary(), result));
        }
        if self.configuration.is_none() {
            self.receiver = restart(args);
            self.configuration = Some(current.clone());
            self.completed = None;
            return None;
        }
        let (boundary, result) = self.completed.as_mut()?;
        // A worker query can prevent further reads even after we captured the boundary.
        if input_received.is_some_and(|received| received < *boundary) {
            return None;
        }
        if hold_reply {
            if let Ok(models) = result {
                models.publish_catalogs(args);
            }
            return None;
        }
        self.completed
            .take()
            .map(|(boundary, result)| (boundary, result.map(|models| models.list_response(args))))
    }
}

fn start_model_listing(args: &Cli) -> mpsc::Receiver<Result<AvailableModels>> {
    let generation = next_model_generation(args);
    let args = args.clone();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(available_models_at(args, true, generation));
    });
    receiver
}

#[derive(Default)]
struct AvailableModels {
    choices: Vec<super::model_selection::ScopedChoice>,
    relay_overrides: Vec<super::model_profiles::RelayModelOverride>,
    rows: Vec<Value>,
    restore_catalogs: Vec<CompleteCatalog>,
}

impl AvailableModels {
    fn publish_catalogs(&mut self, args: &mut Cli) {
        for catalog in self.restore_catalogs.drain(..) {
            args.remember_advertised_models(catalog);
        }
    }

    fn list_response(mut self, args: &mut Cli) -> Value {
        self.publish_catalogs(args);
        json!({"models":self.rows})
    }
}

fn available_models(args: &Cli, include_details: bool) -> Result<AvailableModels> {
    available_models_at(args.clone(), include_details, next_model_generation(args))
}

/// The model rows that `get_available_models` lists.
pub(super) fn model_rows(args: &mut Cli) -> Result<Value> {
    Ok(available_models(args, true)?.list_response(args)["models"].take())
}

fn cycle_model(
    args: &mut Cli,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> Result<Option<Value>> {
    let check_cancelled = || {
        if cancelled.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    };
    check_cancelled()?;
    let AvailableModels {
        choices,
        relay_overrides,
        ..
    } = available_models(args, false)?;
    let Some(selected) = (CycleCandidates {
        choices,
        relay_overrides,
    })
    .prepare(args, false, super::ModelChangeMode::Idle, check_cancelled)?
    else {
        return Ok(Some(Value::Null));
    };
    selected.record_model_selection(&mut selected.open_session()?)?;
    *args = selected;
    Ok(Some(json!({
        "model": model_value(args, &args.provider, &args.model),
        "thinkingLevel": args.thinking.as_deref().unwrap_or("off"),
        "isScoped": args.has_model_scope(),
    })))
}

fn available_models_at(
    mut args: Cli,
    include_details: bool,
    generation: u64,
) -> Result<AvailableModels> {
    use super::model_selection::ScopedChoice;
    if !include_details && args.has_model_scope() {
        let CycleCandidates {
            choices,
            relay_overrides,
        } = CycleCandidates::for_scope(&args);
        return Ok(AvailableModels {
            choices,
            relay_overrides,
            ..Default::default()
        });
    }
    args.model_profiles.relay_model_override = None;
    super::model_selection::discover_models(move || async move {
        let cache = super::operation_models::LlamaCachePolicy::ReadOnly;
        let mut catalogs = if include_details {
            super::model_selection::listing_catalogs(&args, false, cache).await?
        } else {
            super::model_selection::catalogs_with_llama_cache(&args, false, cache).await?
        };
        if !include_details {
            catalogs.sort_by_key(|catalog| {
                args.model_profiles
                    .providers()
                    .position(|provider| provider == catalog.provider)
                    .unwrap_or(usize::MAX)
            });
        }
        let mut available = AvailableModels::default();
        for catalog in catalogs {
            let details = if include_details {
                catalog.details(&catalog.models, &args).await
            } else {
                Default::default()
            };
            let radius = if include_details {
                catalog.discovered_radius_catalog().await
            } else {
                None
            };
            if include_details && catalog.advertised_models.is_some() {
                complete_model_catalog(&args, &catalog.provider, &catalog.models, generation);
                available
                    .restore_catalogs
                    .extend(restorable_catalog(&args, &catalog, generation));
            }
            for model in catalog.models {
                if include_details {
                    let metadata = radius.as_ref().and_then(|radius| radius.metadata(&model));
                    remember_model_metadata(
                        &args,
                        &catalog.provider,
                        &model,
                        details.get(&model),
                        metadata,
                        generation,
                    );
                    let mut row = model_value_without_cache(&args, &catalog.provider, &model);
                    apply_radius_metadata(&args, &catalog.provider, &model, metadata, &mut row);
                    available
                        .rows
                        .push(model_with_input_details(row, details.get(&model)));
                }
                available.choices.push(ScopedChoice {
                    provider: catalog.provider.clone(),
                    model,
                    thinking: None,
                });
            }
        }
        Ok(available)
    })
}

// Dynamic native catalogs can report image support without a Pi-style input
// list. Preserve configured lists verbatim, and derive one only when the
// discovered capability is known; an unknown capability remains unknown.
fn model_with_input_details(model: Value, details: Option<&pi_rs::ollama::ModelDetails>) -> Value {
    let mut model = super::model_listing::with_details(model, details);
    if model.get("input").is_none()
        && let Some(images) = details.and_then(|details| details.images)
    {
        model["input"] = if images {
            json!(["text", "image"])
        } else {
            json!(["text"])
        };
    }
    model
}

fn session_name(request: &Value) -> Result<String> {
    let name = match request.get("name") {
        None => {
            return Err(Error::Config(
                "Cannot read properties of undefined (reading 'trim')".into(),
            ));
        }
        Some(Value::Null) => {
            return Err(Error::Config(
                "Cannot read properties of null (reading 'trim')".into(),
            ));
        }
        Some(Value::String(name)) => name,
        Some(_) => return Err(Error::Config("command.name.trim is not a function".into())),
    };
    sessions::validate_name(name).map_err(Error::Config)
}

fn record_id(value: &Value) -> Result<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
        .filter(|id| *id > 0)
        .ok_or_else(|| Error::Config("entry ID must be a positive integer".into()))
}

fn prepare_new_session(args: &mut Cli, parent: Option<&str>) -> Result<()> {
    let mut next = args.clone();
    prepare_new_session_draft(&mut next)?;
    finish_new_session(&mut next, parent)?;
    *args = next;
    Ok(())
}

fn prepare_new_session_draft(args: &mut Cli) -> Result<()> {
    args.settings.fork_worker_history();
    args.refresh_workspace_selection()?;
    args.session = if args.no_session {
        args.session
            .with_file_name(format!("{}.jsonl", uuid::Uuid::new_v4()))
    } else {
        interactive::session_path(&args.workspace, args.session_dir.as_deref())
    };
    Ok(())
}

fn finish_new_session(args: &mut Cli, parent: Option<&str>) -> Result<uuid::Uuid> {
    if let Some(directory) = args.session.parent() {
        std::fs::create_dir_all(directory)?;
    }
    let mut session = Session::open(&args.session)?;
    session.set_working_directory(&args.workspace)?;
    let previous_warnings = args.settings.diagnostics().to_vec();
    for warning in super::backend::initialize_queue_modes(&mut session, args)? {
        if !previous_warnings.contains(&warning) {
            eprintln!("{warning}");
        }
    }
    if let Some(parent) = parent {
        session.set_parent_session(parent)?;
    }
    args.restore_session_model(&session)?;
    super::thinking::adjust(args);
    args.record_automatic_model_selection(&mut session)?;
    Ok(session.session_id())
}

fn switch_session(args: &mut Cli, path: &std::path::Path) -> Result<uuid::Uuid> {
    switch_session_with_id(args, path, None)
}

fn switch_session_with_id(
    args: &mut Cli,
    path: &std::path::Path,
    expected_id: Option<uuid::Uuid>,
) -> Result<uuid::Uuid> {
    if !path.is_file() {
        return Err(Error::Config("session file not found".into()));
    }
    let session = if expected_id.is_some() {
        Session::open_existing_with_id(path, expected_id)?
    } else {
        Session::open(path)?
    };
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "a managed session must be opened by its host".into(),
        ));
    }
    let session_id = session.session_id();
    let mut next = args.clone();
    next.settings.fork_worker_history();
    next.session = path.to_path_buf();
    if expected_id.is_some() {
        interactive::restore_workspace_from_session(&mut next, session)?;
    } else {
        drop(session);
        interactive::restore_workspace(&mut next)?;
    }
    for warning in next.settings.diagnostics() {
        eprintln!("{warning}");
    }
    *args = next;
    Ok(session_id)
}

fn session_tree(session: &Session) -> Vec<Value> {
    let labels = session.labels();
    let label_timestamps = session.label_timestamps();
    let mut children = std::collections::BTreeMap::<u64, Vec<Value>>::new();
    let mut roots = Vec::new();
    for record in session.records().iter().rev() {
        let mut descendants = children.remove(&record.id).unwrap_or_default();
        descendants.reverse();
        let mut node =
            json!({"entry":record,"children":descendants,"label":labels.get(&record.id)});
        if let Some(timestamp) = label_timestamps.get(&record.id) {
            node["labelTimestamp"] = json!(timestamp);
        }
        match record.parent {
            Some(parent) => children.entry(parent).or_default().push(node),
            None => roots.push(node),
        }
    }
    roots.reverse();
    roots
}

fn busy(worker: &Option<Worker>) -> bool {
    worker
        .as_ref()
        .is_some_and(|worker| worker.operation_busy() || worker.bashing)
}

// Native extensions identify themselves by ID, whereas Pi identifies a
// JavaScript extension by path. Keep the native fields for existing clients.
fn extension_error_for_rpc(mut event: Value) -> Value {
    if event["type"] == "extension_error" {
        if event.get("extensionPath").is_none()
            && let Some(extension) = event.get("extension").cloned()
        {
            event["extensionPath"] = extension;
        }
        if let Some(message) = event.get("message").cloned() {
            event["error"] = message;
        }
    }
    event
}

fn manual_compaction_end(response: &Value, aborted: bool) -> Value {
    let mut event = json!({
        "type":"compaction_end","reason":"manual","aborted":aborted,"willRetry":false,
    });
    if response["success"] == true {
        event["result"] = response["data"].clone();
    } else if !aborted && let Some(error) = response["error"].as_str() {
        event["errorMessage"] = json!(format!("Compaction failed: {error}"));
    }
    event
}

fn is_compaction_operation(pending: &Option<Value>, operation: Option<u64>) -> bool {
    operation.is_some()
        && pending
            .as_ref()
            .and_then(|request| request["_rpc_operation"].as_u64())
            == operation
}

fn respond_to_aborts(pending: &mut Vec<(u64, Value)>, operation: Option<u64>) -> Result<()> {
    let mut remaining = Vec::new();
    for (id, request) in pending.drain(..) {
        if operation == Some(id) {
            response(&request, Ok(None))?;
        } else {
            remaining.push((id, request));
        }
    }
    *pending = remaining;
    Ok(())
}

fn forward_event(
    event: Value,
    busy: &mut bool,
    pending_aborts: &mut Vec<(u64, Value)>,
    pending_bash: &mut Option<Value>,
    pending_compact: &mut Option<Value>,
    stream: &mut super::rpc_events::Stream,
    args: &Cli,
) -> Result<()> {
    let event = extension_error_for_rpc(event);
    match event["type"].as_str() {
        Some("warning") => {
            eprintln!("{}", event["message"].as_str().unwrap_or_default());
            Ok(())
        }
        Some("selection_shutdown_warning") => {
            if let Some(message) = event["message"].as_str() {
                eprintln!("Extension selection notifications: {message}");
            }
            Ok(())
        }
        Some("response") if event["command"] == "get_commands" => emit_command_catalog(event),
        Some("response")
            if matches!(
                event["command"].as_str(),
                Some("get_messages" | "get_state")
            ) =>
        {
            let mut event = event;
            let pending = event["data"]
                .as_object_mut()
                .and_then(|data| data.remove("_streamRequestId"));
            if let Some(partial) = pending.as_ref().and_then(|id| stream.partial(id)) {
                if event["command"] == "get_messages" {
                    if let Some(messages) = event["data"]["messages"].as_array_mut() {
                        messages.push(partial.clone());
                    }
                } else if let Some(count) = event["data"]["messageCount"].as_u64() {
                    event["data"]["messageCount"] = json!(count.saturating_add(1));
                }
            }
            emit(event)
        }
        Some("response") if event["command"] == "compact" => {
            let operation = event["_rpc_operation"].as_u64();
            let matches_pending = is_compaction_operation(pending_compact, operation);
            let mut event = event;
            if let Some(fields) = event.as_object_mut() {
                fields.remove("_rpc_operation");
            }
            if matches_pending {
                pending_compact.take();
                *busy = false;
                emit(manual_compaction_end(&event, stream.aborted()))?;
                emit(event)?;
                respond_to_aborts(pending_aborts, operation)?;
            } else {
                emit(event)?;
            }
            Ok(())
        }
        Some("backend_ready" | "bash_execution_start" | "resources_discovered") => Ok(()),
        Some("bash_execution_update") => {
            let mut event = event;
            event["delta"] = event["output"].clone();
            emit(event)
        }
        Some("bash_execution_end") => {
            if let Some(request) = pending_bash.take() {
                let result = if let Some(error) = event["error"].as_str() {
                    Err(Error::Config(error.into()))
                } else {
                    let execution = &event["data"];
                    let mut data = json!({
                        "output": execution["output"],
                        "cancelled": execution["cancelled"],
                        "truncated": execution["truncated"]
                    });
                    if execution["cancelled"] != true
                        && let Some(code) =
                            execution.get("exitCode").filter(|value| !value.is_null())
                    {
                        data["exitCode"] = code.clone();
                    }
                    if let Some(path) = execution
                        .get("fullOutputPath")
                        .filter(|value| !value.is_null())
                    {
                        data["fullOutputPath"] = path.clone();
                    }
                    if let Some(error) = execution["fullOutputError"].as_str() {
                        data["fullOutputError"] = json!(error);
                    }
                    Ok(Some(data))
                };
                response(&request, result)?;
            }
            Ok(())
        }
        Some("agent_preparing") => {
            *busy = true;
            stream.prepare_rpc_agent();
            Ok(())
        }
        Some("agent_started") => {
            *busy = true;
            if is_compaction_operation(pending_compact, event["_rpc_operation"].as_u64()) {
                stream.reset();
                return emit(json!({"type":"compaction_start","reason":"manual"}));
            }
            let run_id = event["runId"].as_str().and_then(|id| id.parse().ok());
            for mapped in stream.start_rpc_run(args, run_id) {
                emit(mapped)?;
            }
            stream.set_request_thinking(event["thinking"].as_str().map(str::to_owned));
            Ok(())
        }
        Some("agent_settled")
            if is_compaction_operation(pending_compact, event["_rpc_operation"].as_u64()) =>
        {
            // The compact response ends this operation and releases any
            // abort response waiting for it.
            stream.mark_aborted(event["aborted"] == true);
            Ok(())
        }
        Some("agent_settled") => {
            *busy = false;
            let aborted = event["aborted"] == true;
            let mut started = event["started"] != false;
            if !started && event["_rpc_committed_initial_input"] == true {
                // Publish a complete run around the messages of an admitted
                // prompt, including when preflight ends with a migration error.
                for mapped in stream.start_rpc_run(args, None) {
                    emit(mapped)?;
                }
                started = true;
            } else {
                // Queued input can commit even if its continuation never starts.
                for mapped in stream.flush_rpc_initial_messages() {
                    emit(mapped)?;
                }
            }
            if started {
                for mapped in stream.settle_rpc_operation(
                    args,
                    aborted,
                    event["success"] == true,
                    event["_rpc_error"].as_str(),
                ) {
                    emit(mapped)?;
                }
            }
            if started || event["preflight"] != true {
                emit(json!({"type":"agent_settled","aborted":aborted || stream.aborted()}))?;
            }
            stream.reset();
            respond_to_aborts(pending_aborts, event["_rpc_operation"].as_u64())?;
            Ok(())
        }
        _ => {
            let mut event = event;
            let suppress_summary_record = stream.suppress_summary_record(&event);
            for mapped in stream.observe(&event, args) {
                emit(mapped)?;
            }
            if suppress_summary_record {
                return Ok(());
            }
            if matches!(
                event["type"].as_str(),
                Some(
                    "text_delta"
                        | "reasoning_delta"
                        | "text_item_start"
                        | "text_item_delta"
                        | "text_item_end"
                        | "reasoning_item_start"
                        | "reasoning_item_delta"
                        | "reasoning_item_end"
                        | "tool_call_delta"
                        | "summary_request_start"
                        | "auto_retry_start"
                        | "auto_retry_end"
                        | "internal_request_thinking"
                        | super::rpc_events::REQUEST_PREPARATION_EVENT
                        | super::rpc_events::BEFORE_SETTLE_ERROR_EVENT
                        | super::rpc_events::RUN_ENDED_EVENT
                        | "internal_tool_result_metadata"
                        | "internal_tool_attempt"
                )
            ) {
                return Ok(());
            }
            if event["type"] == "record"
                && let Some(fields) = event.as_object_mut()
            {
                fields.remove("_boundary_draft");
            }
            emit(event)
        }
    }
}

fn response(request: &Value, result: Result<Option<Value>>) -> Result<()> {
    emit(response_value(request, result))
}

pub(super) fn response_value(request: &Value, result: Result<Option<Value>>) -> Value {
    let mut value = json!({"type":"response","success":result.is_ok()});
    if let Some(command) = request.get("type") {
        value["command"] = command.clone();
    }
    if let Some(id) = request.get("id") {
        value["id"] = id.clone();
    }
    match result {
        Ok(Some(data)) => value["data"] = data,
        Err(Error::Config(message)) => value["error"] = json!(message),
        Err(error) => value["error"] = json!(error.to_string()),
        _ => {}
    }
    value
}

// The worker sends split UTF-16 units separately because JSON Value and Rust
// String cannot carry an unpaired surrogate. Only this RPC response uses that
// trusted sidecar; normal text and literal U+FFFD never act as sentinels.
fn command_catalog_json(mut event: Value) -> Result<Vec<u8>> {
    let Some(data) = event.get_mut("data").and_then(Value::as_object_mut) else {
        return Ok(serde_json::to_vec(&event)?);
    };
    let sidecar = data.remove("_pi_rs_prompt_surrogates");
    let Some(entries) = sidecar.as_ref().and_then(Value::as_array) else {
        return Ok(serde_json::to_vec(&event)?);
    };
    let mut units = std::collections::BTreeMap::new();
    for entry in entries {
        if let (Some(index), Some(unit)) = (entry[0].as_u64(), entry[1].as_u64())
            && (0xd800..=0xdbff).contains(&unit)
            && let Ok(index) = usize::try_from(index)
        {
            units.insert(index, unit as u16);
        }
    }
    fn object<W: Write>(
        out: &mut W,
        map: &serde_json::Map<String, Value>,
        mut special: impl FnMut(&mut W, &str, &Value) -> Result<bool>,
    ) -> Result<()> {
        write!(out, "{{")?;
        for (index, (key, value)) in map.iter().enumerate() {
            if index > 0 {
                write!(out, ",")?;
            }
            serde_json::to_writer(&mut *out, key)?;
            write!(out, ":")?;
            if !special(out, key, value)? {
                serde_json::to_writer(&mut *out, value)?;
            }
        }
        write!(out, "}}")?;
        Ok(())
    }
    let mut output = Vec::new();
    if let Some(root) = event.as_object() {
        object(&mut output, root, |out, key, value| {
            let Some(data) = (key == "data").then(|| value.as_object()).flatten() else {
                return Ok(false);
            };
            object(out, data, |out, key, value| {
                let Some(commands) = (key == "commands").then(|| value.as_array()).flatten() else {
                    return Ok(false);
                };
                write!(out, "[")?;
                for (index, command) in commands.iter().enumerate() {
                    if index > 0 {
                        write!(out, ",")?;
                    }
                    let unit = units.get(&index).filter(|_| command["source"] == "prompt");
                    if let (Some(unit), Some(map)) = (unit, command.as_object()) {
                        object(out, map, |out, key, value| {
                            let Some(prefix) = (key == "description")
                                .then(|| value.as_str())
                                .flatten()
                                .and_then(|s| s.strip_suffix("�..."))
                            else {
                                return Ok(false);
                            };
                            let mut quoted = serde_json::to_string(prefix)?;
                            quoted.pop();
                            write!(out, "{quoted}\\u{unit:04x}...\"")?;
                            Ok(true)
                        })?;
                    } else {
                        serde_json::to_writer(&mut *out, command)?;
                    }
                }
                write!(out, "]")?;
                Ok(true)
            })?;
            Ok(true)
        })?;
    } else {
        output = serde_json::to_vec(&event)?;
    }
    Ok(output)
}

fn emit_command_catalog(event: Value) -> Result<()> {
    let encoded = command_catalog_json(event)?;
    let mut output = std::io::stdout().lock();
    output.write_all(&encoded)?;
    writeln!(output)?;
    output.flush()?;
    Ok(())
}

pub(super) fn emit(value: Value) -> Result<()> {
    let mut output = std::io::stdout().lock();
    writeln!(output, "{value}")?;
    output.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn image_operation_history_preserves_usage_without_double_counting() {
        use pi_rs::{Event, Invocation, Outcome, Record, ToolCall};

        let script = uuid::Uuid::new_v4();
        let image = uuid::Uuid::new_v4();
        let invocation = |operation_id, name: &str| Invocation {
            operation_id,
            call: ToolCall {
                id: operation_id.to_string(),
                name: name.into(),
                arguments: "{}".into(),
            },
        };
        let usage = json!({
            "input":1,"output":3,"cacheRead":1,"cacheWrite":0,"totalTokens":9,
            "imageOutput":2,"reasoning":0,"cacheWrite1h":0,
            "cost":{"input":0.0,"output":0.0,"cacheRead":0.0,"cacheWrite":0.0,"total":0.125,"totalFromProvider":true}
        });
        let outcome = |data| Outcome::Structured {
            data,
            attachments: Vec::new(),
        };
        let mut records = Session::with_store(pi_rs::MemoryStore::default())
            .unwrap()
            .records()
            .to_vec();
        for event in [
            Event::Assistant {
                content: String::new(),
                invocations: vec![invocation(script, "codemode")],
                usage: None,
                request_id: None,
            },
            Event::ToolStarted {
                operation_id: script,
                tool_execution: None,
            },
            Event::ToolPlanned {
                invocation: invocation(image, super::super::operation_models::TOOL),
                parent_operation: script,
            },
            Event::ToolStarted {
                operation_id: image,
                tool_execution: None,
            },
            Event::ToolFinished {
                operation_id: image,
                outcome: outcome(json!({"usage":usage})),
                states: Default::default(),
            },
            Event::ToolFinished {
                operation_id: script,
                outcome: outcome(
                    json!({"content":[{"type":"text","text":"created"}],"usage":usage}),
                ),
                states: Default::default(),
            },
        ] {
            let parent = records.last().unwrap();
            records.push(Record {
                id: parent.id + 1,
                parent: Some(parent.id),
                version: parent.version,
                timestamp: None,
                run_id: None,
                event,
            });
        }
        let session = Session::from_records(records).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("history.jsonl");
        session.export_jsonl(&path).unwrap();
        let session = Session::snapshot(&path).unwrap();
        let stats = snapshot_response(
            &json!({"type":"get_session_stats"}),
            &session,
            &path,
            None,
            json!({}),
        )
        .unwrap();
        assert_eq!(stats["operationUsage"], usage);
        assert_eq!(stats["tokens"]["total"], 9);
        assert_eq!(stats["tokens"]["output"], 3);
        assert_eq!(stats["cost"], 0.125);
        let summary = super::super::sessions::summary(&path, &session);
        let breakdown = super::super::sessions::usage_breakdown(&session, &summary);
        assert_eq!(serde_json::to_value(breakdown).unwrap(), json!([{"key":"Tools/summaries","tokens":9,"cost":0.125}]));
        assert_eq!(summary.total_tokens, 9);
        assert_eq!(serde_json::to_value(summary.operation_usage).unwrap(), usage);
        assert_eq!(summary.output_tokens, 3);
        let (messages, _) = super::super::rpc_messages::snapshot(&session);
        let results: Vec<_> = messages
            .iter()
            .filter(|message| message["role"] == "toolResult")
            .collect();
        assert_eq!(results.len(), 1, "{messages:?}");
        assert_eq!(results[0]["usage"], usage);
    }

    #[test]
    fn snapshot_state_uses_selected_modes_and_preserves_other_fallbacks() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let state = json!({"steeringMode":"all", "followUpMode":"one-at-a-time"});
        let request = json!({"type":"get_state"});
        let path = std::path::Path::new("session.jsonl");
        let result = snapshot_response(&request, &session, path, None, state.clone()).unwrap();
        assert_eq!(result["steeringMode"], "all");
        assert_eq!(result["followUpMode"], "one-at-a-time");
        session
            .set_queue_mode(pi_rs::InputKind::Steer, pi_rs::QueueMode::OneAtATime)
            .unwrap();
        let result = snapshot_response(&request, &session, path, None, state).unwrap();
        assert_eq!(result["steeringMode"], "one-at-a-time");
        assert_eq!(result["followUpMode"], "one-at-a-time");
    }

    #[test]
    fn queued_shutdown_only_cancels_earlier_switches() {
        let shutdown_state = ShutdownState::QueuedAtStartup {
            listing_replied_early: false,
        };
        for command in ["switch_session", "new_session"] {
            let mut deferred = VecDeque::from([
                json!({"type":"get_messages"}),
                json!({"type":command}),
                json!({"type":"get_entries"}),
                json!({"type":"shutdown"}),
            ]);
            assert!(shutdown_state.startup_switch_precedes_shutdown(&deferred));
            assert_eq!(
                ShutdownState::Queued.queued_shutdown_index(&deferred),
                Some(3)
            );
            assert!(!ShutdownState::Queued.startup_switch_precedes_shutdown(&deferred));

            let shutdown = deferred.pop_back().unwrap();
            assert!(!shutdown_state.startup_switch_precedes_shutdown(&deferred));

            deferred.push_front(shutdown);
            deferred.push_back(json!({"type":"shutdown"}));
            assert!(!shutdown_state.startup_switch_precedes_shutdown(&deferred));
        }
    }

    #[test]
    fn cancelling_transition_responds_in_order_and_clears_deferred_shutdown() {
        let pending = json!({"type":"new_session", "id":"new"});
        let mut deferred = std::collections::VecDeque::from([
            json!({"type":"get_state", "id":"state"}),
            json!({"type":"shutdown", "id":"stop"}),
            json!({"type":"prompt", "id":"prompt"}),
        ]);
        let mut shutdown_state = ShutdownState::Queued;
        let mut responses = Vec::new();
        cancel_transition(
            &pending,
            &mut deferred,
            &mut shutdown_state,
            |request, result| {
                responses.push(response_value(request, result));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            responses,
            vec![
                json!({"type":"response", "command":"new_session", "id":"new", "success":true, "data":{"cancelled":true}}),
                json!({"type":"response", "command":"get_state", "id":"state", "success":false, "error":"session transition cancelled"}),
                json!({"type":"response", "command":"shutdown", "id":"stop", "success":false, "error":"session transition cancelled"}),
                json!({"type":"response", "command":"prompt", "id":"prompt", "success":false, "error":"session transition cancelled"}),
            ]
        );
        assert!(deferred.is_empty());
        assert_eq!(shutdown_state, ShutdownState::None);
    }

    #[test]
    fn startup_ready_checks_unread_abort_before_dispatching_prompts() {
        let args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let (send, recv) = mpsc::channel();
        let accepted = AtomicUsize::new(0);
        for command in [
            "get_entries",
            "prompt",
            "compact",
            "abort",
            "extension_ui_response",
        ] {
            accepted.fetch_add(1, Ordering::Release);
            send.send(json!({"type":command,"id":command})).unwrap();
        }
        let mut deferred = VecDeque::new();
        let mut drain = None;
        let mut pending = Some(PendingStart::Current);
        assert!(
            session_start_event(
                &mut pending,
                &mut drain,
                &accepted,
                &json!({"type":"worker_session_started","pid":42}),
                42,
                &args,
            )
            .unwrap()
        );
        assert!(pending.is_none());
        let drain = drain.unwrap();

        // This request was accepted after readiness, while the backlog was
        // still unread. It must not extend the startup boundary.
        accepted.fetch_add(1, Ordering::Release);
        let later = json!({"type":"get_state","id":"after-start"});
        send.send(later.clone()).unwrap();

        let mut received = 0;
        let mut sent = Vec::new();
        let mut responses = Vec::new();
        let mut shutdown_state = ShutdownState::None;
        while drain.contains(received) {
            let request = recv.try_recv().unwrap();
            received += 1;
            if let Some(request) = drain
                .route(
                    request,
                    &mut deferred,
                    &mut shutdown_state,
                    false,
                    |request, result| {
                        responses.push(response_value(request, result));
                        Ok(())
                    },
                )
                .unwrap()
            {
                sent.push(request["type"].clone());
            }
        }
        assert_eq!(sent, vec![json!("abort"), json!("extension_ui_response")]);
        assert_eq!(responses.len(), 2, "{responses:?}");
        for (event, command) in responses.iter().zip(["prompt", "compact"]) {
            assert_eq!(
                event,
                &response_value(&json!({"type":command,"id":command}), Err(Error::Cancelled))
            );
        }
        assert_eq!(deferred.pop_front().unwrap()["type"], "get_entries");
        assert!(deferred.is_empty());
        assert_eq!(recv.try_recv().unwrap(), later);
    }

    #[test]
    fn workerless_new_session_drains_unread_abort_bash_before_dispatch() {
        let previous = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let mut args = previous.clone();
        args.session = "new.jsonl".into();
        let shell = json!({
            "type":"bash",
            "id":"shell",
            "command":"printf ran > startup-shell-ran",
        });
        let mut deferred = VecDeque::from([shell.clone()]);
        let accepted = AtomicUsize::new(1);
        let mut received = accepted.load(Ordering::Acquire);

        // The reader accepts abort_bash after the last preparation drain.
        let abort = json!({"type":"abort_bash","id":"abort"});
        accepted.fetch_add(1, Ordering::Release);
        let mut responses = Vec::new();
        let mut respond = |request: &Value, result| {
            responses.push(response_value(request, result));
            Ok(())
        };
        let new_session = json!({"type":"new_session","id":"new"});
        let data = Some(json!({"cancelled":false}));
        let drain = PendingStart::Replacement {
            request: new_session.clone(),
            data: data.clone(),
            previous: Box::new(previous),
        }
        .complete(&args, &accepted, &mut respond)
        .unwrap();

        assert!(drain.contains(received));
        let mut shutdown_state = ShutdownState::None;
        let routed = drain
            .route(
                abort.clone(),
                &mut deferred,
                &mut shutdown_state,
                false,
                &mut respond,
            )
            .unwrap();
        received += 1;
        assert!(!drain.contains(received));
        assert_eq!(routed, Some(abort));
        assert!(deferred.is_empty());
        assert_eq!(
            responses,
            [
                response_value(&new_session, Ok(data)),
                response_value(&shell, Err(Error::Cancelled)),
            ],
        );
    }

    #[test]
    fn failed_transition_routes_unread_cancellation_to_source() {
        let commands = [
            ("bash", false),
            ("abort_bash", true),
            ("prompt", false),
            ("abort", true),
            ("set_auto_retry", false),
            ("abort_retry", true),
            ("shutdown", false),
        ];
        // The reader has already accepted the whole batch when the switch fails.
        let drain = StartupDrain {
            boundary: commands.len(),
            failed: true,
        };
        let mut deferred = VecDeque::new();
        let mut shutdown_state = ShutdownState::None;
        for (received, (command, cancel)) in commands.into_iter().enumerate() {
            let request = json!({"type":command,"id":received});
            let mut responses = Vec::new();
            assert!(drain.contains(received));
            let routed = drain
                .route(
                    request.clone(),
                    &mut deferred,
                    &mut shutdown_state,
                    false,
                    |request, result| {
                        responses.push(response_value(request, result));
                        Ok(())
                    },
                )
                .unwrap();
            if cancel {
                assert_eq!(routed, Some(request));
                assert!(responses.is_empty());
            } else if command == "shutdown" {
                assert!(routed.is_none());
                assert!(responses.is_empty());
                assert_eq!(
                    shutdown_state,
                    ShutdownState::PendingAfterFailedStartup(request)
                );
            } else {
                assert!(routed.is_none());
                assert_eq!(
                    responses,
                    [response_value(
                        &request,
                        Err(Error::Config("session startup failed".into())),
                    )],
                );
            }
        }
        assert!(deferred.is_empty());
    }

    #[test]
    fn startup_failure_rejects_unread_writes_before_dispatch_to_source() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = "source.jsonl".into();
        let previous = Box::new(args.clone());
        args.session = "target.jsonl".into();
        let (send, recv) = mpsc::channel();
        let accepted = AtomicUsize::new(0);
        for request in [
            json!({"type":"prompt","message":"target only","id":"prompt"}),
            json!({"type":"set_session_name","name":"target only","id":"name"}),
            json!({"type":"extension_ui_response","id":"dialog","value":"target only"}),
            json!({"type":"shutdown","id":"stop"}),
        ] {
            accepted.fetch_add(1, Ordering::Release);
            send.send(request).unwrap();
        }
        let mut deferred = VecDeque::new();
        let mut shutdown_state = ShutdownState::None;
        let mut responses = Vec::new();
        let mut respond = |request: &Value, result| {
            responses.push(response_value(request, result));
            Ok(())
        };
        let mut drain = Some(
            fail_startup(
                PendingStart::Replacement {
                    request: json!({"type":"switch_session","id":"switch"}),
                    data: None,
                    previous,
                },
                &mut args,
                accepted.load(Ordering::Acquire),
                &mut deferred,
                &mut shutdown_state,
                &mut respond,
            )
            .unwrap(),
        );
        assert_eq!(args.session.as_path(), std::path::Path::new("source.jsonl"));

        // Readiness from a newly started source worker must preserve the
        // failed transition's cutoff for commands already accepted.
        let later = json!({"type":"get_state","id":"after-failure"});
        accepted.fetch_add(1, Ordering::Release);
        send.send(later.clone()).unwrap();
        let mut pending = Some(PendingStart::Current);
        assert!(
            session_start_event(
                &mut pending,
                &mut drain,
                &accepted,
                &json!({"type":"worker_session_started","pid":42}),
                42,
                &args,
            )
            .unwrap()
        );
        assert!(pending.is_none());
        let drain = drain.unwrap();
        let mut received = 0;
        while drain.contains(received) {
            let request = recv.try_recv().unwrap();
            received += 1;
            assert!(
                drain
                    .route(
                        request,
                        &mut deferred,
                        &mut shutdown_state,
                        false,
                        &mut respond
                    )
                    .unwrap()
                    .is_none()
            );
        }
        assert!(deferred.is_empty());
        assert_eq!(recv.try_recv().unwrap(), later);
        assert_eq!(
            shutdown_state,
            ShutdownState::PendingAfterFailedStartup(json!({"type":"shutdown","id":"stop"}))
        );
        assert_eq!(responses.len(), 3, "{responses:?}");
        for (event, id) in responses.iter().zip(["switch", "prompt", "name"]) {
            assert_eq!(event["id"], id);
            assert_eq!(event["success"], false);
            if id != "switch" {
                assert_eq!(event["error"], "session startup failed");
            }
        }
    }

    #[test]
    fn worker_queue_mode_reconciliation_preserves_unselected_fallbacks() {
        use pi_rs::{InputKind, QueueMode};

        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut steering = QueueMode::OneAtATime;
        let mut follow_up = QueueMode::OneAtATime;
        reconcile_worker_queue_modes(&session, &mut steering, &mut follow_up);
        assert_eq!(
            (steering, follow_up),
            (QueueMode::OneAtATime, QueueMode::OneAtATime)
        );

        session
            .set_queue_mode(InputKind::Steer, QueueMode::All)
            .unwrap();
        reconcile_worker_queue_modes(&session, &mut steering, &mut follow_up);
        assert_eq!(
            (steering, follow_up),
            (QueueMode::All, QueueMode::OneAtATime)
        );

        session
            .set_queue_mode(InputKind::Steer, QueueMode::OneAtATime)
            .unwrap();
        session
            .set_queue_mode(InputKind::FollowUp, QueueMode::All)
            .unwrap();
        reconcile_worker_queue_modes(&session, &mut steering, &mut follow_up);
        assert_eq!(
            (steering, follow_up),
            (QueueMode::OneAtATime, QueueMode::All)
        );
    }

    #[test]
    fn session_name_type_errors_match_pi() {
        for (request, expected) in [
            (
                json!({}),
                "Cannot read properties of undefined (reading 'trim')",
            ),
            (
                json!({"name":null}),
                "Cannot read properties of null (reading 'trim')",
            ),
            (json!({"name":42}), "command.name.trim is not a function"),
            (json!({"name":false}), "command.name.trim is not a function"),
            (json!({"name":[]}), "command.name.trim is not a function"),
            (json!({"name":{}}), "command.name.trim is not a function"),
            (
                json!({"name":"  \u{feff}  "}),
                "Session name cannot be empty",
            ),
        ] {
            assert!(
                matches!(session_name(&request), Err(Error::Config(message)) if message == expected)
            );
        }
        assert_eq!(
            session_name(&json!({"name":"  example  "})).unwrap(),
            "example"
        );
    }

    #[test]
    fn get_entries_since_uses_strict_type_and_js_diagnostics() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("hello".into(), Vec::new(), None)
            .unwrap();
        let path = std::path::Path::new("session.jsonl");
        let snapshot =
            |request: Value| snapshot_response(&request, &session, path, None, json!({}));
        let entries = snapshot(json!({"type":"get_entries"})).unwrap();
        let id = entries["entries"][0]["id"].as_str().unwrap();
        let numeric: u64 = id.parse().expect("native entry id is numeric");
        assert!(snapshot(json!({"type":"get_entries","since":id})).is_ok());
        for (value, expected) in [
            (json!(numeric), format!("Entry not found: {numeric}")),
            (Value::Null, "Entry not found: null".into()),
            (
                json!([1, null, [true, 2], {}]),
                "Entry not found: 1,,true,2,[object Object]".into(),
            ),
            (json!({"x":1}), "Entry not found: [object Object]".into()),
            (
                json!({"toString":0}),
                "Cannot convert object to primitive value".into(),
            ),
        ] {
            assert!(
                matches!(snapshot(json!({"type":"get_entries","since":value})), Err(Error::Config(message)) if message == expected)
            );
        }
    }

    #[test]
    fn command_catalog_encodes_only_recorded_surrogates() {
        let event = json!({"type":"response", "command":"get_commands", "id":"�\\ud83d", "data":{
            "commands":[
                {"source":"prompt", "description":"literal �..."},
                {"source":"prompt", "description":"quote\"\\�prefix�..."},
                {"source":"prompt", "description":"second �..."},
                {"source":"extension", "description":"extension �..."}
            ],
            "_pi_rs_prompt_surrogates":[[1, 0xd83d], [2, 0xd840], [3, 0xd83d]]
        }});
        let output = String::from_utf8(command_catalog_json(event).unwrap()).unwrap();
        assert!(output.contains(r#""description":"literal �...""#));
        assert!(output.contains(r#""description":"quote\"\\�prefix\ud83d...""#));
        assert!(output.contains(r#""description":"second \ud840...""#));
        assert!(output.contains(r#""description":"extension �...""#));
        assert!(output.contains(r#""id":"�\\ud83d""#));
        assert!(!output.contains("_pi_rs_prompt_surrogates"));
    }

    #[test]
    fn rpc_session_identity_survives_import_export_and_fork() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("import.jsonl");
        for identity in ["legacy-id", "ID / 日本語", "bad\r\nid"] {
            std::fs::write(
                &path,
                format!(
                    "{}\n",
                    json!({"type":"session", "version":3, "id":identity})
                ),
            )
            .unwrap();
            let imported = super::super::session_import::read(&path).unwrap();
            let check = |session: &Session, expected: &str| {
                for command in ["get_state", "get_session_stats"] {
                    for native in [false, true] {
                        let result = snapshot_response(
                            &json!({"type":command,"includeNative":native}),
                            session,
                            &path,
                            None,
                            json!({}),
                        )
                        .unwrap();
                        assert_eq!(result["sessionId"], expected, "{command}");
                    }
                }
            };
            check(&imported, identity);
            assert_eq!(imported.statistics().session_id, imported.session_id());
            let export = directory.path().join("export.jsonl");
            imported.export_jsonl(&export).unwrap();
            let reopened = super::super::session_import::read(&export).unwrap();
            check(&reopened, identity);
            let fork =
                Session::from_records(reopened.fork_records(reopened.head()).unwrap()).unwrap();
            assert_ne!(fork.session_id(), reopened.session_id());
            check(&fork, &fork.session_id().to_string());
            std::fs::remove_file(export).unwrap();
        }
        let native = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        for command in ["get_state", "get_session_stats"] {
            let result =
                snapshot_response(&json!({"type":command}), &native, &path, None, json!({}))
                    .unwrap();
            assert_eq!(result["sessionId"], native.session_id().to_string());
        }
    }

    #[cfg(unix)]
    #[test]
    fn rotating_command_credentials_never_reuse_dynamic_capabilities() {
        let directory = tempfile::tempdir().unwrap();
        let key_file = directory.path().join("token");
        std::fs::write(&key_file, "first-key").unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":{"relay":{
                "api":"openai-completions", "baseUrl":"https://example.invalid/v1",
                "apiKey":format!("!cat {}", shell_words::quote(key_file.to_str().unwrap()))
            }}}))
            .unwrap();
        let provider = args.model_profiles.provider("relay").unwrap();
        let endpoint = args.model_endpoint_for(&provider, Some("dynamic"));
        let credential = args.model_credential_for(&provider, endpoint).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(runtime.block_on(credential.resolve()).unwrap(), "first-key");
        let known = pi_rs::ollama::ModelDetails {
            images: Some(true),
            ..Default::default()
        };
        remember_model_images(
            &args,
            &provider,
            "dynamic",
            Some(&known),
            next_model_generation(&args),
        );
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
        std::fs::write(&key_file, "second-key").unwrap();
        assert_eq!(
            runtime.block_on(credential.resolve()).unwrap(),
            "second-key"
        );
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
        assert!(args.rpc_model_images.lock().unwrap().entries.is_empty());
    }

    #[test]
    fn current_radius_model_reuses_metadata_only_for_the_same_credential() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let provider = super::super::Provider::Radius;
        let key = |value: &str| {
            super::super::model_auth::Keys::parse(&json!({"radius":{"type":"api_key","key":value}}))
        };
        args.model_keys = key("first-fixture-key");
        let metadata = serde_json::from_value(json!({
            "cost":{"input":3}, "inputLimits":{"images":{"resize":{"maxWidth":512}}}
        }))
        .unwrap();
        remember_model_metadata(
            &args,
            &provider,
            "balanced",
            None,
            Some(&metadata),
            next_model_generation(&args),
        );
        let model = model_value(&args, &provider, "balanced");
        assert_eq!(model["cost"]["input"], 3.0);
        assert_eq!(model["inputLimits"]["images"]["resize"]["maxWidth"], 512);
        args.model_keys = key("second-fixture-key");
        assert!(
            model_value(&args, &provider, "balanced")
                .get("cost")
                .is_none()
        );
        args.model_keys = key("first-fixture-key");
        complete_model_catalog(&args, &provider, &[], next_model_generation(&args));
        assert!(
            model_value(&args, &provider, "balanced")
                .get("cost")
                .is_none()
        );
    }

    #[test]
    fn dynamic_header_and_oauth_credentials_disable_capability_reuse() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{"relay":{
            "api":"openai-completions", "baseUrl":"https://example.invalid/v1", "headers":{"X-Account":"!echo account"}
        }}})).unwrap();
        let provider = args.model_profiles.provider("relay").unwrap();
        assert!(model_cache_key(&args, &provider, "dynamic").is_none());
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{"relay":{
            "api":"openai-completions", "baseUrl":"https://example.invalid/v1", "headers":{"X-Account":"${ACCOUNT}"}
        }}})).unwrap();
        let provider = args.model_profiles.provider("relay").unwrap();
        assert!(model_cache_key(&args, &provider, "dynamic").is_none());
        args.model_keys = super::super::model_auth::Keys::parse(&json!({"xai":{
            "type":"oauth", "access":"access", "refresh":"refresh", "expires":123
        }}));
        let xai = args.model_profiles.provider("xai").unwrap();
        assert!(model_cache_key(&args, &xai, "dynamic").is_none());
    }

    #[test]
    fn discovery_dynamic_header_cannot_be_hidden_by_model_override() {
        for provider_value in ["!echo account", "${ACCOUNT}"] {
            let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
            args.model_profiles =
                super::super::model_profiles::Profiles::parse(&json!({"providers":{"relay":{
                    "api":"openai-completions", "baseUrl":"https://example.invalid/v1",
                    "headers":{"X-Account":provider_value},
                    "modelOverrides":{"dynamic":{"headers":{"X-Account":"fixed"}}}
                }}}))
                .unwrap();
            let provider = args.model_profiles.provider("relay").unwrap();
            let endpoint = args.model_endpoint_for(&provider, Some("dynamic"));
            assert!(
                !args
                    .model_profiles
                    .header_settings(&provider, endpoint, Some("dynamic"))
                    .has_dynamic_values()
            );
            assert!(
                args.model_profiles
                    .header_settings(&provider, args.model_endpoint_for(&provider, None), None)
                    .has_dynamic_values()
            );
            assert!(model_cache_key(&args, &provider, "dynamic").is_none());
            let known = pi_rs::ollama::ModelDetails {
                images: Some(true),
                ..Default::default()
            };
            remember_model_images(
                &args,
                &provider,
                "dynamic",
                Some(&known),
                next_model_generation(&args),
            );
            assert!(
                model_value(&args, &provider, "dynamic")
                    .get("input")
                    .is_none()
            );
            assert!(args.rpc_model_images.lock().unwrap().entries.is_empty());
        }
    }

    #[test]
    fn model_capability_cache_eviction_is_bounded_and_blocks_stale_completions() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let provider = args.model_profiles.provider("ollama").unwrap();
        let known = pi_rs::ollama::ModelDetails {
            images: Some(true),
            ..Default::default()
        };
        let old = next_model_generation(&args);
        remember_model_images(&args, &provider, "evicted", Some(&known), old);
        for index in 0..=MAX_MODEL_IMAGE_ENTRIES {
            let generation = next_model_generation(&args);
            remember_model_images(
                &args,
                &provider,
                &format!("model-{index}"),
                None,
                generation,
            );
        }
        assert!(args.rpc_model_images.lock().unwrap().entries.len() <= MAX_MODEL_IMAGE_ENTRIES);
        remember_model_images(&args, &provider, "evicted", Some(&known), old);
        assert!(
            model_value(&args, &provider, "evicted")
                .get("input")
                .is_none()
        );
        let first = args.clone();
        for index in 0..=MAX_MODEL_IMAGE_SCOPES {
            args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{"ollama":{"baseUrl":format!("https://example.invalid/{index}")}}})).unwrap();
            let generation = next_model_generation(&args);
            complete_model_catalog(&args, &provider, &[], generation);
        }
        let cache = args.rpc_model_images.lock().unwrap();
        assert!(cache.completed.len() <= MAX_MODEL_IMAGE_SCOPES);
        assert!(cache.entries.len() <= MAX_MODEL_IMAGE_ENTRIES);
        let floor = cache.eviction_floor;
        drop(cache);
        assert!(old < floor);
        remember_model_images(&first, &provider, "late", Some(&known), old);
        assert!(
            model_value(&first, &provider, "late")
                .get("input")
                .is_none()
        );
    }

    #[test]
    fn discovery_results_use_own_capabilities_and_ignore_older_writes() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let provider = args.model_profiles.provider("ollama").unwrap();
        let old = next_model_generation(&args);
        let new = next_model_generation(&args);
        let vision = pi_rs::ollama::ModelDetails {
            images: Some(true),
            ..Default::default()
        };
        let text = pi_rs::ollama::ModelDetails {
            images: Some(false),
            ..Default::default()
        };
        // Force the older request to publish, then let the newer request
        // overwrite the shared cache before the older response is constructed.
        let (published, first_published) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let older_args = args.clone();
        let older_provider = provider.clone();
        let older_vision = vision.clone();
        let older = std::thread::spawn(move || {
            remember_model_images(
                &older_args,
                &older_provider,
                "dynamic",
                Some(&older_vision),
                old,
            );
            published.send(()).unwrap();
            released.recv().unwrap();
            let response = model_with_input_details(
                model_value_without_cache(&older_args, &older_provider, "dynamic"),
                Some(&older_vision),
            );
            remember_model_images(
                &older_args,
                &older_provider,
                "dynamic",
                Some(&older_vision),
                old,
            );
            response
        });
        first_published.recv().unwrap();
        remember_model_images(&args, &provider, "dynamic", Some(&text), new);
        release.send(()).unwrap();
        let old_response = older.join().unwrap();
        assert_eq!(old_response["input"], json!(["text", "image"]));
        assert_eq!(old_response["images"], true);
        let current = model_value(&args, &provider, "dynamic");
        assert_eq!(current["input"], json!(["text"]));
        assert_eq!(current["images"], false);
        let unknown = next_model_generation(&args);
        remember_model_images(&args, &provider, "dynamic", None, unknown);
        remember_model_images(&args, &provider, "dynamic", Some(&vision), old);
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
        let old_catalog = next_model_generation(&args);
        let new_catalog = next_model_generation(&args);
        remember_model_images(
            &args,
            &provider,
            "previously-listed",
            Some(&vision),
            old_catalog,
        );
        complete_model_catalog(&args, &provider, &[], new_catalog);
        assert!(
            model_value(&args, &provider, "previously-listed")
                .get("input")
                .is_none()
        );
        remember_model_images(&args, &provider, "removed", Some(&vision), old_catalog);
        assert!(
            model_value(&args, &provider, "removed")
                .get("input")
                .is_none()
        );
        // Adapter changes must isolate the cache even when the provider name,
        // endpoint, profile and credentials are otherwise identical.
        let first = super::super::Provider::Custom {
            id: std::sync::Arc::from("relay"),
            adapter: super::super::providers::Adapter::ChatCompletions,
        };
        let second = super::super::Provider::Custom {
            id: std::sync::Arc::from("relay"),
            adapter: super::super::providers::Adapter::OpenAiResponses,
        };
        args.provider = first.clone();
        args.endpoint = "https://example.invalid/shared".into();
        remember_model_images(
            &args,
            &first,
            "dynamic",
            Some(&vision),
            next_model_generation(&args),
        );
        assert_eq!(
            model_value(&args, &first, "dynamic")["input"],
            json!(["text", "image"])
        );
        args.provider = second.clone();
        assert!(
            model_value(&args, &second, "dynamic")
                .get("input")
                .is_none()
        );
    }

    #[test]
    fn dynamic_capabilities_are_isolated_by_connection_configuration() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let profile = |api: &str, key: &str| {
            super::super::model_profiles::Profiles::parse(&json!({"providers":{"relay":{"api":api,"baseUrl":"https://example.invalid/v1","apiKey":key}}})).unwrap()
        };
        args.model_profiles = profile("openai-completions", "first-secret");
        let provider = args.model_profiles.provider("relay").unwrap();
        let vision = pi_rs::ollama::ModelDetails {
            images: Some(true),
            ..Default::default()
        };
        remember_model_images(
            &args,
            &provider,
            "dynamic",
            Some(&vision),
            next_model_generation(&args),
        );
        assert_eq!(
            model_value(&args, &provider, "dynamic")["input"],
            json!(["text", "image"])
        );
        args.model_profiles = profile("openai-completions", "second-secret");
        let provider = args.model_profiles.provider("relay").unwrap();
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
        remember_model_images(
            &args,
            &provider,
            "dynamic",
            Some(&vision),
            next_model_generation(&args),
        );
        args.model_keys = super::super::model_auth::Keys::parse(
            &json!({"relay":{"type":"api_key","key":"saved-secret"}}),
        );
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
        args.model_profiles = profile("openai-responses", "second-secret");
        let provider = args.model_profiles.provider("relay").unwrap();
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
    }

    #[test]
    fn rpc_model_input_preserves_configured_modalities() {
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {"ollama": {"models": [
                {"id":"vision", "input":["text", "image"]},
                {"id":"text", "input":["text"]},
                {"id":"image-only", "input":["image"]}
            ]}}
        }))
        .unwrap();
        let provider = args.model_profiles.provider("ollama").unwrap();
        for (id, input) in [
            ("vision", json!(["text", "image"])),
            ("text", json!(["text"])),
            ("image-only", json!(["image"])),
        ] {
            let value = model_value(&args, &provider, id);
            assert_eq!(value["input"], input, "{id}");
            assert_eq!(
                value["images"],
                input.as_array().unwrap().contains(&json!("image"))
            );
        }
        assert!(
            model_value(&args, &provider, "unknown")
                .get("input")
                .is_none()
        );
        let meta = args.model_profiles.provider("meta").unwrap();
        assert_eq!(
            model_value(&args, &meta, "muse-spark-1.3")["input"],
            json!(["text", "image"])
        );
    }

    #[test]
    fn rpc_dynamic_model_input_reflects_known_capabilities_without_guessing() {
        let model = json!({"id":"dynamic"});
        for (images, expected) in [
            (Some(true), Some(json!(["text", "image"]))),
            (Some(false), Some(json!(["text"]))),
            (None, None),
        ] {
            let details = pi_rs::ollama::ModelDetails {
                images,
                ..Default::default()
            };
            let result = model_with_input_details(model.clone(), Some(&details));
            assert_eq!(result.get("input"), expected.as_ref());
        }
        let configured = json!({"input":["image"]});
        let details = pi_rs::ollama::ModelDetails {
            images: Some(true),
            ..Default::default()
        };
        assert_eq!(
            model_with_input_details(configured, Some(&details))["input"],
            json!(["image"])
        );
    }

    #[test]
    fn rpc_rediscovery_clears_previously_known_dynamic_image_support() {
        let args = Cli::try_parse_from(["pi", "--offline", "--no-session"]).unwrap();
        let provider = args.model_profiles.provider("ollama").unwrap();
        let known = pi_rs::ollama::ModelDetails {
            images: Some(true),
            ..Default::default()
        };
        remember_model_images(
            &args,
            &provider,
            "dynamic",
            Some(&known),
            next_model_generation(&args),
        );
        assert_eq!(
            model_value(&args, &provider, "dynamic")["input"],
            json!(["text", "image"])
        );

        let unknown = pi_rs::ollama::ModelDetails::default();
        remember_model_images(
            &args,
            &provider,
            "dynamic",
            Some(&unknown),
            next_model_generation(&args),
        );
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );

        remember_model_images(
            &args,
            &provider,
            "dynamic",
            Some(&known),
            next_model_generation(&args),
        );
        remember_model_images(
            &args,
            &provider,
            "dynamic",
            None,
            next_model_generation(&args),
        );
        assert!(
            model_value(&args, &provider, "dynamic")
                .get("input")
                .is_none()
        );
    }

    #[test]
    fn rpc_selection_and_state_expose_model_input() {
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {"ollama": {"models": [
                {"id":"vision", "input":["text", "image"]},
                {"id":"text", "input":["text"]}
            ]}}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("ollama").unwrap();
        args.model = "vision".into();
        for (request, expected) in [
            (
                json!({"type":"set_model", "provider":"ollama"}),
                "Model not found: ollama/undefined",
            ),
            (
                json!({"type":"set_model", "provider":null, "modelId":"text"}),
                "Model not found: null/text",
            ),
            (
                json!({"type":"set_model", "provider":{}, "modelId":"text"}),
                "Model not found: [object Object]/text",
            ),
            (
                json!({"type":"set_model", "provider":"ollama", "modelId":[1,null,2]}),
                "Model not found: ollama/1,,2",
            ),
        ] {
            let error = command(&request, &mut args, &mut None).unwrap_err();
            assert!(matches!(error, Error::Config(message) if message == expected));
            assert_eq!(args.model, "vision");
        }
        let selected = command(
            &json!({"type":"set_model", "provider":"ollama", "modelId":"text"}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(selected["input"], json!(["text"]));
        let state = command(&json!({"type":"get_state"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(state["model"]["id"], "text");
        assert_eq!(state["model"]["input"], json!(["text"]));
        let selected = command(
            &json!({"type":"set_model", "modelId":"vision"}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(selected["id"], "vision");
    }

    #[test]
    fn rpc_configured_default_input_and_partial_override() {
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-session"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {"ollama": {
                "models": [{"id":"default"}, {"id":"vision", "input":["text", "image"]}],
                "modelOverrides": {"vision":{"name":"renamed"}}
            }}
        }))
        .unwrap();
        let provider = args.model_profiles.provider("ollama").unwrap();
        assert_eq!(
            model_value(&args, &provider, "default")["input"],
            json!(["text"])
        );
        assert_eq!(
            model_value(&args, &provider, "vision")["input"],
            json!(["text", "image"])
        );
        let models = available_models(&args, true).unwrap().rows;
        assert!(
            models
                .iter()
                .any(|m| m["id"] == "default" && m["input"] == json!(["text"]))
        );
        args.provider = provider;
        let result = command(
            &json!({"type":"set_model", "provider":"ollama", "modelId":"default"}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(result["input"], json!(["text"]));
        let state = command(&json!({"type":"get_state"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(state["model"]["input"], json!(["text"]));
    }

    #[test]
    fn rpc_dynamic_discovery_selection_state_and_cycle_keep_capabilities() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let server = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                let (mut stream, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(e) => panic!("{e}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let path = line.clone();
                let mut length = 0;
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut request_body = vec![0; length];
                reader.read_exact(&mut request_body).unwrap();
                let body = if path.starts_with("GET /v1/models ") {
                    r#"{"data":[{"id":"dynamic"},{"id":"other"}]}"#
                } else if path.starts_with("GET /api/ps ") {
                    r#"{"models":[]}"#
                } else if path.starts_with("POST /api/show ") {
                    if String::from_utf8_lossy(&request_body).contains("dynamic") {
                        r#"{"capabilities":["vision"]}"#
                    } else {
                        r#"{}"#
                    }
                } else {
                    panic!("unexpected request: {path}")
                };
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });
        let directory = tempfile::tempdir().unwrap();
        let mut args =
            Cli::try_parse_from(["pi", "--offline", "--no-session", "--endpoint", &endpoint])
                .unwrap();
        args.workspace = directory.path().to_path_buf();
        args.session = directory.path().join("session.jsonl");
        args.model = "other".into();
        let models = command(
            &json!({"type":"get_available_models"}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert!(
            models["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["id"] == "dynamic" && m["input"] == json!(["text", "image"]))
        );
        assert!(
            models["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["id"] == "other" && m.get("input").is_none())
        );
        args.rpc_model_images.lock().unwrap().entries.clear();
        let selected = command(
            &json!({"type":"set_model", "provider":"ollama", "modelId":"dynamic"}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(selected["input"], json!(["text", "image"]));
        let state = command(&json!({"type":"get_state"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(state["model"]["input"], json!(["text", "image"]));
        args.model = "other".into();
        args.model_scope = ["other", "dynamic"]
            .into_iter()
            .map(|model| super::super::model_selection::ScopedChoice {
                provider: args.provider.clone(),
                model: model.into(),
                thinking: None,
            })
            .collect();
        let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["input"], json!(["text", "image"]));
        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }

    #[test]
    fn cache_warming_extension_errors_use_rpc_field_names() {
        let event = json!({"type":"extension_error", "extension":"cache-hook",
            "event":"cache_warming_decision", "message":"failed"});
        let projected = extension_error_for_rpc(event);
        assert_eq!(projected["extensionPath"], "cache-hook");
        assert_eq!(projected["error"], "failed");
        assert_eq!(projected["event"], "cache_warming_decision");
        let with_source = json!({"type":"extension_error", "extension":"cache-hook",
            "extensionPath":"/extensions/cache", "message":"failed"});
        assert_eq!(
            extension_error_for_rpc(with_source)["extensionPath"],
            "/extensions/cache"
        );
        let other = json!({"type":"error", "message":"failed"});
        assert_eq!(extension_error_for_rpc(other.clone()), other);
    }

    #[test]
    fn rpc_html_export_uses_the_requested_format_and_protects_the_session() {
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.session = directory.path().join("source.jsonl");
        let mut session = Session::open(&args.session).unwrap();
        let output = directory.path().join("transcript.jsonl");
        let request = json!({"type":"export_html","outputPath":output});
        assert!(command(&request, &mut args, &mut None).is_err());
        session
            .append_user_with_images("fixture <text>".into(), vec![], None)
            .unwrap();
        drop(session);
        std::fs::write(&output, "old").unwrap();
        let url = reqwest::Url::from_file_path(&output).unwrap();
        let request = json!({"type":"export_html","outputPath":url.as_str()});
        let result = command(&request, &mut args, &mut None).unwrap();
        assert_eq!(result, Some(json!({"path":output})));
        let exported = std::fs::read_to_string(&output).unwrap();
        assert!(exported.starts_with("<!doctype html>"));
        assert!(exported.contains("fixture &lt;text&gt;"));
        let original = std::fs::read(&args.session).unwrap();
        let request = json!({"type":"export_html","outputPath":args.session});
        assert!(command(&request, &mut args, &mut None).is_err());
        assert_eq!(std::fs::read(&args.session).unwrap(), original);
        args.no_session = true;
        let error = command(&request, &mut args, &mut None).unwrap_err();
        assert!(matches!(error, Error::Config(message)
            if message == "Cannot export in-memory session to HTML"));
    }

    #[test]
    fn last_assistant_text_matches_pi_transcript_rules() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("upstream.jsonl");
        let answer = json!({"type":"message","id":"a","parentId":null,"message":{
            "role":"assistant","stopReason":"stop","content":[
                {"type":"text","text":" \u{feff}Hello"},
                {"type":"thinking","thinking":"private"},
                {"type":"text","text":" world\n"}
            ]
        }});
        let aborted = json!({"type":"message","id":"b","parentId":"a","message":{
            "role":"assistant","stopReason":"aborted","content":[]
        }});
        let thinking_only = json!({"type":"message","id":"c","parentId":"b","message":{
            "role":"assistant","stopReason":"aborted",
            "content":[{"type":"thinking","thinking":"partial reasoning"}]
        }});
        let empty_reply = json!({"type":"message","id":"d","parentId":"c","message":{
            "role":"assistant","stopReason":"stop","content":[]
        }});
        let failed = json!({"type":"message","id":"e","parentId":"d","message":{
            "role":"assistant","stopReason":"error","content":[{"type":"text","text":" \u{0085}partial\u{feff}"}]
        }});
        let empty_edit = json!({"type":"context_edit","id":"f","parentId":"e","targetId":"a",
            "replacement":{"content":[]}});
        let omit_failure = json!({"type":"context_edit","id":"g","parentId":"f","targetId":"e",
            "replacement":null});
        let omit_empty_reply = json!({"type":"context_edit","id":"h","parentId":"g","targetId":"d",
            "replacement":null});
        let sibling = json!({"type":"message","id":"i","parentId":"a","message":{
            "role":"assistant","stopReason":"aborted","content":[{"type":"text","text":"\u{feff} "}]
        }});
        let newer = json!({"type":"message","id":"j","parentId":"i","message":{
            "role":"assistant","stopReason":"stop","content":[{"type":"text","text":"newer"}]
        }});
        let edit_newer = json!({"type":"context_edit","id":"k","parentId":"j","targetId":"j",
            "replacement":{"content":[]}});
        let omit_newer = json!({"type":"context_edit","id":"l","parentId":"k","targetId":"j",
            "replacement":null});
        let compacted = json!({"type":"compaction","id":"m","parentId":"l",
            "firstKeptEntryId":"i","summary":"summary","tokensBefore":100});
        let entries = [
            json!({"type":"session","version":3}),
            answer,
            aborted,
            thinking_only,
            empty_reply,
            failed,
            empty_edit,
            omit_failure,
            omit_empty_reply,
            sibling,
            newer,
            edit_newer,
            omit_newer,
            compacted,
        ];
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        for (length, expected) in [
            (1, json!({})),
            (2, json!({"text":"Hello world"})),
            (3, json!({"text":"Hello world"})),
            (4, json!({"text":"Hello world"})),
            (5, json!({})),
            (6, json!({"text":"\u{0085}partial"})),
            (7, json!({"text":"\u{0085}partial"})),
            (8, json!({})),
            (9, json!({})),
            (10, json!({"text":"Hello world"})),
            (11, json!({"text":"newer"})),
            (12, json!({})),
            (13, json!({"text":"Hello world"})),
            (14, json!({})),
        ] {
            let body = entries[..length]
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n");
            std::fs::write(&source, body).unwrap();
            args.session = root.path().join(format!("native-{length}.jsonl"));
            super::super::sessions::import(&source, &args.session).unwrap();
            assert_eq!(
                command(
                    &json!({"type":"get_last_assistant_text"}),
                    &mut args,
                    &mut None
                )
                .unwrap(),
                Some(expected)
            );
            if length == 12 {
                let messages = command(&json!({"type":"get_messages"}), &mut args, &mut None)
                    .unwrap()
                    .unwrap();
                let last = messages["messages"].as_array().unwrap().last().unwrap();
                assert_eq!(last["stopReason"], "stop");
                assert_eq!(last["content"], json!([]));
            }
        }
    }

    #[test]
    fn manual_compaction_end_has_result_or_diagnostic_unless_aborted() {
        let failed = json!({"success":false,"error":"Nothing to compact (session too small)"});
        assert_eq!(
            manual_compaction_end(&failed, false),
            json!({"type":"compaction_end","reason":"manual","aborted":false,"willRetry":false,
                "errorMessage":"Compaction failed: Nothing to compact (session too small)"})
        );
        assert_eq!(
            manual_compaction_end(
                &json!({"success":false,"error":"Compaction cancelled"}),
                true
            ),
            json!({"type":"compaction_end","reason":"manual","aborted":true,"willRetry":false})
        );
        let result = json!({"summary":"summary","firstKeptEntryId":"12","tokensBefore":1000,
            "estimatedTokensAfter":100});
        assert_eq!(
            manual_compaction_end(&json!({"success":true,"data":result}), false),
            json!({"type":"compaction_end","reason":"manual","aborted":false,"willRetry":false,
                "result":result})
        );
    }

    #[test]
    fn automatic_run_events_do_not_complete_a_reserved_compaction() {
        let mut busy = true;
        let mut abort = vec![(1, json!({"type":"abort","id":"compact-abort"}))];
        let mut bash = None;
        let mut compact = Some(json!({"type":"compact","id":"focus","_rpc_operation":1}));
        let mut stream = super::super::rpc_events::Stream::default();
        let args = Cli::try_parse_from(["pi"]).unwrap();
        forward_event(
            json!({"type":"agent_started","thinking":"off","_rpc_operation":2}),
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert!(stream.rpc_agent_active());
        forward_event(
            json!({"type":"agent_settled","success":true,"_rpc_operation":2}),
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert!(compact.is_some());
        assert_eq!(abort.len(), 1);
        assert_eq!(abort[0].1["id"], "compact-abort");
    }

    #[test]
    fn compaction_stays_busy_until_its_completion_response() {
        let mut busy = true;
        let mut abort = vec![
            (0, json!({"type":"abort","id":"during-compaction"})),
            (1, json!({"type":"abort","id":"next-run"})),
        ];
        let mut bash = None;
        let mut compact = Some(json!({"type":"compact","id":"focus","_rpc_operation":0}));
        let mut stream = super::super::rpc_events::Stream::default();
        let args = Cli::try_parse_from(["pi"]).unwrap();
        forward_event(
            json!({"type":"agent_settled","success":true,"_rpc_operation":0}),
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert!(busy);
        assert!(compact.is_some());
        assert_eq!(abort[0].1["id"], "during-compaction");
        forward_event(
            json!({"type":"response","command":"compact","id":"unrelated",
                "success":true,"data":{"summary":"other"},"_rpc_operation":1}),
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert!(compact.is_some());
        assert_eq!(abort.len(), 2);
        let response = json!({
            "type": "response", "command": "compact", "id": "focus",
            "success": true, "data": {"summary": "done"}, "_rpc_operation": 0,
        });
        forward_event(
            response,
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert!(!busy);
        assert!(compact.is_none());
        assert_eq!(abort.len(), 1);
        assert_eq!(abort[0].1["id"], "next-run");
    }

    #[test]
    fn settling_one_run_preserves_abort_waiting_for_the_next() {
        let mut busy = true;
        let mut abort = vec![
            (3, json!({"type":"abort","id":"first"})),
            (4, json!({"type":"abort","id":"second"})),
        ];
        let mut bash = None;
        let mut compact = None;
        let mut stream = super::super::rpc_events::Stream::default();
        let args = Cli::try_parse_from(["pi"]).unwrap();
        forward_event(
            json!({"type":"agent_settled","success":false,"_rpc_operation":3}),
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert_eq!(abort.len(), 1);
        assert_eq!(abort[0].1["id"], "second");
        forward_event(
            json!({"type":"agent_settled","success":false,"_rpc_operation":4}),
            &mut busy,
            &mut abort,
            &mut bash,
            &mut compact,
            &mut stream,
            &args,
        )
        .unwrap();
        assert!(abort.is_empty());
    }

    #[test]
    fn invalid_names_leave_the_existing_session_unchanged() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let mut session = Session::open(&path).unwrap();
        session.set_name("original").unwrap();
        drop(session);
        let before = std::fs::read(&path).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.session = path.clone();
        let mut worker = None;
        for name in [
            json!(""),
            json!(" \t\n"),
            json!("\u{3000}"),
            json!(null),
            json!(42),
        ] {
            assert!(
                command(
                    &json!({"type":"set_session_name", "name":name}),
                    &mut args,
                    &mut worker
                )
                .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
        command(
            &json!({"type":"set_session_name", "name":"  設計  "}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        assert_eq!(Session::snapshot(&path).unwrap().name(), Some("設計"));
        let before_repeat = Session::snapshot(&path).unwrap().records().len();
        command(
            &json!({"type":"set_session_name", "name":"設計"}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        let snapshot = Session::snapshot(&path).unwrap();
        assert_eq!(snapshot.records().len(), before_repeat + 1);
        assert_eq!(snapshot.name(), Some("設計"));
    }

    #[test]
    fn new_session_retains_parent_and_rejects_invalid_parent_before_switching() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        drop(Session::open(&source).unwrap());
        let original = std::fs::read(&source).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = root.path().to_path_buf();
        args.session = source.clone();
        args.session_dir = Some(root.path().join("sessions"));
        let mut worker = None;
        assert!(
            command(
                &json!({"type":"new_session","parentSession":42}),
                &mut args,
                &mut worker
            )
            .is_err()
        );
        assert_eq!(args.session, source);
        let parent = source.to_string_lossy().into_owned();
        command(
            &json!({"type":"new_session","parentSession":parent}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        let child = Session::snapshot(&args.session).unwrap();
        assert_eq!(child.parent_session(), Some(parent.as_str()));
        assert!(child.current_messages().is_empty());
        assert_eq!(
            super::sessions::summary(&args.session, &child)
                .parent_session
                .as_deref(),
            Some(parent.as_str())
        );
        let export = root.path().join("export.jsonl");
        child.export_jsonl(&export).unwrap();
        assert_eq!(
            Session::snapshot(export).unwrap().parent_session(),
            Some(parent.as_str())
        );
        assert_eq!(std::fs::read(&source).unwrap(), original);
        command(&json!({"type":"new_session"}), &mut args, &mut worker).unwrap();
        assert!(
            Session::snapshot(&args.session)
                .unwrap()
                .parent_session()
                .is_none()
        );
    }

    #[test]
    fn native_session_commands_preserve_sources_and_restore_selection() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        let mut session = Session::open(&source).unwrap();
        session.select_model("fixture:4b", Some("low")).unwrap();
        session
            .append_user_with_images("first".into(), vec![], None)
            .unwrap();
        let first = session.head();
        session
            .append_user_with_images("second".into(), vec![], None)
            .unwrap();
        let second = session.head();
        drop(session);
        let before = std::fs::read(&source).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = root.path().to_path_buf();
        args.session = source.clone();
        args.session_dir = Some(root.path().join("sessions"));
        let mut worker = None;
        let entries = command(
            &json!({"type":"get_entries", "since":first.to_string()}),
            &mut args,
            &mut worker,
        )
        .unwrap()
        .unwrap();
        assert_eq!(entries["entries"][0]["id"], second.to_string());
        assert_eq!(entries["entries"][0]["type"], "message");
        assert_eq!(entries["entries"][0]["parentId"], first.to_string());
        let forks = command(&json!({"type":"get_fork_messages"}), &mut args, &mut worker)
            .unwrap()
            .unwrap();
        assert_eq!(forks["messages"].as_array().unwrap().len(), 2);
        let tree = command(&json!({"type":"get_tree"}), &mut args, &mut worker)
            .unwrap()
            .unwrap();
        assert_eq!(tree["tree"].as_array().unwrap().len(), 1);
        let forked = command(
            &json!({"type":"fork","entryId":second.to_string()}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        assert_eq!(forked, Some(json!({"text":"second","cancelled":false})));
        assert_ne!(args.session, source);
        assert_eq!(args.model, "fixture:4b");
        assert_eq!(args.thinking.as_deref(), Some("low"));
        let fork = Session::open(&args.session).unwrap();
        assert_eq!(fork.conversation_at(fork.head()).unwrap().len(), 1);
        assert_eq!(
            fork.parent_session(),
            Some(source.to_string_lossy().as_ref())
        );
        drop(fork);
        assert_eq!(std::fs::read(&source).unwrap(), before);
        command(
            &json!({"type":"switch_session","sessionPath":source}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        assert_eq!(args.session, source);
        let cloned = command(&json!({"type":"clone"}), &mut args, &mut worker).unwrap();
        assert_eq!(cloned, Some(json!({"cancelled":false})));
        let clone = Session::snapshot(&args.session).unwrap();
        assert_eq!(clone.current_messages().len(), 2);
        let cloned = command(
            &json!({"type":"clone","includeNative":true}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        assert_eq!(
            cloned,
            Some(json!({"cancelled":false,"sessionFile":args.session}))
        );
        assert!(
            command(
                &json!({"type":"get_entries","since":"999999"}),
                &mut args,
                &mut worker
            )
            .is_err()
        );
    }

    #[test]
    fn clone_rejects_sessions_without_a_visible_leaf() {
        let root = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = root.path().to_path_buf();
        args.session = root.path().join("source.jsonl");
        let mut session = Session::open(&args.session).unwrap();
        session.set_working_directory(root.path()).unwrap();
        drop(session);
        let original = args.session.clone();
        let error = command(&json!({"type":"clone"}), &mut args, &mut None).unwrap_err();
        assert!(matches!(error, Error::Config(message)
            if message == "Cannot clone session: no current entry selected"));
        assert_eq!(args.session, original);
    }

    #[test]
    fn fork_destination_replaced_before_first_reopen_is_rejected() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        let destination = root.path().join("fork.jsonl");
        let moved = root.path().join("moved.jsonl");
        let replacement_path = root.path().join("replacement.jsonl");
        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        args.workspace = root.path().to_path_buf();
        args.session = source.clone();

        let mut session = Session::open(&source).unwrap();
        session.set_working_directory(root.path()).unwrap();
        session
            .append_user_with_images("fixture".into(), vec![], None)
            .unwrap();
        let created_id = sessions::fork(
            &session,
            &source,
            session.head(),
            &destination,
            root.path(),
        )
        .unwrap();
        drop(session);

        let replacement = Session::open(&replacement_path).unwrap();
        assert_ne!(replacement.session_id(), created_id);
        drop(replacement);
        let replacement_bytes = std::fs::read(&replacement_path).unwrap();
        // Swap after publication, before any session open of the fork destination.
        std::fs::rename(&destination, &moved).unwrap();
        std::fs::rename(&replacement_path, &destination).unwrap();

        let error = switch_session_with_id(&mut args, &destination, Some(created_id)).unwrap_err();
        assert!(matches!(error, Error::Session(message) if message == "journal session ID changed"));
        assert_eq!(args.session, source);
        assert_eq!(std::fs::read(&destination).unwrap(), replacement_bytes);
        assert_eq!(Session::snapshot(&moved).unwrap().session_id(), created_id);
    }

    #[test]
    fn switching_workspaces_restores_directory_and_rejects_missing_directories_atomically() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("other");
        std::fs::create_dir(&workspace).unwrap();
        let path = root.path().join("other.jsonl");
        let mut session = Session::open(&path).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session.select_model("other-model", None).unwrap();
        session
            .append_user_with_images("existing conversation".into(), Vec::new(), None)
            .unwrap();
        drop(session);
        let mut args = Cli::try_parse_from(["pi", "--no-trust"]).unwrap();
        switch_session(&mut args, &path).unwrap();
        assert_eq!(args.workspace, workspace.canonicalize().unwrap());
        assert_eq!(args.model, "other-model");
        assert!(!args.trusted);
        let previous = args.session.clone();
        let invalid = root.path().join("invalid.jsonl");
        let mut session = Session::open(&invalid).unwrap();
        let missing = root.path().join("missing");
        std::fs::create_dir(&missing).unwrap();
        session.set_working_directory(&missing).unwrap();
        std::fs::remove_dir(&missing).unwrap();
        session.select_model("invalid-model", None).unwrap();
        drop(session);
        assert!(switch_session(&mut args, &invalid).is_err());
        assert_eq!(args.workspace, workspace.canonicalize().unwrap());
        assert_eq!(args.session, previous);
        assert_eq!(args.model, "other-model");
    }

    #[test]
    fn switching_to_empty_saved_session_uses_initial_model() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("empty.jsonl");
        let mut session = Session::open(&path).unwrap();
        session.set_working_directory(root.path()).unwrap();
        session.select_model("old-model", Some("low")).unwrap();
        drop(session);
        let mut args = Cli::try_parse_from(["pi", "--no-trust"]).unwrap();
        args.workspace = root.path().into();
        args.model = "initial-model".into();
        args.remember_initial_selection();
        args.model = "current-model".into();
        switch_session(&mut args, &path).unwrap();
        assert_eq!(args.model, "initial-model");
    }

    #[test]
    fn new_session_restores_original_explicit_cli_selection() {
        let root = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.workspace = root.path().into();
        args.session = root.path().join("current.jsonl");
        args.session_dir = Some(root.path().into());
        args.endpoint = "https://example.invalid/v1/chat/completions".into();
        args.endpoint_explicit = true;
        args.initial_connection = Some((super::super::Provider::Ollama, args.endpoint.clone()));
        args.model = "alpha".into();
        args.thinking = Some("low".into());
        args.model_explicit = true;
        args.thinking_explicit = true;
        args.remember_initial_selection();
        args.change_model(
            super::super::Provider::Ollama,
            "beta".into(),
            Some("high".into()),
            pi_rs::ModelSelectSource::Set,
        )
        .unwrap();
        command(&json!({"type":"new_session"}), &mut args, &mut None).unwrap();
        assert_eq!(
            (args.model.as_str(), args.thinking.as_deref()),
            ("alpha", Some("low"))
        );
        assert_eq!(
            Session::open(&args.session).unwrap().model_selection(),
            Some(("alpha".into(), Some("low".into())))
        );
    }

    #[test]
    fn workspace_switch_discovers_dynamic_scope_models() {
        use std::io::Read;
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        std::fs::create_dir_all(launch.join(".pi")).unwrap();
        std::fs::create_dir_all(target.join(".pi")).unwrap();
        std::fs::write(
            target.join(".pi/settings.json"),
            json!({"enabledModels":["ollama/dynamic:high"]}).to_string(),
        )
        .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 2048];
            let n = stream.read(&mut request).unwrap();
            assert!(String::from_utf8_lossy(&request[..n]).starts_with("GET /v1/models "));
            let body = r#"{"data":[{"id":"dynamic"}]}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let target_session = root.path().join("target.jsonl");
        Session::open(&target_session)
            .unwrap()
            .set_working_directory(&target)
            .unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.workspace = launch;
        args.session = root.path().join("launch.jsonl");
        args.session_dir = Some(root.path().into());
        args.trust = true;
        args.model_profiles = super::super::model_profiles::Profiles::parse(
            &json!({"providers":{"ollama":{"baseUrl":endpoint, "models":[{"id":"alpha"}]}}}),
        )
        .unwrap();
        args.endpoint = args
            .model_profiles
            .endpoint(&super::super::Provider::Ollama)
            .into();
        args.model = "alpha".into();
        args.remember_initial_selection();
        switch_session(&mut args, &target_session).unwrap();
        server.join().unwrap();
        assert_eq!(args.model, "dynamic");
        assert_eq!(
            args.model_scope
                .iter()
                .map(|c| c.model.as_str())
                .collect::<Vec<_>>(),
            ["dynamic"]
        );
        command(&json!({"type":"new_session"}), &mut args, &mut None).unwrap();
        assert_eq!(args.model, "dynamic");
    }

    #[test]
    fn ollama_restore_catalog_ignores_late_rpc_results() {
        let root = tempfile::tempdir().unwrap();
        let provider = Provider::Ollama;
        let mut args = Cli::try_parse_from([
            "pi",
            "--offline",
            "--no-extensions",
            "--models",
            "ollama/relay-*",
        ])
        .unwrap();
        args.workspace = root.path().into();
        args.session = root.path().join("current.jsonl");
        args.session_dir = Some(root.path().into());
        args.model = "relay-beta".into();
        let profiles = |key| {
            super::super::model_profiles::Profiles::parse(&json!({
                "providers":{"ollama":{"baseUrl":"http://127.0.0.1:1/v1","apiKey":key}}
            }))
            .unwrap()
        };
        args.apply_model_profiles(profiles("first-fixture"))
            .unwrap();
        let listing = |args: &Cli, models: &[&str]| {
            let mut catalog = super::super::model_selection::Catalog::static_models(
                args,
                provider.clone(),
                Vec::new(),
            );
            catalog.advertised_models = Some(models.iter().map(|id| (*id).into()).collect());
            AvailableModels {
                restore_catalogs: vec![
                    restorable_catalog(args, &catalog, next_model_generation(args)).unwrap(),
                ],
                ..Default::default()
            }
        };
        let is_empty_catalog = |args: &Cli| {
            args.advertised_models(&provider)
                .is_some_and(|models| models.is_empty())
        };

        args.remember_initial_selection();
        listing(&args, &["relay-beta"]).list_response(&mut args);
        args.refresh_workspace_selection().unwrap();
        assert_eq!(args.model_scope[0].model, "relay-beta");

        let old = listing(&args, &["relay-beta"]);
        let new = listing(&args, &[]);
        new.list_response(&mut args);
        old.list_response(&mut args);
        assert!(is_empty_catalog(&args));
        assert!(available_models(&args, false).unwrap().choices.is_empty());
        command(&json!({"type":"new_session"}), &mut args, &mut None).unwrap();
        assert!(args.model_scope.is_empty());
        assert!(
            !args
                .discovered_models
                .iter()
                .any(|(id, model)| { id == provider.id() && model == "relay-beta" })
        );

        let old_credential = listing(&args, &["relay-beta"]);
        args.apply_model_profiles(profiles("second-fixture"))
            .unwrap();
        assert!(args.advertised_models(&provider).is_none());
        old_credential.list_response(&mut args);
        args.apply_model_profiles(profiles("first-fixture"))
            .unwrap();
        assert!(is_empty_catalog(&args));

        let old_endpoint = listing(&args, &["relay-beta"]);
        let endpoint = std::mem::replace(
            &mut args.endpoint,
            "http://127.0.0.1:2/v1/chat/completions".into(),
        );
        old_endpoint.list_response(&mut args);
        args.endpoint = endpoint;
        assert!(is_empty_catalog(&args));
    }

    #[test]
    fn scoped_rpc_cycle_uses_latest_qwen_listing_for_the_same_route() {
        use crate::model_selection::Catalog;

        let root = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        let name = "qwen-token-plan-individual";
        let current = "qwen4-max";
        let bundled = "qwen3.8-max";
        let removed = "qwen4-max-preview";
        let alternate = "relay-alternate";
        let configured = "relay-configured";
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {(name): {
                "baseUrl": "https://relay.example/v1",
                "apiKey": "fixture-default",
                "models": [{"id":configured}],
                "modelOverrides": {
                    (alternate): {"headers": {"Authorization": "Bearer fixture-alternate"}}
                }
            }}
        }))
        .unwrap();
        let provider = args.model_profiles.provider(name).unwrap();
        args.provider = provider.clone();
        args.endpoint = args.model_profiles.endpoint(&provider).into();
        args.session = root.path().join("current.jsonl");
        args.model = current.into();
        let scope = Catalog::static_models(
            &args,
            provider.clone(),
            [current, bundled, removed, alternate, configured]
                .map(str::to_owned)
                .to_vec(),
        );
        args.resolve_model_scope(
            [current, bundled, removed, alternate, configured]
                .map(|model| format!("{name}/{model}:low"))
                .to_vec(),
            &[scope],
        );
        let listing = |args: &mut Cli, ids: &[&str]| {
            let mut catalog = Catalog::static_models(args, provider.clone(), Vec::new());
            catalog.advertised_models = Some(ids.iter().map(|&id| id.to_owned()).collect());
            let generation = next_model_generation(args);
            AvailableModels {
                restore_catalogs: vec![restorable_catalog(args, &catalog, generation).unwrap()],
                ..Default::default()
            }
            .list_response(args);
        };

        listing(&mut args, &[current, bundled, removed]);
        assert_eq!(available_models(&args, false).unwrap().choices.len(), 5);
        listing(&mut args, &[current]);

        let cycled = command(&json!({"type": "cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["id"], alternate);
        assert_eq!(cycled["thinkingLevel"], "low");
        assert_eq!(cycled["isScoped"], true);
        let cycled = command(&json!({"type": "cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["id"], configured);
        assert_eq!(args.model_scope.len(), 5);
        let cycled = command(&json!({"type": "cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["id"], current);
        args.model_scope
            .retain(|choice| [current, bundled, removed].contains(&choice.model.as_str()));
        assert_eq!(
            command(&json!({"type": "cycle_model"}), &mut args, &mut None).unwrap(),
            Some(Value::Null)
        );
    }

    #[test]
    fn scoped_rpc_cycle_uses_the_refreshed_qwen_id_spelling() {
        use crate::model_selection::Catalog;

        const PROVIDER: &str = "qwen-token-plan-individual";
        const CURRENT: &str = "qwen4-max";
        const ORIGINAL: &str = "qwen4-max-preview";
        const ADVERTISED: &str = "QWEN4-MAX-PREVIEW";

        let root = tempfile::tempdir().unwrap();
        for separate_route in [false, true] {
            let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
            args.workspace = root.path().into();
            args.session = root.path().join(format!("qwen-{separate_route}.jsonl"));
            let models = if separate_route {
                json!([{"id": ADVERTISED, "baseUrl": "https://other-relay.example/v1"}])
            } else {
                json!([])
            };
            args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
                "providers": {(PROVIDER): {
                    "baseUrl": "https://relay.example/v1",
                    "apiKey": "fixture-default",
                    "models": models,
                    "modelOverrides": {(ORIGINAL): {"maxTokens": 8192}}
                }}
            }))
            .unwrap();
            let provider = args.model_profiles.provider(PROVIDER).unwrap();
            args.provider = provider.clone();
            args.endpoint = args.model_profiles.endpoint(&provider).into();
            args.model = CURRENT.into();
            let scope = Catalog::static_models(
                &args,
                provider.clone(),
                vec![CURRENT.into(), ORIGINAL.into(), ADVERTISED.into()],
            );
            args.resolve_model_scope(
                vec![
                    format!("{PROVIDER}/{CURRENT}"),
                    format!("{PROVIDER}/{ORIGINAL}:low"),
                ],
                &[scope],
            );
            let listing = |args: &mut Cli, ids: &[&str]| {
                let models = ids.iter().map(|&id| id.to_owned()).collect::<Vec<_>>();
                let mut catalog = Catalog::static_models(args, provider.clone(), models.clone());
                let rows = models
                    .iter()
                    .map(|id| model_value_without_cache(args, &provider, id))
                    .collect();
                catalog.advertised_models = Some(models);
                AvailableModels {
                    rows,
                    restore_catalogs: vec![
                        restorable_catalog(args, &catalog, next_model_generation(args)).unwrap(),
                    ],
                    ..Default::default()
                }
                .list_response(args)
            };
            let cycle = |args: &mut Cli| {
                command(&json!({"type":"cycle_model"}), args, &mut None)
                    .unwrap()
                    .unwrap()
            };

            listing(&mut args, &[CURRENT, ORIGINAL, ADVERTISED]);
            assert_eq!(cycle(&mut args)["model"]["id"], ORIGINAL);
            assert_eq!(cycle(&mut args)["model"]["id"], CURRENT);

            // The scope already resolved ":low" as a thinking level. A new
            // literal ID with that suffix must not replace the selected model.
            if !separate_route {
                let literal = format!("{ORIGINAL}:low");
                let refreshed = listing(&mut args, &[CURRENT, &literal]);
                assert_eq!(refreshed["models"][1]["id"], literal);
                assert_eq!(cycle(&mut args), Value::Null);
                assert_eq!(args.model_scope[1].model, ORIGINAL);
                assert_eq!(args.model_scope[1].thinking.as_deref(), Some("low"));
            }

            // Publish the refreshed get_available_models catalog through its RPC response path.
            let response = listing(&mut args, &[CURRENT, ADVERTISED]);
            assert_eq!(response["models"][1]["id"], ADVERTISED);
            assert_eq!(args.model, CURRENT);
            let cycled = cycle(&mut args);
            if separate_route {
                assert_eq!(cycled, Value::Null);
                continue;
            }
            assert_eq!(cycled["model"]["id"], ADVERTISED);
            assert_eq!(cycled["model"]["maxTokens"], 8192);
            assert_eq!(cycled["thinkingLevel"], "low");
            assert_eq!(cycled["isScoped"], true);
            assert_eq!(args.recorded_model(), ORIGINAL);
            assert_eq!(args.model_scope[1].model, ORIGINAL);

            let explicit = command(
                &json!({"type":"set_model", "provider":PROVIDER, "modelId":ADVERTISED}),
                &mut args,
                &mut None,
            )
            .unwrap()
            .unwrap();
            assert_eq!(explicit["id"], ADVERTISED);
            assert_ne!(explicit["maxTokens"], 8192);
            assert_eq!(args.recorded_model(), ADVERTISED);
            assert_eq!(cycle(&mut args)["model"]["id"], CURRENT);
        }
    }

    #[test]
    fn scoped_rpc_cycle_preserves_the_literal_qwen_id_from_the_first_listing() {
        use crate::model_selection::Catalog;

        const PROVIDER: &str = "qwen-token-plan-individual";
        const CURRENT: &str = "qwen4-max";
        const ORIGINAL: &str = "qwen4-max-preview";
        const ADVERTISED: &str = "QWEN4-MAX-PREVIEW";

        let root = tempfile::tempdir().unwrap();
        let mut launch = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        launch.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {(PROVIDER): {
                "baseUrl": "https://relay.example/v1",
                "apiKey": "fixture",
                "modelOverrides": {(ORIGINAL): {"maxTokens": 8192}}
            }}
        }))
        .unwrap();
        let provider = launch.model_profiles.provider(PROVIDER).unwrap();
        launch.provider = provider.clone();
        launch.endpoint = launch.model_profiles.endpoint(&provider).into();
        launch.model = CURRENT.into();
        let cases = [
            (
                vec![format!("{PROVIDER}/{ORIGINAL}:low")],
                ORIGINAL,
                "low",
                8192,
            ),
            (
                vec![
                    format!("{PROVIDER}/{ORIGINAL}:low"),
                    format!("{PROVIDER}/{ADVERTISED}:medium"),
                ],
                ADVERTISED,
                "low",
                393_216,
            ),
            (
                vec![format!("{PROVIDER}/{ADVERTISED}:medium")],
                ADVERTISED,
                "medium",
                393_216,
            ),
            (
                vec![
                    format!("{PROVIDER}/*preview:medium"),
                    format!("{PROVIDER}/{ORIGINAL}:low"),
                ],
                ADVERTISED,
                "medium",
                393_216,
            ),
        ];
        let with_literal_suffix = (
            vec![
                format!("{PROVIDER}/{ORIGINAL}:medium"),
                format!("{PROVIDER}/{ADVERTISED}:low"),
            ],
            ORIGINAL,
            "medium",
            8192,
        );
        let cases = cases.into_iter().map(|case| (case, false))
            .chain([(with_literal_suffix, true)]);
        for (index, ((patterns, recorded, level, max_tokens), literal_suffix)) in cases.enumerate() {
            let mut args = launch.clone();
            args.session = root.path().join(format!("first-listing-{index}.jsonl"));
            let mut listed = vec![CURRENT.into(), ADVERTISED.into()];
            if literal_suffix {
                listed.push(format!("{ADVERTISED}:low"));
            }
            let mut catalog = Catalog::static_models(&args, provider.clone(), listed);
            catalog.advertised_models = Some(catalog.models.clone());
            args.remember_advertised_models(restorable_catalog(&args, &catalog, 1).unwrap());
            let patterns = std::iter::once(format!("{PROVIDER}/{CURRENT}"))
                .chain(patterns)
                .collect();
            let warnings = args.resolve_model_scope(patterns, std::slice::from_ref(&catalog));
            assert!(warnings.is_empty(), "{warnings:?}");
            assert_eq!(args.model_scope[1].model, ADVERTISED);
            if literal_suffix {
                assert_eq!(args.model_scope[2].model, format!("{ADVERTISED}:low"));
                assert!(args.model_scope[2].thinking.is_none());
            }

            let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
                .unwrap()
                .unwrap();
            assert_eq!(cycled["model"]["id"], ADVERTISED);
            assert_eq!(cycled["model"]["maxTokens"], max_tokens);
            assert_eq!(cycled["thinkingLevel"], level);
            assert_eq!(args.recorded_model(), recorded);
            assert_eq!(
                args.open_session().unwrap().model_selection().unwrap().0,
                recorded
            );
        }
    }

    #[test]
    fn completed_rpc_model_listing_waits_for_accepted_startup_shutdown() {
        let mut args = Cli::try_parse_from(["pi", "--offline", "--provider", "ollama"]).unwrap();
        let current = ModelListingConfiguration::capture(&args);
        let accepted = AtomicUsize::new(4);
        let (sender, receiver) = mpsc::channel();
        assert!(sender.send(Ok(AvailableModels::default())).is_ok());
        let mut listing = PendingModelListing {
            request: json!({"type":"get_available_models","id":"list"}),
            configuration: Some(current.clone()),
            receiver,
            completed: None,
        };
        let start = PendingStart::Current;
        let startup = StartupDrain {
            boundary: accepted.load(Ordering::Acquire),
            failed: false,
        };
        let mut deferred = VecDeque::from([
            json!({"type":"get_messages","id":"before"}),
            json!({"type":"switch_session","id":"switch","sessionPath":"target.jsonl"}),
        ]);
        let mut shutdown_state = ShutdownState::None;

        // List, read, and switch have been routed. Shutdown is accepted but unread.
        assert!(!shutdown_state.startup_switch_precedes_shutdown(&deferred));
        assert!(
            listing
                .poll(
                    &mut args,
                    &current,
                    || model_listing_startup_boundary(&accepted, Some(&start), None),
                    Some(3),
                    false,
                    |_| panic!("listing should use its completed result"),
                )
                .is_none()
        );

        assert!(
            startup
                .route(
                    json!({"type":"shutdown","id":"stop"}),
                    &mut deferred,
                    &mut shutdown_state,
                    false,
                    |request, _| panic!("unexpected response to {request}"),
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(
            shutdown_state,
            ShutdownState::QueuedAtStartup {
                listing_replied_early: false,
            }
        );
        assert!(shutdown_state.startup_switch_precedes_shutdown(&deferred));

        // Paused reads do not release a listing needed to cancel a queued switch.
        let mut listings = vec![listing];
        poll_model_listings(
            &mut listings,
            &mut args,
            || panic!("listing already captured its boundary"),
            None,
            &shutdown_state,
            &deferred,
            |request, _| panic!("unexpected response to {request} before cancellation"),
        )
        .unwrap();
        assert_eq!(listings.len(), 1);
    }

    #[test]
    fn completed_rpc_model_listing_replies_when_worker_query_blocks_input() {
        for boundary_already_captured in [false, true] {
            let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
            let request = json!({"type":"get_available_models","id":"list"});
            let (sender, receiver) = mpsc::channel();
            sender
                .send(Ok(AvailableModels {
                    rows: vec![json!({"id":"fixture-model"})],
                    ..Default::default()
                }))
                .unwrap();
            let mut queries = vec![PendingModelListing {
                request: request.clone(),
                configuration: Some(ModelListingConfiguration::capture(&args)),
                receiver,
                completed: None,
            }];
            let accepted = AtomicUsize::new(4);
            let start = PendingStart::Current;
            let startup_boundary = || model_listing_startup_boundary(&accepted, Some(&start), None);
            let shutdown = ShutdownState::None;
            let deferred = VecDeque::new();

            if boundary_already_captured {
                // get_commands and get_state are accepted but both are still unread.
                poll_model_listings(
                    &mut queries,
                    &mut args,
                    startup_boundary,
                    Some(2),
                    &shutdown,
                    &deferred,
                    |request, _| panic!("unexpected response to {request} before the boundary"),
                )
                .unwrap();
                assert_eq!(
                    queries[0].completed.as_ref().map(|(boundary, _)| *boundary),
                    Some(4)
                );
            }

            // Dispatching get_commands pauses reads with get_state still unread.
            let mut replies = Vec::new();
            let reply_boundary = poll_model_listings(
                &mut queries,
                &mut args,
                startup_boundary,
                None,
                &shutdown,
                &deferred,
                |request, result| {
                    replies.push(response_value(request, result));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(reply_boundary, 4);
            assert!(
                queries.is_empty(),
                "boundary already captured: {boundary_already_captured}"
            );
            assert_eq!(
                replies,
                [response_value(
                    &request,
                    Ok(Some(json!({"models":[{"id":"fixture-model"}]}))),
                )],
            );
        }
    }

    #[test]
    fn completed_rpc_model_listings_reply_during_ordinary_shutdown() {
        let shutdown = json!({"type":"shutdown","id":"stop"});
        let switch = json!({"type":"switch_session","id":"switch","sessionPath":"target.jsonl"});
        for (case, shutdown_state, deferred) in [
            (
                "switch and shutdown queued after startup",
                ShutdownState::Queued,
                VecDeque::from([switch, shutdown.clone()]),
            ),
            (
                "shutdown in progress",
                ShutdownState::Pending(shutdown.clone()),
                VecDeque::new(),
            ),
            (
                "shutdown queued at startup without a switch",
                ShutdownState::QueuedAtStartup {
                    listing_replied_early: false,
                },
                VecDeque::from([shutdown]),
            ),
        ] {
            let mut args =
                Cli::try_parse_from(["pi", "--offline", "--provider", "ollama"]).unwrap();
            assert!(transition_uses_model_catalog(&args), "{case}");
            let request = json!({"type":"get_available_models","id":"list"});
            let (sender, receiver) = mpsc::channel();
            sender
                .send(Ok(AvailableModels {
                    rows: vec![json!({"id":"fixture-model"})],
                    ..Default::default()
                }))
                .unwrap();
            let mut queries = vec![PendingModelListing {
                request: request.clone(),
                configuration: Some(ModelListingConfiguration::capture(&args)),
                receiver,
                completed: None,
            }];
            let mut replies = Vec::new();
            poll_model_listings(
                &mut queries,
                &mut args,
                || 0,
                Some(0),
                &shutdown_state,
                &deferred,
                |request, result| {
                    replies.push(response_value(request, result));
                    Ok(())
                },
            )
            .unwrap();
            assert!(queries.is_empty(), "{case}");
            assert_eq!(
                replies,
                [response_value(
                    &request,
                    Ok(Some(json!({"models":[{"id":"fixture-model"}]}))),
                )],
                "{case}",
            );
        }
    }

    #[test]
    fn completed_rpc_model_listing_updates_catalog_before_scoped_cycle() {
        use crate::model_selection::Catalog;

        for shutdown_queued in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut args = Cli::try_parse_from(["pi", "--offline", "--no-extensions"]).unwrap();
            args.workspace = root.path().into();
            args.session = root.path().join("current.jsonl");
            args.provider = Provider::Ollama;
            args.model = "alpha".into();
            args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
                "providers": {"ollama": {"baseUrl": "https://ollama.example.invalid/v1"}}
            }))
            .unwrap();
            args.endpoint = args.model_profiles.endpoint(&Provider::Ollama).into();
            let initial = ["alpha", "removed", "next"].map(str::to_owned).to_vec();
            let mut catalog = Catalog::static_models(&args, Provider::Ollama, initial.clone());
            catalog.advertised_models = Some(initial);
            args.resolve_model_scope(
                ["ollama/alpha", "ollama/removed", "ollama/next"]
                    .map(str::to_owned)
                    .to_vec(),
                std::slice::from_ref(&catalog),
            );
            let old = restorable_catalog(&args, &catalog, next_model_generation(&args)).unwrap();
            args.remember_advertised_models(old);
            // Establish which model the old catalog would choose.
            assert_eq!(
                CycleCandidates::for_scope(&args)
                    .next(&args, false)
                    .unwrap()
                    .model,
                "removed"
            );

            let cycle = json!({"type":"cycle_model","id":"cycle"});
            let mut deferred = VecDeque::new();
            let startup_drain = shutdown_queued.then_some(StartupDrain {
                boundary: 4,
                failed: false,
            });
            let mut shutdown_state = ShutdownState::None;
            if let Some(drain) = &startup_drain {
                for request in [
                    cycle.clone(),
                    json!({"type":"switch_session","id":"switch","sessionPath":"target.jsonl"}),
                    json!({"type":"shutdown","id":"stop"}),
                ] {
                    assert!(
                        drain
                            .route(
                                request,
                                &mut deferred,
                                &mut shutdown_state,
                                false,
                                |request, _| panic!("unexpected response to {request}"),
                            )
                            .unwrap()
                            .is_none()
                    );
                }
                assert_eq!(
                    shutdown_state,
                    ShutdownState::QueuedAtStartup {
                        listing_replied_early: false,
                    }
                );
            }

            catalog.advertised_models = Some(["alpha", "next"].map(str::to_owned).to_vec());
            let (sender, receiver) = mpsc::channel();
            sender
                .send(Ok(AvailableModels {
                    rows: vec![json!({"id":"alpha"}), json!({"id":"next"})],
                    restore_catalogs: vec![
                        restorable_catalog(&args, &catalog, next_model_generation(&args)).unwrap(),
                    ],
                    ..Default::default()
                }))
                .unwrap();
            let mut queries = vec![PendingModelListing {
                request: json!({"type":"get_available_models","id":"list"}),
                configuration: Some(ModelListingConfiguration::capture(&args)),
                receiver,
                completed: None,
            }];

            // On a ready worker, cycle is accepted but unread. In the startup
            // case it is already buffered ahead of the switch and shutdown.
            let (accepted, received) = if shutdown_queued { (5, 4) } else { (2, 1) };
            let accepted = AtomicUsize::new(accepted);
            let mut replies = Vec::new();
            poll_model_listings(
                &mut queries,
                &mut args,
                || model_listing_startup_boundary(&accepted, None, startup_drain.as_ref()),
                Some(received),
                &shutdown_state,
                &deferred,
                |request, result| {
                    replies.push(response_value(request, result));
                    Ok(())
                },
            )
            .unwrap();
            let cycle = if shutdown_queued {
                assert!(replies.is_empty());
                deferred.pop_front().unwrap()
            } else {
                assert_eq!(replies.len(), 1);
                assert_eq!(replies[0]["data"]["models"][1]["id"], "next");
                cycle
            };
            let cycled = command(&cycle, &mut args, &mut None).unwrap().unwrap();
            assert_eq!(cycled["model"]["id"], "next");
            assert_eq!(
                Session::snapshot(&args.session)
                    .unwrap()
                    .model_selection()
                    .unwrap()
                    .0,
                "next"
            );
            if shutdown_queued {
                assert!(shutdown_state.startup_switch_precedes_shutdown(&deferred));
                assert!(queries[0].completed.is_some());
            }
        }
    }

    #[test]
    fn pending_rpc_model_listing_retries_with_current_proxy_settings() {
        const PROVIDER: &str = "qwen-token-plan-individual";
        let directory = tempfile::tempdir().unwrap();
        let settings_path = directory.path().join("settings.json");
        let settings = |proxy| {
            std::fs::write(&settings_path, json!({"httpProxy": proxy}).to_string()).unwrap();
            crate::config::Settings::load_from_paths(directory.path(), false, &settings_path)
                .unwrap()
        };

        for (restore_original_proxy, hold_reply) in [(false, false), (true, false), (false, true)] {
            let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
            args.workspace = directory.path().to_owned();
            args.settings = settings("http://127.0.0.1:1");
            args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
                "providers": {(PROVIDER): {"baseUrl": "http://127.0.0.1:2/v1"}}
            }))
            .unwrap();
            let provider = args.model_profiles.provider(PROVIDER).unwrap();
            let listing = |args: &Cli, model: &str| {
                let mut catalog = crate::model_selection::Catalog::static_models(
                    args,
                    provider.clone(),
                    vec![model.into()],
                );
                catalog.advertised_models = Some(catalog.models.clone());
                AvailableModels {
                    rows: vec![model_value_without_cache(args, &provider, model)],
                    restore_catalogs: vec![
                        restorable_catalog(args, &catalog, next_model_generation(args)).unwrap(),
                    ],
                    ..Default::default()
                }
            };

            let request = json!({"id": "list", "type": "get_available_models"});
            let accepted = AtomicUsize::new(1);
            let start = PendingStart::Current;
            let startup_boundary = || model_listing_startup_boundary(&accepted, Some(&start), None);
            let (old_sender, old_receiver) = mpsc::channel();
            let mut pending = PendingModelListing {
                request,
                configuration: Some(ModelListingConfiguration::capture(&args)),
                receiver: old_receiver,
                completed: None,
            };
            let old = listing(&args, "relay-before");
            let old = if restore_original_proxy {
                Some(old)
            } else {
                assert!(old_sender.send(Ok(old)).is_ok());
                let initial = ModelListingConfiguration::capture(&args);
                assert!(
                    pending
                        .poll(
                            &mut args,
                            &initial,
                            startup_boundary,
                            Some(0),
                            false,
                            |_| { panic!("completed lookup is waiting for input") }
                        )
                        .is_none()
                );
                None
            };

            args.settings = settings("http://127.0.0.1:3");
            if let Some(old) = old {
                let current = ModelListingConfiguration::capture(&args);
                assert!(
                    pending
                        .poll(
                            &mut args,
                            &current,
                            startup_boundary,
                            Some(0),
                            false,
                            |_| { panic!("lookup still in flight") }
                        )
                        .is_none()
                );
                args.settings = settings("http://127.0.0.1:1");
                assert!(old_sender.send(Ok(old)).is_ok());
            }
            let current = ModelListingConfiguration::capture(&args);

            let (new_sender, new_receiver) = mpsc::channel();
            assert!(
                pending
                    .poll(
                        &mut args,
                        &current,
                        startup_boundary,
                        Some(1),
                        hold_reply,
                        |args| {
                            assert!(ModelListingConfiguration::capture(args) == current);
                            assert!(new_sender.send(Ok(listing(args, "relay-after"))).is_ok());
                            new_receiver
                        }
                    )
                    .is_none()
            );
            assert!(
                pending
                    .poll(
                        &mut args,
                        &current,
                        startup_boundary,
                        Some(0),
                        false,
                        |_| { panic!("current lookup already started") }
                    )
                    .is_none()
            );
            assert!(args.advertised_models(&provider).is_none());

            // A later command cannot extend the replacement lookup's boundary.
            accepted.store(2, Ordering::Release);
            let (boundary, models) = pending
                .poll(
                    &mut args,
                    &current,
                    startup_boundary,
                    Some(1),
                    false,
                    |_| panic!("current lookup already started"),
                )
                .unwrap();
            assert_eq!(boundary, 1);
            let response = response_value(&pending.request, models.map(Some));
            assert_eq!(response["id"], "list");
            assert_eq!(response["command"], "get_available_models");
            assert_eq!(response["success"], true);
            let rows = response["data"]["models"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["id"], "relay-after");
            assert_eq!(args.advertised_models(&provider).unwrap(), ["relay-after"]);
        }
    }

    #[test]
    fn qwen_resume_restores_a_previously_advertised_spelling_of_a_bundled_model() {
        const PROVIDER: &str = "qwen-token-plan-individual";
        const SAVED: &str = "QWEN3.6-FLASH";
        const BUNDLED: &str = "qwen3.6-flash";
        const VARIANT: &str = "Qwen3.6-Flash";
        const DEFAULT: &str = "qwen4-max";
        const ALTERNATE: &str = "https://other-relay.example/v1";

        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .select_provider_model(Some(PROVIDER), SAVED, Some("high"))
            .unwrap();
        session
            .append_user_with_images("history".into(), vec![], None)
            .unwrap();

        let directory = tempfile::tempdir().unwrap();
        let builtin = crate::model_profiles::Profiles::parse(&json!({})).unwrap();
        let bundled = builtin
            .model(&builtin.provider(PROVIDER).unwrap(), BUNDLED)
            .unwrap();
        for (advertised, local, expected, alias) in [
            (vec![BUNDLED, DEFAULT], json!([]), BUNDLED, true),
            (vec![VARIANT, DEFAULT], json!([]), VARIANT, true),
            (vec![BUNDLED, VARIANT, DEFAULT], json!([]), DEFAULT, false),
            (vec![BUNDLED, SAVED, DEFAULT], json!([]), SAVED, false),
            (
                vec![BUNDLED, DEFAULT],
                json!([{"id":BUNDLED,"baseUrl":ALTERNATE}]),
                DEFAULT,
                false,
            ),
            (
                vec![BUNDLED, DEFAULT],
                json!([{"id":SAVED,"baseUrl":ALTERNATE,"maxTokens":4096}]),
                SAVED,
                false,
            ),
        ] {
            let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
            args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
                "providers": {(PROVIDER): {
                    "baseUrl":"https://relay.example/v1",
                    "apiKey":"fixture",
                    "models":local,
                    "modelOverrides":{
                        (SAVED):{"maxTokens":8192},
                        (BUNDLED):{"contextWindow":120000}
                    }
                }}
            }))
            .unwrap();
            let provider = args.model_profiles.provider(PROVIDER).unwrap();
            args.provider = provider.clone();
            args.endpoint = args.model_profiles.endpoint(&provider).into();
            args.model = DEFAULT.into();
            args.remember_initial_selection();
            args.remember_advertised_models(CompleteCatalog {
                provider,
                endpoint: args.endpoint.clone(),
                ollama_scope: None,
                qwen_configuration: Some(args.qwen_catalog_configuration()),
                models: Some(advertised.iter().map(|id| (*id).to_owned()).collect()),
                generation: 0,
            });

            args.restore_session_model(&session).unwrap();
            assert_eq!(args.model, expected, "advertised: {advertised:?}");
            assert_eq!(args.thinking.as_deref(), Some("high"));
            assert_eq!(args.recorded_model(), if alias { SAVED } else { expected });
            if alias {
                let metadata = args.selected_model_metadata().unwrap();
                assert_eq!(metadata.max_tokens, Some(8192));
                if expected == BUNDLED {
                    assert_eq!(metadata.context_window, Some(120_000));
                    args.session = directory.path().join("explicit.jsonl");
                    let selection = command(
                        &json!({"type":"set_model","provider":PROVIDER,"modelId":BUNDLED}),
                        &mut args,
                        &mut None,
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!(selection["maxTokens"], json!(bundled.max_tokens));
                    assert_eq!(args.recorded_model(), BUNDLED);
                } else {
                    assert_eq!(metadata.context_window, bundled.context_window);
                }
            }
        }
    }

    #[test]
    fn qwen_history_restore_refreshes_the_catalog_after_a_same_directory_proxy_change() {
        use std::io::BufReader;
        use std::net::TcpListener;

        const FIXTURE: &str = "PI_RS_TEST_QWEN_RELAY_PROXY_REFRESH";
        if std::env::var_os(FIXTURE).is_none() {
            let agent_dir = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "rpc::tests::qwen_history_restore_refreshes_the_catalog_after_a_same_directory_proxy_change",
                    "--nocapture",
                ])
                .env(FIXTURE, "1")
                .env("PI_RS_HOME", agent_dir.path())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("no_proxy")
                .env_remove("NO_PROXY")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{stderr}"
            );
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let provider_id = "qwen-token-plan-individual";
        let saved = "qwen4-max-preview";
        let old_id = "QWEN4-MAX-PREVIEW";
        let current = "relay-current";
        let base = "http://127.0.0.1:1/v1";
        let settings_path = super::super::config::agent_dir().join("settings.json");
        let write_settings = |proxy: &str| {
            std::fs::write(
                &settings_path,
                json!({"defaultProvider":provider_id, "defaultModel":current, "httpProxy":proxy})
                    .to_string(),
            )
            .unwrap();
        };
        write_settings("http://127.0.0.1:2");

        let mut args = Cli::parse_from(["pi", "--no-trust", "--no-extensions"]);
        args.workspace = workspace.clone();
        args.session = workspace.join("launch.jsonl");
        args.settings =
            super::super::config::Settings::load_from_paths(&workspace, false, &settings_path)
                .unwrap();
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers":{(provider_id):{
                "baseUrl":base, "apiKey":"fixture-key", "models":[{"id":current}]
            }}
        }))
        .unwrap();
        let provider = args.model_profiles.provider(provider_id).unwrap();
        args.provider = provider.clone();
        args.endpoint = args.model_profiles.endpoint(&provider).into();
        args.model = current.into();
        args.remember_initial_selection();

        let mut old_catalog = super::super::model_selection::Catalog::static_models(
            &args,
            provider.clone(),
            vec![old_id.into()],
        );
        old_catalog.advertised_models = Some(vec![old_id.into()]);
        let old = args
            .complete_catalog(&old_catalog, next_model_generation(&args))
            .unwrap();
        args.remember_advertised_models(old.clone());
        args.discovered_models
            .push((provider_id.into(), old_id.into()));
        assert_eq!(args.advertised_models(&provider).unwrap(), [old_id]);

        let history = workspace.join("history.jsonl");
        let mut session = Session::open(&history).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session
            .select_provider_model(Some(provider_id), saved, Some("low"))
            .unwrap();
        session
            .append_user_with_images("history".into(), vec![], None)
            .unwrap();
        drop(session);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        write_settings(&format!("http://{}", listener.local_addr().unwrap()));
        listener.set_nonblocking(true).unwrap();
        let server = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "missing catalog request"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("accept failed: {error}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.starts_with("CONNECT 127.0.0.1:1 ") {
                read_fixture_headers(&mut reader);
                reader
                    .get_mut()
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .unwrap();
                line.clear();
                reader.read_line(&mut line).unwrap();
            }
            assert!(
                line.starts_with("GET /v1/models ")
                    || line.starts_with("GET http://127.0.0.1:1/v1/models "),
                "{line}"
            );
            read_fixture_headers(&mut reader);
            let body = json!({"data":[{"id":current}]}).to_string();
            write!(
                reader.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            )
            .unwrap();
        });

        let switched = command(
            &json!({"type":"switch_session","sessionPath":history}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(switched["cancelled"], false);
        assert_eq!(args.model, current);
        assert_eq!(args.advertised_models(&provider).unwrap(), [current]);
        assert!(!args.discovered_models.iter().any(|(_, id)| id == old_id));
        server.join().unwrap();

        // An earlier lookup completing late cannot republish the old list.
        let old = CompleteCatalog {
            generation: next_model_generation(&args),
            ..old
        };
        args.remember_advertised_models(old);
        assert_eq!(args.advertised_models(&provider).unwrap(), [current]);

        fn read_fixture_headers(reader: &mut impl BufRead) {
            let mut line = String::new();
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    return;
                }
            }
        }
    }

    #[test]
    fn qwen_new_session_refreshes_the_same_relay_after_reloading_its_api_key() {
        use std::net::TcpListener;

        const FIXTURE: &str = "PI_RS_TEST_QWEN_RELAY_CONFIG_RELOAD";
        if std::env::var_os(FIXTURE).is_none() {
            let agent_dir = tempfile::tempdir().unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.env_clear();
            for name in ["SystemRoot", "TEMP", "TMP", "TMPDIR"] {
                if let Some(value) = std::env::var_os(name) {
                    child.env(name, value);
                }
            }
            let output = child
                .args([
                    "--exact",
                    "rpc::tests::qwen_new_session_refreshes_the_same_relay_after_reloading_its_api_key",
                ])
                .env(FIXTURE, "1")
                .env("PI_RS_HOME", agent_dir.path())
                .current_dir(agent_dir.path())
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{stderr}"
            );
            return;
        }

        const PROVIDER: &str = "qwen-token-plan-individual";
        const SAVED: &str = "qwen4-max-preview";
        const OLD_ID: &str = "QWEN4-MAX-PREVIEW";
        const NEW_ID: &str = "Qwen4-Max-Preview";
        const OLD_KEY: &str = "invalid-fixture-key-before";
        const NEW_KEY: &str = "invalid-fixture-key-after";
        let home = super::super::config::agent_dir().canonicalize().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let write_models = |key| {
            std::fs::write(
                home.join("models.json"),
                json!({"providers":{(PROVIDER):{"baseUrl":base, "apiKey":key}}}).to_string(),
            )
            .unwrap();
        };
        let settings_path = home.join("settings.json");
        std::fs::write(
            &settings_path,
            json!({
                "defaultProvider":PROVIDER,
                "defaultModel":SAVED,
                "enabledModels":[format!("{PROVIDER}/{SAVED}")],
            })
            .to_string(),
        )
        .unwrap();
        write_models(OLD_KEY);

        let mut args = Cli::parse_from(["pi", "--offline", "--no-trust", "--no-extensions"]);
        args.workspace = home.clone();
        args.session = home.join("launch.jsonl");
        args.session_dir = Some(home.join("sessions"));
        args.settings =
            super::super::config::Settings::load_from_paths(&home, false, &settings_path).unwrap();
        args.model_profiles =
            super::super::model_profiles::Profiles::load_for_cli(&args.model_keys).unwrap();
        let provider = args.model_profiles.provider(PROVIDER).unwrap();
        args.provider = provider.clone();
        args.endpoint = args.model_profiles.endpoint(&provider).into();
        args.model = SAVED.into();
        args.remember_initial_selection();

        let mut catalog = super::super::model_selection::Catalog::static_models(
            &args,
            provider.clone(),
            vec![OLD_ID.into()],
        );
        catalog.advertised_models = Some(vec![OLD_ID.into()]);
        let cached = args
            .complete_catalog(&catalog, next_model_generation(&args))
            .unwrap();
        args.remember_advertised_models(cached.clone());
        args.refresh_workspace_selection().unwrap();
        assert_eq!(args.model, OLD_ID);
        assert_eq!(args.recorded_model(), SAVED);

        write_models(NEW_KEY);
        args.reload_model_profiles().unwrap();
        assert_eq!(
            args.endpoint_for(&provider),
            format!("{base}/chat/completions")
        );
        assert!(args.advertised_models(&provider).is_none());
        assert_eq!(args.model, SAVED);
        assert!(args.model_scope.iter().all(|choice| choice.model != OLD_ID));

        // An old lookup finishing after reload must not publish its catalog.
        let late = CompleteCatalog {
            generation: next_model_generation(&args),
            ..cached
        };
        args.remember_advertised_models(late.clone());
        assert!(args.advertised_models(&provider).is_none());

        listener.set_nonblocking(true).unwrap();
        let server = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "missing refreshed catalog request"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("accept failed: {error}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = std::io::BufReader::new(&mut socket);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert!(line.starts_with("GET /v1/models "));
            let mut new_key_used = false;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("authorization")
                {
                    new_key_used = value.trim().strip_prefix("Bearer ") == Some(NEW_KEY);
                }
            }
            assert!(
                new_key_used,
                "catalog lookup must use the reloaded credential"
            );
            let body = json!({"data":[{"id":NEW_ID}]}).to_string();
            write!(
                reader.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            )
            .unwrap();
        });

        let response = command(&json!({"type":"new_session"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(response["cancelled"], false);
        assert_eq!(args.model, NEW_ID);
        assert_eq!(args.recorded_model(), SAVED);
        // The configured scope retains its identity. Cycling resolves the
        // spelling against the refreshed relay catalog, just like a request.
        assert_eq!(args.model_scope.len(), 1);
        assert_eq!(args.model_scope[0].model, SAVED);
        let cycle = available_models(&args, false).unwrap();
        assert_eq!(cycle.choices.len(), 1);
        assert_eq!(cycle.choices[0].provider, provider);
        assert_eq!(cycle.choices[0].model, NEW_ID);
        assert_eq!(args.advertised_models(&provider).unwrap(), [NEW_ID]);
        server.join().unwrap();
        args.remember_advertised_models(CompleteCatalog {
            generation: next_model_generation(&args),
            ..late
        });
        assert_eq!(args.advertised_models(&provider).unwrap(), [NEW_ID]);
    }

    #[test]
    fn qwen_explicit_model_refreshes_after_a_proxy_change_outside_its_scope() {
        use super::super::model_selection;
        use std::io::BufReader;
        use std::net::TcpListener;

        const FIXTURE: &str = "PI_RS_TEST_EXPLICIT_QWEN_RELAY_PROXY_REFRESH";
        let Ok(case) = std::env::var(FIXTURE) else {
            for case in ["bundled", "retired"] {
                let home = tempfile::tempdir().unwrap();
                let mut child = std::process::Command::new(std::env::current_exe().unwrap());
                child.env_clear();
                for name in ["SystemRoot", "TEMP", "TMP", "TMPDIR"] {
                    if let Some(value) = std::env::var_os(name) {
                        child.env(name, value);
                    }
                }
                let output = child
                    .args([
                        "--exact",
                        "rpc::tests::qwen_explicit_model_refreshes_after_a_proxy_change_outside_its_scope",
                    ])
                    .env(FIXTURE, case)
                    .env("PI_RS_HOME", home.path())
                    .current_dir(home.path())
                    .output()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    output.status.success() && stdout.contains("1 passed"),
                    "{case}: {stdout}\n{stderr}"
                );
            }
            return;
        };

        const PROVIDER: &str = "qwen-token-plan-individual";
        let retired = case == "retired";
        let (original, old, refreshed, refreshed_ids) = if retired {
            (
                "qwen4-max-preview",
                "QWEN4-MAX-PREVIEW",
                "qwen4-max-preview",
                vec!["qwen4-max-preview", "Qwen4-Max-Preview"],
            )
        } else {
            (
                "qwen3.6-flash",
                "QWEN3.6-FLASH",
                "Qwen3.6-Flash",
                vec!["Qwen3.6-Flash"],
            )
        };
        const BASE: &str = "http://127.0.0.1:1/v1";
        const KEY: &str = "invalid-fixture-key";
        let home = super::super::config::agent_dir().canonicalize().unwrap();
        let settings = home.join("settings.json");
        let start_proxy = |listener: TcpListener, ids: Vec<&'static str>| {
            listener.set_nonblocking(true).unwrap();
            std::fs::write(
                &settings,
                json!({"httpProxy":format!("http://{}", listener.local_addr().unwrap())})
                    .to_string(),
            )
            .unwrap();
            // A workspace refresh can probe /api/ps through this proxy after
            // loading the catalog. Drain both requests before the listener is reused.
            let (stop, stopped) = std::sync::mpsc::channel::<()>();
            let worker = std::thread::spawn(move || {
                let mut saw_catalog = false;
                loop {
                    let socket = match listener.accept() {
                        Ok((socket, _)) => socket,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            match stopped.recv_timeout(Duration::from_millis(5)) {
                                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                                _ => break,
                            }
                        }
                        Err(error) => panic!("accept failed: {error}"),
                    };
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let mut reader = BufReader::new(socket);
                    let read_line = |reader: &mut BufReader<_>| {
                        let mut line = String::new();
                        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                        line
                    };
                    let mut request = read_line(&mut reader);
                    if request.starts_with("CONNECT 127.0.0.1:1 ") {
                        while read_line(&mut reader) != "\r\n" {}
                        reader
                            .get_mut()
                            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                            .unwrap();
                        request = read_line(&mut reader);
                    }
                    let catalog = request.starts_with("GET /v1/models ")
                        || request.starts_with(&format!("GET {BASE}/models "));
                    assert!(
                        catalog
                            || request.starts_with("GET /api/ps ")
                            || request.starts_with("GET http://127.0.0.1:1/api/ps "),
                        "{request}"
                    );
                    let mut authorized = false;
                    loop {
                        let line = read_line(&mut reader);
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':')
                            && name.eq_ignore_ascii_case("authorization")
                        {
                            authorized = value.trim().strip_prefix("Bearer ") == Some(KEY);
                        }
                    }
                    if !catalog {
                        reader
                            .get_mut()
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .unwrap();
                        continue;
                    }
                    assert!(authorized, "expected the Qwen relay credential");
                    saw_catalog = true;
                    let models: Vec<_> = ids.iter().map(|id| json!({"id":id})).collect();
                    let body = json!({"data":models}).to_string();
                    write!(
                        reader.get_mut(),
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .unwrap();
                }
                assert!(saw_catalog, "missing catalog request for {ids:?}");
            });
            move || {
                drop(stop);
                worker.join().unwrap();
            }
        };

        let startup_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let refreshed_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let startup_proxy = start_proxy(startup_listener, vec![old]);
        let mut args = Cli::parse_from([
            "pi",
            "--offline",
            "--no-trust",
            "--no-extensions",
            "--provider",
            PROVIDER,
            "--model",
            original,
            "--models",
            "ollama/fixture",
            "--max-output-tokens",
            "20000",
        ]);
        args.workspace = home.clone();
        args.session = home.join("launch.jsonl");
        args.settings =
            super::super::config::Settings::load_from_paths(&home, false, &settings).unwrap();
        let overrides = if retired {
            json!({(original):{"maxTokens":8192}})
        } else {
            json!({})
        };
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {
                (PROVIDER): {"baseUrl":BASE, "apiKey":KEY, "modelOverrides":overrides},
                "ollama": {"baseUrl":"https://ollama.invalid", "models":[{"id":"fixture"}]}
            }
        }))
        .unwrap();
        let provider = args.model_profiles.provider(PROVIDER).unwrap();
        args.provider = provider.clone();
        args.endpoint = args.model_profiles.endpoint(&provider).to_owned();
        args.initial_connection = Some((provider.clone(), args.endpoint.clone()));
        args.connection_explicit = true;
        args.model_explicit = true;

        // Use the startup catalog lookup and resolve the command-line reference.
        let lookup = args.clone();
        let catalog = model_selection::discover_models(move || async move {
            model_selection::catalog(&lookup, lookup.provider.clone(), true).await
        })
        .unwrap();
        startup_proxy();
        let catalog = args.complete_catalog(&catalog, 0).unwrap();
        args.remember_advertised_models(catalog);
        let resolved = args
            .explicit_qwen_relay_choice(original, args.advertised_models(&provider).unwrap())
            .unwrap();
        args.model = resolved.choice.model;
        args.model_is_literal = true;
        args.model_profiles.relay_model_override = resolved.relay_override;
        let catalogs = model_selection::cached_catalogs(&args);
        args.resolve_model_scope(vec![args.models.clone().unwrap()], &catalogs);
        args.bind_initial_model_endpoint();
        args.remember_initial_selection();
        if let Some(model) = resolved.retired_lookup {
            args.cli_qwen_relay_model =
                Some(super::super::CliQwenRelayModel::RetiredSpelling(model));
        }
        assert_eq!(args.model, old);
        assert_eq!(args.recorded_model(), if retired { old } else { original });
        if retired {
            assert_eq!(args.effective_max_output_tokens(), 20_000);
        }

        // First change the proxy. Then change the workspace without changing the proxy.
        let other = home.join("another");
        std::fs::create_dir(&other).unwrap();
        for (workspace, id, ids) in [(&home, refreshed, refreshed_ids), (&other, old, vec![old])] {
            let empty_session = workspace.join("empty.jsonl");
            let mut session = Session::open(&empty_session).unwrap();
            session.set_working_directory(workspace).unwrap();
            drop(session);
            let refreshed_proxy = start_proxy(refreshed_listener.try_clone().unwrap(), ids.clone());
            let response = command(
                &json!({"type":"switch_session","sessionPath":empty_session}),
                &mut args,
                &mut None,
            )
            .unwrap()
            .unwrap();
            assert_eq!(response["cancelled"], false);
            assert_eq!(args.workspace, *workspace);
            assert_eq!(args.provider, provider);
            assert_eq!(args.model, id);
            assert_eq!(args.recorded_model(), if retired { id } else { original });
            let mut expected_ids = ids;
            expected_ids.sort_unstable();
            assert_eq!(args.advertised_models(&provider).unwrap(), expected_ids.as_slice());
            if retired {
                let expected_limit = if id == original { 8192 } else { 20_000 };
                assert_eq!(args.effective_max_output_tokens(), expected_limit);
            }
            assert_eq!(
                args.model_endpoint_for(&provider, Some(&args.model)),
                format!("{BASE}/chat/completions")
            );
            assert_eq!(args.model_scope.len(), 1);
            assert_eq!(args.model_scope[0].provider, Provider::Ollama);
            assert_eq!(args.model_scope[0].model, "fixture");
            refreshed_proxy();
        }
    }

    #[test]
    fn qwen_explicit_scoped_model_refreshes_only_a_unique_alias_on_its_route() {
        const PROVIDER: &str = "qwen-token-plan-individual";
        const ORIGINAL: &str = "qwen3.6-flash";
        const OLD: &str = "QWEN3.6-FLASH";
        const NEW: &str = "Qwen3.6-Flash";
        const OTHER: &str = "QWEN3.6-Flash";

        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let profiles = |key, models: Value, overrides: Value| {
            crate::model_profiles::Profiles::parse(&json!({
                "providers": {(PROVIDER): {
                    "baseUrl": "https://relay.example/v1",
                    "apiKey": key,
                    "models": models,
                    "modelOverrides": overrides
                }}
            }))
            .unwrap()
        };
        let remember = |args: &mut Cli, ids: &[&str]| {
            args.remember_advertised_models(CompleteCatalog {
                provider: args.provider.clone(),
                endpoint: args.endpoint.clone(),
                ollama_scope: None,
                qwen_configuration: Some(args.qwen_catalog_configuration()),
                models: Some(ids.iter().map(|id| (*id).to_owned()).collect()),
                generation: next_model_generation(args),
            });
        };

        for (launch, initial_overrides, ids, models, overrides, expected) in [
            (OLD, json!({}), vec![NEW], json!([]), json!({}), NEW),
            (ORIGINAL, json!({}), vec![NEW], json!([]), json!({}), NEW),
            (
                OLD,
                json!({}),
                vec![NEW, ORIGINAL],
                json!([]),
                json!({}),
                ORIGINAL,
            ),
            (
                OLD,
                json!({}),
                vec![NEW, OTHER],
                json!([]),
                json!({}),
                ORIGINAL,
            ),
            (
                OLD,
                json!({}),
                vec![NEW],
                json!([{"id": NEW, "baseUrl": "https://other.example/v1"}]),
                json!({}),
                ORIGINAL,
            ),
            (
                OLD,
                json!({}),
                vec![NEW],
                json!([]),
                json!({(NEW): {"headers": {"Authorization": "Bearer other-account"}}}),
                ORIGINAL,
            ),
            (
                ORIGINAL,
                json!({(ORIGINAL): {"headers": {"Authorization": "Bearer dedicated-account"}}}),
                vec![NEW],
                json!([]),
                json!({}),
                ORIGINAL,
            ),
        ] {
            let mut args = Cli::try_parse_from([
                "pi",
                "--offline",
                "--provider",
                PROVIDER,
                "--model",
                ORIGINAL,
                "--models",
                ORIGINAL,
            ])
            .unwrap();
            args.workspace = workspace.clone();
            args.session_dir = Some(workspace.join("sessions"));
            args.model_profiles = profiles("old-key", json!([]), initial_overrides);
            args.provider = args.model_profiles.provider(PROVIDER).unwrap();
            args.endpoint = args.model_profiles.endpoint(&args.provider).into();
            args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
            args.connection_explicit = true;
            args.model_explicit = true;
            args.model_is_literal = true;
            remember(&mut args, &[launch]);
            let resolved = args
                .explicit_qwen_relay_choice(
                    ORIGINAL,
                    args.advertised_models(&args.provider).unwrap(),
                )
                .unwrap();
            args.model = resolved.choice.model;
            args.model_profiles.relay_model_override = resolved.relay_override;
            args.bind_initial_model_endpoint();
            args.remember_initial_selection();
            assert_eq!(args.model, launch);
            assert_eq!(args.recorded_model(), ORIGINAL);

            args.apply_model_profiles(profiles("new-key", models, overrides))
                .unwrap();
            assert!(args.advertised_models(&args.provider).is_none());
            assert_eq!(args.model, ORIGINAL);
            remember(&mut args, &ids);

            let response = command(&json!({"type":"new_session"}), &mut args, &mut None)
                .unwrap()
                .unwrap();
            assert_eq!(response["cancelled"], false);
            assert_eq!(args.model, expected, "advertised: {ids:?}");
            assert_eq!(args.recorded_model(), ORIGINAL);
            assert_eq!(
                args.model_endpoint_for(&args.provider, Some(&args.model)),
                "https://relay.example/v1/chat/completions"
            );
            assert_eq!(
                model_value(&args, &args.provider, &args.model)["maxTokens"],
                65_536
            );
            assert_eq!(
                Session::snapshot(&args.session)
                    .unwrap()
                    .model_selection()
                    .unwrap()
                    .0,
                ORIGINAL
            );
        }
    }

    #[test]
    fn workspace_switch_reuses_ollama_scope_only_for_transient_failure_on_same_route() {
        use std::io::BufReader;
        use std::net::TcpListener;

        const FIXTURE: &str = "PI_RS_TEST_WORKSPACE_OLLAMA_PROXY";
        if std::env::var_os(FIXTURE).is_none() {
            let agent_dir = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "rpc::tests::workspace_switch_reuses_ollama_scope_only_for_transient_failure_on_same_route",
                    "--nocapture",
                ])
                .env(FIXTURE, "1")
                .env("PI_RS_HOME", agent_dir.path())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("no_proxy")
                .env_remove("NO_PROXY")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{stderr}"
            );
            return;
        }

        #[derive(Clone, Copy, Debug)]
        enum Reply {
            ConnectionRefused,
            CloseBeforeHeaders,
            CloseDuringBody,
            Http(&'static str),
        }
        use Reply::{CloseBeforeHeaders, CloseDuringBody, ConnectionRefused, Http};

        let alpha = "relay-fixture-alpha";
        let beta = "relay-fixture-beta";
        let gamma = "relay-fixture-gamma";
        for (
            (reply, same_endpoint, same_profile, same_proxy, keep_scope),
            had_catalog,
            dynamic_header,
        ) in [
            (ConnectionRefused, true, true, true, true),
            (CloseBeforeHeaders, true, true, true, true),
            (CloseDuringBody, true, true, true, true),
            (Http("503 Service Unavailable"), true, true, true, true),
            (Http("503 Service Unavailable"), false, true, true, false),
            (Http("503 Service Unavailable"), true, false, true, false),
            (Http("503 Service Unavailable"), true, true, false, false),
            (Http("200 OK"), true, true, false, true),
            (Http("401 Unauthorized"), true, true, true, false),
            (Http("200 OK"), true, true, true, false),
        ]
        .into_iter()
        .map(|case| (case, true, false))
        .chain([
            ((Http("200 OK"), true, true, false, true), false, false),
            ((Http("200 OK"), true, true, false, true), false, true),
        ]) {
            let proxy_switch = !same_proxy && matches!(reply, Http("200 OK"));
            let next = if proxy_switch {
                "relay-fixture-new"
            } else {
                gamma
            };
            let root = tempfile::tempdir().unwrap();
            let target = root.path().join("target");
            std::fs::create_dir(&target).unwrap();
            let target_session = root.path().join("target.jsonl");
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let endpoint = format!("http://{address}/v1");
            let other_endpoint = format!("http://{address}/other/v1");
            let (listener_closed, wait_for_close) = std::sync::mpsc::channel();
            let (requests_finished, wait_for_requests) = std::sync::mpsc::channel::<()>();
            let server = std::thread::spawn(move || {
                let read_request = |socket: &std::net::TcpStream| {
                    let mut reader = BufReader::new(socket);
                    let mut request = String::new();
                    reader.read_line(&mut request).unwrap();
                    let mut header = String::new();
                    loop {
                        header.clear();
                        if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                            break;
                        }
                    }
                    request
                };
                let read_http_request = |socket: &mut std::net::TcpStream| {
                    socket
                        .set_read_timeout(Some(Duration::from_secs(3)))
                        .unwrap();
                    let mut line = read_request(socket);
                    let tunneled = line.starts_with("CONNECT ");
                    if !same_proxy && tunneled {
                        socket
                            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                            .unwrap();
                        line = read_request(socket);
                    }
                    (line, tunneled)
                };
                let serve_native_probe = |socket: &mut std::net::TcpStream, line: &str| {
                    if line.starts_with("GET /api/ps ")
                        || (proxy_switch && line.starts_with("GET /relay/api/ps "))
                    {
                        socket
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .unwrap();
                        true
                    } else {
                        false
                    }
                };
                let initial = json!({"data":[{"id":alpha},{"id":beta}]}).to_string();
                let updated = json!({"data":[{"id":alpha},{"id":gamma}]}).to_string();
                let switched = if proxy_switch {
                    json!({"data":[{"id":alpha},{"id":next}]}).to_string()
                } else {
                    r#"{"data":[]}"#.to_owned()
                };
                let path = if same_endpoint {
                    "/v1/models"
                } else {
                    "/other/v1/models"
                };
                let mut listed_relay = false;
                let before_switch = if had_catalog {
                    vec![
                        ("/v1/models", Http("200 OK"), initial.as_str(), false),
                        ("/v1/models", Http("200 OK"), updated.as_str(), false),
                    ]
                } else {
                    vec![("/v1/models", Http("503 Service Unavailable"), "{}", false)]
                };
                for (path, reply, body, expect_tunnel) in before_switch
                    .into_iter()
                    .chain(proxy_switch.then_some((
                        path,
                        Http("503 Service Unavailable"),
                        "{}",
                        true,
                    )))
                    .chain([(path, reply, switched.as_str(), proxy_switch)])
                {
                    if matches!(reply, ConnectionRefused) {
                        drop(listener);
                        listener_closed.send(()).unwrap();
                        return;
                    }
                    let mut socket = loop {
                        let (mut socket, _) = listener.accept().unwrap();
                        let (line, tunneled) = read_http_request(&mut socket);
                        if line.starts_with("GET /relay/v1/models ") {
                            assert!(
                                proxy_switch && !listed_relay,
                                "unexpected relay request: {line}"
                            );
                            listed_relay = true;
                            let body = r#"{"data":[{"id":"relay-advertised"}]}"#;
                            write!(
                                socket,
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .unwrap();
                            continue;
                        }
                        if serve_native_probe(&mut socket, &line) {
                            continue;
                        }
                        assert!(line.starts_with(&format!("GET {path} ")), "{line}");
                        if expect_tunnel {
                            assert!(tunneled, "session switch must use the new proxy");
                        }
                        break socket;
                    };
                    let (status, content_length) = match reply {
                        CloseBeforeHeaders => continue,
                        CloseDuringBody => ("200 OK", body.len() + 1),
                        Http(status) => (status, body.len()),
                        ConnectionRefused => unreachable!(),
                    };
                    write!(
                        socket,
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n{body}"
                    )
                    .unwrap();
                }
                if proxy_switch {
                    // Session restore and scoped cycling can still look up thinking
                    // capabilities after the final catalog response.
                    listener.set_nonblocking(true).unwrap();
                    loop {
                        // Check completion before accepting so queued requests are
                        // checked even if the client has already finished.
                        let finished = matches!(
                            wait_for_requests.try_recv(),
                            Err(std::sync::mpsc::TryRecvError::Disconnected)
                        );
                        match listener.accept() {
                            Ok((mut socket, _)) => {
                                socket.set_nonblocking(false).unwrap();
                                let (line, _) = read_http_request(&mut socket);
                                assert!(
                                    serve_native_probe(&mut socket, &line),
                                    "unexpected request after the final Ollama catalog: {line}"
                                );
                            }
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                                if finished {
                                    break;
                                }
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            Err(error) => panic!("could not accept fixture connection: {error}"),
                        }
                    }
                }
            });

            let mut args = Cli::try_parse_from([
                "pi",
                "--offline",
                "--no-trust",
                "--models",
                "ollama/relay-fixture-*",
            ])
            .unwrap();
            let profiles = |key| {
                let mut providers = json!({"ollama":{"baseUrl":endpoint, "apiKey":key}});
                if dynamic_header {
                    providers["ollama"]["headers"] =
                        json!({"X-Fixture-Auth": format!("${FIXTURE}")});
                }
                if !had_catalog {
                    providers["ollama"]["models"] = json!([{"id":alpha}]);
                }
                if proxy_switch {
                    providers["relay"] = json!({
                        "baseUrl": format!("http://{address}/relay/v1"),
                        "api": "openai-completions",
                        "apiKey": "relay-fixture-key",
                        "models": [{"id":"relay-scoped"}],
                    });
                }
                super::super::model_profiles::Profiles::parse(&json!({"providers":providers}))
                    .unwrap()
            };
            args.workspace = root.path().to_owned();
            args.session = root.path().join("current.jsonl");
            args.session_dir = Some(root.path().into());
            args.no_extensions = true;
            args.endpoint = format!("{endpoint}/chat/completions");
            args.model_profiles = profiles("first-fixture");
            assert_eq!(args.ollama_catalog_scope().is_none(), dynamic_header);
            args.model = alpha.into();
            args.connection_explicit = proxy_switch;
            args.provider_argument = proxy_switch.then(|| "ollama".into());
            args.remember_initial_selection();
            if had_catalog {
                args.selection_discovery_retry = SelectionDiscovery::Workspace;
            }
            args.refresh_workspace_selection().unwrap();
            let scope = |args: &Cli| {
                args.model_scope
                    .iter()
                    .map(|choice| choice.model.clone())
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                scope(&args),
                if had_catalog {
                    vec![alpha, beta]
                } else {
                    vec![alpha]
                }
            );
            let old = AvailableModels {
                restore_catalogs: args.complete_catalogs.clone(),
                ..Default::default()
            };
            let listing = command(
                &json!({"type":"get_available_models"}),
                &mut args,
                &mut None,
            )
            .unwrap()
            .unwrap();
            let listed: Vec<_> = listing["models"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row["provider"] == "ollama")
                .map(|row| row["id"].as_str().unwrap())
                .collect();
            assert_eq!(
                listed,
                if had_catalog {
                    vec![alpha, gamma]
                } else {
                    vec![alpha]
                }
            );
            if !had_catalog {
                assert!(args.advertised_models(&Provider::Ollama).is_none());
                assert_eq!(args.selection_discovery_retry, SelectionDiscovery::Idle);
                args.refresh_workspace_selection().unwrap();
                assert_eq!(scope(&args), [alpha]);
            }
            if same_endpoint
                && same_profile
                && same_proxy
                && matches!(reply, Http("503 Service Unavailable"))
            {
                assert_eq!(scope(&args), [alpha, beta]);
                assert_eq!(
                    command(&json!({"type":"cycle_model"}), &mut args, &mut None).unwrap(),
                    Some(Value::Null)
                );
                assert_eq!(args.model, alpha);
                command(&json!({"type":"new_session"}), &mut args, &mut None).unwrap();
                assert_eq!(scope(&args), [alpha, gamma]);
                let result = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
                    .unwrap()
                    .unwrap();
                assert_eq!(result["isScoped"], true);
                assert_eq!(result["model"]["id"], gamma);
            }
            if matches!(reply, ConnectionRefused) {
                wait_for_close.recv_timeout(Duration::from_secs(3)).unwrap();
            }
            if !same_endpoint {
                args.endpoint = format!("{other_endpoint}/chat/completions");
                args.endpoint_explicit = true;
                args.initial_connection = Some((Provider::Ollama, args.endpoint.clone()));
            }
            if !same_profile {
                args.apply_model_profiles(profiles("second-fixture"))
                    .unwrap();
            }
            if !same_proxy && !proxy_switch {
                let settings = target.join("settings.json");
                std::fs::write(
                    &settings,
                    json!({"httpProxy": format!("http://{address}")}).to_string(),
                )
                .unwrap();
                args.settings =
                    super::super::config::Settings::load_from_paths(&target, false, &settings)
                        .unwrap();
            }

            if proxy_switch {
                assert!(
                    listing["models"].as_array().unwrap().iter().any(|row| {
                        row["provider"] == "relay" && row["id"] == "relay-advertised"
                    })
                );
                args.models = Some("ollama/relay-fixture-*,relay/*".into());
                args.no_trust = false;
                args.trust = true;
                let project = args.workspace.join(".pi");
                std::fs::create_dir(&project).unwrap();
                std::fs::write(
                    project.join("settings.json"),
                    json!({"httpProxy": format!("http://{address}")}).to_string(),
                )
                .unwrap();
                let retry_session = root.path().join("retry.jsonl");
                for path in [&target_session, &retry_session] {
                    Session::open(path)
                        .unwrap()
                        .set_working_directory(root.path())
                        .unwrap();
                }
                command(
                    &json!({"type":"switch_session","sessionPath":target_session}),
                    &mut args,
                    &mut None,
                )
                .unwrap();
                assert_eq!(
                    scope(&args),
                    if had_catalog {
                        vec!["relay-scoped"]
                    } else {
                        vec![alpha, "relay-scoped"]
                    }
                );
                assert!(args.advertised_models(&Provider::Ollama).is_none());
                assert_eq!(args.selection_discovery_retry, SelectionDiscovery::Proxy);
                command(
                    &json!({"type":"switch_session","sessionPath":retry_session}),
                    &mut args,
                    &mut None,
                )
                .unwrap();
                assert_eq!(args.selection_discovery_retry, SelectionDiscovery::Idle);
            } else {
                args.workspace = target;
                args.session = target_session;
                args.refresh_workspace_selection().unwrap();
            }
            let expected_len = match (proxy_switch, keep_scope) {
                (true, _) => 3,
                (false, true) => 2,
                (false, false) => 0,
            };
            assert_eq!(
                args.model_scope.len(),
                expected_len,
                "{reply:?}, same endpoint: {same_endpoint}, same profile: {same_profile}, same proxy: {same_proxy}"
            );
            old.list_response(&mut args);
            let advertised = args.advertised_models(&Provider::Ollama);
            if keep_scope {
                if dynamic_header {
                    assert!(advertised.is_none());
                    assert_eq!(args.selection_discovery_retry, SelectionDiscovery::Idle);
                    assert!(
                        args.complete_catalogs
                            .iter()
                            .all(|catalog| catalog.provider != Provider::Ollama)
                    );
                } else {
                    assert_eq!(advertised.unwrap(), [alpha, next]);
                }
                let expected = if proxy_switch {
                    vec![alpha, next, "relay-scoped"]
                } else {
                    vec![alpha, next]
                };
                assert_eq!(scope(&args), expected, "{reply:?}");
                for &id in expected[1..].iter().chain(&expected[..1]) {
                    let result = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
                        .unwrap()
                        .unwrap();
                    assert_eq!(result["isScoped"], true, "{result}");
                    assert_eq!(result["model"]["id"], id, "{result}");
                }
            } else if matches!(reply, Http("200 OK")) {
                assert!(advertised.is_some_and(|models| models.is_empty()));
            } else {
                assert!(advertised.is_none(), "{reply:?}");
            }
            drop(requests_finished);
            server.join().unwrap();
        }
    }

    #[test]
    fn workspace_discovery_retains_success_and_retries_a_timed_out_provider() {
        use std::io::Read;
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        std::fs::create_dir_all(&launch).unwrap();
        std::fs::create_dir_all(target.join(".pi")).unwrap();
        std::fs::write(
            target.join(".pi/settings.json"),
            json!({"enabledModels":["ollama/fast", "slow/late"]}).to_string(),
        )
        .unwrap();
        let fast = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let slow = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let fast_url = format!("http://{}/v1", fast.local_addr().unwrap());
        let slow_url = format!("http://{}/v1", slow.local_addr().unwrap());
        let serve = |listener: std::net::TcpListener, id: &'static str, delayed: bool| {
            std::thread::spawn(move || {
                for i in 0..2 {
                    let (mut socket, _) = listener.accept().unwrap();
                    let mut buf = [0; 2048];
                    let _ = socket.read(&mut buf);
                    if delayed && i == 0 {
                        std::thread::sleep(Duration::from_millis(250));
                    }
                    let body = json!({"data":[{"id":id}]}).to_string();
                    let _ = write!(
                        socket,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                }
            })
        };
        let fast_thread = serve(fast, "fast", false);
        let slow_thread = serve(slow, "late", true);
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.workspace = launch;
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{
            "ollama":{"baseUrl":fast_url, "models":[{"id":"alpha"}]},
            "slow":{"baseUrl":slow_url, "api":"openai-completions", "apiKey":"test", "models":[]}
        }}))
        .unwrap();
        args.endpoint = args
            .model_profiles
            .endpoint(&super::super::Provider::Ollama)
            .into();
        args.model = "alpha".into();
        args.remember_initial_selection();
        args.workspace = target.clone();
        args.settings = super::super::config::Settings::load(&target, true).unwrap();
        args.refresh_workspace_selection_with_timeout(Duration::from_millis(100), None)
            .unwrap();
        assert_eq!(args.model, "fast");
        assert_eq!(
            args.model_scope
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            ["fast"]
        );
        assert_eq!(
            args.selection_discovery_retry,
            SelectionDiscovery::Workspace
        );
        std::thread::sleep(Duration::from_millis(200));
        args.refresh_workspace_selection_with_timeout(Duration::from_secs(2), None)
            .unwrap();
        assert!(
            args.model_scope.iter().any(|choice| choice.model == "late"),
            "catalog={:?} retry={:?}",
            args.discovered_models,
            args.selection_discovery_retry
        );
        assert_eq!(args.selection_discovery_retry, SelectionDiscovery::Idle);
        fast_thread.join().unwrap();
        slow_thread.join().unwrap();
    }

    #[test]
    fn explicit_endpoint_keeps_original_provider_on_workspace_switch_and_new_session() {
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        std::fs::create_dir_all(&launch).unwrap();
        std::fs::create_dir_all(target.join(".pi")).unwrap();
        std::fs::write(target.join(".pi/settings.json"), json!({"defaultProvider":"relay","defaultModel":"beta","enabledModels":["relay/beta","ollama/alpha"]}).to_string()).unwrap();
        let path = root.path().join("target.jsonl");
        Session::open(&path)
            .unwrap()
            .set_working_directory(&target)
            .unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.workspace = launch;
        args.session = root.path().join("current.jsonl");
        args.session_dir = Some(root.path().to_path_buf());
        args.trust = true;
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{
            "ollama":{"baseUrl":"https://example.invalid/v1","models":[{"id":"alpha"}]},
            "relay":{"baseUrl":"https://example.invalid/v1","api":"openai-completions","models":[{"id":"beta"}]}
        }})).unwrap();
        args.provider = super::super::Provider::Ollama;
        args.model = "alpha".into();
        args.endpoint = "https://explicit.example/v1/chat/completions".into();
        args.endpoint_explicit = true;
        args.connection_explicit = true;
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.remember_initial_selection();
        switch_session(&mut args, &path).unwrap();
        assert_eq!(
            (
                args.provider.id(),
                args.model.as_str(),
                args.endpoint.as_str()
            ),
            (
                "ollama",
                "alpha",
                "https://explicit.example/v1/chat/completions"
            )
        );
        command(&json!({"type":"new_session"}), &mut args, &mut None).unwrap();
        assert_eq!(
            (
                args.provider.id(),
                args.model.as_str(),
                args.endpoint.as_str()
            ),
            (
                "ollama",
                "alpha",
                "https://explicit.example/v1/chat/completions"
            )
        );
    }

    #[test]
    fn workspace_provider_only_default_never_uses_previous_provider_model() {
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        std::fs::create_dir_all(&launch).unwrap();
        std::fs::create_dir_all(target.join(".pi")).unwrap();
        std::fs::write(
            target.join(".pi/settings.json"),
            json!({"defaultProvider":"target"}).to_string(),
        )
        .unwrap();
        let target_session = root.path().join("target.jsonl");
        Session::open(&target_session)
            .unwrap()
            .set_working_directory(&target)
            .unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.workspace = launch;
        args.session = root.path().join("launch.jsonl");
        args.trust = true;
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{
            "ollama":{"baseUrl":"https://example.invalid/v1", "models":[{"id":"alpha"}]},
            "target":{"baseUrl":"https://example.invalid/v1", "api":"openai-completions", "models":[{"id":"beta"}]}
        }})).unwrap();
        args.endpoint = args
            .model_profiles
            .endpoint(&super::super::Provider::Ollama)
            .into();
        args.model = "alpha".into();
        args.remember_initial_selection();
        let mut unavailable = args.clone();
        unavailable.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{
            "ollama":{"baseUrl":"https://example.invalid/v1", "models":[{"id":"alpha"}]},
            "target":{"baseUrl":"https://example.invalid/v1", "api":"openai-completions", "models":[]}
        }})).unwrap();
        switch_session(&mut unavailable, &target_session).unwrap();
        assert_eq!(
            (unavailable.provider.id(), unavailable.model.as_str()),
            ("ollama", "alpha")
        );
        switch_session(&mut args, &target_session).unwrap();
        assert_eq!(
            (args.provider.id(), args.model.as_str()),
            ("target", "beta")
        );
    }

    #[test]
    fn switching_workspace_rebuilds_defaults_and_scope_for_new_session() {
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        for (workspace, model, thinking) in [(&launch, "alpha", "low"), (&target, "beta", "high")] {
            std::fs::create_dir_all(workspace.join(".pi")).unwrap();
            std::fs::write(workspace.join(".pi/settings.json"), json!({"defaultProvider":"ollama", "defaultModel":model, "defaultThinkingLevel":thinking, "enabledModels":[format!("ollama/{model}:{thinking}")]}).to_string()).unwrap();
        }
        let target_session = root.path().join("target.jsonl");
        let mut session = Session::open(&target_session).unwrap();
        session.set_working_directory(&target).unwrap();
        drop(session);
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.workspace = launch.clone();
        args.session = root.path().join("current.jsonl");
        args.session_dir = Some(root.path().into());
        args.trust = true;
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({"providers":{"ollama":{"baseUrl":"https://example.invalid/v1", "models":[{"id":"alpha","reasoning":true},{"id":"beta","reasoning":true}]}}})).unwrap();
        args.endpoint = args
            .model_profiles
            .endpoint(&super::super::Provider::Ollama)
            .into();
        args.settings = super::super::config::Settings::load(&launch, true).unwrap();
        args.model = "alpha".into();
        args.refresh_workspace_selection().unwrap();
        args.thinking = Some("low".into());
        args.remember_initial_selection();
        let mut thinking_override = args.clone();
        thinking_override.thinking_explicit = true;
        thinking_override.remember_initial_selection();
        switch_session(&mut thinking_override, &target_session).unwrap();
        assert_eq!(
            (
                thinking_override.model.as_str(),
                thinking_override.thinking.as_deref()
            ),
            ("beta", Some("low"))
        );
        thinking_override.thinking = Some("high".into());
        command(
            &json!({"type":"new_session"}),
            &mut thinking_override,
            &mut None,
        )
        .unwrap();
        assert_eq!(
            (
                thinking_override.model.as_str(),
                thinking_override.thinking.as_deref()
            ),
            ("beta", Some("low"))
        );
        switch_session(&mut args, &target_session).unwrap();
        assert_eq!(
            (args.model.as_str(), args.thinking.as_deref()),
            ("beta", Some("high"))
        );
        assert_eq!(
            args.model_scope
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            ["beta"]
        );
        args.change_model(
            super::super::Provider::Ollama,
            "alpha".into(),
            Some("low".into()),
            pi_rs::ModelSelectSource::Set,
        )
        .unwrap();
        command(&json!({"type":"new_session"}), &mut args, &mut None).unwrap();
        assert_eq!(
            (args.model.as_str(), args.thinking.as_deref()),
            ("beta", Some("high"))
        );
        assert_eq!(
            Session::open(&args.session).unwrap().model_selection(),
            Some(("beta".into(), Some("high".into())))
        );
    }

    #[test]
    fn thinking_rpc_does_not_emit_model_change_after_virtual_response() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("pi.jsonl");
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"model_change","id":"change","parentId":null,"provider":"router","modelId":"virtual"}),
            json!({"type":"message","id":"assistant","parentId":"change","message":{"role":"assistant","provider":"ollama","model":"physical","content":[]}}),
        ];
        std::fs::write(
            &source,
            entries
                .iter()
                .map(|entry| format!("{entry}\n"))
                .collect::<String>(),
        )
        .unwrap();
        let native = root.path().join("native.jsonl");
        super::super::session_import::read(&source)
            .unwrap()
            .export_jsonl(&native)
            .unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = native.clone();
        args.model = "physical".into();
        args.thinking = Some("low".into());
        command(
            &json!({"type":"set_thinking_level","level":"high"}),
            &mut args,
            &mut None,
        )
        .unwrap();
        let session = Session::open(&native).unwrap();
        let bytes = super::super::rpc_entries::Entries::new(&session)
            .write_share_branch(&session, root.path())
            .unwrap();
        let entries: Vec<Value> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry["type"] == "model_change")
                .count(),
            1
        );
        assert_eq!(
            entries
                .iter()
                .rev()
                .find(|entry| entry["type"] == "thinking_level_change")
                .unwrap()["thinkingLevel"],
            "high"
        );
    }

    #[tokio::test]
    async fn rpc_switch_model_rechecks_the_openrouter_account_catalog() {
        use crate::model_selection::Catalog;

        const INITIAL: &str = "openai/gpt-6.2-sol";
        const MASKED: &str = "anthropic/claude-fable-5.2";
        const ALTERNATE: &str = "fixture/alternate";
        const QWEN: &str = "qwen-token-plan-individual";
        const SAVED_QWEN: &str = "qwen4-max-preview";
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {
                "openrouter": {
                    "apiKey":"fixture-a",
                    "models":[{"id":ALTERNATE, "headers":{"Authorization":"Bearer fixture-b"}}]
                },
                (QWEN): {"baseUrl":"http://127.0.0.1:1/v1", "apiKey":"fixture-qwen"}
            }
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({(INITIAL): {}})))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = INITIAL.into();
        args.model_is_literal = true;

        let models = args.model_profiles.model_ids(&args.provider);
        assert!(!models.iter().any(|id| id == MASKED));
        let qwen = args.model_profiles.provider(QWEN).unwrap();
        assert!(args.advertised_models(&qwen).is_none());
        let catalogs = [
            Catalog::static_models(&args, args.provider.clone(), models),
            Catalog::static_models(&args, qwen, vec![SAVED_QWEN.into()]),
        ];
        args.resolve_model_scope(
            vec![
                format!("{QWEN}/qwen4-max-[p]review:low"),
                format!("openrouter/{MASKED}"),
            ],
            &catalogs,
        );
        assert_eq!(args.model_scope.len(), 1);
        assert_eq!(args.model_scope[0].model, SAVED_QWEN);
        let retained = args.model_scope[0].clone();

        let response = command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(response["id"], ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());

        // Query the same OpenRouter listing used by get_available_models, with
        // discovery disabled so the fixture needs no server or other credentials.
        let catalog = crate::model_selection::listing_catalog(&args, args.provider.clone(), false)
            .await
            .unwrap();
        assert!(catalog.models.iter().any(|id| id == MASKED));
        let cycle_scope = available_models(&args, false).unwrap().choices;
        assert_eq!(cycle_scope.len(), 2);
        assert!(cycle_scope[0] == retained);
        assert_eq!(cycle_scope[1].model, MASKED);

        let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["id"], SAVED_QWEN);
        assert_eq!(cycled["thinkingLevel"], "low");
    }

    #[test]
    fn rpc_openrouter_account_change_preserves_resolved_qwen_scope_suffixes() {
        for literal_on_startup in [false, true] {
            assert_openrouter_account_change_qwen_scope(
                literal_on_startup,
                Some("qwen4-max:low"),
                true,
            );
        }
    }

    #[test]
    fn rpc_openrouter_account_change_keeps_qwen_thinking_when_a_prefixed_tag_appears() {
        assert_openrouter_account_change_qwen_scope(
            false,
            Some("qwen-token-plan-individual/qwen4-max:low"),
            false,
        );
    }

    #[test]
    fn rpc_openrouter_account_change_skips_an_unlisted_qwen_literal() {
        assert_openrouter_account_change_qwen_scope(true, None, false);
    }

    #[test]
    fn rpc_openrouter_account_change_keeps_a_separately_scoped_qwen_base() {
        assert_openrouter_account_change_qwen_scope(true, None, true);
    }

    #[test]
    fn rpc_cycle_model_keeps_resolved_qwen_thinking_when_openrouter_shares_the_id() {
        use crate::model_selection::cached_catalogs;

        const QWEN: &str = "qwen-token-plan-individual";
        const ALTERNATE: &str = "fixture/alternate";
        const SHARED: &str = "qwen/qwen3.6-flash";

        let (_directory, mut args, qwen) = openrouter_qwen_scope_fixture(QWEN, ALTERNATE);
        let tag = format!("{SHARED}:low");
        publish_qwen_scope_listing(&mut args, &qwen, &[SHARED]);
        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(
            vec![format!("openrouter/{ALTERNATE}"), tag.clone()],
            &catalogs,
        );
        let alternate = ("openrouter", ALTERNATE, None);
        let resolved_qwen = (QWEN, SHARED, Some("low"));
        assert_eq!(scope_entries(&args.model_scope), [alternate, resolved_qwen]);

        publish_qwen_scope_listing(&mut args, &qwen, &[SHARED, tag.as_str()]);
        assert!(args.advertised_models(&qwen).unwrap().contains(&tag));

        let switched = command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(switched["id"], ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());
        assert_eq!(
            scope_entries(&args.model_scope),
            [
                alternate,
                ("openrouter", SHARED, Some("low")),
                resolved_qwen
            ]
        );

        // The destination account masks the OpenRouter copy. The same bare pattern
        // already supplied the Qwen slot, whose ID and thinking level still apply.
        let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["provider"], QWEN);
        assert_eq!(cycled["model"]["id"], SHARED);
        assert_eq!(cycled["thinkingLevel"], "low");
        assert_eq!(cycled["isScoped"], true);
        assert!(args.model_profiles.has_openrouter_catalog());
        assert_eq!(scope_entries(&args.model_scope), [alternate, resolved_qwen]);
    }

    #[test]
    fn rpc_cycle_model_keeps_resolved_qwen_when_another_relay_adds_a_literal_tag() {
        use crate::model_selection::cached_catalogs;

        const QWEN: &str = "qwen-token-plan-individual";
        const OTHER_QWEN: &str = "qwen-token-plan";
        const ALTERNATE: &str = "fixture/alternate";
        const SHARED: &str = "qwen/qwen3.6-flash";
        const ANCHOR: &str = "fixture/anchor";

        let (_directory, mut args, qwen) =
            openrouter_qwen_scope_fixture_with_relay(QWEN, ALTERNATE, Some(OTHER_QWEN));
        let other = args.model_profiles.provider(OTHER_QWEN).unwrap();
        command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert!(!args.model_profiles.has_openrouter_catalog());

        let tag = format!("{SHARED}:low");
        publish_qwen_scope_listing(&mut args, &qwen, &[SHARED]);
        publish_qwen_scope_listing(&mut args, &other, &[ANCHOR]);
        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(
            vec![
                format!("openrouter/{ALTERNATE}"),
                tag.clone(),
                format!("{OTHER_QWEN}/{ANCHOR}"),
            ],
            &catalogs,
        );
        let alternate = ("openrouter", ALTERNATE, None);
        let resolved_qwen = (QWEN, SHARED, Some("low"));
        let anchor = (OTHER_QWEN, ANCHOR, None);
        let unmasked = [
            alternate,
            ("openrouter", SHARED, Some("low")),
            resolved_qwen,
            anchor,
        ];
        assert_eq!(scope_entries(&args.model_scope), unmasked);

        // ANCHOR pins the second relay's source catalog to its own resolved ID.
        publish_qwen_scope_listing(&mut args, &other, &[ANCHOR, tag.as_str()]);
        assert_eq!(
            args.advertised_models(&other).unwrap(),
            [ANCHOR, tag.as_str()]
        );
        assert_eq!(scope_entries(&args.model_scope), unmasked);

        let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["provider"], QWEN);
        assert_eq!(cycled["model"]["id"], SHARED);
        assert_eq!(cycled["thinkingLevel"], "low");
        assert_eq!(cycled["isScoped"], true);
        assert!(args.model_profiles.has_openrouter_catalog());
        assert_eq!(
            scope_entries(&args.model_scope),
            [alternate, resolved_qwen, anchor]
        );
    }

    #[test]
    fn rpc_cycle_model_uses_new_exact_qwen_match_for_masked_openrouter_model() {
        use crate::model_selection::cached_catalogs;

        const QWEN: &str = "qwen-token-plan-individual";
        const ALTERNATE: &str = "fixture/alternate";
        const SHARED: &str = "qwen/qwen3.6-flash";
        const PREVIEW: &str = "qwen/qwen3.6-flash-preview";

        let (_directory, mut args, qwen) = openrouter_qwen_scope_fixture(QWEN, ALTERNATE);
        let openrouter = args.provider.clone();
        assert!(args.model_profiles.has_openrouter_catalog());
        assert!(
            !args
                .model_profiles
                .has_model_definition(&openrouter, SHARED)
        );

        let switched = command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(switched["provider"], "openrouter");
        assert_eq!(switched["id"], ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());

        publish_qwen_scope_listing(&mut args, &qwen, &[PREVIEW]);
        assert_eq!(args.advertised_models(&qwen).unwrap(), [PREVIEW]);
        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(
            vec![
                format!("openrouter/{ALTERNATE}"),
                SHARED.into(),
                format!("{QWEN}/{PREVIEW}"),
            ],
            &catalogs,
        );
        let original_scope = [
            ("openrouter", ALTERNATE, None),
            ("openrouter", SHARED, None),
            (QWEN, PREVIEW, None),
        ];
        assert_eq!(scope_entries(&args.model_scope), original_scope);

        publish_qwen_scope_listing(&mut args, &qwen, &[PREVIEW, SHARED]);
        assert_eq!(args.advertised_models(&qwen).unwrap(), [PREVIEW, SHARED]);
        assert_eq!(scope_entries(&args.model_scope), original_scope);
        assert_eq!(args.model, ALTERNATE);

        // Once OpenRouter masks SHARED, its bare pattern can use the newly
        // advertised exact Qwen ID. PREVIEW came from a separate pattern.
        let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(cycled["model"]["provider"], QWEN);
        assert_eq!(cycled["model"]["id"], SHARED);
        assert_eq!(cycled["isScoped"], true);
        assert!(args.model_profiles.has_openrouter_catalog());
        assert!(
            !args
                .model_profiles
                .has_model_definition(&openrouter, SHARED)
        );
        assert_eq!(
            scope_entries(&args.model_scope),
            [
                ("openrouter", ALTERNATE, None),
                (QWEN, SHARED, None),
                (QWEN, PREVIEW, None),
            ]
        );
        for (provider, model) in [(QWEN, PREVIEW), ("openrouter", ALTERNATE), (QWEN, SHARED)] {
            let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
                .unwrap()
                .unwrap();
            assert_eq!(cycled["model"]["provider"], provider);
            assert_eq!(cycled["model"]["id"], model);
            assert_eq!(cycled["isScoped"], true);
        }
    }

    #[test]
    fn rpc_return_to_openrouter_preserves_existing_qwen_scope_order_and_thinking() {
        use crate::model_selection::cached_catalogs;

        const QWEN: &str = "qwen-token-plan-individual";
        const INITIAL: &str = "openai/gpt-6.2-sol";
        const ALTERNATE: &str = "fixture/alternate";
        const SHARED: &str = "qwen/qwen3.6-flash";
        const ANCHOR: &str = "fixture/anchor";
        const PREVIEW: &str = "qwen/qwen3.6-flash-preview";

        for return_request in [
            json!({"type":"set_model", "provider":"openrouter", "modelId":INITIAL}),
            json!({"type":"cycle_model"}),
        ] {
            let (_directory, mut args, qwen) = openrouter_qwen_scope_fixture(QWEN, ALTERNATE);
            command(
                &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
                &mut args,
                &mut None,
            )
            .unwrap()
            .unwrap();
            assert_eq!(args.model, ALTERNATE);
            assert!(!args.model_profiles.has_openrouter_catalog());

            publish_qwen_scope_listing(&mut args, &qwen, &[ANCHOR, PREVIEW]);
            assert_eq!(args.advertised_models(&qwen).unwrap(), [ANCHOR, PREVIEW]);
            let catalogs = cached_catalogs(&args);
            args.resolve_model_scope(
                vec![
                    format!("openrouter/{INITIAL}"),
                    format!("{SHARED}:high"),
                    format!("{QWEN}/{ANCHOR}"),
                    format!("{QWEN}/{PREVIEW}:low"),
                ],
                &catalogs,
            );
            let initial = ("openrouter", INITIAL, None);
            let anchor = (QWEN, ANCHOR, None);
            let preview = (QWEN, PREVIEW, Some("low"));
            assert_eq!(
                scope_entries(&args.model_scope),
                [
                    initial,
                    ("openrouter", SHARED, Some("high")),
                    anchor,
                    preview
                ]
            );

            // Once SHARED is masked, the partial match must preserve PREVIEW's existing slot.
            command(&return_request, &mut args, &mut None)
                .unwrap()
                .unwrap();
            assert_eq!(args.model, INITIAL, "{return_request}");
            assert!(args.model_profiles.has_openrouter_catalog());
            assert_eq!(
                scope_entries(&args.model_scope),
                [initial, anchor, preview],
                "{return_request}"
            );

            let next = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
                .unwrap()
                .unwrap();
            assert_eq!(next["model"]["provider"], QWEN, "{return_request}");
            assert_eq!(next["model"]["id"], ANCHOR, "{return_request}");
            assert_eq!(next["isScoped"], true);
        }
    }

    #[test]
    fn rpc_return_to_openrouter_preserves_fallback_for_a_masked_display_name() {
        use crate::model_selection::cached_catalogs;

        const QWEN: &str = "qwen-token-plan-individual";
        const OTHER_QWEN: &str = "qwen-token-plan";
        const INITIAL: &str = "openai/gpt-6.2-sol";
        const ALTERNATE: &str = "fixture/alternate";
        const MASKED: &str = "qwen/qwen3.6-flash";
        const RELAY_MODEL: &str = "qwen3.6-flash";
        const DISPLAY_NAME: &str = "Qwen: Qwen3.6 Flash";

        let (_directory, mut args, _) = openrouter_qwen_scope_fixture_with_providers(
            QWEN,
            ALTERNATE,
            json!({
                (QWEN): {
                    "baseUrl": "https://relay.example/v1",
                    "apiKey": "fixture-qwen",
                    "modelOverrides": {
                        (RELAY_MODEL): {"name": format!("{DISPLAY_NAME} Individual Relay")}
                    }
                },
                (OTHER_QWEN): {
                    "baseUrl": "https://other-relay.example/v1",
                    "apiKey": "fixture-other",
                    "modelOverrides": {(RELAY_MODEL): {"name": DISPLAY_NAME}}
                }
            }),
        );
        command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert!(!args.model_profiles.has_openrouter_catalog());

        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(
            vec![
                format!("openrouter/{INITIAL}"),
                DISPLAY_NAME.into(),
                format!("{QWEN}/{RELAY_MODEL}"),
            ],
            &catalogs,
        );
        let initial = ("openrouter", INITIAL, None);
        let individual = (QWEN, RELAY_MODEL, None);
        assert_eq!(
            scope_entries(&args.model_scope),
            [initial, ("openrouter", MASKED, None), individual]
        );

        command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":INITIAL}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert!(args.model_profiles.has_openrouter_catalog());
        assert!(
            !args
                .model_profiles
                .has_model_definition(&args.provider, MASKED)
        );

        let next = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        assert_eq!(next["model"]["provider"], OTHER_QWEN);
        assert_eq!(next["model"]["id"], RELAY_MODEL);
        assert_eq!(next["isScoped"], true);
        assert_eq!(
            scope_entries(&args.model_scope),
            [initial, (OTHER_QWEN, RELAY_MODEL, None), individual]
        );
    }

    fn openrouter_qwen_scope_fixture(
        qwen_id: &str,
        alternate: &str,
    ) -> (tempfile::TempDir, Cli, Provider) {
        openrouter_qwen_scope_fixture_with_relay(qwen_id, alternate, None)
    }

    fn openrouter_qwen_scope_fixture_with_relay(
        qwen_id: &str,
        alternate: &str,
        other_relay: Option<&str>,
    ) -> (tempfile::TempDir, Cli, Provider) {
        let mut providers = json!({
            (qwen_id): {"baseUrl": "https://relay.example/v1", "apiKey": "fixture-qwen"}
        });
        if let Some(other_relay) = other_relay {
            providers[other_relay] =
                json!({"baseUrl": "https://other-relay.example/v1", "apiKey": "fixture-other"});
        }
        openrouter_qwen_scope_fixture_with_providers(qwen_id, alternate, providers)
    }

    fn openrouter_qwen_scope_fixture_with_providers(
        qwen_id: &str,
        alternate: &str,
        mut providers: Value,
    ) -> (tempfile::TempDir, Cli, Provider) {
        use crate::openrouter_catalog::{SessionCatalog, account};

        const INITIAL: &str = "openai/gpt-6.2-sol";

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        providers["openrouter"] = json!({
            "apiKey": "fixture-a",
            "models": [{"id": alternate, "headers": {"Authorization": "Bearer fixture-b"}}]
        });
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": providers
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({(INITIAL): {}})))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = INITIAL.into();
        args.model_is_literal = true;
        args.openrouter_session_catalog = SessionCatalog::from_profiles(
            account(&args, &args.model_profiles).unwrap(),
            &args.model_profiles,
            args.model_keys.openrouter_revision(),
        );
        let qwen = args.model_profiles.provider(qwen_id).unwrap();
        (directory, args, qwen)
    }

    fn publish_qwen_scope_listing(args: &mut Cli, qwen: &Provider, ids: &[&str]) -> Value {
        use crate::model_selection::Catalog;

        let models: Vec<_> = ids.iter().map(|id| (*id).to_owned()).collect();
        let mut catalog = Catalog::static_models(args, qwen.clone(), models.clone());
        catalog.advertised_models = Some(models);
        AvailableModels {
            rows: ids
                .iter()
                .map(|id| model_value_without_cache(args, qwen, id))
                .collect(),
            restore_catalogs: vec![
                restorable_catalog(args, &catalog, next_model_generation(args)).unwrap(),
            ],
            ..Default::default()
        }
        .list_response(args)
    }

    fn scope_entries(
        choices: &[crate::model_selection::ScopedChoice],
    ) -> Vec<(&str, &str, Option<&str>)> {
        choices
            .iter()
            .map(|choice| {
                (
                    choice.provider.id(),
                    choice.model.as_str(),
                    choice.thinking.as_deref(),
                )
            })
            .collect()
    }

    fn assert_openrouter_account_change_qwen_scope(
        literal_on_startup: bool,
        updated_tag: Option<&str>,
        include_base_pattern: bool,
    ) {
        use crate::model_selection::cached_catalogs;

        const MASKED: &str = "anthropic/claude-fable-5.2";
        const ALTERNATE: &str = "fixture/alternate";
        const QWEN: &str = "qwen-token-plan-individual";
        const BASE: &str = "qwen4-max";
        const TAG: &str = "qwen4-max:low";

        let (_directory, mut args, qwen) = openrouter_qwen_scope_fixture(QWEN, ALTERNATE);

        let (first_id, first_thinking) = if literal_on_startup {
            publish_qwen_scope_listing(&mut args, &qwen, &[BASE, TAG]);
            (TAG, None)
        } else {
            publish_qwen_scope_listing(&mut args, &qwen, &[BASE]);
            (BASE, Some("low"))
        };
        let mut patterns = vec![format!("{QWEN}/{TAG}"), format!("openrouter/{MASKED}")];
        if include_base_pattern {
            // A different level distinguishes this match from interpreting TAG as a suffix.
            patterns.push(format!("{QWEN}/qwen4-m[a]x:high"));
        }
        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(patterns, &catalogs);
        let first_choice = (QWEN, first_id, first_thinking);
        let base_choice = (QWEN, BASE, Some("high"));
        let mut initial_scope = vec![first_choice];
        if literal_on_startup && include_base_pattern {
            initial_scope.push(base_choice);
        }
        assert_eq!(scope_entries(&args.model_scope), initial_scope);

        // Publish the relay result using the get_available_models response path.
        let mut updated_ids = vec![BASE];
        updated_ids.extend(updated_tag);
        let listing = publish_qwen_scope_listing(&mut args, &qwen, &updated_ids);
        let listed_ids: Vec<_> = listing["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["id"].as_str().unwrap())
            .collect();
        assert_eq!(listed_ids, updated_ids);
        let advertised_ids: Vec<_> = args
            .advertised_models(&qwen)
            .unwrap()
            .iter()
            .map(String::as_str)
            .collect();
        assert_eq!(advertised_ids, updated_ids);
        assert_eq!(scope_entries(&args.model_scope), initial_scope);

        let switched = command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(switched["id"], ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());

        // The alternate route makes MASKED available without changing the resolved Qwen slots.
        let mut expected_scope = initial_scope;
        expected_scope.insert(1, ("openrouter", MASKED, None));
        assert_eq!(scope_entries(&args.model_scope), expected_scope);

        // Keep the scope identity and filter the cycle candidates against the new listing.
        let mut expected_candidates = expected_scope;
        if !updated_ids.contains(&first_id) {
            expected_candidates.remove(0);
        }
        let candidates = available_models(&args, false).unwrap().choices;
        assert_eq!(scope_entries(&candidates), expected_candidates);

        // Cycling also checks OpenRouter's destination account, which still masks MASKED.
        let cycled = command(&json!({"type":"cycle_model"}), &mut args, &mut None)
            .unwrap()
            .unwrap();
        if let Some(&(_, model, thinking)) = expected_candidates
            .iter()
            .find(|(provider, _, _)| *provider == QWEN)
        {
            assert_eq!(cycled["model"]["provider"], QWEN);
            assert_eq!(cycled["model"]["id"], model);
            assert_eq!(cycled["isScoped"], true);
            if let Some(level) = thinking {
                assert_eq!(cycled["thinkingLevel"], level);
            }
        } else {
            assert!(cycled.is_null(), "{cycled}");
            assert_eq!(args.model, ALTERNATE);
        }
    }

    #[test]
    fn rpc_set_model_checks_the_confirmed_destination_openrouter_catalog_without_probing() {
        use crate::openrouter_catalog::{SessionCatalog, account};
        use std::net::TcpListener;

        const FIXTURE: &str = "PI_RS_TEST_OPENROUTER_SET_MODEL_SNAPSHOT";
        if std::env::var_os(FIXTURE).is_none() {
            let agent_dir = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "rpc::tests::rpc_set_model_checks_the_confirmed_destination_openrouter_catalog_without_probing",
                    "--nocapture",
                ])
                .env(FIXTURE, "1")
                .env("PI_RS_HOME", agent_dir.path())
                .env("NO_PROXY", "127.0.0.1")
                .env_remove("no_proxy")
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{stderr}"
            );
            return;
        }

        const ALLOWED: &str = "openai/gpt-6.2-sol";
        const MASKED: &str = "anthropic/claude-fable-5.2";
        const ALTERNATE: &str = "fixture/alternate";
        const LOCAL: &str = "fixture/local";
        const UNKNOWN: &str = "fixture/unknown";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {"openrouter": {
                "baseUrl": base,
                "apiKey": "fixture-a",
                "models": [
                    {"id": ALTERNATE, "baseUrl": "http://127.0.0.1:1/v1",
                     "headers": {"Authorization": "Bearer fixture-b"}},
                    {"id": LOCAL, "maxTokens": 4096}
                ]
            }}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = ALLOWED.into();
        args.model_is_literal = true;
        let set_model = |args: &mut Cli, model: &str| {
            command(
                &json!({"type": "set_model", "provider": "openrouter", "modelId": model}),
                args,
                &mut None,
            )
        };

        assert_eq!(set_model(&mut args, MASKED).unwrap().unwrap()["id"], MASKED);
        assert_eq!(
            set_model(&mut args, ALLOWED).unwrap().unwrap()["id"],
            ALLOWED
        );
        args.model_profiles = args
            .model_profiles
            .with_openrouter_catalog(Some(&json!({(ALLOWED): {"maxTokens": 23456}})))
            .unwrap();
        args.openrouter_session_catalog = SessionCatalog::from_profiles(
            account(&args, &args.model_profiles).unwrap(),
            &args.model_profiles,
            args.model_keys.openrouter_revision(),
        );
        assert_eq!(
            set_model(&mut args, ALTERNATE).unwrap().unwrap()["id"],
            ALTERNATE
        );
        assert!(!args.model_profiles.has_openrouter_catalog());
        assert!(
            args.model_profiles
                .has_model_definition(&args.provider, MASKED)
        );

        let before = Session::snapshot(&args.session).unwrap();
        let expected_error = format!("Model not found: openrouter/{MASKED}");
        assert!(matches!(
            set_model(&mut args, MASKED),
            Err(Error::Config(message)) if message == expected_error
        ));
        listener.set_nonblocking(true).unwrap();
        let (done, stop) = mpsc::channel::<()>();
        let server = std::thread::spawn(move || {
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(2)))
                            .unwrap();
                        let mut reader = std::io::BufReader::new(&mut stream);
                        let mut headers = String::new();
                        let mut line = String::new();
                        loop {
                            line.clear();
                            if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                                break;
                            }
                            headers.push_str(&line);
                        }
                        // Answer the request so the regression fails without waiting for a timeout.
                        let body = r#"{"data":[{"id":"fixture/unknown"}]}"#;
                        write!(
                            reader.get_mut(),
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .unwrap();
                        return Some(headers);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(error) => panic!("{error}"),
                }
                if !matches!(
                    stop.recv_timeout(Duration::from_millis(5)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    return None;
                }
            }
        });
        let unknown = set_model(&mut args, UNKNOWN);
        drop(done);
        let request = server.join().unwrap();
        assert!(request.is_none(), "unexpected model discovery: {request:?}");
        let expected_error = format!("Model not found: openrouter/{UNKNOWN}");
        assert!(matches!(
            unknown,
            Err(Error::Config(message)) if message == expected_error
        ));

        let after = Session::snapshot(&args.session).unwrap();
        assert_eq!(after.records().len(), before.records().len());
        assert_eq!(after.model_selection(), before.model_selection());
        assert_eq!(args.model, ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());

        let selected = set_model(&mut args, LOCAL).unwrap().unwrap();
        assert_eq!(selected["id"], LOCAL);
        assert_eq!(selected["maxTokens"], 4096);
        assert!(args.model_profiles.has_openrouter_catalog());
        let selected = set_model(&mut args, ALLOWED).unwrap().unwrap();
        assert_eq!(selected["id"], ALLOWED);
        assert_eq!(selected["maxTokens"], 23456);
        assert!(
            !args.model_profiles
                .has_model_definition(&args.provider, MASKED)
        );
        assert_eq!(
            Session::snapshot(&args.session)
                .unwrap()
                .model_selection()
                .unwrap()
                .0,
            ALLOWED
        );
    }

    #[test]
    fn rpc_cycle_model_checks_the_destination_openrouter_account() {
        use std::sync::atomic::AtomicBool;

        use crate::openrouter_catalog::{SessionCatalog, account};

        const ALLOWED: &str = "openai/gpt-6.2-sol";
        const MASKED: &str = "anthropic/claude-fable-5.2";
        const ALTERNATE: &str = "fixture/alternate";
        const BROKEN: &str = "fixture/invalid-header";
        const ALTERNATE_URL: &str = "https://eu.openrouter.ai/api/v1";

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {"openrouter": {
                "apiKey": "fixture-a",
                "models": [
                    {"id": ALTERNATE, "baseUrl": ALTERNATE_URL,
                     "headers": {"Authorization": "Bearer fixture-b"}},
                    {"id": BROKEN, "headers": {"X-Fixture": "invalid\nvalue"}}
                ]
            }}
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({(ALLOWED): {"maxTokens": 23456}})))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = ALLOWED.into();
        args.model_is_literal = true;
        let catalog = args.model_profiles.openrouter_snapshot().unwrap().clone();
        args.openrouter_session_catalog = SessionCatalog::from_profiles(
            account(&args, &args.model_profiles).unwrap(),
            &args.model_profiles,
            args.model_keys.openrouter_revision(),
        );
        let scoped = crate::model_selection::Catalog::static_models(
            &args,
            args.provider.clone(),
            args.model_profiles.model_ids(&args.provider),
        );
        args.resolve_model_scope(
            [ALTERNATE, MASKED, BROKEN, ALLOWED]
                .map(|id| format!("openrouter/{id}"))
                .to_vec(),
            &[scoped],
        );

        command(
            &json!({"type": "set_model", "provider": "openrouter", "modelId": ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap();
        assert!(!args.model_profiles.has_openrouter_catalog());
        let alternate_endpoint = args.model_endpoint_for(&args.provider, Some(ALTERNATE));
        assert!(alternate_endpoint.starts_with(ALTERNATE_URL));
        assert_eq!(
            args.model_scope
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            [ALTERNATE, MASKED, BROKEN, ALLOWED]
        );

        let request = json!({"type": "cycle_model"});
        let original_selection = Session::snapshot(&args.session).unwrap().model_selection();
        assert!(matches!(
            command_cancellable(&request, &mut args, &mut None, Some(&AtomicBool::new(true))),
            Err(Error::Cancelled)
        ));
        assert_eq!(args.model, ALTERNATE);
        assert_eq!(
            Session::snapshot(&args.session).unwrap().model_selection(),
            original_selection
        );

        let session = std::mem::replace(&mut args.session, directory.path().to_owned());
        assert!(command(&request, &mut args, &mut None).is_err());
        args.session = session;
        assert_eq!(args.model, ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());

        let cycled = command(&request, &mut args, &mut None).unwrap().unwrap();
        assert_eq!(cycled["model"]["id"], ALLOWED);
        assert_eq!(cycled["model"]["maxTokens"], 23456);
        assert_eq!(cycled["isScoped"], true);
        assert_eq!(args.model_profiles.openrouter_snapshot(), Some(&catalog));
        assert_eq!(args.model_token().as_deref(), Some("fixture-a"));
        assert_eq!(
            Session::snapshot(&args.session)
                .unwrap()
                .model_selection()
                .unwrap()
                .0,
            ALLOWED
        );
    }

    #[test]
    fn rpc_cycle_model_resolves_partial_openrouter_scope_for_the_destination_account() {
        use crate::model_selection::{cached_catalogs, next_model};
        use crate::openrouter_catalog::{SessionCatalog, account, filter_cycle_candidates};

        const ALLOWED: &str = "openai/gpt-6.2-sol";
        const MASKED: &str = "openai/gpt-6.2-sol-pro";
        const ALTERNATE: &str = "fixture/alternate";
        const LOCAL: &str = "fixture-local";
        const ALTERNATE_SCOPE: &str = "openrouter/fixture/alternate";
        const LOCAL_SCOPE: &str = "openai/fixture-local";
        const PARTIAL_SCOPE: &str = "openrouter/openai/gpt-6.2-so:medium";

        let directory = tempfile::tempdir().unwrap();
        let mut settled = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        settled.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {
                "openrouter": {
                    "apiKey": "fixture-a",
                    "models": [
                        {"id": ALTERNATE, "baseUrl": "http://127.0.0.1:1/v1",
                         "headers": {"Authorization": "Bearer fixture-b"}}
                    ],
                    "modelOverrides": {(MASKED): {"rank": -1}}
                },
                "openai": {"apiKey": "fixture-c", "models": [{"id": LOCAL}]}
            }
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({(ALLOWED): {"maxTokens": 23456}})))
        .unwrap();
        settled.provider = settled.model_profiles.provider("openrouter").unwrap();
        settled.endpoint = settled.model_profiles.endpoint(&settled.provider).into();
        settled.initial_connection = Some((settled.provider.clone(), settled.endpoint.clone()));
        settled.model = ALLOWED.into();
        settled.model_is_literal = true;
        settled.openrouter_session_catalog = SessionCatalog::from_profiles(
            account(&settled, &settled.model_profiles).unwrap(),
            &settled.model_profiles,
            settled.model_keys.openrouter_revision(),
        );

        let cases = [
            (vec![ALTERNATE_SCOPE, PARTIAL_SCOPE], ALLOWED, ALLOWED),
            (
                vec![
                    LOCAL_SCOPE,
                    ALTERNATE_SCOPE,
                    PARTIAL_SCOPE,
                    "openrouter/openai/gpt-6.2-sol:high",
                ],
                ALLOWED,
                LOCAL,
            ),
            (
                vec![
                    ALTERNATE_SCOPE,
                    "openrouter/openai/gpt-6.2-sol-pro",
                    LOCAL_SCOPE,
                    PARTIAL_SCOPE,
                ],
                LOCAL,
                ALLOWED,
            ),
        ];
        let catalogs = cached_catalogs(&settled);
        for (index, (patterns, forward, reverse)) in cases.into_iter().enumerate() {
            let mut args = settled.clone();
            args.session = directory.path().join(format!("session-{index}.jsonl"));
            args.resolve_model_scope(patterns.into_iter().map(str::to_owned).collect(), &catalogs);
            command(
                &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
                &mut args,
                &mut None,
            )
            .unwrap();
            assert!(!args.model_profiles.has_openrouter_catalog());
            assert!(args.model_scope.iter().any(|choice| choice.model == MASKED));

            let mut choices = args.model_scope.clone();
            filter_cycle_candidates(&args, &mut choices);
            assert_eq!(next_model(&args, &choices, true).unwrap().model, reverse);
            assert!(!args.model_profiles.has_openrouter_catalog());

            let request = json!({"type":"cycle_model"});
            let mut cycled = command(&request, &mut args, &mut None).unwrap().unwrap();
            assert_eq!(cycled["model"]["id"], forward);
            if forward == LOCAL {
                assert_eq!(args.model_token().as_deref(), Some("fixture-c"));
                cycled = command(&request, &mut args, &mut None).unwrap().unwrap();
            }
            assert_eq!(cycled["model"]["id"], ALLOWED);
            assert_eq!(cycled["model"]["maxTokens"], 23456);
            assert_eq!(cycled["thinkingLevel"], "medium");
            assert_eq!(cycled["isScoped"], true);
            assert_eq!(args.model_token().as_deref(), Some("fixture-a"));
            assert_eq!(
                args.model_profiles.openrouter_snapshot(),
                settled.model_profiles.openrouter_snapshot()
            );
        }
    }

    #[test]
    fn rpc_cycle_model_resolves_bare_scope_to_openai_after_openrouter_account_change() {
        use crate::model_selection::cached_catalogs;
        use crate::openrouter_catalog::{SessionCatalog, account};

        const ALLOWED: &str = "openai/gpt-6.2-sol";
        const MASKED: &str = "openai/gpt-6.2-sol-pro";
        const ALTERNATE: &str = "fixture/alternate";
        const DIRECT: &str = "gpt-6.2-sol";
        const NEXT: &str = "fixture-next";

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {
                "openrouter": {
                    "apiKey": "fixture-a",
                    "models": [
                        {"id": ALTERNATE, "baseUrl": "http://127.0.0.1:1/v1",
                         "headers": {"Authorization": "Bearer fixture-b"}}
                    ],
                    "modelOverrides": {(MASKED): {"rank": -2}}
                },
                "openai": {
                    "apiKey": "fixture-c",
                    "models": [{"id": NEXT}],
                    "modelOverrides": {(DIRECT): {"rank": -1}}
                }
            }
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({(ALLOWED): {}})))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = ALLOWED.into();
        args.model_is_literal = true;
        assert!(
            !args
                .model_profiles
                .has_model_definition(&args.provider, MASKED)
        );
        args.openrouter_session_catalog = SessionCatalog::from_profiles(
            account(&args, &args.model_profiles).unwrap(),
            &args.model_profiles,
            args.model_keys.openrouter_revision(),
        );

        command(
            &json!({"type":"set_model", "provider":"openrouter", "modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap();
        assert_eq!(args.model, ALTERNATE);
        assert!(!args.model_profiles.has_openrouter_catalog());

        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(
            vec![
                format!("openrouter/{ALTERNATE}"),
                "gpt-6.2-so:medium".into(),
                format!("openai/{NEXT}"),
            ],
            &catalogs,
        );
        assert_eq!(args.model_scope.len(), 3);
        assert_eq!(args.model_scope[0].model, ALTERNATE);
        assert_eq!(args.model_scope[1].provider.id(), "openrouter");
        assert_eq!(args.model_scope[1].model, MASKED);
        assert_eq!(args.model_scope[2].model, NEXT);

        let request = json!({"type":"cycle_model"});
        let cycled = command(&request, &mut args, &mut None).unwrap().unwrap();
        assert_eq!(cycled["model"]["provider"], "openai");
        assert_eq!(cycled["model"]["id"], DIRECT);
        assert_eq!(cycled["thinkingLevel"], "medium");
        assert_eq!(cycled["isScoped"], true);
        assert_eq!(args.model_token().as_deref(), Some("fixture-c"));
        let session = Session::snapshot(&args.session).unwrap();
        assert_eq!(session.model_provider(), Some("openai"));
        assert_eq!(
            session.model_selection(),
            Some((DIRECT.into(), Some("medium".into())))
        );
        assert_eq!(
            args.model_scope
                .iter()
                .map(|choice| choice.pattern())
                .collect::<Vec<_>>(),
            [
                format!("openrouter/{ALTERNATE}"),
                format!("openai/{DIRECT}:medium"),
                format!("openai/{NEXT}"),
            ]
        );

        for (provider, model) in [
            ("openai", NEXT),
            ("openrouter", ALTERNATE),
            ("openai", DIRECT),
            ("openai", NEXT),
        ] {
            let cycled = command(&request, &mut args, &mut None).unwrap().unwrap();
            assert_eq!(cycled["model"]["provider"], provider);
            assert_eq!(cycled["model"]["id"], model);
            assert_eq!(cycled["isScoped"], true);
            assert_eq!(
                args.model_profiles.has_openrouter_catalog(),
                provider == "openai"
            );
            if model == DIRECT {
                assert_eq!(cycled["thinkingLevel"], "medium");
            }
        }
    }

    #[test]
    fn rpc_cycle_model_filters_qwen_replacements_after_openrouter_account_change() {
        use crate::model_selection::{Catalog, cached_catalogs, restorable_catalog};
        use crate::openrouter_catalog::{SessionCatalog, account};

        const ALLOWED: &str = "openai/gpt-6.2-sol";
        const MASKED: &str = "qwen/qwen3.6-flash";
        const ALTERNATE: &str = "fixture/alternate";
        const QWEN: &str = "qwen-token-plan-individual";
        const BUNDLED: &str = "qwen3.6-flash";
        const WIRE: &str = "QWEN3.6-FLASH";
        let root = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = root.path().join("session.jsonl");
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {
                "openrouter": {
                    "apiKey":"fixture-a",
                    "models":[{"id":ALTERNATE,"baseUrl":"http://127.0.0.1:1/v1",
                               "headers":{"Authorization":"Bearer fixture-b"}}],
                    "modelOverrides":{(MASKED):{"rank":-4}}
                },
                (QWEN): {
                    "apiKey":"fixture-c","baseUrl":"https://relay.example/v1",
                    "modelOverrides":{(BUNDLED):{"rank":-3}}
                }
            }
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({(ALLOWED):{}})))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = ALLOWED.into();
        args.model_is_literal = true;
        args.openrouter_session_catalog = SessionCatalog::from_profiles(
            account(&args, &args.model_profiles).unwrap(),
            &args.model_profiles,
            args.model_keys.openrouter_revision(),
        );
        command(
            &json!({"type":"set_model","provider":"openrouter","modelId":ALTERNATE}),
            &mut args,
            &mut None,
        )
        .unwrap();
        let qwen = args.model_profiles.provider(QWEN).unwrap();
        let publish = |args: &mut Cli, id: &str, generation| {
            let mut catalog = Catalog::static_models(args, qwen.clone(), vec![]);
            catalog.advertised_models = Some(vec![id.into()]);
            args.remember_advertised_models(
                restorable_catalog(args, &catalog, generation).unwrap(),
            );
        };
        publish(&mut args, "qwen4-max", 1);
        let catalogs = cached_catalogs(&args);
        args.resolve_model_scope(
            vec![format!("openrouter/{ALTERNATE}"), "3.6-fla:low".into()],
            &catalogs,
        );
        assert_eq!(args.model_scope[1].model, MASKED);
        let mut replacements = args.model_scope.clone();
        crate::openrouter_catalog::filter_cycle_candidates(&args, &mut replacements);
        assert_eq!(replacements[1].provider.id(), QWEN);
        assert_eq!(replacements[1].model, BUNDLED);
        let request = json!({"type":"cycle_model"});
        assert_eq!(
            command(&request, &mut args, &mut None).unwrap(),
            Some(Value::Null)
        );
        assert_eq!(args.model, ALTERNATE);
        publish(&mut args, WIRE, 2);
        let selected = command(&request, &mut args, &mut None).unwrap().unwrap();
        assert_eq!(selected["model"]["provider"], QWEN);
        assert_eq!(selected["model"]["id"], WIRE);
        assert_eq!(selected["thinkingLevel"], "low");
        assert_eq!(args.recorded_model(), BUNDLED);
    }

    #[test]
    fn rpc_cycle_model_keeps_an_empty_openrouter_scope() {
        use crate::model_selection::Catalog;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {"openrouter": {"apiKey":"fixture"}}
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({
            "openai/gpt-6.2-sol": {},
            "~openai/gpt-sol-latest": {}
        })))
        .unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.model = "openai/gpt-6.2-sol".into();
        let models = args.model_profiles.model_ids(&args.provider);
        assert_eq!(models.len(), 2);
        let catalogs = [Catalog::static_models(&args, args.provider.clone(), models)];
        args.resolve_model_scope(vec!["openrouter/anthropic/*".into()], &catalogs);
        assert!(args.has_model_scope());
        assert!(args.model_scope.is_empty());

        assert_eq!(
            command(&json!({"type":"cycle_model"}), &mut args, &mut None).unwrap(),
            Some(Value::Null),
        );
        assert_eq!(args.model, "openai/gpt-6.2-sol");
        assert!(!args.session.exists());
    }

    #[test]
    fn thinking_commands_persist_and_reject_invalid_levels() {
        let root = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.session = root.path().join("thinking.jsonl");
        args.endpoint = "http://127.0.0.1:9/chat/completions".into();
        args.model_scope = vec![
            crate::model_selection::ScopedChoice {
                provider: super::super::Provider::Ollama,
                model: "a".into(),
                thinking: Some("low".into()),
            },
            crate::model_selection::ScopedChoice {
                provider: super::super::Provider::Ollama,
                model: "b".into(),
                thinking: Some("high".into()),
            },
        ];
        args.model = "a".into();
        let mut worker = None;
        command(
            &json!({"type":"set_thinking_level","level":"medium"}),
            &mut args,
            &mut worker,
        )
        .unwrap();
        let result = command(
            &json!({"type":"cycle_thinking_level"}),
            &mut args,
            &mut worker,
        )
        .unwrap()
        .unwrap();
        assert_eq!(result["level"], "high");
        let result = command(&json!({"type":"cycle_model"}), &mut args, &mut worker)
            .unwrap()
            .unwrap();
        assert_eq!(result["model"]["id"], "b");
        assert!(
            matches!(args.selection_events.last(), Some(pi_rs::LifecycleEvent::ModelSelect {
            source: pi_rs::ModelSelectSource::Cycle, model, previous_model: Some(previous)
        }) if model["id"] == "b" && previous["id"] == "a")
        );
        // The only scoped model is already active.
        let first = args.model_scope.remove(0);
        assert_eq!(
            command(&json!({"type":"cycle_model"}), &mut args, &mut worker).unwrap(),
            Some(Value::Null)
        );
        assert_eq!(args.model, "b");
        assert_eq!(
            Session::open(&args.session).unwrap().model_selection(),
            Some(("b".into(), Some("high".into())))
        );
        // A scope that no longer contains the current model still has one
        // valid destination, just as in the terminal picker.
        args.model_scope[0] = first;
        let result = command(&json!({"type":"cycle_model"}), &mut args, &mut worker)
            .unwrap()
            .unwrap();
        assert_eq!(result["model"]["id"], "a");
        assert_eq!(result["isScoped"], true);
        assert_eq!(
            Session::open(&args.session).unwrap().model_selection(),
            Some(("a".into(), Some("low".into())))
        );
        assert!(
            command(
                &json!({"type":"set_thinking_level","level":"invalid"}),
                &mut args,
                &mut worker
            )
            .is_err()
        );
    }
}
