//! Companion implementation of the line-delimited Pi RPC protocol.
mod branch_summary;
mod session_history;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{self, BufRead, Read};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pi_rs_core::{CancellationToken, Invocation, Message, Outcome, ToolCall};
use pi_rs_durable::extension::BranchSummaryDecision;
use pi_rs_durable::images::{BuiltinImageProcessor, UserImageAdmission};
use pi_rs_durable::progress;
use pi_rs_durable::retry_policy::ScheduledRetry;
use pi_rs_durable::runtime::{
    AdmissionError, AdmissionOptions, CommittedViewCursor, Conversation, ConversationStatusView,
    Error, GeneratedBranchSummary, InputMode, OnAbort, QueueMode, Scheduler, SessionBranchSummary,
    SessionBranchSummaryPlan, Status, Submission, ToolAttempt, ToolResultMetadata,
};
use pi_rs_durable::tool_progress;
use pi_rs_durable::worker_activity::WorkerKind;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Route, RoutedModel, emit};

const MAX_REQUEST_BYTES: u64 = 4 * 1024 * 1024;
const REQUEST_QUEUE_CAPACITY: usize = 16;
// This RPC loop emits user events and reads snapshots serially. A watermark
// lets the terminal distinguish identical inputs across the snapshot boundary.
static USER_EVENT_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static ASSISTANT_EVENT_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn retry_window(retry: ScheduledRetry) -> Value {
    let mut window = json!({"from": retry.window.from_ms, "at": retry.window.at_ms});
    // A legacy or future policy may not describe this attempt. Keep its
    // original deadline without presenting a misleading fraction.
    if (1..=retry.max_attempts).contains(&retry.attempt) {
        window["attempt"] = json!(retry.attempt);
        window["maxAttempts"] = json!(retry.max_attempts);
    }
    window
}

struct Turn {
    submission: Uuid,
    emitting_answer_id: Option<Uuid>,
    emitting_message_id: Option<Uuid>,
    users: Vec<Value>,
    partial: String,
    attempt: Option<Uuid>,
    assistant_open: bool,
    emitted_failures: HashSet<Uuid>,
    foreground_subagents: Vec<Uuid>,
}

impl Turn {
    fn start(
        input: &Submission,
        mut output: impl FnMut(&Value) -> io::Result<()>,
    ) -> io::Result<Self> {
        output(&json!({"type":"agent_start"}))?;
        let mut turn = Self {
            submission: input.id,
            emitting_answer_id: None,
            emitting_message_id: None,
            users: Vec::new(),
            partial: String::new(),
            attempt: None,
            assistant_open: false,
            emitted_failures: HashSet::new(),
            foreground_subagents: Vec::new(),
        };
        turn.emit_user(input, &mut output)?;
        Ok(turn)
    }

    fn emit_user(
        &mut self,
        input: &Submission,
        mut output: impl FnMut(&Value) -> io::Result<()>,
    ) -> io::Result<()> {
        let user = submission_message(input);
        let sequence = USER_EVENT_SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1;
        output(
            &json!({"type":"message_start","message":user,"durableUserEventSequence":sequence,"durableSubmissionId":input.id}),
        )?;
        output(
            &json!({"type":"message_end","message":user,"durableUserEventSequence":sequence,"durableSubmissionId":input.id}),
        )?;
        self.users.push(user);
        Ok(())
    }

    fn emit_joined_inputs(
        &mut self,
        state: &Conversation,
        seen: &mut HashSet<Uuid>,
        status: &Status,
        mut output: impl FnMut(&Value) -> io::Result<()>,
    ) -> io::Result<()> {
        let answer = state.answer_id(self.submission);
        for input in &state.submissions {
            let same_run = match status {
                Status::Running => input.status == Status::Running,
                Status::Done { .. } => answer.is_some() && state.answer_id(input.id) == answer,
                Status::Unanswered { .. } => state.run_failure.as_ref().is_some_and(|failed| {
                    failed.inputs.contains(&self.submission) && failed.inputs.contains(&input.id)
                }),
                Status::Queued => false,
            };
            if same_run && seen.insert(input.id) {
                self.emit_user(input, &mut output)?;
            }
        }
        Ok(())
    }

    fn update_foreground_subagents(&mut self, conversations: Vec<Uuid>) -> io::Result<()> {
        if self.foreground_subagents != conversations {
            emit(&json!({
                "type": "durable_foreground_subagents",
                "conversationIds": conversations,
            }))?;
            self.foreground_subagents = conversations;
        }
        Ok(())
    }

    fn begin_attempt(&mut self, attempt: Option<Uuid>) -> io::Result<()> {
        if self.assistant_open && attempt != self.attempt {
            self.end_attempt(&self.partial.clone(), Some("model attempt was interrupted"))?;
        }
        if !self.assistant_open {
            emit(&json!({"type":"turn_start"}))?;
            emit(&json!({"type":"message_start","message":text_message("assistant", "")}))?;
            self.assistant_open = true;
            self.attempt = attempt;
        }
        Ok(())
    }

    fn update(&mut self, text: &str) -> io::Result<()> {
        if self.partial == text {
            return Ok(());
        }
        if self.partial.is_empty() && !text.is_empty() {
            message_update(
                text_message("assistant", ""),
                json!({
                    "type":"text_start", "contentIndex":0
                }),
            )?;
        }
        let delta = text.strip_prefix(&self.partial).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "model partial changed within an attempt",
            )
        })?;
        message_update(
            text_message("assistant", text),
            json!({
                "type":"text_delta", "contentIndex":0, "delta":delta
            }),
        )?;
        self.partial = text.to_owned();
        Ok(())
    }

    fn end_attempt(&mut self, text: &str, failure: Option<&str>) -> io::Result<Value> {
        let message = self.finish_attempt(text, failure, text_message("assistant", text))?;
        emit_turn_end(&message, &[])?;
        Ok(message)
    }

    fn finish_attempt(
        &mut self,
        text: &str,
        failure: Option<&str>,
        mut message: Value,
    ) -> io::Result<Value> {
        self.update(text)?;
        if !text.is_empty() {
            message_update(
                message.clone(),
                json!({
                    "type":"text_end", "contentIndex":0, "content":text
                }),
            )?;
        }
        if failure.is_none()
            && let Some(id) = self.emitting_message_id
        {
            message["durableMessageId"] = json!(id);
        }
        if let Some(reason) = failure {
            message["stopReason"] = json!(if reason == "aborted" {
                "aborted"
            } else {
                "error"
            });
            message["errorMessage"] = json!(reason);
        }
        let sequence = ASSISTANT_EVENT_SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1;
        emit(
            &json!({"type":"message_end","message":message,"durableCommitted":failure.is_none(),"durableAssistantEventSequence":sequence,"durableAnswerId":if failure.is_none() { self.emitting_answer_id } else { None }}),
        )?;
        self.partial.clear();
        self.assistant_open = false;
        self.attempt = None;
        Ok(message)
    }

    fn emit_retried_attempts(&mut self, state: &Conversation) -> io::Result<()> {
        for partial in &state.aborted_generations {
            if partial.submission == Some(self.submission)
                && !partial.terminal
                && self.emitted_failures.insert(partial.request_id)
            {
                self.begin_attempt(Some(partial.request_id))?;
                self.end_attempt(&partial.text, Some("model attempt was interrupted"))?;
            }
        }
        Ok(())
    }

    fn end(&mut self, text: &str, failure: Option<&str>) -> io::Result<()> {
        if !self.assistant_open || !text.starts_with(&self.partial) {
            self.begin_attempt(None)?;
        }
        let message = self.end_attempt(text, failure)?;
        self.users.push(message);
        emit(&json!({
            "type":"agent_end",
            "success":failure.is_none(),
            "messages":self.users,
            "willRetry":false
        }))
    }

    fn settle(
        &mut self,
        scheduler: &Scheduler,
        state: &Conversation,
        failure: Option<String>,
    ) -> io::Result<()> {
        self.emit_retried_attempts(state)?;
        let status = state
            .submissions
            .iter()
            .find(|input| input.id == self.submission)
            .map(|input| &input.status);
        match status {
            Some(Status::Done { answer }) => {
                self.emitting_answer_id = state.answer_id(self.submission);
                self.emitting_message_id =
                    answer_occurrence_id(scheduler, state.id, self.submission, answer)?;
                self.end(answer, None)
            }
            Some(Status::Unanswered { reason }) => {
                if let Some(partial) =
                    state.aborted_generations.iter().rev().find(|partial| {
                        partial.submission == Some(self.submission) && partial.terminal
                    })
                {
                    self.begin_attempt(Some(partial.request_id))?;
                    self.end(&partial.text, Some(reason))
                } else {
                    self.end(&self.partial.clone(), Some(reason))
                }
            }
            _ => self.end(
                &self.partial.clone(),
                Some(failure.as_deref().unwrap_or("submission is still pending")),
            ),
        }
    }
}

// The terminal answer can have entered the transcript before the submission
// settles, and a later run may already have produced equal text by the time we
// poll. Resolve at the first committed Done boundary for this submission.
fn answer_occurrence_id(
    scheduler: &Scheduler,
    conversation: Uuid,
    submission: Uuid,
    answer: &str,
) -> io::Result<Option<Uuid>> {
    let mut cursor = scheduler
        .committed_view_head(conversation)
        .map_err(io::Error::other)?;
    let mut earliest = None;
    while cursor.position > 0 {
        let submissions = scheduler
            .committed_view_submissions(&cursor)
            .map_err(io::Error::other)?;
        let is_done = submissions.iter().any(|input| {
            input.id == submission
                && matches!(&input.status, Status::Done { answer: value } if value == answer)
        });
        if !is_done {
            break;
        }
        earliest = Some(cursor.clone());
        cursor.position -= 1;
    }
    let Some(cursor) = earliest else {
        return Ok(None);
    };
    let frame = scheduler
        .committed_view_at(&cursor)
        .map_err(io::Error::other)?;
    let messages: Vec<Message> = serde_json::from_value(frame.value["messages"].clone())?;
    let Some((index, Message::Assistant { content, .. })) = messages
        .iter()
        .enumerate()
        .rev()
        .find(|(_, message)| matches!(message, Message::Assistant { .. }))
    else {
        return Ok(None);
    };
    // A tool round may itself terminate the run, making the assistant
    // message containing those calls the committed final answer.
    if content != answer {
        return Ok(None);
    }
    Ok(scheduler
        .committed_message_render_ids(&frame)
        .map_err(io::Error::other)?
        .get(index)
        .copied()
        .flatten())
}

struct RpcInputContext {
    provider: Route,
    has_image_adapter: bool,
    #[cfg(feature = "experimental-compaction-deferred")]
    deferred: DeferredInputs,
}

#[cfg(feature = "experimental-compaction-deferred")]
enum DeferredInputs {
    Disabled,
    WaitingForAdapter,
    RouteUnavailable,
    Ready(pi_rs_durable::runtime::DeferredCompactionAuthority),
}

#[cfg(feature = "experimental-compaction-deferred")]
impl DeferredInputs {
    const WAITING: &str =
        "deferred compaction inputs are unavailable until the current run settles";
    const UNAVAILABLE: &str = "foreground provider route unavailable";

    fn authority(
        &self,
    ) -> Result<&pi_rs_durable::runtime::DeferredCompactionAuthority, &'static str> {
        match self {
            Self::Disabled => Err("deferred compaction inputs require explicit RPC opt-in"),
            Self::WaitingForAdapter => Err(Self::WAITING),
            Self::RouteUnavailable => Err(Self::UNAVAILABLE),
            Self::Ready(authority) => Ok(authority),
        }
    }
}

impl RpcInputContext {
    fn new(model: &RoutedModel) -> Self {
        Self {
            provider: model.target().route,
            has_image_adapter: model.has_image_adapter,
            #[cfg(feature = "experimental-compaction-deferred")]
            deferred: if model.resume_deferred_compaction_inputs {
                DeferredInputs::WaitingForAdapter
            } else {
                DeferredInputs::Disabled
            },
        }
    }

    fn prepare(
        &mut self,
        scheduler: &mut Scheduler,
        id: Uuid,
        _model: &RoutedModel,
    ) -> Result<Conversation, Error> {
        let state = prepare_input_adapter(scheduler, id, self.has_image_adapter)?;
        #[cfg(feature = "experimental-compaction-deferred")]
        if matches!(self.deferred, DeferredInputs::WaitingForAdapter) {
            // prepare_input_adapter selects a supported adapter as soon as the
            // conversation is idle. Keep text-only routes usable across restarts
            // without ever substituting a saved adapter or deferred batch.
            if state.provider_adapter.is_none() && state.deferred_input_compaction().is_none() {
                if !self.has_image_adapter {
                    self.deferred = DeferredInputs::RouteUnavailable;
                }
                return Ok(state);
            }
            let authority = scheduler.deferred_compaction_authority(id, |saved| {
                _model
                    .provider_model(saved)
                    .map(|_| ())
                    .map_err(Error::from)
            })?;
            scheduler.arm_foreground_compaction_inputs(authority.clone())?;
            self.deferred = DeferredInputs::Ready(authority);
        }
        Ok(state)
    }
}

#[derive(Default)]
struct RetryPublication {
    last_event: Option<ScheduledRetry>,
    snapshot_waiting: bool,
}

impl RetryPublication {
    fn publish(
        &mut self,
        backoff: Option<ScheduledRetry>,
        output: impl FnOnce(Option<Value>) -> io::Result<()>,
    ) -> io::Result<()> {
        // A snapshot can be the client's only observation of a wait.
        // Keep it separate from the last event so a poll during the wait
        // still publishes the scheduled window to event consumers.
        if self.last_event != backoff || (self.snapshot_waiting && backoff.is_none()) {
            output(backoff.map(retry_window))?;
            self.last_event = backoff;
            self.snapshot_waiting = false;
        }
        Ok(())
    }
}

#[derive(Default)]
struct RetryEvents {
    model: RetryPublication,
    compaction: Option<ActiveCompaction>,
}

impl RetryEvents {
    fn publish_model(
        &mut self,
        backoff: Option<ScheduledRetry>,
        output: impl FnOnce(&Value) -> io::Result<()>,
    ) -> io::Result<()> {
        self.model.publish(backoff, |window| {
            output(&json!({"type": "durable_model_retry", "window": window}))
        })
    }
}

struct ActiveCompaction {
    operation: Uuid,
    retry: RetryPublication,
}

impl ActiveCompaction {
    fn new(operation: Uuid) -> Self {
        Self {
            operation,
            retry: RetryPublication::default(),
        }
    }

    fn publish_retry(
        &mut self,
        backoff: Option<ScheduledRetry>,
        output: impl FnOnce(&Value) -> io::Result<()>,
    ) -> io::Result<()> {
        let operation = self.operation;
        self.retry.publish(backoff, |window| {
            output(&json!({
                "type": "durable_compaction_retry",
                "operationId": operation,
                "window": window,
            }))
        })
    }
}

fn publish_compaction_end(
    _scheduler: &Scheduler,
    _inputs: &RpcInputContext,
    compaction: &mut Option<ActiveCompaction>,
    state: &Conversation,
    worker_stopped: bool,
    failure: Option<&str>,
    mut output: impl FnMut(&Value) -> io::Result<()>,
) -> io::Result<()> {
    let Some(tracked) = compaction else {
        return Ok(());
    };
    let operation = tracked.operation;
    let status = state
        .manual_compactions
        .iter()
        .find(|item| item.id == operation)
        .map(|item| item.status.outcome());
    let settled = status.is_some_and(|status| {
        !matches!(
            status,
            pi_rs_durable::runtime::ManualCompactionStatus::Running
        )
    });
    if !settled && !worker_stopped {
        return Ok(());
    }
    // Applying a summary can start the deferred turn in the same commit.
    // A later worker failure belongs to that turn, even on the very first poll.
    let error = match status {
        Some(pi_rs_durable::runtime::ManualCompactionStatus::Applied) => None,
        _ => failure.or((!settled).then_some("compaction worker stopped before settlement")),
    };
    let event = json!({"type":"durable_compaction_end", "operationId":operation,
        "status":status, "error":error});
    #[cfg(feature = "experimental-compaction-deferred")]
    let event = {
        let mut event = event;
        if let Some(status) = _inputs.deferred.authority().ok().and_then(|authority| {
            _scheduler
                .foreground_compaction_batch_status(authority, operation)
                .ok()
        }) {
            event["deferredInputs"] = json!(status);
        }
        event
    };
    // Cancellation or settlement can skip the poll that clears the wait.
    tracked.publish_retry(None, &mut output)?;
    output(&event)?;
    *compaction = None;
    Ok(())
}

pub(super) async fn run(
    scheduler: &mut Scheduler,
    id: Uuid,
    model: &RoutedModel,
) -> Result<(), Box<dyn std::error::Error>> {
    let poll = tokio::time::interval(Duration::from_millis(50));
    run_with_input(scheduler, id, model, input_reader(), poll, emit).await
}

async fn run_with_input(
    scheduler: &mut Scheduler,
    mut id: Uuid,
    model: &RoutedModel,
    mut input: tokio::sync::mpsc::Receiver<Result<Value, String>>,
    mut poll: tokio::time::Interval,
    mut output: impl FnMut(&Value) -> io::Result<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut inputs = RpcInputContext::new(model);
    let state = inputs.prepare(scheduler, id, model)?;
    let mut provider_model = model.provider_model(&state.config.model)?.to_owned();
    let mut seen: HashSet<Uuid> = state
        .submissions
        .iter()
        .filter(|input| !matches!(input.status, Status::Queued | Status::Running))
        .map(|input| input.id)
        .collect::<HashSet<_>>();
    let mut retries = RetryEvents {
        compaction: state
            .retryable_manual_compaction()
            .map(ActiveCompaction::new),
        ..Default::default()
    };
    let mut active = state
        .running_submission()
        .map(|input| {
            seen.insert(input.id);
            let turn = Turn::start(input, &mut output)?;
            retries.publish_model(state.model_retry_status(), &mut output)?;
            Ok::<_, io::Error>(turn)
        })
        .transpose()?;
    let mut tools = if model.has_coding_tools {
        Some(ToolEvents::new(scheduler, id, &state)?)
    } else {
        None
    };
    let mut watching = state.has_runnable_input() || retries.compaction.is_some();
    if watching {
        scheduler.schedule(id);
    }
    let mut input_open = true;
    let mut queued = VecDeque::new();
    let mut summary: Option<PendingSummary> = None;
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    while input_open || !queued.is_empty() || watching || summary.is_some() {
        let switched = tokio::select! {
            result = &mut interrupt => {
                result?;
                return Err("interrupted".into());
            }
            received = async {
                match queued.pop_front() {
                    Some(request) => Some(request),
                    None => input.recv().await,
                }
            }, if input_open || !queued.is_empty() => {
                if let Some(Ok(request)) = &received
                    && request["type"] == "get_tree"
                {
                    reply_tree(scheduler, id, request, &mut output)?;
                    continue;
                }
                match received {
                    Some(Ok(request)) if summary.is_some()
                        && !matches!(request["type"].as_str(), Some(
                            "get_state" | "get_messages" | "get_entries" | "get_tree"
                            | "list_foreground_subagents" | "get_foreground_subagent"
                        )) => {
                        if request["type"] == "abort" {
                            let pending = summary.take().unwrap();
                            output(&response(&pending.request, Err("Branch summary cancelled".into())))?;
                            output(&response(&request, Ok(None)))?;
                        } else {
                            output(&response(&request, Err("Wait for the branch summary to finish".into())))?;
                        }
                        None
                    }
                    Some(Ok(request)) if request["type"] == "set_model" => {
                        let result = if watching {
                            Err("Wait for the current run to finish before changing the model".into())
                        } else {
                            set_model(scheduler, model, id, &request).await
                        };
                        let result = result.map(|name| {
                            provider_model = name;
                            inputs.provider = model.target().route;
                            Some(model_value(&provider_model, &inputs.provider))
                        });
                        output(&response(&request, result))?;
                        None
                    }
                    Some(Ok(mut request)) if matches!(request["type"].as_str(), Some("prompt" | "steer" | "follow_up"))
                        && request["durableExpanded"] != true
                        && request["message"].as_str().is_some_and(|text| text.starts_with('/')) => {
                        match expand(model, &request).await {
                            Ok(text) => {
                                request["message"] = json!(text);
                                // An unknown command comes back unchanged.
                                request["durableExpanded"] = json!(true);
                                // Handled like any other request on the next turn.
                                queued.push_front(Ok(request));
                            }
                            Err(error) => output(&response(&request, Err(error)))?,
                        }
                        None
                    }
                    Some(Ok(request)) if request["type"] == "navigate_entry" && request["summarize"] == true => {
                        match start_summary(scheduler, model, id, watching, &request) {
                            Ok(pending) => summary = Some(pending),
                            Err(error) => output(&response(&request, Err(error)))?,
                        }
                        None
                    }
                    Some(Ok(request)) if matches!(request["type"].as_str(), Some("fork_at_entry" | "checkout_entry" | "navigate_entry")) => {
                        let result = {
                            let navigation = switch_session_entry(scheduler, model, id, watching, &request);
                            tokio::pin!(navigation);
                            loop {
                                tokio::select! {
                                    biased;
                                    result = &mut interrupt => {
                                        result?;
                                        return Err("interrupted".into());
                                    }
                                    result = &mut navigation => break Ok(result),
                                    received = input.recv(), if request["type"] == "navigate_entry"
                                        && input_open => {
                                        match received {
                                            Some(Ok(abort)) if abort["type"] == "abort" => break Err(abort),
                                            // Accepted requests observe the settled navigation in arrival order.
                                            Some(request) if queued.len() < REQUEST_QUEUE_CAPACITY => {
                                                queued.push_back(request);
                                            }
                                            Some(request) => {
                                                // Keep reading so abort can reach the pending hook.
                                                let rejection = match validate_request(request) {
                                                    Ok(request) => response(&request, Err("Navigation request queue is full".into())),
                                                    Err(error) => response(&Value::Null, Err(error)),
                                                };
                                                output(&rejection)?;
                                            }
                                            None => input_open = false,
                                        }
                                    }
                                }
                            }
                        };
                        match result {
                            Ok(result) => Some((request, result)),
                            Err(abort) => {
                                // Dropping navigation cancels its hook before we reply.
                                output(&response(&request, Err("Branch summary cancelled".into())))?;
                                output(&response(&abort, Ok(None)))?;
                                None
                            }
                        }
                    }
                    Some(request) => {
                        #[cfg(feature = "experimental-compaction-deferred")]
                        if matches!(inputs.deferred, DeferredInputs::WaitingForAdapter) {
                            inputs.prepare(scheduler, id, model)?;
                        }
                        if let Some(next) = respond(scheduler, id, &provider_model, &inputs, &mut active, &mut seen, &mut tools, &mut retries, request, &mut output).await? {
                            watching = next;
                        }
                        None
                    }
                    None => {
                        input_open = false;
                        None
                    }
                }
            }
            result = async { (&mut summary.as_mut().unwrap().task).await }, if summary.is_some() => {
                let pending = summary.take().unwrap();
                let result = result.map_err(|error| error.to_string()).and_then(|(plan, result)| {
                    let (extension, generated) = result?;
                    let draft = scheduler.finish_session_branch_summary_with_accounting(plan, generated, extension)
                        .map_err(|error| error.to_string())?
                        .as_ref().map(session_history::editor_draft);
                    let state = scheduler.conversation(id).map_err(|error| error.to_string())?;
                    session_switch(scheduler, model, state, draft, None)
                });
                Some((pending.request.clone(), result))
            }
            _ = poll.tick(), if watching => {
                watching = advance(scheduler, id, &inputs, &mut active, &mut seen, &mut tools, &mut retries, &mut output).await?;
                #[cfg(feature = "experimental-compaction-deferred")]
                if !watching && matches!(inputs.deferred, DeferredInputs::WaitingForAdapter) {
                    inputs.prepare(scheduler, id, model)?;
                }
                None
            }
        };
        if let Some((request, result)) = switched {
            let result = result.and_then(|switched| {
                let child_tools = if model.has_coding_tools {
                    Some(
                        ToolEvents::new(scheduler, switched.state.id, &switched.state)
                            .map_err(|error| error.to_string())?,
                    )
                } else {
                    None
                };
                if let Some(next_inputs) = switched.inputs {
                    inputs = next_inputs;
                }
                id = switched.state.id;
                provider_model = switched.provider_model;
                seen = settled_submissions(&switched.state);
                tools = child_tools;
                let mut data = json!({
                    "sessionId": id,
                    "sessionName": switched.state.session_name(),
                    "model": {"id": provider_model},
                    "messages": switched.history
                });
                if let Some(draft) = switched.draft {
                    data["editorDraft"] = draft;
                }
                Ok(Some(data))
            });
            output(&response(&request, result))?;
        }
    }
    Ok(())
}

fn settled_submissions(state: &Conversation) -> HashSet<Uuid> {
    state
        .submissions
        .iter()
        .filter(|input| !matches!(input.status, Status::Queued | Status::Running))
        .map(|input| input.id)
        .collect()
}

struct SessionSwitch {
    inputs: Option<RpcInputContext>,
    state: Conversation,
    history: Vec<Value>,
    provider_model: String,
    draft: Option<Value>,
}

type SummaryResult = (
    SessionBranchSummaryPlan,
    Result<(BranchSummaryDecision, Option<GeneratedBranchSummary>), String>,
);

struct PendingSummary {
    request: Value,
    cancellation: CancellationToken,
    task: tokio::task::JoinHandle<SummaryResult>,
}

impl Drop for PendingSummary {
    fn drop(&mut self) {
        self.cancellation.cancel();
        self.task.abort();
    }
}

fn start_summary(
    scheduler: &Scheduler,
    model: &RoutedModel,
    id: Uuid,
    watching: bool,
    request: &Value,
) -> Result<PendingSummary, String> {
    if watching {
        return Err("Wait for the current turn before summarizing the branch".into());
    }
    let plan = scheduler
        .plan_session_branch_summary(id, requested_entry(request)?)
        .map_err(|error| error.to_string())?;
    let name = model
        .provider_model(&plan.config().model)
        .map_err(|error| error.to_string())?
        .to_owned();
    let instructions = request["instructions"].as_str().map(str::to_owned);
    let replace_instructions = request["replaceInstructions"] == true;
    let reserve_tokens = request["reserve_tokens"].as_u64().unwrap_or(16_384);
    let client = model.target().client;
    let cancellation = CancellationToken::new();
    let task_cancellation = cancellation.clone();
    let task = tokio::spawn(async move {
        let result = async {
            let extension = plan
                .before_summary_with_accounting(
                    instructions.as_deref(),
                    replace_instructions,
                    &task_cancellation,
                )
                .await?;
            let decision = &extension.decision;
            let generated = if decision.summary.is_some() {
                None
            } else {
                branch_summary::generate(
                    client,
                    branch_summary::Options {
                        model_name: name,
                        max_output_tokens: plan.config().max_output_tokens,
                        instructions: decision.custom_instructions.clone().or(instructions),
                        replace_instructions: decision
                            .replace_instructions
                            .unwrap_or(replace_instructions),
                        reserve_tokens,
                    },
                    plan.messages(),
                    &task_cancellation,
                )
                .await?
            };
            Ok((extension, generated))
        }
        .await;
        (plan, result)
    });
    Ok(PendingSummary {
        request: request.clone(),
        cancellation,
        task,
    })
}

fn requested_entry(request: &Value) -> Result<Uuid, String> {
    request["entryId"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok())
        .ok_or_else(|| "Invalid session entry ID".into())
}

async fn switch_session_entry(
    scheduler: &mut Scheduler,
    model: &RoutedModel,
    source: Uuid,
    watching: bool,
    request: &Value,
) -> Result<SessionSwitch, String> {
    let current = scheduler
        .conversation(source)
        .map_err(|error| error.to_string())?;
    if watching || current.input_run_active() {
        return Err("Wait for the current turn before changing the session position".into());
    }
    let entry = requested_entry(request)?;
    let (id, draft) = match request["type"].as_str() {
        Some("navigate_entry") => {
            let plan = scheduler
                .plan_session_navigation(source, entry, false)
                .map_err(|error| error.to_string())?;
            let cancel = CancellationToken::new();
            let _cancel_on_exit = cancel.clone().drop_guard();
            let decision = plan
                .before_summary_with_accounting(
                    request["instructions"].as_str(),
                    request["replaceInstructions"] == true,
                    &cancel,
                )
                .await?;
            let draft = scheduler
                .finish_session_branch_summary_with_accounting(plan, None, decision)
                .map_err(|error| error.to_string())?
                .as_ref()
                .map(session_history::editor_draft);
            (source, draft)
        }
        Some("checkout_entry") => {
            scheduler
                .checkout_session_entry(source, entry)
                .map_err(|error| error.to_string())?;
            (source, None)
        }
        _ => (
            scheduler
                .fork_by_entry_id(source, entry)
                .map_err(|error| error.to_string())?,
            None,
        ),
    };
    let (state, next_inputs) = if id == source {
        (
            scheduler
                .conversation(source)
                .map_err(|error| error.to_string())?,
            None,
        )
    } else {
        let mut next_inputs = RpcInputContext::new(model);
        let state = next_inputs
            .prepare(scheduler, id, model)
            .map_err(|error| error.to_string())?;
        (state, Some(next_inputs))
    };
    session_switch(scheduler, model, state, draft, next_inputs)
}

fn session_switch(
    scheduler: &Scheduler,
    model: &RoutedModel,
    state: Conversation,
    draft: Option<Value>,
    inputs: Option<RpcInputContext>,
) -> Result<SessionSwitch, String> {
    let provider_model = model
        .provider_model(&state.config.model)
        .map_err(|error| error.to_string())?
        .to_owned();
    let history = displayed_messages(scheduler, &state).map_err(|error| error.to_string())?;
    Ok(SessionSwitch {
        inputs,
        state,
        history,
        provider_model,
        draft,
    })
}

fn input_reader() -> tokio::sync::mpsc::Receiver<Result<Value, String>> {
    let (sender, receiver) = tokio::sync::mpsc::channel(REQUEST_QUEUE_CAPACITY);
    std::thread::spawn(move || {
        let mut stdin = io::stdin().lock();
        loop {
            let mut line = Vec::new();
            match stdin
                .by_ref()
                .take(MAX_REQUEST_BYTES + 1)
                .read_until(b'\n', &mut line)
            {
                Ok(0) => break,
                Ok(n) if n as u64 > MAX_REQUEST_BYTES => {
                    let _ = sender.blocking_send(Err("RPC request exceeds the size limit".into()));
                    break;
                }
                Ok(_) => {
                    let request = serde_json::from_slice(&line).map_err(|error| error.to_string());
                    if sender.blocking_send(request).is_err() {
                        break;
                    }
                }
                Err(error) => {
                    let _ = sender.blocking_send(Err(error.to_string()));
                    break;
                }
            }
        }
    });
    receiver
}

fn validate_request(request: Result<Value, String>) -> Result<Value, String> {
    request.and_then(|request| {
        if request.is_object() {
            Ok(request)
        } else {
            Err("RPC request must be an object".into())
        }
    })
}

/// A skill or template command as `pi` would send it.
async fn expand(model: &RoutedModel, request: &Value) -> Result<String, String> {
    let text = request["message"].as_str().unwrap_or_default();
    let Some(pi) = model.target().pi else {
        return Ok(text.to_owned());
    };
    let request = pi_rs_coding_agent::model_bridge::Request::Input {
        parts: vec![text.to_owned()],
    };
    pi.prepare(&request, &[])
        .await
        .map_err(|error| error.to_string())
}

fn model_value(model: &str, route: &Route) -> Value {
    json!({"id": model, "provider": route.name(), "api": route.api()})
}

/// Switch an idle conversation to another model and return its name.
async fn set_model(
    scheduler: &mut Scheduler,
    model: &RoutedModel,
    id: Uuid,
    request: &Value,
) -> Result<String, String> {
    let requested = request["modelId"]
        .as_str()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or("set_model needs a modelId")?;
    let state = scheduler
        .conversation(id)
        .map_err(|error| error.to_string())?;
    // Foreground children keep the model they were started with.
    if state
        .extensions
        .contains(&pi_rs_durable::foreground_subagent::extension_name(id))
    {
        return Err("The model cannot change while foreground subagents are enabled".into());
    }
    let (saved, target) = model
        .switched(request["provider"].as_str(), requested)
        .await
        .map_err(|error| error.to_string())?;
    let name = saved
        .strip_suffix(&target.suffix)
        .ok_or("invalid model route")?
        .to_owned();
    if !scheduler
        .set_model(id, saved)
        .map_err(|error| error.to_string())?
    {
        return Err("Wait for the current run to finish before changing the model".into());
    }
    model.select(target);
    Ok(name)
}

#[allow(clippy::too_many_arguments)]
async fn respond(
    scheduler: &mut Scheduler,
    id: Uuid,
    model: &str,
    inputs: &RpcInputContext,
    active: &mut Option<Turn>,
    seen: &mut HashSet<Uuid>,
    tools: &mut Option<ToolEvents>,
    retries: &mut RetryEvents,
    request: Result<Value, String>,
    mut output: impl FnMut(&Value) -> io::Result<()>,
) -> io::Result<Option<bool>> {
    let request = match validate_request(request) {
        Ok(request) => request,
        Err(error) => {
            output(&response(&Value::Null, Err(error)))?;
            return Ok(None);
        }
    };
    let command = request["type"].as_str().unwrap_or_default();
    let mut admitted = false;
    let mut after_abort = None;
    let mut staged_run_start = None;
    let result = match command {
        "prompt" | "steer" | "follow_up" => {
            let state = prepare_input_adapter(scheduler, id, inputs.has_image_adapter)
                .map_err(io::Error::other)?;
            publish_compaction_and_turns(
                scheduler, &state, inputs, active, seen, tools, retries, None, true, None, &mut output,
            )?;
            let idle_queue = command != "prompt" && !state.input_run_active();
            let mut result = submit_input(scheduler, &state, command, &request, false).await;
            if matches!(result, Err(Error::Admission(AdmissionError::Idle)))
                && state.input_run_active()
                && request["images"].as_array().is_some_and(|images| !images.is_empty())
            {
                // The previous run settled during fitting. Publish its result
                // before admission can clear its persisted failure record.
                let settled = prepare_input_adapter(scheduler, id, inputs.has_image_adapter)
                    .map_err(io::Error::other)?;
                publish_compaction_and_turns(
                    scheduler, &settled, inputs, active, seen, tools, retries, None, true, None, &mut output,
                )?;
                result = submit_input(scheduler, &settled, command, &request, true)
                    .await.map(|(id, _)| (id, false));
            }
            result.map_err(|error| error.to_string()).map(|(submission, started)| {
                admitted = !idle_queue;
                if started
                    && !state.has_runnable_input()
                    && state.submissions.iter().any(|input| input.status == Status::Queued)
                {
                    staged_run_start = Some(submission);
                }
                Some(json!({"disposition": if started { "started" } else { "queued" }}))
            })
        },
        #[cfg(feature = "experimental-compaction-deferred")]
        "durable_defer_compaction_input" => match inputs.deferred.authority() {
            Ok(authority) => {
                let result = defer_compaction_input(scheduler, authority, &request).await;
                output(&deferred_input_reply(&request, result))?;
                return Ok(None);
            }
            Err(error) => Err(error.into()),
        },
        #[cfg(feature = "experimental-compaction-deferred")]
        "durable_get_deferred_compaction_status" => (|| {
            let authority = inputs.deferred.authority()?;
            let operation = request["operationId"].as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
                .ok_or("operationId must be a UUID")?;
            let status = scheduler.foreground_compaction_batch_status(authority, operation)
                .map_err(|error| error.to_string())?;
            serde_json::to_value(status).map(Some).map_err(|error| error.to_string())
        })(),
        #[cfg(feature = "experimental-compaction-deferred")]
        "durable_list_detached_compaction_batches" => (|| {
            let authority = inputs.deferred.authority()?;
            let limit = request.get("limit").and_then(Value::as_u64)
                .and_then(|value| usize::try_from(value).ok()).ok_or("limit must be an integer from 1 to 64")?;
            let cursor = match request.get("cursor") {
                None | Some(Value::Null) => None,
                Some(value) => Some(serde_json::from_value(value.clone()).map_err(|_| "invalid detached cursor")?),
            };
            let page = scheduler.foreground_detached_compaction_page(authority, cursor.as_ref(), limit)
                .map_err(|error| error.to_string())?;
            Ok(Some(json!({"operationIds":page.operation_ids, "nextCursor":page.next})))
        })(),
        #[cfg(feature = "experimental-compaction-deferred")]
        "durable_get_detached_compaction_input" => (|| {
            use pi_rs_durable::runtime::DetachedCompactionPayload;
            let authority = inputs.deferred.authority()?;
            let parse = |key: &str| parse_non_nil_uuid(&request[key])
                .ok_or_else(|| format!("{key} must be a non-nil UUID"));
            let operation = parse("operationId")?;
            let submission = parse("submissionId")?;
            let payload = scheduler.foreground_detached_compaction_payload(authority, operation, submission)
                .map_err(|error| error.to_string())?;
            let payload = match payload {
                None => Value::Null,
                Some(DetachedCompactionPayload::Text(content)) => json!({"type":"text", "content":content}),
                Some(DetachedCompactionPayload::Blocks(blocks)) => json!({"type":"blocks", "blocks":blocks}),
                Some(DetachedCompactionPayload::OriginalUnavailable) => json!({"type":"original_unavailable"}),
            };
            Ok(Some(json!({"operationId":operation, "submissionId":submission, "payload":payload})))
        })(),
        #[cfg(feature = "experimental-compaction-deferred")]
        "durable_get_withdrawn_compaction_draft" => (|| {
            let authority = inputs.deferred.authority()?;
            let mut draft = scheduler.deferred_withdrawal_draft(authority)
                .map_err(|error| error.to_string())?;
            let partial = request["partialAcknowledgement"] == true;
            let mut withdrew_parked = false;
            if draft.is_none() && partial && request["recoverNextParked"] == 1 {
                let withdrawal = parse_non_nil_uuid(&request["id"])
                    .ok_or("withdrawal ID must be a non-nil UUID")?;
                draft = scheduler.withdraw_next_parked_compaction_input(authority, withdrawal)
                    .map_err(|error| error.to_string())?;
                withdrew_parked = draft.is_some();
            }
            let mut draft = serde_json::to_value(draft).map_err(|error| error.to_string())?;
            if withdrew_parked {
                seen.extend(parse_non_nil_uuid(&draft["inputs"][0]["submissionId"]));
            }
            if !draft.is_null() && partial {
                draft["partialAcknowledgement"] = json!(true);
            }
            Ok(Some(draft))
        })(),
        #[cfg(feature = "experimental-compaction-deferred")]
        "durable_ack_withdrawn_compaction_draft" | "durable_ack_withdrawn_compaction_input" => (|| {
            let authority = inputs.deferred.authority()?;
            let parse = |key: &str| parse_non_nil_uuid(&request[key])
                .ok_or_else(|| format!("{key} must be a non-nil UUID"));
            let submission = (command == "durable_ack_withdrawn_compaction_input")
                .then(|| parse("submissionId"))
                .transpose()?;
            scheduler.acknowledge_deferred_withdrawal(
                authority, parse("operationId")?, parse("withdrawalId")?, submission,
            ).map_err(|error| error.to_string())?;
            Ok(None)
        })(),
        "durable_compact_with_retry" => {
            let parsed = (|| -> Result<(usize, Option<&str>), String> {
                let keep = match request.get("keepRecentTokens") {
                    None => 0,
                    Some(value) => value.as_u64().and_then(|value| usize::try_from(value).ok())
                        .ok_or("keepRecentTokens must be a nonnegative integer")?,
                };
                let instructions = match request.get("customInstructions") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(value)) => Some(value.as_str()),
                    Some(_) => return Err("customInstructions must be text".into()),
                };
                Ok((keep, instructions))
            })();
            match parsed {
                Err(error) => Err(error),
                Ok((keep, instructions)) => {
                    let state = scheduler.conversation(id).map_err(io::Error::other)?;
                    publish_compaction_and_turns(
                        scheduler, &state, inputs, active, seen, tools, retries, None, true, None, &mut output,
                    )?;
                    #[cfg(feature = "experimental-compaction-deferred")]
                    let result = match &inputs.deferred {
                        DeferredInputs::Ready(authority) => scheduler.request_foreground_manual_compaction(authority, keep, instructions, true),
                        DeferredInputs::WaitingForAdapter => Err(Error::Invalid(DeferredInputs::WAITING.into())),
                        DeferredInputs::RouteUnavailable
                            if state.input_run_active() || state.retryable_manual_compaction().is_some() =>
                        {
                            Err(Error::Invalid(DeferredInputs::UNAVAILABLE.into()))
                        }
                        DeferredInputs::Disabled | DeferredInputs::RouteUnavailable => {
                            scheduler.request_manual_compaction_with_provider_retry(id, keep, instructions)
                        }
                    };
                    #[cfg(not(feature = "experimental-compaction-deferred"))]
                    let result = scheduler.request_manual_compaction_with_provider_retry(id, keep, instructions);
                    match result {
                        Ok(operation) => {
                            if retries.compaction.is_some() {
                                // Admission (including a no-op) required idle. Re-read the
                                // old outcome in case it settled during admission.
                                let settled = scheduler.conversation(id).map_err(io::Error::other)?;
                                publish_compaction_end(scheduler, inputs, &mut retries.compaction, &settled, true, None, &mut output)?;
                            }
                            retries.compaction = operation.map(ActiveCompaction::new);
                            admitted = operation.is_some();
                            let data = json!({"operationId":operation});
                            #[cfg(feature = "experimental-compaction-deferred")]
                            let data = if operation.is_some() && matches!(inputs.deferred, DeferredInputs::Ready(_)) {
                                json!({"operationId":operation,"deferredInputAdmission":true,"withdrawalRecovery":1,"parkedRecovery":1})
                            } else {
                                data
                            };
                            Ok(Some(data))
                        }
                        Err(error) => Err(error.to_string()),
                    }
                }
            }
        },
        "durable_cancel_compaction" => {
            let operation = request["operationId"].as_str().and_then(|value| Uuid::parse_str(value).ok());
            match operation {
                Some(operation) => scheduler.cancel_waiting_manual_compaction(id, operation).await
                    .map(|cancelled| Some(json!({"cancelled":cancelled})))
                    .map_err(|error| error.to_string()),
                None => Err("operationId must be a UUID".into()),
            }
        },
        "clear_queue" => clear_queue(scheduler, id, inputs, seen, &request).map(Some),
        "set_steering_mode" | "set_follow_up_mode" => {
            set_queue_mode(scheduler, id, command, &request)
        }
        "abort" => {
            #[cfg(feature = "experimental-compaction-deferred")]
            let parked = if request["restoreQueue"] == true && request["recoverParkedDeferred"] == 1 {
                let withdrawal = parse_non_nil_uuid(&request["id"]);
                match (inputs.deferred.authority(), withdrawal) {
                    (Ok(authority), Some(withdrawal)) => {
                        let state = scheduler.conversation(id).map_err(io::Error::other)?;
                        state.active_deferred_compaction_operation().map(|operation| {
                            (authority, operation, withdrawal)
                        })
                    }
                    _ => {
                        output(&response(&request, Err("Parked recovery requires opt-in and a non-nil withdrawal ID".into())))?;
                        return Ok(None);
                    }
                }
            } else {
                None
            };
            match scheduler.abort(id) {
                Ok(()) => {
                    let settled = scheduler.wait(id).await;
                    let state = scheduler.conversation(id).map_err(io::Error::other)?;
                    publish_compaction_and_turns(
                        scheduler, &state, inputs, active, seen, tools, retries, None, false,
                        settled.as_ref().err().map(ToString::to_string), &mut output,
                    )?;
                    if settled.is_ok() {
                        // The terminal events have already been published. A navigation
                        // request can arrive before the next polling tick.
                        after_abort =
                            Some(state.has_runnable_input() || retries.compaction.is_some());
                    }
                    settled.and_then(|_| {
                        if request["restoreQueue"] == true {
                            // RPC inputs survive abort. Once the scheduler is stopped,
                            // the same RPC handler can withdraw them before another admission.
                            #[cfg(feature = "experimental-compaction-deferred")]
                            if let Some((authority, operation, withdrawal)) = parked {
                                return recover_parked_queue(
                                    scheduler, authority, Some(operation), withdrawal,
                                    request.get("draftRequestSize"), seen,
                                ).map(Some);
                            }
                            let withdrawn = scheduler.clear_ordinary_input_queue(id)?;
                            Ok(Some(queue_response(withdrawn, seen, true)))
                        } else {
                            Ok(None)
                        }
                    }).map_err(|error| error.to_string())
                }
                Err(error) => Err(error.to_string()),
            }
        },
        "set_session_name" => match request["name"].as_str().map(pi_rs_core::sanitize_session_name) {
            Some(name) if !name.is_empty() => scheduler
                .set_session_name(id, &name)
                .map(|_| None)
                .map_err(|error| error.to_string()),
            _ => Err("Session name cannot be empty".into()),
        },
        "get_state" => scheduler.conversation(id).map(|state| {
            let operation = state.retryable_manual_compaction();
            let mut data = json!({
                "sessionId": id,
                "model": model_value(model, &inputs.provider),
                "isStreaming": state.input_run_active(),
                "isCompacting": operation.is_some(),
                "durableCompaction": {"version": 1, "operationId": operation, "cancelWaiting": true},
                "steeringMode": state.queue_modes.steering_mode,
                "durableAbortRestore": 1,
                "durableAbortRestorePreservesActivated": 1,
                "durableClearQueuePreservesActivated": 1,
                "followUpMode": state.queue_modes.follow_up_mode,
                "durablePendingInputs": 1,
                "messageCount": messages(&state).len(),
                "pendingMessageCount": state.submissions.iter().filter(|s| matches!(s.status, Status::Queued)).count()
            });
            #[cfg(feature = "experimental-compaction-deferred")]
            if let DeferredInputs::Ready(authority) = &inputs.deferred {
                data["durableDeferredCompactionInputs"] = json!({
                    "version": 1, "operationId": state.deferred_input_compaction(),
                    "statusQuery": true, "terminalStatus": true, "detachedRecovery": true,
                    "withdrawalRecovery": 1, "parkedRecovery": 1,
                    "parkedInputs": state.parked_deferred_compaction_operation().is_some(),
                    "withdrawalDraftPending": scheduler.has_deferred_withdrawal_draft(authority).unwrap_or(false),
                });
            }
            if let Some(name) = state.session_name() {
                data["sessionName"] = json!(name);
            }
            if let Some(backoff) = state.model_retry_status() {
                data["durableModelRetry"] = retry_window(backoff);
                retries.model.snapshot_waiting = true;
            }
            if let Some(backoff) = state.compaction_retry_status() {
                data["durableCompactionRetry"] = retry_window(backoff);
                if let Some(tracked) = retries.compaction.as_mut()
                    && Some(tracked.operation) == operation
                {
                    tracked.retry.snapshot_waiting = true;
                }
            }
            Some(data)
        }).map_err(|error| error.to_string()),
        "durable_get_pending_inputs" => pending_inputs::snapshot(scheduler, id, inputs)
            .map(Some)
            .map_err(|error| error.to_string()),
        "list_foreground_subagents" => scheduler.foreground_subagent_ids(id)
            .map(|children| Some(json!({"sessionId": id, "conversationIds": children})))
            .map_err(|error| error.to_string()),
        "get_foreground_subagent" => foreground_subagent_view(scheduler, id, &request).map(Some),
        "get_last_assistant_text" => scheduler.conversation(id).map(|state| {
            // The last partial was already emitted on this RPC stream. Check that
            // its request still owns the active attempt before returning it.
            let live = active.as_ref()
                .filter(|turn| turn.assistant_open && turn.attempt.is_some()
                    && state.copyable_model_request_id(turn.submission) == turn.attempt)
                .map(|turn| pi_rs_core::trim_ecmascript_whitespace(&turn.partial))
                .filter(|text| !text.is_empty());
            Some(live.or_else(|| state.latest_proven_interrupted_text())
                .or_else(|| last_assistant_text(&state.messages))
                .map_or_else(|| json!({}), |text| json!({"text": text})))
        }).map_err(|error| error.to_string()),
        "get_entries" => session_history::snapshot(scheduler, id)
            .and_then(|tree| tree.entries_after(request.get("since")))
            .map(Some),
        "get_messages" => scheduler.conversation(id).and_then(|state| {
            let pending_visible_inputs: Vec<_> = state.submissions.iter()
                .filter(|input| input.kind.is_input() && input.status != Status::Queued && !seen.contains(&input.id))
                .map(|input| input.id).collect();
            let pending_visible_answers: HashSet<_> = state.submissions.iter()
                .filter(|input| matches!(input.status, Status::Done { .. }) && (!seen.contains(&input.id) || active.as_ref().is_some_and(|turn| turn.submission == input.id)))
                .filter_map(|input| state.answer_id(input.id)).collect();
            let mut data = json!({"messages":displayed_messages(scheduler, &state)?, "durableUserEventWatermark": USER_EVENT_SEQUENCE.load(Ordering::Relaxed), "durableAssistantEventWatermark": ASSISTANT_EVENT_SEQUENCE.load(Ordering::Relaxed), "durablePendingVisibleInputIds":pending_visible_inputs,"durablePendingVisibleAnswerIds":pending_visible_answers});
            if request["includeNative"] == true {
                data["nativeMessages"] = json!(state.messages);
            }
            Ok(Some(data))
        }).map_err(|error| error.to_string()),
        "set_session_label" => (|| {
            let target = request["target"].as_str().and_then(|id| Uuid::parse_str(id).ok())
                .ok_or("Invalid entry ID for labeling")?;
            let label = match request.get("label") {
                Some(Value::String(label)) => Some(label.as_str()),
                None | Some(Value::Null) => None,
                _ => return Err("Label must be text".into()),
            };
            scheduler.set_session_label(id, target, label).map_err(|error| error.to_string())?;
            session_history::snapshot(scheduler, id)
                .and_then(|tree| tree.entries_after(None))
                .map(Some)
        })(),
        _ => Err("unsupported durable RPC command".into()),
    };
    output(&response(&request, result))?;
    if let Some(submission) = staged_run_start {
        // Idle staged inputs precede the new prompt in admission order, but the
        // prompt plays first. Open its event stream before polling both results.
        let state = scheduler.conversation(id).map_err(io::Error::other)?;
        if active.is_none()
            && let Some(input) = state
                .submissions
                .iter()
                .find(|input| input.id == submission && input.status != Status::Queued)
        {
            publish_compaction_end(
                scheduler,
                inputs,
                &mut retries.compaction,
                &state,
                false,
                None,
                &mut output,
            )?;
            seen.insert(submission);
            *active = Some(Turn::start(input, &mut output)?);
        }
    }
    Ok(after_abort.or(admitted.then_some(true)))
}

#[cfg(feature = "experimental-compaction-deferred")]
fn parse_non_nil_uuid(value: &Value) -> Option<Uuid> {
    value
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok())
        .filter(|id| !id.is_nil())
}

fn clear_queue(
    scheduler: &mut Scheduler,
    id: Uuid,
    _inputs: &RpcInputContext,
    seen: &mut HashSet<Uuid>,
    request: &Value,
) -> Result<Value, String> {
    let include_content = request["includeContent"] == true;
    #[cfg(feature = "experimental-compaction-deferred")]
    if request["recoverParkedDeferred"] == 1 {
        if !include_content || request.get("deferredCompaction").is_some() {
            return Err(
                "Parked recovery requires content and a separate request from pending withdrawal"
                    .into(),
            );
        }
        let authority = _inputs.deferred.authority()?;
        let withdrawal =
            parse_non_nil_uuid(&request["id"]).ok_or("withdrawal id must be a non-nil UUID")?;
        return recover_parked_queue(
            scheduler,
            authority,
            None,
            withdrawal,
            request.get("draftRequestSize"),
            seen,
        )
        .map_err(|error| error.to_string());
    }
    #[cfg(feature = "experimental-compaction-deferred")]
    if let Some(scope) = request.get("deferredCompaction") {
        let authority = _inputs.deferred.authority()?;
        let operation = parse_non_nil_uuid(&scope["operationId"])
            .ok_or("operationId must be a non-nil UUID")?;
        let ids = scope["submissionIds"]
            .as_array()
            .and_then(|ids| {
                ids.iter()
                    .map(parse_non_nil_uuid)
                    .collect::<Option<HashSet<_>>>()
            })
            .ok_or("submissionIds must be an array of non-nil UUIDs")?;
        let withdrawal = match scope.get("retainForRecovery") {
            None => None,
            Some(version) if version == 1 => Some(
                parse_non_nil_uuid(&request["id"]).ok_or("withdrawal id must be a non-nil UUID")?,
            ),
            Some(_) => return Err("unsupported withdrawal recovery version".into()),
        };
        let (ordinary, deferred) = scheduler
            .clear_input_queue_with_pending_compaction_recovery_checked(
                authority,
                operation,
                &ids,
                withdrawal,
                |ordinary, draft| {
                    let size = scope.get("draftRequestSize");
                    if size.is_none() && withdrawal.is_none() {
                        return Ok(());
                    }
                    // The scoped client's size already includes its deferred drafts.
                    check_withdrawal_request_size(
                        size,
                        operation,
                        ordinary,
                        draft.filter(|_| size.is_none()),
                    )
                },
            )
            .map_err(|error| error.to_string())?;
        let saved_draft = withdrawal.filter(|_| !ordinary.is_empty() || !deferred.is_empty());
        let mut response = queue_response(ordinary, seen, include_content);
        let mut scope = json!({"operationId":operation, "submissionIds":deferred});
        if let Some(withdrawal) = saved_draft {
            scope["withdrawalId"] = json!(withdrawal);
        }
        response["deferredCompaction"] = scope;
        return Ok(response);
    }
    scheduler
        .clear_ordinary_input_queue(id)
        .map(|withdrawn| queue_response(withdrawn, seen, include_content))
        .map_err(|error| error.to_string())
}

#[cfg(feature = "experimental-compaction-deferred")]
fn recover_parked_queue(
    scheduler: &mut Scheduler,
    authority: &pi_rs_durable::runtime::DeferredCompactionAuthority,
    operation: Option<Uuid>,
    withdrawal: Uuid,
    draft_size: Option<&Value>,
    seen: &mut HashSet<Uuid>,
) -> Result<Value, Error> {
    let (ordinary, parked) = scheduler.clear_input_queue_with_parked_compaction_recovery_checked(
        authority,
        operation,
        withdrawal,
        |ordinary, draft| {
            if let Some(draft) = draft {
                check_withdrawal_request_size(
                    draft_size,
                    operation.unwrap_or(Uuid::nil()),
                    ordinary,
                    Some(draft),
                )?;
            }
            Ok(())
        },
    )?;
    let mut data = queue_response(ordinary, seen, true);
    if let Some(parked) = parked {
        let mut saved = serde_json::to_value(parked)?;
        let inputs = saved["inputs"]
            .as_array_mut()
            .expect("serialized withdrawal inputs");
        for input in inputs.drain(..) {
            seen.extend(parse_non_nil_uuid(&input["submissionId"]));
            let (mode, field) = if input["followUp"] == true {
                ("followUp", "followUp")
            } else {
                ("steer", "steering")
            };
            let text = input["content"][0]["text"].as_str().unwrap_or_default();
            data[field]
                .as_array_mut()
                .expect("queue response text")
                .push(json!(text));
            data["inputs"]
                .as_array_mut()
                .expect("queue response inputs")
                .push(json!({
                    "role": "user", "content": input["content"], "inputMode": mode,
                }));
        }
        data["parkedWithdrawal"] = json!({
            "sessionId": saved["conversationId"],
            "operationId": saved["operationId"],
            "withdrawalId": saved["withdrawalId"],
        });
    }
    Ok(data)
}

#[cfg(feature = "experimental-compaction-deferred")]
fn check_withdrawal_request_size(
    size: Option<&Value>,
    operation: Uuid,
    ordinary: &[pi_rs_durable::runtime::WithdrawnInput],
    draft: Option<&pi_rs_durable::runtime::DeferredWithdrawalDraft>,
) -> Result<(), Error> {
    let (mut bytes, mut has_text, mut has_images) = if let Some(size) = size {
        let invalid = || Error::Invalid("invalid withdrawal draft request size".into());
        (
            size["bytes"]
                .as_u64()
                .filter(|bytes| *bytes > 0)
                .ok_or_else(invalid)?,
            size["hasText"].as_bool().ok_or_else(invalid)?,
            size["hasImages"].as_bool().ok_or_else(invalid)?,
        )
    } else {
        // Older clients omit the editor size. Measure the saved inputs using an
        // empty editor and the longest submit envelope, including its newline.
        let request = json!({
            "type":"durable_defer_compaction_input","id":Uuid::nil(),
            "operationId":operation,"submissionId":Uuid::nil(),
            "message":"","images":[],"streamingBehavior":"followUp"
        });
        (serde_json::to_vec(&request)?.len() as u64 + 1, false, false)
    };
    let oversized = || {
        Error::Invalid(
            "Restoring queued inputs would exceed the 4 MiB RPC limit. The queue and draft were preserved."
                .into(),
        )
    };
    if bytes > MAX_REQUEST_BYTES {
        return Err(oversized());
    }
    let mut add_blocks = |blocks: &[Value]| -> Result<(), Error> {
        let text = blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if !text.is_empty() && (size.is_none() || !text.trim().is_empty()) {
            // Subtract the two quotes and count the escaped draft separator.
            bytes += (serde_json::to_vec(&text)?.len() - 2) as u64;
            if has_text {
                bytes += 4;
            }
            has_text = true;
        }
        for block in blocks.iter().filter(|block| block["type"] == "image") {
            if let (Some(mime_type), Some(data)) =
                (block["mimeType"].as_str(), block["data"].as_str())
            {
                let image = json!({"type":"image","mimeType":mime_type,"data":data});
                bytes += serde_json::to_vec(&image)?.len() as u64 + u64::from(has_images);
                has_images = true;
            }
        }
        if bytes > MAX_REQUEST_BYTES {
            return Err(oversized());
        }
        Ok(())
    };
    if let Some(draft) = draft {
        for blocks in draft.input_blocks() {
            add_blocks(blocks)?;
        }
    }
    for input in ordinary {
        let message = submission_message(&input.submission);
        if let Some(blocks) = message["content"].as_array() {
            add_blocks(blocks)?;
        }
    }
    Ok(())
}

fn queue_response(
    withdrawn: Vec<pi_rs_durable::runtime::WithdrawnInput>,
    seen: &mut HashSet<Uuid>,
    include_content: bool,
) -> Value {
    let (mut steering, mut follow_up) = (Vec::new(), Vec::new());
    let mut inputs = Vec::new();
    for input in withdrawn {
        seen.insert(input.submission.id);
        let (queue, mode) = match input.mode {
            InputMode::Steer => (&mut steering, "steer"),
            InputMode::FollowUp => (&mut follow_up, "followUp"),
        };
        if include_content {
            let mut message = submission_message(&input.submission);
            message["inputMode"] = json!(mode);
            inputs.push(message);
        }
        let text = input
            .submission
            .input_blocks
            .as_ref()
            .and_then(|value| value.blocks.first())
            .and_then(|block| block["text"].as_str())
            .map(str::to_owned)
            .unwrap_or(input.submission.content);
        queue.push(text);
    }
    let mut result = json!({"steering": steering, "followUp": follow_up});
    if include_content {
        result["inputs"] = json!(inputs);
    }
    result
}

fn prepare_input_adapter(
    scheduler: &mut Scheduler,
    id: Uuid,
    has_image_adapter: bool,
) -> Result<Conversation, Error> {
    let state = scheduler.conversation(id)?;
    if has_image_adapter
        && state.provider_adapter.is_none()
        && !state.input_run_active()
        && state.retryable_manual_compaction().is_none()
    {
        scheduler.select_provider_adapter(id, true)?;
        return scheduler.conversation(id);
    }
    Ok(state)
}

async fn submit_input(
    scheduler: &mut Scheduler,
    state: &Conversation,
    command: &str,
    request: &Value,
    continue_after_settlement: bool,
) -> Result<(Uuid, bool), Error> {
    let input_entry = request
        .get("durableInputEntry")
        .map(|value| {
            serde_json::from_value::<pi_rs_durable::input_entry::InputEntry>(value.clone())
                .map_err(|error| Error::Invalid(format!("invalid durableInputEntry: {error}")))
        })
        .transpose()?;
    if let Some(entry) = &input_entry {
        entry
            .validate()
            .map_err(|error| Error::Invalid(error.to_string()))?;
    }
    let (message, attachments) = rpc_input_content(request)?;
    let behavior = match (command, request.get("streamingBehavior")) {
        ("steer", _) => Some(InputMode::Steer),
        ("follow_up", _) => Some(InputMode::FollowUp),
        (_, None) => None,
        (_, Some(value)) if value == "steer" => Some(InputMode::Steer),
        (_, Some(value)) if value == "followUp" => Some(InputMode::FollowUp),
        _ => {
            return Err(Error::Invalid(
                "streamingBehavior must be steer or followUp".into(),
            ));
        }
    };
    let running = state.input_run_active();
    let queued = command != "prompt" || running;
    let hold = command != "prompt" && !running && !continue_after_settlement;
    if queued && behavior.is_none() {
        return Err(Error::Invalid(
            "a running prompt needs streamingBehavior".into(),
        ));
    }
    let options = AdmissionOptions {
        mode: behavior.unwrap_or(InputMode::FollowUp),
        reject_when_busy: !queued,
        reject_when_idle: queued && !continue_after_settlement,
        on_abort: OnAbort::Keep,
    };
    let submission = if attachments.is_empty() {
        match (hold, input_entry) {
            (true, Some(entry)) => {
                scheduler.stage_input_with_entry(state.id, message.to_owned(), options.mode, entry)
            }
            (true, None) => scheduler.stage_input(state.id, message.to_owned(), options.mode),
            (false, Some(entry)) => {
                scheduler.submit_with_entry(state.id, None, message.to_owned(), options, entry)
            }
            (false, None) => {
                scheduler.submit_with_options(state.id, None, message.to_owned(), options)
            }
        }
    } else {
        let blocks = input_blocks(message, attachments)?;
        let admission = UserImageAdmission::new(Arc::new(BuiltinImageProcessor));
        let cancel = CancellationToken::default();
        let fitted = match (hold, input_entry) {
            (true, Some(entry)) => {
                scheduler
                    .stage_fitted_user_blocks_with_entry(
                        state.id,
                        blocks,
                        &admission,
                        options.mode,
                        entry,
                        &cancel,
                    )
                    .await
            }
            (true, None) => {
                scheduler
                    .stage_fitted_user_blocks(state.id, blocks, &admission, options.mode, &cancel)
                    .await
            }
            (false, Some(entry)) => {
                scheduler
                    .submit_fitted_user_blocks_with_entry(
                        state.id, None, blocks, &admission, options, entry, &cancel,
                    )
                    .await
            }
            (false, None) => {
                scheduler
                    .submit_fitted_user_blocks_with_options(
                        state.id, None, blocks, &admission, options, &cancel,
                    )
                    .await
            }
        };
        fitted.map(|input| input.submission_id)
    };
    submission.map(|id| (id, !queued))
}

fn rpc_input_content(request: &Value) -> Result<(&str, &[Value]), Error> {
    let attachments = match request.get("images") {
        Some(value) => value
            .as_array()
            .ok_or_else(|| Error::Invalid("images must be an array".into()))?
            .as_slice(),
        None => &[],
    };
    let message = request["message"]
        .as_str()
        .ok_or_else(|| Error::Invalid("input message must be text".into()))?;
    Ok((message, attachments))
}

fn input_blocks(message: &str, attachments: &[Value]) -> Result<Vec<Value>, Error> {
    if attachments.iter().any(|image| {
        image["type"] != "image" || !image["data"].is_string() || !image["mimeType"].is_string()
    }) {
        return Err(Error::Invalid(
            "images must contain image blocks with data and mimeType".into(),
        ));
    }
    let mut blocks = vec![json!({"type": "text", "text": message})];
    blocks.extend_from_slice(attachments);
    Ok(blocks)
}

#[cfg(feature = "experimental-compaction-deferred")]
async fn defer_compaction_input(
    scheduler: &mut Scheduler,
    authority: &pi_rs_durable::runtime::DeferredCompactionAuthority,
    request: &Value,
) -> Result<Value, Error> {
    let uuid = |key: &str| {
        request[key]
            .as_str()
            .and_then(|value| Uuid::parse_str(value).ok())
            .filter(|id| !id.is_nil())
            .ok_or_else(|| Error::Invalid(format!("{key} must be a non-nil UUID")))
    };
    let operation = uuid("operationId")?;
    let submission = uuid("submissionId")?;
    let mode = match request.get("streamingBehavior") {
        None => InputMode::FollowUp,
        Some(value) if value == "steer" => InputMode::Steer,
        Some(value) if value == "followUp" => InputMode::FollowUp,
        _ => {
            return Err(Error::Invalid(
                "streamingBehavior must be steer or followUp".into(),
            ));
        }
    };
    let (message, attachments) = rpc_input_content(request)?;
    let notes = if attachments.is_empty() {
        scheduler.stage_foreground_compaction_input(
            authority,
            operation,
            submission,
            message.into(),
            mode,
        )?;
        Vec::new()
    } else {
        let blocks = input_blocks(message, attachments)?;
        scheduler
            .stage_fitted_foreground_compaction_input(
                authority,
                operation,
                submission,
                blocks,
                &UserImageAdmission::new(Arc::new(BuiltinImageProcessor)),
                mode,
                &CancellationToken::default(),
            )
            .await?
            .notes
    };
    Ok(json!({"submissionId": submission, "disposition": "deferred", "imageNotes": notes}))
}

fn set_queue_mode(
    scheduler: &mut Scheduler,
    id: Uuid,
    command: &str,
    request: &Value,
) -> Result<Option<Value>, String> {
    let mode = match request["mode"].as_str() {
        Some("all") => QueueMode::All,
        Some("one-at-a-time") => QueueMode::OneAtATime,
        _ => return Err("mode must be all or one-at-a-time".into()),
    };
    let mut modes = scheduler
        .conversation(id)
        .map_err(|e| e.to_string())?
        .queue_modes;
    if command == "set_steering_mode" {
        modes.steering_mode = mode;
    } else {
        modes.follow_up_mode = mode;
    }
    scheduler
        .set_queue_modes(id, modes)
        .map_err(|e| e.to_string())?;
    Ok(None)
}

mod pending_inputs;

fn foreground_subagent_view(
    scheduler: &Scheduler,
    parent: Uuid,
    request: &Value,
) -> Result<Value, String> {
    let child = request["conversationId"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok())
        .ok_or("conversationId must be a UUID")?;
    let limit = NonZeroUsize::new(32).expect("nonzero transcript read limit");
    let child_view = scheduler
        .foreground_subagent_display_view(parent, child, limit)
        .map_err(|error| error.to_string())?;
    let metadata_by_block: HashMap<_, _> = child_view
        .state
        .tool_results
        .iter()
        .filter_map(|result| result.content_block_id.map(|id| (id, result)))
        .collect();
    let mut entry_blocks = child_view.entry_blocks;
    let messages: Vec<_> = child_view
        .entries
        .into_iter()
        .enumerate()
        .rev()
        .map(|(index, message)| {
            let mut message = json!(message);
            if let Some(binding) = entry_blocks.remove(&index) {
                let result = metadata_by_block.get(&binding.message_id).copied();
                foreground_bound_blocks(&mut message, binding.blocks, result);
            }
            message
        })
        .collect();
    let active_tool = child_view.state.running_tool_call();
    Ok(json!({
        "conversationId": child,
        "messages": messages,
        "live": child_view.live,
        "isRunning": child_view.state.has_runnable_input(),
        "activeTool": active_tool.map(|call| call.name.as_str()),
        "activeToolCallId": active_tool.map(|call| call.id.as_str()),
        "toolProgress": child_view.tool_progress,
    }))
}

#[cfg(feature = "experimental-compaction-deferred")]
fn deferred_input_reply(request: &Value, result: Result<Value, Error>) -> Value {
    // Validation and interrupted fitting stop before writing a receipt. Storage
    // errors can leave the receipt transaction's outcome unknown.
    let rejected = matches!(&result, Err(Error::Invalid(_) | Error::Interrupted));
    let mut reply = response(request, result.map(Some).map_err(|error| error.to_string()));
    if rejected {
        reply["data"] = json!({
            "disposition": "rejected",
            "operationId": request["operationId"],
            "submissionId": request["submissionId"],
        });
    }
    reply
}

fn foreground_bound_blocks(
    message: &mut Value,
    mut blocks: Vec<Value>,
    result: Option<&ToolResultMetadata>,
) {
    let saved_type = message["is_structured"].as_bool();
    let has_native_images = blocks.iter().any(|block| block["type"] == "image");
    if (saved_type.is_none() || (saved_type == Some(true) && has_native_images))
        && let Some(result) = result.filter(|result| !result.metadata_truncated)
    {
        // Older publications could keep a rich envelope ahead of a hook's
        // native image. Match this occurrence's metadata to distinguish it from a quote.
        let verified_text = result
            .structured_output
            .as_ref()
            .filter(|_| !result.redacted)
            .and_then(|data| {
                let first = blocks.first().filter(|block| block["type"] == "text")?;
                let text = first["text"].as_str()?;
                let envelope = json!({"data": data, "attachments": result.attachments}).to_string();
                text.strip_prefix(envelope.as_str())
                    .and_then(pi_rs_core::tool_output_note)
                    .map(|_| text)
            });
        if saved_type.is_none() {
            message["is_structured"] = json!(verified_text.is_some());
        }
        if has_native_images
            && let Some(text) = verified_text
            && blocks[0].as_object().is_some_and(|block| block.len() == 2)
            && let Some(projected) = pi_rs_core::project_tool_output_images(text, Some(true))
        {
            blocks.splice(..1, projected.blocks);
        }
    }
    message["contentBlocks"] = Value::Array(blocks);
}

#[cfg(test)]
mod foreground_block_tests {
    use super::*;

    #[test]
    fn foreground_restores_a_saved_envelope_before_an_appended_image() {
        let image = json!({"type":"image","mimeType":"image/png","data":"aGk="});
        let appended = json!({"type":"image","mimeType":"image/png","data":"AA=="});
        let mut envelope = json!({
            "data":{"content":[image]},
            "attachments":[{"id":"asset","media_type":"image/png"}]
        });
        let metadata: ToolResultMetadata = serde_json::from_value(json!({
            "operation_id": Uuid::new_v4(),
            "call_id": "read-1",
            "tool": "read",
            "is_error": false,
            "structured_output": envelope["data"],
            "attachments": envelope["attachments"]
        }))
        .unwrap();
        let note = "[warn] saved result";
        let text = format!("{envelope}\r\n{note}");
        let saved = vec![json!({"type":"text","text":text}), appended.clone()];
        envelope["data"]["content"][0]["data"] = json!("[image attached]");

        let mut message = json!({"role":"tool","is_structured":true});
        foreground_bound_blocks(&mut message, saved.clone(), Some(&metadata));
        assert_eq!(
            message["contentBlocks"],
            json!([
                {"type":"text","text":envelope.to_string()},
                image,
                {"type":"text","text":note},
                appended
            ])
        );

        let mut other_metadata = metadata.clone();
        other_metadata.structured_output = Some(json!({"content":[saved[0], appended]}));
        for result in [Some(&other_metadata), None] {
            let mut message = json!({"role":"tool","is_structured":true});
            foreground_bound_blocks(&mut message, saved.clone(), result);
            assert_eq!(message["contentBlocks"], json!(saved));
        }
        let mut message = json!({"role":"tool","is_structured":false});
        foreground_bound_blocks(&mut message, saved.clone(), Some(&metadata));
        assert_eq!(message["contentBlocks"], json!(saved));
    }
}

fn response(request: &Value, result: Result<Option<Value>, String>) -> Value {
    let mut reply = json!({"type":"response","success":result.is_ok()});
    if let Some(command) = request.get("type") {
        reply["command"] = command.clone();
    }
    if let Some(id) = request.get("id") {
        reply["id"] = id.clone();
    }
    match result {
        Ok(Some(data)) => reply["data"] = data,
        Err(error) => reply["error"] = json!(error),
        Ok(None) => {}
    }
    reply
}

#[allow(clippy::too_many_arguments)]
async fn advance(
    scheduler: &mut Scheduler,
    id: Uuid,
    inputs: &RpcInputContext,
    active: &mut Option<Turn>,
    seen: &mut HashSet<Uuid>,
    tools: &mut Option<ToolEvents>,
    retries: &mut RetryEvents,
    output: impl FnMut(&Value) -> io::Result<()>,
) -> Result<bool, Box<dyn std::error::Error>> {
    let running = scheduler
        .worker_activity()
        .snapshot()
        .iter()
        .any(|worker| worker.kind == WorkerKind::Conversation && worker.id == id);
    let failure = if running {
        None
    } else {
        scheduler
            .wait(id)
            .await
            .err()
            .map(|error| error.to_string())
    };
    let mut view = scheduler.view_status(id)?;
    let tool_attempt = view.state.tool_attempt();
    let state = if tools.is_some() {
        let state = scheduler.conversation(id)?;
        let model_request = |state: &Conversation| {
            state
                .submissions
                .iter()
                .find_map(|input| state.model_request_id(input.id))
        };
        if model_request(&state) != model_request(&view.state) {
            view.live = None;
        }
        if state.tool_attempt() != view.state.tool_attempt() {
            view.foreground_subagents.clear();
        }
        state
    } else {
        view.state.clone()
    };
    publish_compaction_and_turns(
        scheduler,
        &state,
        inputs,
        active,
        seen,
        tools,
        retries,
        Some(&view),
        running,
        failure,
        output,
    )?;
    if let Some(tools) = tools {
        tools.publish_progress(&state, tool_attempt, view.tool_progress.as_ref())?;
    }
    Ok(running)
}

#[allow(clippy::too_many_arguments)]
fn publish_compaction_and_turns(
    scheduler: &Scheduler,
    state: &Conversation,
    inputs: &RpcInputContext,
    active: &mut Option<Turn>,
    seen: &mut HashSet<Uuid>,
    tools: &mut Option<ToolEvents>,
    retries: &mut RetryEvents,
    view: Option<&ConversationStatusView>,
    running: bool,
    failure: Option<String>,
    mut output: impl FnMut(&Value) -> io::Result<()>,
) -> io::Result<()> {
    // A compaction can settle and activate deferred input in the same commit.
    publish_compaction_end(
        scheduler,
        inputs,
        &mut retries.compaction,
        state,
        !running,
        failure.as_deref(),
        &mut output,
    )?;
    if view.is_some()
        && let Some(tracked) = retries.compaction.as_mut()
    {
        tracked.publish_retry(state.compaction_retry_status(), &mut output)?;
    }
    loop {
        if active.is_none() {
            let Some(input) = state.submissions.iter().find(|input| {
                !seen.contains(&input.id)
                    && match input.status {
                        Status::Running | Status::Done { .. } => true,
                        Status::Unanswered { .. } => state
                            .run_failure
                            .as_ref()
                            .is_some_and(|failed| failed.inputs.contains(&input.id)),
                        Status::Queued => false,
                    }
            }) else {
                if state.model_retry_status().is_none() {
                    retries.publish_model(None, &mut output)?;
                }
                return Ok(());
            };
            let input = if input.status == Status::Running {
                state
                    .running_submission()
                    .filter(|primary| !seen.contains(&primary.id))
                    .unwrap_or(input)
            } else {
                input
            };
            seen.insert(input.id);
            *active = Some(Turn::start(input, &mut output)?);
        }
        let turn = active.as_mut().unwrap();
        let status = &state
            .submissions
            .iter()
            .find(|input| input.id == turn.submission)
            .ok_or_else(|| io::Error::other("active RPC input disappeared"))?
            .status;
        turn.emit_joined_inputs(state, seen, status, &mut output)?;
        if let Some(tools) = tools {
            tools.publish(scheduler, state, turn)?;
        }
        if running && !matches!(status, Status::Done { .. } | Status::Unanswered { .. }) {
            if let Some(view) = view {
                turn.update_foreground_subagents(view.foreground_subagents.clone())?;
            }
            turn.emit_retried_attempts(state)?;
            retries.publish_model(state.model_retry_status(), &mut output)?;
            if let Some(request_id) = state.model_request_id(turn.submission)
                && let Some(progress::State::Running(partial)) =
                    view.and_then(|view| view.live.as_ref())
            {
                turn.begin_attempt(Some(request_id))?;
                turn.update(&partial.text)?;
            }
            return Ok(());
        }
        if let Some(tools) = tools {
            tools.finish_pending_turn()?;
        }
        turn.update_foreground_subagents(Vec::new())?;
        retries.publish_model(None, &mut output)?;
        turn.settle(scheduler, state, failure.clone())?;
        *active = None;
    }
}

// A deeply nested tree must stay encoded throughout the response. Passing it
// through the ordinary Value output would reconstruct a recursive tree.
fn reply_tree(
    scheduler: &Scheduler,
    id: Uuid,
    request: &Value,
    output: impl FnOnce(&Value) -> io::Result<()>,
) -> io::Result<()> {
    #[derive(serde::Serialize)]
    struct TreeResponse<'a> {
        #[serde(flatten)]
        response: Value,
        data: &'a serde_json::value::RawValue,
    }

    match session_history::snapshot(scheduler, id).and_then(|tree| tree.nested()) {
        Ok(data) => emit(&TreeResponse {
            response: response(request, Ok(None)),
            data: &data,
        }),
        Err(error) => output(&response(request, Err(error))),
    }
}

fn message_update(message: Value, mut event: Value) -> io::Result<()> {
    event["partial"] = message.clone();
    emit(&json!({
        "type":"message_update",
        "message":message,
        "assistantMessageEvent":event
    }))
}

fn emit_committed_message(message: &Value) -> io::Result<()> {
    emit(&json!({"type":"message_start","message":message}))?;
    emit(&json!({"type":"message_end","message":message}))
}

fn emit_turn_end(message: &Value, results: &[Value]) -> io::Result<()> {
    emit(&json!({"type":"turn_end", "message":message, "toolResults":results}))
}

struct PendingToolTurn {
    assistant: Value,
    results: Vec<Value>,
    remaining: usize,
}

struct ToolEvents {
    delivered: usize,
    cursor: CommittedViewCursor,
    previous_messages: Vec<Message>,
    previous_projection: Value,
    generation: Option<Uuid>,
    answered_submission: Option<Uuid>,
    partial: Option<(ToolAttempt, Value)>,
    pending_turn: Option<PendingToolTurn>,
}

impl ToolEvents {
    fn new(scheduler: &Scheduler, id: Uuid, state: &Conversation) -> io::Result<Self> {
        // RPC startup has not scheduled the paused conversation yet. The
        // saved state and cursor therefore describe the same initial boundary.
        let cursor = scheduler
            .committed_view_head(id)
            .map_err(io::Error::other)?;
        let generation = state.context_generation();
        Ok(Self {
            delivered: messages_at(state, generation, &[]).len(),
            cursor,
            previous_projection: projection_key(state, generation),
            previous_messages: state.messages.clone(),
            generation,
            answered_submission: None,
            partial: None,
            pending_turn: None,
        })
    }

    fn finish_pending_turn(&mut self) -> io::Result<()> {
        if let Some(turn) = self.pending_turn.take() {
            emit_turn_end(&turn.assistant, &turn.results)?;
        }
        Ok(())
    }

    fn publish_progress(
        &mut self,
        state: &Conversation,
        observed_attempt: Option<ToolAttempt>,
        progress: Option<&tool_progress::State>,
    ) -> io::Result<()> {
        let (Some(attempt), Some(call), Some(tool_progress::State::Running(Some(partial)))) =
            (state.tool_attempt(), state.active_tool_call(), progress)
        else {
            self.partial = None;
            return Ok(());
        };
        if Some(attempt) != observed_attempt
            || self
                .partial
                .as_ref()
                .is_some_and(|(previous, result)| *previous == attempt && result == partial)
        {
            return Ok(());
        }
        emit(&json!({
            "type":"tool_execution_update",
            "toolCallId":call.id,
            "toolName":call.name,
            "args":serde_json::from_str::<Value>(&call.arguments).ok(),
            "partialResult":partial
        }))?;
        self.partial = Some((attempt, partial.clone()));
        Ok(())
    }

    fn publish(
        &mut self,
        scheduler: &Scheduler,
        state: &Conversation,
        turn: &mut Turn,
    ) -> io::Result<()> {
        if self.answered_submission == Some(turn.submission) {
            return Ok(());
        }
        let target = projection_key(state, state.context_generation());
        if self.previous_projection == target {
            return Ok(());
        }
        while let Some(frame) = scheduler
            .next_committed_view(&self.cursor)
            .map_err(io::Error::other)?
        {
            let (snapshot, generation) = projected_snapshot(state, &frame.value)?;
            let projection = projection_key(&snapshot, generation);
            if snapshot.messages != self.previous_messages || generation != self.generation {
                let ids = scheduler
                    .committed_message_render_ids(&frame)
                    .map_err(io::Error::other)?;
                if generation != self.generation
                    && !snapshot.messages.starts_with(&self.previous_messages)
                {
                    if self.pending_turn.is_some() {
                        return Err(io::Error::other(
                            "context changed during an unfinished tool turn",
                        ));
                    }
                    // All earlier observations were consumed in commit order. The
                    // replacement contains retained messages and a summary, not a
                    // new tool turn; later observations begin after this boundary.
                    self.delivered = messages_at(&snapshot, generation, &ids).len();
                } else {
                    self.publish_snapshot(&snapshot, generation, &ids, turn)?;
                }
            }
            self.previous_messages = snapshot.messages;
            self.previous_projection = projection.clone();
            self.generation = generation;
            self.cursor = frame.cursor;
            if projection == target || self.answered_submission == Some(turn.submission) {
                break;
            }
        }
        if self.previous_projection != target && self.answered_submission != Some(turn.submission) {
            return Err(io::Error::other(
                "current conversation has no matching committed observation",
            ));
        }
        Ok(())
    }

    fn publish_snapshot(
        &mut self,
        state: &Conversation,
        generation: Option<Uuid>,
        ids: &[Option<Uuid>],
        turn: &mut Turn,
    ) -> io::Result<()> {
        let history = messages_at(state, generation, ids);
        for (index, message) in history.iter().enumerate().skip(self.delivered) {
            self.delivered = index + 1;
            if let Some(invocations) = message["durableInvocations"].as_array() {
                self.finish_pending_turn()?;
                let text = message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                if !turn.assistant_open || !text.starts_with(&turn.partial) {
                    turn.begin_attempt(None)?;
                }
                let assistant = turn.finish_attempt(&text, None, message.clone())?;
                turn.users.push(assistant.clone());
                self.pending_turn = Some(PendingToolTurn {
                    assistant,
                    results: Vec::with_capacity(invocations.len()),
                    remaining: invocations.len(),
                });
                for invocation in invocations {
                    emit_tool_start(invocation)?;
                }
            } else if message["role"] == "toolResult" {
                emit_tool_end(message)?;
                emit_committed_message(message)?;
                turn.users.push(message.clone());
                if let Some(pending) = &mut self.pending_turn {
                    pending.results.push(message.clone());
                    pending.remaining -= 1;
                    if pending.remaining == 0 {
                        self.finish_pending_turn()?;
                    }
                }
            } else if message["role"] == "assistant" {
                self.finish_pending_turn()?;
                // The terminal assistant message belongs to this submission.
                // Leave later tool frames for the next queued run if both
                // runs completed between two polling ticks.
                self.answered_submission = Some(turn.submission);
                break;
            }
        }
        Ok(())
    }
}

fn emit_tool_start(invocation: &Value) -> io::Result<()> {
    let call = &invocation["call"];
    let args = call["arguments"]
        .as_str()
        .and_then(|args| serde_json::from_str::<Value>(args).ok());
    emit(&json!({
        "type":"tool_execution_start",
        "toolCallId":call["id"],
        "toolName":call["name"],
        "args":args,
        "durableInvocation":invocation
    }))
}

fn emit_tool_end(message: &Value) -> io::Result<()> {
    emit(&json!({
        "type":"tool_execution_end",
        "toolCallId":message["toolCallId"],
        "toolName":message["toolName"],
        "result":{"content":message["content"],"details":message["details"]},
        "isError":message["isError"],
        "durableInvocation":message["durableInvocation"],
        "durableOutcome":message["durableOutcome"]
    }))
}

/// The `tool_execution_*` events of RPC mode, for `--json`.
pub(super) struct JsonToolEvents {
    id: Uuid,
    events: ToolEvents,
}

impl JsonToolEvents {
    /// Call before submitting, so that the run's first call is not missed.
    pub(super) fn new(scheduler: &Scheduler, id: Uuid) -> Result<Self, Box<dyn std::error::Error>> {
        let state = scheduler.conversation(id)?;
        let events = ToolEvents::new(scheduler, id, &state)?;
        // A resumed run still owes the end of calls started earlier.
        let history = messages_at(&state, events.generation, &[]);
        let finished: Vec<_> = history
            .iter()
            .filter(|message| message["role"] == "toolResult")
            .map(|message| &message["toolCallId"])
            .collect();
        if let Some(message) = history
            .iter()
            .rev()
            .find(|message| message["role"] == "assistant")
            && let Some(invocations) = message["durableInvocations"].as_array()
        {
            for invocation in invocations {
                if !finished.contains(&&invocation["call"]["id"]) {
                    emit_tool_start(invocation)?;
                }
            }
        }
        Ok(Self { id, events })
    }

    pub(super) fn publish(
        &mut self,
        scheduler: &Scheduler,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let view = scheduler.view_status(self.id)?;
        let events = &mut self.events;
        while let Some(frame) = scheduler.next_committed_view(&events.cursor)? {
            let (snapshot, generation) = projected_snapshot(&view.state, &frame.value)?;
            let ids = scheduler.committed_message_render_ids(&frame)?;
            let history = messages_at(&snapshot, generation, &ids);
            // Compaction replaces the context with messages already reported.
            if generation != events.generation
                && !snapshot.messages.starts_with(&events.previous_messages)
            {
                events.delivered = history.len();
            }
            for message in history.iter().skip(events.delivered) {
                for invocation in message["durableInvocations"]
                    .as_array()
                    .into_iter()
                    .flatten()
                {
                    emit_tool_start(invocation)?;
                }
                if message["role"] == "toolResult" {
                    emit_tool_end(message)?;
                }
            }
            events.delivered = history.len();
            events.previous_messages = snapshot.messages;
            events.generation = generation;
            events.cursor = frame.cursor;
        }
        events.publish_progress(
            &view.state,
            view.state.tool_attempt(),
            view.tool_progress.as_ref(),
        )?;
        Ok(())
    }
}

fn projected_snapshot(
    current: &Conversation,
    value: &Value,
) -> io::Result<(Conversation, Option<Uuid>)> {
    let mut snapshot = current.clone();
    snapshot.messages = serde_json::from_value(value["messages"].clone())?;
    snapshot.content_blocks = match value.get("content_blocks") {
        Some(blocks) => serde_json::from_value(blocks.clone())?,
        None => Default::default(),
    };
    snapshot.tool_results = serde_json::from_value(value["tool_results"].clone())?;
    snapshot.submissions = serde_json::from_value(value["submissions"].clone())?;
    let generation = match value.get("context_generation") {
        Some(value) => serde_json::from_value(value.clone())?,
        None => current.context_generation(),
    };
    Ok((snapshot, generation))
}

fn projection_key(state: &Conversation, generation: Option<Uuid>) -> Value {
    json!({
        "messages": state.messages,
        "content_blocks": state.content_blocks,
        "tool_results": state.tool_results,
        "submissions": state.submissions,
        "context_generation": generation,
    })
}

fn projected_call_id(
    occurrence: Option<Uuid>,
    generation: Option<Uuid>,
    index: usize,
    ordinal: usize,
) -> Uuid {
    if let Some(occurrence) = occurrence {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(b"pi-rs durable RPC stable invocation\0");
        digest.update(occurrence.as_bytes());
        digest.update((ordinal as u64).to_be_bytes());
        let bytes = digest.finalize();
        return Uuid::from_bytes(bytes[..16].try_into().expect("SHA-256 has 16 bytes"));
    }
    let Some(generation) = generation else {
        return Uuid::from_u128(((index as u128) << 64) | (ordinal as u128 + 1));
    };
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"pi-rs durable RPC invocation\0");
    digest.update(generation.as_bytes());
    digest.update((index as u64).to_be_bytes());
    digest.update((ordinal as u64).to_be_bytes());
    let bytes = digest.finalize();
    Uuid::from_bytes(bytes[..16].try_into().expect("SHA-256 has 16 bytes"))
}

fn last_assistant_text(messages: &[Message]) -> Option<&str> {
    let content = messages.iter().rev().find_map(|message| match message {
        Message::Assistant { content, calls, .. }
            if calls.is_empty() || !pi_rs_core::trim_ecmascript_whitespace(content).is_empty() =>
        {
            Some(content.as_str())
        }
        _ => None,
    })?;
    let text = pi_rs_core::trim_ecmascript_whitespace(content);
    (!text.is_empty()).then_some(text)
}

fn messages(state: &Conversation) -> Vec<Value> {
    messages_at(state, state.context_generation(), &[])
}

fn messages_at(state: &Conversation, generation: Option<Uuid>, ids: &[Option<Uuid>]) -> Vec<Value> {
    project_messages(state, generation, ids, &BTreeMap::new())
}

fn displayed_messages(scheduler: &Scheduler, state: &Conversation) -> Result<Vec<Value>, Error> {
    Ok(project_messages(
        state,
        state.context_generation(),
        &scheduler.message_render_ids(state)?,
        &scheduler.active_branch_summaries(state)?,
    ))
}

fn project_messages(
    state: &Conversation,
    generation: Option<Uuid>,
    ids: &[Option<Uuid>],
    summaries: &BTreeMap<usize, SessionBranchSummary>,
) -> Vec<Value> {
    let mut pending: HashMap<&str, VecDeque<Invocation>> = HashMap::new();
    let mut metadata_by_block = HashMap::new();
    let mut legacy_metadata: HashMap<&str, VecDeque<Option<_>>> = HashMap::new();
    let mut visible_text_results: HashMap<&str, usize> = HashMap::new();
    for (index, message) in state.messages.iter().enumerate() {
        if let Message::Tool { call_id, .. } = message
            && !state.content_blocks.contains_key(&index)
        {
            *visible_text_results.entry(call_id).or_default() += 1;
        }
    }
    for result in &state.tool_results {
        if let Some(id) = result.content_block_id {
            metadata_by_block.insert(id, result);
        } else {
            legacy_metadata
                .entry(&result.call_id)
                .or_default()
                .push_back(Some(result));
        }
    }
    // Compaction keeps a suffix of complete turns while result metadata also
    // retains older operations. Align repeated provider call IDs to the visible
    // suffix, and leave older legacy results without metadata unassociated.
    for (id, metadata) in &mut legacy_metadata {
        let visible = visible_text_results.get(id).copied().unwrap_or(0);
        while metadata.len() > visible {
            let _ = metadata.pop_front();
        }
        while metadata.len() < visible {
            metadata.push_front(None);
        }
    }
    state
        .messages
        .iter()
        .enumerate()
        .filter_map(|(index, message)| match message {
            Message::User { .. } if summaries.contains_key(&index) => {
                let summary = &summaries[&index];
                let mut message = text_message("branchSummary", &summary.summary);
                message["fromId"] = json!(summary.from_id);
                Some(message)
            }
            Message::User { content } => Some(state.content_blocks.get(&index).map_or_else(
                || text_message("user", content),
                |value| user_message(&value.blocks),
            )),
            Message::Assistant { content, calls, .. } => {
                let mut message = text_message("assistant", content);
                if let Some(Some(id)) = ids.get(index) {
                    message["durableMessageId"] = json!(id);
                }
                if !calls.is_empty() {
                    let invocations: Vec<_> = calls
                        .iter()
                        .enumerate()
                        .map(|(ordinal, call)| {
                            // A transcript-occurrence identity for rendering. Provider
                            // call IDs may repeat in one conversation.
                            let invocation = Invocation {
                                operation_id: projected_call_id(
                                    ids.get(index).copied().flatten(),
                                    generation,
                                    index,
                                    ordinal,
                                ),
                                call: call.clone(),
                            };
                            pending
                                .entry(&call.id)
                                .or_default()
                                .push_back(invocation.clone());
                            invocation
                        })
                        .collect();
                    let blocks = message["content"].as_array_mut().unwrap();
                    blocks.extend(calls.iter().map(tool_call_block));
                    message["stopReason"] = json!("toolUse");
                    message["durableInvocations"] = json!(invocations);
                }
                Some(message)
            }
            Message::Tool {
                call_id,
                content,
                is_error,
                ..
            } => {
                let invocation = pending.get_mut(call_id.as_str())?.pop_front()?;
                let blocks = state.content_blocks.get(&index);
                let result = match blocks {
                    Some(blocks) => metadata_by_block
                        .get(&blocks.message_id)
                        .copied()
                        .filter(|result| result.call_id == *call_id),
                    None => legacy_metadata
                        .get_mut(call_id.as_str())
                        .and_then(VecDeque::pop_front)
                        .flatten(),
                };
                let is_error = result.map_or(*is_error, |result| result.is_error);
                let details = result.and_then(|result| result.details.clone());
                let mut message = text_message("toolResult", content);
                let outcome = if let Some(blocks) = blocks {
                    message["content"] = json!(blocks.blocks);
                    let data = json!({"content":blocks.blocks, "isError":is_error});
                    let attachments = result
                        .map(|value| value.attachments.clone())
                        .unwrap_or_default();
                    match details.clone() {
                        Some(details) => Outcome::StructuredWithDetails {
                            data,
                            attachments,
                            details,
                        },
                        None => Outcome::Structured { data, attachments },
                    }
                } else {
                    Outcome::TextResult {
                        output: content.clone(),
                        details: details.clone(),
                        is_error,
                    }
                };
                message["toolCallId"] = json!(call_id);
                message["toolName"] = json!(invocation.call.name);
                message["isError"] = json!(is_error);
                message["details"] = json!(details);
                message["durableInvocation"] = json!(invocation);
                message["durableOutcome"] = json!(outcome);
                Some(message)
            }
            _ => None,
        })
        .collect()
}

fn tool_call_block(call: &ToolCall) -> Value {
    json!({
        "type":"toolCall",
        "id":call.id,
        "name":call.name,
        "arguments":serde_json::from_str::<Value>(&call.arguments).unwrap_or(Value::Null)
    })
}

fn submission_message(input: &Submission) -> Value {
    let mut message = input.input_blocks.as_ref().map_or_else(
        || text_message("user", &input.content),
        |value| user_message(&value.blocks),
    );
    if let Some(binding) = &input.input_entry {
        message["durableInputEntry"] = json!(binding.entry);
    }
    message
}

fn user_message(blocks: &[Value]) -> Value {
    json!({"role": "user", "content": blocks, "timestamp": 0})
}

fn text_message(role: &str, text: &str) -> Value {
    let mut message = json!({"role":role,"content":[{"type":"text","text":text}],"timestamp":0});
    if role == "assistant" {
        message["stopReason"] = json!("stop");
    }
    message
}

#[cfg(test)]
mod compaction_publication_tests {
    use super::*;
    use futures_util::{StreamExt, stream};
    use pi_rs_core::{Model, ModelEvent, ModelRequest, ModelStream};
    use pi_rs_durable::{
        recovery::UncertainPolicy,
        runtime::{Config, Options},
    };

    #[cfg(feature = "experimental-compaction-deferred")]
    const DEFERRED_PROMPT: &str = "input activated by compaction";

    #[derive(Default)]
    struct ModelStub {
        #[cfg(feature = "experimental-compaction-deferred")]
        pause_deferred: bool,
        #[cfg(feature = "experimental-compaction-deferred")]
        deferred_started: tokio::sync::Notify,
        #[cfg(feature = "experimental-compaction-deferred")]
        finish_deferred: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl Model for ModelStub {
        async fn stream(&self, _request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            #[cfg(feature = "experimental-compaction-deferred")]
            if self.pause_deferred
                && matches!(
                    _request.messages.last(),
                    Some(Message::User { content }) if content == DEFERRED_PROMPT
                )
            {
                self.deferred_started.notify_one();
                self.finish_deferred.notified().await;
            }
            Ok(stream::iter([
                Ok(ModelEvent::Text("fixture response".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])
            .boxed())
        }
    }

    #[async_trait::async_trait]
    impl pi_rs_durable::model::ProviderAdapter for ModelStub {
        fn id(&self) -> &str {
            "compaction-publication-fixture"
        }

        fn supports_durable_blocks(&self) -> bool {
            true
        }

        async fn prepare(
            &self,
            _: &pi_rs_durable::model::ProviderAttempt,
            _: &ModelRequest,
        ) -> pi_rs_core::Result<Value> {
            Ok(json!({}))
        }

        fn validate(
            &self,
            _: &pi_rs_durable::model::ProviderAttempt,
            _: &ModelRequest,
            _: &Value,
        ) -> pi_rs_core::Result<()> {
            Ok(())
        }

        async fn dispatch(
            &self,
            _: &pi_rs_durable::model::ProviderAttempt,
            request: &ModelRequest,
            _: Value,
        ) -> pi_rs_core::Result<ModelStream> {
            self.stream(request.clone()).await
        }
    }

    #[tokio::test]
    async fn rpc_clears_compaction_retry_seen_only_in_get_state() {
        assert_clears_snapshotted_retry(RetryTransition::CompactionResumed).await;
    }

    #[tokio::test]
    async fn rpc_clears_model_retry_seen_only_in_get_state() {
        assert_clears_snapshotted_retry(RetryTransition::ModelResumed).await;
    }

    #[tokio::test]
    async fn rpc_clears_snapshotted_compaction_retry_before_cancelled_end() {
        assert_clears_snapshotted_retry(RetryTransition::CompactionCancelled).await;
    }

    enum RetryTransition {
        ModelResumed,
        CompactionResumed,
        CompactionCancelled,
    }

    async fn assert_clears_snapshotted_retry(transition: RetryTransition) {
        use durable_store::{Check, Expected, Mutation, Store};
        use pi_rs_durable::runtime::Harness;

        let compacting = !matches!(transition, RetryTransition::ModelResumed);
        let cancelled = matches!(transition, RetryTransition::CompactionCancelled);
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let options = || Options {
            model: Arc::new(ModelStub::default()),
            tools: vec![],
            restart_limit: 3,
            max_turns: 5,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut harness = Harness::open_paused(&db, options()).unwrap();
        let id = harness
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        let mut seen = HashSet::new();
        let operation = if compacting {
            for prompt in ["first turn", "second turn"] {
                seen.insert(
                    harness
                        .submit_and_run(id, None, prompt.into(), &CancellationToken::new())
                        .await
                        .unwrap(),
                );
            }
            Some(
                harness
                    .request_manual_compaction_with_provider_retry(id, 0, None)
                    .unwrap()
                    .unwrap(),
            )
        } else {
            harness.submit(id, None, "model retry".into()).unwrap();
            None
        };
        drop(harness);

        let mut scheduler = Scheduler::open_paused(&db, options()).unwrap();
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: false,
            #[cfg(feature = "experimental-compaction-deferred")]
            deferred: DeferredInputs::Disabled,
        };
        let mut active = None;
        let mut tools = None;
        let mut retries = RetryEvents {
            compaction: scheduler
                .conversation(id)
                .unwrap()
                .retryable_manual_compaction()
                .map(ActiveCompaction::new),
            ..Default::default()
        };
        let store = Store::open(&db).unwrap();
        let key = format!("runtime/conversation/{id}").into_bytes();
        let update = |edit: &dyn Fn(&mut Value)| {
            let entry = store.get(&key).unwrap().unwrap();
            let mut state = serde_json::from_slice(&entry.value).unwrap();
            edit(&mut state);
            store
                .commit(
                    &[Check {
                        key: key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key: key.clone(),
                        value: serde_json::to_vec(&state).unwrap(),
                    }],
                )
                .unwrap();
        };
        const DEADLINE: u64 = 4_102_444_800_000;
        let retry = json!({
            "retries_scheduled": 1, "started_at_ms": DEADLINE - 2_000, "deadline_ms": DEADLINE
        });
        update(&|state| {
            if compacting {
                let preparation = &state["phase"]["CompactionHook"]["preparation"];
                assert!(preparation.is_object());
                state["phase"] = json!({"CompactionRetryWait": {
                    "preparation": preparation, "restarts": 0, "retry": retry,
                }});
            } else {
                state["active"] = state["submissions"][0]["id"].clone();
                state["submissions"][0]["status"] = json!("Running");
                state["retry_state"] = retry.clone();
                state["phase"] = json!({"RetryWait": {"turns": 0}});
            }
        });
        let (field, clear) = if let Some(operation) = operation {
            (
                "durableCompactionRetry",
                json!({"type": "durable_compaction_retry", "operationId": operation, "window": null}),
            )
        } else {
            (
                "durableModelRetry",
                json!({"type": "durable_model_retry", "window": null}),
            )
        };
        let mut frames = Vec::new();
        respond(
            &mut scheduler,
            id,
            "fixture",
            &inputs,
            &mut active,
            &mut seen,
            &mut tools,
            &mut retries,
            Ok(json!({"type": "get_state", "id": "reconnected"})),
            |frame| {
                frames.push(frame.clone());
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["success"], true);
        assert_eq!(frames[0]["data"]["isCompacting"], compacting);
        assert_eq!(frames[0]["data"]["isStreaming"], !compacting);
        assert_eq!(
            frames[0]["data"][field],
            json!({"from": DEADLINE - 2_000, "at": DEADLINE, "attempt": 1, "maxAttempts": 3})
        );
        frames.clear();

        let queued = if cancelled {
            let queued = scheduler
                .stage_input(id, "queued during retry".into(), InputMode::FollowUp)
                .unwrap();
            respond(
                &mut scheduler,
                id,
                "fixture",
                &inputs,
                &mut active,
                &mut seen,
                &mut tools,
                &mut retries,
                Ok(json!({
                    "type": "durable_cancel_compaction", "operationId": operation.unwrap()
                })),
                |frame| {
                    frames.push(frame.clone());
                    Ok(())
                },
            )
            .await
            .unwrap();
            assert_eq!(frames.len(), 1, "{frames:?}");
            assert_eq!(frames[0]["success"], true);
            assert_eq!(frames[0]["data"]["cancelled"], true);
            frames.clear();
            Some(queued)
        } else {
            // Advance before the first poll without settling the operation.
            update(&|state| {
                if compacting {
                    let preparation = &state["phase"]["CompactionRetryWait"]["preparation"];
                    state["phase"] = json!({"CompactionReady": {
                        "preparation": preparation, "restarts": 0, "retry": {"retries_scheduled": 1},
                    }});
                } else {
                    state["retry_state"] = json!({"retries_scheduled": 1});
                    state["phase"] = json!({"ModelReady": {"turns": 0}});
                }
            });
            None
        };
        let view = scheduler.view_status(id).unwrap();
        for _ in 0..2 {
            publish_compaction_and_turns(
                &scheduler,
                &view.state,
                &inputs,
                &mut active,
                &mut seen,
                &mut tools,
                &mut retries,
                Some(&view),
                true,
                None,
                |frame| {
                    frames.push(frame.clone());
                    Ok(())
                },
            )
            .unwrap();
        }
        assert_eq!(
            frames
                .iter()
                .filter(|frame| frame["type"] == clear["type"])
                .collect::<Vec<_>>(),
            [&clear],
            "{frames:?}"
        );
        if let Some(queued) = queued {
            assert_eq!(
                frames,
                [
                    clear,
                    json!({
                        "type": "durable_compaction_end", "operationId": operation.unwrap(),
                        "status": "Aborted", "error": null
                    }),
                ]
            );
            let state = scheduler.conversation(id).unwrap();
            assert_eq!(
                state
                    .queued_inputs()
                    .map(|(_, input)| input.id)
                    .collect::<Vec<_>>(),
                [queued]
            );
        } else {
            assert!(
                frames.iter().all(|frame| frame["type"] != "agent_end"
                    && frame["type"] != "durable_compaction_end"),
                "{frames:?}"
            );
        }
        scheduler.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rpc_publishes_previous_compaction_end_before_next_admission_reply() {
        assert_end_before_next_reply(0, true, false).await;
    }

    #[tokio::test]
    async fn rpc_publishes_previous_compaction_end_before_noop_reply() {
        assert_end_before_next_reply(usize::MAX, false, false).await;
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn rpc_preserves_deferred_outcomes_before_tracking_a_new_compaction() {
        assert_end_before_next_reply(0, true, true).await;
        assert_end_before_next_reply(usize::MAX, false, true).await;
    }

    async fn assert_end_before_next_reply(
        keep_recent_tokens: usize,
        expect_operation: bool,
        _foreground: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open_paused_with_provider_adapter(
            dir.path().join("db"),
            Options {
                model: Arc::new(ModelStub::default()),
                tools: vec![],
                restart_limit: 3,
                max_turns: 5,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            },
            Arc::new(ModelStub::default()),
        )
        .unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        let mut active = None;
        let mut seen = HashSet::new();
        let mut tools = None;
        let mut retries = RetryEvents::default();
        for prompt in ["first turn", "second turn"] {
            seen.insert(scheduler.submit(id, None, prompt.into()).unwrap());
            scheduler.wait(id).await.unwrap();
        }

        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: false,
            #[cfg(feature = "experimental-compaction-deferred")]
            deferred: if _foreground {
                scheduler.select_provider_adapter(id, true).unwrap();
                let authority = scheduler
                    .deferred_compaction_authority(id, |_| Ok(()))
                    .unwrap();
                scheduler
                    .arm_foreground_compaction_inputs(authority.clone())
                    .unwrap();
                DeferredInputs::Ready(authority)
            } else {
                DeferredInputs::Disabled
            },
        };
        let (first_operation, watching, frames) = {
            let mut call = async |scheduler: &mut Scheduler, seen: &mut HashSet<Uuid>, request| {
                let mut frames = Vec::new();
                let watching = respond(
                    scheduler,
                    id,
                    "fixture",
                    &inputs,
                    &mut active,
                    seen,
                    &mut tools,
                    &mut retries,
                    Ok(request),
                    |frame| {
                        frames.push(frame.clone());
                        Ok(())
                    },
                )
                .await
                .unwrap();
                (watching.unwrap_or(false), frames)
            };

            let (watching, frames) = call(
                &mut scheduler,
                &mut seen,
                json!({"type":"durable_compact_with_retry","id":"first"}),
            )
            .await;
            assert!(watching);
            assert_eq!(frames.len(), 1, "{frames:?}");
            assert_eq!(frames[0]["success"], true);
            let first_operation =
                serde_json::from_value::<Uuid>(frames[0]["data"]["operationId"].clone()).unwrap();

            // Settle the worker explicitly. Only the final checks call advance,
            // so no polling can consume the first tracker's terminal event.
            scheduler.wait(id).await.unwrap();
            if expect_operation {
                for prompt in ["third turn", "fourth turn"] {
                    seen.insert(scheduler.submit(id, None, prompt.into()).unwrap());
                    scheduler.wait(id).await.unwrap();
                }
            }
            let (_, frames) = call(
                &mut scheduler,
                &mut seen,
                json!({"type":"get_state","id":"idle"}),
            )
            .await;
            assert_eq!(frames.len(), 1, "{frames:?}");
            assert_eq!(frames[0]["data"]["isCompacting"], false);
            assert_eq!(
                frames[0]["data"]["durableCompaction"]["operationId"],
                Value::Null
            );

            let (watching, frames) = call(
                &mut scheduler,
                &mut seen,
                json!({"type":"durable_compact_with_retry","id":"next","keepRecentTokens":keep_recent_tokens}),
            )
            .await;
            (first_operation, watching, frames)
        };
        assert_eq!(watching, expect_operation);
        assert_eq!(frames.len(), 2, "{frames:?}");
        let expected_end = |operation: Uuid| {
            let mut event = json!({"type":"durable_compaction_end","operationId":operation,"status":"Applied","error":null});
            if _foreground {
                event["deferredInputs"] =
                    json!({"operationId":operation, "submissionIds":[], "disposition":"detached"});
            }
            event
        };
        assert_eq!(frames[0], expected_end(first_operation));
        assert_eq!(frames[1]["id"], "next");
        assert_eq!(frames[1]["success"], true);
        let next_operation = serde_json::from_value::<Option<Uuid>>(
            frames[1]["data"].get("operationId").unwrap().clone(),
        )
        .unwrap();
        assert_eq!(next_operation.is_some(), expect_operation);
        assert_ne!(next_operation, Some(first_operation));
        assert_eq!(
            retries.compaction.as_ref().map(|active| active.operation),
            next_operation
        );

        scheduler.wait(id).await.unwrap();
        let mut ends = Vec::new();
        for _ in 0..2 {
            assert!(
                !advance(
                    &mut scheduler,
                    id,
                    &inputs,
                    &mut active,
                    &mut seen,
                    &mut tools,
                    &mut retries,
                    |frame| {
                        ends.push(frame.clone());
                        Ok(())
                    },
                )
                .await
                .unwrap()
            );
        }
        let expected: Vec<_> = next_operation.into_iter().map(expected_end).collect();
        assert_eq!(ends, expected);
        assert!(retries.compaction.is_none());
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn withdrawal_draft_survives_a_committed_clear_queue_with_a_lost_reply() {
        struct FitFixture;
        #[async_trait::async_trait]
        impl pi_rs_durable::images::ImageProcessor for FitFixture {
            async fn prepare(
                &self,
                _: &[u8],
                _: &str,
                _: pi_rs_durable::images::ImageLimits,
            ) -> Result<Option<pi_rs_durable::images::PreparedImage>, String> {
                Ok(Some(pi_rs_durable::images::PreparedImage {
                    data: "ZGVm".into(),
                    mime_type: "image/png".into(),
                    resized: None,
                    converted_from: Some("image/jpeg".into()),
                }))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let open = || {
            let model = Arc::new(ModelStub::default());
            Scheduler::open_paused_with_provider_adapter(
                &path,
                Options {
                    model: model.clone(),
                    tools: vec![],
                    restart_limit: 3,
                    max_turns: 5,
                    uncertain_policy: UncertainPolicy::RequireReconciliation,
                },
                model,
            )
            .unwrap()
        };
        let config = || Config {
            model: "fixture".into(),
            system_prompt: String::new(),
            max_output_tokens: 32,
        };
        let mut scheduler = open();
        let id = scheduler.create_conversation(config()).unwrap();
        let other = scheduler.create_conversation(config()).unwrap();
        for prompt in ["first turn", "second turn"] {
            scheduler.submit(id, None, prompt.into()).unwrap();
            scheduler.wait(id).await.unwrap();
        }
        scheduler.select_provider_adapter(id, true).unwrap();
        scheduler.select_provider_adapter(other, true).unwrap();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let operation = scheduler
            .request_foreground_manual_compaction(&authority, 0, None, true)
            .unwrap()
            .unwrap();
        let removed = Uuid::new_v4();
        let kept = Uuid::new_v4();
        let original = vec![
            json!({"type":"text","text":"edit this original"}),
            json!({"type":"image","mimeType":"image/jpeg","data":"YWJj"}),
        ];
        scheduler
            .stage_fitted_foreground_compaction_input(
                &authority,
                operation,
                removed,
                original.clone(),
                &UserImageAdmission::new(Arc::new(FitFixture)),
                InputMode::Steer,
                &CancellationToken::default(),
            )
            .await
            .unwrap();
        let legacy = Uuid::new_v4();
        for (submission, text) in [(kept, "keep this pending"), (legacy, "legacy clear")] {
            scheduler
                .stage_foreground_compaction_input(
                    &authority,
                    operation,
                    submission,
                    text.into(),
                    InputMode::FollowUp,
                )
                .unwrap();
        }
        scheduler
            .clear_input_queue_with_pending_compaction(
                &authority,
                operation,
                &HashSet::from([legacy]),
            )
            .unwrap();
        assert!(!scheduler.has_deferred_withdrawal_draft(&authority).unwrap());
        let ordinary_text = "ordinary follow-up to edit";
        let follow_up = scheduler
            .stage_input(id, ordinary_text.into(), InputMode::FollowUp)
            .unwrap();
        let steer = scheduler
            .stage_fitted_user_blocks(
                id,
                vec![
                    json!({"type":"text","text":"ordinary image to edit"}),
                    json!({"type":"image","mimeType":"image/jpeg","data":"YWJj"}),
                ],
                &UserImageAdmission::new(Arc::new(FitFixture)),
                InputMode::Steer,
                &CancellationToken::default(),
            )
            .await
            .unwrap()
            .submission_id;
        let queued = scheduler.conversation(id).unwrap();
        let (_, input) = queued
            .queued_inputs()
            .find(|(_, input)| input.id == steer)
            .unwrap();
        let ordinary_blocks = &input.input_blocks.as_ref().unwrap().blocks;
        assert!(ordinary_blocks.iter().any(|block| block["type"] == "image"));
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: true,
            deferred: DeferredInputs::Ready(authority),
        };
        let withdrawal = Uuid::new_v4();
        let authority = inputs.deferred.authority().unwrap();
        let large = [Uuid::new_v4(), Uuid::new_v4()];
        for submission in large {
            // FitFixture accepts synthetic base64 and returns a small fitted image.
            // The retained original, rather than the fitted image, sets the limit.
            let images = vec![json!({"type":"image","mimeType":"image/jpeg",
                "data":"YWJj".repeat(MAX_REQUEST_BYTES as usize / 8 + 1)})];
            let encoded = serde_json::to_vec(&json!({
                "type":"durable_defer_compaction_input","id":submission,"operationId":operation,
                "submissionId":submission,"message":"large original","images":images,
                "streamingBehavior":"followUp"
            }))
            .unwrap();
            assert!(encoded.len() < MAX_REQUEST_BYTES as usize);
            scheduler
                .stage_fitted_foreground_compaction_input(
                    authority,
                    operation,
                    submission,
                    vec![
                        json!({"type":"text","text":"large original"}),
                        images[0].clone(),
                    ],
                    &UserImageAdmission::new(Arc::new(FitFixture)),
                    InputMode::FollowUp,
                    &CancellationToken::default(),
                )
                .await
                .unwrap();
        }
        let legacy_recoverable = json!({
            "type":"clear_queue","id":Uuid::new_v4(),
            "deferredCompaction":{"operationId":operation,"submissionIds":large,
                "retainForRecovery":1}
        });
        let mut seen = HashSet::new();
        assert!(
            clear_queue(&mut scheduler, id, &inputs, &mut seen, &legacy_recoverable)
                .unwrap_err()
                .contains("4 MiB")
        );
        assert!(seen.is_empty());
        assert!(!scheduler.has_deferred_withdrawal_draft(authority).unwrap());
        assert_eq!(
            scheduler
                .foreground_compaction_batch_status(authority, operation)
                .unwrap()
                .submission_ids,
            [removed, kept, large[0], large[1]],
        );
        assert_eq!(
            scheduler
                .conversation(id)
                .unwrap()
                .queued_inputs()
                .map(|(_, input)| input.id)
                .collect::<HashSet<_>>(),
            HashSet::from([follow_up, steer]),
        );
        // Measure the added text, separators and image independently of the check.
        let base = json!({"message":"edit this original","images":[original[1]]});
        let ordinary_image = ordinary_blocks
            .iter()
            .find(|block| block["type"] == "image")
            .unwrap();
        let ordinary_steering = ordinary_blocks
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let merged = json!({
            "message":format!("{ordinary_steering}\n\nedit this original\n\n{ordinary_text}"),
            "images":[ordinary_image, original[1]]
        });
        let added_bytes = (serde_json::to_vec(&merged).unwrap().len()
            - serde_json::to_vec(&base).unwrap().len()) as u64;
        let fits = MAX_REQUEST_BYTES - added_bytes;
        let request = json!({
            "type":"clear_queue", "id":withdrawal, "includeContent":true,
            "deferredCompaction":{
                "operationId":operation, "submissionIds":[removed], "retainForRecovery":1,
                "draftRequestSize":{"bytes":fits,"hasText":true,"hasImages":true}
            }
        });
        let mut oversized = request.clone();
        oversized["deferredCompaction"]["draftRequestSize"]["bytes"] = json!(fits + 1);
        let error = clear_queue(&mut scheduler, id, &inputs, &mut seen, &oversized).unwrap_err();
        assert!(error.contains("4 MiB"));
        assert!(seen.is_empty());
        assert_eq!(
            scheduler
                .conversation(id)
                .unwrap()
                .queued_inputs()
                .map(|(_, input)| input.id)
                .collect::<HashSet<_>>(),
            HashSet::from([follow_up, steer]),
        );
        let authority = inputs.deferred.authority().unwrap();
        assert_eq!(
            scheduler
                .foreground_compaction_batch_status(authority, operation)
                .unwrap()
                .submission_ids,
            [removed, kept, large[0], large[1]],
        );
        assert!(!scheduler.has_deferred_withdrawal_draft(authority).unwrap());

        let mut retries = RetryEvents::default();
        let error = respond(
            &mut scheduler,
            id,
            "fixture",
            &inputs,
            &mut None,
            &mut seen,
            &mut None,
            &mut retries,
            Ok(request.clone()),
            |reply| {
                assert_eq!(reply["success"], true);
                assert_eq!(reply["data"]["steering"], json!(["ordinary image to edit"]));
                assert_eq!(reply["data"]["followUp"], json!([ordinary_text]));
                assert_eq!(
                    reply["data"]["inputs"],
                    json!([
                        {"role":"user","timestamp":0,"inputMode":"followUp","content":[
                            {"type":"text","text":ordinary_text}
                        ]},
                        {"role":"user","timestamp":0,"inputMode":"steer","content":ordinary_blocks}
                    ])
                );
                assert_eq!(
                    reply["data"]["deferredCompaction"],
                    json!({
                        "operationId":operation,"submissionIds":[removed],"withdrawalId":withdrawal
                    })
                );
                Err(io::ErrorKind::BrokenPipe.into())
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        let repeated = clear_queue(&mut scheduler, id, &inputs, &mut seen, &request).unwrap();
        assert_eq!(repeated["inputs"], json!([]));
        assert_eq!(
            repeated["deferredCompaction"],
            json!({"operationId":operation,"submissionIds":[]})
        );
        let next = json!({
            "type":"clear_queue", "id":Uuid::new_v4(),
            "deferredCompaction":{"operationId":operation,"submissionIds":[kept],"retainForRecovery":1}
        });
        assert!(clear_queue(&mut scheduler, id, &inputs, &mut seen, &next).is_err());
        let authority = inputs.deferred.authority().unwrap();
        assert_eq!(
            scheduler
                .foreground_compaction_batch_status(authority, operation)
                .unwrap()
                .submission_ids,
            [kept, large[0], large[1]],
        );
        scheduler.wait(id).await.unwrap();
        scheduler.shutdown().await.unwrap();
        {
            let store = durable_store::Store::open(&path).unwrap();
            let key = format!("runtime/deferred-compaction-input/v1/{removed}");
            let entry = store.get(key.as_bytes()).unwrap().unwrap();
            assert_eq!(entry.value.as_slice(), br#"{"withdrawn":true}"#);
            let key = format!("runtime/deferred-withdrawal-draft/v1/{id}");
            let entry = store.get(key.as_bytes()).unwrap().unwrap();
            let stored: Value = serde_json::from_slice(&entry.value).unwrap();
            assert_eq!(stored["ordinarySubmissionIds"], json!([follow_up, steer]));
            assert_eq!(
                stored["inputs"],
                json!([{"submissionId":removed,"followUp":false,"content":original}])
            );
        }

        let mut scheduler = open();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let other_authority = scheduler
            .deferred_compaction_authority(other, |_| Ok(()))
            .unwrap();
        assert!(
            scheduler
                .deferred_withdrawal_draft(&other_authority)
                .unwrap()
                .is_none()
        );
        assert!(
            scheduler
                .foreground_detached_compaction_payload(&authority, operation, removed)
                .unwrap()
                .is_none()
        );
        assert!(
            scheduler
                .conversation(id)
                .unwrap()
                .submissions
                .iter()
                .all(|item| item.id != removed)
        );
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: true,
            deferred: DeferredInputs::Ready(authority),
        };
        let submission_count = scheduler.conversation(id).unwrap().submissions.len();
        let mut seen = HashSet::new();
        let mut reply = Value::Null;
        let recover = json!({"type":"durable_get_withdrawn_compaction_draft","id":Uuid::new_v4(),
            "partialAcknowledgement":true});
        assert_eq!(
            respond(
                &mut scheduler,
                id,
                "fixture",
                &inputs,
                &mut None,
                &mut seen,
                &mut None,
                &mut retries,
                Ok(recover),
                |event| {
                    reply = event.clone();
                    Ok(())
                },
            )
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            reply["data"],
            json!({
                "conversationId":id,"operationId":operation,"withdrawalId":withdrawal,
                "partialAcknowledgement":true,
                "inputs":[
                    {"submissionId":follow_up,"followUp":true,"content":[
                        {"type":"text","text":ordinary_text}
                    ]},
                    {"submissionId":steer,"followUp":false,"content":ordinary_blocks},
                    {"submissionId":removed,"followUp":false,"content":original}
                ]
            })
        );
        assert!(seen.is_empty());
        let state = scheduler.conversation(id).unwrap();
        assert_eq!(state.submissions.len(), submission_count);
        for input in [follow_up, steer] {
            assert!(state.submissions.iter().any(|item| {
                item.id == input
                    && matches!(&item.status, Status::Unanswered { reason } if reason == "aborted")
            }));
        }
        let authority = inputs.deferred.authority().unwrap();
        scheduler
            .acknowledge_deferred_withdrawal_draft(authority, Uuid::new_v4(), withdrawal)
            .unwrap();
        scheduler
            .acknowledge_deferred_withdrawal_draft(authority, operation, Uuid::new_v4())
            .unwrap();
        assert!(scheduler.has_deferred_withdrawal_draft(authority).unwrap());
        let ack_one = json!({
            "type":"durable_ack_withdrawn_compaction_input","operationId":operation,
            "withdrawalId":withdrawal,"submissionId":removed
        });
        for _ in 0..2 {
            respond(
                &mut scheduler,
                id,
                "fixture",
                &inputs,
                &mut None,
                &mut seen,
                &mut None,
                &mut retries,
                Ok(ack_one.clone()),
                |reply| {
                    assert_eq!(reply["success"], true);
                    Ok(())
                },
            )
            .await
            .unwrap();
        }
        // A remaining draft can contain only ordinary references. Reopening it
        // must preserve those references and exclude the acknowledged original.
        scheduler.shutdown().await.unwrap();
        let scheduler = open();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let saved =
            serde_json::to_value(scheduler.deferred_withdrawal_draft(&authority).unwrap()).unwrap();
        let recovered = reply["data"]["inputs"].as_array().unwrap();
        assert_eq!(saved["inputs"], json!(&recovered[..2]));
        scheduler
            .acknowledge_deferred_withdrawal(&authority, operation, withdrawal, Some(follow_up))
            .unwrap();
        let saved =
            serde_json::to_value(scheduler.deferred_withdrawal_draft(&authority).unwrap()).unwrap();
        assert_eq!(saved["inputs"], json!([reply["data"]["inputs"][1]]));
        scheduler
            .acknowledge_deferred_withdrawal(&authority, operation, withdrawal, Some(steer))
            .unwrap();
        assert!(!scheduler.has_deferred_withdrawal_draft(&authority).unwrap());
        for _ in 0..2 {
            scheduler
                .acknowledge_deferred_withdrawal_draft(&authority, operation, withdrawal)
                .unwrap();
        }
        assert!(
            scheduler
                .deferred_withdrawal_draft(&authority)
                .unwrap()
                .is_none()
        );
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn clear_queue_withdraws_only_selected_pending_receipts_from_the_foreground_grant() {
        assert_activated_queue_is_preserved(None).await;
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn abort_restores_ordinary_inputs_and_preserves_activated_follow_ups() {
        assert_activated_queue_is_preserved(Some(false)).await;
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn esc_recovers_only_unplaced_activated_follow_ups() {
        assert_activated_queue_is_preserved(Some(true)).await;
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn oversized_parked_withdrawal_preserves_both_queues() {
        assert_rpc_parked_withdrawal_and_summary(true).await;
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn rpc_summarizes_immediately_after_abort_restores_the_queue() {
        assert_rpc_parked_withdrawal_and_summary(false).await;
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    async fn assert_rpc_parked_withdrawal_and_summary(oversized: bool) {
        let dir = tempfile::tempdir().unwrap();
        let client = Arc::new(ModelStub {
            pause_deferred: true,
            ..Default::default()
        });
        let mut scheduler = Scheduler::open_paused_with_provider_adapter(
            dir.path().join("db"),
            Options {
                model: client.clone(),
                tools: vec![],
                restart_limit: 3,
                max_turns: 5,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            },
            client.clone(),
        )
        .unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        for text in ["historical prompt", "second turn"] {
            scheduler.submit(id, None, text.into()).unwrap();
            scheduler.wait(id).await.unwrap();
        }
        let entries = session_history::snapshot(&scheduler, id)
            .unwrap()
            .entries_after(None)
            .unwrap();
        let target = entries["entries"][0]["id"].clone();
        assert!(parse_non_nil_uuid(&target).is_some());

        scheduler.select_provider_adapter(id, true).unwrap();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        scheduler
            .arm_foreground_compaction_inputs(authority.clone())
            .unwrap();
        let operation = scheduler
            .request_foreground_manual_compaction(&authority, 0, None, true)
            .unwrap()
            .unwrap();
        let parked_text = "parked follow-up ".repeat(16);
        let parked_id = Uuid::new_v4();
        let last_parked_id = Uuid::new_v4();
        for (submission, text) in [
            (Uuid::new_v4(), DEFERRED_PROMPT),
            (parked_id, parked_text.as_str()),
            (last_parked_id, "next parked input"),
        ] {
            scheduler
                .stage_foreground_compaction_input(
                    &authority,
                    operation,
                    submission,
                    text.into(),
                    InputMode::FollowUp,
                )
                .unwrap();
        }
        let ordinary_id = scheduler
            .stage_input(id, "queued ordinary".into(), InputMode::Steer)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), client.deferred_started.notified())
            .await
            .unwrap();

        let model = RoutedModel {
            target: std::sync::RwLock::new(super::super::Target {
                route: crate::TEST_ROUTE,
                client,
                suffix: String::new(),
                pi: None,
            }),
            host: None,
            has_coding_tools: false,
            has_image_adapter: true,
            resume_deferred_compaction_inputs: true,
        };
        let (requests, input) = tokio::sync::mpsc::channel(REQUEST_QUEUE_CAPACITY);
        let (output, mut replies) = tokio::sync::mpsc::unbounded_channel::<Value>();
        // Keep the initial watcher set throughout the test unless abort updates it.
        let interval = Duration::from_secs(60);
        let poll = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        let rpc = run_with_input(&mut scheduler, id, &model, input, poll, |frame| {
            output.send(frame.clone()).map_err(io::Error::other)
        });
        let test_client = async move {
            let mut call = async |mut request: Value| {
                let id = request
                    .get("id")
                    .and_then(parse_non_nil_uuid)
                    .unwrap_or_else(Uuid::new_v4);
                request["id"] = json!(id);
                requests.send(Ok(request)).await.unwrap();
                loop {
                    let frame = replies.recv().await.unwrap();
                    if frame["type"] == "response" && frame["id"] == json!(id) {
                        break frame;
                    }
                }
            };
            // The editor already has text. Each queue fits alone. Joined with the
            // escaped paragraph breaks, the complete request fits exactly or is one byte over.
            let combined = format!("\n\nqueued ordinary\n\n{parked_text}\n\nnext parked input");
            let added = (serde_json::to_vec(&combined).unwrap().len() - 2) as u64;
            let size = json!({
                "bytes": MAX_REQUEST_BYTES - added + u64::from(oversized),
                "hasText": true, "hasImages": false
            });
            let abort = json!({
                "type":"abort","restoreQueue":true,"recoverParkedDeferred":1,
                "draftRequestSize":size.clone()
            });
            let interrupted = call(abort).await;
            let restored = if oversized {
                assert_eq!(interrupted["success"], false, "{interrupted}");
                assert!(interrupted["error"].as_str().unwrap().contains("4 MiB"));
                let state = call(json!({"type":"get_state"})).await;
                assert_eq!(state["data"]["isStreaming"], false);
                assert_eq!(state["data"]["pendingMessageCount"], 3);
                assert_eq!(
                    state["data"]["durableDeferredCompactionInputs"]["parkedInputs"],
                    true
                );
                let clear = call(json!({
                    "type":"clear_queue","includeContent":true,"recoverParkedDeferred":1,
                    "draftRequestSize":size
                }))
                .await;
                assert_eq!(clear["success"], false, "{clear}");
                assert!(clear["error"].as_str().unwrap().contains("4 MiB"));
                let saved = call(json!({"type":"durable_get_withdrawn_compaction_draft"})).await;
                assert_eq!(saved["success"], true, "{saved}");
                assert!(saved["data"].is_null());

                let recover_one = json!({
                    "type":"durable_get_withdrawn_compaction_draft","id":Uuid::new_v4(),
                    "partialAcknowledgement":true,"recoverNextParked":1
                });
                let next = call(recover_one.clone()).await;
                assert_eq!(next["success"], true, "{next}");
                assert_eq!(
                    next["data"]["inputs"],
                    json!([{
                        "submissionId":parked_id,"followUp":true,
                        "content":[{"type":"text","text":parked_text}]
                    }])
                );
                assert_eq!(call(recover_one).await, next);
                let acknowledged = call(json!({
                    "type":"durable_ack_withdrawn_compaction_input",
                    "operationId":operation,"withdrawalId":next["data"]["withdrawalId"],
                    "submissionId":parked_id
                }))
                .await;
                assert_eq!(acknowledged["success"], true, "{acknowledged}");
                call(json!({"type":"clear_queue","includeContent":true,"recoverParkedDeferred":1}))
                    .await
            } else {
                interrupted
            };
            assert_eq!(restored["success"], true, "{restored}");
            assert_eq!(restored["data"]["steering"], json!(["queued ordinary"]));
            let expected = if oversized {
                json!(["next parked input"])
            } else {
                json!([parked_text, "next parked input"])
            };
            assert_eq!(restored["data"]["followUp"], expected);
            let withdrawal = parse_non_nil_uuid(&restored["id"]).unwrap();

            let navigated = call(json!({
                "type":"navigate_entry","entryId":target,"summarize":true,"reserve_tokens":128
            }))
            .await;
            assert_eq!(navigated["success"], true, "{navigated}");
            assert_eq!(navigated["data"]["sessionId"], json!(id));
            assert!(
                navigated["data"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| {
                        message["role"] == "branchSummary"
                            && message["content"][0]["text"] == "fixture response"
                    })
            );
            let saved = call(json!({"type":"durable_get_withdrawn_compaction_draft"})).await;
            assert_eq!(saved["success"], true, "{saved}");
            assert_eq!(saved["data"]["withdrawalId"], json!(withdrawal));
            let saved_ids: Vec<_> = saved["data"]["inputs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|input| parse_non_nil_uuid(&input["submissionId"]).unwrap())
                .collect();
            let expected_ids = if oversized {
                vec![ordinary_id, last_parked_id]
            } else {
                vec![ordinary_id, parked_id, last_parked_id]
            };
            assert_eq!(saved_ids, expected_ids);
        };

        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(rpc, test_client)
        })
        .await
        .expect("abort and branch summarization should settle without polling or reconnecting");
        result.unwrap();
        scheduler.shutdown().await.unwrap();
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    async fn assert_activated_queue_is_preserved(abort: Option<bool>) {
        let dir = tempfile::tempdir().unwrap();
        let model = Arc::new(ModelStub {
            pause_deferred: true,
            ..Default::default()
        });
        let open = || {
            Scheduler::open_paused_with_provider_adapter(
                dir.path().join("db"),
                Options {
                    model: model.clone(),
                    tools: vec![],
                    restart_limit: 3,
                    max_turns: 5,
                    uncertain_policy: UncertainPolicy::RequireReconciliation,
                },
                model.clone(),
            )
            .unwrap()
        };
        let mut scheduler = open();
        let id = scheduler
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        let mut seen = HashSet::new();
        for prompt in ["first turn", "second turn"] {
            seen.insert(scheduler.submit(id, None, prompt.into()).unwrap());
            scheduler.wait(id).await.unwrap();
        }
        scheduler.select_provider_adapter(id, true).unwrap();
        let ordinary = scheduler
            .stage_input(id, "ordinary queue".into(), InputMode::Steer)
            .unwrap();
        let prior = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let operation = scheduler
            .request_foreground_manual_compaction(&prior, 0, None, true)
            .unwrap()
            .unwrap();

        // No await until withdrawal has committed, so the scheduled worker
        // cannot seal the operation on this current-thread test runtime.
        let earlier = Uuid::new_v4();
        scheduler
            .stage_foreground_compaction_input(
                &prior,
                operation,
                earlier,
                DEFERRED_PROMPT.into(),
                InputMode::FollowUp,
            )
            .unwrap();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        // The prior grant can still append after the new grant is issued.
        // An identical retry from the new grant must not transfer withdrawal rights.
        let later = Uuid::new_v4();
        for grant in [&prior, &authority] {
            scheduler
                .stage_foreground_compaction_input(
                    grant,
                    operation,
                    later,
                    "input from the prior grant".into(),
                    InputMode::FollowUp,
                )
                .unwrap();
        }
        scheduler
            .arm_foreground_compaction_inputs(authority.clone())
            .unwrap();
        let removed = Uuid::new_v4();
        let kept = Uuid::new_v4();
        for (submission, text) in [(removed, "withdraw me"), (kept, "keep me")] {
            scheduler
                .stage_foreground_compaction_input(
                    &authority,
                    operation,
                    submission,
                    text.into(),
                    InputMode::FollowUp,
                )
                .unwrap();
        }
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: true,
            deferred: DeferredInputs::Ready(authority),
        };
        let preview = pending_inputs::snapshot(&scheduler, id, &inputs).unwrap();
        assert_eq!(preview["total"], 5);
        assert_eq!(preview["editable"], 3);
        assert_eq!(
            preview["inputs"],
            json!([
                {"inputMode":"steer","text":"ordinary queue","imageCount":0},
                {"inputMode":"followUp","text":DEFERRED_PROMPT,"imageCount":0,"editable":false},
                {"inputMode":"followUp","text":"input from the prior grant","imageCount":0,"editable":false},
                {"inputMode":"followUp","text":"withdraw me","imageCount":0},
                {"inputMode":"followUp","text":"keep me","imageCount":0},
            ])
        );
        let request = json!({
            "type":"clear_queue", "includeContent":true,
            "deferredCompaction":{"operationId":operation, "submissionIds":[earlier, later, removed, Uuid::new_v4()]}
        });
        let data = clear_queue(&mut scheduler, id, &inputs, &mut seen, &request).unwrap();
        assert_eq!(data["steering"], json!(["ordinary queue"]));
        assert_eq!(data["inputs"][0]["inputMode"], "steer");
        assert_eq!(
            data["deferredCompaction"]["submissionIds"],
            json!([removed])
        );
        assert!(seen.contains(&ordinary));
        let preview = pending_inputs::snapshot(&scheduler, id, &inputs).unwrap();
        assert_eq!(preview["total"], 3);
        assert_eq!(preview["editable"], 1);
        assert_eq!(preview["inputs"][2]["text"], "keep me");
        let repeated = clear_queue(&mut scheduler, id, &inputs, &mut seen, &request).unwrap();
        assert_eq!(repeated["inputs"], json!([]));
        assert_eq!(repeated["deferredCompaction"]["submissionIds"], json!([]));

        let prior_inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: true,
            deferred: DeferredInputs::Ready(prior),
        };
        let foreign = json!({
            "type":"clear_queue", "includeContent":true,
            "deferredCompaction":{"operationId":operation, "submissionIds":[kept]}
        });
        let reply = clear_queue(&mut scheduler, id, &prior_inputs, &mut seen, &foreign).unwrap();
        assert_eq!(reply["inputs"], json!([]));
        assert_eq!(reply["deferredCompaction"]["submissionIds"], json!([]));

        let authority = inputs.deferred.authority().unwrap();
        assert_eq!(
            scheduler
                .foreground_compaction_batch_status(authority, operation)
                .unwrap()
                .submission_ids,
            [earlier, later, kept]
        );
        assert!(matches!(
            scheduler.stage_foreground_compaction_input(
                authority,
                operation,
                removed,
                "withdraw me".into(),
                InputMode::FollowUp,
            ),
            Err(Error::Invalid(_))
        ));

        let queued = scheduler
            .stage_input(id, "ordinary queued input".into(), InputMode::Steer)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), model.deferred_started.notified())
            .await
            .unwrap();
        let mut active = None;
        let mut tools = None;
        let mut retries = RetryEvents::default();
        if let Some(recover_on_abort) = abort {
            let mut reply = Value::Null;
            let withdrawal = Uuid::new_v4();
            let mut request = json!({"type":"abort","id":withdrawal,"restoreQueue":true});
            if recover_on_abort {
                request["recoverParkedDeferred"] = json!(1);
            }
            respond(
                &mut scheduler,
                id,
                "fixture",
                &inputs,
                &mut active,
                &mut seen,
                &mut tools,
                &mut retries,
                Ok(request),
                |frame| {
                    if frame["id"] == json!(withdrawal) {
                        reply = frame.clone();
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
            assert_eq!(reply["success"], true, "{reply}");
            assert_eq!(reply["data"]["steering"], json!(["ordinary queued input"]));
            let state = scheduler.conversation(id).unwrap();
            assert!(state.running_submission().is_none());
            assert!(!state.has_runnable_input());
            assert!(seen.contains(&queued));
            let expected = json!(["input from the prior grant", "keep me"]);
            if recover_on_abort {
                assert_eq!(reply["data"]["followUp"], expected);
                assert_eq!(
                    reply["data"]["parkedWithdrawal"]["operationId"],
                    json!(operation)
                );
                assert_eq!(state.parked_deferred_compaction_operation(), None);
            } else {
                assert_eq!(reply["data"]["followUp"], json!([]));
                assert_eq!(
                    state.parked_deferred_compaction_operation(),
                    Some(operation)
                );
                for id in [later, kept] {
                    assert!(
                        state
                            .submissions
                            .iter()
                            .any(|input| { input.id == id && input.status == Status::Queued })
                    );
                }
            }

            // Lose the Esc reply or leave the queue parked, then reconnect.
            scheduler.shutdown().await.unwrap();
            let mut reopened = open();
            let authority = reopened
                .deferred_compaction_authority(id, |_| Ok(()))
                .unwrap();
            reopened
                .arm_foreground_compaction_inputs(authority.clone())
                .unwrap();
            let inputs = RpcInputContext {
                provider: crate::TEST_ROUTE,
                has_image_adapter: true,
                deferred: DeferredInputs::Ready(authority.clone()),
            };
            assert!(!reopened.conversation(id).unwrap().has_runnable_input());
            let clear = json!({"type":"clear_queue","id":withdrawal,"includeContent":true,
                "recoverParkedDeferred":1});
            if !recover_on_abort {
                let stale = recover_parked_queue(
                    &mut reopened,
                    &authority,
                    Some(Uuid::new_v4()),
                    Uuid::new_v4(),
                    None,
                    &mut seen,
                )
                .unwrap();
                assert_eq!(stale["inputs"], json!([]));
                let reply = clear_queue(&mut reopened, id, &inputs, &mut seen, &clear).unwrap();
                assert_eq!(reply["followUp"], expected);
                assert_eq!(reply["parkedWithdrawal"]["withdrawalId"], json!(withdrawal));
            }
            let saved =
                serde_json::to_value(reopened.deferred_withdrawal_draft(&authority).unwrap())
                    .unwrap();
            assert_eq!(saved["operationId"], json!(operation));
            assert_eq!(saved["withdrawalId"], json!(withdrawal));
            let saved_inputs = saved["inputs"].as_array().unwrap();
            let saved_ids: Vec<_> = saved_inputs
                .iter()
                .filter(|input| input["followUp"] == true)
                .map(|input| input["submissionId"].clone())
                .collect();
            assert_eq!(saved_ids, [json!(later), json!(kept)]);
            assert!(
                saved_inputs
                    .iter()
                    .all(|input| input["submissionId"] != json!(earlier))
            );
            let repeated = clear_queue(&mut reopened, id, &inputs, &mut seen, &clear).unwrap();
            assert_eq!(repeated["inputs"], json!([]));
            assert!(repeated.get("parkedWithdrawal").is_none());

            let tree = session_history::snapshot(&reopened, id)
                .unwrap()
                .entries_after(None)
                .unwrap();
            let entry = parse_non_nil_uuid(&tree["entries"][0]["id"]).unwrap();
            assert!(reopened.plan_session_branch_summary(id, entry).is_ok());
            reopened
                .acknowledge_deferred_withdrawal_draft(&authority, operation, withdrawal)
                .unwrap();
            assert!(!reopened.has_deferred_withdrawal_draft(&authority).unwrap());

            let content = "input from the prior grant\n\nkeep me";
            let replay = reopened.submit(id, None, content.into()).unwrap();
            reopened.wait(id).await.unwrap();
            let state = reopened.conversation(id).unwrap();
            assert_eq!(
                state
                    .messages
                    .iter()
                    .filter(|message| {
                        matches!(message, Message::User { content: text } if text == content)
                    })
                    .count(),
                1
            );
            assert!(state.submissions.iter().any(|input| {
                input.id == replay && matches!(input.status, Status::Done { .. })
            }));
            for id in [later, kept] {
                assert!(state.submissions.iter().any(|input| {
                    input.id == id && matches!(input.status, Status::Unanswered { .. })
                }));
            }
            reopened.shutdown().await.unwrap();
            return;
        }

        // The summary settled before the scoped request was handled. Lose the
        // reply after commit and recover just the ordinary input on reopening.
        let withdrawal = Uuid::new_v4();
        let late = json!({
            "type":"clear_queue", "id":withdrawal, "includeContent":true,
            "deferredCompaction":{"operationId":operation, "submissionIds":[earlier, later, kept],
                "retainForRecovery":1}
        });
        let result = respond(
            &mut scheduler,
            id,
            "fixture",
            &inputs,
            &mut active,
            &mut seen,
            &mut tools,
            &mut retries,
            Ok(late),
            |frame| {
                assert_eq!(frame["success"], true, "{frame}");
                assert_eq!(frame["data"]["steering"], json!(["ordinary queued input"]));
                assert_eq!(
                    frame["data"]["deferredCompaction"],
                    json!({"operationId":operation,"submissionIds":[],"withdrawalId":withdrawal})
                );
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            },
        )
        .await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        let state = scheduler.conversation(id).unwrap();
        assert_eq!(state.running_submission().unwrap().id, earlier);
        let preview = pending_inputs::snapshot(&scheduler, id, &inputs).unwrap();
        assert_eq!(preview["inputs"], json!([]));
        assert_eq!(preview["total"], 0);
        assert!(
            state
                .submissions
                .iter()
                .any(|input| { input.id == kept && input.status == Status::Queued })
        );
        // After the completion event, Alt+Up sends clear_queue without a scope.
        let new_ordinary = scheduler
            .submit_with_mode(
                id,
                None,
                "ordinary after compaction".into(),
                InputMode::Steer,
            )
            .unwrap();
        let unscoped = json!({"type":"clear_queue","includeContent":true});
        let reply = clear_queue(&mut scheduler, id, &inputs, &mut seen, &unscoped).unwrap();
        assert_eq!(reply["steering"], json!(["ordinary after compaction"]));
        assert_eq!(reply["followUp"], json!([]));
        assert_eq!(reply["inputs"].as_array().unwrap().len(), 1);
        assert!(seen.contains(&new_ordinary));
        assert!(!seen.contains(&kept));
        let parked = json!({"type":"clear_queue","id":Uuid::new_v4(),"includeContent":true,
            "recoverParkedDeferred":1});
        let reply = clear_queue(&mut scheduler, id, &inputs, &mut seen, &parked).unwrap();
        assert_eq!(reply["inputs"], json!([]));
        assert!(reply.get("parkedWithdrawal").is_none());
        let state = scheduler.conversation(id).unwrap();
        assert_eq!(state.running_submission().unwrap().id, earlier);
        assert!(state.submissions.iter().any(|input| {
            input.id == new_ordinary && matches!(input.status, Status::Unanswered { .. })
        }));
        assert!(
            state
                .submissions
                .iter()
                .any(|input| { input.id == kept && input.status == Status::Queued })
        );

        model.finish_deferred.notify_one();
        scheduler.wait(id).await.unwrap();
        let state = scheduler.conversation(id).unwrap();
        assert!(state.submissions.iter().all(|input| input.id != removed));
        assert!(state.submissions.iter().any(|input| {
            input.id == ordinary && matches!(input.status, Status::Unanswered { .. })
        }));
        assert_eq!(
            scheduler
                .foreground_compaction_batch_status(authority, operation)
                .unwrap()
                .submission_ids,
            [earlier, later, kept]
        );
        assert!(state.submissions.iter().any(|input| input.id == earlier));
        assert!(state.submissions.iter().any(|input| input.id == later));
        assert!(
            state
                .submissions
                .iter()
                .any(|input| { input.id == kept && matches!(input.status, Status::Done { .. }) })
        );
        scheduler.shutdown().await.unwrap();

        let reopened = open();
        let grant = reopened
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let saved = reopened.deferred_withdrawal_draft(&grant).unwrap().unwrap();
        assert_eq!(
            serde_json::to_value(saved).unwrap(),
            json!({
                "conversationId":id, "operationId":operation, "withdrawalId":withdrawal,
                "inputs":[{"submissionId":queued, "followUp":false,
                    "content":[{"type":"text","text":"ordinary queued input"}]}]
            })
        );
        reopened
            .acknowledge_deferred_withdrawal_draft(&grant, operation, withdrawal)
            .unwrap();
        assert!(
            reopened
                .deferred_withdrawal_draft(&grant)
                .unwrap()
                .is_none()
        );
        reopened.shutdown().await.unwrap();
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn pending_preview_prioritizes_steering_before_the_row_limit() {
        let dir = tempfile::tempdir().unwrap();
        let model = Arc::new(ModelStub::default());
        let mut scheduler = Scheduler::open_paused_with_provider_adapter(
            dir.path().join("db"),
            Options {
                model: model.clone(),
                tools: vec![],
                restart_limit: 3,
                max_turns: 5,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            },
            model,
        )
        .unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        for prompt in ["first turn", "second turn"] {
            scheduler.submit(id, None, prompt.into()).unwrap();
            scheduler.wait(id).await.unwrap();
        }
        scheduler.select_provider_adapter(id, true).unwrap();
        let prior = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let operation = scheduler
            .request_foreground_manual_compaction(&prior, 0, None, true)
            .unwrap()
            .unwrap();
        // There is no await between starting compaction and reading the preview.
        for n in 0..8 {
            scheduler
                .stage_foreground_compaction_input(
                    &prior,
                    operation,
                    Uuid::new_v4(),
                    format!("prior follow-up {n}"),
                    InputMode::FollowUp,
                )
                .unwrap();
        }
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        scheduler
            .stage_foreground_compaction_input(
                &authority,
                operation,
                Uuid::new_v4(),
                "current steering".into(),
                InputMode::Steer,
            )
            .unwrap();
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: true,
            deferred: DeferredInputs::Ready(authority),
        };
        let preview = pending_inputs::snapshot(&scheduler, id, &inputs).unwrap();
        assert_eq!(preview["total"], 9);
        assert_eq!(preview["editable"], 1);
        let rows = preview["inputs"].as_array().unwrap();
        assert_eq!(rows.len(), 8);
        assert_eq!(
            rows[0],
            json!({"inputMode":"steer","text":"current steering","imageCount":0})
        );
        for (n, row) in rows[1..].iter().enumerate() {
            assert_eq!(
                *row,
                json!({
                    "inputMode":"followUp","text":format!("prior follow-up {n}"),
                    "imageCount":0,"editable":false
                })
            );
        }
        scheduler.wait(id).await.unwrap();
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn follow_up_publishes_compaction_end_before_the_activated_turn() {
        let dir = tempfile::tempdir().unwrap();
        let model = Arc::new(ModelStub {
            pause_deferred: true,
            ..Default::default()
        });
        let mut scheduler = Scheduler::open_paused_with_provider_adapter(
            dir.path().join("db"),
            Options {
                model: model.clone(),
                tools: vec![],
                restart_limit: 3,
                max_turns: 5,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            },
            model.clone(),
        )
        .unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        let mut seen = HashSet::new();
        for prompt in ["first turn", "second turn"] {
            seen.insert(scheduler.submit(id, None, prompt.into()).unwrap());
            scheduler.wait(id).await.unwrap();
        }

        scheduler.select_provider_adapter(id, true).unwrap();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        scheduler
            .arm_foreground_compaction_inputs(authority.clone())
            .unwrap();
        let operation = scheduler
            .request_foreground_manual_compaction(&authority, 0, None, true)
            .unwrap()
            .unwrap();
        let submission = Uuid::new_v4();
        // Admission and staging run synchronously on this test's current-thread
        // runtime, before the scheduled compaction can make progress.
        scheduler
            .stage_foreground_compaction_input(
                &authority,
                operation,
                submission,
                DEFERRED_PROMPT.into(),
                InputMode::FollowUp,
            )
            .unwrap();

        // The model gate holds the activated input at Running without an RPC poll.
        tokio::time::timeout(Duration::from_secs(10), model.deferred_started.notified())
            .await
            .unwrap();
        assert_eq!(
            scheduler
                .conversation(id)
                .unwrap()
                .running_submission()
                .unwrap()
                .id,
            submission
        );
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: true,
            deferred: DeferredInputs::Ready(authority),
        };
        let mut retries = RetryEvents {
            compaction: Some(ActiveCompaction::new(operation)),
            ..Default::default()
        };
        let mut active = None;
        let mut tools = None;
        let mut frames = Vec::new();
        assert_eq!(
            respond(
                &mut scheduler,
                id,
                "fixture",
                &inputs,
                &mut active,
                &mut seen,
                &mut tools,
                &mut retries,
                Ok(json!({"type":"follow_up","id":"next","message":"later input"})),
                |frame| {
                    frames.push(frame.clone());
                    Ok(())
                },
            )
            .await
            .unwrap(),
            Some(true)
        );

        assert_eq!(
            frames
                .iter()
                .map(|frame| frame["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "durable_compaction_end",
                "agent_start",
                "message_start",
                "message_end",
                "response"
            ],
            "{frames:?}"
        );
        assert_eq!(
            frames[0],
            json!({
                "type": "durable_compaction_end", "operationId": operation, "status": "Applied",
                "error": null, "deferredInputs": {
                    "operationId": operation, "submissionIds": [submission], "disposition": "activated"
                }
            })
        );
        assert_eq!(frames[2]["durableSubmissionId"], json!(submission));
        assert_eq!(frames[4]["data"]["disposition"], "queued");
        assert!(retries.compaction.is_none());

        advance(
            &mut scheduler,
            id,
            &inputs,
            &mut active,
            &mut seen,
            &mut tools,
            &mut retries,
            |frame| panic!("poll repeated the input handler's event: {frame}"),
        )
        .await
        .unwrap();
        model.finish_deferred.notify_one();
        scheduler.wait(id).await.unwrap();
    }

    #[cfg(feature = "experimental-compaction-deferred")]
    #[tokio::test]
    async fn rpc_tracks_a_foreground_retry_until_the_inner_status_settles() {
        use pi_rs_durable::runtime::{ManualCompaction, ManualCompactionStatus as Status};

        let dir = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open_paused(
            dir.path().join("db"),
            Options {
                model: Arc::new(ModelStub::default()),
                tools: vec![],
                restart_limit: 3,
                max_turns: 5,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            },
        )
        .unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        let mut state = scheduler.conversation(id).unwrap();
        let operation = Uuid::new_v4();
        let mut tracked = Some(ActiveCompaction::new(operation));
        let inputs = RpcInputContext {
            provider: crate::TEST_ROUTE,
            has_image_adapter: false,
            deferred: DeferredInputs::Disabled,
        };
        // A companion reopening the store can observe a foreground operation
        // even if it didn't admit the operation itself.
        state.manual_compactions.push(ManualCompaction {
            id: operation,
            status: Status::ForegroundDeferredV1(Box::new(Status::Running)),
        });
        publish_compaction_end(
            &scheduler,
            &inputs,
            &mut tracked,
            &state,
            false,
            None,
            |_| panic!("published the retrying operation as settled"),
        )
        .unwrap();
        assert_eq!(
            tracked.as_ref().map(|active| active.operation),
            Some(operation)
        );

        state.manual_compactions.last_mut().unwrap().status =
            Status::ForegroundDeferredV1(Box::new(Status::Applied));
        let mut frames = Vec::new();
        publish_compaction_end(
            &scheduler,
            &inputs,
            &mut tracked,
            &state,
            true,
            Some("the deferred turn failed to prepare its provider"),
            |frame| {
                frames.push(frame.clone());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            frames,
            [
                json!({"type":"durable_compaction_end", "operationId":operation, "status":"Applied", "error":null})
            ]
        );
        assert!(tracked.is_none());
    }
}

#[cfg(test)]
mod occurrence_tests {
    use super::*;
    use pi_rs_core::{ModelMetadata, TreeSummary, Usage, UsageCostBreakdown};
    use pi_rs_durable::runtime::{Harness, Options, SessionTree};

    struct BranchSummaryFixtureModel;

    #[async_trait::async_trait]
    impl pi_rs_core::Model for BranchSummaryFixtureModel {
        async fn stream(
            &self,
            _: pi_rs_core::ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use futures_util::{StreamExt, stream};
            use pi_rs_core::ModelEvent;

            Ok(stream::iter([
                Ok(ModelEvent::Text("Recorded answer".into())),
                Ok(ModelEvent::Complete {
                    calls: Vec::new(),
                    usage: None,
                }),
            ])
            .boxed())
        }
    }

    fn branch_summary_options() -> Options {
        Options {
            model: Arc::new(BranchSummaryFixtureModel),
            tools: Vec::new(),
            restart_limit: 3,
            max_turns: 5,
            uncertain_policy: pi_rs_durable::recovery::UncertainPolicy::RequireReconciliation,
        }
    }

    async fn recorded_branch(db: &std::path::Path) -> (Harness, Uuid, SessionTree) {
        let mut harness = Harness::open_paused(db, branch_summary_options()).unwrap();
        let id = harness
            .create_conversation(pi_rs_durable::runtime::Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        harness
            .submit_and_run(
                id,
                None,
                "Recorded prompt".into(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        let tree = harness
            .session_tree(&harness.session_entries_start(id).unwrap())
            .unwrap();
        (harness, id, tree)
    }

    fn branch_summary_fixture_route() -> RoutedModel {
        RoutedModel {
            target: std::sync::RwLock::new(super::super::Target {
                route: crate::TEST_ROUTE,
                client: Arc::new(BranchSummaryFixtureModel),
                suffix: String::new(),
                pi: None,
            }),
            host: None,
            has_coding_tools: false,
            has_image_adapter: false,
            #[cfg(feature = "experimental-compaction-deferred")]
            resume_deferred_compaction_inputs: false,
        }
    }

    #[tokio::test]
    async fn branch_summary_hook_sees_ordered_tool_results_excluded_from_model_request() {
        use futures_util::{StreamExt, stream};
        use pi_rs_core::{
            Model, ModelEvent, ModelRequest, ModelStream, Tool, ToolContext, ToolSpec,
        };
        use pi_rs_durable::{
            extension::{BranchSummaryRequest, Extension, Hook},
            recovery::ReplayPolicy,
            runtime::{Config, RegisteredTool, SessionMessageEntry},
        };
        use std::sync::Mutex;

        const IMAGE: &str = "aGk=";
        const TOOL_TEXT: &str = "Fixture image description";
        const TOOL_ERROR: &str = "Fixture read failure";

        #[derive(Default)]
        struct FixtureModel(Mutex<Vec<ModelRequest>>);

        #[async_trait::async_trait]
        impl Model for FixtureModel {
            async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
                let mut requests = self.0.lock().unwrap();
                requests.push(request);
                let (text, calls) = match requests.len() {
                    1 => (
                        "Inspecting",
                        [("image", true), ("failure", false)]
                            .map(|(id, image)| ToolCall {
                                id: id.into(),
                                name: "inspect".into(),
                                arguments: json!({"image":image}).to_string(),
                            })
                            .to_vec(),
                    ),
                    2 => ("Inspection finished", Vec::new()),
                    3 => ("Generated summary", Vec::new()),
                    other => panic!("unexpected model request {other}"),
                };
                Ok(stream::iter([
                    Ok(ModelEvent::Text(text.into())),
                    Ok(ModelEvent::Complete { calls, usage: None }),
                ])
                .boxed())
            }
        }

        struct FixtureTool;

        #[async_trait::async_trait]
        impl Tool for FixtureTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "inspect".into(),
                    description: String::new(),
                    parameters: json!({"type":"object","properties":{"image":{"type":"boolean"}}}),
                }
            }

            async fn invoke(&self, args: Value, _: ToolContext) -> Outcome {
                if args["image"] == true {
                    Outcome::Structured {
                        data: json!({"content":[
                            {"type":"text","text":TOOL_TEXT},
                            {"type":"image","mimeType":"image/png","data":IMAGE}
                        ]}),
                        attachments: Vec::new(),
                    }
                } else {
                    Outcome::Failed(TOOL_ERROR.into())
                }
            }
        }

        #[derive(Default)]
        struct CaptureBranch(Mutex<Vec<SessionMessageEntry>>);

        #[async_trait::async_trait]
        impl Hook for CaptureBranch {
            async fn before_branch_summary(
                &self,
                request: &BranchSummaryRequest<'_>,
                _: &CancellationToken,
            ) -> Result<Option<pi_rs_core::TreeDecision>, String> {
                self.0.lock().unwrap().extend_from_slice(request.messages);
                Ok(None)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let client = Arc::new(FixtureModel::default());
        let options = || Options {
            model: client.clone(),
            tools: vec![RegisteredTool {
                tool: Arc::new(FixtureTool),
                replay: ReplayPolicy::Safe,
            }],
            ..branch_summary_options()
        };
        let mut harness = Harness::open_paused(&db, options()).unwrap();
        let id = harness
            .create_conversation(Config {
                model: "fixture".into(),
                system_prompt: String::new(),
                max_output_tokens: 32,
            })
            .unwrap();
        harness
            .submit_and_run(
                id,
                None,
                "Inspect the branch".into(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        let tree = harness
            .session_tree(&harness.session_entries_start(id).unwrap())
            .unwrap();
        let ids: Vec<_> = tree.entries.iter().map(|node| node.entry.id()).collect();
        let target = ids[0];
        drop(harness);

        let mut scheduler = Scheduler::open_paused(&db, options()).unwrap();
        let hook = Arc::new(CaptureBranch::default());
        scheduler
            .install_extension(Extension {
                name: "capture-branch".into(),
                hooks: vec![hook.clone()],
                ..Default::default()
            })
            .unwrap();
        scheduler
            .select_extensions(id, vec!["capture-branch".into()])
            .unwrap();

        let route = branch_summary_fixture_route();
        route.target.write().unwrap().client = client.clone();
        let request = json!({"type":"navigate_entry","entryId":target,"summarize":true});
        let mut pending = start_summary(&scheduler, &route, id, false, &request).unwrap();
        let (plan, result) = (&mut pending.task).await.unwrap();
        let (decision, generated) = result.unwrap();

        {
            let seen = hook.0.lock().unwrap();
            let [_, _, image, failure, _] = seen.as_slice() else {
                panic!("expected the full abandoned branch with both tool results");
            };
            assert_eq!(
                seen.iter()
                    .map(|entry| entry.history.id)
                    .collect::<Vec<_>>(),
                ids
            );
            let Message::Tool {
                call_id,
                content,
                is_error: false,
                ..
            } = &image.message
            else {
                panic!("expected the successful image result");
            };
            assert_eq!(call_id, "image");
            let blocks = match &image.blocks {
                Some(blocks) => json!(blocks),
                None => serde_json::from_str::<Value>(content).unwrap()["data"]["content"].clone(),
            };
            assert_eq!(
                blocks,
                json!([
                    {"type":"text","text":TOOL_TEXT},
                    {"type":"image","mimeType":"image/png","data":IMAGE}
                ])
            );
            assert!(matches!(
                &failure.message,
                Message::Tool { call_id, content, is_error: true, .. }
                    if call_id == "failure" && content.contains(TOOL_ERROR)
            ));
        }

        {
            let requests = client.0.lock().unwrap();
            let [_, _, summary_request] = requests.as_slice() else {
                panic!("expected a model request for the branch summary");
            };
            let [Message::System { .. }, Message::User { content }] =
                summary_request.messages.as_slice()
            else {
                panic!("expected only the summary instructions and conversation excerpt");
            };
            let (excerpt, _) = content.split_once("</conversation>").unwrap();
            assert_eq!(
                excerpt,
                concat!(
                    "<conversation>\nUser: Inspect the branch\n\nAssistant: Inspecting\n",
                    "Tool call inspect: {\"image\":true}\nTool call inspect: {\"image\":false}\n\n",
                    "Assistant: Inspection finished\n"
                )
            );
        }

        let draft = scheduler
            .finish_session_branch_summary_with_accounting(plan, generated, decision)
            .unwrap()
            .unwrap();
        assert_eq!(draft.history.id, target);
        scheduler.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn ordinary_navigation_applies_selected_hooks_and_preserves_the_editor_draft() {
        use pi_rs_core::TreeDecision;
        use pi_rs_durable::extension::{BranchSummaryRequest, Extension, Hook};
        use std::sync::atomic::AtomicBool;

        struct Guard {
            target: Uuid,
            cancel: Arc<AtomicBool>,
            calls: Arc<AtomicU64>,
        }

        #[async_trait::async_trait]
        impl Hook for Guard {
            async fn before_branch_summary(
                &self,
                request: &BranchSummaryRequest<'_>,
                cancel: &CancellationToken,
            ) -> Result<Option<TreeDecision>, String> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(request.target, self.target);
                assert_eq!(request.messages.len(), 2);
                if request.instructions == Some("cancel token") {
                    cancel.cancel();
                }
                Ok(Some(TreeDecision {
                    cancel: self.cancel.load(Ordering::Relaxed),
                    label: Some("Reopened prompt".into()),
                    summary: Some(TreeSummary {
                        summary: "The user skipped this summary".into(),
                        details: None,
                        usage: None,
                    }),
                    ..Default::default()
                }))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let (harness, id, original) = recorded_branch(&db).await;
        drop(harness);
        let mut scheduler = Scheduler::open_paused(&db, branch_summary_options()).unwrap();
        let model = branch_summary_fixture_route();
        let prompt = original.entries[0].entry.id();
        let leaf = original.leaf_id.unwrap();
        let cancel = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicU64::new(0));
        scheduler
            .install_extension(Extension {
                name: "navigation-guard".into(),
                hooks: vec![Arc::new(Guard {
                    target: prompt,
                    cancel: cancel.clone(),
                    calls: calls.clone(),
                })],
                ..Default::default()
            })
            .unwrap();

        let request = json!({
            "type":"navigate_entry", "id":"navigate", "entryId":prompt, "summarize":false
        });
        let switched = switch_session_entry(&mut scheduler, &model, id, false, &request)
            .await
            .unwrap();
        assert_eq!(switched.state.id, id);
        assert!(switched.history.is_empty());
        let draft = switched.draft.unwrap();
        assert_eq!(draft["content"][0]["text"], "Recorded prompt");
        scheduler.checkout_session_entry(id, leaf).unwrap();
        scheduler
            .select_extensions(id, vec!["navigation-guard".into()])
            .unwrap();

        let before_cancel = scheduler.session_entries_start(id).unwrap();
        assert!(
            scheduler
                .navigate_session_entry(id, leaf)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            scheduler.navigate_session_entry(id, prompt),
            Err(Error::Invalid(reason)) if reason.contains("plan_session_navigation")
        ));

        let plan = scheduler.plan_session_branch_summary(id, prompt).unwrap();
        assert!(matches!(
            scheduler.finish_session_branch_summary(plan, Some("Supplied summary".into())),
            Err(Error::Invalid(reason)) if reason.contains("before_summary_with_accounting")
        ));

        let same_leaf = json!({"type":"navigate_entry", "entryId":leaf, "summarize":false});
        let unchanged = switch_session_entry(&mut scheduler, &model, id, false, &same_leaf)
            .await
            .unwrap();
        assert!(unchanged.draft.is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.session_entries_start(id).unwrap(), before_cancel);
        let error = switch_session_entry(&mut scheduler, &model, id, false, &request)
            .await
            .err()
            .expect("the selected hook should cancel plain navigation");
        assert_eq!(
            response(&request, Err(error)),
            json!({
                "type":"response", "command":"navigate_entry", "id":"navigate",
                "success":false, "error":"Branch summary cancelled"
            })
        );
        assert_eq!(scheduler.session_entries_start(id).unwrap(), before_cancel);
        assert_eq!(scheduler.session_tree(&before_cancel).unwrap(), original);

        cancel.store(false, Ordering::Relaxed);
        let mut cancel_in_hook = request.clone();
        cancel_in_hook["instructions"] = json!("cancel token");
        let cancelled =
            switch_session_entry(&mut scheduler, &model, id, false, &cancel_in_hook).await;
        assert_eq!(cancelled.err().as_deref(), Some("Branch summary cancelled"));
        assert_eq!(scheduler.session_entries_start(id).unwrap(), before_cancel);

        let switched = switch_session_entry(&mut scheduler, &model, id, false, &request)
            .await
            .unwrap();
        assert_eq!(switched.draft, Some(draft.clone()));
        assert!(switched.history.is_empty());
        let history = session_history::snapshot(&scheduler, id)
            .unwrap()
            .entries_after(None)
            .unwrap();
        let entries = history["entries"].as_array().unwrap();
        assert_eq!(entries.len(), original.entries.len() + 1);
        assert_eq!(entries.last().unwrap()["type"], "label");
        assert_eq!(entries.last().unwrap()["targetId"], json!(prompt));
        assert_eq!(entries.last().unwrap()["label"], "Reopened prompt");

        scheduler.checkout_session_entry(id, leaf).unwrap();
        scheduler.shutdown().await.unwrap();

        let mut scheduler = Scheduler::open_paused(&db, branch_summary_options()).unwrap();
        let sdk_draft = scheduler
            .navigate_session_entry(id, prompt)
            .unwrap()
            .unwrap();
        assert_eq!(session_history::editor_draft(&sdk_draft), draft);
        scheduler.checkout_session_entry(id, leaf).unwrap();

        let request = json!({"type":"navigate_entry", "entryId":prompt});
        let switched = switch_session_entry(&mut scheduler, &model, id, false, &request)
            .await
            .unwrap();
        assert_eq!(switched.draft, Some(draft.clone()));
        assert!(switched.history.is_empty());

        scheduler.checkout_session_entry(id, leaf).unwrap();
        let request = json!({"type":"navigate_entry", "entryId":prompt, "summarize":true});
        let mut pending = start_summary(&scheduler, &model, id, false, &request).unwrap();
        let (plan, result) = (&mut pending.task).await.unwrap();
        let (decision, generated) = result.unwrap();
        assert!(decision.decision.summary.is_none());
        assert!(generated.is_some());
        let returned_draft = scheduler
            .finish_session_branch_summary_with_accounting(plan, generated, decision)
            .unwrap()
            .unwrap();
        assert_eq!(session_history::editor_draft(&returned_draft), draft);
        let history = session_history::snapshot(&scheduler, id)
            .unwrap()
            .entries_after(None)
            .unwrap();
        let summary = history["entries"].as_array().unwrap().last().unwrap();
        assert_eq!(summary["id"], history["leafId"]);
        assert_eq!(summary["type"], "branch_summary");
        assert_eq!(summary["summary"], "Recorded answer");
        assert!(summary.get("fromHook").is_none());
        scheduler.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rpc_abort_cancels_navigation_while_the_hook_is_pending() {
        assert_rpc_abort_cancels_navigation(1, false).await;
    }

    #[tokio::test]
    async fn rpc_abort_cancels_navigation_with_a_full_request_queue() {
        assert_rpc_abort_cancels_navigation(REQUEST_QUEUE_CAPACITY, false).await;
    }

    #[tokio::test]
    async fn rpc_abort_cancels_navigation_after_rejecting_queue_overflow() {
        assert_rpc_abort_cancels_navigation(REQUEST_QUEUE_CAPACITY, true).await;
    }

    async fn assert_rpc_abort_cancels_navigation(queued_count: usize, test_overflow: bool) {
        use pi_rs_core::TreeDecision;
        use pi_rs_durable::extension::{BranchSummaryRequest, Extension, Hook};
        use tokio::sync::mpsc;

        struct LabelHook(mpsc::Sender<CancellationToken>);

        #[async_trait::async_trait]
        impl Hook for LabelHook {
            async fn before_session_navigation(
                &self,
                request: &BranchSummaryRequest<'_>,
                user_wants_summary: bool,
                cancel: &CancellationToken,
            ) -> Result<Option<BranchSummaryDecision>, String> {
                assert!(!user_wants_summary);
                if request.instructions == Some("pause") {
                    self.0.send(cancel.clone()).await.unwrap();
                    std::future::pending::<()>().await;
                }
                Ok(Some(
                    TreeDecision {
                        label: Some("Edited prompt".into()),
                        ..Default::default()
                    }
                    .into(),
                ))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let (harness, id, original) = recorded_branch(&db).await;
        drop(harness);
        let mut scheduler = Scheduler::open_paused(&db, branch_summary_options()).unwrap();
        let (started, mut hook_started) = mpsc::channel(1);
        scheduler
            .install_extension(Extension {
                name: "navigation-label".into(),
                hooks: vec![Arc::new(LabelHook(started))],
                ..Default::default()
            })
            .unwrap();
        scheduler
            .select_extensions(id, vec!["navigation-label".into()])
            .unwrap();

        let target = original.entries[0].entry.id();
        let before = session_history::snapshot(&scheduler, id)
            .unwrap()
            .entries_after(None)
            .unwrap();
        let model = branch_summary_fixture_route();
        let (requests, input) = mpsc::channel(REQUEST_QUEUE_CAPACITY);
        let (output, mut replies) = mpsc::unbounded_channel::<Value>();
        let poll = tokio::time::interval(Duration::from_millis(50));
        let rpc = run_with_input(&mut scheduler, id, &model, input, poll, |frame| {
            output.send(frame.clone()).map_err(io::Error::other)
        });
        let client = async {
            for summarize in [Some(false), None] {
                let mut request = json!({
                    "type":"navigate_entry", "id":"navigate", "entryId":target,
                    "instructions":"pause"
                });
                if let Some(summarize) = summarize {
                    request["summarize"] = json!(summarize);
                }
                requests.send(Ok(request.clone())).await.unwrap();
                let cancellation = hook_started.recv().await.unwrap();
                let queued: Vec<_> = (0..queued_count)
                    .map(|id| json!({"type":"get_entries", "id":id}))
                    .collect();
                for list in &queued {
                    requests.send(Ok(list.clone())).await.unwrap();
                }
                if test_overflow {
                    let overflow = json!({
                        "type":"set_session_name", "id":"overflow", "name":"Do not rename"
                    });
                    requests.send(Ok(overflow.clone())).await.unwrap();
                    requests.send(Ok(json!([]))).await.unwrap();
                    let invalid = serde_json::from_str::<Value>("{").unwrap_err().to_string();
                    requests.send(Err(invalid.clone())).await.unwrap();

                    assert_eq!(
                        replies.recv().await.unwrap(),
                        response(&overflow, Err("Navigation request queue is full".into()))
                    );
                    assert_eq!(
                        replies.recv().await.unwrap(),
                        response(&Value::Null, Err("RPC request must be an object".into()))
                    );
                    assert_eq!(
                        replies.recv().await.unwrap(),
                        response(&Value::Null, Err(invalid))
                    );
                    assert!(!cancellation.is_cancelled());
                }
                let abort = json!({"type":"abort", "id":"stop"});
                requests.send(Ok(abort.clone())).await.unwrap();

                assert_eq!(
                    replies.recv().await.unwrap(),
                    response(&request, Err("Branch summary cancelled".into()))
                );
                assert_eq!(replies.recv().await.unwrap(), response(&abort, Ok(None)));
                assert!(cancellation.is_cancelled());
                for list in queued {
                    assert_eq!(
                        replies.recv().await.unwrap(),
                        response(&list, Ok(Some(before.clone())))
                    );
                }
            }

            // A later navigation still returns the draft and writes its label.
            requests
                .send(Ok(json!({
                    "type":"navigate_entry", "id":"retry", "entryId":target, "summarize":false
                })))
                .await
                .unwrap();
            requests
                .send(Ok(json!({"type":"get_entries", "id":"after"})))
                .await
                .unwrap();
            drop(requests);
            let moved = replies.recv().await.unwrap();
            assert_eq!(moved["id"], "retry");
            assert_eq!(moved["success"], true);
            assert_eq!(
                moved["data"]["editorDraft"]["content"][0]["text"],
                "Recorded prompt"
            );
            assert_eq!(moved["data"]["messages"], json!([]));
            let after = replies.recv().await.unwrap();
            assert_eq!(after["id"], "after");
            let entries = after["data"]["entries"].as_array().unwrap();
            assert_eq!(entries.len(), original.entries.len() + 1);
            let label = entries.last().unwrap();
            assert_eq!(label["type"], "label");
            assert_eq!(label["targetId"], json!(target));
            assert_eq!(label["label"], "Edited prompt");
        };

        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(rpc, client) })
                .await
                .expect("the RPC should handle abort before the waiting hook times out");
        result.unwrap();
        scheduler.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn extension_summary_from_empty_root_reopens_in_rpc_history_and_messages() {
        use pi_rs_core::TreeDecision;
        use pi_rs_durable::extension::{BranchSummaryRequest, Extension, Hook};

        struct FailingHook;
        #[async_trait::async_trait]
        impl Hook for FailingHook {
            async fn before_branch_summary(
                &self,
                _: &BranchSummaryRequest<'_>,
                _: &CancellationToken,
            ) -> Result<Option<TreeDecision>, String> {
                Err("summary source unavailable".into())
            }
        }

        struct Summarizer;
        #[async_trait::async_trait]
        impl Hook for Summarizer {
            async fn before_branch_summary_with_accounting(
                &self,
                request: &BranchSummaryRequest<'_>,
                _: &CancellationToken,
            ) -> Result<Option<BranchSummaryDecision>, String> {
                assert_eq!(request.old_leaf, None);
                assert_eq!(request.common_ancestor, None);
                assert!(request.messages.is_empty());
                Ok(Some(BranchSummaryDecision {
                    decision: serde_json::from_value(json!({
                        "summary": {
                            "summary": "Summary from the empty root",
                            "details": null,
                            "usage": {"input_tokens": 80, "output_tokens": 20}
                        }
                    }))
                    .map_err(|error| error.to_string())?,
                    usage_metadata: Some(ModelMetadata {
                        cached_input_tokens: Some(30),
                        cache_creation_input_tokens: Some(40),
                        cache_write_1h_tokens: Some(4),
                        reasoning_output_tokens: Some(5),
                        cost_breakdown: UsageCostBreakdown::new(0.1, 0.2, 0.3, 0.4),
                        cost_usd: serde_json::Number::from_f64(1.0),
                        cost_from_provider: Some(true),
                        ..Default::default()
                    }),
                }))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let (mut harness, id, recorded) = recorded_branch(&db).await;
        let [prompt, answer] = recorded.entries.as_slice() else {
            panic!("expected a recorded prompt and answer");
        };
        let target = answer.entry.id();
        let draft = harness
            .navigate_session_entry(id, prompt.entry.id())
            .unwrap()
            .unwrap();
        assert_eq!(draft.history.id, prompt.entry.id());
        drop(harness);

        let mut scheduler = Scheduler::open_paused(&db, branch_summary_options()).unwrap();
        assert_eq!(
            scheduler
                .session_tree(&scheduler.session_entries_start(id).unwrap())
                .unwrap()
                .leaf_id,
            None
        );
        scheduler
            .install_extension(Extension {
                name: "failing-hook".into(),
                hooks: vec![Arc::new(FailingHook)],
                ..Default::default()
            })
            .unwrap();
        scheduler
            .install_extension(Extension {
                name: "root-summarizer".into(),
                hooks: vec![Arc::new(Summarizer)],
                ..Default::default()
            })
            .unwrap();
        scheduler
            .install_extension(Extension {
                name: "unavailable".into(),
                ..Default::default()
            })
            .unwrap();
        scheduler
            .select_extensions(
                id,
                vec![
                    "failing-hook".into(),
                    "unavailable".into(),
                    "root-summarizer".into(),
                ],
            )
            .unwrap();
        scheduler.uninstall_extension("unavailable").unwrap();
        let model = branch_summary_fixture_route();
        let request = json!({"type":"navigate_entry","entryId":target,"summarize":true});
        let mut pending = start_summary(&scheduler, &model, id, false, &request).unwrap();
        let (plan, result) = (&mut pending.task).await.unwrap();
        let (decision, generated) = result.unwrap();
        assert!(generated.is_none());
        assert!(
            scheduler
                .finish_session_branch_summary_with_accounting(plan, generated, decision)
                .unwrap()
                .is_none()
        );
        scheduler.shutdown().await.unwrap();

        let scheduler = Scheduler::open_paused(&db, branch_summary_options()).unwrap();
        let subscription = scheduler.subscribe_extension_reports().unwrap();
        let batches = subscription.read(0, 10).unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0].batch;
        assert_eq!(batch.conversation_id, id);
        assert_eq!(batch.phase, "before_branch_summary");
        assert_eq!(
            batch.reports,
            [pi_rs_durable::extension::Report {
                extension: "failing-hook".into(),
                operation: "before_branch_summary".into(),
                error: "summary source unavailable".into(),
            }]
        );
        let snapshot = session_history::snapshot(&scheduler, id).unwrap();
        let tree: Value = serde_json::from_str(snapshot.nested().unwrap().get()).unwrap();
        let history = snapshot.entries_after(None).unwrap();
        let entries = history["entries"].as_array().unwrap();
        let summary = entries.last().unwrap();
        assert_eq!(entries.len(), recorded.entries.len() + 1);
        assert_eq!(summary["id"], history["leafId"]);
        assert_eq!(summary["parentId"], json!(target));
        assert_eq!(summary["type"], "branch_summary");
        assert_eq!(summary["fromId"], "root");
        assert_eq!(summary["fromHook"], true);
        assert_eq!(summary.get("details"), Some(&Value::Null));
        assert_eq!(
            summary["usage"],
            json!({
                "input":10, "output":20, "cacheRead":30, "cacheWrite":40,
                "cacheWrite1h":4, "reasoning":5, "totalTokens":100,
                "cost":{
                    "input":0.1, "output":0.2, "cacheRead":0.3, "cacheWrite":0.4,
                    "total":1.0, "totalFromProvider":true
                }
            })
        );
        assert_eq!(
            tree["tree"][0]["children"][0]["children"][0]["entry"],
            *summary
        );

        let state = scheduler.conversation(id).unwrap();
        let messages = displayed_messages(&scheduler, &state).unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[1]["role"], "assistant");
        assert_eq!(messages[2]["role"], "branchSummary");
        assert_eq!(messages[2]["fromId"], "root");
        assert_eq!(messages[2]["content"][0]["text"], summary["summary"]);
        assert_eq!(summary["summary"], "Summary from the empty root");
        scheduler.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn generated_summary_uses_breakdown_total_and_preserves_reported_total() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let (mut harness, id, recorded) = recorded_branch(&db).await;
        let prompt = recorded.entries[0].entry.id();
        let source = recorded.leaf_id.unwrap();
        let cost_breakdown = UsageCostBreakdown::new(0.002, 0.008, 0.0, 0.0);
        let cases = [(None, 0.01, false), (Some(0.03), 0.03, true)];
        for (reported_total, _, _) in cases {
            harness.checkout_session_entry(id, source).unwrap();
            let plan = harness.plan_session_branch_summary(id, prompt).unwrap();
            let generated = GeneratedBranchSummary {
                summary: TreeSummary {
                    summary: "Generated summary".into(),
                    details: None,
                    usage: Some(Usage {
                        input_tokens: 17,
                        output_tokens: 3,
                    }),
                },
                model_metadata: ModelMetadata {
                    cost_breakdown: cost_breakdown.clone(),
                    cost_usd: reported_total.and_then(serde_json::Number::from_f64),
                    cost_from_provider: reported_total.map(|_| true),
                    ..Default::default()
                },
            };
            harness
                .finish_session_branch_summary_with_generation(
                    plan,
                    Some(generated),
                    Default::default(),
                )
                .unwrap();
        }
        drop(harness);

        let scheduler = Scheduler::open_paused(&db, branch_summary_options()).unwrap();
        let snapshot = session_history::snapshot(&scheduler, id).unwrap();
        let tree: Value = serde_json::from_str(snapshot.nested().unwrap().get()).unwrap();
        let history = snapshot.entries_after(None).unwrap();
        let summaries = &history["entries"].as_array().unwrap()[recorded.entries.len()..];
        assert_eq!(summaries.len(), cases.len());
        let roots = tree["tree"].as_array().unwrap();
        for (index, (summary, (_, total, from_provider))) in summaries.iter().zip(cases).enumerate()
        {
            assert_eq!(summary["fromId"], json!(source));
            assert!(summary.get("fromHook").is_none());
            assert!(summary.get("details").is_none());
            let cost = &summary["usage"]["cost"];
            assert_eq!(cost["input"], 0.002);
            assert_eq!(cost["output"], 0.008);
            assert!((cost["total"].as_f64().unwrap() - total).abs() < 1e-12);
            assert_eq!(cost["totalFromProvider"], from_provider);
            assert_eq!(roots[index + 1]["entry"], *summary);
        }
        scheduler.shutdown().await.unwrap();
    }

    // The public CLI currently does not expose custom keyed tools.
    #[tokio::test]
    async fn answer_occurrence_resolves_terminating_and_normal_tool_rounds() {
        use futures_util::{StreamExt, stream};
        use pi_rs_core::{
            CancellationToken, ExtensionState, Model, ModelEvent, ModelRequest, ModelStream,
            Outcome, ToolCall, ToolContext, ToolReply, ToolSpec,
        };
        use pi_rs_durable::{
            keyed_tool::{KeyedHost, KeyedTool, KeyedToolAdapter},
            recovery::{ReplayPolicy, UncertainPolicy},
            reset::ToolControl,
            runtime::{Config, Harness, Options},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        struct ToolModel(AtomicUsize);
        #[async_trait::async_trait]
        impl Model for ToolModel {
            async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
                Ok(stream::iter(vec![
                    Ok(ModelEvent::Text("answer before tool".into())),
                    Ok(ModelEvent::Complete {
                        calls: if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                            vec![ToolCall {
                                id: "call".into(),
                                name: "stop".into(),
                                arguments: "{}".into(),
                            }]
                        } else {
                            vec![]
                        },
                        usage: None,
                    }),
                ])
                .boxed())
            }
        }
        struct StopTool(bool);
        #[async_trait::async_trait]
        impl KeyedTool for StopTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "stop".into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }
            }
            async fn invoke(
                &self,
                _: Value,
                _: ToolContext,
                _: Option<&ExtensionState>,
                _: KeyedHost,
            ) -> ToolReply {
                unreachable!()
            }
            async fn invoke_controlled(
                &self,
                _: Value,
                _: ToolContext,
                _: Option<&ExtensionState>,
                _: KeyedHost,
            ) -> (ToolReply, ToolControl) {
                (
                    Outcome::Succeeded("ok".into()).into(),
                    ToolControl {
                        terminate: self.0,
                        ..Default::default()
                    },
                )
            }
        }
        for terminate in [false, true] {
            let options = || Options {
                model: Arc::new(ToolModel(AtomicUsize::new(0))),
                tools: vec![
                    Arc::new(KeyedToolAdapter::new(StopTool(terminate)))
                        .register(ReplayPolicy::Safe),
                ],
                restart_limit: 3,
                max_turns: 5,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            };
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("db");
            let mut harness = Harness::open_paused(&db, options()).unwrap();
            let id = harness
                .create_conversation(Config {
                    model: "test".into(),
                    system_prompt: String::new(),
                    max_output_tokens: 32,
                })
                .unwrap();
            let submission = harness
                .submit_and_run(id, None, "prompt".into(), &CancellationToken::new())
                .await
                .unwrap();
            let state = harness.conversation(id).unwrap();
            assert!(state.submissions.iter().any(|input| input.id == submission
            && matches!(&input.status, Status::Done { answer } if answer == "answer before tool")));
            let ids = harness.message_render_ids(&state).unwrap();
            let assistants: Vec<_> = state
                .messages
                .iter()
                .enumerate()
                .filter_map(|(index, message)| match message {
                    Message::Assistant { content, calls, .. }
                        if content == "answer before tool" =>
                    {
                        Some((ids[index].unwrap(), calls.is_empty()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(assistants.len(), if terminate { 1 } else { 2 });
            assert!(!assistants[0].1);
            if !terminate {
                assert!(assistants[1].1);
                assert_ne!(assistants[0].0, assistants[1].0);
            }
            let actual_id = assistants.last().unwrap().0;
            drop(harness);
            let scheduler = Scheduler::open_paused(&db, options()).unwrap();
            assert_eq!(
                answer_occurrence_id(&scheduler, id, submission, "answer before tool").unwrap(),
                Some(actual_id),
                "terminal occurrence for terminate={terminate}"
            );
            assert_eq!(
                answer_occurrence_id(&scheduler, id, submission, "different text").unwrap(),
                None
            );
            scheduler.shutdown().await.unwrap();
        }
    }

    #[test]
    fn tool_identity_follows_occurrence_across_compaction() {
        let occurrence = Uuid::new_v4();
        let before = projected_call_id(Some(occurrence), Some(Uuid::new_v4()), 12, 0);
        let after = projected_call_id(Some(occurrence), Some(Uuid::new_v4()), 2, 0);
        assert_eq!(before, after);
        assert_ne!(before, projected_call_id(Some(occurrence), None, 2, 1));
        assert_ne!(before, projected_call_id(Some(Uuid::new_v4()), None, 2, 0));
    }
}

#[cfg(test)]
mod last_assistant_text_tests {
    use super::*;

    fn assistant(content: &str, with_call: bool) -> Message {
        Message::Assistant {
            content: content.into(),
            calls: if with_call {
                vec![ToolCall {
                    id: "call".into(),
                    name: "read".into(),
                    arguments: "{}".into(),
                }]
            } else {
                Vec::new()
            },
            replay: None,
        }
    }

    #[test]
    fn skips_textless_tool_calls_but_not_empty_final_replies() {
        assert_eq!(last_assistant_text(&[]), None);
        let prior = assistant("  earlier answer \n", false);
        assert_eq!(
            last_assistant_text(&[prior.clone(), assistant("  ", true)]),
            Some("earlier answer")
        );
        assert_eq!(
            last_assistant_text(&[prior.clone(), assistant(" next ", true)]),
            Some("next")
        );
        assert_eq!(
            last_assistant_text(&[prior.clone(), assistant("  ", false)]),
            None
        );
        assert_eq!(last_assistant_text(&[assistant("\u{feff}", false)]), None);
        assert_eq!(
            last_assistant_text(&[assistant("\u{0085}", false)]),
            Some("\u{0085}")
        );
        assert_eq!(
            last_assistant_text(&[prior.clone(), assistant("\u{feff}", true)]),
            Some("earlier answer")
        );
        assert_eq!(
            last_assistant_text(&[prior, assistant("\u{0085}", true)]),
            Some("\u{0085}")
        );
    }
}
