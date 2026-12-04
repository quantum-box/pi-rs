//! Companion implementation of the line-delimited Pi RPC protocol.
mod branch_summary;
mod session_history;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{self, BufRead, Read};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use pi_rs_core::{CancellationToken, Invocation, Message, Outcome, ToolCall};
use pi_rs_durable::images::{BuiltinImageProcessor, UserImageAdmission};
use pi_rs_durable::progress;
use pi_rs_durable::runtime::{
    AdmissionError, AdmissionOptions, CommittedViewCursor, Conversation, ConversationStatusView,
    Error, InputMode, OnAbort, QueueMode, Scheduler, SessionBranchSummary,
    SessionBranchSummaryPlan, Status, Submission, ToolAttempt,
};
use pi_rs_durable::tool_progress;
use pi_rs_durable::worker_activity::WorkerKind;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{RoutedModel, emit};

const MAX_REQUEST_BYTES: u64 = 4 * 1024 * 1024;

struct Turn {
    submission: Uuid,
    users: Vec<Value>,
    partial: String,
    attempt: Option<Uuid>,
    assistant_open: bool,
    emitted_failures: HashSet<Uuid>,
    foreground_subagents: Vec<Uuid>,
}

impl Turn {
    fn start(input: &Submission) -> io::Result<Self> {
        emit(&json!({"type":"agent_start"}))?;
        let mut turn = Self {
            submission: input.id,
            users: Vec::new(),
            partial: String::new(),
            attempt: None,
            assistant_open: false,
            emitted_failures: HashSet::new(),
            foreground_subagents: Vec::new(),
        };
        turn.emit_user(input)?;
        Ok(turn)
    }

    fn emit_user(&mut self, input: &Submission) -> io::Result<()> {
        let user = submission_message(input);
        emit_committed_message(&user)?;
        self.users.push(user);
        Ok(())
    }

    fn emit_joined_inputs(
        &mut self,
        state: &Conversation,
        seen: &mut HashSet<Uuid>,
        status: &Status,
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
                self.emit_user(input)?;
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
        if let Some(reason) = failure {
            message["stopReason"] = json!(if reason == "aborted" {
                "aborted"
            } else {
                "error"
            });
            message["errorMessage"] = json!(reason);
        }
        emit(&json!({"type":"message_end","message":message}))?;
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

    fn settle(&mut self, state: &Conversation, failure: Option<String>) -> io::Result<()> {
        self.update_foreground_subagents(Vec::new())?;
        self.emit_retried_attempts(state)?;
        let status = state
            .submissions
            .iter()
            .find(|input| input.id == self.submission)
            .map(|input| &input.status);
        match status {
            Some(Status::Done { answer }) => self.end(answer, None),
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

pub(super) async fn run(
    scheduler: &mut Scheduler,
    mut id: Uuid,
    model: &RoutedModel,
) -> Result<(), Box<dyn std::error::Error>> {
    let state = prepare_input_adapter(scheduler, id, model.has_image_adapter)?;
    let mut provider_model = model.provider_model(&state.config.model)?.to_owned();
    let mut seen: HashSet<Uuid> = state
        .submissions
        .iter()
        .filter(|input| !matches!(input.status, Status::Queued | Status::Running))
        .map(|input| input.id)
        .collect::<HashSet<_>>();
    let mut active = state
        .running_submission()
        .map(|input| {
            seen.insert(input.id);
            Turn::start(input)
        })
        .transpose()?;
    let mut tools = if model.has_coding_tools {
        Some(ToolEvents::new(scheduler, id, &state)?)
    } else {
        None
    };
    let mut watching = state.has_runnable_input();
    if watching {
        scheduler.schedule(id);
    }
    let mut input = input_reader();
    let mut input_open = true;
    let mut summary: Option<PendingSummary> = None;
    let mut poll = tokio::time::interval(Duration::from_millis(50));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    while input_open || watching || summary.is_some() {
        let switched = tokio::select! {
            result = &mut interrupt => {
                result?;
                return Err("interrupted".into());
            }
            received = input.recv(), if input_open => {
                match received {
                    Some(Ok(request)) if summary.is_some()
                        && !matches!(request["type"].as_str(), Some("get_state" | "get_messages" | "get_entries" | "get_tree")) => {
                        if request["type"] == "abort" {
                            let pending = summary.take().unwrap();
                            reply(&pending.request, Err("Branch summary cancelled".into()))?;
                            reply(&request, Ok(None))?;
                        } else {
                            reply(&request, Err("Wait for the branch summary to finish".into()))?;
                        }
                        None
                    }
                    Some(Ok(request)) if request["type"] == "navigate_entry" && request["summarize"] == true => {
                        match start_summary(scheduler, model, id, watching, &request) {
                            Ok(pending) => summary = Some(pending),
                            Err(error) => reply(&request, Err(error))?,
                        }
                        None
                    }
                    Some(Ok(request)) if matches!(request["type"].as_str(), Some("fork_at_entry" | "checkout_entry" | "navigate_entry")) => {
                        let result = switch_session_entry(scheduler, model, id, watching, &request);
                        Some((request, result))
                    }
                    Some(request) => {
                        watching |= respond(scheduler, id, &provider_model, model.has_image_adapter, &mut active, &mut seen, &mut tools, request).await?;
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
                    let draft = scheduler.finish_session_branch_summary(plan, result?)
                        .map_err(|error| error.to_string())?
                        .as_ref().map(session_history::editor_draft);
                    session_switch(scheduler, model, id, draft)
                });
                Some((pending.request.clone(), result))
            }
            _ = poll.tick(), if watching => {
                watching = advance(scheduler, id, &mut active, &mut seen, &mut tools).await?;
                None
            }
        };
        if let Some((request, result)) = switched {
            let result = result.and_then(|switched| {
                let child_tools = if model.has_coding_tools {
                    Some(
                        ToolEvents::new(scheduler, switched.id, &switched.state)
                            .map_err(|error| error.to_string())?,
                    )
                } else {
                    None
                };
                id = switched.id;
                provider_model = switched.provider_model;
                seen = settled_submissions(&switched.state);
                tools = child_tools;
                let mut data = json!({
                    "sessionId": id,
                    "model": {"id": provider_model},
                    "messages": switched.history
                });
                if let Some(draft) = switched.draft {
                    data["editorDraft"] = draft;
                }
                Ok(Some(data))
            });
            reply(&request, result)?;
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
    id: Uuid,
    state: Conversation,
    history: Vec<Value>,
    provider_model: String,
    draft: Option<Value>,
}

type SummaryResult = (SessionBranchSummaryPlan, Result<Option<String>, String>);

struct PendingSummary {
    request: Value,
    task: tokio::task::JoinHandle<SummaryResult>,
}

impl Drop for PendingSummary {
    fn drop(&mut self) {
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
    let reserve_tokens = request["reserve_tokens"].as_u64().unwrap_or(16_384);
    let client = model.client.clone();
    let task = tokio::spawn(async move {
        let result = branch_summary::generate(
            client,
            name,
            plan.config().max_output_tokens,
            instructions,
            reserve_tokens,
            plan.messages(),
        )
        .await;
        (plan, result)
    });
    Ok(PendingSummary {
        request: request.clone(),
        task,
    })
}

fn requested_entry(request: &Value) -> Result<Uuid, String> {
    request["entryId"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok())
        .ok_or_else(|| "Invalid session entry ID".into())
}

fn switch_session_entry(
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
            let draft = scheduler
                .navigate_session_entry(source, entry)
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
    session_switch(scheduler, model, id, draft)
}

fn session_switch(
    scheduler: &Scheduler,
    model: &RoutedModel,
    id: Uuid,
    draft: Option<Value>,
) -> Result<SessionSwitch, String> {
    let state = scheduler
        .conversation(id)
        .map_err(|error| error.to_string())?;
    let provider_model = model
        .provider_model(&state.config.model)
        .map_err(|error| error.to_string())?
        .to_owned();
    let history = displayed_messages(scheduler, &state).map_err(|error| error.to_string())?;
    Ok(SessionSwitch {
        id,
        state,
        history,
        provider_model,
        draft,
    })
}

fn input_reader() -> tokio::sync::mpsc::Receiver<Result<Value, String>> {
    let (sender, receiver) = tokio::sync::mpsc::channel(16);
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

#[allow(clippy::too_many_arguments)]
async fn respond(
    scheduler: &mut Scheduler,
    id: Uuid,
    model: &str,
    has_image_adapter: bool,
    active: &mut Option<Turn>,
    seen: &mut HashSet<Uuid>,
    tools: &mut Option<ToolEvents>,
    request: Result<Value, String>,
) -> io::Result<bool> {
    let request = match request {
        Ok(request) if request.is_object() => request,
        Ok(_) => {
            return reply(&Value::Null, Err("RPC request must be an object".into())).map(|_| false);
        }
        Err(error) => return reply(&Value::Null, Err(error)).map(|_| false),
    };
    let command = request["type"].as_str().unwrap_or_default();
    if command == "get_tree" {
        let result = session_history::snapshot(scheduler, id).and_then(|tree| tree.nested());
        return match result {
            Ok(data) => {
                #[derive(serde::Serialize)]
                struct TreeResponse<'a> {
                    #[serde(flatten)]
                    response: Value,
                    data: &'a serde_json::value::RawValue,
                }
                emit(&TreeResponse {
                    response: response_envelope(&request, true),
                    data: &data,
                })
            }
            Err(error) => reply(&request, Err(error)),
        }
        .map(|_| false);
    }
    let mut admitted = false;
    let mut staged_run_start = None;
    let result = match command {
        "prompt" | "steer" | "follow_up" => {
            let state = prepare_input_adapter(scheduler, id, has_image_adapter)
                .map_err(io::Error::other)?;
            publish_turns(scheduler, &state, active, seen, tools, None, true, None)?;
            let idle_queue = command != "prompt" && !state.input_run_active();
            let mut result = submit_input(scheduler, &state, command, &request, false).await;
            if matches!(result, Err(Error::Admission(AdmissionError::Idle)))
                && state.input_run_active()
                && request["images"].as_array().is_some_and(|images| !images.is_empty())
            {
                // The previous run settled during fitting. Publish its result
                // before admission can clear its persisted failure record.
                let settled = prepare_input_adapter(scheduler, id, has_image_adapter)
                    .map_err(io::Error::other)?;
                publish_turns(scheduler, &settled, active, seen, tools, None, true, None)?;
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
        "clear_queue" => scheduler.clear_input_queue(id).map(|withdrawn| {
            let (mut steering, mut follow_up) = (Vec::new(), Vec::new());
            let mut inputs = Vec::new();
            let include_content = request["includeContent"] == true;
            for input in withdrawn {
                seen.insert(input.submission.id);
                let queue = match input.mode {
                    InputMode::Steer => &mut steering,
                    InputMode::FollowUp => &mut follow_up,
                };
                if include_content {
                    inputs.push(submission_message(&input.submission));
                }
                let text = input.submission.input_blocks.as_ref()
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
            Some(result)
        }).map_err(|error| error.to_string()),
        "set_steering_mode" | "set_follow_up_mode" => {
            set_queue_mode(scheduler, id, command, &request)
        }
        "abort" => match scheduler.abort(id) {
            Ok(()) => {
                let settled = scheduler.wait(id).await;
                let state = scheduler.conversation(id).map_err(io::Error::other)?;
                publish_turns(
                    scheduler, &state, active, seen, tools, None, false,
                    settled.as_ref().err().map(ToString::to_string),
                )?;
                settled.map(|_| None).map_err(|error| error.to_string())
            }
            Err(error) => Err(error.to_string()),
        },
        "set_session_name" => match request["name"].as_str().map(pi_rs_core::sanitize_session_name) {
            Some(name) if !name.is_empty() => scheduler
                .set_session_name(id, &name)
                .map(|_| None)
                .map_err(|error| error.to_string()),
            _ => Err("Session name cannot be empty".into()),
        },
        "get_state" => scheduler.conversation(id).map(|state| {
            let mut data = json!({
                "sessionId": id,
                "model": {"id": model, "provider":"openai", "api":"openai-responses"},
                "isStreaming": state.input_run_active(),
                "isCompacting": false,
                "steeringMode": state.queue_modes.steering_mode,
                "followUpMode": state.queue_modes.follow_up_mode,
                "messageCount": messages(&state).len(),
                "pendingMessageCount": state.submissions.iter().filter(|s| matches!(s.status, Status::Queued)).count()
            });
            if let Some(name) = state.session_name() {
                data["sessionName"] = json!(name);
            }
            Some(data)
        }).map_err(|error| error.to_string()),
        "get_foreground_subagent" => foreground_subagent_view(scheduler, id, &request).map(Some),
        "get_messages" => scheduler.conversation(id).and_then(|state| {
            let mut data = json!({"messages":displayed_messages(scheduler, &state)?});
            if request["includeNative"] == true {
                data["nativeMessages"] = json!(state.messages);
            }
            Ok(Some(data))
        }).map_err(|error| error.to_string()),
        "get_entries" => session_history::snapshot(scheduler, id)
            .and_then(|tree| tree.entries_after(request.get("since")))
            .map(Some),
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
    reply(&request, result)?;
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
            seen.insert(submission);
            *active = Some(Turn::start(input)?);
        }
    }
    Ok(admitted)
}

fn prepare_input_adapter(
    scheduler: &mut Scheduler,
    id: Uuid,
    has_image_adapter: bool,
) -> Result<Conversation, Error> {
    let state = scheduler.conversation(id)?;
    if has_image_adapter && state.provider_adapter.is_none() && !state.input_run_active() {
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
        if attachments.iter().any(|image| {
            image["type"] != "image" || !image["data"].is_string() || !image["mimeType"].is_string()
        }) {
            return Err(Error::Invalid(
                "images must contain image blocks with data and mimeType".into(),
            ));
        }
        let mut blocks = vec![json!({"type": "text", "text": message})];
        blocks.extend_from_slice(attachments);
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
        .foreground_subagent_view(parent, child, limit)
        .map_err(|error| error.to_string())?;
    Ok(json!({
        "conversationId": child,
        "messages": child_view.entries.into_iter().rev().collect::<Vec<_>>(),
        "live": child_view.live,
        "toolProgress": child_view.tool_progress,
    }))
}

fn response_envelope(request: &Value, success: bool) -> Value {
    let mut reply = json!({"type":"response","success":success});
    if let Some(command) = request.get("type") {
        reply["command"] = command.clone();
    }
    if let Some(id) = request.get("id") {
        reply["id"] = id.clone();
    }
    reply
}

fn reply(request: &Value, result: Result<Option<Value>, String>) -> io::Result<()> {
    let mut reply = response_envelope(request, result.is_ok());
    match result {
        Ok(Some(data)) => reply["data"] = data,
        Err(error) => reply["error"] = json!(error),
        Ok(None) => {}
    }
    emit(&reply)
}

async fn advance(
    scheduler: &mut Scheduler,
    id: Uuid,
    active: &mut Option<Turn>,
    seen: &mut HashSet<Uuid>,
    tools: &mut Option<ToolEvents>,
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
    publish_turns(
        scheduler,
        &state,
        active,
        seen,
        tools,
        Some(&view),
        running,
        failure,
    )?;
    if let Some(tools) = tools {
        tools.publish_progress(&state, tool_attempt, view.tool_progress.as_ref())?;
    }
    Ok(running)
}

#[allow(clippy::too_many_arguments)]
fn publish_turns(
    scheduler: &Scheduler,
    state: &Conversation,
    active: &mut Option<Turn>,
    seen: &mut HashSet<Uuid>,
    tools: &mut Option<ToolEvents>,
    view: Option<&ConversationStatusView>,
    running: bool,
    failure: Option<String>,
) -> io::Result<()> {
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
            *active = Some(Turn::start(input)?);
        }
        let turn = active.as_mut().unwrap();
        let status = &state
            .submissions
            .iter()
            .find(|input| input.id == turn.submission)
            .ok_or_else(|| io::Error::other("active RPC input disappeared"))?
            .status;
        turn.emit_joined_inputs(state, seen, status)?;
        if let Some(tools) = tools {
            tools.publish(scheduler, state, turn)?;
        }
        if running && !matches!(status, Status::Done { .. } | Status::Unanswered { .. }) {
            if let Some(view) = view {
                turn.update_foreground_subagents(view.foreground_subagents.clone())?;
            }
            turn.emit_retried_attempts(state)?;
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
        turn.settle(state, failure.clone())?;
        *active = None;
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
            delivered: messages_at(state, generation).len(),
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
                self.delivered = messages_at(&snapshot, generation).len();
            } else {
                self.publish_snapshot(&snapshot, generation, turn)?;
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
        turn: &mut Turn,
    ) -> io::Result<()> {
        let history = messages_at(state, generation);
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
                    }))?;
                }
            } else if message["role"] == "toolResult" {
                emit(&json!({
                    "type":"tool_execution_end",
                    "toolCallId":message["toolCallId"],
                    "toolName":message["toolName"],
                    "result":{"content":message["content"],"details":message["details"]},
                    "isError":message["isError"],
                    "durableInvocation":message["durableInvocation"],
                    "durableOutcome":message["durableOutcome"]
                }))?;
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

fn projected_call_id(generation: Option<Uuid>, index: usize, ordinal: usize) -> Uuid {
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

fn messages(state: &Conversation) -> Vec<Value> {
    messages_at(state, state.context_generation())
}

fn messages_at(state: &Conversation, generation: Option<Uuid>) -> Vec<Value> {
    project_messages(state, generation, &BTreeMap::new())
}

fn displayed_messages(scheduler: &Scheduler, state: &Conversation) -> Result<Vec<Value>, Error> {
    Ok(project_messages(
        state,
        state.context_generation(),
        &scheduler.active_branch_summaries(state)?,
    ))
}

fn project_messages(
    state: &Conversation,
    generation: Option<Uuid>,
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
                if !calls.is_empty() {
                    let invocations: Vec<_> = calls
                        .iter()
                        .enumerate()
                        .map(|(ordinal, call)| {
                            // A transcript-occurrence identity for rendering. Provider
                            // call IDs may repeat in one conversation.
                            let invocation = Invocation {
                                operation_id: projected_call_id(generation, index, ordinal),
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
