//! Pi-compatible message and tool events layered over the native journal stream.
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use pi_rs::pi_session::wire::custom_message_value;
#[cfg(test)]
use pi_rs::pi_session::wire::tool_result_value;
pub(super) use pi_rs::pi_session::wire::{
    add_codemode_usage, tool_call_value, tool_duration_ms, tool_event_result_value, tool_failed,
    usage_value, user_content,
};
use pi_rs::{
    Event, Invocation, ModelFailure, ModelMetadata, Notification, Outcome, Record, ToolCallDelta,
    Usage, UsageReport,
};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::Cli;

const PREPARATION_RETRY_FORMAT: &str = "pi-rs:preparation-retry-v1";
pub(super) const REQUEST_PREPARATION_EVENT: &str = "internal_request_preparation";
pub(super) const BEFORE_SETTLE_ERROR_EVENT: &str = "internal_before_settle_error";
pub(super) const RUN_ENDED_EVENT: &str = "internal_rpc_run_ended";

pub(super) fn before_settle_error_event(error: &pi_rs::Error) -> Value {
    json!({"type":BEFORE_SETTLE_ERROR_EVENT,"errorMessage":error.to_string()})
}

#[derive(Default)]
pub(super) struct Stream {
    compact_message_updates: bool,
    rpc_agent: RpcAgentState,
    rpc_initial_messages: Vec<Value>,
    rpc_run_id: Option<Uuid>,
    rpc_run_end: Option<Value>,
    rpc_chained_run: bool,
    rpc_unstarted_run_ended: bool,
    messages: Vec<Value>,
    assistant: Value,
    request_id: Option<Uuid>,
    request_thinking: Option<String>,
    started: bool,
    ended: bool,
    turn: bool,
    block: Option<&'static str>,
    metadata: ModelMetadata,
    tool_results: Vec<Value>,
    calls: HashMap<Uuid, (Invocation, Option<String>)>,
    started_tools: HashSet<Uuid>,
    result_metadata: HashMap<Uuid, ToolResultMetadata>,
    codemode_progress: HashMap<Uuid, Value>,
    pending_tools: HashMap<u64, PendingTool>,
    reasoning_items: HashMap<u64, (usize, bool)>,
    text_items: HashMap<u64, (usize, bool)>,
    aborted: bool,
    summary: bool,
    retryable_failure: bool,
    request_preparing: bool,
    preparation_retry_scheduled: bool,
    retry_attempt: RetryAttempt,
    retry_inputs: Vec<Value>,
    retry_end: Option<Value>,
}

#[derive(Default, PartialEq)]
enum RpcAgentState {
    #[default]
    Idle,
    Preparing,
    Active,
}

#[derive(Default, PartialEq)]
enum RetryAttempt {
    #[default]
    Initial,
    Waiting,
    Resumed,
    Finished,
}

#[derive(Default)]
struct ToolResultMetadata {
    structured_content: Option<Value>,
    duration_ms: Option<u64>,
}

struct PendingTool {
    content_index: usize,
    arguments: super::StreamingJson,
}

impl Stream {
    pub(super) fn compact_json() -> Self {
        Self {
            compact_message_updates: true,
            ..Self::default()
        }
    }

    pub fn reset(&mut self) {
        *self = Self {
            compact_message_updates: self.compact_message_updates,
            ..Self::default()
        };
    }

    pub fn rpc_agent_active(&self) -> bool {
        self.rpc_agent == RpcAgentState::Active
    }

    pub fn prepare_rpc_agent(&mut self) {
        self.rpc_agent = RpcAgentState::Preparing;
    }

    pub fn start_rpc_agent(&mut self) -> Vec<Value> {
        *self = Self {
            compact_message_updates: self.compact_message_updates,
            rpc_agent: RpcAgentState::Active,
            rpc_initial_messages: std::mem::take(&mut self.rpc_initial_messages),
            ..Self::default()
        };
        let mut events = Vec::new();
        if !self.rpc_initial_messages.is_empty() {
            self.begin_turn(&mut events);
            events.extend(self.flush_rpc_initial_messages());
        }
        events
    }

    pub fn start_rpc_run(&mut self, args: &Cli, run_id: Option<Uuid>) -> Vec<Value> {
        let chained = self.rpc_agent_active() && run_id.is_some() && self.rpc_run_id != run_id;
        let mut events = Vec::new();
        if chained && let Some(end) = self.rpc_run_end.take() {
            events.extend(self.settle_rpc(
                args,
                false,
                end["success"] == true,
                end["errorMessage"].as_str(),
            ));
        }
        events.push(json!({"type":"agent_start"}));
        events.extend(self.start_rpc_agent());
        self.rpc_run_id = run_id;
        self.rpc_chained_run = chained;
        events
    }

    pub fn flush_rpc_initial_messages(&mut self) -> Vec<Value> {
        let mut events = Vec::new();
        for message in std::mem::take(&mut self.rpc_initial_messages) {
            self.message(message, &mut events);
        }
        events
    }

    pub fn set_request_thinking(&mut self, thinking: Option<String>) {
        self.request_thinking = thinking;
    }

    pub fn aborted(&self) -> bool {
        self.aborted
    }

    pub fn mark_aborted(&mut self, aborted: bool) {
        self.aborted |= aborted;
    }

    pub fn suppress_summary_record(&self, event: &Value) -> bool {
        self.summary
            && event["type"] == "record"
            && event["record"]["event"]["type"] == "model_finished"
    }

    pub fn partial(&self, request_id: &Value) -> Option<&Value> {
        let id = request_id.as_str()?.parse::<Uuid>().ok()?;
        (self.request_id == Some(id) && self.started && !self.ended).then_some(&self.assistant)
    }

    pub fn observe(&mut self, event: &Value, args: &Cli) -> Vec<Value> {
        let mut events = Vec::new();
        match event["type"].as_str() {
            Some(REQUEST_PREPARATION_EVENT) if self.rpc_agent_active() => {
                self.request_preparing = true;
            }
            Some(RUN_ENDED_EVENT) => {
                let ended_run = event["runId"].as_str().and_then(|id| id.parse::<Uuid>().ok());
                if ended_run.is_some() && ended_run == self.rpc_run_id {
                    self.rpc_run_end = Some(event.clone());
                } else if ended_run.is_some() && self.rpc_run_end.is_some() {
                    // A later run ended before publishing its own agent_start.
                    self.rpc_unstarted_run_ended = true;
                }
            }
            Some(BEFORE_SETTLE_ERROR_EVENT) => {
                if self.report_preparation_failure(
                    args,
                    false,
                    event["errorMessage"].as_str(),
                    &mut events,
                ) {
                    events.extend(self.settle(false, false));
                    // The activity marker can open a continuation. Final
                    // settlement must not close this failed activity again.
                    self.retry_attempt = RetryAttempt::Finished;
                }
            }
            Some("internal_request_thinking") => {
                self.set_request_thinking(event["level"].as_str().map(str::to_owned));
            }
            Some("internal_tool_result_metadata") => {
                if let Some(id) = event["operationId"].as_str().and_then(|id| id.parse().ok()) {
                    self.result_metadata.insert(
                        id,
                        ToolResultMetadata {
                            structured_content: event.get("structuredContent").cloned(),
                            duration_ms: event["durationMs"].as_u64(),
                        },
                    );
                }
            }
            Some("tool_execution_update") => self.observe_codemode_progress(event),
            Some("internal_tool_attempt") => {
                if let Some(id) = event["operationId"].as_str().and_then(|id| id.parse().ok()) {
                    events.extend(self.start_tool(id));
                }
            }
            Some("summary_request_start") => {
                self.finish_turn(&mut events);
                self.summary = true;
                self.retryable_failure = false;
            }
            Some("compaction_end") => self.summary = false,
            Some("auto_retry_start" | "auto_retry_end") => {
                self.retry(event.clone(), args, &mut events);
            }
            Some("record") => {
                if event["_boundary_draft"] != true
                    && let Ok(record) = Record::deserialize(&event["record"])
                {
                    self.record(record.event, args, &mut events);
                }
            }
            Some("text_delta" | "reasoning_delta") => {
                if let Some(delta) = event["delta"].as_str()
                    && !self.assistant.is_null()
                {
                    if event["type"] == "reasoning_delta" {
                        if let Some(index) = event["reasoningIndex"].as_u64() {
                            if !self.ended {
                                self.reasoning_item_delta(index, delta, &mut events);
                            }
                        } else {
                            self.delta("thinking", delta, &mut events);
                        }
                    } else if let Some(index) = event["textIndex"].as_u64() {
                        if !self.ended {
                            self.text_item_delta(index, delta, &mut events);
                        }
                    } else {
                        self.delta("text", delta, &mut events);
                    }
                }
            }
            Some("reasoning_item_start" | "reasoning_item_delta" | "reasoning_item_end")
                if !self.assistant.is_null() && !self.ended =>
            {
                if let Some(index) = event["index"].as_u64() {
                    if event["type"] == "reasoning_item_start" {
                        self.reasoning_item_start(index, event["redacted"] == true, &mut events);
                    } else if event["type"] == "reasoning_item_delta" {
                        if let Some(delta) = event["delta"].as_str() {
                            self.reasoning_item_delta(index, delta, &mut events);
                        }
                    } else if let Some(content) = event["content"].as_str() {
                        self.reasoning_item_end(index, content, &mut events);
                    }
                }
            }
            Some("text_item_start" | "text_item_delta" | "text_item_end")
                if !self.assistant.is_null() && !self.ended =>
            {
                if let Some(index) = event["index"].as_u64() {
                    match event["type"].as_str() {
                        Some("text_item_start") => {
                            self.text_item_index(index, &mut events);
                        }
                        Some("text_item_delta") => {
                            if let Some(delta) = event["delta"].as_str() {
                                self.text_item_delta(index, delta, &mut events);
                            }
                        }
                        Some("text_item_end") => {
                            if let Some(content) = event["content"].as_str() {
                                self.text_item_end(index, content, &mut events);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some("tool_call_delta") if !self.assistant.is_null() && !self.ended => {
                if let Ok(delta) = ToolCallDelta::deserialize(&event["toolCallDelta"]) {
                    self.tool_delta(delta, &mut events);
                }
            }
            _ => {}
        }
        events
    }

    fn observe_codemode_progress(&mut self, event: &Value) {
        if event["toolName"] != "codemode" {
            return;
        }
        let details = &event["partialResult"]["details"];
        if details["calls"]
            .as_array()
            .is_some_and(|calls| !calls.is_empty())
        {
            let mut matches = self.calls.iter().filter(|(id, (invocation, parent))| {
                self.started_tools.contains(id)
                    && invocation.call.name == "codemode"
                    && event["toolCallId"].as_str() == Some(invocation.call.id.as_str())
                    && event["parentToolCallId"].as_str() == parent.as_deref()
            });
            if let Some((id, _)) = matches.next()
                && matches.next().is_none()
            {
                self.codemode_progress.insert(*id, details.clone());
            }
        }
    }

    pub fn notify(&mut self, event: &Notification<'_>, args: &Cli) -> Vec<Value> {
        let mut events = Vec::new();
        match event {
            Notification::SummaryRequest => {
                self.finish_turn(&mut events);
                self.summary = true;
                self.retryable_failure = false;
            }
            Notification::Retry(event) => {
                self.retry(
                    serde_json::to_value(event).expect("retry event"),
                    args,
                    &mut events,
                );
            }
            Notification::Committed(record) => {
                if let Event::ToolFinished { operation_id, .. } = &record.event {
                    let structured_content = pi_rs::tool_result_event_metadata(*operation_id);
                    let duration_ms =
                        tool_duration_ms(pi_rs::record_event_metadata(record.id).as_ref());
                    if structured_content.is_some() || duration_ms.is_some() {
                        self.result_metadata.insert(
                            *operation_id,
                            ToolResultMetadata {
                                structured_content,
                                duration_ms,
                            },
                        );
                    }
                }
                if !is_boundary_draft(record) {
                    self.record(record.event.clone(), args, &mut events);
                }
            }
            Notification::Text(delta) if !self.assistant.is_null() => {
                self.delta("text", delta, &mut events);
            }
            Notification::Reasoning(delta) if !self.assistant.is_null() => {
                if !self.ended {
                    match pi_rs::reasoning_event_metadata() {
                        Some(pi_rs::ReasoningEventMetadata::Start { index }) => {
                            self.reasoning_item_index(index, &mut events);
                        }
                        Some(pi_rs::ReasoningEventMetadata::Delta { index }) => {
                            self.reasoning_item_delta(index, delta, &mut events)
                        }
                        Some(pi_rs::ReasoningEventMetadata::End { index, content }) => {
                            self.reasoning_item_end(index, &content, &mut events)
                        }
                        None => self.delta("thinking", delta, &mut events),
                    }
                }
            }
            Notification::ToolProgress(event) => {
                if let Some(id) = pi_rs::tool_attempt_operation_id() {
                    events.extend(self.start_tool(id));
                } else {
                    let event = serde_json::to_value(event).expect("tool progress");
                    self.observe_codemode_progress(&event);
                    events.push(event);
                }
            }
            Notification::ToolCallDelta(delta) if !self.assistant.is_null() && !self.ended => {
                self.tool_delta((*delta).clone(), &mut events);
            }
            _ => {}
        }
        events
    }

    fn start_tool(&mut self, operation_id: Uuid) -> Option<Value> {
        let (invocation, parent) = self.calls.get(&operation_id)?;
        if !self.started_tools.insert(operation_id) {
            return None;
        }
        let mut event = json!({
            "type":"tool_execution_start", "toolCallId":invocation.call.id,
            "toolName":invocation.call.name, "args":tool_call_value(&invocation.call)["arguments"],
        });
        if let Some(parent) = parent {
            event["parentToolCallId"] = json!(parent);
        }
        Some(event)
    }

    fn retry(&mut self, event: Value, args: &Cli, events: &mut Vec<Value>) {
        if event["type"] == "auto_retry_start" {
            let response_failed = std::mem::take(&mut self.retryable_failure);
            let preparation_failed = std::mem::take(&mut self.preparation_retry_scheduled);
            if preparation_failed {
                self.request_preparing = false;
            }
            // A newly scheduled preparation retry can end an already started
            // RPC activity even if it never reached ModelRequested.
            let active_preparation_failed = preparation_failed
                && self.rpc_agent == RpcAgentState::Active
                && matches!(
                    self.retry_attempt,
                    RetryAttempt::Initial | RetryAttempt::Resumed
                );
            if active_preparation_failed {
                self.report_undispatched_failure(
                    args,
                    event["errorMessage"]
                        .as_str()
                        .unwrap_or("Model request failed"),
                    false,
                    events,
                );
            }
            if response_failed || active_preparation_failed {
                self.finish_turn(events);
                events.push(self.agent_end(false, true));
                self.retry_attempt = RetryAttempt::Waiting;
            }
        } else if event["type"] == "auto_retry_end" {
            match self.retry_attempt {
                RetryAttempt::Resumed
                    if self.rpc_agent == RpcAgentState::Active && event["success"] == false =>
                {
                    // Close the failed attempt before the extension boundary
                    // can start another RPC activity.
                    events.extend(self.settle(false, false));
                    self.retry_attempt = RetryAttempt::Finished;
                    self.retryable_failure = false;
                }
                RetryAttempt::Resumed => {
                    self.retry_end = Some(event);
                    return;
                }
                RetryAttempt::Waiting if event["success"] == false => {
                    self.retry_attempt = RetryAttempt::Finished;
                }
                _ => {}
            }
        }
        events.push(event);
        if self.retry_attempt == RetryAttempt::Finished {
            self.flush_retry_inputs(events);
        }
    }

    fn flush_retry_inputs(&mut self, events: &mut Vec<Value>) {
        for message in self.retry_inputs.drain(..) {
            Self::emit_message(&message, events);
        }
    }

    fn agent_end(&mut self, success: bool, will_retry: bool) -> Value {
        let messages = std::mem::take(&mut self.messages);
        json!({"type":"agent_end","success":success,"messages":messages,"willRetry":will_retry})
    }

    fn report_undispatched_failure(
        &mut self,
        args: &Cli,
        error: &str,
        aborted: bool,
        events: &mut Vec<Value>,
    ) {
        // A completed tool turn can still be open until the next request is dispatched.
        self.finish_turn(events);
        self.begin_turn(events);
        self.assistant = json!({
            "role": "assistant",
            "content": [{"type": "text", "text": ""}],
            "api": args.model_profiles.model_adapter(&args.provider, &args.model).api(),
            "provider": args.provider.id(),
            "model": args.model,
            "usage": usage_value(Usage::default(), &ModelMetadata::default()),
            "stopReason": if aborted { "aborted" } else { "error" },
            "errorMessage": error,
            "timestamp": timestamp(),
        });
        self.started = false;
        // Pi reports only the failure response in this agent_end.
        self.messages.clear();
        self.finish_message(None, events);
    }

    fn report_preparation_failure(
        &mut self,
        args: &Cli,
        aborted: bool,
        error: Option<&str>,
        events: &mut Vec<Value>,
    ) -> bool {
        // Admission and migration may publish user input before a model attempt.
        if !self.rpc_agent_active()
            || !matches!(
                self.retry_attempt,
                RetryAttempt::Initial | RetryAttempt::Resumed
            )
            || !std::mem::take(&mut self.request_preparing)
        {
            return false;
        }
        let aborted = self.aborted || aborted;
        let error = error.unwrap_or(if aborted {
            "Model request cancelled"
        } else {
            "Model request failed"
        });
        self.report_undispatched_failure(args, error, aborted, events);
        true
    }

    pub fn settle_rpc_operation(
        &mut self,
        args: &Cli,
        aborted: bool,
        success: bool,
        error: Option<&str>,
    ) -> Vec<Value> {
        // The worker's overall result can describe a different run in the chain.
        if (self.rpc_chained_run || self.rpc_unstarted_run_ended)
            && let Some(end) = self.rpc_run_end.take()
        {
            let events = self.settle_rpc(
                args,
                aborted && !self.rpc_unstarted_run_ended,
                end["success"] == true,
                end["errorMessage"].as_str(),
            );
            self.mark_aborted(aborted);
            return events;
        }
        self.settle_rpc(args, aborted, success, error)
    }

    pub fn settle_rpc(
        &mut self,
        args: &Cli,
        aborted: bool,
        success: bool,
        error: Option<&str>,
    ) -> Vec<Value> {
        if !self.rpc_agent_active() {
            return Vec::new();
        }
        let mut events = Vec::new();
        if !success {
            self.report_preparation_failure(args, aborted, error, &mut events);
        }
        self.request_preparing = false;
        events.extend(self.settle(aborted, success));
        events
    }

    pub fn settle(&mut self, aborted: bool, success: bool) -> Vec<Value> {
        self.aborted |= aborted;
        let mut events = Vec::new();
        if !self.assistant.is_null() && !self.ended {
            self.assistant["stopReason"] = json!(if self.aborted { "aborted" } else { "error" });
            self.assistant["errorMessage"] = json!(if self.aborted {
                "Model request cancelled"
            } else {
                "Model request failed"
            });
            self.finish_message(None, &mut events);
        }
        self.finish_turn(&mut events);
        // Waiting and finished retries have already emitted their last agent_end.
        self.flush_retry_inputs(&mut events);
        if !matches!(
            self.retry_attempt,
            RetryAttempt::Waiting | RetryAttempt::Finished
        ) {
            events.push(self.agent_end(success, false));
        }
        events.extend(self.retry_end.take());
        events
    }

    fn record(&mut self, event: Event, args: &Cli, events: &mut Vec<Value>) {
        match event {
            Event::User { content, .. } => {
                self.user(user_content(&content, &[]), events);
            }
            Event::UserWithImages {
                content, images, ..
            } => {
                self.user(user_content(&content, &images), events);
            }
            Event::CustomMessage { message } if args.mode == Some(super::OutputMode::Rpc) => {
                Self::emit_message(&custom_message_value(&message, timestamp()), events);
            }
            Event::SourceEntry { format, .. } if format == PREPARATION_RETRY_FORMAT => {
                self.preparation_retry_scheduled = true;
            }
            Event::SourceEntry { format, .. }
                if self.rpc_agent == RpcAgentState::Active
                    && self.retry_attempt == RetryAttempt::Finished
                    && format == "pi-rs:before-settle-activity-v1" =>
            {
                self.retry_attempt = RetryAttempt::Initial;
                events.push(json!({"type":"agent_start"}));
            }
            Event::CustomMessageDelivered { message, .. }
                if self.rpc_agent != RpcAgentState::Idle =>
            {
                self.input_message(custom_message_value(&message, timestamp()), events);
            }
            Event::ModelRequested { .. } if self.summary => {}
            Event::ModelRequested {
                model, request_id, ..
            } => {
                self.request_preparing = false;
                // The journal closes a logical turn after its final answer.
                // Pi emits a turn for every assistant response and tool batch.
                self.finish_turn(events);
                if self.retry_attempt == RetryAttempt::Waiting {
                    self.retry_attempt = RetryAttempt::Resumed;
                    events.push(json!({"type":"agent_start"}));
                }
                self.begin_turn(events);
                for message in std::mem::take(&mut self.retry_inputs) {
                    self.message(message, events);
                }
                self.retryable_failure = false;
                self.started = false;
                self.ended = false;
                self.request_id = request_id;
                self.metadata = ModelMetadata::default();
                self.assistant = json!({
                    "role":"assistant", "content":[],
                    "api": args.model_profiles.model_adapter(&args.provider, &args.model).api(),
                    "provider":args.provider.id(), "model":model,
                    "thinkingLevel":self.request_thinking.as_deref().or(args.thinking.as_deref()).unwrap_or("off"),
                    "timestamp":timestamp(), "stopReason":"stop",
                    "usage": usage_value(Usage::default(), &self.metadata),
                });
            }
            Event::ModelFinished { .. } if self.summary => self.summary = false,
            Event::ModelFinished {
                metadata,
                usage,
                failure,
                ..
            } => {
                self.metadata = metadata;
                if let Some(failure) = failure
                    && !self.assistant.is_null()
                {
                    self.retryable_failure = failure == ModelFailure::Retryable;
                    self.aborted |= failure == ModelFailure::Cancelled;
                    self.assistant["stopReason"] =
                        json!(if self.aborted { "aborted" } else { "error" });
                    self.assistant["errorMessage"] = json!(match failure {
                        ModelFailure::Cancelled => "Model request cancelled",
                        ModelFailure::Retryable => "Model request failed temporarily",
                        ModelFailure::Failed => "Model request failed",
                    });
                    self.finish_message(None, events);
                    self.finish_turn(events);
                } else if let UsageReport::Measured { usage } = usage
                    && !self.assistant.is_null()
                {
                    self.assistant["usage"] = usage_value(usage, &self.metadata);
                }
            }
            Event::Assistant {
                content,
                invocations,
                usage,
                ..
            } if !self.assistant.is_null() => {
                self.start_message(events);
                if let Some(usage) = usage {
                    self.assistant["usage"] = usage_value(usage, &self.metadata);
                }
                if let Some(id) = &self.metadata.provider_request_id {
                    self.assistant["responseId"] = json!(id);
                }
                if let Some(identity) = &self.metadata.resolved_model {
                    self.assistant["responseModel"] = json!(identity.model);
                }
                if !self.metadata.diagnostics.is_empty() {
                    self.assistant["diagnostics"] = json!(self.metadata.diagnostics);
                }
                self.assistant["stopReason"] = json!(if self.metadata.finish_reason.as_deref()
                    == Some("length")
                {
                    "length"
                } else if invocations.is_empty() {
                    "stop"
                } else {
                    "toolUse"
                });
                self.close_block(events);
                self.finish_reasoning_items(events);
                self.finish_text_items(events);
                let blocks = self.assistant["content"]
                    .as_array_mut()
                    .expect("assistant blocks");
                if let Some(reasoning) = &self.metadata.reasoning
                    && !blocks.iter().any(|block| block["type"] == "thinking")
                {
                    let index = if self.pending_tools.is_empty() {
                        0
                    } else {
                        blocks.len()
                    };
                    blocks.insert(index, json!({"type":"thinking","thinking":reasoning}));
                }
                if !content.is_empty() && !blocks.iter().any(|block| block["type"] == "text") {
                    blocks.push(json!({"type":"text","text":content}));
                }
                let mut finalized = HashSet::new();
                for invocation in invocations {
                    let call = tool_call_value(&invocation.call);
                    let blocks = self.assistant["content"]
                        .as_array_mut()
                        .expect("assistant blocks");
                    let pending = self
                        .pending_tools
                        .values()
                        .find(|pending| blocks[pending.content_index]["id"] == invocation.call.id);
                    let index = if let Some(pending) = pending {
                        blocks[pending.content_index] = call.clone();
                        finalized.insert(pending.content_index);
                        pending.content_index
                    } else {
                        let index = blocks.len();
                        blocks.push(call.clone());
                        self.update(
                            json!({"type":"toolcall_start","contentIndex":index}),
                            events,
                        );
                        index
                    };
                    self.update(
                        json!({"type":"toolcall_end","contentIndex":index,"toolCall":call}),
                        events,
                    );
                    self.calls
                        .insert(invocation.operation_id, (invocation, None));
                }
                let incomplete: HashSet<_> = self
                    .pending_tools
                    .drain()
                    .map(|(_, pending)| pending.content_index)
                    .filter(|index| !finalized.contains(index))
                    .collect();
                if !incomplete.is_empty() {
                    let mut index = 0;
                    self.assistant["content"]
                        .as_array_mut()
                        .expect("assistant blocks")
                        .retain(|_| {
                            let keep = !incomplete.contains(&index);
                            index += 1;
                            keep
                        });
                }
                self.finish_message(Some(content), events);
                if self
                    .retry_end
                    .as_ref()
                    .is_some_and(|event| event["success"] == true)
                {
                    events.extend(self.retry_end.take());
                    self.retry_attempt = RetryAttempt::Initial;
                }
            }
            Event::ToolPlanned {
                invocation,
                parent_operation,
            } => {
                if invocation.call.name == super::operation_models::TOOL {
                    return;
                }
                let parent = self
                    .calls
                    .get(&parent_operation)
                    .map(|(parent, _)| parent.call.id.clone());
                self.calls
                    .insert(invocation.operation_id, (invocation, parent));
            }
            Event::ToolStarted { operation_id, .. } => {
                events.extend(self.start_tool(operation_id));
            }
            Event::ToolFinished {
                operation_id,
                outcome,
                ..
            }
            | Event::ToolReconciled {
                operation_id,
                outcome,
            } => {
                self.started_tools.remove(&operation_id);
                let metadata = self
                    .result_metadata
                    .remove(&operation_id)
                    .unwrap_or_default();
                if let Some((invocation, parent)) = self.calls.remove(&operation_id) {
                    let is_error = tool_failed(&outcome);
                    let mut result = tool_event_result_value(
                        &outcome.tool_content(),
                        Some(&outcome),
                        Some(outcome.is_structured()),
                    );
                    add_codemode_usage(&mut result, &invocation.call.name, Some(&outcome));
                    if let Some(content) = &metadata.structured_content {
                        result["structuredContent"] = content.clone();
                    }
                    let mut event = json!({
                        "type":"tool_execution_end","toolCallId":invocation.call.id,
                        "toolName":invocation.call.name,"result":result,"isError":is_error,
                    });
                    if let Some(progress) = self.codemode_progress.remove(&operation_id) {
                        event["codemodeProgress"] = progress;
                    }
                    if let Some(duration_ms) = metadata.duration_ms {
                        event["durationMs"] = json!(duration_ms);
                    }
                    if let Some(parent) = &parent {
                        event["parentToolCallId"] = json!(parent);
                    }
                    events.push(event);
                    if parent.is_none() {
                        let mut message = result;
                        if metadata.structured_content.is_some()
                            || matches!(outcome, Outcome::TextResultWithStructuredContent { .. })
                        {
                            message
                                .as_object_mut()
                                .expect("result object")
                                .remove("structuredContent");
                        }
                        message["role"] = json!("toolResult");
                        message["toolCallId"] = json!(invocation.call.id);
                        message["toolName"] = json!(invocation.call.name);
                        message["isError"] = json!(is_error);
                        if let Some(duration_ms) = metadata.duration_ms {
                            message["durationMs"] = json!(duration_ms);
                        }
                        message["timestamp"] = json!(timestamp());
                        self.message(message.clone(), events);
                        self.tool_results.push(message);
                    }
                }
            }
            Event::TurnFinished { .. } => self.finish_turn(events),
            _ => {}
        }
    }

    fn begin_turn(&mut self, events: &mut Vec<Value>) {
        if !self.turn {
            self.turn = true;
            events.push(json!({"type":"turn_start"}));
        }
    }

    fn finish_turn(&mut self, events: &mut Vec<Value>) {
        if self.turn && !self.assistant.is_null() {
            self.turn = false;
            events.push(
                json!({"type":"turn_end","message":self.assistant,"toolResults":self.tool_results}),
            );
            self.tool_results.clear();
            self.pending_tools.clear();
            self.reasoning_items.clear();
            self.text_items.clear();
            self.assistant = Value::Null;
            self.request_id = None;
        }
    }

    fn user(&mut self, content: Value, events: &mut Vec<Value>) {
        if self.ended && self.rpc_agent != RpcAgentState::Preparing {
            self.finish_turn(events);
        }
        self.input_message(
            json!({"role":"user","content":content,"timestamp":timestamp()}),
            events,
        );
    }

    fn input_message(&mut self, message: Value, events: &mut Vec<Value>) {
        if self.rpc_agent == RpcAgentState::Preparing {
            // Initial user input and supplements can commit before agent_start.
            self.rpc_initial_messages.push(message);
            return;
        }
        match self.retry_attempt {
            // A steering message can commit before request preparation fails.
            // Wait for dispatch before opening the retry's RPC activity.
            RetryAttempt::Waiting => self.retry_inputs.push(message),
            RetryAttempt::Finished => Self::emit_message(&message, events),
            _ => {
                self.begin_turn(events);
                self.message(message, events);
            }
        }
    }

    fn message(&mut self, message: Value, events: &mut Vec<Value>) {
        Self::emit_message(&message, events);
        self.messages.push(message);
    }

    fn emit_message(message: &Value, events: &mut Vec<Value>) {
        events.push(json!({"type":"message_start","message":message}));
        events.push(json!({"type":"message_end","message":message}));
    }

    fn start_message(&mut self, events: &mut Vec<Value>) {
        if !self.started {
            self.started = true;
            events.push(json!({"type":"message_start","message":self.assistant}));
        }
    }

    fn finish_message(&mut self, content: Option<String>, events: &mut Vec<Value>) {
        self.start_message(events);
        self.close_block(events);
        self.finish_reasoning_items(events);
        self.finish_text_items(events);
        if let Some(content) = content {
            let blocks = self.assistant["content"]
                .as_array_mut()
                .expect("assistant blocks");
            if self.metadata.assistant_text_edited {
                let first_text = blocks.iter().position(|block| block["type"] == "text");
                blocks.retain(|block| block["type"] != "text");
                if !content.is_empty() {
                    let index = first_text.unwrap_or(0).min(blocks.len());
                    blocks.insert(index, json!({"type": "text", "text": content}));
                }
            } else {
                let mut text = blocks.iter_mut().filter(|block| block["type"] == "text");
                if let Some(first) = text.next()
                    && text.next().is_none()
                {
                    first["text"] = json!(content);
                }
            }
        }
        events.push(json!({"type":"message_end","message":self.assistant}));
        self.messages.push(self.assistant.clone());
        self.ended = true;
    }

    fn update(&self, mut update: Value, events: &mut Vec<Value>) {
        if update["type"] == "toolcall_start"
            && let Some(index) = update["contentIndex"].as_u64()
            && let Some(call) = self.assistant["content"].get(index as usize)
        {
            update["id"] = call["id"].clone();
            update["toolName"] = call["name"].clone();
        }
        if self.compact_message_updates {
            // Without the cumulative message, this is the only early sign that
            // the thinking block holds no text to show.
            if update["type"] == "thinking_start"
                && let Some(index) = update["contentIndex"].as_u64()
                && self.assistant["content"][index as usize]["redacted"] == true
            {
                update["redacted"] = json!(true);
            }
            events.push(json!({
                "type":"message_update",
                "usage":self.assistant["usage"],
                "assistantMessageEvent":update,
            }));
        } else {
            update["partial"] = self.assistant.clone();
            events.push(json!({
                "type":"message_update",
                "usage":self.assistant["usage"],
                "message":self.assistant,
                "assistantMessageEvent":update,
            }));
        }
    }

    fn delta(&mut self, kind: &'static str, delta: &str, events: &mut Vec<Value>) {
        self.start_message(events);
        if self.block != Some(kind) {
            self.close_block(events);
            let blocks = self.assistant["content"]
                .as_array_mut()
                .expect("assistant blocks");
            let index = blocks.len();
            blocks.push(json!({"type":kind,(kind):""}));
            self.block = Some(kind);
            self.update(
                json!({"type":format!("{kind}_start"),"contentIndex":index}),
                events,
            );
        }
        let blocks = self.assistant["content"]
            .as_array_mut()
            .expect("assistant blocks");
        let index = blocks.len() - 1;
        if let Value::String(content) = &mut blocks[index][kind] {
            content.push_str(delta);
        }
        self.update(
            json!({"type":format!("{kind}_delta"),"contentIndex":index,"delta":delta}),
            events,
        );
    }

    fn reasoning_item_index(&mut self, output_index: u64, events: &mut Vec<Value>) -> usize {
        self.reasoning_item_start(output_index, false, events)
    }

    fn reasoning_item_start(
        &mut self,
        output_index: u64,
        redacted: bool,
        events: &mut Vec<Value>,
    ) -> usize {
        if let Some(&(index, _)) = self.reasoning_items.get(&output_index) {
            return index;
        }
        self.start_message(events);
        self.close_block(events);
        let blocks = self.assistant["content"]
            .as_array_mut()
            .expect("assistant blocks");
        let index = blocks.len();
        blocks.push(if redacted {
            json!({"type":"thinking", "thinking":"[Reasoning redacted]", "redacted":true})
        } else {
            json!({"type":"thinking","thinking":""})
        });
        self.reasoning_items.insert(output_index, (index, false));
        self.update(
            json!({"type":"thinking_start","contentIndex":index}),
            events,
        );
        index
    }

    fn reasoning_item_delta(&mut self, output_index: u64, delta: &str, events: &mut Vec<Value>) {
        let index = self.reasoning_item_index(output_index, events);
        if self.reasoning_items[&output_index].1
            || self.assistant["content"][index]["redacted"] == true
        {
            return;
        }
        if let Value::String(content) = &mut self.assistant["content"][index]["thinking"] {
            content.push_str(delta);
        }
        self.update(
            json!({"type":"thinking_delta","contentIndex":index,"delta":delta}),
            events,
        );
    }

    fn reasoning_item_end(&mut self, output_index: u64, content: &str, events: &mut Vec<Value>) {
        let index = self.reasoning_item_index(output_index, events);
        let ended = &mut self
            .reasoning_items
            .get_mut(&output_index)
            .expect("reasoning item")
            .1;
        if *ended {
            return;
        }
        *ended = true;
        let content = if self.assistant["content"][index]["redacted"] == true {
            "[Reasoning redacted]"
        } else {
            content
        };
        self.assistant["content"][index]["thinking"] = json!(content);
        self.update(
            json!({"type":"thinking_end","contentIndex":index,"content":content}),
            events,
        );
    }

    fn finish_reasoning_items(&mut self, events: &mut Vec<Value>) {
        let mut pending: Vec<_> = self
            .reasoning_items
            .iter()
            .filter_map(|(&output, &(index, ended))| (!ended).then_some((index, output)))
            .collect();
        pending.sort_unstable();
        for (index, output) in pending {
            let content = self.assistant["content"][index]["thinking"]
                .as_str()
                .expect("thinking block")
                .to_owned();
            self.reasoning_item_end(output, &content, events);
        }
    }

    fn text_item_index(&mut self, output_index: u64, events: &mut Vec<Value>) -> usize {
        if let Some(&(index, _)) = self.text_items.get(&output_index) {
            return index;
        }
        self.start_message(events);
        self.close_block(events);
        let blocks = self.assistant["content"]
            .as_array_mut()
            .expect("assistant blocks");
        let index = blocks.len();
        blocks.push(json!({"type":"text","text":""}));
        self.text_items.insert(output_index, (index, false));
        self.update(json!({"type":"text_start","contentIndex":index}), events);
        index
    }

    fn text_item_delta(&mut self, output_index: u64, delta: &str, events: &mut Vec<Value>) {
        let index = self.text_item_index(output_index, events);
        if self.text_items[&output_index].1 {
            return;
        }
        if let Value::String(content) = &mut self.assistant["content"][index]["text"] {
            content.push_str(delta);
        }
        self.update(
            json!({"type":"text_delta","contentIndex":index,"delta":delta}),
            events,
        );
    }

    fn text_item_end(&mut self, output_index: u64, content: &str, events: &mut Vec<Value>) {
        let index = self.text_item_index(output_index, events);
        let ended = &mut self.text_items.get_mut(&output_index).expect("text item").1;
        if *ended {
            return;
        }
        *ended = true;
        self.assistant["content"][index]["text"] = json!(content);
        self.update(
            json!({"type":"text_end","contentIndex":index,"content":content}),
            events,
        );
    }

    fn finish_text_items(&mut self, events: &mut Vec<Value>) {
        let mut pending: Vec<_> = self
            .text_items
            .iter()
            .filter_map(|(&output, &(index, ended))| (!ended).then_some((index, output)))
            .collect();
        pending.sort_unstable();
        for (index, output) in pending {
            let content = self.assistant["content"][index]["text"]
                .as_str()
                .expect("text block")
                .to_owned();
            self.text_item_end(output, &content, events);
        }
    }

    fn tool_delta(&mut self, delta: ToolCallDelta, events: &mut Vec<Value>) {
        self.start_message(events);
        self.close_block(events);
        let blocks = self.assistant["content"]
            .as_array_mut()
            .expect("assistant blocks");
        let next = blocks.len();
        let pending = self.pending_tools.entry(delta.index).or_insert_with(|| {
            blocks.push(json!({"type":"toolCall","id":"","name":"","arguments":{}}));
            PendingTool {
                content_index: next,
                arguments: super::StreamingJson::default(),
            }
        });
        let index = pending.content_index;
        let block = &mut blocks[index];
        for (field, fragment) in [("id", &delta.id), ("name", &delta.name)] {
            if !fragment.is_empty()
                && let Value::String(value) = &mut block[field]
            {
                value.push_str(fragment);
            }
        }
        if index == next {
            self.update(
                json!({"type":"toolcall_start","contentIndex":index}),
                events,
            );
        }
        if !delta.arguments.is_empty() {
            let pending = self
                .pending_tools
                .get_mut(&delta.index)
                .expect("open tool call");
            let arguments = pending.arguments.append(&delta.arguments);
            if arguments.is_object() {
                self.assistant["content"][index]["arguments"] = arguments;
            }
            self.update(
                json!({"type":"toolcall_delta","contentIndex":index,"delta":delta.arguments}),
                events,
            );
        }
    }

    fn close_block(&mut self, events: &mut Vec<Value>) {
        if let Some(kind) = self.block.take() {
            let index = self.assistant["content"]
                .as_array()
                .expect("assistant blocks")
                .len()
                - 1;
            self.update(json!({"type":format!("{kind}_end"),"contentIndex":index,"content":self.assistant["content"][index][kind]}), events);
        }
    }
}

fn is_boundary_draft(record: &Record) -> bool {
    matches!(record.event, Event::CustomMessage { .. })
        && pi_rs::record_event_metadata(record.id)
            .is_some_and(|metadata| metadata["boundaryDraft"] == true)
}

pub(super) fn boundary_draft_event(record: &Record) -> Option<Value> {
    is_boundary_draft(record)
        .then(|| json!({"type":"record","record":record,"_boundary_draft":true}))
}

pub(super) fn auto_compaction_value(
    reason: pi_rs::CompactionTrigger,
    update: &pi_rs::AutoCompactionUpdate,
) -> Value {
    use pi_rs::AutoCompactionUpdate;

    match update {
        AutoCompactionUpdate::Started => json!({"type":"compaction_start","reason":reason}),
        AutoCompactionUpdate::Completed {
            compaction_entry,
            details,
            estimated_tokens_after,
            will_retry,
        } => {
            let Event::Compacted {
                summary,
                retain_from,
                tokens_before,
                usage,
                usage_metadata,
                ..
            } = &compaction_entry.event
            else {
                unreachable!("completed automatic compaction must have a compaction record");
            };
            let mut result = json!({
                "summary":summary,
                "firstKeptEntryId":retain_from.unwrap_or(compaction_entry.id).to_string(),
                "tokensBefore":tokens_before.unwrap_or_default(),
                "estimatedTokensAfter":estimated_tokens_after,
            });
            if let Some(usage) = usage {
                let metadata = usage_metadata.as_ref().map(|usage| &usage.metadata);
                result["usage"] =
                    usage_value(*usage, metadata.unwrap_or(&ModelMetadata::default()));
            }
            if let Some(details) = details {
                result["details"] = details.clone();
            }
            json!({"type":"compaction_end","reason":reason,"aborted":false,"willRetry":will_retry,"result":result})
        }
        AutoCompactionUpdate::Failed {
            aborted,
            error_message,
        } => {
            let mut event = json!({"type":"compaction_end","reason":reason,"aborted":aborted,"willRetry":false});
            if let Some(error_message) = error_message {
                event["errorMessage"] = json!(error_message);
            }
            event
        }
    }
}

fn timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod streaming_tool_tests {
    use super::*;
    use pi_rs::ToolCall;

    #[test]
    fn portable_usage_reports_reasoning_without_counting_it_twice() {
        let usage = Usage {
            input_tokens: 12,
            output_tokens: 9,
        };
        let metadata = ModelMetadata {
            reasoning_output_tokens: Some(4),
            ..Default::default()
        };
        let value = usage_value(usage, &metadata);
        assert_eq!(value["reasoning"], 4);
        assert_eq!(value["output"], 9);
        assert_eq!(value["totalTokens"], 21);
        assert!(
            usage_value(usage, &ModelMetadata::default())
                .get("reasoning")
                .is_none()
        );
    }

    use clap::Parser;

    #[test]
    fn native_message_edit_replaces_every_streamed_text_block_in_final_rpc_message() {
        let mut stream = Stream {
            assistant: json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "reasoning"},
                {"type": "text", "text": "first"},
                {"type": "toolCall", "id": "call-1", "name": "read", "arguments": {}},
                {"type": "text", "text": "second"}
            ]}),
            started: true,
            metadata: ModelMetadata {
                assistant_text_edited: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut events = Vec::new();
        stream.finish_message(Some("replace both".into()), &mut events);
        let end = events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap();
        assert_eq!(
            end["message"]["content"],
            json!([
                {"type": "thinking", "thinking": "reasoning"},
                {"type": "text", "text": "replace both"},
                {"type": "toolCall", "id": "call-1", "name": "read", "arguments": {}}
            ])
        );
    }

    #[test]
    fn tool_attempt_start_is_deduplicated_by_operation_identity() {
        let args = Cli::parse_from(["pi"]);
        let mut stream = Stream::default();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let fallback = Uuid::new_v4();
        for (operation_id, arguments) in [
            (first, r#"{"path":42}"#),
            (second, "[42]"),
            (fallback, "{}"),
        ] {
            stream.calls.insert(
                operation_id,
                (
                    Invocation {
                        operation_id,
                        call: ToolCall {
                            id: "repeated-id".into(),
                            name: "read".into(),
                            arguments: arguments.into(),
                        },
                    },
                    None,
                ),
            );
        }
        for (operation_id, arguments) in [(first, json!({"path":42})), (second, json!({}))] {
            let event = json!({"type":"internal_tool_attempt","operationId":operation_id});
            assert_eq!(
                stream.observe(&event, &args),
                vec![
                    json!({"type":"tool_execution_start","toolCallId":"repeated-id","toolName":"read","args":arguments})
                ]
            );
            let mut events = Vec::new();
            stream.record(
                Event::ToolStarted {
                    operation_id,
                    tool_execution: None,
                },
                &args,
                &mut events,
            );
            assert!(events.is_empty());
        }

        let mut events = Vec::new();
        stream.record(
            Event::ToolFinished {
                operation_id: first,
                outcome: Outcome::Skipped("rejected before dispatch".into()),
                states: Default::default(),
            },
            &args,
            &mut events,
        );
        assert_eq!(events[0]["type"], "tool_execution_end");
        assert!(!stream.started_tools.contains(&first));
        assert!(stream.started_tools.contains(&second));
        assert!(
            stream
                .observe(
                    &json!({"type":"internal_tool_attempt","operationId":first}),
                    &args
                )
                .is_empty()
        );

        events.clear();
        stream.record(
            Event::ToolStarted {
                operation_id: fallback,
                tool_execution: None,
            },
            &args,
            &mut events,
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["type"], "tool_execution_start");
    }

    #[test]
    fn automatic_compaction_uses_pi_16_event_names() {
        use pi_rs::{AutoCompactionUpdate, CompactionTrigger};

        assert_eq!(
            auto_compaction_value(CompactionTrigger::Threshold, &AutoCompactionUpdate::Started),
            json!({"type":"compaction_start","reason":"threshold"})
        );
        assert_eq!(
            auto_compaction_value(
                CompactionTrigger::Overflow,
                &AutoCompactionUpdate::Failed {
                    aborted: true,
                    error_message: None
                },
            ),
            json!({"type":"compaction_end","reason":"overflow","aborted":true,"willRetry":false})
        );
    }

    #[test]
    fn failed_model_attempts_expose_classification_without_provider_text() {
        let args = Cli::parse_from(["pi"]);
        for (failure, reason, message) in [
            (ModelFailure::Failed, "error", "Model request failed"),
            (
                ModelFailure::Retryable,
                "error",
                "Model request failed temporarily",
            ),
            (
                ModelFailure::Cancelled,
                "aborted",
                "Model request cancelled",
            ),
        ] {
            let mut stream = Stream {
                assistant: json!({"role":"assistant","content":[]}),
                ..Stream::default()
            };
            let mut events = Vec::new();
            stream.begin_turn(&mut events);
            stream.record(
                Event::ModelFinished {
                    request_id: Uuid::new_v4(),
                    metadata: ModelMetadata::default(),
                    usage: UsageReport::Unconfirmed,
                    failure: Some(failure),
                    partial: String::new(),
                    reply: None,
                },
                &args,
                &mut events,
            );
            let end = events
                .iter()
                .find(|event| event["type"] == "message_end")
                .unwrap();
            assert_eq!(end["message"]["stopReason"], reason);
            assert_eq!(end["message"]["errorMessage"], message);
            assert_eq!(stream.messages[0], end["message"]);
            let turn = events
                .iter()
                .find(|event| event["type"] == "turn_end")
                .unwrap();
            assert_eq!(turn["message"], end["message"]);
        }
    }

    #[test]
    fn redacted_reasoning_starts_with_complete_block_without_delta() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        let mut events = stream.observe(
            &json!({"type":"reasoning_item_start", "index":4, "redacted":true}),
            &args,
        );
        events.extend(stream.observe(
            &json!({"type":"reasoning_item_end", "index":4, "content":"[Reasoning redacted]"}),
            &args,
        ));
        let updates: Vec<_> = events
            .iter()
            .filter_map(|e| e.get("assistantMessageEvent"))
            .collect();
        assert_eq!(
            updates
                .iter()
                .map(|e| e["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["thinking_start", "thinking_end"]
        );
        for update in updates {
            assert_eq!(
                update["partial"]["content"][0],
                json!({"type":"thinking", "thinking":"[Reasoning redacted]", "redacted":true})
            );
        }
    }

    #[test]
    fn user_events_preserve_text_block_for_text_and_image_only_inputs() {
        let image = pi_rs::ImageContent {
            data: "aW1hZ2U=".into(),
            mime_type: "image/png".into(),
        };
        let cases = [
            (
                Event::User {
                    content: "hello".into(),
                    input_id: None,
                },
                json!([{ "type":"text", "text":"hello" }]),
            ),
            (
                Event::UserWithImages {
                    content: "".into(),
                    images: vec![image],
                    input_id: None,
                },
                json!([{ "type":"text", "text":"" }, { "type":"image", "data":"aW1hZ2U=", "mimeType":"image/png" }]),
            ),
        ];
        for (event, expected) in cases {
            let mut stream = Stream::default();
            let mut events = Vec::new();
            stream.record(event, &Cli::parse_from(["pi"]), &mut events);
            for kind in ["message_start", "message_end"] {
                let message = events.iter().find(|event| event["type"] == kind).unwrap();
                assert_eq!(message["message"]["content"], expected);
            }
            assert_eq!(stream.messages[0]["content"], expected);
        }
    }

    #[test]
    fn rpc_context_messages_after_retry_wait_do_not_start_a_turn() {
        let args = Cli::parse_from(["pi", "--mode", "rpc"]);
        let mut stream = Stream {
            rpc_agent: RpcAgentState::Active,
            retry_attempt: RetryAttempt::Finished,
            ..Default::default()
        };
        let message = |content: &str| pi_rs::CustomMessage {
            custom_type: "fixture".into(),
            content: pi_rs::ContextContent::Text(content.into()),
            display: true,
            details: None,
        };
        let mut events = Vec::new();
        stream.record(
            Event::CustomMessageDelivered {
                id: Uuid::new_v4(),
                message: message("final drain"),
            },
            &args,
            &mut events,
        );
        stream.record(
            Event::CustomMessage {
                message: message("settled hook"),
            },
            &args,
            &mut events,
        );
        assert_eq!(events.len(), 4);
        for (pair, content) in events.chunks_exact(2).zip(["final drain", "settled hook"]) {
            assert_eq!(pair[0]["type"], "message_start");
            assert_eq!(pair[1]["type"], "message_end");
            assert_eq!(pair[0]["message"], pair[1]["message"]);
            assert_eq!(pair[1]["message"]["content"], content);
        }
        assert!(stream.messages.is_empty());
        assert!(stream.settle(false, false).is_empty());
    }

    #[test]
    fn rpc_preparation_retry_does_not_end_an_unstarted_activity() {
        let args = Cli::parse_from(["pi", "--mode", "rpc"]);
        let preparation_retry = || Event::SourceEntry {
            format: PREPARATION_RETRY_FORMAT.into(),
            entry: Value::Null,
        };
        for state in [RpcAgentState::Idle, RpcAgentState::Preparing] {
            let mut stream = Stream {
                rpc_agent: state,
                ..Stream::default()
            };
            let start = json!({"type":"auto_retry_start","attempt":1});
            let end = json!({"type":"auto_retry_end","success":false,"attempt":1});
            let mut events = Vec::new();
            stream.record(preparation_retry(), &args, &mut events);
            stream.retry(start.clone(), &args, &mut events);
            stream.retry(end.clone(), &args, &mut events);
            assert_eq!(events, [start, end]);
            assert!(
                stream
                    .settle_rpc(&args, false, false, Some("preflight failed"))
                    .is_empty()
            );
        }

        let mut stream = Stream {
            rpc_agent: RpcAgentState::Active,
            ..Stream::default()
        };
        let mut events = Vec::new();
        let restored = json!({"type":"auto_retry_start","attempt":1,"delayMs":0});
        stream.retry(restored.clone(), &args, &mut events);
        assert_eq!(events, [restored]);
        events.clear();
        for attempt in [1, 2] {
            stream.record(preparation_retry(), &args, &mut events);
            stream.retry(
                json!({"type":"auto_retry_start","attempt":attempt}),
                &args,
                &mut events,
            );
        }
        let kinds: Vec<_> = events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "turn_start",
                "message_start",
                "message_end",
                "turn_end",
                "agent_end",
                "auto_retry_start",
                "auto_retry_start",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rpc_preparation_retries_preserve_turn_and_activity_boundaries() {
        use pi_rs::{
            Error, Message, Model, ModelEvent, ModelRequest, ModelStream, RetryEvent,
            RetrySettings, SessionBuilder, Usage,
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicU32, Ordering},
        };
        use std::time::Duration;

        const PREPARATION_ERROR: &str = "temporary preparation outage";

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Backoff {
            Wait,
            CancelRetry,
            AbortRun,
        }

        struct PreparingModel {
            failures_remaining: AtomicU32,
            requests: Mutex<Vec<Vec<Message>>>,
        }

        #[async_trait::async_trait]
        impl Model for PreparingModel {
            async fn prepare_context<'a>(
                &'a self,
                _: &ModelRequest,
            ) -> pi_rs::Result<Option<Arc<dyn Model + 'a>>> {
                let failure = self.failures_remaining.fetch_update(
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                    |remaining| remaining.checked_sub(1),
                );
                if failure.is_ok() {
                    return Err(Error::RetryableModel(PREPARATION_ERROR.into()));
                }
                Ok(None)
            }

            async fn stream(&self, request: ModelRequest) -> pi_rs::Result<ModelStream> {
                self.requests.lock().unwrap().push(request.messages);
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("continued".into())),
                    Ok(ModelEvent::Complete {
                        calls: Vec::new(),
                        usage: Some(Usage {
                            input_tokens: 10,
                            output_tokens: 2,
                        }),
                    }),
                ])))
            }
        }

        for (failures, backoff) in [
            (0, Backoff::Wait),
            (1, Backoff::Wait),
            (2, Backoff::Wait),
            (2, Backoff::CancelRetry),
            (2, Backoff::AbortRun),
        ] {
            let abort_run = backoff == Backoff::AbortRun;
            let model = Arc::new(PreparingModel {
                failures_remaining: AtomicU32::new(failures),
                requests: Mutex::default(),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .in_memory()
                .unwrap();
            let control = session.controls();
            control
                .set_retry_settings(RetrySettings {
                    enabled: true,
                    max_retries: 2,
                    base_delay_ms: 100,
                    max_agent_delay_ms: 100,
                })
                .unwrap();
            let mut settlements = session.subscribe_run_settlement();
            let waiting = tokio::sync::Notify::new();
            let args = Cli::parse_from(["pi", "--mode", "rpc", "--model", "fixture"]);
            let mut stream = Stream::default();
            assert!(stream.start_rpc_agent().is_empty());
            let mut events = vec![json!({"type":"agent_start"})];
            let mut observer = |notification: Notification<'_>| {
                let event = match notification {
                    Notification::Committed(record) => json!({"type":"record","record":record}),
                    Notification::ToolInventory {
                        phase: pi_rs::ToolInventoryPhase::RequestPreparation,
                        ..
                    } => json!({"type":REQUEST_PREPARATION_EVENT}),
                    Notification::Retry(event) => {
                        if matches!(event, RetryEvent::Start { attempt, .. } if attempt == failures)
                        {
                            waiting.notify_one();
                        }
                        serde_json::to_value(event).unwrap()
                    }
                    _ => return,
                };
                events.extend(stream.observe(&event, &args));
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    session.prompt_with_observer("initial", &mut observer),
                    async {
                        if backoff != Backoff::Wait {
                            waiting.notified().await;
                            control.follow_up("queued").await.unwrap();
                            if abort_run {
                                control.abort();
                            } else {
                                control.abort_retry().unwrap();
                            }
                        }
                    },
                )
            })
            .await
            .unwrap();

            let settlement = settlements.try_recv().unwrap();
            assert_eq!(settlement.aborted, abort_run);
            assert!(settlements.try_recv().is_err());
            events.extend(stream.settle_rpc(&args, settlement.aborted, result.is_ok(), None));
            events.push(json!({"type":"agent_settled","aborted":stream.aborted()}));

            let mut expected = vec!["agent_start", "turn_start"];
            if failures > 0 {
                expected.extend(["turn_end", "agent_end"]);
                expected.extend(std::iter::repeat_n("auto_retry_start", failures as usize));
                if backoff == Backoff::Wait {
                    expected.extend(["agent_start", "turn_start"]);
                }
                expected.push("auto_retry_end");
                if backoff == Backoff::CancelRetry {
                    expected.extend(["agent_start", "turn_start"]);
                }
            }
            if !abort_run {
                expected.extend(["turn_end", "agent_end"]);
            }
            expected.push("agent_settled");

            let boundaries: Vec<_> = events
                .iter()
                .filter(|event| {
                    matches!(
                        event["type"].as_str().unwrap(),
                        "agent_start"
                            | "turn_start"
                            | "turn_end"
                            | "agent_end"
                            | "auto_retry_start"
                            | "auto_retry_end"
                            | "agent_settled"
                    )
                })
                .collect();
            assert_eq!(
                boundaries
                    .iter()
                    .map(|event| event["type"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                expected,
                "failures={failures}, backoff={backoff:?}, events={events:?}"
            );
            assert_eq!(boundaries.last().unwrap()["aborted"], abort_run);

            let requests = model.requests.lock().unwrap();
            if abort_run {
                assert!(matches!(result, Err(Error::Cancelled)));
                assert!(requests.is_empty());
            } else {
                assert_eq!(result.unwrap(), "continued");
                assert_eq!(requests.len(), 1);
                assert_eq!(boundaries[boundaries.len() - 2]["success"], true);
                let last_input = if backoff == Backoff::CancelRetry {
                    "queued"
                } else {
                    "initial"
                };
                assert!(
                    matches!(requests[0].last(), Some(Message::User { content }) if content == last_input)
                );
            }

            if failures == 0 {
                continue;
            }
            let failure = &boundaries[2]["message"];
            assert_eq!(
                failure,
                &json!({
                    "role": "assistant",
                    "content": [{"type": "text", "text": ""}],
                    "api": args.model_profiles.model_adapter(&args.provider, &args.model).api(),
                    "provider": args.provider.id(),
                    "model": "fixture",
                    "usage": {
                        "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0.0},
                    },
                    "stopReason": "error",
                    "errorMessage": PREPARATION_ERROR,
                    "timestamp": failure["timestamp"].as_u64().unwrap(),
                })
            );
            assert_eq!(boundaries[2]["toolResults"], json!([]));
            assert_eq!(boundaries[3]["messages"], json!([failure]));
            assert_eq!(boundaries[3]["willRetry"], true);
            assert_eq!(boundaries[3]["success"], false);

            let turn_end = events
                .iter()
                .position(|event| event["type"] == "turn_end")
                .unwrap();
            assert_eq!(
                events[turn_end - 2..turn_end],
                [
                    json!({"type": "message_start", "message": failure}),
                    json!({"type": "message_end", "message": failure}),
                ],
            );
            let retry_end = events
                .iter()
                .find(|event| event["type"] == "auto_retry_end")
                .unwrap();
            assert_eq!(retry_end["success"], backoff == Backoff::Wait);
            assert_eq!(retry_end["attempt"], failures);
            if backoff != Backoff::Wait {
                assert_eq!(retry_end["finalError"], "Retry cancelled");
            }
            if backoff == Backoff::CancelRetry {
                let start = events
                    .iter()
                    .rposition(|event| event["type"] == "agent_start")
                    .unwrap();
                let queued = events
                    .iter()
                    .position(|event| {
                        event["type"] == "message_end"
                            && event["message"]["role"] == "user"
                            && event["message"]["content"][0]["text"] == "queued"
                    })
                    .unwrap();
                assert!(start < queued);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rpc_closes_preparation_failures_after_tools_and_before_continuation() {
        use pi_rs::{
            AgentActivityOutcome, AgentBeforeSettle, BoundaryDecision, BoundaryDraft,
            ContextContent, CustomMessage, Error, Extension, ExtensionResult, ExtensionState,
            Message, Model, ModelEvent, ModelRequest, ModelStream, RetrySettings, SessionBuilder,
            Tool, ToolContext, ToolSpec, with_before_settle_error_callback,
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        };

        const FAILURE: &str = "request preparation failed";
        const TOOL_RESULT: &str = "tool completed";

        #[derive(Clone, Copy)]
        struct TestTool {
            continue_after_error: Option<bool>,
        }

        #[async_trait::async_trait]
        impl Extension for TestTool {
            fn id(&self) -> &str {
                "preparation-fixture"
            }

            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                vec![Arc::new(*self)]
            }

            fn handles_agent_before_settle(&self) -> bool {
                self.continue_after_error.is_some()
            }

            async fn agent_before_settle(
                &self,
                event: &AgentBeforeSettle,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<BoundaryDecision> {
                if !matches!(event.outcome, AgentActivityOutcome::Error) {
                    return Ok(BoundaryDecision::default());
                }
                Ok(BoundaryDecision {
                    entries: Some(vec![BoundaryDraft::CustomMessage {
                        message: CustomMessage {
                            custom_type: "boundary".into(),
                            content: ContextContent::Text("preparation failed".into()),
                            display: false,
                            details: None,
                        },
                    }]),
                    should_continue: self.continue_after_error,
                })
            }
        }

        #[async_trait::async_trait]
        impl Tool for TestTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "fixture_tool".into(),
                    description: "Return a fixture result".into(),
                    parameters: json!({"type":"object"}),
                }
            }

            async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
                Outcome::Succeeded(TOOL_RESULT.into())
            }
        }

        struct PreparingModel {
            after_tool: bool,
            failed: AtomicBool,
        }

        fn has_tool_result(request: &ModelRequest) -> bool {
            request.messages.iter().any(|message| {
                matches!(message, Message::Tool { content, is_error: false, .. }
                    if content == TOOL_RESULT)
            })
        }

        #[async_trait::async_trait]
        impl Model for PreparingModel {
            async fn prepare_context<'a>(
                &'a self,
                request: &ModelRequest,
            ) -> pi_rs::Result<Option<Arc<dyn Model + 'a>>> {
                if (!self.after_tool || has_tool_result(request))
                    && !self.failed.swap(true, Ordering::Relaxed)
                {
                    return Err(Error::RetryableModel(FAILURE.into()));
                }
                Ok(None)
            }

            async fn stream(&self, request: ModelRequest) -> pi_rs::Result<ModelStream> {
                assert!(self.after_tool, "failed preparation must not dispatch");
                let events = if has_tool_result(&request) {
                    vec![
                        Ok(ModelEvent::Text("recovered".into())),
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: None,
                        }),
                    ]
                } else {
                    vec![Ok(ModelEvent::Complete {
                        calls: vec![ToolCall {
                            id: "call-1".into(),
                            name: "fixture_tool".into(),
                            arguments: "{}".into(),
                        }],
                        usage: None,
                    })]
                };
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        #[derive(Clone, Copy)]
        enum Completion {
            Settle,
            Abort,
            Retry,
            Boundary(bool),
        }

        for (after_tool, completion) in [
            (false, Completion::Settle),
            (true, Completion::Settle),
            (true, Completion::Abort),
            (true, Completion::Retry),
            (true, Completion::Boundary(false)),
            (true, Completion::Boundary(true)),
        ] {
            let retry = matches!(completion, Completion::Retry);
            let aborted = matches!(completion, Completion::Abort);
            let continue_after_error = match completion {
                Completion::Boundary(should_continue) => Some(should_continue),
                _ => None,
            };
            let recovered = retry || continue_after_error == Some(true);
            let model = Arc::new(PreparingModel {
                after_tool,
                failed: AtomicBool::new(false),
            });
            let mut session = SessionBuilder::new(model, "fixture")
                .extension(Arc::new(TestTool {
                    continue_after_error,
                }))
                .unwrap()
                .in_memory()
                .unwrap();
            let control = session.controls();
            control
                .set_retry_settings(RetrySettings {
                    enabled: retry,
                    max_retries: 1,
                    base_delay_ms: 10,
                    max_agent_delay_ms: 10,
                })
                .unwrap();
            control.set_auto_compaction_enabled(false).unwrap();
            let mut settlements = session.subscribe_run_settlement();
            let args = Cli::parse_from(["pi", "--mode", "rpc", "--model", "fixture"]);
            let mut stream = Stream::default();
            assert!(stream.start_rpc_agent().is_empty());
            let mut events = vec![json!({"type":"agent_start"})];

            let wire_events = Arc::new(Mutex::new(Vec::new()));
            let boundary_events = wire_events.clone();
            let mut preparations = 0;
            let result = with_before_settle_error_callback(
                move |error| {
                    boundary_events
                        .lock()
                        .unwrap()
                        .push(before_settle_error_event(error));
                },
                session.prompt_with_observer("initial", &mut |event| {
                    let wire = match event {
                        Notification::Committed(record) => boundary_draft_event(record)
                            .unwrap_or_else(|| json!({"type":"record","record":record})),
                        Notification::Retry(event) => serde_json::to_value(event).unwrap(),
                        Notification::ToolInventory {
                            phase: pi_rs::ToolInventoryPhase::RequestPreparation,
                            ..
                        } => {
                            preparations += 1;
                            if aborted && preparations == 2 {
                                control.abort();
                            }
                            json!({"type":REQUEST_PREPARATION_EVENT})
                        }
                        _ => return,
                    };
                    wire_events.lock().unwrap().push(wire);
                }),
            )
            .await;
            let wire_events = Arc::try_unwrap(wire_events).unwrap().into_inner().unwrap();
            assert_eq!(
                wire_events
                    .iter()
                    .filter(|event| event["type"] == BEFORE_SETTLE_ERROR_EVENT)
                    .count(),
                usize::from(continue_after_error.is_some())
            );
            for wire in wire_events {
                events.extend(stream.observe(&wire, &args));
                if wire["_boundary_draft"] == true {
                    events.push(json!({"type":"entry_appended"}));
                }
            }
            let settlement = settlements.try_recv().unwrap();
            assert_eq!(settlement.aborted, aborted);
            assert!(settlements.try_recv().is_err());
            let error = result.as_ref().err().map(ToString::to_string);
            events.extend(stream.settle_rpc(
                &args,
                settlement.aborted,
                result.is_ok(),
                error.as_deref(),
            ));
            events.push(json!({"type":"agent_settled","aborted":stream.aborted()}));

            let boundaries: Vec<_> = events
                .iter()
                .filter_map(|event| {
                    let kind = event["type"].as_str().unwrap();
                    (kind.starts_with("agent_")
                        || kind.starts_with("turn_")
                        || kind.starts_with("auto_retry_")
                        || kind == "entry_appended")
                        .then_some(kind)
                })
                .collect();
            let mut expected = vec!["agent_start", "turn_start"];
            if after_tool {
                expected.extend(["turn_end", "turn_start"]);
            }
            if recovered {
                assert_eq!(result.unwrap(), "recovered");
            } else if aborted {
                assert!(matches!(result, Err(Error::Cancelled)));
            } else {
                assert!(matches!(result, Err(Error::RetryableModel(_))));
            }
            expected.extend(["turn_end", "agent_end"]);
            if continue_after_error.is_some() {
                expected.push("entry_appended");
            }
            if retry {
                expected.push("auto_retry_start");
            }
            if recovered {
                expected.extend(["agent_start", "turn_start"]);
                if retry {
                    expected.push("auto_retry_end");
                }
                expected.extend(["turn_end", "agent_end"]);
                assert_eq!(events[events.len() - 2]["success"], true);
            }
            expected.push("agent_settled");
            assert_eq!(boundaries, expected, "{events:?}");
            assert_eq!(events.last().unwrap()["aborted"], aborted);

            let reason = if aborted { "aborted" } else { "error" };
            let failed_turn = events
                .iter()
                .position(|event| {
                    event["type"] == "turn_end" && event["message"]["stopReason"] == reason
                })
                .unwrap();
            let failure = &events[failed_turn]["message"];
            let expected_error = if retry {
                FAILURE.to_owned()
            } else if aborted {
                Error::Cancelled.to_string()
            } else {
                Error::RetryableModel(FAILURE.into()).to_string()
            };
            assert_eq!(failure["errorMessage"], expected_error);
            assert_eq!(events[failed_turn]["toolResults"], json!([]));
            assert_eq!(events[failed_turn + 1]["willRetry"], retry);
            assert_eq!(events[failed_turn + 1]["success"], false);
            assert_eq!(events[failed_turn + 1]["messages"], json!([failure]));
            assert_eq!(
                events[failed_turn - 2..failed_turn],
                [
                    json!({"type":"message_start","message":failure}),
                    json!({"type":"message_end","message":failure}),
                ]
            );

            let mut roles = vec!["user"];
            if after_tool {
                roles.extend(["assistant", "toolResult"]);
            }
            roles.push("assistant");
            if recovered {
                roles.push("assistant");
            }
            for kind in ["message_start", "message_end"] {
                let published: Vec<_> = events
                    .iter()
                    .filter(|event| event["type"] == kind)
                    .map(|event| event["message"]["role"].as_str().unwrap())
                    .collect();
                assert_eq!(published, roles, "{events:?}");
            }
            if after_tool {
                let first_turn = events
                    .iter()
                    .find(|event| event["type"] == "turn_end")
                    .unwrap();
                assert_eq!(first_turn["message"]["stopReason"], "toolUse");
                let result = &first_turn["toolResults"][0];
                assert_eq!(result["content"][0]["text"], TOOL_RESULT);
                assert_eq!(first_turn["toolResults"].as_array().unwrap().len(), 1);
                let mut tool_ends = events
                    .iter()
                    .filter(|event| event["type"] == "tool_execution_end");
                let end = tool_ends.next().unwrap();
                assert_eq!(end["toolCallId"], result["toolCallId"]);
                assert_eq!(end["isError"], false);
                assert!(tool_ends.next().is_none());
                assert!(events.iter().any(|event| {
                    event["type"] == "message_end" && event["message"] == first_turn["message"]
                }));
                assert!(events.iter().any(|event| {
                    event["type"] == "message_end" && &event["message"] == result
                }));
            }
        }
    }

    #[test]
    fn rpc_before_settle_error_preserves_admitted_input_without_request_preparation() {
        let args = Cli::parse_from(["pi", "--mode", "rpc"]);
        for aborted in [false, true] {
            let error = if aborted {
                pi_rs::Error::Cancelled
            } else {
                pi_rs::Error::Config("preflight migration failed".into())
            };
            let wire = before_settle_error_event(&error);
            let mut stream = Stream::default();
            stream.prepare_rpc_agent();
            let mut buffered = Vec::new();
            stream.user(user_content("admitted", &[]), &mut buffered);
            assert!(buffered.is_empty());
            assert!(stream.observe(&wire, &args).is_empty());

            let admitted = stream.start_rpc_agent();
            assert_eq!(admitted.len(), 3);
            assert_eq!(admitted[0]["type"], "turn_start");
            assert_eq!(admitted[1]["message"]["role"], "user");
            assert!(stream.observe(&wire, &args).is_empty());

            let settled = stream.settle_rpc(&args, aborted, false, Some(&error.to_string()));
            assert_eq!(
                settled,
                [json!({
                    "type":"agent_end",
                    "success":false,
                    "willRetry":false,
                    "messages":[admitted[1]["message"]],
                })]
            );
            assert_eq!(stream.aborted(), aborted);
        }
    }

    #[test]
    fn rpc_settlement_preserves_tools_when_the_next_request_has_not_started_preparing() {
        let args = Cli::parse_from(["pi", "--mode", "rpc", "--model", "fixture"]);
        for aborted in [false, true] {
            let mut stream = Stream::default();
            assert!(stream.start_rpc_agent().is_empty());
            let mut events = stream.observe(&json!({"type":REQUEST_PREPARATION_EVENT}), &args);
            let request_id = Uuid::new_v4();
            stream.record(
                Event::ModelRequested {
                    model: "fixture".into(),
                    messages: 1,
                    tools: 1,
                    max_output_tokens: 128,
                    request_id: Some(request_id),
                    context_head: None,
                    context_sha256: None,
                    context_transformed: None,
                    context_configuration_sha256: None,
                    tool_decision: None,
                },
                &args,
                &mut events,
            );
            let operation_id = Uuid::new_v4();
            stream.record(
                Event::Assistant {
                    content: String::new(),
                    invocations: vec![Invocation {
                        operation_id,
                        call: ToolCall {
                            id: "call-1".into(),
                            name: "fixture_tool".into(),
                            arguments: "{}".into(),
                        },
                    }],
                    usage: None,
                    request_id: Some(request_id),
                },
                &args,
                &mut events,
            );
            events.extend(stream.start_tool(operation_id));
            if !aborted {
                stream.record(
                    Event::ToolFinished {
                        operation_id,
                        outcome: Outcome::Failed("tool failed".into()),
                        states: Default::default(),
                    },
                    &args,
                    &mut events,
                );
            }

            let settled = stream.settle_rpc(&args, aborted, false, Some("run failed"));
            assert_eq!(settled.len(), 2, "{settled:?}");
            assert_eq!(settled[0]["type"], "turn_end");
            assert_eq!(settled[0]["message"]["stopReason"], "toolUse");
            assert_eq!(settled[1]["type"], "agent_end");
            assert_eq!(settled[1]["messages"][0], settled[0]["message"]);
            if aborted {
                assert_eq!(settled[0]["toolResults"], json!([]));
            } else {
                assert_eq!(settled[0]["toolResults"][0]["isError"], true);
                assert_eq!(settled[1]["messages"][1], settled[0]["toolResults"][0]);
            }
            assert_eq!(stream.aborted(), aborted);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rpc_retry_boundary_notifications_follow_the_actual_activities() {
        use pi_rs::{
            AgentActivityOutcome, AgentBeforeSettle, BoundaryDecision, BoundaryDraft,
            ContextContent, CustomMessage, Error, Extension, ExtensionResult, ExtensionState,
            LifecycleEvent, Message, Model, ModelEvent, ModelRequest, ModelStream, RetryEvent,
            RetrySettings, SessionBuilder, SessionControl,
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        };
        use std::time::Duration;

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Scenario {
            CancelWaitContinue,
            CancelWaitSettle,
            AbortRun,
            AbortAtBoundary,
            SteerThenPreparationFails,
            SteerThenResend,
            ResendFailsThenContinue,
        }

        #[derive(Default)]
        struct RetryModel {
            fail_preparation: bool,
            fail_resend: bool,
            preparation_failed: AtomicBool,
            requests: Mutex<Vec<Vec<Message>>>,
        }

        #[async_trait::async_trait]
        impl Model for RetryModel {
            async fn prepare_context<'a>(
                &'a self,
                request: &ModelRequest,
            ) -> pi_rs::Result<Option<Arc<dyn Model + 'a>>> {
                if self.fail_preparation
                    && request.messages.iter().any(
                        |message| matches!(message, Message::User { content } if content == "steer"),
                    )
                    && !self.preparation_failed.swap(true, Ordering::SeqCst)
                {
                    return Err(Error::Model("retry preparation rejected".into()));
                }
                Ok(None)
            }

            async fn stream(&self, request: ModelRequest) -> pi_rs::Result<ModelStream> {
                let mut requests = self.requests.lock().unwrap();
                requests.push(request.messages);
                if requests.len() == 1 {
                    return Err(Error::RetryableModel("temporary failure".into()));
                }
                if self.fail_resend && requests.len() == 2 {
                    return Err(Error::RetryableModel("resend failed".into()));
                }
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("recovered".into())),
                    Ok(ModelEvent::Complete {
                        calls: Vec::new(),
                        usage: Some(Usage {
                            input_tokens: 10,
                            output_tokens: 2,
                        }),
                    }),
                ])))
            }
        }

        struct Hook {
            scenario: Scenario,
            control: Mutex<Option<SessionControl>>,
            settled: Mutex<Vec<bool>>,
        }

        #[async_trait::async_trait]
        impl Extension for Hook {
            fn id(&self) -> &str {
                "retry-boundary"
            }

            fn handles_agent_before_settle(&self) -> bool {
                true
            }

            async fn agent_before_settle(
                &self,
                event: &AgentBeforeSettle,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<BoundaryDecision> {
                if !matches!(event.outcome, AgentActivityOutcome::Error) {
                    return Ok(BoundaryDecision::default());
                }
                if self.scenario == Scenario::AbortAtBoundary {
                    self.control.lock().unwrap().take().unwrap().abort();
                }
                Ok(BoundaryDecision {
                    entries: Some(vec![BoundaryDraft::CustomMessage {
                        message: CustomMessage {
                            custom_type: "boundary".into(),
                            content: ContextContent::Text("boundary context".into()),
                            display: false,
                            details: None,
                        },
                    }]),
                    should_continue: Some(self.scenario != Scenario::CancelWaitSettle),
                })
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            fn handles_session_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle(
                &self,
                event: &LifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<()> {
                if let LifecycleEvent::AgentSettled { aborted } = event {
                    self.settled.lock().unwrap().push(*aborted);
                }
                Ok(())
            }
        }

        for scenario in [
            Scenario::CancelWaitContinue,
            Scenario::CancelWaitSettle,
            Scenario::AbortRun,
            Scenario::AbortAtBoundary,
            Scenario::SteerThenPreparationFails,
            Scenario::SteerThenResend,
            Scenario::ResendFailsThenContinue,
        ] {
            let steer = matches!(
                scenario,
                Scenario::SteerThenPreparationFails | Scenario::SteerThenResend
            );
            let resumed = matches!(
                scenario,
                Scenario::CancelWaitContinue
                    | Scenario::SteerThenPreparationFails
                    | Scenario::ResendFailsThenContinue
            );
            let aborted = matches!(scenario, Scenario::AbortRun | Scenario::AbortAtBoundary);
            let resend_failed = scenario == Scenario::ResendFailsThenContinue;
            let model = Arc::new(RetryModel {
                fail_preparation: scenario == Scenario::SteerThenPreparationFails,
                fail_resend: resend_failed,
                ..Default::default()
            });
            let hook = Arc::new(Hook {
                scenario,
                control: Mutex::new(None),
                settled: Mutex::new(Vec::new()),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .extension(hook.clone())
                .unwrap()
                .in_memory()
                .unwrap();
            let control = session.controls();
            if scenario == Scenario::AbortAtBoundary {
                *hook.control.lock().unwrap() = Some(control.clone());
            }
            control
                .set_retry_settings(RetrySettings {
                    enabled: true,
                    max_retries: 1,
                    base_delay_ms: 100,
                    max_agent_delay_ms: 100,
                })
                .unwrap();
            control.set_auto_compaction_enabled(false).unwrap();
            let mut settlements = session.subscribe_run_settlement();
            let backoff = tokio::sync::Notify::new();
            let args = Cli::parse_from(["pi", "--mode", "rpc"]);
            let mut stream = Stream::default();
            assert!(stream.start_rpc_agent().is_empty());
            let mut events = vec![json!({"type":"agent_start"})];
            let mut boundary_drafts = 0;
            let mut retry_wait_cancelled = false;
            let mut observe = |event: Notification<'_>| {
                let value = match event {
                    Notification::Committed(record) => {
                        if matches!(
                            record.event,
                            Event::Run {
                                state: pi_rs::RunState::Cancelled,
                                ..
                            }
                        ) {
                            retry_wait_cancelled = pi_rs::record_event_metadata(record.id)
                                .is_some_and(|metadata| metadata["retryWaitCancelled"] == true);
                        }
                        if let Some(draft) = boundary_draft_event(record) {
                            if resend_failed {
                                assert_eq!(events.last().unwrap()["type"], "auto_retry_end");
                            }
                            boundary_drafts += 1;
                            draft
                        } else {
                            json!({"type":"record","record":record})
                        }
                    }
                    Notification::Retry(event) => {
                        if matches!(event, RetryEvent::Start { .. }) {
                            if steer {
                                backoff.notify_one();
                            } else if scenario == Scenario::AbortRun {
                                control.abort();
                            } else if !resend_failed {
                                control.abort_retry().unwrap();
                            }
                        }
                        serde_json::to_value(event).unwrap()
                    }
                    _ => return,
                };
                events.extend(stream.observe(&value, &args));
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    session.prompt_with_observer("initial", &mut observe),
                    async {
                        if steer {
                            backoff.notified().await;
                            control.steer("steer").await.unwrap();
                        }
                    }
                )
            })
            .await
            .unwrap();
            let settlement = settlements.try_recv().unwrap();
            assert_eq!(settlement.aborted, aborted, "{scenario:?}");
            assert_eq!(*hook.settled.lock().unwrap(), [aborted], "{scenario:?}");
            assert!(settlements.try_recv().is_err(), "{scenario:?}");
            assert_eq!(retry_wait_cancelled, scenario == Scenario::CancelWaitSettle);
            let sent_retry = scenario == Scenario::SteerThenResend;
            let succeeded = resumed || sent_retry;
            if succeeded {
                assert_eq!(result.unwrap(), "recovered", "{scenario:?}");
            } else {
                assert!(matches!(result, Err(Error::Cancelled)), "{scenario:?}");
            }
            assert_eq!(
                boundary_drafts,
                usize::from(scenario != Scenario::AbortRun && !sent_retry)
            );
            let requests = model.requests.lock().unwrap();
            assert_eq!(
                requests.len(),
                1 + usize::from(succeeded) + usize::from(resend_failed),
                "{scenario:?}"
            );
            if resumed {
                assert!(requests.last().unwrap().iter().any(
                    |message| matches!(message, Message::User { content } if content == "boundary context"),
                ));
            }
            if steer {
                assert!(requests[1].iter().any(
                    |message| matches!(message, Message::User { content } if content == "steer"),
                ));
            }

            events.extend(stream.settle(settlement.aborted, succeeded));
            events.push(json!({"type":"agent_settled","aborted":stream.aborted()}));
            let mut expected = vec![
                "agent_start",
                "turn_start",
                "message_start",
                "message_end",
                "message_start",
                "message_end",
                "turn_end",
                "agent_end",
                "auto_retry_start",
            ];
            if sent_retry {
                expected.extend([
                    "agent_start",
                    "turn_start",
                    "message_start",
                    "message_end",
                    "message_start",
                    "message_end",
                    "auto_retry_end",
                    "turn_end",
                    "agent_end",
                ]);
            } else {
                if resend_failed {
                    expected.extend([
                        "agent_start",
                        "turn_start",
                        "message_start",
                        "message_end",
                        "turn_end",
                        "agent_end",
                    ]);
                }
                expected.push("auto_retry_end");
                if steer {
                    expected.extend(["message_start", "message_end"]);
                }
                if resumed {
                    expected.extend([
                        "agent_start",
                        "turn_start",
                        "message_start",
                        "message_end",
                        "turn_end",
                        "agent_end",
                    ]);
                }
            }
            expected.push("agent_settled");
            let kinds: Vec<_> = events
                .iter()
                .map(|event| event["type"].as_str().unwrap())
                .collect();
            assert_eq!(kinds, expected, "{scenario:?}");
            assert_eq!(events[7]["willRetry"], true, "{scenario:?}");
            if resend_failed {
                let failed = &events[14];
                assert_eq!(failed["willRetry"], false);
                assert_eq!(failed["success"], false);
                assert_eq!(failed["messages"], json!([events[12]["message"]]));
                assert_eq!(failed["messages"][0]["stopReason"], "error");
                assert_eq!(events[15]["success"], false);
                assert_eq!(
                    events[15]["finalError"],
                    Error::RetryableModel("resend failed".into()).to_string()
                );
            }
            assert_eq!(events.last().unwrap()["aborted"], aborted, "{scenario:?}");
            if succeeded {
                let end = &events[events.len() - 2];
                assert_eq!(end["willRetry"], false, "{scenario:?}");
                assert_eq!(end["success"], true, "{scenario:?}");
                assert_eq!(
                    end["messages"].as_array().unwrap().len(),
                    if sent_retry { 2 } else { 1 }
                );
            }
        }
    }

    #[test]
    fn rpc_initial_image_waits_for_agent_start() {
        let input_id = Uuid::from_u128(1);
        let record = Record {
            version: 3,
            id: 2,
            parent: Some(1),
            run_id: None,
            timestamp: None,
            event: Event::UserWithImages {
                content: "image prompt".into(),
                images: vec![pi_rs::ImageContent {
                    data: "aW1hZ2U=".into(),
                    mime_type: "image/png".into(),
                }],
                input_id: Some(input_id),
            },
        };
        let args = Cli::parse_from(["pi"]);
        let mut stream = Stream::default();
        stream.prepare_rpc_agent();
        let event = json!({"type":"record","record":record});
        assert!(stream.observe(&event, &args).is_empty());
        let mut next = event.clone();
        next["record"]["id"] = json!(3);
        next["record"]["event"]["input_id"] = json!(Uuid::from_u128(2));
        next["record"]["parent"] = json!(2);
        next["record"]["event"]["content"] = json!("second prompt");
        next["record"]["event"]["images"][0]["data"] = json!("YW5vdGhlcg==");
        assert!(stream.observe(&next, &args).is_empty());
        assert!(stream.messages.is_empty());
        let events = stream.start_rpc_agent();
        let kinds: Vec<_> = events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "turn_start",
                "message_start",
                "message_end",
                "message_start",
                "message_end"
            ]
        );
        assert_eq!(stream.messages.len(), 2);
        for (i, data) in ["aW1hZ2U=", "YW5vdGhlcg=="].iter().enumerate() {
            assert_eq!(events[1 + 2 * i]["message"], stream.messages[i]);
            assert_eq!(events[2 + 2 * i]["message"], stream.messages[i]);
            assert_eq!(stream.messages[i]["content"][1]["data"], *data);
        }
        assert_eq!(stream.observe(&event, &args).len(), 2);
        stream.reset();
        assert!(stream.start_rpc_agent().is_empty());
    }

    #[test]
    fn redacted_end_keeps_placeholder_after_reasoning_budget_is_exhausted() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        let large = "x".repeat(1024 * 1024);
        stream.observe(&json!({"type":"reasoning_item_start", "index":0}), &args);
        stream.observe(
            &json!({"type":"reasoning_item_delta", "index":0, "delta":large}),
            &args,
        );
        stream.observe(
            &json!({"type":"reasoning_item_end", "index":0, "content":large}),
            &args,
        );
        stream.observe(
            &json!({"type":"reasoning_item_start", "index":1, "redacted":true}),
            &args,
        );
        // Core's bounded fallback is empty after its delta budget is exhausted.
        let events = stream.observe(
            &json!({"type":"reasoning_item_end", "index":1, "content":""}),
            &args,
        );
        let end = events
            .iter()
            .find_map(|event| event.get("assistantMessageEvent"))
            .unwrap();
        assert_eq!(end["type"], "thinking_end");
        assert_eq!(end["content"], "[Reasoning redacted]");
        assert_eq!(
            end["partial"]["content"][1],
            json!({"type":"thinking","thinking":"[Reasoning redacted]","redacted":true})
        );
        assert_eq!(stream.assistant["content"][1], end["partial"]["content"][1]);
    }

    #[test]
    fn cancelled_redacted_block_closes_with_placeholder() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        stream.observe(
            &json!({"type":"reasoning_item_start", "index":4, "redacted":true}),
            &args,
        );
        let events = stream.settle(true, false);
        let end = events
            .iter()
            .filter_map(|event| event.get("assistantMessageEvent"))
            .find(|event| event["type"] == "thinking_end")
            .unwrap();
        assert_eq!(end["content"], "[Reasoning redacted]");
        let message = events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap();
        assert_eq!(message["message"]["stopReason"], "aborted");
        assert_eq!(
            message["message"]["content"][0],
            json!({"type":"thinking","thinking":"[Reasoning redacted]","redacted":true})
        );
    }

    #[test]
    fn summary_model_finished_record_is_not_forwarded() {
        let mut stream = Stream::default();
        let args = Cli::parse_from(["pi"]);
        let record = json!({"type":"record","record":Record {
            timestamp: None, run_id: None, version: 1, id: 1, parent: None,
            event: Event::ModelFinished { request_id: Uuid::new_v4(), metadata: ModelMetadata::default(), usage: UsageReport::Unconfirmed, failure: None, partial: "private summary".into(), reply: None },
        }});
        assert!(!stream.suppress_summary_record(&record));
        stream.observe(&json!({"type":"summary_request_start"}), &args);
        assert!(stream.suppress_summary_record(&record));
        assert!(!stream.suppress_summary_record(
            &json!({"type":"record","record":{"event":{"type":"model_requested"}}})
        ));
        assert!(stream.observe(&record, &args).is_empty());
        assert!(!stream.suppress_summary_record(&record));
    }

    #[test]
    fn indexed_text_and_reasoning_preserve_interleaved_items() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        let mut updates = Vec::new();
        for event in [
            json!({"type":"text_item_start","index":0}),
            json!({"type":"text_item_delta","index":0,"delta":"a"}),
            json!({"type":"reasoning_item_start","index":1}),
            json!({"type":"reasoning_item_delta","index":1,"delta":"think"}),
            json!({"type":"text_item_start","index":2}),
            json!({"type":"text_item_delta","index":2,"delta":"b"}),
            json!({"type":"text_item_delta","index":0,"delta":"c"}),
            json!({"type":"text_item_end","index":2,"content":"B"}),
            json!({"type":"reasoning_item_end","index":1,"content":"thought"}),
            json!({"type":"text_item_end","index":0,"content":"AC"}),
            json!({"type":"text_item_end","index":0,"content":"ignored"}),
        ] {
            updates.extend(stream.observe(&event, &args));
        }
        assert_eq!(
            stream.assistant["content"],
            json!([
                {"type":"text","text":"AC"}, {"type":"thinking","thinking":"thought"}, {"type":"text","text":"B"}
            ])
        );
        let events: Vec<_> = updates
            .iter()
            .filter_map(|v| v.get("assistantMessageEvent"))
            .map(|v| {
                (
                    v["type"].as_str().unwrap(),
                    v["contentIndex"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            events,
            vec![
                ("text_start", 0),
                ("text_delta", 0),
                ("thinking_start", 1),
                ("thinking_delta", 1),
                ("text_start", 2),
                ("text_delta", 2),
                ("text_delta", 0),
                ("text_end", 2),
                ("thinking_end", 1),
                ("text_end", 0)
            ]
        );
    }

    #[test]
    fn indexed_reasoning_start_precedes_interleaved_tool_and_delta() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        let mut events = Vec::new();
        for event in [
            json!({"type":"reasoning_item_start","index":4}),
            json!({"type":"reasoning_item_start","index":4}),
            json!({"type":"tool_call_delta","toolCallDelta":{"index":8,"id":"call","name":"read"}}),
            json!({"type":"reasoning_delta","reasoningIndex":4,"delta":"thought"}),
            json!({"type":"reasoning_item_end","index":4,"content":"final thought"}),
        ] {
            events.extend(stream.observe(&event, &args));
        }
        assert_eq!(
            stream.assistant["content"][0],
            json!({"type":"thinking","thinking":"final thought"})
        );
        assert_eq!(stream.assistant["content"][1]["type"], "toolCall");
        let updates: Vec<_> = events
            .iter()
            .filter_map(|e| e.get("assistantMessageEvent"))
            .collect();
        let types: Vec<_> = updates
            .iter()
            .map(|e| {
                (
                    e["type"].as_str().unwrap(),
                    e["contentIndex"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            types,
            [
                ("thinking_start", 0),
                ("toolcall_start", 1),
                ("thinking_delta", 0),
                ("thinking_end", 0)
            ]
        );
    }

    #[test]
    fn unindexed_reasoning_delta_keeps_legacy_behavior() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        stream.observe(&json!({"type":"reasoning_delta","delta":"legacy"}), &args);
        stream.finish_message(None, &mut Vec::new());
        assert_eq!(
            stream.assistant["content"],
            json!([{"type":"thinking","thinking":"legacy"}])
        );
    }

    #[test]
    fn indexed_reasoning_observe_interleaves_and_uses_final_content() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        let mut events = Vec::new();
        for event in [
            json!({"type":"reasoning_item_delta","index":4,"delta":"a"}),
            json!({"type":"reasoning_item_delta","index":9,"delta":"b"}),
            json!({"type":"reasoning_item_delta","index":4,"delta":"c"}),
            json!({"type":"reasoning_item_end","index":9,"content":"final b"}),
            json!({"type":"reasoning_item_end","index":4,"content":"final a"}),
            json!({"type":"reasoning_item_end","index":4,"content":"duplicate"}),
        ] {
            events.extend(stream.observe(&event, &args));
        }
        assert_eq!(
            stream.assistant["content"],
            json!([
                {"type":"thinking","thinking":"final a"},
                {"type":"thinking","thinking":"final b"}
            ])
        );
        let updates: Vec<_> = events
            .iter()
            .filter_map(|e| e.get("assistantMessageEvent"))
            .collect();
        let types: Vec<_> = updates
            .iter()
            .map(|e| {
                (
                    e["type"].as_str().unwrap(),
                    e["contentIndex"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            types,
            [
                ("thinking_start", 0),
                ("thinking_delta", 0),
                ("thinking_start", 1),
                ("thinking_delta", 1),
                ("thinking_delta", 0),
                ("thinking_end", 1),
                ("thinking_end", 0)
            ]
        );
        assert_eq!(updates[5]["content"], "final b");
    }

    #[test]
    fn indexed_reasoning_without_delta_and_unfinished_items_close_once() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let args = Cli::parse_from(["pi"]);
        let mut events = stream.observe(
            &json!({"type":"reasoning_item_end","index":2,"content":"only final"}),
            &args,
        );
        events.extend(stream.observe(
            &json!({"type":"reasoning_item_delta","index":5,"delta":"partial"}),
            &args,
        ));
        stream.finish_message(None, &mut events);
        assert_eq!(stream.assistant["content"][0]["thinking"], "only final");
        assert_eq!(stream.assistant["content"][1]["thinking"], "partial");
        let ends: Vec<_> = events
            .iter()
            .filter_map(|e| e.get("assistantMessageEvent"))
            .filter(|e| e["type"] == "thinking_end")
            .collect();
        assert_eq!(ends.len(), 2);
        assert_eq!(ends[1]["content"], "partial");
    }

    #[test]
    fn structured_read_metadata_is_correlated_and_not_added_to_messages() {
        let operation_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let mut stream = Stream::default();
        let args = Cli::parse_from(["pi"]);
        stream.calls.insert(
            operation_id,
            (
                Invocation {
                    operation_id,
                    call: ToolCall {
                        id: "read-call".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                },
                None,
            ),
        );
        let metadata = json!("page\n\n[1 more line]");
        stream.result_metadata.insert(
            other_id,
            ToolResultMetadata {
                structured_content: Some(json!("other")),
                duration_ms: Some(500),
            },
        );
        assert!(stream.observe(&json!({"type":"internal_tool_result_metadata", "operationId":operation_id, "structuredContent":metadata, "durationMs":0}), &args).is_empty());
        let mut events = Vec::new();
        stream.record(
            Event::ToolFinished {
                operation_id,
                outcome: Outcome::Succeeded(metadata.as_str().unwrap().into()),
                states: Default::default(),
            },
            &args,
            &mut events,
        );
        let end = events
            .iter()
            .find(|event| event["type"] == "tool_execution_end")
            .unwrap();
        assert_eq!(end["result"]["structuredContent"], metadata);
        assert_eq!(end["durationMs"], 0);
        assert!(end["result"].get("durationMs").is_none());
        let message = events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap();
        assert!(message["message"].get("structuredContent").is_none());
        assert_eq!(
            stream.result_metadata[&other_id].structured_content,
            Some(json!("other"))
        );
        assert_eq!(stream.result_metadata[&other_id].duration_ms, Some(500));
        assert_eq!(message["message"]["durationMs"], 0);
        assert_eq!(stream.tool_results[0]["durationMs"], 0);
        assert!(!stream.result_metadata.contains_key(&operation_id));
    }

    #[test]
    fn image_read_sidecar_appears_only_in_execution_event() {
        let operation_id = Uuid::new_v4();
        let mut stream = Stream::default();
        let args = Cli::parse_from(["pi"]);
        stream.calls.insert(
            operation_id,
            (
                Invocation {
                    operation_id,
                    call: ToolCall {
                        id: "image-read".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                },
                None,
            ),
        );
        let blocks = json!([{ "type":"text", "text":"image note" }, { "type":"image", "mimeType":"image/png", "data":"aW1hZ2U=" }]);
        let structured =
            json!({"type":"image", "mimeType":"image/png", "data":"aW1hZ2U=", "note":"image note"});
        stream.observe(&json!({"type":"internal_tool_result_metadata", "operationId":operation_id, "structuredContent":structured}), &args);
        let mut events = Vec::new();
        stream.record(
            Event::ToolFinished {
                operation_id,
                outcome: Outcome::Structured {
                    data: json!({"content":blocks}),
                    attachments: vec![],
                },
                states: Default::default(),
            },
            &args,
            &mut events,
        );
        let end = events
            .iter()
            .find(|event| event["type"] == "tool_execution_end")
            .unwrap();
        assert_eq!(end["result"]["content"], blocks);
        assert_eq!(end["result"]["structuredContent"], structured);
        assert!(end.get("durationMs").is_none());
        let message = events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap();
        assert_eq!(message["message"]["content"], blocks);
        assert!(message["message"].get("durationMs").is_none());
        assert!(message["message"].get("structuredContent").is_none());
    }

    #[test]
    fn multimodal_tool_events_preserve_order_and_native_metadata() {
        let blocks = json!([
            {"type":"text","text":"before"},
            {"type":"image","mimeType":"image/png","data":"aW1hZ2U="},
            {"type":"text","text":"after"},
            {"type":"image","mimeType":"image/jpeg","data":"cGhvdG8="}
        ]);
        let outcome = Outcome::StructuredWithDetails {
            data: json!({"content":blocks,"structuredContent":{"answer":42},"wall_time_seconds":1.25}),
            attachments: vec![pi_rs::AttachmentRef {
                id: "asset".into(),
                media_type: "image/png".into(),
            }],
            details: json!({"code":42}),
        };
        let operation_id = Uuid::new_v4();
        let invocation = Invocation {
            operation_id,
            call: ToolCall {
                id: "call".into(),
                name: "read".into(),
                arguments: "{}".into(),
            },
        };
        let mut stream = Stream::default();
        stream.calls.insert(operation_id, (invocation, None));
        let mut events = Vec::new();
        stream.record(
            Event::ToolFinished {
                operation_id,
                outcome: outcome.clone(),
                states: Default::default(),
            },
            &Cli::parse_from(["pi"]),
            &mut events,
        );
        let end = events
            .iter()
            .find(|event| event["type"] == "tool_execution_end")
            .unwrap();
        let message = events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap();
        assert_eq!(end["result"]["content"], blocks);
        assert_eq!(message["message"]["content"], blocks);
        assert_eq!(end["result"]["details"], json!({"code":42}));
        assert_eq!(end["result"]["structuredContent"], json!({"answer":42}));
        assert_eq!(end["result"]["nativeData"]["wall_time_seconds"], 1.25);
        assert_eq!(end["result"]["nativeAttachments"][0]["id"], "asset");
        assert_eq!(
            tool_event_result_value(&outcome.tool_content(), None, Some(true))["content"],
            blocks
        );
        assert_eq!(
            tool_event_result_value(&outcome.tool_content(), None, None)["content"],
            blocks
        );
        // Provider-facing native content remains the original envelope.
        assert!(tool_result_value(&outcome.tool_content(), Some(&outcome), Some(true))["content"][0]["text"].as_str().unwrap().contains("[image attached]"));
    }

    #[test]
    fn multimodal_projection_keeps_plain_and_unknown_structured_data() {
        let plain = r#"{ "data": { "content": [{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}] } }"#;
        assert_eq!(
            tool_event_result_value(plain, None, Some(false)),
            json!({"content":[{"type":"text","text":plain}]})
        );
        let outcome = Outcome::Structured {
            data: json!({"content":[{"type":"custom","value":1}]}),
            attachments: vec![],
        };
        let result = tool_event_result_value(&outcome.tool_content(), Some(&outcome), Some(true));
        assert_eq!(
            result["content"],
            tool_result_value(&outcome.tool_content(), Some(&outcome), Some(true))["content"]
        );
        assert_eq!(result["nativeRejectedBlocks"][0]["block"]["type"], "custom");
    }

    #[test]
    fn multimodal_projection_keeps_valid_blocks_around_rejected_images() {
        let oversized = "A".repeat(8 * 1024 * 1024 + 1);
        let rejected_mime = json!({"type":"image","mimeType":"image/tiff","data":"dGlmZg=="});
        let rejected_size = json!({"type":"image","mimeType":"image/png","data":oversized});
        let supported = json!({"type":"image","mimeType":"image/png","data":"aW1hZ2U="});
        let outcome = Outcome::StructuredWithDetails {
            data: json!({"content":[{"type":"text","text":"before"}, rejected_mime, supported, rejected_size, {"type":"text","text":"after"}], "nativeInfo":"kept"}),
            attachments: vec![],
            details: json!({"code":42}),
        };
        let result = tool_event_result_value(&outcome.tool_content(), Some(&outcome), Some(true));
        assert_eq!(
            result["content"],
            json!([{"type":"text","text":"before"}, rejected_mime, supported, {"type":"text","text":"after"}])
        );
        assert_eq!(result["nativeRejectedBlocks"][0]["index"], 3);
        assert_eq!(result["nativeRejectedBlocks"][0]["block"], rejected_size);
        assert_eq!(result["nativeData"]["nativeInfo"], "kept");
        assert_eq!(result["details"]["code"], 42);
        let operation_id = Uuid::new_v4();
        let mut stream = Stream::default();
        stream.calls.insert(
            operation_id,
            (
                Invocation {
                    operation_id,
                    call: ToolCall {
                        id: "call".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                },
                None,
            ),
        );
        let mut events = Vec::new();
        stream.record(
            Event::ToolFinished {
                operation_id,
                outcome,
                states: Default::default(),
            },
            &Cli::parse_from(["pi"]),
            &mut events,
        );
        assert_eq!(
            events
                .iter()
                .find(|event| event["type"] == "tool_execution_end")
                .unwrap()["result"],
            result
        );
        let message = &events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap()["message"];
        assert_eq!(message["content"], result["content"]);
        assert_eq!(
            message["nativeRejectedBlocks"],
            result["nativeRejectedBlocks"]
        );
    }

    #[test]
    fn multimodal_legacy_envelope_preserves_structured_content_and_extra_fields() {
        let envelope = json!({
            "data": {
                "content": [
                    {"type":"text","text":"before"},
                    {"type":"image","mimeType":"image/tiff","data":"dGlmZg=="},
                    {"type":"image","mimeType":"image/png","data":"aW1hZ2U="},
                    {"type":"text","text":"after"}
                ],
                "structuredContent": {"answer":42},
                "otherData": true
            },
            "attachments": [],
            "extra": {"origin":"legacy"}
        });
        let result = tool_event_result_value(&envelope.to_string(), None, None);
        assert_eq!(result["structuredContent"], json!({"answer":42}));
        assert_eq!(
            result["nativeData"]["structuredContent"],
            json!({"answer":42})
        );
        assert_eq!(result["nativeData"]["otherData"], true);
        assert_eq!(
            result["nativeEnvelope"],
            json!({"extra":{"origin":"legacy"}})
        );
        assert_eq!(
            result["content"],
            json!([
                {"type":"text","text":"before"},
                {"type":"image","mimeType":"image/tiff","data":"dGlmZg=="},
                {"type":"image","mimeType":"image/png","data":"aW1hZ2U="},
                {"type":"text","text":"after"}
            ])
        );
        assert!(result.get("nativeRejectedBlocks").is_none());
    }

    #[test]
    fn structured_content_survives_missing_or_unprojectable_content() {
        for content in [None, Some(json!([{"type":"custom","value":1}]))] {
            let mut data = json!({"structuredContent":{"answer":42}});
            if let Some(content) = content {
                data["content"] = content;
            }
            let outcome = Outcome::Structured {
                data,
                attachments: vec![],
            };
            let result =
                tool_event_result_value(&outcome.tool_content(), Some(&outcome), Some(true));
            assert_eq!(result["structuredContent"], json!({"answer":42}));
        }
        let image = json!({"type":"image","mimeType":"image/tiff","data":"dGlmZg=="});
        let outcome = Outcome::Structured {
            data: json!({"content":[image],"structuredContent":{"answer":42}}),
            attachments: vec![],
        };
        let result = tool_event_result_value(&outcome.tool_content(), Some(&outcome), Some(true));
        assert_eq!(result["content"], json!([image]));
        assert_eq!(result["structuredContent"], json!({"answer":42}));
    }

    #[test]
    fn generated_tool_failures_have_pi_error_details() {
        for outcome in [
            Outcome::Failed("execution failed".into()),
            Outcome::Skipped("validation failed".into()),
        ] {
            let mut stream = Stream::default();
            let args = Cli::parse_from(["pi"]);
            let operation_id = Uuid::new_v4();
            stream.calls.insert(
                operation_id,
                (
                    Invocation {
                        operation_id,
                        call: ToolCall {
                            id: "call".into(),
                            name: "read".into(),
                            arguments: "{}".into(),
                        },
                    },
                    None,
                ),
            );

            let mut events = Vec::new();
            stream.record(
                Event::ToolFinished {
                    operation_id,
                    outcome,
                    states: Default::default(),
                },
                &args,
                &mut events,
            );
            let end = events
                .iter()
                .find(|event| event["type"] == "tool_execution_end")
                .unwrap();
            let message = events
                .iter()
                .find(|event| event["type"] == "message_end")
                .unwrap();
            assert_eq!(end["isError"], true);
            assert_eq!(end["result"]["details"], json!({}));
            assert_eq!(message["message"]["isError"], true);
            assert_eq!(message["message"]["details"], json!({}));
        }

        let returned_error = Outcome::TextResult {
            output: "explicit result".into(),
            details: None,
            is_error: true,
        };
        let result = tool_event_result_value(
            &returned_error.tool_content(),
            Some(&returned_error),
            Some(false),
        );
        assert!(result.get("details").is_none());
    }

    #[test]
    fn patched_result_projects_verbatim_content_details_and_error() {
        let result = Outcome::TextResult {
            output: "exact".into(),
            details: Some(json!({"code": 42})),
            is_error: true,
        };
        assert!(tool_failed(&result));
        assert_eq!(
            tool_result_value(
                &result.tool_content(),
                Some(&result),
                Some(result.is_structured())
            ),
            json!({"content":[{"type":"text","text":"exact"}], "details":{"code":42}})
        );
        let success = Outcome::TextResult {
            output: "recovered".into(),
            details: None,
            is_error: false,
        };
        assert!(!tool_failed(&success));
    }

    #[test]
    fn structured_text_result_projects_event_fields_without_changing_model_text() {
        let outcome = Outcome::TextResultWithStructuredContent {
            output: "bad\n\nCommand exited with code 7".into(),
            details: Some(json!({"source":"shell"})),
            structured_content: json!({"output":"bad","exit_code":7,"truncated":false,"wall_time_seconds":0.1}),
            is_error: true,
        };
        let result = tool_event_result_value(&outcome.tool_content(), Some(&outcome), Some(false));
        assert_eq!(result["content"][0]["text"], outcome.tool_content());
        assert_eq!(result["structuredContent"]["exit_code"], 7);
        assert_eq!(result["details"]["source"], "shell");
        assert!(tool_failed(&outcome));
        let operation_id = Uuid::new_v4();
        let mut stream = Stream::default();
        stream.calls.insert(
            operation_id,
            (
                Invocation {
                    operation_id,
                    call: ToolCall {
                        id: "call".into(),
                        name: "bash".into(),
                        arguments: "{}".into(),
                    },
                },
                None,
            ),
        );
        let mut events = Vec::new();
        stream.record(
            Event::ToolFinished {
                operation_id,
                outcome,
                states: Default::default(),
            },
            &Cli::parse_from(["pi"]),
            &mut events,
        );
        let end = events
            .iter()
            .find(|event| event["type"] == "tool_execution_end")
            .unwrap();
        assert_eq!(end["result"]["structuredContent"]["exit_code"], 7);
        assert_eq!(end["isError"], true);
        let message = &events
            .iter()
            .find(|event| event["type"] == "message_end")
            .unwrap()["message"];
        assert!(message.get("structuredContent").is_none());
        assert_eq!(
            message["content"][0]["text"],
            "bad\n\nCommand exited with code 7"
        );
    }

    #[test]
    fn plain_json_result_is_verbatim_in_rpc() {
        let text = r#"{ "data": { "content": [{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}] } }"#;
        let outcome = Outcome::TextResult {
            output: text.into(),
            details: None,
            is_error: true,
        };
        assert_eq!(
            tool_result_value(text, Some(&outcome), Some(outcome.is_structured())),
            json!({"content":[{"type":"text","text":text}]})
        );
    }

    #[test]
    fn codemode_progress_is_only_attached_to_the_lifecycle_event() {
        let args = Cli::parse_from(["pi"]);
        let operation_id = Uuid::new_v4();
        for from_worker in [false, true] {
            let mut stream = Stream::default();
            stream.calls.insert(
                operation_id,
                (
                    Invocation {
                        operation_id,
                        call: pi_rs::ToolCall {
                            id: "script".into(),
                            name: "codemode".into(),
                            arguments: "{}".into(),
                        },
                    },
                    None,
                ),
            );
            stream.start_tool(operation_id).unwrap();
            let mut terminal = Value::Null;
            for status in ["running", "cancelled"] {
                terminal = json!({"calls":[{"id":"script/1","name":"echo","args":"{}","status":status}],"omittedCalls":0});
                let progress = pi_rs::LifecycleEvent::ToolExecutionUpdate {
                    tool_call_id: "script".into(),
                    tool_name: "codemode".into(),
                    args: json!({}),
                    partial_result: json!({"content":[],"details":terminal}),
                    parent_tool_call_id: None,
                };
                if from_worker {
                    stream.observe(&serde_json::to_value(&progress).unwrap(), &args);
                } else {
                    assert_eq!(
                        stream
                            .notify(&Notification::ToolProgress(&progress), &args)
                            .len(),
                        1
                    );
                }
            }
            let mut events = Vec::new();
            let original = json!({"calls":"existing result metadata","custom":"kept"});
            let outcome = Outcome::TextResult {
                output: "fixture".into(),
                details: Some(original.clone()),
                is_error: true,
            };
            stream.record(
                Event::ToolReconciled {
                    operation_id,
                    outcome: outcome.clone(),
                },
                &args,
                &mut events,
            );
            let end = events
                .iter()
                .find(|event| event["type"] == "tool_execution_end")
                .unwrap();
            assert_eq!(end["codemodeProgress"], terminal);
            assert_eq!(end["result"]["details"], original);
            assert_eq!(end["result"]["content"][0]["text"], outcome.tool_content());
            assert_eq!(stream.tool_results[0]["details"], original);
            assert!(stream.tool_results[0].get("codemodeProgress").is_none());
            for event in events
                .iter()
                .filter(|event| event["type"] != "tool_execution_end")
            {
                assert!(!event.to_string().contains("omittedCalls"));
            }
            assert!(stream.codemode_progress.is_empty());
        }
    }

    #[test]
    fn tool_progress_is_forwarded_as_pi_event_in_json_mode() {
        let event = pi_rs::LifecycleEvent::ToolExecutionUpdate {
            tool_call_id: "child".into(),
            tool_name: "bash".into(),
            args: json!({"command":"echo hi"}),
            partial_result: json!({"content":[{"type":"text","text":"hi"}]}),
            parent_tool_call_id: Some("parent".into()),
        };
        let mut stream = Stream::default();
        let args = Cli::parse_from(["pi-rs"]);
        let events = stream.notify(&Notification::ToolProgress(&event), &args);
        assert_eq!(
            events,
            vec![
                json!({"type":"tool_execution_update", "toolCallId":"child", "toolName":"bash", "args":{"command":"echo hi"}, "partialResult":{"content":[{"type":"text","text":"hi"}]}, "parentToolCallId":"parent"})
            ]
        );
    }

    #[test]
    fn json_trace_emits_progress_once_and_worker_trace_still_forwards() {
        let event = pi_rs::LifecycleEvent::ToolExecutionUpdate {
            tool_call_id: "call".into(),
            tool_name: "bash".into(),
            args: json!({}),
            partial_result: json!({"content":[]}),
            parent_tool_call_id: None,
        };
        let args = Cli::parse_from(["pi"]);
        for trace in [false, true] {
            let mut stream = Stream::default();
            let mut output = stream.notify(&Notification::ToolProgress(&event), &args);
            output.extend(super::super::trace_tool_progress(&event, trace, true));
            assert_eq!(output.len(), 1);
            assert_eq!(output[0]["type"], "tool_execution_update");
        }
        let worker_event = super::super::trace_tool_progress(&event, true, false).unwrap();
        assert_eq!(worker_event["type"], "tool_execution_update");
        assert!(super::super::trace_tool_progress(&event, false, false).is_none());
    }

    #[test]
    fn completed_tool_call_reports_repaired_and_invalid_arguments() {
        let call = |arguments: &str| ToolCall {
            id: "id".into(),
            name: "read".into(),
            arguments: arguments.into(),
        };
        let repaired = tool_call_value(&call(r#"{"path":"\unknown"}"#));
        assert_eq!(repaired["arguments"]["path"], r"\unknown");
        assert!(repaired.get("argumentsError").is_none());
        let raw = r#"{"path":"partial"#;
        let invalid = tool_call_value(&call(raw));
        assert_eq!(invalid["arguments"], json!({}));
        assert!(invalid["argumentsError"].as_str().unwrap().ends_with(raw));
        let empty = tool_call_value(&call(""));
        assert_eq!(empty["arguments"], json!({}));
        assert!(empty.get("argumentsError").is_none());
    }

    #[test]
    fn tool_deltas_expose_partial_arguments_for_each_call() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let mut events = Vec::new();
        let delta = |index, id: &str, name: &str, arguments: &str| ToolCallDelta {
            index,
            id: id.into(),
            name: name.into(),
            arguments: arguments.into(),
        };
        stream.tool_delta(delta(0, "call-a", "read", "{\"path\":\"fo"), &mut events);
        let start = events
            .iter()
            .find(|event| event["assistantMessageEvent"]["type"] == "toolcall_start")
            .unwrap();
        assert_eq!(start["assistantMessageEvent"]["id"], "call-a");
        assert_eq!(start["assistantMessageEvent"]["toolName"], "read");
        assert_eq!(
            stream.assistant["content"][0]["arguments"],
            json!({"path":"fo"})
        );
        assert_eq!(
            events.last().unwrap()["assistantMessageEvent"]["partial"]["content"][0]["arguments"],
            json!({"path":"fo"})
        );
        stream.tool_delta(
            delta(1, "call-b", "write", "{\"content\":\"xy"),
            &mut events,
        );
        let starts: Vec<_> = events
            .iter()
            .filter(|event| event["assistantMessageEvent"]["type"] == "toolcall_start")
            .collect();
        assert_eq!(starts[1]["assistantMessageEvent"]["id"], "call-b");
        assert_eq!(starts[1]["assistantMessageEvent"]["toolName"], "write");
        stream.tool_delta(delta(0, "", "", "o.txt\"}"), &mut events);
        assert_eq!(
            stream.assistant["content"][0]["arguments"],
            json!({"path":"foo.txt"})
        );
        assert_eq!(
            stream.assistant["content"][1]["arguments"],
            json!({"content":"xy"})
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["assistantMessageEvent"]["type"] == "toolcall_start")
                .count(),
            2
        );
    }

    #[test]
    fn toolcall_start_reports_identity_available_at_that_event() {
        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::compact_json()
        };
        let mut events = Vec::new();
        stream.tool_delta(
            ToolCallDelta {
                index: 0,
                id: "call-".into(),
                name: "re".into(),
                arguments: String::new(),
            },
            &mut events,
        );
        stream.tool_delta(
            ToolCallDelta {
                index: 0,
                id: "a".into(),
                name: "ad".into(),
                arguments: "{}".into(),
            },
            &mut events,
        );
        let start = events
            .iter()
            .find(|event| event["assistantMessageEvent"]["type"] == "toolcall_start")
            .unwrap();
        assert!(start.get("message").is_none());
        assert!(start["assistantMessageEvent"].get("partial").is_none());
        assert_eq!(start["assistantMessageEvent"]["id"], "call-");
        assert_eq!(start["assistantMessageEvent"]["toolName"], "re");
        assert_eq!(stream.assistant["content"][0]["id"], "call-a");
        assert_eq!(stream.assistant["content"][0]["name"], "read");

        let mut stream = Stream {
            assistant: json!({"role":"assistant","content":[]}),
            ..Stream::default()
        };
        let mut events = Vec::new();
        stream.record(
            Event::Assistant {
                content: String::new(),
                invocations: vec![Invocation {
                    operation_id: Uuid::new_v4(),
                    call: ToolCall {
                        id: "call-final".into(),
                        name: "write".into(),
                        arguments: "{}".into(),
                    },
                }],
                usage: None,
                request_id: None,
            },
            &Cli::parse_from(["pi"]),
            &mut events,
        );
        let start = events
            .iter()
            .find(|event| event["assistantMessageEvent"]["type"] == "toolcall_start")
            .unwrap();
        assert_eq!(start["assistantMessageEvent"]["id"], "call-final");
        assert_eq!(start["assistantMessageEvent"]["toolName"], "write");
    }
}
