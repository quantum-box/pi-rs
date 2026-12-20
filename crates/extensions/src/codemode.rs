//! A bounded QuickJS runner that reaches external effects only through ToolHost.
#[cfg(test)]
use pi_rs_core::ModelRequest;
use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use pi_rs_core::{
    CodeModeCall, CodeModeNext, CodeModeRound, CodeModeStart, Extension, ExtensionResult,
    ExtensionState, Outcome, RequestPurpose, Tool, ToolConstraint, ToolContext,
    ToolGrammarVariants, ToolHost, ToolLoadout, ToolReply, ToolSpec, json_syntax_diagnostic,
};
use rquickjs::{
    Array, AsyncContext, AsyncRuntime, Ctx, Exception, Function, Object, Promise,
    function::{Async, Func},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::tool_search::{SearchDocument, rank_with_name_normalization};

mod discovery;

const ID: &str = "codemode";
// Bump when the native Rust VM protocol or global host calling convention changes.
const REPLAY_VM_PROTOCOL: &[u8] = b"pi-rs native Code Mode replay v1";
// The admitted bootstrap is part of the on-disk VM fingerprint. Live tool
// discovery can change independently of journalled executions.
const BOOTSTRAP: &str = include_str!("codemode-replay-bootstrap.js");
const LIVE_BOOTSTRAP: &str = include_str!("codemode-bootstrap.js");
const REPLAY_CLOCK: &str = include_str!("codemode-replay-clock.js");
const REPLAY_CALLS: &str = include_str!("codemode-replay-calls.js");
const REPLAY_NAMESPACE_CALLS: &str = include_str!("codemode-replay-namespace-calls.js");
const REPLAY_NAMESPACES: &str = include_str!("codemode-replay-namespaces.js");
const SOURCE_GRAMMAR: &str = r#"
start: options_source | plain_source
options_source: OPTIONS_LINE NEWLINE SOURCE
plain_source: SOURCE

OPTIONS_LINE: /[ \t]*\/\/ @options:[^\r\n]*/
NEWLINE: /\r?\n/
SOURCE: /[\s\S]+/
"#;
const MODEL_OPERATION: &str = pi_rs_core::CODE_MODE_MODEL_OPERATION;
const MODEL_QUEUE_NAMESPACE: &str = "\0pi-model-operation";
const GENERATE_IMAGES: &str = "models.generateImages";
const MAX_OUTPUT: usize = 16 * 1024 * 1024;
const MAX_ITEMS: usize = 100_000;
const MAX_PREVIEW_UNITS: usize = 100 * 1024;
const MAX_INLINE_BYTES: usize = 7 * 1024 * 1024;
// A code unit uses at most six bytes in a JSON string. Reserve space for
// the preview and its warning before adding image metadata.
const MAX_INLINE_IMAGE_LABEL_BYTES: usize = MAX_INLINE_BYTES - 6 * MAX_PREVIEW_UNITS - 4096;
const WORKER_WAIT_LIMIT: Duration = Duration::from_secs(60);
const MAX_PROGRESS_CALLS: usize = 64;
const ARGS_PREVIEW_UNITS: usize = 200;
const ERROR_PREVIEW_UNITS: usize = 500;
const PROGRESS_WAIT: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CallStatus {
    Running,
    Ok,
    Error,
    Cancelled,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CallProgress {
    id: String,
    name: String,
    args: String,
    status: CallStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subject: Option<serde_json::Map<String, Value>>,
    #[serde(skip)]
    dropped_subject: Option<String>,
}

struct NestedProgress {
    operation: String,
    calls: Vec<CallProgress>,
    omitted: u64,
    byte_omissions: u64,
}

impl NestedProgress {
    // Keep complete rows while leaving room for the Durable progress envelope.
    const CALLS_BUDGET_BYTES: usize = 30 * 1024;

    fn has_subject_metadata(&self) -> bool {
        self.calls
            .iter()
            .any(|call| call.subject.is_some() || call.dropped_subject.is_some())
    }

    fn snapshot(&self, settle: bool) -> Value {
        let budget = if self.has_subject_metadata() {
            Self::CALLS_BUDGET_BYTES
        } else {
            usize::MAX
        };
        json!({"content": [], "details": self.details(settle, budget)})
    }

    fn details(&self, settle: bool, mut remaining: usize) -> Value {
        let mut calls = Vec::with_capacity(self.calls.len());
        for call in &self.calls {
            let mut value = json!(call);
            if let Some(reason) = &call.dropped_subject {
                value["diagnostics"] = json!([{
                    "severity":"warn", "code":"subject_dropped", "message":reason
                }]);
            }
            if settle && call.status == CallStatus::Running {
                value["status"] = json!(CallStatus::Cancelled);
            }
            let size = value.to_string().len() + 1;
            let Some(budget) = remaining.checked_sub(size) else {
                break;
            };
            remaining = budget;
            calls.push(value);
        }
        let omitted = self
            .omitted
            .saturating_add((self.calls.len() - calls.len()) as u64);
        json!({"calls":calls,"omittedCalls":omitted})
    }

    async fn publish(&mut self, host: &dyn ToolHost, settle: bool) {
        let fallback = (!settle
            && (self.calls.len() == MAX_PROGRESS_CALLS
                || self
                    .calls
                    .iter()
                    .any(|call| call.status == CallStatus::Running)))
        .then(|| self.snapshot(true));
        // Reporting is best effort. A slow embedder must not hold the script
        // or its shutdown window open.
        let snapshot = self.snapshot(settle);
        self.byte_omissions = fallback.as_ref().unwrap_or(&snapshot)["details"]["omittedCalls"]
            .as_u64()
            .unwrap_or_default()
            .saturating_sub(self.omitted);
        let _ = tokio::time::timeout(
            PROGRESS_WAIT,
            host.report_progress_with_settlement(snapshot, fallback),
        )
        .await;
    }

    async fn start(&mut self, host: &dyn ToolHost, name: &str, arguments: &str) -> Option<usize> {
        if self.calls.len() == MAX_PROGRESS_CALLS {
            self.omitted = self.omitted.saturating_add(1);
            host.update_progress_omitted_calls(self.omitted.saturating_add(self.byte_omissions));
            if self.omitted == 1 {
                self.publish(host, false).await;
            }
            return None;
        }
        let index = self.calls.len();
        self.calls.push(CallProgress {
            id: format!("{}/{}", self.operation, index + 1),
            name: progress_preview(name, ARGS_PREVIEW_UNITS),
            args: progress_preview(arguments, ARGS_PREVIEW_UNITS),
            status: CallStatus::Running,
            duration_ms: None,
            error: None,
            subject: None,
            dropped_subject: None,
        });
        self.publish(host, false).await;
        Some(index)
    }

    async fn complete(
        &mut self,
        host: &dyn ToolHost,
        index: usize,
        started: Instant,
        outcome: &Outcome,
        subject: Option<pi_rs_core::NestedToolSubject>,
        cancelled: bool,
    ) {
        if matches!(outcome, Outcome::Pending { .. }) {
            return;
        }
        let call = &mut self.calls[index];
        match subject {
            Some(Ok(subject)) => call.subject = Some(subject),
            Some(Err(reason)) => {
                call.dropped_subject = Some(progress_preview(&reason, ERROR_PREVIEW_UNITS));
            }
            None => {}
        }
        call.duration_ms = Some(started.elapsed().as_millis().min(u64::MAX as u128) as u64);
        if call.name == GENERATE_IMAGES
            && let Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. } =
                outcome
        {
            call.status = match data["stopReason"].as_str() {
                Some("aborted") => CallStatus::Cancelled,
                Some("error") => CallStatus::Error,
                _ => CallStatus::Ok,
            };
            call.error = data["errorMessage"]
                .as_str()
                .map(|message| progress_preview(message, ERROR_PREVIEW_UNITS));
        } else {
            call.status = if !outcome.is_error() {
                CallStatus::Ok
            } else if cancelled {
                CallStatus::Cancelled
            } else {
                CallStatus::Error
            };
            if outcome.is_error() {
                call.error = Some(nested_error_preview(outcome));
            }
        }
        self.publish(host, false).await;
    }
}

fn progress_preview(text: &str, limit: usize) -> String {
    if utf16_prefix_bytes(text.chars(), limit) == text.len() {
        return text.to_owned();
    }
    let end = utf16_prefix_bytes(text.chars(), limit - 3);
    format!("{}...", &text[..end])
}

fn nested_error_preview(outcome: &Outcome) -> String {
    let text = match outcome {
        Outcome::Failed(text)
        | Outcome::Skipped(text)
        | Outcome::Unknown(text)
        | Outcome::TextResult { output: text, .. }
        | Outcome::TextResultWithStructuredContent { output: text, .. } => text,
        Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. } => {
            data["content"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|block| block["type"] == "text")
                .and_then(|block| block["text"].as_str())
                .unwrap_or("Nested tool failed")
        }
        _ => "Nested tool failed",
    };
    progress_preview(text, ERROR_PREVIEW_UNITS)
}

// Resizing never revokes a running worker. Excess permits are retired when
// they become available, including when a running worker releases its slot.
struct WorkerPool {
    semaphore: Arc<tokio::sync::Semaphore>,
    admission: tokio::sync::Mutex<()>,
    capacity: Mutex<usize>,
    limit: Box<dyn Fn() -> usize + Send + Sync>,
}

impl WorkerPool {
    fn new(limit: impl Fn() -> usize + Send + Sync + 'static) -> Arc<Self> {
        let capacity = limit();
        Arc::new(Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(capacity)),
            admission: tokio::sync::Mutex::new(()),
            capacity: Mutex::new(capacity),
            limit: Box::new(limit),
        })
    }

    fn resize(&self) {
        let mut capacity = self.capacity.lock().expect("worker capacity");
        let limit = (self.limit)();
        if limit > *capacity {
            self.semaphore.add_permits(limit - *capacity);
            *capacity = limit;
        } else {
            while *capacity > limit {
                let Ok(permit) = self.semaphore.clone().try_acquire_owned() else {
                    break;
                };
                permit.forget();
                *capacity -= 1;
            }
        }
    }
}

struct WorkerPermit {
    pool: Arc<WorkerPool>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Drop for WorkerPermit {
    fn drop(&mut self) {
        let mut capacity = self.pool.capacity.lock().expect("worker capacity");
        let limit = (self.pool.limit)();
        if *capacity > limit {
            self.permit.take().expect("worker permit").forget();
            *capacity -= 1;
        } else {
            drop(self.permit.take());
        }
        drop(capacity);
        self.pool.resize();
    }
}

fn worker_limit() -> usize {
    std::env::var("PI_CODEMODE_MAX_WORKERS")
        .ok()
        .and_then(|value| parse_worker_limit(&value))
        .unwrap_or(2)
}

fn javascript_whitespace(c: char) -> bool {
    (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}'
}

fn parse_worker_limit(value: &str) -> Option<usize> {
    let value = value.trim_matches(javascript_whitespace);
    let radix_number = |digits: &str, radix| {
        (!digits.is_empty() && digits.chars().all(|c| c.is_ascii() && c.is_digit(radix)))
            .then(|| u64::from_str_radix(digits, radix).ok().map(|n| n as f64))
            .flatten()
    };
    // Pi uses JavaScript Number(), which also accepts unsigned radix prefixes.
    let number = if let Some(digits) = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
    {
        radix_number(digits, 16)?
    } else if let Some(digits) = value
        .strip_prefix("0o")
        .or_else(|| value.strip_prefix("0O"))
    {
        radix_number(digits, 8)?
    } else if let Some(digits) = value
        .strip_prefix("0b")
        .or_else(|| value.strip_prefix("0B"))
    {
        radix_number(digits, 2)?
    } else {
        value.parse::<f64>().ok()?
    };
    (number.is_finite() && number.fract() == 0.0 && number > 0.0 && number <= 1024.0)
        .then_some(number as usize)
}

#[derive(Debug)]
enum WorkerAdmissionError {
    Cancelled,
    Deadline,
    StartupDeadline,
    Busy,
    Closed,
}

impl WorkerAdmissionError {
    fn reply(self, elapsed: Duration, timeout: Option<Duration>, worker_count: usize) -> ToolReply {
        let reason = match self {
            Self::Cancelled => "Script aborted: Execution aborted".into(),
            Self::Deadline => format!(
                "Script timed out: Execution timed out after {} ms while waiting for a free codemode worker",
                timeout
                    .expect("admission deadline requires a timeout")
                    .as_millis()
            ),
            Self::StartupDeadline => format!(
                "Script timed out: Execution timed out after {} ms while waiting for codemode worker startup",
                timeout
                    .expect("startup deadline requires a timeout")
                    .as_millis()
            ),
            Self::Busy => format!(
                "No codemode worker became free within {} seconds. All {worker_count} workers, shared by every session in this process, are held by other scripts. Retry after they finish.",
                WORKER_WAIT_LIMIT.as_secs()
            ),
            Self::Closed => "Codemode worker pool closed".into(),
        };
        Outcome::Failed(format!(
            "Script failed\nWall time {:.1} seconds\nOutput:\n\nScript error:\n{reason}\n\nThe script did not start.",
            elapsed.as_secs_f64()
        ))
        .into()
    }
}

async fn acquire_worker(
    workers: &Arc<WorkerPool>,
    cancellation: &pi_rs_core::CancellationToken,
    deadline: Option<Duration>,
    wait_limit: Duration,
) -> Result<WorkerPermit, WorkerAdmissionError> {
    if cancellation.is_cancelled() {
        return Err(WorkerAdmissionError::Cancelled);
    }
    workers.resize();
    let wait = deadline.map_or(wait_limit, |limit| limit.min(wait_limit));
    let acquire = async {
        // Keep the first waiter in front even when it must retire an excess
        // permit returned after a concurrent cancellation.
        let _turn = workers.admission.lock().await;
        loop {
            let permit = workers.semaphore.clone().acquire_owned().await?;
            let permit = WorkerPermit {
                pool: workers.clone(),
                permit: Some(permit),
            };
            // A cancelled waiter can return a granted semaphore permit after a
            // shrink. Retire that excess before it starts another worker.
            let excess = *workers.capacity.lock().expect("worker capacity") > (workers.limit)();
            if !excess {
                return Ok::<_, tokio::sync::AcquireError>(permit);
            }
            drop(permit);
        }
    };
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(WorkerAdmissionError::Cancelled),
        result = tokio::time::timeout(wait, acquire) => match result {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(WorkerAdmissionError::Closed),
            Err(_) if deadline.is_some_and(|limit| limit <= wait_limit) => Err(WorkerAdmissionError::Deadline),
            Err(_) => Err(WorkerAdmissionError::Busy),
        },
    }
}

pub struct Codemode {
    pub only: bool,
    pub inline_budget: usize,
    /// Maximum script duration; `Duration::MAX` means no deadline.
    pub timeout: Duration,
}
impl Default for Codemode {
    fn default() -> Self {
        Self {
            only: false,
            inline_budget: 3000,
            timeout: Duration::MAX,
        }
    }
}
#[async_trait::async_trait]
impl Extension for Codemode {
    fn id(&self) -> &str {
        ID
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(ScriptTool {
            timeout: (self.timeout != Duration::MAX).then_some(self.timeout),
        })]
    }
    fn migrate(
        &self,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        if previous.is_some_and(|state| state.version != 1) {
            return Err("unsupported codemode store version".into());
        }
        Ok(previous.is_none().then(|| ExtensionState {
            version: 1,
            data: json!({}),
        }))
    }
    async fn before_request(
        &self,
        request: &mut pi_rs_core::ContextRequest<'_>,
        _: RequestPurpose,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<pi_rs_core::ContextChange> {
        let original_tools = request.tools.clone();
        let declarations = inline_declarations(&request.tools, self.inline_budget);
        if let Some(tool) = request
            .tools_mut()
            .iter_mut()
            .find(|tool| tool.name == "codemode")
        {
            tool.description
                .push_str("\n\nAvailable tool declarations\n");
            tool.description.push_str(&declarations);
        }
        self.update_tool_declarations(request.tools_mut(), previous)?;
        Ok(if request.tools == original_tools {
            pi_rs_core::ContextChange::Unchanged
        } else {
            pi_rs_core::ContextChange::Changed
        })
    }

    fn tool_declaration_inputs(&self) -> &[&str] {
        if self.only { &[ID] } else { &[] }
    }

    fn update_tool_declarations(
        &self,
        tools: &mut Vec<ToolSpec>,
        state: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        self.update_tool_declarations_with_request_inputs(tools, state, None)
    }

    fn update_tool_declarations_with_request_inputs(
        &self,
        tools: &mut Vec<ToolSpec>,
        _: Option<&ExtensionState>,
        request_inputs: Option<&BTreeSet<String>>,
    ) -> ExtensionResult<()> {
        if self.only
            && request_inputs.map_or_else(
                || tools.iter().any(|tool| tool.name == ID),
                |inputs| inputs.contains(ID),
            )
        {
            tools.retain(|tool| matches!(tool.name.as_str(), ID | "tool_search"));
        }
        Ok(())
    }
}

struct ScriptTool {
    timeout: Option<Duration>,
}
#[async_trait::async_trait]
impl Tool for ScriptTool {
    fn resolves_pending_tool_namespaces(&self) -> bool {
        true
    }
    fn reaches_tools(&self) -> bool {
        true
    }
    fn direct_call_error(&self, name: &str, loadout: &ToolLoadout<'_>) -> Option<String> {
        if loadout.declared.contains(name) {
            return None;
        }
        let mut names = loadout
            .callable
            .iter()
            .map(|tool| tool.name.as_str())
            .filter(|name| is_script_tool(name));
        if !names.clone().any(|candidate| candidate == name) {
            return None;
        }
        let callee = if typescript_identifier(name) {
            script_callee(name)
        } else {
            let alias: String = script_alias_bytes(name).map(char::from).collect();
            if typescript_identifier(&alias)
                && !names.any(|other| other != name && script_alias_bytes(other).eq(alias.bytes()))
            {
                script_callee(&alias)
            } else {
                // The exact property always reaches this tool, even when its alias collides.
                script_callee(name)
            }
        };
        Some(format!(
            "Tool {name} is not available as a direct tool call: call it from a {ID} script, as `await {callee}(args)`"
        ))
    }
    fn use_default_timeout(&self) -> bool {
        false
    }
    fn settles_host_timeout(&self) -> bool {
        true
    }
    fn bounds_progress_hooks(&self) -> bool {
        true
    }
    fn output_limit(&self) -> usize {
        8 * 1024 * 1024
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: ID.into(),
            description: "Run JavaScript in a QuickJS sandbox. Use await tools.<name>(args), models.getAvailableOfType(type), models.classify(model, context, options?), models.generateImages(model, context, options?), text(value), image(value), console.log, return, exit(), store(key,value), load(key), ALL_TOOLS, api(name), searchTools(query), describeTool(name), and describeNamespace(name). The sandbox has no filesystem, network, Node APIs or timers. Only emitted output reaches the model. A first-line // @options: JSON object may set max_output_tokens and timeout_ms. Store writes commit only after success.".into(),
            parameters: json!({"type":"object","properties":{"code":{"type":"string","minLength":1}},"required":["code"],"additionalProperties":false}),
        }
    }
    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        Some(ToolConstraint::Grammar {
            variants: ToolGrammarVariants {
                openai_lark: Some(SOURCE_GRAMMAR.into()),
                openai_regex: None,
            },
        })
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        Outcome::Failed("codemode requires the native tool host".into())
    }
    async fn invoke_with_host(
        &self,
        arguments: Value,
        context: ToolContext,
        previous: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        self.invoke_transaction(arguments, context, previous, host)
            .await
            .outcome
    }
    async fn invoke_transaction(
        &self,
        arguments: Value,
        context: ToolContext,
        previous: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        self.invoke_transaction_with_timeout(arguments, context, previous, host, None)
            .await
    }
    async fn invoke_transaction_with_timeout(
        &self,
        arguments: Value,
        context: ToolContext,
        previous: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
        host_timeout: Option<Duration>,
    ) -> ToolReply {
        let started = Instant::now();
        let replay_started = match host
            .supports_code_mode_start()
            .then(wall_time_millis)
            .transpose()
        {
            Ok(started) => started,
            Err(error) => return Outcome::Failed(error).into(),
        };
        let Some(code) = arguments["code"].as_str() else {
            return Outcome::Failed("code must be a string".into()).into();
        };
        let maximum = match (self.timeout, host_timeout) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let (mut options, source) = match options(code, maximum) {
            Ok(value) => value,
            Err(error) => return Outcome::Failed(error).into(),
        };
        if previous.is_some_and(|state| state.version != 1 || !state.data.is_object()) {
            return Outcome::Failed("invalid codemode store state".into()).into();
        }
        let store = previous
            .map(|state| state.data.clone())
            .unwrap_or_else(|| json!({}));
        let (input, deadline) = if let Some(replay_started) = replay_started {
            let model_tool = host
                .tools()
                .into_iter()
                .find(|tool| tool.name == MODEL_OPERATION);
            let rounds = host.supports_code_mode_rounds()
                && (model_tool.is_none() || host.supports_code_mode_model_operations());
            let restored = restore_script_start(
                code,
                &options,
                &context,
                host.as_ref(),
                store,
                replay_started,
                (rounds, model_tool),
            )
            .await;
            let (restored, deadline, rounds) = match restored {
                Ok(restored) => restored,
                Err(error) => return Outcome::Failed(error).into(),
            };
            options.max_output_tokens = restored.max_output_tokens;
            options.timeout = restored.timeout_millis.map(Duration::from_millis);
            (
                ScriptInput::Durable {
                    start: Box::new(restored),
                    rounds,
                },
                deadline,
            )
        } else {
            let deadline = match options
                .timeout
                .map(|timeout| ScriptDeadline::new(started, timeout))
                .transpose()
            {
                Ok(deadline) => deadline,
                Err(error) => return Outcome::Failed(error).into(),
            };
            (ScriptInput::Live(store), deadline)
        };
        static WORKERS: OnceLock<Arc<WorkerPool>> = OnceLock::new();
        let workers = WORKERS.get_or_init(|| WorkerPool::new(worker_limit));
        let admission_deadline = match deadline {
            Some(deadline) => match deadline
                .at
                .checked_duration_since(Instant::now())
                .filter(|time| !time.is_zero())
            {
                Some(remaining) => Some(remaining),
                None => {
                    return WorkerAdmissionError::Deadline.reply(
                        started.elapsed(),
                        options.timeout,
                        (workers.limit)(),
                    );
                }
            },
            None => None,
        };
        let permit = match acquire_worker(
            workers,
            &context.cancellation,
            admission_deadline,
            WORKER_WAIT_LIMIT,
        )
        .await
        {
            Ok(permit) => permit,
            Err(error) => {
                return error.reply(started.elapsed(), options.timeout, (workers.limit)());
            }
        };
        let sink = Arc::new(Mutex::new(Output::default()));
        let worker_sink = sink.clone();
        let worker_cancel = context.cancellation.child_token();
        let format_cancel = context.cancellation.child_token();
        let _cancel_format_on_drop = format_cancel.clone().drop_guard();
        // Keep the interrupt armed if the caller drops the invocation after startup.
        let _cancel_on_drop = worker_cancel.clone().drop_guard();
        let worker_context = ToolContext {
            operation_id: context.operation_id,
            cancellation: worker_cancel,
        };
        let source = source.to_owned();
        let handle = tokio::runtime::Handle::current();
        let (ready, worker_ready) = tokio::sync::oneshot::channel();
        let (start, worker_start) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            ready.send(()).map_err(|_| "Codemode startup cancelled")?;
            // The caller keeps the permit while this job is in Tokio's queue.
            // Once handed off, it stays with execution through worker shutdown.
            let permit = worker_start
                .blocking_recv()
                .map_err(|_| "Codemode startup cancelled")?;
            // Stop nested calls when execution settles, before any output
            // formatting, and also if the worker unwinds.
            let _cancel_nested_calls = worker_context.cancellation.clone().drop_guard();
            let result = handle.block_on(async {
                let progress = host.supports_progress().then(|| {
                    Arc::new(tokio::sync::Mutex::new(NestedProgress {
                        operation: worker_context.operation_id.to_string(),
                        calls: Vec::new(),
                        omitted: 0,
                        byte_omissions: 0,
                    }))
                });
                let cancellation = worker_context.cancellation.clone();
                let result = evaluate(
                    &source,
                    input,
                    host.clone(),
                    worker_context,
                    deadline,
                    worker_sink,
                    progress.clone(),
                )
                .await;
                cancellation.cancel();
                if let Some(progress) = &progress {
                    let mut progress = progress.lock().await;
                    if !matches!(result, Ok(None)) && !progress.calls.is_empty() {
                        progress.publish(host.as_ref(), true).await;
                    }
                }
                (result, progress)
            });
            Ok::<_, &str>((result, permit))
        });
        let startup = tokio::select! {
            biased;
            _ = context.cancellation.cancelled() => Err(WorkerAdmissionError::Cancelled),
            () = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline.at.into()).await,
                    None => std::future::pending().await,
                }
            } => Err(WorkerAdmissionError::StartupDeadline),
            result = worker_ready => {
                if deadline.is_some_and(ScriptDeadline::elapsed) {
                    Err(WorkerAdmissionError::StartupDeadline)
                } else {
                    result.map_err(|_| WorkerAdmissionError::Closed)
                }
            }
        };
        if let Err(error) = startup {
            worker.abort();
            return error.reply(started.elapsed(), options.timeout, (workers.limit)());
        }
        if start.send(permit).is_err() {
            return Outcome::Failed("Codemode worker stopped before startup".into()).into();
        }
        let ((result, progress), permit) = match worker.await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => return Outcome::Failed(error.into()).into(),
            Err(error) => {
                return Outcome::Failed(format!("Codemode worker failed: {error}")).into();
            }
        };
        let limit_exceeded = sink.lock().expect("codemode output").limit_exceeded;
        let (mut success, changed, store, error) = match result {
            _ if limit_exceeded => (
                false,
                false,
                json!({}),
                Some("Script output limit exceeded".into()),
            ),
            Ok(None) => return Outcome::Skipped("Code Mode VM parked".into()).into(),
            Ok(Some(result)) => (result.ok, result.changed, result.store, result.error),
            Err(error) => (false, false, json!({}), Some(error)),
        };
        let elapsed = started.elapsed();
        let formatter_cancel = format_cancel.clone();
        let output = format_output(permit, &format_cancel, move || {
            sink.lock().expect("codemode output").finish(
                success,
                elapsed,
                error.as_deref(),
                options.max_output_tokens,
                &formatter_cancel,
            )
        })
        .await;
        if format_cancel.is_cancelled() {
            return Outcome::Failed("Script cancelled while formatting output".into()).into();
        }
        let mut publication = match output {
            Ok(Some(output)) => output.publish(),
            Ok(None) => {
                return Outcome::Failed("Script cancelled while formatting output".into()).into();
            }
            Err(error) => {
                success = false;
                Publication {
                    value: json!({"content":[{"type":"text","text":format!("Codemode output formatting failed: {error}")}],"isError":true}),
                    transcript: None,
                }
            }
        };
        let output = std::mem::take(&mut publication.value);
        let content = output["content"].as_array().into_iter().flatten();
        let has_image = content.clone().any(|block| block["type"] == "image");
        let outcome = if success || has_image {
            let mut details = None;
            if let Some(progress) = progress {
                let progress = progress.lock().await;
                if progress.has_subject_metadata() {
                    // The after-hook checkpoint retains the input and the outcome.
                    // The settled after-hook result can retain the outcome twice, once as
                    // structured output and once as its serialized text projection.
                    let encoded = output.to_string();
                    let escaped = encoded
                        .bytes()
                        .filter(|byte| matches!(byte, b'"' | b'\\'))
                        .count();
                    let after_result_bytes =
                        encoded.len().saturating_mul(2).saturating_add(escaped);
                    let checkpoint_bytes =
                        arguments.to_string().len().saturating_add(encoded.len());
                    let remaining =
                        (54usize * 1024).saturating_sub(checkpoint_bytes.max(after_result_bytes));
                    if remaining > 0 {
                        details = Some(
                            progress
                                .details(true, remaining.min(NestedProgress::CALLS_BUDGET_BYTES)),
                        );
                    }
                }
            }
            match details {
                Some(details) => Outcome::StructuredWithDetails {
                    data: output,
                    attachments: vec![],
                    details,
                },
                None => Outcome::Structured {
                    data: output,
                    attachments: vec![],
                },
            }
        } else {
            Outcome::Failed(
                content
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
        };
        let reply = ToolReply {
            outcome,
            state: (success && changed).then_some(ExtensionState {
                version: 1,
                data: store,
            }),
        };
        // This final cancellation observation is the publication commit point.
        // There is no await between it and returning the reply. Until then the
        // guard removes even a transcript that has already been persisted.
        if !publication.commit_if_active(&format_cancel) {
            return Outcome::Failed("Script cancelled while formatting output".into()).into();
        }
        reply
    }
}
struct Options {
    max_output_tokens: usize,
    timeout: Option<Duration>,
}
fn options(code: &str, maximum: Option<Duration>) -> Result<(Options, &str), String> {
    const PREFIX: &str = "// @options:";
    const FIELDS: &str = "`max_output_tokens` and `timeout_ms`";
    if code.trim_matches(javascript_whitespace).is_empty() {
        return Err(
            "Expected JavaScript source text (non-empty). Provide JS only, optionally with a first line `// @options: {\"max_output_tokens\": 1000}`.".into(),
        );
    }
    for (index, line) in code.split('\n').enumerate().skip(1) {
        if line
            .trim_start_matches(javascript_whitespace)
            .starts_with(PREFIX)
        {
            return Err(format!(
                "The {PREFIX} line must be the first line of the input; found one on line {}",
                index + 1
            ));
        }
    }
    let first = code
        .split('\n')
        .next()
        .unwrap_or_default()
        .trim_start_matches(javascript_whitespace);
    let Some(directive) = first.strip_prefix(PREFIX) else {
        return Ok((
            Options {
                max_output_tokens: 10_000,
                timeout: maximum,
            },
            code,
        ));
    };
    // Keep the newline so errors point at the original source line.
    let source = code.find('\n').map(|index| &code[index..]).unwrap_or("");
    if source.trim_matches(javascript_whitespace).is_empty() {
        return Err(
            "The @options line must be followed by JavaScript source on subsequent lines".into(),
        );
    }
    let directive = directive.trim_matches(javascript_whitespace);
    if directive.is_empty() {
        return Err(format!(
            "@options must be a JSON object with supported fields {FIELDS}"
        ));
    }
    let value: Value = serde_json::from_str(directive).map_err(|error| {
        let reason = json_syntax_diagnostic(directive, &error);
        format!("@options must be valid JSON with supported fields {FIELDS}: {reason}")
    })?;
    let fields = value
        .as_object()
        .ok_or_else(|| format!("@options must be a JSON object with supported fields {FIELDS}"))?;
    // Object.keys lists canonical array indices in numeric order before other keys.
    let unknown_key = fields
        .keys()
        .filter(|key| !matches!(key.as_str(), "max_output_tokens" | "timeout_ms"))
        .min_by_key(|key| {
            key.parse::<u32>()
                .ok()
                .filter(|index| *index != u32::MAX && index.to_string() == key.as_str())
                .unwrap_or(u32::MAX)
        });
    if let Some(key) = unknown_key {
        return Err(format!("@options only supports {FIELDS}; got `{key}`"));
    }
    let integer = |name: &str, limit: u64| -> Result<Option<u64>, String> {
        let Some(value) = fields.get(name) else {
            return Ok(None);
        };
        let number = value
            .as_f64()
            .filter(|n| *n >= 0.0 && *n <= limit as f64 && n.fract() == 0.0);
        number.map(|n| Some(n as u64)).ok_or_else(|| match name {
            "timeout_ms" => {
                "@options field `timeout_ms` must be a positive integer up to 2147483647".into()
            }
            _ => "@options field `max_output_tokens` must be a non-negative safe integer".into(),
        })
    };
    let tokens = integer("max_output_tokens", 9_007_199_254_740_991)?.unwrap_or(10_000);
    let timeout = integer("timeout_ms", 2_147_483_647)?;
    if timeout == Some(0) {
        return Err(
            "@options field `timeout_ms` must be a positive integer up to 2147483647".into(),
        );
    }
    Ok((
        Options {
            max_output_tokens: usize::try_from(tokens).unwrap_or(usize::MAX),
            timeout: match (timeout.map(Duration::from_millis), maximum) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
        },
        source,
    ))
}
#[derive(Deserialize)]
struct Completion {
    ok: bool,
    changed: bool,
    store: Value,
    error: Option<String>,
}

#[derive(Clone, Copy)]
struct ScriptDeadline {
    at: Instant,
    timeout: Duration,
}

impl ScriptDeadline {
    fn new(started: Instant, timeout: Duration) -> Result<Self, String> {
        let at = started
            .checked_add(timeout)
            .ok_or("Invalid script deadline")?;
        Ok(Self { at, timeout })
    }

    fn from_start(start: &CodeModeStart, now_millis: i64) -> Result<Option<Self>, String> {
        let Some(deadline) = start.deadline_millis()? else {
            return Ok(None);
        };
        let timeout = Duration::from_millis(start.timeout_millis.ok_or("Invalid script deadline")?);
        let remaining = deadline.saturating_sub(now_millis).max(0) as u64;
        let at = Instant::now()
            .checked_add(Duration::from_millis(remaining))
            .ok_or("Invalid script deadline")?;
        Ok(Some(Self { at, timeout }))
    }

    fn elapsed(self) -> bool {
        Instant::now() >= self.at
    }

    fn error(self) -> String {
        format!(
            "Script timed out: Execution timed out after {} ms",
            self.timeout.as_millis()
        )
    }
}

fn wall_time_millis() -> Result<i64, String> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "Invalid Code Mode wall clock")?;
    i64::try_from(elapsed.as_millis()).map_err(|_| "Invalid Code Mode wall clock".into())
}

fn is_script_tool(name: &str) -> bool {
    !matches!(name, ID | "tool_search" | MODEL_OPERATION)
}

fn visible_script_tools(host: &dyn ToolHost) -> Vec<ToolSpec> {
    host.tools()
        .into_iter()
        .filter(|tool| is_script_tool(&tool.name))
        .collect()
}

fn script_fingerprint(code: &str, rounds: bool) -> String {
    // Keep the original VM fingerprint. Discovery behavior is saved separately
    // because it can affect the calls the script reconstructs during replay.
    let mut fingerprint = Sha256::new();
    fingerprint.update(REPLAY_VM_PROTOCOL);
    let source_files = [
        BOOTSTRAP,
        REPLAY_CLOCK,
        if rounds { REPLAY_CALLS } else { "" },
    ];
    for source in source_files {
        let normalized = source.replace("\r\n", "\n");
        fingerprint.update((normalized.len() as u64).to_le_bytes());
        fingerprint.update(normalized);
    }
    fingerprint.update(code);
    format!("{:x}", fingerprint.finalize())
}

async fn restore_script_start(
    code: &str,
    options: &Options,
    context: &ToolContext,
    host: &dyn ToolHost,
    store: Value,
    started_at_millis: i64,
    (rounds, model_tool): (bool, Option<ToolSpec>),
) -> Result<(CodeModeStart, Option<ScriptDeadline>, bool), String> {
    let has_models = model_tool.is_some();
    let fingerprint = script_fingerprint(code, rounds);
    let random_seed = u32::from_be_bytes(context.operation_id.as_bytes()[..4].try_into().unwrap());
    let timeout_millis = options
        .timeout
        .map(|timeout| {
            u64::try_from(timeout.as_millis().max(1)).map_err(|_| "Invalid script deadline")
        })
        .transpose()?;
    let tools: Vec<_> = visible_script_tools(host)
        .into_iter()
        .chain(model_tool.filter(|_| rounds))
        .collect();
    let namespaces = if rounds {
        host.code_mode_namespaces().to_vec()
    } else {
        Vec::new()
    };
    let direct: BTreeSet<_> = tools.iter().map(|tool| tool.name.as_str()).collect();
    let declared = recorded_namespaces(&namespaces);
    let mut registered = host.script_tool_namespaces();
    registered.retain(|name, _| direct.contains(name.as_str()) || declared.contains_key(name));
    for (name, namespace) in declared {
        if !direct.contains(name.as_str()) {
            registered.entry(name).or_insert(namespace);
        }
    }
    let original_names = host.script_tool_original_names();
    let mcp_search_names = registered
        .iter()
        .filter(|(_, namespace)| namespace.starts_with("mcp__"))
        .map(|(name, _)| {
            (
                name.clone(),
                original_names.get(name).unwrap_or(name).clone(),
            )
        })
        .collect();
    let candidate = CodeModeStart {
        fingerprint: fingerprint.clone(),
        registered_discovery: true,
        mcp_search_names: Some(mcp_search_names),
        script_tool_namespaces: Some(registered),
        started_at_millis,
        random_seed,
        timeout_millis,
        max_output_tokens: options.max_output_tokens,
        tools,
        namespaces,
        output_schemas: host
            .script_output_schemas()
            .into_iter()
            .map(|(name, schema)| (name, (*schema).clone()))
            .collect(),
        store,
    };
    let legacy_fingerprint = rounds.then(|| script_fingerprint(code, false));
    let saved = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => return Err("Script cancelled during Code Mode startup".into()),
        start = host.code_mode_start_compatible(candidate, legacy_fingerprint.clone()) => start?,
    };
    let rounds = if saved.fingerprint == fingerprint {
        rounds
    } else if rounds
        && (has_models
            || saved
                .tools
                .iter()
                .any(|tool| tool.name == "foreground_subagent"))
        && legacy_fingerprint.as_deref() == Some(saved.fingerprint.as_str())
    {
        // Older releases used live calls when a model operation or foreground
        // subagent was configured. Reuse that protocol and its original calls.
        false
    } else {
        return Err("Code Mode cannot resume a different script or VM".into());
    };
    let deadline = ScriptDeadline::from_start(&saved, wall_time_millis()?)?;
    if let Some(deadline) = deadline.filter(|deadline| deadline.elapsed()) {
        return Err(deadline.error());
    }
    Ok((saved, deadline, rounds))
}

enum ScriptInput {
    Live(Value),
    Durable {
        start: Box<CodeModeStart>,
        rounds: bool,
    },
}

#[derive(Clone)]
struct ModelQueue {
    namespace: String,
    call: String,
}

impl ModelQueue {
    fn from_start(start: &CodeModeStart) -> Self {
        let mut namespace = MODEL_QUEUE_NAMESPACE.to_owned();
        loop {
            let call = format!("{namespace}__call");
            let namespace_used = start.namespaces.iter().any(|entry| entry.name == namespace);
            let call_used = start
                .tools
                .iter()
                .chain(start.namespaces.iter().flat_map(|entry| entry.tools.iter()))
                .any(|tool| tool.name == call);
            if !namespace_used && !call_used {
                return Self { namespace, call };
            }
            namespace.push('-');
        }
    }
}

enum ScriptCatalog {
    Live(BTreeMap<String, String>),
    Recorded(BTreeMap<String, String>),
    Legacy,
}

struct ScriptEnvironment {
    store: Value,
    catalog: ScriptCatalog,
    mcp_search_names: Option<BTreeMap<String, String>>,
    output_schemas: BTreeMap<String, Arc<Value>>,
    rounds: bool,
    model_queue: Option<ModelQueue>,
}

fn recorded_namespaces(namespaces: &[pi_rs_core::CodeModeNamespace]) -> BTreeMap<String, String> {
    let mut recorded = BTreeMap::new();
    for namespace in namespaces {
        for tool in &namespace.tools {
            recorded
                .entry(tool.name.clone())
                .or_insert_with(|| namespace.name.clone());
        }
    }
    recorded
}

struct RoundScriptContext<'a> {
    cancellation: &'a pi_rs_core::CancellationToken,
    deadline: Option<ScriptDeadline>,
    output: &'a Mutex<Output>,
    model_call: Option<&'a str>,
}

async fn evaluate(
    source: &str,
    input: ScriptInput,
    host: Arc<dyn ToolHost>,
    context: ToolContext,
    deadline: Option<ScriptDeadline>,
    sink: Arc<Mutex<Output>>,
    progress: Option<Arc<tokio::sync::Mutex<NestedProgress>>>,
) -> Result<Option<Completion>, String> {
    if context.cancellation.is_cancelled() {
        return Err("Script cancelled".into());
    }
    if let Some(deadline) = deadline.filter(|deadline| deadline.elapsed()) {
        return Err(deadline.error());
    }
    let runtime = AsyncRuntime::new().map_err(|error| error.to_string())?;
    runtime.set_memory_limit(256 * 1024 * 1024).await;
    runtime.set_max_stack_size(512 * 1024).await;
    let cancellation = context.cancellation.clone();
    runtime
        .set_interrupt_handler(Some(Box::new(move || {
            cancellation.is_cancelled() || deadline.is_some_and(ScriptDeadline::elapsed)
        })))
        .await;
    let javascript = AsyncContext::full(&runtime)
        .await
        .map_err(|error| error.to_string())?;
    let (tools, environment, clock, namespaces) = match input {
        ScriptInput::Live(store) => (
            visible_script_tools(host.as_ref()),
            ScriptEnvironment {
                store,
                catalog: ScriptCatalog::Live(host.script_tool_namespaces()),
                mcp_search_names: None,
                output_schemas: host.script_output_schemas(),
                rounds: false,
                model_queue: None,
            },
            None,
            Vec::new(),
        ),
        ScriptInput::Durable { start, rounds } => {
            let model_queue = (rounds
                && start.tools.iter().any(|tool| tool.name == MODEL_OPERATION))
            .then(|| ModelQueue::from_start(&start));
            let catalog = if start.registered_discovery {
                ScriptCatalog::Recorded(
                    start
                        .script_tool_namespaces
                        .unwrap_or_else(|| recorded_namespaces(&start.namespaces)),
                )
            } else {
                ScriptCatalog::Legacy
            };
            let tools = start
                .tools
                .into_iter()
                .filter(|tool| tool.name != MODEL_OPERATION)
                .collect();
            (
                tools,
                ScriptEnvironment {
                    store: start.store,
                    catalog,
                    mcp_search_names: start.mcp_search_names,
                    output_schemas: start
                        .output_schemas
                        .into_iter()
                        .map(|(name, schema)| (name, Arc::new(schema)))
                        .collect(),
                    rounds,
                    model_queue,
                },
                Some((start.started_at_millis, start.random_seed)),
                start.namespaces,
            )
        }
    };
    let mut names: BTreeSet<_> = tools.iter().map(|tool| tool.name.clone()).collect();
    let namespaced = namespaces
        .iter()
        .flat_map(|namespace| namespace.tools.iter())
        .filter(|tool| names.insert(tool.name.clone()))
        .cloned()
        .collect::<Vec<_>>();
    let tools = tools.into_iter().chain(namespaced).collect();
    let code = format!("__run(async () => {{\n{source}\n}})");
    let output_cancellation = context.cancellation.clone();
    let startup_progress = progress
        .as_ref()
        .map(|progress| (progress.clone(), host.clone()));
    let rounds = environment.rounds;
    let model_queue = environment.model_queue.clone();
    let operation = javascript.async_with(async move |ctx| {
        let result: rquickjs::Result<Option<String>> = async {
            let clock = if let Some((started_at, seed)) = clock {
                ctx.globals()
                    .set("__piReplayStartedAt", started_at as f64)?;
                ctx.globals().set("__piReplaySeed", seed)?;
                Some(ctx.eval::<Function, _>(REPLAY_CLOCK)?)
            } else {
                None
            };
            install_globals(
                &ctx,
                tools,
                host.clone(),
                environment,
                sink.clone(),
                output_cancellation.clone(),
                progress.clone(),
            )?;
            if rounds {
                let pending: Vec<_> = namespaces
                    .iter()
                    .filter(|ns| ns.pending)
                    .map(|ns| ns.name.as_str())
                    .collect();
                let mut dispatch_prefixes = pending.clone();
                if let Some(queue) = &model_queue {
                    dispatch_prefixes.push(queue.namespace.as_str());
                }
                let queue: Object = if dispatch_prefixes.is_empty() {
                    ctx.eval(REPLAY_CALLS)?
                } else {
                    let install_queue = ctx.eval::<Function, _>(REPLAY_NAMESPACE_CALLS)?;
                    install_queue.call((serde_json::to_string(&dispatch_prefixes).unwrap(),))?
                };
                if !namespaces.is_empty() {
                    let install_namespaces = ctx.eval::<Function, _>(REPLAY_NAMESPACES)?;
                    install_namespaces
                        .call::<_, ()>((serde_json::to_string(&pending).unwrap(),))?;
                }
                queue.set("clock", clock.expect("initialized replay clock"))?;
                let promise = ctx.eval::<Promise, _>(code)?;
                advance_script(
                    &ctx,
                    queue,
                    promise,
                    host.as_ref(),
                    progress,
                    RoundScriptContext {
                        cancellation: &output_cancellation,
                        deadline,
                        output: sink.as_ref(),
                        model_call: model_queue.as_ref().map(|queue| queue.call.as_str()),
                    },
                )
                .await
            } else {
                ctx.eval::<Promise, _>(code)?
                    .into_future::<String>()
                    .await
                    .map(Some)
            }
        }
        .await;
        result.map_err(|error| {
            let value = ctx.catch();
            let detail = value
                .as_exception()
                .map(|exception| {
                    format!(
                        "{}\n{}",
                        exception.message().unwrap_or_default(),
                        exception.stack().unwrap_or_default()
                    )
                })
                .unwrap_or_default();
            format!("{error} {detail}")
        })
    });
    let mut operation = std::pin::pin!(operation);
    let operation = poll_fn(|cx| match operation.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending if rounds => Poll::Pending,
        Poll::Pending => {
            // async_with polls host futures and drains QuickJS jobs before it
            // yields. This runtime belongs to this script, and a pending host
            // future keeps the scheduler nonempty even between I/O wakeups.
            let mut pending_jobs = std::pin::pin!(runtime.is_job_pending());
            if pending_jobs.as_mut().poll(cx) == Poll::Ready(false) {
                Poll::Ready(Err("The script is waiting on a promise that can never settle: no tool call is pending, and timers do not exist here.".into()))
            } else {
                Poll::Pending
            }
        }
    });
    let execution = async {
        // A host acknowledgement can yield before QuickJS has any jobs.
        // Keep it under the script's cancellation and deadline, outside the
        // promise-liveness poll.
        if let Some((progress, host)) = startup_progress {
            progress.lock().await.publish(host.as_ref(), false).await;
        }
        operation.await
    };
    let result = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => return Err("Script cancelled".into()),
        result = async {
            let Some(deadline) = deadline else {
                return execution.await;
            };
            // Runtime setup may have consumed the rest of the same budget.
            if deadline.elapsed() {
                return Err(deadline.error());
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline.at.into()) => Err(deadline.error()),
                result = execution => result,
            }
        } => result,
    };
    if context.cancellation.is_cancelled() {
        return Err("Script cancelled".into());
    }
    // QuickJS can return an interrupt exception before the async timer gets
    // polled. CPU work and awaited host calls share the same timeout outcome.
    if let Some(deadline) = deadline.filter(|deadline| deadline.elapsed()) {
        return Err(deadline.error());
    }
    result?
        .map(|result| serde_json::from_str(&result).map_err(|error| error.to_string()))
        .transpose()
}

async fn advance_script<'js>(
    ctx: &Ctx<'js>,
    queue: Object<'js>,
    promise: Promise<'js>,
    host: &dyn ToolHost,
    progress: Option<Arc<tokio::sync::Mutex<NestedProgress>>>,
    context: RoundScriptContext<'_>,
) -> rquickjs::Result<Option<String>> {
    let RoundScriptContext {
        cancellation,
        deadline,
        output,
        model_call,
    } = context;
    let clock: Function = queue.get("clock")?;
    let take: Function = queue.get("take")?;
    let deliver: Function = queue.get("deliver")?;
    let mut calls = Vec::new();
    let mut delivered = 0;
    loop {
        while promise.state() == rquickjs::promise::PromiseState::Pending
            && ctx.execute_pending_job()
        {
            if cancellation.is_cancelled() || deadline.is_some_and(ScriptDeadline::elapsed) {
                return Err(rquickjs::Error::Exception);
            }
        }
        let completed = promise.result::<String>().transpose()?;
        let queued: Array = take.call(())?;
        let mut new_calls = Vec::with_capacity(queued.len());
        for pair in queued.iter::<Array>() {
            let pair = pair?;
            let name: String = pair.get(0)?;
            let arguments: String = pair.get(1)?;
            let input: Value = serde_json::from_str(&arguments)
                .map_err(|error| Exception::throw_message(ctx, &error.to_string()))?;
            let model_operation = model_call == Some(name.as_str());
            let generates_images = model_operation && input["action"] == "generateImages";
            let progress_id = match &progress {
                Some(progress) if generates_images => {
                    let subject = model_image_subject(&input);
                    progress
                        .lock()
                        .await
                        .start(host, GENERATE_IMAGES, &subject)
                        .await
                }
                Some(progress) if !model_operation => {
                    progress.lock().await.start(host, &name, &arguments).await
                }
                _ => None,
            };
            let name = if model_operation {
                MODEL_OPERATION.to_owned()
            } else {
                name
            };
            calls.push((name.clone(), progress_id, Instant::now(), generates_images));
            new_calls.push(CodeModeCall {
                name,
                arguments: input,
            });
        }
        let result = host
            .advance_code_mode(CodeModeRound {
                delivered,
                calls: new_calls,
                finished: completed.is_some(),
            })
            .await
            .map_err(|error| Exception::throw_message(ctx, &error))?;
        match result {
            CodeModeNext::Running => tokio::time::sleep(Duration::from_millis(10)).await,
            CodeModeNext::Parked => return Ok(None),
            CodeModeNext::Finished => {
                return completed.map(Some).ok_or_else(|| {
                    Exception::throw_message(ctx, "Code Mode completed before the script")
                });
            }
            CodeModeNext::Deliver {
                id,
                at_millis,
                reply,
            } => {
                let pi_rs_core::NestedToolReply { outcome, subject } = *reply;
                let call = id
                    .checked_sub(1)
                    .and_then(|index| calls.get(index as usize));
                let Some((name, progress_id, started, generates_images)) = call else {
                    return Err(Exception::throw_message(
                        ctx,
                        "Code Mode delivered an unknown call",
                    ));
                };
                if let Some((progress, index)) = progress.as_ref().zip(*progress_id) {
                    progress
                        .lock()
                        .await
                        .complete(
                            host,
                            index,
                            *started,
                            &outcome,
                            subject,
                            cancellation.is_cancelled(),
                        )
                        .await;
                }
                let value = if name == MODEL_OPERATION {
                    record_model_output(output, &outcome, *generates_images);
                    tool_value(outcome)
                } else {
                    nested_tool_value(name, outcome)
                };
                clock.call::<_, ()>((at_millis as f64,))?;
                deliver.call::<_, ()>((id, value.to_string()))?;
                delivered += 1;
            }
        }
    }
}

fn install_globals(
    ctx: &rquickjs::Ctx<'_>,
    tools: Vec<ToolSpec>,
    host: Arc<dyn ToolHost>,
    environment: ScriptEnvironment,
    sink: Arc<Mutex<Output>>,
    cancellation: pi_rs_core::CancellationToken,
    progress: Option<Arc<tokio::sync::Mutex<NestedProgress>>>,
) -> rquickjs::Result<()> {
    let ScriptEnvironment {
        store,
        catalog,
        mcp_search_names,
        output_schemas,
        rounds,
        model_queue,
    } = environment;
    let registered_discovery = !matches!(&catalog, ScriptCatalog::Legacy);
    let (live, namespaces) = match catalog {
        ScriptCatalog::Live(namespaces) => (true, namespaces),
        ScriptCatalog::Recorded(namespaces) => (false, namespaces),
        ScriptCatalog::Legacy => (false, BTreeMap::new()),
    };
    // Replay searches the admission snapshot. Older snapshots have no aliases
    // and retain the original name normalization for all tools.
    let original_names = if live {
        host.script_tool_original_names()
    } else {
        mcp_search_names.unwrap_or_default()
    };
    let output_schemas = Arc::new(output_schemas);
    let globals = ctx.globals();
    let documents: Arc<Vec<_>> = Arc::new(
        tools
            .into_iter()
            .map(|tool| SearchDocument {
                namespace: if registered_discovery {
                    namespaces
                        .get(&tool.name)
                        .cloned()
                        .unwrap_or_else(|| tool_namespace(&tool.name))
                } else if tool.name.starts_with("mcp__") {
                    legacy_discovery_namespace(&tool.name)
                } else {
                    "builtin".into()
                },
                tool,
            })
            .collect(),
    );
    let pending = if live {
        host.pending_tool_namespaces()
    } else {
        Vec::new()
    };
    let pending_names: Vec<_> = pending.iter().map(|ns| &ns.name).collect();
    globals.set(
        "__pending_namespaces",
        ctx.json_parse(serde_json::to_string(&pending_names).unwrap())?,
    )?;
    let search_names = Arc::new(original_names);
    let pre_registration_names = Arc::new(if live {
        host.script_tool_pre_registration_names()
    } else {
        BTreeMap::new()
    });
    let mut discovery = discovery::Discovery {
        registered_names: documents.iter().map(|doc| doc.tool.name.clone()).collect(),
        visible: Mutex::new(discovery::Catalog {
            documents: documents.clone(),
            schemas: output_schemas.clone(),
            original_names: Arc::clone(&pre_registration_names),
            search_names: Arc::clone(&search_names),
            mcp_names: Arc::new(
                namespaces
                    .iter()
                    .filter(|(_, namespace)| namespace.starts_with("mcp__"))
                    .map(|(name, _)| name.clone())
                    .collect(),
            ),
            ..discovery::Catalog::default()
        }),
        pending,
        host: host.clone(),
        cancellation: cancellation.clone(),
    };
    // The turn registry can predate a publication by an earlier script.
    let (startup, startup_original_names) = if live {
        discovery.snapshot_startup()
    } else {
        (documents.clone(), pre_registration_names.clone())
    };
    let catalogue: Vec<_> = startup
        .iter()
        .map(|document| {
            let name = &document.tool.name;
            if discovery.registered_names.contains(name) {
                json!({
                    "name": name,
                    "description": document.tool.description,
                    "namespace": namespaces.get(name),
                    "preRegistrationName": pre_registration_names.get(name),
                })
            } else {
                json!({
                    "name": name,
                    "description": document.tool.description,
                    "namespace": document.namespace,
                    "preRegistrationName": startup_original_names.get(name),
                    "arrived": true,
                })
            }
        })
        .collect();
    globals.set(
        "__catalog",
        ctx.json_parse(serde_json::to_string(&catalogue).unwrap())?,
    )?;
    globals.set("__initial_store", ctx.json_parse(store.to_string())?)?;
    let model_output = sink.clone();
    let model_progress = progress.clone();
    let tool_output = sink.clone();
    let output_cancel = cancellation.clone();
    let model_cancel = cancellation.clone();
    globals.set(
        "__emit",
        Func::from(move |kind: String, value: String, mime: String| {
            let mut output = sink.lock().expect("codemode output");
            let error = output.emit(&kind, value, &mime).err().unwrap_or_default();
            if output.limit_exceeded {
                output_cancel.cancel();
            }
            error
        }),
    )?;
    let model_host = host.clone();
    let has_operations = model_host
        .tools()
        .iter()
        .any(|tool| tool.name == MODEL_OPERATION);
    let model_slots = Arc::new(tokio::sync::Semaphore::new(
        pi_rs_core::CODE_MODE_INFERENCE_LIMIT,
    ));
    globals.set(
        "__call_model_operation",
        Func::from(Async(move |arguments: String| {
            let model_host = model_host.clone();
            let slots = model_slots.clone();
            let model_output = model_output.clone();
            let progress = model_progress.clone();
            let cancellation = model_cancel.clone();
            async move {
                let result = match serde_json::from_str::<Value>(&arguments) {
                    Ok(args) if has_operations => {
                        // Only inference consumes Pi's four model-call slots.
                        // Discovery and model resolution must remain available
                        // while slow classifier or image requests are in flight.
                        let generates_images = args["action"] == "generateImages";
                        let index = if generates_images && let Some(progress) = &progress {
                            let subject = model_image_subject(&args);
                            progress
                                .lock()
                                .await
                                .start(model_host.as_ref(), GENERATE_IMAGES, &subject)
                                .await
                        } else {
                            None
                        };
                        let started = Instant::now();
                        let _permit = if matches!(
                            args["action"].as_str(),
                            Some("classify" | "generateImages")
                        ) {
                            Some(slots.acquire().await.expect("model operation slots"))
                        } else {
                            None
                        };
                        if model_output.lock().expect("codemode output").limit_exceeded {
                            return Ok::<_, rquickjs::Error>(
                                json!({"ok":false,"error":"Script output limit exceeded"})
                                    .to_string(),
                            );
                        }
                        let outcome = model_host
                            .call_with_cancellation(MODEL_OPERATION, args, cancellation.clone())
                            .await;
                        record_model_output(&model_output, &outcome, generates_images);
                        if let Some((progress, index)) = progress.as_ref().zip(index) {
                            progress
                                .lock()
                                .await
                                .complete(
                                    model_host.as_ref(),
                                    index,
                                    started,
                                    &outcome,
                                    None,
                                    cancellation.is_cancelled(),
                                )
                                .await;
                        }
                        tool_value(outcome)
                    }
                    Ok(args) if args["action"] == "list" => json!({"ok":true,"value":[]}),
                    Ok(_) => json!({"ok":false,"error":"native model operations are unavailable"}),
                    Err(error) => json!({"ok":false,"error":error.to_string()}),
                };
                Ok::<_, rquickjs::Error>(result.to_string())
            }
        })),
    )?;
    let discovery = Arc::new(discovery);
    let catalog = discovery.clone();
    globals.set(
        "__call_tool",
        Func::from(Async(
            move |name: String,
                  arguments: String,
                  owner: rquickjs::function::Opt<Option<String>>,
                  flat: rquickjs::function::Opt<bool>,
                  exact: rquickjs::function::Opt<bool>| {
                let host = host.clone();
                let catalog = catalog.clone();
                let output = tool_output.clone();
                let cancellation = cancellation.clone();
                let progress = progress.clone();
                async move {
                    if output.lock().expect("codemode output").limit_exceeded {
                        return Ok::<_, rquickjs::Error>(
                            json!({"ok":false,"error":"Script output limit exceeded"}).to_string(),
                        );
                    }
                    let result = match serde_json::from_str(&arguments) {
                        Ok(_) if !is_script_tool(&name) => {
                            json!({"ok":false,"error":"This tool is not callable from a script"})
                        }
                        Ok(parsed) => {
                            let index = if let Some(progress) = &progress {
                                progress
                                    .lock()
                                    .await
                                    .start(host.as_ref(), &name, &arguments)
                                    .await
                            } else {
                                None
                            };
                            let started = Instant::now();
                            let owner = owner.0.flatten();
                            let (outcome, subject) = match owner.as_deref() {
                                Some(owner) => (
                                    catalog
                                        .call_pending(
                                            &name,
                                            owner,
                                            flat.0.unwrap_or_default(),
                                            exact.0.unwrap_or_default(),
                                            parsed,
                                            cancellation.clone(),
                                        )
                                        .await,
                                    None,
                                ),
                                None if live
                                    && name.starts_with("mcp__")
                                    && host.withdrawn_script_mcp_tools().contains(&name) =>
                                {
                                    (
                                        Outcome::Skipped(format!("no callable tool named {name}")),
                                        None,
                                    )
                                }
                                None => {
                                    let reply = host
                                        .call_with_subject(&name, parsed, cancellation.clone())
                                        .await;
                                    (reply.outcome, reply.subject)
                                }
                            };
                            if let Some((progress, index)) = progress.as_ref().zip(index) {
                                progress
                                    .lock()
                                    .await
                                    .complete(
                                        host.as_ref(),
                                        index,
                                        started,
                                        &outcome,
                                        subject,
                                        cancellation.is_cancelled(),
                                    )
                                    .await;
                            }
                            let mut reply = nested_tool_value(&name, outcome);
                            if live && owner.is_some() {
                                reply["withdrawnMcpTools"] =
                                    json!(catalog.withdrawn_visible_tools());
                            }
                            reply
                        }
                        Err(error) => json!({"ok":false,"error":error.to_string()}),
                    };
                    Ok::<_, rquickjs::Error>(result.to_string())
                }
            },
        )),
    )?;
    if live {
        globals.set(
            "__discover",
            Func::from(Async(move |op: String, arguments: String| {
                let discovery = discovery.clone();
                async move {
                    let reply = match serde_json::from_str::<Vec<Value>>(&arguments) {
                        Ok(args) => match discovery.lookup(&op, &args).await {
                            Ok(lookup) => json!({
                                "ok": true,
                                "value": lookup.answer,
                                "publishedOwners": lookup.published_owners,
                                "publishedOriginalNames": lookup.published_original_names,
                                "withdrawnRegistered": lookup.withdrawn_registered,
                            }),
                            Err(error) => json!({"ok":false,"error":error}),
                        },
                        Err(error) => json!({"ok":false,"error":error.to_string()}),
                    };
                    Ok::<_, rquickjs::Error>(reply.to_string())
                }
            })),
        )?;
    } else {
        install_replay_discovery(
            ctx,
            documents,
            output_schemas,
            registered_discovery,
            search_names,
        )?;
    }
    if let Some(queue) = model_queue {
        let install_model_call =
            ctx.eval::<Function, _>("(name => args => __call_tool(name, args))")?;
        let call: Function = install_model_call.call((queue.call,))?;
        globals.set("__call_model_operation", call)?;
    } else if rounds {
        // The startup snapshot has no journalled model capability.
        // Its deterministic fallback must not introduce a Rust-backed Promise
        // into the VM's drain, which only handles QuickJS jobs.
        globals.set(
            "__call_model_operation",
            Func::from(|arguments: String| {
                match serde_json::from_str::<Value>(&arguments) {
                    Ok(args) if args["action"] == "list" => json!({"ok":true,"value":[]}),
                    Ok(_) => json!({"ok":false,"error":"native model operations are unavailable"}),
                    Err(error) => json!({"ok":false,"error":error.to_string()}),
                }
                .to_string()
            }),
        )?;
    }
    ctx.eval::<(), _>(if live { LIVE_BOOTSTRAP } else { BOOTSTRAP })?;
    Ok(())
}

// The journalled VM drains QuickJS jobs synchronously. Discovery must not
// create a Rust future or re-check the host's current MCP connections.
fn install_replay_discovery(
    ctx: &rquickjs::Ctx<'_>,
    documents: Arc<Vec<SearchDocument>>,
    output_schemas: Arc<BTreeMap<String, Arc<Value>>>,
    registered_discovery: bool,
    original_names: Arc<BTreeMap<String, String>>,
) -> rquickjs::Result<()> {
    let globals = ctx.globals();
    let searchable = documents.clone();
    globals.set(
        "__search_tools",
        Func::from(
            move |query: String, limit: f64, namespace: Option<String>| {
                // The cast saturates for values larger than usize; ranking takes at most the catalogue size.
                let limit = limit as usize;
                let wanted = namespace
                    .as_deref()
                    .map(|name| discovery_namespace(&searchable, name, registered_discovery));
                let documents: Vec<_> = searchable
                    .iter()
                    .filter(|document| {
                        wanted
                            .as_ref()
                            .is_none_or(|wanted| document.namespace == *wanted)
                    })
                    .cloned()
                    .collect();
                let matches: Vec<_> = rank_with_name_normalization(
                    &query,
                    &documents,
                    limit,
                    |name| original_names.get(name).map(String::as_str),
                    |name| original_names.contains_key(name),
                )
                .into_iter()
                .map(|(index, _)| {
                    let tool = &documents[index].tool;
                    json!({"name": tool.name, "description": tool.description})
                })
                .collect();
                serde_json::to_string(&matches).unwrap()
            },
        ),
    )?;
    let api_documents = documents.clone();
    let api_schemas = output_schemas.clone();
    globals.set(
        "__api",
        Func::from(move |arguments: String| {
            let selectors = serde_json::from_str::<Vec<Value>>(&arguments).unwrap_or_default();
            recorded_api::render_api(
                &api_documents,
                &api_schemas,
                &selectors,
                registered_discovery,
            )
        }),
    )?;
    let described = documents.clone();
    let tool_schemas = output_schemas.clone();
    globals.set(
        "__describe_tool",
        Func::from(move |name: String| {
            script_tool_by_name(&described, &name)
                .map(|tool| describe_tool(tool, &tool_schemas))
                .unwrap_or(Value::Null)
                .to_string()
        }),
    )?;
    globals.set(
        "__describe_namespace",
        Func::from(move |name: String| {
            let name = discovery_namespace(&documents, &name, registered_discovery);
            let tools: Vec<_> = documents
                .iter()
                .filter(|document| document.namespace == name)
                .map(|document| describe_tool(&document.tool, &output_schemas))
                .collect();
            if tools.is_empty() {
                "null".into()
            } else {
                json!({"name":name,"tools":tools}).to_string()
            }
        }),
    )?;
    Ok(())
}

// Replaying a journal must yield the same declarations, including ambiguous
// owner names. Live selectors can also see pending owners and renamed tools.
mod recorded_api {
    use super::*;
    enum McpToolPath<'a> {
        Mixed(&'a str),
        Scoped { server: &'a str, member: &'a str },
    }

    fn strip_mcp_prefix(name: &str) -> Option<&str> {
        let (prefix, rest) = name.split_at_checked("mcp__".len())?;
        prefix.eq_ignore_ascii_case("mcp__").then_some(rest)
    }

    fn mcp_tool_path<'a>(documents: &[SearchDocument], name: &'a str) -> Option<McpToolPath<'a>> {
        let name = name.trim();
        if let Some((head, rest)) = name.split_once(['.', '/']) {
            if head.eq_ignore_ascii_case("mcp") {
                return (rest.contains(['.', '/']) || rest.contains("__"))
                    .then_some(McpToolPath::Mixed(rest));
            }
            return Some(McpToolPath::Scoped {
                server: strip_mcp_prefix(head).unwrap_or(head),
                member: rest,
            });
        }
        let rest = strip_mcp_prefix(name).unwrap_or(name);
        if !rest.contains("__") {
            return None;
        }
        // A selector without the MCP prefix can still identify a server.
        (rest != name || mcp_api_servers(documents).any(|owner| has_mcp_server_prefix(rest, owner)))
            .then_some(McpToolPath::Mixed(rest))
    }

    fn scoped_mcp_api_tool<'a>(
        documents: &'a [SearchDocument],
        path: McpToolPath<'_>,
    ) -> Option<&'a SearchDocument> {
        let owners = mcp_api_servers(documents);
        let joined;
        let (server, member) = match path {
            McpToolPath::Scoped { server, member } => (server, member),
            McpToolPath::Mixed(path) => {
                joined = path.replace(['.', '/'], "__");
                // A joined path can also spell a registered server with an
                // embedded separator. Require an exact flat key at that boundary.
                if joined.contains("___")
                    || owners
                        .clone()
                        .filter(|owner| owner.contains("__"))
                        .any(|owner| has_mcp_server_prefix(&joined, owner))
                {
                    return None;
                }
                joined.split_once("__")?
            }
        };
        let owner = if let Some(exact) = owners.clone().find(|&owner| owner == server) {
            exact
        } else {
            let wanted = comparable_member(server);
            let mut folded = owners.filter(|owner| comparable_member(owner) == wanted);
            let owner = folded.next()?;
            // These spellings can hide the boundary in a dotted access.
            if owner.starts_with('_')
                || owner.ends_with('_')
                || owner.contains("__")
                || folded.any(|other| other != owner)
            {
                return None;
            }
            owner
        };

        // Use the registered namespace before considering the member's spelling.
        let namespace = format!("mcp__{owner}");
        let prefix = format!("{namespace}__");
        let member = member.replace(['.', '/'], "__");
        let members = documents
            .iter()
            .filter(|document| document.namespace == namespace)
            .filter_map(|document| Some((document.tool.name.strip_prefix(&prefix)?, document)));
        if let Some((_, document)) = members.clone().find(|(name, _)| *name == member) {
            return Some(document);
        }
        // A mixed spelling must not collapse a selected namespace and its
        // member into the name of an unrelated tool on the same server.
        let mut selected = members.collect::<Vec<_>>();
        let mut rest = member.as_str();
        while let Some((part, tail)) = rest.split_once("__") {
            let wanted = comparable_member(part);
            let parents = selected
                .iter()
                .filter_map(|&(name, _)| name.split_once("__").map(|(p, _)| p));
            let parent = if parents.clone().any(|p| p == part) {
                part
            } else {
                let mut matching = parents.filter(|p| comparable_member(p) == wanted);
                let Some(first) = matching.next() else { break };
                if matching.any(|p| p != first) {
                    return None;
                }
                first
            };
            selected.retain_mut(|(name, _)| {
                if let Some((prefix, suffix)) = name.split_once("__")
                    && prefix == parent
                {
                    *name = suffix;
                    true
                } else {
                    false
                }
            });
            rest = tail;
            if let Some((_, document)) = selected.iter().find(|(name, _)| *name == rest) {
                return Some(document);
            }
        }
        let wanted = comparable_member(rest);
        let mut folded = selected
            .into_iter()
            .filter(|(name, _)| comparable_member(name) == wanted);
        let (_, document) = folded.next()?;
        folded.next().is_none().then_some(document)
    }

    pub(super) fn render_api(
        documents: &[SearchDocument],
        output_schemas: &BTreeMap<String, Arc<Value>>,
        selectors: &[Value],
        registered_discovery: bool,
    ) -> String {
        let mut types = NamedTypes::new();
        let mut blocks = Vec::new();
        let mut headers = BTreeSet::new();

        for selector in selectors {
            let namespace = selector.get("namespace").and_then(Value::as_str);
            let Some(name) = namespace.or_else(|| selector.as_str()) else {
                blocks.push("// api() takes tool and namespace names or { namespace }".into());
                continue;
            };
            let wanted = api_name(name);
            let mcp_qualified = wanted.starts_with("mcp__");
            let matches_name = |candidate: &str| {
                let candidate = api_name(candidate);
                candidate == wanted
                    || (!mcp_qualified && candidate.strip_prefix("mcp__") == Some(wanted.as_str()))
            };
            let exact = namespace
                .is_none()
                .then(|| documents.iter().find(|document| document.tool.name == name))
                .flatten();
            let scoped_tool = if registered_discovery && namespace.is_none() && exact.is_none() {
                mcp_tool_path(documents, name).filter(|_| {
                    name.contains(['.', '/'])
                        || !documents
                            .iter()
                            .any(|document| matches_name(&document.namespace))
                })
            } else {
                None
            };
            let is_scoped_tool = scoped_tool.is_some();
            let (mut matches, is_namespace) = if let Some(document) = exact {
                (vec![document], false)
            } else if let Some(path) = scoped_tool {
                let matches = scoped_mcp_api_tool(documents, path).into_iter().collect();
                (matches, false)
            } else {
                let mut matches: Vec<_> = documents
                    .iter()
                    .filter(|document| document.namespace == name)
                    .collect();
                if matches.is_empty() {
                    matches = documents
                        .iter()
                        .filter(|document| matches_name(&document.namespace))
                        .collect();
                }
                let is_namespace = !matches.is_empty();
                (matches, is_namespace)
            };
            if matches.is_empty() && namespace.is_none() {
                matches = documents
                    .iter()
                    .filter(|document| {
                        !is_scoped_tool || (!mcp_qualified && document.namespace == "builtin")
                    })
                    .filter(|document| matches_name(&document.tool.name))
                    .collect();
                if matches.is_empty() && !mcp_qualified && !is_scoped_tool {
                    let suffix = format!("__{wanted}");
                    matches = documents
                        .iter()
                        .filter(|document| api_name(&document.tool.name).ends_with(&suffix))
                        .take(5)
                        .collect();
                }
            }
            if matches.is_empty() {
                blocks.push(format!("// no namespace or tool named {}", json!(name)));
                continue;
            }

            let start = types.len();
            let mut signatures = Vec::new();
            let mut length = 0;
            for document in &matches {
                let tool = &document.tool;
                let schema = output_schemas.get(&tool.name).map(Arc::as_ref);
                let callee = script_callee(&tool.name);
                let signature = tool_signature(tool, &callee, schema, Some(&mut types));
                length +=
                    signature.encode_utf16().count() + tool.description.encode_utf16().count();
                if is_namespace && length > 6000 {
                    break;
                }
                signatures.push((document, signature));
            }
            if signatures.len() != matches.len() {
                types.truncate(start);
                let namespace = &matches[0].namespace;
                let names = matches.iter().map(|document| document.tool.name.as_str());
                blocks.push(format!(
                    "// {namespace}\n{}",
                    names.collect::<Vec<_>>().join(", ")
                ));
                headers.insert(namespace);
                continue;
            }
            let mut lines = Vec::new();
            for (document, signature) in signatures {
                if document.namespace != "builtin" && headers.insert(&document.namespace) {
                    lines.push(format!("// {}", document.namespace));
                }
                for line in document
                    .tool
                    .description
                    .trim()
                    .lines()
                    .filter(|line| !line.trim().is_empty())
                {
                    lines.push(format!("// {}", line.replace("*/", "*\\/")));
                }
                lines.push(signature);
            }
            blocks.push(lines.join("\n"));
        }

        types
            .into_iter()
            .map(|(name, body)| format!("type {name} = {body};"))
            .chain(blocks)
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}

fn model_image_subject(arguments: &Value) -> String {
    let provider = arguments["provider"].as_str().unwrap_or_default();
    let model = arguments["id"].as_str().unwrap_or_default();
    format!("{provider}/{model}")
}

fn record_model_output(output: &Mutex<Output>, outcome: &Outcome, generates_images: bool) {
    let usage = ModelUsage::from_outcome(outcome);
    let generated_images = match outcome {
        Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. }
            if generates_images && !outcome.is_error() =>
        {
            data["output"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "image")
                .count()
        }
        _ => 0,
    };
    if usage.is_some() || generated_images != 0 {
        let mut output = output.lock().expect("codemode output");
        output.generated_images = output.generated_images.saturating_add(generated_images);
        if let Some(usage) = usage {
            ModelUsage::accumulate(&mut output.model_usage, usage);
        }
    }
}

fn nested_tool_value(name: &str, mut outcome: Outcome) -> Value {
    let projection = outcome.mcp_projection_field();
    let data = match &mut outcome {
        Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. } => data,
        _ => return tool_value(outcome),
    };
    if let Some(fields) = data.as_object_mut() {
        // The adapter marks the field it added for model projection.
        if let Some(field) = projection {
            fields.shift_remove(field);
        }
        // MCP call errors can carry recovery data.
        if name.starts_with("mcp__")
            && fields.get("content").is_some_and(Value::is_array)
            && fields.get("isError").and_then(Value::as_bool) == Some(true)
        {
            return json!({"ok":true,"value":data});
        }
    }
    tool_value(outcome)
}

fn tool_value(outcome: Outcome) -> Value {
    if outcome.is_error() {
        return json!({"ok":false,"error":outcome.tool_content()});
    }
    match outcome {
        Outcome::Succeeded(value)
        | Outcome::SucceededWithDetails { output: value, .. }
        | Outcome::TextResult {
            output: value,
            is_error: false,
            ..
        }
        | Outcome::TextResultWithStructuredContent {
            output: value,
            is_error: false,
            ..
        } => {
            json!({"ok":true,"value":value})
        }
        Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. } => {
            json!({"ok":true,"value":data})
        }
        outcome => json!({"ok":false,"error":outcome.tool_content()}),
    }
}
fn tool_namespace(name: &str) -> String {
    // Hosts without registration metadata provide only a flat tool name.
    if let Some(suffix) = name.trim_end().strip_prefix("mcp__") {
        let server = suffix.split_once("__").map_or(suffix, |(server, _)| server);
        format!("mcp__{}", server.replace('-', "_"))
    } else {
        "builtin".into()
    }
}

fn legacy_discovery_namespace(name: &str) -> String {
    let name = name.trim().replace('-', "_");
    if matches!(name.as_str(), "builtin" | "pi") {
        return "builtin".into();
    }
    let name = name.strip_prefix("mcp__").unwrap_or(&name);
    format!("mcp__{}", name.split("__").next().unwrap_or(name))
}

fn discovery_namespace(
    documents: &[SearchDocument],
    name: &str,
    registered_discovery: bool,
) -> String {
    if !registered_discovery {
        return legacy_discovery_namespace(name);
    }
    if documents.iter().any(|document| document.namespace == name) {
        return name.into();
    }
    let name = name.trim().replace('-', "_");
    if matches!(name.as_str(), "builtin" | "pi") {
        return "builtin".into();
    }
    if name.starts_with("mcp__") {
        name
    } else {
        format!("mcp__{name}")
    }
}
fn inline_declarations(tools: &[ToolSpec], mut budget: usize) -> String {
    let mut groups = BTreeMap::<String, Vec<(usize, usize)>>::new();
    let mut sections = Vec::new();
    for tool in tools.iter().filter(|tool| is_script_tool(&tool.name)) {
        let section = inline_declaration(tool);
        let cost = section.encode_utf16().count().div_ceil(4);
        groups
            .entry(tool_namespace(&tool.name))
            .or_default()
            .push((sections.len(), cost));
        sections.push(section);
    }

    let mut queues = groups
        .values()
        .map(|entries| {
            let mut ordered = entries.clone();
            ordered.sort_by_key(|&(_, cost)| cost);
            ordered.into_iter().peekable()
        })
        .collect::<Vec<_>>();
    let mut selected = vec![false; sections.len()];
    while !queues.is_empty() {
        queues.retain_mut(|queue| {
            let Some((index, cost)) = queue.next().filter(|&(_, cost)| cost <= budget) else {
                return false;
            };
            budget -= cost;
            selected[index] = true;
            queue.peek().is_some()
        });
    }

    let mut result = String::new();
    for &(index, _) in groups.values().flatten() {
        if selected[index] {
            result.push_str(&sections[index]);
            result.push('\n');
        }
    }
    result
}

fn api_name(name: &str) -> String {
    let name = name.trim().replace(['.', '/'], "__").to_ascii_lowercase();
    name.replace(
        |ch: char| !ch.is_ascii_alphanumeric() && ch != '_' && ch != '$',
        "_",
    )
}

enum McpToolPath<'a> {
    Mixed(&'a str),
    Scoped {
        server: &'a str,
        member: &'a str,
        grouped: bool,
    },
}

fn strip_mcp_prefix(name: &str) -> Option<&str> {
    let (prefix, rest) = name.split_at_checked("mcp__".len())?;
    prefix.eq_ignore_ascii_case("mcp__").then_some(rest)
}

fn mcp_tool_path<'a>(documents: &[SearchDocument], name: &'a str) -> Option<McpToolPath<'a>> {
    let name = name.trim();
    if let Some((head, rest)) = name.split_once(['.', '/']) {
        if head.eq_ignore_ascii_case("mcp") {
            if let Some((server, member)) = rest.split_once(['.', '/'])
                && !server.contains("__")
            {
                return Some(McpToolPath::Scoped {
                    server,
                    member,
                    grouped: true,
                });
            }
            return (rest.contains(['.', '/']) || rest.contains("__"))
                .then_some(McpToolPath::Mixed(rest));
        }
        return Some(McpToolPath::Scoped {
            server: strip_mcp_prefix(head).unwrap_or(head),
            member: rest,
            grouped: false,
        });
    }
    let rest = strip_mcp_prefix(name).unwrap_or(name);
    if !rest.contains("__") {
        return None;
    }
    // A selector without the MCP prefix can still identify a server.
    (rest != name || mcp_api_servers(documents).any(|owner| has_mcp_server_prefix(rest, owner)))
        .then_some(McpToolPath::Mixed(rest))
}

fn comparable_member(name: &str) -> String {
    name.to_lowercase()
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect()
}

fn mcp_api_servers(documents: &[SearchDocument]) -> impl Iterator<Item = &str> + Clone {
    documents
        .iter()
        .filter_map(|document| document.namespace.strip_prefix("mcp__"))
}

fn has_mcp_server_prefix(path: &str, owner: &str) -> bool {
    path.match_indices("__")
        .map(|(end, _)| end)
        .chain(std::iter::once(path.len()))
        .any(|end| {
            path[..end]
                .split("__")
                .map(comparable_member)
                .eq(owner.split("__").map(comparable_member))
        })
}

fn mcp_api_owner<'a>(
    owners: impl Iterator<Item = &'a str> + Clone,
    server: &str,
) -> Option<&'a str> {
    let bare = |owner: &'a str| owner.strip_prefix("mcp__").unwrap_or(owner);
    if let Some(exact) = owners.clone().find(|&owner| bare(owner) == server) {
        return Some(exact);
    }
    let wanted = comparable_member(server);
    let mut folded = owners.filter(|owner| comparable_member(bare(owner)) == wanted);
    let owner = folded.next()?;
    let name = bare(owner);
    // These spellings can hide the boundary in a dotted access.
    if name.starts_with('_')
        || name.ends_with('_')
        || name.contains("__")
        || folded.any(|other| other != owner)
    {
        return None;
    }
    Some(owner)
}

fn scoped_mcp_api_tool<'a>(
    documents: &'a [SearchDocument],
    original_names: &BTreeMap<String, String>,
    owner: &str,
    member: &str,
) -> Option<&'a SearchDocument> {
    let prefix = format!("{owner}__");
    let member = member.replace(['.', '/'], "__");
    let tools = documents
        .iter()
        .filter(|document| document.namespace == owner)
        .filter_map(|document| {
            let name = document.tool.name.as_str();
            let original = original_names.get(name).map(String::as_str);
            (name.starts_with(&prefix) || original.is_some_and(|name| name.starts_with(&prefix)))
                .then_some((name, original, document))
        });
    pi_rs_core::resolve_script_tool_member(owner, &member, tools)
        .ok()
        .flatten()
}

fn mixed_mcp_api_tool<'a>(
    documents: &'a [SearchDocument],
    original_names: &BTreeMap<String, String>,
    path: &str,
) -> Option<&'a SearchDocument> {
    let joined = path.replace(['.', '/'], "__");
    // A joined path can also spell a registered server with an
    // embedded separator. Require an exact flat key at that boundary.
    if joined.contains("___")
        || mcp_api_servers(documents)
            .filter(|owner| owner.contains("__"))
            .any(|owner| has_mcp_server_prefix(&joined, owner))
    {
        return None;
    }
    let (server, member) = joined.split_once("__")?;
    let owners = documents
        .iter()
        .map(|document| document.namespace.as_str())
        .filter(|owner| owner.starts_with("mcp__"));
    let owner = mcp_api_owner(owners, server)?;
    scoped_mcp_api_tool(documents, original_names, owner, member)
}

type NamedTypes = Vec<(String, String)>;

fn render_api(
    documents: &[SearchDocument],
    output_schemas: &BTreeMap<String, Arc<Value>>,
    selectors: &[Value],
    original_names: &BTreeMap<String, String>,
    tool_targets: &discovery::ApiToolTargets<'_>,
    record_name: &mut impl FnMut(&str),
) -> String {
    let mut types = NamedTypes::new();
    let mut blocks = Vec::new();
    let mut headers = BTreeSet::new();

    for selector in selectors {
        let namespace = selector.get("namespace").and_then(Value::as_str);
        let Some(name) = namespace.or_else(|| selector.as_str()) else {
            blocks.push("// api() takes tool and namespace names or { namespace }".into());
            continue;
        };
        let wanted = api_name(name);
        let mcp_qualified = wanted.starts_with("mcp__");
        let matches_name = |candidate: &str| {
            let candidate = api_name(candidate);
            candidate == wanted
                || (!mcp_qualified && candidate.strip_prefix("mcp__") == Some(wanted.as_str()))
        };
        // Keep the server candidates selected before waiting. A folded peer
        // may be the only server with declarations in the current catalog.
        let target = selector.as_str().and_then(|name| tool_targets.get(name));
        let in_scope = |document: &SearchDocument| match target {
            Some(discovery::ApiToolTarget::Owners { candidates, .. }) => {
                candidates.contains(document.namespace.as_str())
            }
            Some(discovery::ApiToolTarget::Scoped { owner, .. }) => owner
                .map_or(document.namespace == "builtin", |owner| {
                    owner == document.namespace.as_str()
                }),
            None => true,
        };
        // Namespace selectors were already resolved before waiting.
        let is_namespace = namespace.is_some();
        let explicit_owner = matches!(target, Some(discovery::ApiToolTarget::Scoped { .. }));
        let mixed_path = if is_namespace || explicit_owner {
            None
        } else {
            match mcp_tool_path(documents, name) {
                Some(McpToolPath::Mixed(path))
                    if name.contains(['.', '/'])
                        || !documents
                            .iter()
                            .any(|document| matches_name(&document.namespace)) =>
                {
                    Some(path)
                }
                _ => None,
            }
        };
        // A flat API selector can have more than one pending server/member
        // boundary. Their pre-wait owner set already excludes folded peers
        // at each exact boundary. Only discovery may list these candidates.
        let flat_pending = |document: &SearchDocument| {
            !name.contains(['.', '/'])
                && matches!(target, Some(discovery::ApiToolTarget::Owners { pending, .. })
                    if pending.contains(document.namespace.as_str()))
        };
        let is_scoped_tool = mixed_path.is_some() || explicit_owner;
        let mut matches: Vec<_> = if is_namespace {
            documents
                .iter()
                .filter(|document| document.namespace == name)
                .collect()
        } else {
            documents
                .iter()
                .find(|document| in_scope(document) && document.tool.name == name)
                .into_iter()
                .collect()
        };
        if matches.is_empty() {
            let document = match target {
                Some(discovery::ApiToolTarget::Scoped {
                    owner: Some(owner),
                    member,
                }) => scoped_mcp_api_tool(documents, original_names, owner, member),
                _ => {
                    mixed_path.and_then(|path| mixed_mcp_api_tool(documents, original_names, path))
                }
            };
            if let Some(document) = document.filter(|document| in_scope(document)) {
                matches.push(document);
            }
        }
        if matches.is_empty() && !is_namespace {
            matches = documents
                .iter()
                .filter(|document| {
                    in_scope(document)
                        && (!is_scoped_tool
                            || flat_pending(document)
                            || (!mcp_qualified && document.namespace == "builtin"))
                })
                .filter(|document| matches_name(&document.tool.name))
                .collect();
            if matches.is_empty() && !mcp_qualified && !is_scoped_tool {
                let suffix = format!("__{wanted}");
                matches = documents
                    .iter()
                    .filter(|document| {
                        in_scope(document) && api_name(&document.tool.name).ends_with(&suffix)
                    })
                    .take(5)
                    .collect();
            }
        }
        if matches.is_empty() {
            blocks.push(format!("// no namespace or tool named {}", json!(name)));
            continue;
        }

        // Both the signatures and the large-namespace index expose every matched name.
        for document in &matches {
            record_name(&document.tool.name);
        }
        let start = types.len();
        let mut signatures = Vec::new();
        let mut length = 0;
        for document in &matches {
            let tool = &document.tool;
            let schema = output_schemas.get(&tool.name).map(Arc::as_ref);
            let callee = script_callee(&tool.name);
            let signature = tool_signature(tool, &callee, schema, Some(&mut types));
            length += signature.encode_utf16().count() + tool.description.encode_utf16().count();
            if is_namespace && length > 6000 {
                break;
            }
            signatures.push((document, signature));
        }
        if signatures.len() != matches.len() {
            types.truncate(start);
            let namespace = &matches[0].namespace;
            let names = matches.iter().map(|document| document.tool.name.as_str());
            blocks.push(format!(
                "// {namespace}\n{}",
                names.collect::<Vec<_>>().join(", ")
            ));
            headers.insert(namespace);
            continue;
        }
        let mut lines = Vec::new();
        for (document, signature) in signatures {
            if document.namespace != "builtin" && headers.insert(&document.namespace) {
                lines.push(format!("// {}", document.namespace));
            }
            for line in document
                .tool
                .description
                .trim()
                .lines()
                .filter(|line| !line.trim().is_empty())
            {
                lines.push(format!("// {}", line.replace("*/", "*\\/")));
            }
            lines.push(signature);
        }
        blocks.push(lines.join("\n"));
    }

    types
        .into_iter()
        .map(|(name, body)| format!("type {name} = {body};"))
        .chain(blocks)
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn script_tool_by_name<'a>(documents: &'a [SearchDocument], name: &str) -> Option<&'a ToolSpec> {
    let tools = documents.iter().map(|document| &document.tool);
    if let Some(tool) = tools.clone().find(|tool| tool.name == name) {
        return Some(tool);
    }

    let mut aliases = tools.filter(|tool| script_alias_bytes(&tool.name).eq(name.bytes()));
    let tool = aliases.next()?;
    aliases.next().is_none().then_some(tool)
}

fn script_alias_bytes(name: &str) -> impl Iterator<Item = u8> + '_ {
    // Match the bootstrap's ASCII allowlist on JavaScript's UTF-16 code units.
    name.encode_utf16().map(|unit| match u8::try_from(unit) {
        Ok(byte) if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$') => byte,
        _ => b'_',
    })
}

fn script_callee(name: &str) -> String {
    if typescript_identifier(name) {
        format!("tools.{name}")
    } else {
        format!("tools[{}]", json!(name))
    }
}

fn describe_tool(tool: &ToolSpec, schemas: &BTreeMap<String, Arc<Value>>) -> Value {
    let output = schemas.get(&tool.name).map(Arc::as_ref);
    let signature = tool_signature(tool, &script_callee(&tool.name), output, None);
    json!({
        "name": tool.name,
        "description": tool.description,
        "declaration": format!("{}\n{signature}", tool.description),
    })
}

fn inline_declaration(tool: &ToolSpec) -> String {
    format!(
        "{}\n{}",
        tool.description,
        tool_signature(tool, &script_callee(&tool.name), None, None)
    )
}

fn tool_signature(
    tool: &ToolSpec,
    callee: &str,
    output_schema: Option<&Value>,
    named: Option<&mut NamedTypes>,
) -> String {
    let output = output_schema.map_or_else(
        || "unknown".into(),
        |schema| render_type(schema, true, named),
    );
    format!(
        "{callee}(args: {}): Promise<{output}>;",
        typescript(&tool.parameters),
    )
}

fn typescript(schema: &Value) -> String {
    render_type(schema, false, None)
}

fn render_type(schema: &Value, output: bool, named: Option<&mut NamedTypes>) -> String {
    let mut renderer = SchemaRenderer {
        root: schema,
        resolving: BTreeSet::new(),
        text: String::new(),
        units: 0,
        output,
        named,
    };
    let existing = renderer.named.as_ref().map_or(0, |names| names.len());
    match renderer.write_type(schema, 0, false) {
        Some(()) => renderer.text,
        None => {
            if let Some(names) = renderer.named {
                names.truncate(existing);
            }
            "unknown".into()
        }
    }
}

struct SchemaRenderer<'a> {
    root: &'a Value,
    resolving: BTreeSet<*const Value>,
    text: String,
    units: usize,
    output: bool,
    named: Option<&'a mut NamedTypes>,
}

fn typescript_identifier(name: &str) -> bool {
    let mut chars = name.bytes();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || matches!(c, b'_' | b'$'))
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$'))
}

fn output_alias_identifier(name: &str) -> bool {
    // TypeScript type keywords and reserved words are invalid or unsafe as
    // bindings. The generic names are used by the generated declarations.
    const RESERVED: &str = "Array Promise Record
        any bigint boolean intrinsic never number object string symbol undefined unknown
        await break case catch class const continue debugger default delete do else
        enum export extends false finally for function if implements import in instanceof
        interface let new null package private protected public return static super
        switch this throw true try typeof var void while with yield";
    typescript_identifier(name) && !RESERVED.split_ascii_whitespace().any(|word| word == name)
}

/// Detect unions and intersections outside nested types, literals and field notes.
fn has_type_operator(ty: &str, operators: &[u8]) -> bool {
    let mut depth = 0;
    let mut bytes = ty.bytes().peekable();
    while let Some(byte) = bytes.next() {
        match byte {
            b'"' => {
                while let Some(byte) = bytes.next() {
                    match byte {
                        b'\\' => {
                            bytes.next();
                        }
                        b'"' => break,
                        _ => {}
                    }
                }
            }
            b'/' if bytes.next_if_eq(&b'*').is_some() => {
                while let Some(byte) = bytes.next() {
                    if byte == b'*' && bytes.next_if_eq(&b'/').is_some() {
                        break;
                    }
                }
            }
            b'{' | b'(' | b'[' | b'<' => depth += 1,
            b'}' | b')' | b']' | b'>' => depth -= 1,
            byte if depth == 0 && operators.contains(&byte) => return true,
            _ => {}
        }
    }
    false
}

impl SchemaRenderer<'_> {
    fn write(&mut self, text: &str) -> Option<()> {
        self.units += text.encode_utf16().count();
        if self.units > 16_000 {
            return None;
        }
        self.text.push_str(text);
        Some(())
    }

    fn write_type(&mut self, schema: &Value, depth: usize, composed: bool) -> Option<()> {
        let kind = schema["type"].as_str();
        if let Some(target) = schema["$ref"]
            .as_str()
            .and_then(|reference| crate::schema_ref::resolve(self.root, reference))
        {
            let pointer = std::ptr::from_ref(target);
            if self.resolving.len() < 32 && self.resolving.insert(pointer) {
                if self.output {
                    let mut terms = Vec::new();
                    let result = self.collect_conjunct(&mut terms, |renderer| {
                        renderer.write_type(target, depth, true)
                    });
                    self.resolving.remove(&pointer);
                    result?;
                    return self.write_output_type(schema, depth, true, terms);
                }

                let has_sibling_type = matches!(
                    kind,
                    Some("string" | "number" | "integer" | "boolean" | "array" | "object")
                );
                let initial_bytes = self.text.len();
                let initial_units = self.units;
                if has_sibling_type {
                    self.write("(")?;
                }
                let target_start = self.text.len();
                let result = self.write_type(target, depth, false);
                self.resolving.remove(&pointer);
                result?;
                if has_sibling_type {
                    if &self.text[target_start..] == "unknown" {
                        self.text.truncate(initial_bytes);
                        self.units = initial_units;
                        return self.write_type_kind(schema, kind, depth, false);
                    }
                    self.write(" & ")?;
                    self.write_type_kind(schema, kind, depth, false)?;
                    self.write(")")?;
                }
                return Some(());
            }
        }
        if self.output {
            self.write_output_type(schema, depth, composed, Vec::new())
        } else {
            self.write_type_kind(schema, kind, depth, false)
        }
    }

    fn write_output_type(
        &mut self,
        schema: &Value,
        depth: usize,
        mut composed: bool,
        mut terms: Vec<String>,
    ) -> Option<()> {
        if let Some(value) = schema.get("const") {
            self.collect_conjunct(&mut terms, |renderer| renderer.write(&value.to_string()))?;
        }
        if let Some(values) = schema["enum"].as_array() {
            self.collect_conjunct(&mut terms, |renderer| {
                renderer.write_union(values, |renderer, value| renderer.write(&value.to_string()))
            })?;
        }
        for keyword in ["anyOf", "oneOf"] {
            if let Some(variants) = schema[keyword].as_array() {
                composed = true;
                self.collect_conjunct(&mut terms, |renderer| {
                    renderer.write_union(variants, |renderer, variant| {
                        renderer.write_type(variant, depth, true)
                    })
                })?;
            }
        }
        if let Some(parts) = schema["allOf"].as_array() {
            composed = true;
            for part in parts {
                self.collect_conjunct(&mut terms, |renderer| {
                    renderer.write_type(part, depth, true)
                })?;
            }
        }

        if terms.is_empty() {
            return self.write_output_shape(schema, depth, composed);
        }
        self.collect_conjunct(&mut terms, |renderer| {
            renderer.write_output_shape(schema, depth, true)
        })?;
        self.write_intersection(terms)
    }

    fn write_output_shape(&mut self, schema: &Value, depth: usize, composed: bool) -> Option<()> {
        let has_items = schema.get("items").is_some();
        if let Some(kinds) = schema["type"].as_array() {
            let constrains_array_items = has_items && kinds.iter().any(|kind| kind == "array");
            return self.write_union(kinds, |renderer, kind| {
                if constrains_array_items && kind == "object" {
                    renderer.write_json_object(schema, depth, composed)
                } else {
                    renderer.write_type_kind(schema, kind.as_str(), depth, composed)
                }
            });
        }
        if schema.get("type").is_none() {
            let has_object_keywords = schema["properties"].is_object()
                || schema["required"]
                    .as_array()
                    .is_some_and(|names| names.iter().any(Value::is_string))
                || schema.get("additionalProperties").is_some();
            if has_object_keywords || has_items {
                if !composed {
                    return if has_object_keywords {
                        self.write_object(schema, depth, false)
                    } else {
                        self.write_array(schema, depth, false)
                    };
                }

                // Object and array keywords apply independently. Keep the other
                // JSON kinds available to the surrounding composition.
                if has_object_keywords && has_items {
                    self.write_json_object(schema, depth, true)?;
                } else if has_object_keywords {
                    self.write_object(schema, depth, true)?;
                } else {
                    self.write("Record<string, unknown>")?;
                }
                self.write(" | null | boolean | number | string | ")?;
                return if has_items {
                    self.write_array(schema, depth, true)
                } else {
                    self.write("unknown[]")
                };
            }
        }
        self.write_type_kind(schema, schema["type"].as_str(), depth, composed)
    }

    fn write_json_object(&mut self, schema: &Value, depth: usize, composed: bool) -> Option<()> {
        // TypeScript's object and structural field types can also admit arrays.
        self.write_object(schema, depth, composed)?;
        self.write(" & Record<string, unknown>")
    }

    fn write_union(
        &mut self,
        variants: &[Value],
        mut render: impl FnMut(&mut Self, &Value) -> Option<()>,
    ) -> Option<()> {
        let existing = self.named.as_ref().map_or(0, |names| names.len());
        let start = self.text.len();
        let mut rendered = Vec::new();
        for variant in variants {
            render(self, variant)?;
            let variant = self.text.split_off(start);
            if variant == "unknown" {
                if let Some(names) = self.named.as_deref_mut() {
                    names.truncate(existing);
                }
                return self.write("unknown");
            }
            if !rendered.contains(&variant) {
                rendered.push(variant);
            }
        }
        if rendered.is_empty() {
            return self.write("never");
        }
        for (index, variant) in rendered.into_iter().enumerate() {
            if index != 0 {
                self.write(" | ")?;
            }
            // The variant was already charged when it was rendered.
            self.text.push_str(&variant);
        }
        Some(())
    }

    fn collect_conjunct(
        &mut self,
        terms: &mut Vec<String>,
        render: impl FnOnce(&mut Self) -> Option<()>,
    ) -> Option<()> {
        let start = self.text.len();
        render(self)?;
        let term = self.text.split_off(start);
        if term != "unknown" {
            terms.push(term);
        }
        Some(())
    }

    fn write_intersection(&mut self, terms: Vec<String>) -> Option<()> {
        let multiple = terms.len() > 1;
        for (index, term) in terms.into_iter().enumerate() {
            if index != 0 {
                self.write(" & ")?;
            }
            let group = multiple && has_type_operator(&term, b"|");
            if group {
                self.write("(")?;
            }
            // The term was already charged when it was rendered.
            self.text.push_str(&term);
            if group {
                self.write(")")?;
            }
        }
        Some(())
    }

    fn write_type_kind(
        &mut self,
        schema: &Value,
        kind: Option<&str>,
        depth: usize,
        composed: bool,
    ) -> Option<()> {
        match kind {
            Some("string") => self.write("string"),
            Some("number" | "integer") => self.write("number"),
            Some("boolean") => self.write("boolean"),
            Some("null") if self.output => self.write("null"),
            Some("array") => self.write_array(schema, depth, composed),
            Some("object") => self.write_object(schema, depth, composed),
            _ if schema == &Value::Bool(false) => self.write("never"),
            _ => self.write("unknown"),
        }
    }

    fn write_array(&mut self, schema: &Value, depth: usize, composed: bool) -> Option<()> {
        let start = self.text.len();
        self.write_type(&schema["items"], depth, composed)?;
        if self.output && has_type_operator(&self.text[start..], b"|&") {
            self.group_type(start)?;
        }
        self.write("[]")
    }

    fn group_type(&mut self, start: usize) -> Option<()> {
        self.units += 1;
        self.write(")")?;
        self.text.insert(start, '(');
        Some(())
    }

    fn write_property_name(&mut self, name: &str) -> Option<()> {
        if self.output && typescript_identifier(name) {
            self.write(name)
        } else {
            self.write(&serde_json::to_string(name).unwrap())
        }
    }

    fn write_object(&mut self, schema: &Value, depth: usize, composed: bool) -> Option<()> {
        let properties = schema["properties"].as_object();
        let required = schema["required"].as_array();
        let additional = &schema["additionalProperties"];
        let output = self.output;
        let mut undeclared_required = required
            .iter()
            .flat_map(|fields| fields.iter())
            .filter_map(Value::as_str)
            .filter(|name| output && properties.is_none_or(|fields| !fields.contains_key(*name)))
            .peekable();
        if self.output
            && properties.is_none_or(|fields| fields.is_empty())
            && undeclared_required.peek().is_none()
        {
            if additional.is_object() {
                self.write("Record<string, ")?;
                self.write_type(additional, depth + 1, composed)?;
                return self.write(">");
            }
            return self.write(
                if properties.is_some() && additional != &Value::Bool(true) {
                    "{}"
                } else {
                    "object"
                },
            );
        }
        let start = self.text.len();
        let typed_additional = self.output && additional.is_object();
        let mut fixed_types = Vec::new();
        self.write("{ ")?;
        let fields_start = self.text.len();
        if let Some(properties) = properties {
            for (index, (name, field)) in properties.iter().enumerate() {
                if index != 0 {
                    self.write("; ")?;
                }
                self.write_property_name(name)?;
                let name_is_required =
                    required.is_some_and(|names| names.iter().any(|value| value == name));
                self.write(if name_is_required { ": " } else { "?: " })?;
                let field_start = self.text.len();
                self.write_type(field, depth + 1, composed)?;
                if typed_additional {
                    let ty = &self.text[field_start..];
                    if !fixed_types.iter().any(|existing| existing == ty) {
                        fixed_types.push(ty.to_owned());
                    }
                }
                if self.output
                    && let Some(description) = field["description"].as_str()
                {
                    let note = description.split_whitespace().collect::<Vec<_>>().join(" ");
                    let note = note.strip_suffix('.').unwrap_or(&note);
                    if !note.is_empty() {
                        self.write(&format!(" /* {} */", note.replace("*/", "*\\/")))?;
                    }
                }
            }
        }
        for name in undeclared_required {
            if self.text.len() > fields_start {
                self.write("; ")?;
            }
            self.write_property_name(name)?;
            self.write(": ")?;
            self.write_type(additional, depth + 1, composed)?;
        }
        if typed_additional {
            // A string index also covers the fixed keys. Widen its value type so
            // their exact property types and absent keys remain assignable.
            self.write("; [key: string]: ")?;
            if fixed_types.iter().any(|ty| ty == "unknown") {
                self.write("unknown")?;
            } else {
                let index_start = self.text.len();
                self.write_type(additional, depth + 1, composed)?;
                let index_type = &self.text[index_start..];
                if index_type != "unknown" {
                    fixed_types.retain(|ty| ty != index_type);
                    for ty in fixed_types {
                        self.write(" | ")?;
                        self.write(&ty)?;
                    }
                    self.write(" | undefined")?;
                }
            }
        }
        self.write(" }")?;
        if let (true, Some(title), Some(named)) = (
            depth > 0
                && schema["properties"]
                    .as_object()
                    .is_some_and(|fields| !fields.is_empty()),
            schema["title"]
                .as_str()
                .filter(|name| output_alias_identifier(name)),
            self.named.as_deref_mut(),
        ) {
            let body = &self.text[start..];
            // Rust catalogs own separate JSON values for shared MCP content. Compare the
            // rendered bodies so matching types can share an alias across tools.
            if let Some((_, existing)) = named.iter().find(|(name, _)| name == title) {
                if existing != body {
                    return Some(());
                }
            } else {
                named.push((title.to_owned(), body.to_owned()));
            }
            self.text.truncate(start);
            self.write(title)?;
        }
        Some(())
    }
}

pub use pi_rs_core::pi_session::wire::{ModelCost, ModelUsage};

#[derive(Default)]
struct Output {
    items: Vec<Item>,
    console: Vec<String>,
    utf16_units: usize,
    calls: usize,
    limit_exceeded: bool,
    model_usage: Option<ModelUsage>,
    generated_images: usize,
    saved_images: std::collections::BTreeMap<String, std::result::Result<String, String>>,
}
enum Item {
    Text(String),
    Image {
        mime: String,
        data: String,
        path: std::result::Result<String, String>,
    },
}
struct FormattedOutput {
    value: Value,
    transcript: Option<tempfile::NamedTempFile>,
}
struct Publication {
    value: Value,
    transcript: Option<std::path::PathBuf>,
}
impl Publication {
    fn commit_if_active(&mut self, cancellation: &pi_rs_core::CancellationToken) -> bool {
        if cancellation.is_cancelled() {
            return false;
        }
        self.transcript.take();
        true
    }
}
impl Drop for Publication {
    fn drop(&mut self) {
        if let Some(path) = self.transcript.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}
async fn format_output(
    permit: WorkerPermit,
    cancellation: &pi_rs_core::CancellationToken,
    format: impl FnOnce() -> Option<FormattedOutput> + Send + 'static,
) -> Result<Option<FormattedOutput>, tokio::task::JoinError> {
    if cancellation.is_cancelled() {
        return Ok(None);
    }
    let formatter_cancel = cancellation.clone();
    let (ready, formatter_ready) = tokio::sync::oneshot::channel();
    let (start, formatter_start) = tokio::sync::oneshot::channel();
    let mut formatter = tokio::task::spawn_blocking(move || {
        ready.send(()).ok()?;
        let _permit = formatter_start.blocking_recv().ok()?;
        if formatter_cancel.is_cancelled() {
            return None;
        }
        format()
    });
    // Hold the permit here until the blocking job is ready. Cancellation can
    // release a queued slot immediately, while an active formatter owns its
    // permit until it exits and drops any unpublished transcript.
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => {}
        output = async {
            if formatter_ready.await.is_ok() {
                let _ = start.send(permit);
            }
            (&mut formatter).await
        } => return output,
    }
    formatter.abort();
    Ok(None)
}
impl FormattedOutput {
    #[cfg(test)]
    fn deliver(self) -> Value {
        let mut publication = self.publish();
        assert!(publication.commit_if_active(&pi_rs_core::CancellationToken::new()));
        std::mem::take(&mut publication.value)
    }
    fn publish(mut self) -> Publication {
        let mut transcript = None;
        if let Some(file) = self.transcript.take() {
            match file.keep() {
                Ok((file, path)) => {
                    drop(file);
                    transcript = Some(path);
                }
                Err(error) => {
                    let old = self.value["full_output_path"].as_str().unwrap_or_default();
                    let replacement = format!("Could not save the full output: {}", error.error);
                    if let Some(text) = self.value["content"][0]["text"].as_str() {
                        self.value["content"][0]["text"] =
                            json!(text.replace(&format!("Full output: {old}"), &replacement));
                    }
                    self.value["full_output_path"] = Value::Null;
                }
            }
        }
        Publication {
            value: self.value,
            transcript,
        }
    }
}

fn visit_chunks(
    mut value: &str,
    cancellation: &pi_rs_core::CancellationToken,
    mut visit: impl FnMut(&str),
) {
    while !value.is_empty() && !cancellation.is_cancelled() {
        let mut end = value.len().min(64 * 1024);
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        visit(&value[..end]);
        value = &value[end..];
    }
}
fn utf16_prefix_bytes(chars: impl Iterator<Item = char>, mut units: usize) -> usize {
    chars
        .take_while(|character| {
            let Some(remaining) = units.checked_sub(character.len_utf16()) else {
                return false;
            };
            units = remaining;
            true
        })
        .map(char::len_utf8)
        .sum()
}

impl Output {
    fn unshown_images_note(&self) -> Option<String> {
        let count = self.generated_images;
        if count == 0
            || self
                .items
                .iter()
                .any(|item| matches!(item, Item::Image { .. }))
        {
            return None;
        }
        let suffix = if count == 1 { "" } else { "s" };
        Some(format!(
            "Note: models.generateImages() returned {count} image{suffix} that the script did not show. Show each image block of result.output with image(block)."
        ))
    }

    fn header(success: bool, elapsed: Duration) -> String {
        format!(
            "Script {}\nWall time: {:.3}s\n",
            if success { "completed" } else { "failed" },
            elapsed.as_secs_f64()
        )
    }

    fn image_label(path: &Result<String, String>) -> String {
        match path {
            Ok(path) => format!("Image saved to {path}"),
            Err(error) => format!("Image could not be saved: {error}"),
        }
    }

    fn inline_image_label(path: &Result<String, String>, budget: &mut usize) -> Option<Value> {
        let label = json!({"type":"text","text":Self::image_label(path)});
        *budget = budget.checked_sub(label.to_string().len() + 1)?;
        Some(label)
    }

    fn append_image_omissions(content: &mut Vec<Value>, omitted: usize, omitted_locations: usize) {
        if omitted != 0 {
            content.push(json!({"type":"text","text":format!("{omitted} image(s) omitted from inline output because of the result size limit. Image locations and save errors are included in the text output.")}));
        }
        if omitted_locations != 0 {
            content.push(json!({"type":"text","text":format!("{omitted_locations} image(s) and their locations omitted from inline output because of the result size limit.")}));
        }
    }

    // With a header, visit the native transcript. Without one, visit the text
    // charged to the preview budget, joining text groups across images once.
    fn visit_report(&self, header: Option<&str>, error: Option<&str>, mut visit: impl FnMut(&str)) {
        struct State {
            has_text: bool,
            after_image: bool,
            ends_newline: bool,
            transcript: bool,
        }
        fn block(state: &mut State, visit: &mut impl FnMut(&str), parts: &[&str]) {
            let first = parts.iter().find(|s| !s.is_empty()).copied().unwrap_or("");
            if state.has_text
                && (state.after_image
                    || (!state.ends_newline && (!state.transcript || !first.starts_with('\n'))))
            {
                visit("\n");
                if !state.after_image {
                    state.ends_newline = true;
                }
            }
            for part in parts {
                visit(part);
            }
            if let Some(last) = parts.iter().rev().find(|s| !s.is_empty()) {
                state.ends_newline = last.ends_with('\n');
            } else if state.after_image || !state.has_text {
                state.ends_newline = !state.transcript;
            }
            state.has_text = true;
            state.after_image = false;
        }
        let mut state = State {
            has_text: false,
            after_image: false,
            ends_newline: false,
            transcript: header.is_some(),
        };
        if let Some(header) = header {
            block(&mut state, &mut visit, &[header]);
        }
        let count = self
            .items
            .iter()
            .filter(|item| matches!(item, Item::Text(_)))
            .count();
        let mut index = 0;
        for item in &self.items {
            match item {
                Item::Text(text) => {
                    index += 1;
                    let label = if count > 1 {
                        format!("==> text {index}/{count} <==\n")
                    } else {
                        String::new()
                    };
                    block(&mut state, &mut visit, &[&label, text]);
                }
                Item::Image { path, .. } => {
                    if state.transcript {
                        block(&mut state, &mut visit, &[&Self::image_label(path)]);
                    }
                    state.after_image = true;
                }
            }
        }
        if !self.console.is_empty() {
            let mut parts = Vec::with_capacity(self.console.len().saturating_mul(2) + 1);
            parts.push("<console_output>\n");
            for (index, line) in self.console.iter().enumerate() {
                if index != 0 {
                    parts.push("\n");
                }
                parts.push(line);
            }
            parts.push("\n</console_output>");
            block(&mut state, &mut visit, &parts);
        }
        if let Some(error) = error {
            block(&mut state, &mut visit, &["Script error: ", error]);
        }
        if let Some(note) = self.unshown_images_note() {
            block(&mut state, &mut visit, &[&note]);
        }
    }

    fn spill_report(
        &self,
        header: &str,
        error: Option<&str>,
        cancellation: &pi_rs_core::CancellationToken,
    ) -> (String, Option<String>, Option<tempfile::NamedTempFile>) {
        let mut file = tempfile::Builder::new()
            .prefix("pi-output-")
            .suffix(".txt")
            .tempfile();
        if file.is_ok() {
            self.visit_report(Some(header), error, |part| {
                visit_chunks(part, cancellation, |part| {
                    if let Ok(output) = &mut file
                        && let Err(error) = output.write_all(part.as_bytes())
                    {
                        file = Err(error);
                    }
                });
            });
        }
        match file {
            Ok(file) => {
                let path = file.path().to_string_lossy().into_owned();
                (format!("Full output: {path}"), Some(path), Some(file))
            }
            Err(error) => (
                format!("Could not save the full output: {error}"),
                None,
                None,
            ),
        }
    }

    fn finish_truncated(
        &self,
        success: bool,
        elapsed: Duration,
        error: Option<&str>,
        maximum: usize,
        units: usize,
        cancellation: &pi_rs_core::CancellationToken,
    ) -> Option<FormattedOutput> {
        let mut head = String::new();
        let mut tail = String::new();
        let mut offset = 0usize;
        let mut newlines = 0usize;
        let head_limit = maximum / 2;
        let tail_start = units - (maximum - head_limit);
        self.visit_report(None, error, |part| {
            visit_chunks(part, cancellation, |part| {
                let part_units = part.encode_utf16().count();
                let end = offset + part_units;
                if end <= head_limit {
                    head.push_str(part);
                } else if offset < head_limit {
                    let bytes = utf16_prefix_bytes(part.chars(), head_limit - offset);
                    head.push_str(&part[..bytes]);
                }
                if offset >= tail_start {
                    tail.push_str(part);
                } else if end > tail_start {
                    let bytes = utf16_prefix_bytes(part.chars().rev(), end - tail_start);
                    tail.push_str(&part[part.len() - bytes..]);
                }
                offset = end;
                newlines += part.bytes().filter(|byte| *byte == b'\n').count();
            })
        });
        let header = Self::header(success, elapsed);
        let (location, path, transcript) = self.spill_report(&header, error, cancellation);
        if cancellation.is_cancelled() {
            return None;
        }
        let lines = newlines + 1;
        let report = format!(
            "{header}Warning: truncated output (original token count: {})\nTotal output lines: {lines}\n\n{head}…{} tokens truncated…{tail}\n\n[{location}]",
            units.div_ceil(4),
            (units - maximum).div_ceil(4)
        );
        let text_block = json!({"type":"text","text":report});
        let mut omitted_locations = 0;
        let mut label_budget = MAX_INLINE_IMAGE_LABEL_BYTES;
        let images = self
            .items
            .iter()
            .filter_map(|item| {
                let Item::Image { mime, data, path } = item else {
                    return None;
                };
                let label = Self::inline_image_label(path, &mut label_budget);
                omitted_locations += usize::from(label.is_none());
                label.map(|label| (mime, data, label))
            })
            .collect::<Vec<_>>();
        let label_size = MAX_INLINE_IMAGE_LABEL_BYTES - label_budget;
        let mut budget = MAX_INLINE_BYTES
            .saturating_sub(text_block.to_string().len())
            .saturating_sub(label_size);
        let mut content = vec![text_block];
        let mut omitted = 0;
        for (mime, data, label) in images {
            content.push(label);
            // Image data is validated base64 (ASCII), so JSON adds no escaping.
            let size = json!({"type":"image","mimeType":mime,"data":""})
                .to_string()
                .len()
                .saturating_add(data.len() + 1);
            if size > budget {
                omitted += 1;
            } else {
                budget -= size;
                content.push(json!({"type":"image","mimeType":mime,"data":data}));
            }
        }
        Self::append_image_omissions(&mut content, omitted, omitted_locations);
        let mut result = json!({"content":content,"isError":!success,"full_output_path":path,"wall_time_seconds":elapsed.as_secs_f64()});
        if let Some(usage) = &self.model_usage {
            result["usage"] = json!(usage);
        }
        Some(FormattedOutput {
            value: result,
            transcript,
        })
    }
    fn emit(&mut self, kind: &str, value: String, mime: &str) -> Result<(), String> {
        self.calls += 1;
        // UTF-8 needs at most three bytes per UTF-16 code unit, so the
        // character cap still bounds retained output even for non-ASCII text.
        self.utf16_units = self
            .utf16_units
            .saturating_add(value.encode_utf16().count());
        if self.calls > MAX_ITEMS || self.utf16_units > MAX_OUTPUT {
            self.limit_exceeded = true;
            return Err("Script output limit exceeded".into());
        }
        match kind {
            "text" => self.items.push(Item::Text(value)),
            "console" => self.console.push(value),
            "image" => {
                let suffix = match mime {
                    "image/png" => ".png",
                    "image/jpeg" => ".jpg",
                    "image/gif" => ".gif",
                    "image/webp" => ".webp",
                    _ => return Err("Unsupported image type".into()),
                };
                let data = value.as_str();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .map_err(|_| "Invalid image data".to_owned())?;
                let valid = match mime {
                    "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
                    "image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
                    "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
                    "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
                    _ => false,
                };
                if !valid {
                    return Err("Image data does not match its MIME type".into());
                }
                let path = self
                    .saved_images
                    .entry(data.to_owned())
                    .or_insert_with(|| {
                        save_output("pi-image-", suffix, &bytes).map_err(|error| error.to_string())
                    })
                    .clone();
                self.items.push(Item::Image {
                    mime: mime.into(),
                    data: data.into(),
                    path,
                });
            }
            _ => return Err("Unknown output kind".into()),
        }
        Ok(())
    }
    fn finish(
        &self,
        success: bool,
        elapsed: Duration,
        error: Option<&str>,
        tokens: usize,
        cancellation: &pi_rs_core::CancellationToken,
    ) -> Option<FormattedOutput> {
        let maximum = tokens.saturating_mul(4).min(MAX_PREVIEW_UNITS);
        let mut units = 0usize;
        self.visit_report(None, error, |part| {
            visit_chunks(part, cancellation, |chunk| {
                units = units.saturating_add(chunk.encode_utf16().count())
            })
        });
        if cancellation.is_cancelled() {
            return None;
        }
        if units > maximum {
            return self.finish_truncated(success, elapsed, error, maximum, units, cancellation);
        }
        let header = Self::header(success, elapsed);
        let mut content = vec![json!({"type":"text","text":header})];
        let text_count = self
            .items
            .iter()
            .filter(|item| matches!(item, Item::Text(_)))
            .count();
        let mut label_budget = MAX_INLINE_IMAGE_LABEL_BYTES;
        let mut omitted_locations = 0;
        let mut index = 0;
        for item in &self.items {
            match item {
                Item::Text(text) => {
                    index += 1;
                    let text = if text_count > 1 {
                        format!("==> text {index}/{text_count} <==\n{text}")
                    } else {
                        text.clone()
                    };
                    content.push(json!({"type":"text","text":text}));
                }
                Item::Image { mime, data, path } => {
                    if let Some(label) = Self::inline_image_label(path, &mut label_budget) {
                        content.push(label);
                        content.push(json!({"type":"image","mimeType":mime,"data":data}));
                    } else {
                        omitted_locations += 1;
                    }
                }
            }
        }
        if !self.console.is_empty() {
            content.push(json!({"type":"text","text":format!("<console_output>\n{}\n</console_output>", self.console.join("\n"))}));
        }
        if let Some(error) = error {
            content.push(json!({"type":"text","text":format!("Script error: {error}")}));
        }
        if let Some(note) = self.unshown_images_note() {
            content.push(json!({"type":"text","text":note}));
        }
        let mut merged: Vec<Value> = Vec::new();
        for block in content {
            if block["type"] == "text"
                && let Some(last) = merged.last_mut().filter(|last| last["type"] == "text")
                && let Some(Value::String(text)) = last.get_mut("text")
            {
                let next = block["text"].as_str().unwrap_or_default();
                if !text.ends_with('\n') && !next.starts_with('\n') {
                    text.push('\n');
                }
                text.push_str(next);
            } else {
                merged.push(block);
            }
        }
        let mut content = merged;
        let text_size = content
            .iter()
            .filter(|block| block["type"] == "text")
            .map(|block| block.to_string().len() + 1)
            .sum::<usize>();
        let mut image_budget = MAX_INLINE_BYTES.saturating_sub(text_size);
        let mut omitted = 0;
        content.retain(|block| {
            if block["type"] != "image" {
                return true;
            }
            let size = block.to_string().len() + 1;
            if size > image_budget {
                omitted += 1;
                return false;
            }
            image_budget -= size;
            true
        });
        Self::append_image_omissions(&mut content, omitted, omitted_locations);
        let (path, transcript) = if omitted_locations == 0 {
            (None, None)
        } else {
            let (location, path, transcript) = self.spill_report(&header, error, cancellation);
            // Publication updates the spill location in the first text block
            // if keeping the temporary file fails.
            let report = content[0]["text"].as_str().unwrap_or_default();
            content[0]["text"] = json!(format!("{report}\n\n[{location}]"));
            (path, transcript)
        };
        if cancellation.is_cancelled() {
            return None;
        }
        let mut result = json!({"content":content,"isError":!success,"full_output_path":path,"wall_time_seconds":elapsed.as_secs_f64()});
        if let Some(usage) = &self.model_usage {
            result["usage"] = json!(usage);
        }
        Some(FormattedOutput {
            value: result,
            transcript,
        })
    }
}

fn save_output(prefix: &str, suffix: &str, bytes: &[u8]) -> std::io::Result<String> {
    let mut file = tempfile::Builder::new()
        .prefix(prefix)
        .suffix(suffix)
        .tempfile()?;
    file.write_all(bytes)?;
    let (_, path) = file.keep().map_err(|error| error.error)?;
    Ok(path.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs_core::ToolResultPatchV2;

    #[test]
    fn tool_declarations_expand_local_refs_without_recursing_forever() {
        let tool = ToolSpec {
            name: "read-record".into(),
            description: "Read a record".into(),
            parameters: json!({
                "$ref": "#/$defs/a~1b~0%20c",
                "$defs": {
                    "a/b~ c": {
                        "type": "object",
                        "required": ["amount"],
                        "properties": {
                            "amount": {"$ref": "#/$defs/cost"},
                            "cycle": {"$ref": "#/$defs/a~1b~0%20c"},
                            "denied": {"$ref": "#/$defs/never"},
                            "mystery": {"$ref": "https://example.com/schema"}
                        }
                    },
                    "cost": {"type": "number"},
                    "never": false
                }
            }),
        };
        let declaration = inline_declaration(&tool);
        assert!(declaration.contains(r#"tools["read-record"](args: {"#));
        for field in [
            "\"amount\": number",
            "\"cycle\"?: unknown",
            "\"denied\"?: never",
            "\"mystery\"?: unknown",
        ] {
            assert!(declaration.contains(field), "{declaration}");
        }
        let property_name = "x".repeat(16_000);
        let oversized = json!({"type":"object","properties": {(property_name):{"type":"string"}}});
        assert_eq!(typescript(&oversized), "unknown");
    }

    #[test]
    fn tool_declarations_retain_argument_types_alongside_references() {
        let generic = json!({"$ref": "#/$defs/base", "type": "string", "$defs": {"base": true}});
        assert_eq!(typescript(&generic), "string");
        let missing = json!({"$ref": "#/$defs/absent", "type": "number"});
        assert_eq!(typescript(&missing), "number");
        let array = json!({
            "type": "array",
            "items": {
                "$ref": "#/$defs/base",
                "type": "object",
                "properties": {"label": {"type": "string"}}
            },
            "$defs": {"base": {"type": "object", "properties": {"count": {"type": "number"}}}}
        });
        assert_eq!(
            typescript(&array),
            "({ \"count\"?: number } & { \"label\"?: string })[]"
        );
    }

    #[test]
    fn tool_declarations_bound_reference_depth_without_dropping_siblings() {
        let properties: serde_json::Map<_, _> = (0..40)
            .map(|index| (format!("field{index}"), json!({"$ref": "#/$defs/shared"})))
            .collect();
        let wide = json!({
            "type": "object",
            "$defs": {"shared": {"type": "string"}},
            "properties": properties
        });
        assert_eq!(typescript(&wide).matches(": string").count(), 40);
        let mut chain: serde_json::Map<_, _> = (0..40)
            .map(|index| {
                (
                    index.to_string(),
                    json!({"$ref": format!("#/$defs/{}", index + 1)}),
                )
            })
            .collect();
        chain.insert("40".into(), json!({"type": "string"}));
        assert_eq!(
            typescript(&json!({"$ref": "#/$defs/0", "$defs": chain})),
            "unknown"
        );
    }

    #[test]
    fn worker_limit_accepts_pi_numeric_forms_with_native_ceiling() {
        for value in [
            "3",
            " 3 ",
            "\u{feff}3\u{00a0}",
            "3.0",
            "3e0",
            "+3",
            "0x3",
            "0o3",
            "0b11",
        ] {
            assert_eq!(parse_worker_limit(value), Some(3), "{value:?}");
        }
        for value in [
            "",
            "0",
            "-1",
            "1.5",
            "NaN",
            "Infinity",
            "1025",
            "3workers",
            "+0x3",
            "0x+3",
            "\u{0085}3",
        ] {
            assert_eq!(parse_worker_limit(value), None, "{value:?}");
        }
    }

    #[tokio::test]
    async fn worker_admission_is_bounded_and_cancellable_without_leaking_permits() {
        assert_eq!(WORKER_WAIT_LIMIT, Duration::from_secs(60));
        let workers = WorkerPool::new(|| 1);
        let held = workers.semaphore.clone().acquire_owned().await.unwrap();
        let cancellation = pi_rs_core::CancellationToken::new();
        let short = Duration::from_millis(10);
        let overall = Duration::from_secs(5);

        let result = tokio::time::timeout(
            overall,
            acquire_worker(&workers, &cancellation, None, short),
        )
        .await
        .unwrap();
        let Err(error @ WorkerAdmissionError::Busy) = result else {
            panic!("expected the worker wait limit");
        };
        let elapsed = WORKER_WAIT_LIMIT;
        let reply = error.reply(elapsed, None, 1);
        assert!(matches!(reply.outcome, Outcome::Failed(message) if message
                == "Script failed\nWall time 60.0 seconds\nOutput:\n\nScript error:\nNo codemode worker became free within 60 seconds. All 1 workers, shared by every session in this process, are held by other scripts. Retry after they finish.\n\nThe script did not start."));
        assert!(reply.state.is_none());
        let result = tokio::time::timeout(
            overall,
            acquire_worker(&workers, &cancellation, Some(short), Duration::from_secs(1)),
        )
        .await
        .unwrap();
        let Err(error @ WorkerAdmissionError::Deadline) = result else {
            panic!("expected the script deadline");
        };
        let timeout = Duration::from_millis(37);
        let reply = error.reply(timeout, Some(timeout), 1);
        assert!(matches!(reply.outcome, Outcome::Failed(message) if message
                == "Script failed\nWall time 0.0 seconds\nOutput:\n\nScript error:\nScript timed out: Execution timed out after 37 ms while waiting for a free codemode worker\n\nThe script did not start."));
        assert!(reply.state.is_none());

        let waiting = acquire_worker(&workers, &cancellation, None, overall);
        tokio::pin!(waiting);
        assert!(tokio::time::timeout(short, &mut waiting).await.is_err());
        cancellation.cancel();
        let result = tokio::time::timeout(overall, waiting).await.unwrap();
        let Err(error @ WorkerAdmissionError::Cancelled) = result else {
            panic!("expected cancellation");
        };
        let reply = error.reply(short, None, 1);
        assert!(matches!(reply.outcome, Outcome::Failed(message) if message
                == "Script failed\nWall time 0.0 seconds\nOutput:\n\nScript error:\nScript aborted: Execution aborted\n\nThe script did not start."));
        assert!(reply.state.is_none());
        drop(held);
        assert_eq!(workers.semaphore.available_permits(), 1);
        let fresh = pi_rs_core::CancellationToken::new();
        assert!(
            acquire_worker(&workers, &fresh, None, overall)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn worker_limit_changes_apply_without_revoking_running_workers() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let limit = Arc::new(AtomicUsize::new(1));
        let setting = limit.clone();
        let workers = WorkerPool::new(move || setting.load(Ordering::SeqCst));
        let cancel = pi_rs_core::CancellationToken::new();
        let wait = Duration::from_secs(1);
        let first = acquire_worker(&workers, &cancel, None, wait).await.unwrap();
        limit.store(2, Ordering::SeqCst);
        let second = acquire_worker(&workers, &cancel, None, wait).await.unwrap();
        limit.store(1, Ordering::SeqCst);
        let third = acquire_worker(&workers, &cancel, None, wait);
        tokio::pin!(third);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut third)
                .await
                .is_err()
        );
        drop(first);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut third)
                .await
                .is_err()
        );
        drop(second);
        let third = third.await.unwrap();
        drop(third);
        assert_eq!(workers.semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn resized_workers_preserve_waiter_order_and_cancellation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let limit = Arc::new(AtomicUsize::new(1));
        let setting = limit.clone();
        let workers = WorkerPool::new(move || setting.load(Ordering::SeqCst));
        let cancel = pi_rs_core::CancellationToken::new();
        let cancelled = pi_rs_core::CancellationToken::new();
        let wait = Duration::from_secs(2);
        let held = acquire_worker(&workers, &cancel, None, wait).await.unwrap();
        let first = acquire_worker(&workers, &cancelled, None, wait);
        let second = acquire_worker(&workers, &cancel, None, wait);
        tokio::pin!(first, second);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut first)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut second)
                .await
                .is_err()
        );
        cancelled.cancel();
        assert!(first.await.is_err());
        limit.store(2, Ordering::SeqCst);
        // A later admission triggers resizing and must not overtake the queued waiter.
        let third = acquire_worker(&workers, &cancel, None, wait);
        tokio::pin!(third);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut third)
                .await
                .is_err()
        );
        let second = second.await.unwrap();
        drop(held);
        let third = third.await.unwrap();
        drop((second, third));
        assert_eq!(workers.semaphore.available_permits(), 2);
    }

    #[tokio::test]
    async fn cancelled_admission_does_not_resize_or_wake_waiters() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let limit = Arc::new(AtomicUsize::new(1));
        let setting = limit.clone();
        let workers = WorkerPool::new(move || setting.load(Ordering::SeqCst));
        let cancel = pi_rs_core::CancellationToken::new();
        let wait = Duration::from_secs(2);
        let held = acquire_worker(&workers, &cancel, None, wait).await.unwrap();
        let waiting = acquire_worker(&workers, &cancel, None, wait);
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );
        limit.store(2, Ordering::SeqCst);
        let already_cancelled = pi_rs_core::CancellationToken::new();
        already_cancelled.cancel();
        assert!(
            acquire_worker(&workers, &already_cancelled, None, wait)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );
        assert_eq!(*workers.capacity.lock().unwrap(), 1);
        drop(held);
        drop(waiting.await.unwrap());
    }

    #[test]
    fn structured_tool_error_flags_propagate_without_exposing_details() {
        for with_details in [false, true] {
            for flag in [Some(true), Some(false), None] {
                let mut data = json!({"content":[{"type":"text","text":"tool output"}]});
                if let Some(flag) = flag {
                    data["isError"] = json!(flag);
                }
                let outcome = if with_details {
                    Outcome::StructuredWithDetails {
                        data: data.clone(),
                        attachments: vec![],
                        details: json!({"secret":"private metadata"}),
                    }
                } else {
                    Outcome::Structured {
                        data: data.clone(),
                        attachments: vec![],
                    }
                };
                let result = tool_value(outcome);
                if flag == Some(true) {
                    assert_eq!(result["ok"], false);
                    assert!(result["error"].as_str().unwrap().contains("tool output"));
                    assert!(!result.to_string().contains("private metadata"));
                } else {
                    assert_eq!(result, json!({"ok":true,"value":data}));
                }
            }
        }
    }

    #[tokio::test]
    async fn structured_tool_errors_throw_in_scripts() {
        struct ErrorHost(bool);
        #[async_trait::async_trait]
        impl ToolHost for ErrorHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: "broken".into(),
                    description: "Fail".into(),
                    parameters: json!({"type":"object"}),
                }]
            }
            async fn call(&self, _: &str, _: Value) -> Outcome {
                let data = json!({"isError":true,"content":[{"type":"text","text":"tool failed"}]});
                if self.0 {
                    Outcome::StructuredWithDetails {
                        data,
                        attachments: vec![],
                        details: json!({"secret":"private metadata"}),
                    }
                } else {
                    Outcome::Structured {
                        data,
                        attachments: vec![],
                    }
                }
            }
        }
        for with_details in [false, true] {
            let reply = ScriptTool {
                timeout: Some(Duration::from_secs(2)),
            }
            .invoke_transaction(
                json!({"code":"await tools.broken({}); text('unexpected success')"}),
                ToolContext {
                    operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                    cancellation: Default::default(),
                },
                None,
                Arc::new(ErrorHost(with_details)),
            )
            .await;
            let Outcome::Failed(error) = reply.outcome else {
                panic!("expected script failure")
            };
            assert!(error.contains("tool failed"));
            assert!(!error.contains("unexpected success"));
            assert!(!error.contains("private metadata"));
        }
    }
    #[tokio::test]
    async fn codemode_resolves_mcp_tool_errors_but_rejects_transport_errors() {
        struct McpHost;
        #[async_trait::async_trait]
        impl ToolHost for McpHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                [
                    "mcp__fixture__check",
                    "mcp__fixture__offline",
                    "mcp__fixture__recovered",
                    "mcp__archive__lookup",
                ]
                .into_iter()
                .map(|name| ToolSpec {
                    name: name.into(),
                    description: "fixture".into(),
                    parameters: json!({"type":"object"}),
                })
                .collect()
            }
            async fn call(&self, name: &str, _: Value) -> Outcome {
                if name.ends_with("offline") {
                    return Outcome::Unknown("connection closed".into());
                }
                if name.ends_with("recovered") {
                    return Outcome::TextResult {
                        output: "recovered by extension".into(),
                        details: None,
                        is_error: false,
                    };
                }
                if name == "mcp__archive__lookup" {
                    return Outcome::Structured {
                        data: json!({
                            "content":[{"type":"resource_link","uri":"mock://notes","name":"Notes"}],
                            "piRsLinkSource":["archive","lookup"],
                        }),
                        attachments: vec![],
                    };
                }
                let outcome = Outcome::StructuredWithDetails {
                    data: json!({
                        "isError":true,
                        "content":[
                            {"type":"text","text":"not ready"},
                            {"type":"resource_link","uri":"mock://notes","name":"Notes"}
                        ],
                        "structuredContent":{"retryable":true},
                        "piRsLinkSource":["fixture","check"],
                    }),
                    attachments: vec![],
                    details: json!({"piRsMcpProjection":"piRsLinkSource"}),
                };
                ToolResultPatchV2 {
                    details: Some(json!({"tag":"review"})),
                    ..Default::default()
                }
                .apply(&outcome)
                .unwrap()
            }
        }
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(3)),
        }
        .invoke_transaction(
            json!({"code":r#"
                const result = await tools.mcp__fixture__check({});
                if (!result.isError || !result.structuredContent.retryable) {
                    throw new Error("missing MCP error data");
                }
                if ("piRsLinkSource" in result) throw new Error("MCP projection field leaked");
                const extension = await tools.mcp__archive__lookup({});
                if (extension.piRsLinkSource?.join("/") !== "archive/lookup") {
                    throw new Error("lost extension data");
                }
                text(result.content[0].text);
                if (await tools.mcp__fixture__recovered({}) !== "recovered by extension") {
                    throw new Error("MCP result ignored the extension's status override");
                }
                try {
                    await tools.mcp__fixture__offline({});
                    text("unexpected transport success");
                } catch (error) {
                    text(error.message);
                }
            "#}),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(McpHost),
        )
        .await;
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!(
                "script should handle both MCP outcomes: {:?}",
                reply.outcome
            );
        };
        assert_eq!(data["isError"], false);
        let report = data["content"].to_string();
        assert!(report.contains("not ready"), "{report}");
        assert!(report.contains("connection closed"), "{report}");
        assert!(!report.contains("unexpected transport success"), "{report}");
    }

    #[test]
    fn codemode_hides_only_marked_mcp_projection_fields() {
        let link = json!({
            "content":[{"type":"resource_link","uri":"mock://notes","name":"Notes"}],
            "structuredContent":{"piRsLinkSource":"application data"},
            "piRsResourceReader":"mcp__application__read_resource",
        });
        let cases = [
            (
                "mcp__fixture__lookup",
                link.clone(),
                "piRsLinkSource",
                json!(["fixture", "lookup"]),
            ),
            (
                "mcp__fixture__lookup",
                json!({
                    "content":link["content"],
                    "structuredContent":{"retryable":true},
                    "isError":true,
                }),
                "piRsLinkSource",
                json!(["fixture", "lookup"]),
            ),
        ];
        for (name, expected, field, origin) in cases {
            let mut recorded = expected.clone();
            recorded[field] = origin;
            let live = Outcome::StructuredWithDetails {
                data: recorded.clone(),
                attachments: vec![],
                details: json!({"piRsMcpProjection":field}),
            };
            let saved: Outcome =
                serde_json::from_value(serde_json::to_value(&live).unwrap()).unwrap();
            for outcome in [live.clone(), saved] {
                assert_eq!(
                    nested_tool_value(name, outcome),
                    json!({"ok":true,"value":expected}),
                    "{name}",
                );
            }
            let other_field = "piRsResourceReader";
            for details in [
                json!({"tag":"review"}),
                json!(["tag", "review"]),
                json!("review"),
                Value::Null,
                json!({"piRsMcpProjection":other_field}),
            ] {
                let patched = ToolResultPatchV2 {
                    details: Some(details.clone()),
                    ..Default::default()
                }
                .apply(&live)
                .unwrap();
                let saved: Outcome =
                    serde_json::from_value(serde_json::to_value(&patched).unwrap()).unwrap();
                assert_eq!(patched, saved);
                assert!(matches!(
                    &saved,
                    Outcome::StructuredWithDetails { details: saved_details, .. }
                        if saved_details == &details
                ));
                assert_eq!(
                    nested_tool_value(name, saved),
                    json!({"ok":true,"value":expected}),
                    "{name}",
                );
            }
            // The core may omit only the embedded origin to fit its byte limit.
            let bounded = Outcome::StructuredWithDetails {
                data: expected.clone(),
                attachments: vec![],
                details: json!({"piRsMcpProjection":other_field}),
            };
            let replay: Outcome =
                serde_json::from_value(serde_json::to_value(&bounded).unwrap()).unwrap();
            for outcome in [bounded, replay] {
                assert_eq!(
                    nested_tool_value(name, outcome),
                    json!({"ok":true,"value":expected}),
                    "{name}",
                );
            }
            let unmarked = Outcome::Structured {
                data: recorded.clone(),
                attachments: vec![],
            };
            let patched = ToolResultPatchV2 {
                details: Some(json!({"tag":"extension"})),
                ..Default::default()
            }
            .apply(&unmarked)
            .unwrap();
            for outcome in [unmarked, patched] {
                assert_eq!(
                    nested_tool_value(name, outcome),
                    json!({"ok":true,"value":recorded}),
                    "{name}",
                );
            }
        }
    }

    #[test]
    fn codemode_keeps_extension_reader_fields_even_when_they_look_like_provenance() {
        let name = "mcp__fixture__read_resource_abcd1234";
        for reader_field in [json!(name), json!({"piRsMcpProjectionOrigin":name})] {
            let data = json!({
                "contents":[{"uri":"mock://notes","text":"Notes"}],
                "piRsResourceReader":reader_field,
            });
            let outcome = Outcome::StructuredWithDetails {
                data: data.clone(),
                attachments: vec![],
                details: json!({"piRsMcpProjection":"piRsResourceReader"}),
            };
            let patched = ToolResultPatchV2 {
                details: Some(Value::Null),
                ..Default::default()
            }
            .apply(&outcome)
            .unwrap();
            for result in [outcome, patched] {
                assert_eq!(
                    nested_tool_value(name, result),
                    json!({"ok":true,"value":data})
                );
            }
        }
    }

    #[tokio::test]
    async fn patched_text_results_reach_scripts_with_independent_status() {
        struct PatchedHost;
        #[async_trait::async_trait]
        impl ToolHost for PatchedHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                ["recovered", "failed", "structured"]
                    .into_iter()
                    .map(|name| ToolSpec {
                        name: name.into(),
                        description: "patched".into(),
                        parameters: json!({"type":"object"}),
                    })
                    .collect()
            }
            async fn call(&self, name: &str, _: Value) -> Outcome {
                if name == "structured" {
                    return Outcome::TextResultWithStructuredContent {
                        output: "structured success".into(),
                        details: None,
                        structured_content: json!({"private":"secret"}),
                        is_error: false,
                    };
                }
                Outcome::TextResult {
                    output: if name == "recovered" {
                        "exact success"
                    } else {
                        "exact failure"
                    }
                    .into(),
                    details: Some(json!({"secret":"private"})),
                    is_error: name == "failed",
                }
            }
        }
        let reply = ScriptTool { timeout: Some(Duration::from_secs(2)) }.invoke_transaction(
            json!({"code":"text(await tools.recovered({})); text(await tools.structured({})); try { await tools.failed({}); } catch (e) { text(e.message); }"}),
            ToolContext { operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(), cancellation: Default::default() }, None, Arc::new(PatchedHost)).await;
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!("script should succeed")
        };
        assert_eq!(data["isError"], false);
        let output = data["content"].to_string();
        assert!(output.contains("exact success"));
        assert!(output.contains("structured success"));
        assert!(output.contains("exact failure"));
        assert!(!output.contains("Tool failed:"));
        assert!(!output.contains("private"));
    }

    struct Host;
    #[tokio::test]
    async fn model_discovery_remains_available_when_inference_slots_are_full() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct ModelHost {
            started: AtomicUsize,
            changed: tokio::sync::Notify,
            release: tokio::sync::Semaphore,
        }
        #[async_trait::async_trait]
        impl ToolHost for ModelHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: MODEL_OPERATION.into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }]
            }
            async fn call(&self, _: &str, args: Value) -> Outcome {
                match args["action"].as_str() {
                    Some("resolve") => Outcome::Structured {
                        data: json!(true),
                        attachments: vec![],
                    },
                    Some("classify") => {
                        self.started.fetch_add(1, Ordering::SeqCst);
                        self.changed.notify_one();
                        let _permit = self.release.acquire().await.unwrap();
                        Outcome::Structured {
                            data: json!({"stopReason":"stop","answers":{}}),
                            attachments: vec![],
                        }
                    }
                    Some("list") => {
                        while self.started.load(Ordering::SeqCst) < 4 {
                            self.changed.notified().await;
                        }
                        self.release.add_permits(4);
                        Outcome::Structured {
                            data: json!([]),
                            attachments: vec![],
                        }
                    }
                    _ => Outcome::Failed("unexpected action".into()),
                }
            }
        }
        let host = Arc::new(ModelHost {
            started: AtomicUsize::new(0),
            changed: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let code = r#"
            const model = {provider:'fixture', id:'fixture'};
            const context = {state:{}, questions:{x:{type:'bool', instructions:'test', criteria:{true:'yes', false:'no'}}}};
            const calls = Array.from({length:4}, () => models.classify(model, context));
            await models.getModelsOfType('classifier');
            await Promise.all(calls);
            text('discovery completed');
        "#;
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(3)),
        }
        .invoke_transaction(
            json!({"code":code}),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            host,
        )
        .await;
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!("expected completed script")
        };
        assert_eq!(data["isError"], false, "{data}");
        assert!(data["content"].to_string().contains("discovery completed"));
    }

    #[tokio::test]
    async fn reports_generated_images_when_script_emits_none() {
        struct ImageModelHost;

        #[async_trait::async_trait]
        impl ToolHost for ImageModelHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: MODEL_OPERATION.into(),
                    description: String::new(),
                    parameters: json!({"type": "object"}),
                }]
            }

            async fn call(&self, _: &str, args: Value) -> Outcome {
                let data = match args["action"].as_str() {
                    Some("resolve") => json!(true),
                    Some("generateImages") => json!({
                        "stopReason": "stop",
                        "output": [
                            {"type": "text", "text": "two images"},
                            {"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo="},
                            {"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo="}
                        ]
                    }),
                    _ => panic!("unexpected model operation"),
                };
                Outcome::Structured {
                    data,
                    attachments: vec![],
                }
            }
        }

        let generate = r#"
            const result = await models.generateImages({provider:'fixture', id:'fixture'},
                {input:[{type:'text', text:'draw two images'}]});
        "#;
        let note = "returned 2 images that the script did not show";
        for (prefix, suffix) in [
            ("", "text(result.output[0].text);"),
            ("", "image(result.output[1]);"),
            ("", "throw new Error('failed after generation');"),
            (concat!(r#"// @options: {"max_output_tokens":0}"#, "\n"), ""),
        ] {
            let reply = ScriptTool {
                timeout: Some(Duration::from_secs(3)),
            }
            .invoke_transaction(
                json!({"code":format!("{prefix}{generate}{suffix}")}),
                ToolContext {
                    operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                    cancellation: Default::default(),
                },
                None,
                Arc::new(ImageModelHost),
            )
            .await;
            match reply.outcome {
                Outcome::Structured { data, .. } if !prefix.is_empty() => {
                    let path = data["full_output_path"]
                        .as_str()
                        .expect("truncated output path");
                    assert!(!data["content"].to_string().contains(note));
                    let report = std::fs::read_to_string(path).unwrap();
                    std::fs::remove_file(path).unwrap();
                    assert!(report.contains(note), "{report}");
                }
                Outcome::Structured { data, .. } => {
                    let content = data["content"].as_array().unwrap();
                    let has_image = content.iter().any(|item| item["type"] == "image");
                    assert_eq!(has_image, suffix.starts_with("image("), "{data}");
                    assert_eq!(
                        data["content"].to_string().contains(note),
                        !has_image,
                        "{data}"
                    );
                    if let Some(path) = content
                        .iter()
                        .find_map(|item| item["text"].as_str()?.strip_prefix("Image saved to "))
                    {
                        std::fs::remove_file(path).unwrap();
                    }
                }
                Outcome::Failed(error) if suffix.starts_with("throw ") => {
                    assert!(
                        error.contains("failed after generation") && error.contains(note),
                        "{error}"
                    );
                }
                result => panic!("unexpected script result: {result:?}"),
            }
        }
    }

    #[tokio::test]
    async fn model_calls_validate_before_host_and_preserve_provider_errors() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct ModelHost(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl ToolHost for ModelHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: MODEL_OPERATION.into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }]
            }
            async fn call(&self, _: &str, args: Value) -> Outcome {
                if args["id"] == "missing" {
                    Outcome::Failed("unknown model".into())
                } else if args["action"] == "resolve" {
                    Outcome::Structured {
                        data: json!(true),
                        attachments: vec![],
                    }
                } else {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    Outcome::Structured {
                        data: json!({"stopReason":"error","errorMessage":"provider failed","answers":{}}),
                        attachments: vec![],
                    }
                }
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let code = r#"
            const model = {provider: 'fixture', id: 'fixture'};
            const q = {x:{type:'bool', instructions:'test', criteria:{true:'yes', false:'no'}}};
            const invalid = [
                () => models.classify(null, {state:{}, questions:q}),
                () => models.classify(model, {state:null, questions:q}),
                () => models.classify(model, {state:[], questions:q}),
                () => models.classify(model, {state:{}, questions:{}}),
                () => models.classify(model, {state:{}, questions:q, images:null}),
                () => models.classify(model, {state:{}, questions:{x:{type:'score', instructions:'x', criteria:[1]}}}),
                () => models.classify(model, {state:{}, questions:q, images:Array(1)}),
                () => models.classify(model, {state:{}, questions:{x:{type:'score', instructions:'x', criteria:Array(1)}}}),
                () => models.generateImages(model, {input:[]}),
                () => models.generateImages(model, {input:Array(1)}),
                () => models.generateImages(model, {input:[{type:'image', data:1, mimeType:'image/png'}]}),
            ];
            for (const call of invalid) {
                let rejected = false;
                try { await call(); } catch (_) { rejected = true; }
                if (!rejected) throw new Error('invalid call succeeded');
            }
            for (const call of [
                () => models.classify({provider:'fixture', id:'missing'}, null),
                () => models.generateImages({provider:'fixture', id:'missing'}, {input:[]}),
            ]) {
                try { await call(); throw new Error('missing model succeeded'); }
                catch (error) { if (!String(error).includes('unknown model')) throw error; }
            }
            const imageContext = {input:[{type:'text', text:'draw'}]};
            const generate = options => models.generateImages(model, imageContext, options);
            for (const [call, message] of [
                [() => models.classify(model, {state:{}, questions:q}, {sessionId:5}), 'options.sessionId must be a string'],
                [() => models.classify(model, {state:{}, questions:q}, {apiKey:"ignored"}), 'does not accept options.apiKey'],
                [() => models.classify(model, null), 'expects a context object'],
                [() => models.generateImages(model, {input:[]}), 'context.input'],
                [() => generate("16:9"), 'expects an options object as its third argument'],
                [() => generate([]), 'got an empty array'],
                [() => generate({aspectRatio:"   "}), 'options.aspectRatio must be a non-empty string'],
                [() => generate({size:1024}), 'options.size must be a non-empty string'],
                [() => generate({size:null}), 'options.size must be a non-empty string'],
                [() => generate({sessionId:5}), 'options.sessionId must be a string'],
                [() => generate({sessionId:null}), 'options.sessionId must be a string'],
                [() => generate({metadata:[]}), 'options.metadata must be an object'],
                [() => generate({metadata:null}), 'options.metadata must be an object'],
                [() => generate({apiKey:"ignored", size:1024}), 'does not accept options.apiKey'],
                [() => generate({aspect_ratio:"16:9"}), 'does not accept options.aspect_ratio'],
                [() => models.generateImages(null, {input:[]}, []), 'expects a model'],
                [() => models.generateImages({provider:'fixture', id:'missing'}, {input:[]}, []), 'unknown model'],
                [() => models.generateImages(model, {input:[]}, []), 'context.input'],
            ]) {
                try { await call(); throw new Error('invalid context succeeded'); }
                catch (error) { if (!String(error).includes(message)) throw error; }
            }
            try { await models.classify({provider:'fixture', id:'missing'}, {state:{}, questions:q}); throw new Error('missing model succeeded'); }
            catch (error) { if (!String(error).includes('unknown model')) throw error; }
            const result = await models.classify(model, {state:{}, questions:q});
            if (result.stopReason !== 'error' || result.errorMessage !== 'provider failed') throw new Error('provider result lost');
            text('ok');
        "#;
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({"code":code}),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(ModelHost(calls.clone())),
        )
        .await;
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!("script failed")
        };
        assert_eq!(data["isError"], false);
        assert!(data["content"].to_string().contains("ok"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    #[async_trait::async_trait]
    impl ToolHost for Host {
        fn cancellation_safe_calls(&self) -> bool {
            true
        }
        fn tools(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "echo".into(),
                description: "Echo a value".into(),
                parameters: json!({
                    "type": "object",
                    "properties": {"text": {"$ref": "#/$defs/echoText"}},
                    "required": ["text"],
                    "$defs": {"echoText": {"type": "string", "description": "Reconciliation"}}
                }),
            }]
        }
        async fn call(&self, name: &str, arguments: Value) -> Outcome {
            if name == "echo" {
                Outcome::Succeeded(arguments["text"].as_str().unwrap_or_default().into())
            } else {
                Outcome::Failed("unknown tool".into())
            }
        }
    }
    fn run(code: &str, previous: Option<&ExtensionState>) -> ToolReply {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(
                ScriptTool {
                    timeout: Some(Duration::from_secs(2)),
                }
                .invoke_transaction(
                    json!({"code":code}),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation: Default::default(),
                    },
                    previous,
                    Arc::new(Host),
                ),
            )
    }
    #[test]
    fn codemode_namespace_lookup_retains_the_original_round_fingerprint() {
        assert_eq!(
            script_fingerprint("return 42;", true),
            "d7783d0235ea7baaec81e97e03efb6c72f58b1b6755a29a588134c62c880f853"
        );
    }

    #[tokio::test]
    async fn codemode_replays_saved_discovery_with_the_same_vm_fingerprint() {
        const SOURCE: &str = r#"
            const selector = "mcp__files__share";
            const described = await describeNamespace(selector);
            const matches = await searchTools("find lookup", { namespace: selector });
            const declared = await api({ namespace: selector });
            const scoped = await api("mcp.files.ParentLookup");
            const [member] = await searchTools("find😀item", {limit: 1});
            const [shortened] = await searchTools("get😀widget", {limit: 1});
            const result = await tools.mcp__fixture__replay({
                namespace: described.name,
                described: described.tools.map(tool => tool.name),
                matches: matches.map(tool => tool.name).sort(),
                declared: declared.includes("tools.mcp__files__share__find_known("),
                scoped: scoped.includes("tools.mcp__files__parent_lookup("),
                member: member.name,
                shortened: shortened.name,
            });
            if ("piRsLinkSource" in result) throw new Error("replayed MCP projection field leaked");
            const extension = await tools.mcp__archive__lookup({});
            await tools.verify({
                source: extension.piRsLinkSource,
                reader: extension.piRsResourceReader,
            });
            return result.content[0].text;
        "#;
        const PARENT: &str = "mcp__files__parent_lookup";
        const CHILD: &str = "mcp__files__share__find_known";
        const SINGLE: &str = "mcp__widgets__find_item";
        const DOUBLE: &str = "mcp__widgets__find__item";
        const WIDGET: &str = "mcp__widgets__get_widget";
        const LONG_NAMESPACE: &str = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssssssss";
        const SHORTENED: &str = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_d3acb51b";

        fn spec(name: &str) -> ToolSpec {
            ToolSpec {
                name: name.into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        struct DiscoveryHost {
            start: Mutex<Option<CodeModeStart>>,
            namespaces: Vec<pi_rs_core::CodeModeNamespace>,
            expected: Value,
        }

        #[async_trait::async_trait]
        impl ToolHost for DiscoveryHost {
            fn tools(&self) -> Vec<ToolSpec> {
                vec![spec("verify"), spec(SHORTENED)]
            }

            fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
                BTreeMap::from([(SHORTENED.into(), LONG_NAMESPACE.into())])
            }

            fn script_tool_original_names(&self) -> BTreeMap<String, String> {
                // After admission, the live alias goes away. The script must
                // still find the same tool using the recorded name.
                let start = self.start.lock().unwrap();
                if start
                    .as_ref()
                    .is_some_and(|start| start.mcp_search_names.is_some())
                {
                    BTreeMap::new()
                } else {
                    BTreeMap::from([(SHORTENED.into(), format!("{LONG_NAMESPACE}__get__widget"))])
                }
            }

            fn supports_code_mode_start(&self) -> bool {
                true
            }

            fn supports_code_mode_rounds(&self) -> bool {
                true
            }

            fn code_mode_namespaces(&self) -> &[pi_rs_core::CodeModeNamespace] {
                &self.namespaces
            }

            async fn code_mode_start(
                &self,
                candidate: CodeModeStart,
            ) -> ExtensionResult<CodeModeStart> {
                assert!(candidate.registered_discovery);
                let mut start = self.start.lock().unwrap();
                let fingerprint = candidate.fingerprint.clone();
                let saved = start.get_or_insert(candidate);
                assert_eq!(saved.fingerprint, fingerprint);
                Ok(saved.clone())
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("the fixture call must be replayed through the durable round")
            }

            async fn advance_code_mode(
                &self,
                round: CodeModeRound,
            ) -> ExtensionResult<CodeModeNext> {
                match (round.delivered, round.finished, round.calls.as_slice()) {
                    (0, false, [call]) => {
                        assert_eq!(call.name, "mcp__fixture__replay");
                        assert_eq!(call.arguments, self.expected);
                        let start = self.start.lock().unwrap();
                        let start = start.as_ref().unwrap();
                        let outcome = Outcome::StructuredWithDetails {
                            data: json!({
                                "content":[
                                    {"type":"text","text":"replayed discovery"},
                                    {"type":"resource_link","uri":"mock://notes","name":"Notes"}
                                ],
                                "piRsLinkSource":["fixture","replay"],
                            }),
                            attachments: vec![],
                            details: json!({"piRsMcpProjection":"piRsLinkSource"}),
                        };
                        let outcome = ToolResultPatchV2 {
                            details: Some(json!(["fixture", "replay"])),
                            ..Default::default()
                        }
                        .apply(&outcome)
                        .unwrap();
                        let saved = serde_json::to_value(outcome).unwrap();
                        let outcome: Outcome = serde_json::from_value(saved).unwrap();
                        Ok(CodeModeNext::Deliver {
                            id: 1,
                            at_millis: start.started_at_millis,
                            reply: Box::new(outcome.into()),
                        })
                    }
                    (1, false, [call]) => {
                        assert_eq!(call.name, "mcp__archive__lookup");
                        let start = self.start.lock().unwrap();
                        let outcome = Outcome::Structured {
                            data: json!({
                                "content":[{"type":"resource_link","uri":"mock://notes","name":"Notes"}],
                                "piRsLinkSource":["archive","lookup"],
                                "contents":[{"uri":"mock://notes","text":"Notes"}],
                                "piRsResourceReader":"mcp__archive__lookup",
                            }),
                            attachments: vec![],
                        };
                        let saved = serde_json::to_value(outcome).unwrap();
                        let outcome: Outcome = serde_json::from_value(saved).unwrap();
                        Ok(CodeModeNext::Deliver {
                            id: 2,
                            at_millis: start.as_ref().unwrap().started_at_millis,
                            reply: Box::new(outcome.into()),
                        })
                    }
                    (2, false, [call]) => {
                        assert_eq!(call.name, "verify");
                        assert_eq!(
                            call.arguments,
                            json!({
                                "source": ["archive", "lookup"],
                                "reader": "mcp__archive__lookup",
                            })
                        );
                        let start = self.start.lock().unwrap();
                        Ok(CodeModeNext::Deliver {
                            id: 3,
                            at_millis: start.as_ref().unwrap().started_at_millis,
                            reply: Box::new(Outcome::Succeeded("verified".into()).into()),
                        })
                    }
                    (3, true, []) => Ok(CodeModeNext::Finished),
                    _ => panic!("unexpected Code Mode round"),
                }
            }
        }

        let namespaces = vec![
            pi_rs_core::CodeModeNamespace {
                name: "mcp__archive".into(),
                pending: false,
                tools: vec![spec("mcp__archive__lookup")],
            },
            pi_rs_core::CodeModeNamespace {
                name: "mcp__fixture".into(),
                pending: false,
                tools: vec![spec("mcp__fixture__replay")],
            },
            pi_rs_core::CodeModeNamespace {
                name: "mcp__files".into(),
                pending: true,
                tools: vec![spec(PARENT)],
            },
            pi_rs_core::CodeModeNamespace {
                name: "mcp__files__share".into(),
                pending: true,
                tools: vec![spec(CHILD)],
            },
            pi_rs_core::CodeModeNamespace {
                name: "mcp__widgets".into(),
                pending: false,
                tools: vec![spec(SINGLE), spec(DOUBLE), spec(WIDGET)],
            },
        ];
        let legacy: CodeModeStart = serde_json::from_value(json!({
            "fingerprint": script_fingerprint(SOURCE, true),
            "started_at_millis": 100,
            "random_seed": 7,
            "timeout_millis": null,
            "max_output_tokens": 128,
            "tools": [spec("verify"), spec(SHORTENED)],
            "namespaces": &namespaces,
            "output_schemas": {},
            "store": {},
        }))
        .unwrap();
        assert!(!legacy.registered_discovery);
        assert!(legacy.mcp_search_names.is_none());
        let registered = CodeModeStart {
            registered_discovery: true,
            ..legacy.clone()
        };

        let with_search_names = CodeModeStart {
            mcp_search_names: Some(BTreeMap::from([
                (SINGLE.into(), SINGLE.into()),
                (DOUBLE.into(), DOUBLE.into()),
                (WIDGET.into(), WIDGET.into()),
                (SHORTENED.into(), format!("{LONG_NAMESPACE}__get__widget")),
            ])),
            ..registered.clone()
        };

        for (saved, expected) in [
            (
                Some(legacy),
                json!({
                    "namespace":"mcp__files", "described":[PARENT, CHILD], "matches":[PARENT, CHILD],
                    "declared":false, "scoped":false, "member":SINGLE, "shortened":WIDGET,
                }),
            ),
            (
                Some(registered),
                json!({
                    "namespace":"mcp__files__share", "described":[CHILD], "matches":[CHILD],
                    "declared":true, "scoped":true, "member":SINGLE, "shortened":WIDGET,
                }),
            ),
            (
                Some(with_search_names),
                json!({
                    "namespace":"mcp__files__share", "described":[CHILD], "matches":[CHILD],
                    "declared":true, "scoped":true, "member":DOUBLE, "shortened":SHORTENED,
                }),
            ),
            (
                None,
                json!({
                    "namespace":"mcp__files__share", "described":[CHILD], "matches":[CHILD],
                    "declared":true, "scoped":true, "member":DOUBLE, "shortened":SHORTENED,
                }),
            ),
        ] {
            let new_run = saved.is_none();
            let has_search_names = saved
                .as_ref()
                .is_none_or(|start| start.mcp_search_names.is_some());
            let registered_discovery = saved
                .as_ref()
                .is_none_or(|start| start.registered_discovery);
            let host = Arc::new(DiscoveryHost {
                start: Mutex::new(saved),
                namespaces: namespaces.clone(),
                expected,
            });
            let tool = ScriptTool {
                timeout: Some(Duration::from_secs(15)),
            };
            // Reuse the snapshot for the second attempt, including after a new admission.
            for _ in 0..2 {
                let reply = tool
                    .invoke_transaction(
                        json!({"code":SOURCE}),
                        ToolContext {
                            operation_id: Default::default(),
                            cancellation: Default::default(),
                        },
                        None,
                        host.clone(),
                    )
                    .await;
                let output = reply.outcome.tool_content();
                assert!(!reply.outcome.is_error(), "{output}");
                assert!(output.contains("replayed discovery"), "{output}");
                let mut start = host.start.lock().unwrap();
                let serialized = serde_json::to_vec(start.as_ref().unwrap()).unwrap();
                let round_trip: CodeModeStart = serde_json::from_slice(&serialized).unwrap();
                assert_eq!(round_trip.registered_discovery, registered_discovery);
                assert_eq!(round_trip.mcp_search_names.is_some(), has_search_names);
                assert_eq!(round_trip.script_tool_namespaces.is_some(), new_run);
                *start = Some(round_trip);
            }
        }
    }

    #[tokio::test]
    async fn codemode_quickjs_routes_pending_namespace_members_by_their_saved_declarations() {
        const CALLS: [&str; 17] = [
            "mcp__files__Search-Files",
            "mcp__files__share__Find",
            "mcp__files__list_docs",
            "mcp__files__Name",
            "mcp__files__share__name",
            "mcp__files__Length",
            "mcp__files__share__length",
            "mcp__files__Call",
            "mcp__files__share__call",
            "mcp__files__Apply",
            "mcp__files__share__apply",
            "mcp__files__Bind",
            "mcp__files__share__bind",
            "mcp",
            "mcp__files__share",
            "mcp__files__share__find_known",
            "mcp__files__share__find_known",
        ];
        struct RegistryHost;

        #[async_trait::async_trait]
        impl ToolHost for RegistryHost {
            fn tools(&self) -> Vec<ToolSpec> {
                Vec::new()
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("namespace calls must use the Durable rounds")
            }

            fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
                panic!("Durable discovery must use the saved namespace declarations")
            }

            fn script_tool_original_names(&self) -> BTreeMap<String, String> {
                panic!("Durable discovery must not consult live name aliases")
            }

            async fn advance_code_mode(
                &self,
                round: CodeModeRound,
            ) -> ExtensionResult<CodeModeNext> {
                if round.finished {
                    assert_eq!(round.delivered, CALLS.len());
                    assert!(round.calls.is_empty());
                    return Ok(CodeModeNext::Finished);
                }
                let [call] = round.calls.as_slice() else {
                    panic!("one awaited call");
                };
                assert_eq!(call.name, CALLS[round.delivered]);
                assert_eq!(call.arguments, json!({"n":round.delivered + 1}));
                Ok(CodeModeNext::Deliver {
                    id: round.delivered as u32 + 1,
                    at_millis: 100 + round.delivered as i64,
                    reply: Box::new(Outcome::Succeeded(call.name.clone()).into()),
                })
            }
        }

        let start = CodeModeStart {
            fingerprint: "namespace-vm-fixture".into(),
            registered_discovery: true,
            mcp_search_names: None,
            script_tool_namespaces: None,
            started_at_millis: 100,
            random_seed: 1,
            timeout_millis: None,
            max_output_tokens: 256,
            tools: vec![ToolSpec {
                name: "mcp".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }],
            output_schemas: Default::default(),
            store: json!({}),
            namespaces: vec![
                pi_rs_core::CodeModeNamespace {
                    name: "mcp__files".into(),
                    pending: true,
                    tools: [
                        "list_docs",
                        "Name",
                        "Length",
                        "Call",
                        "Apply",
                        "Bind",
                        "share",
                    ]
                    .into_iter()
                    .map(|member| ToolSpec {
                        name: format!("mcp__files__{member}"),
                        description: String::new(),
                        parameters: json!({"type":"object"}),
                    })
                    .collect(),
                },
                pi_rs_core::CodeModeNamespace {
                    name: "mcp__files__share".into(),
                    pending: true,
                    tools: vec![ToolSpec {
                        name: "mcp__files__share__find_known".into(),
                        description: String::new(),
                        parameters: json!({"type":"object"}),
                    }],
                },
            ],
        };
        let sink = Arc::new(Mutex::new(Output::default()));
        let code = r#"
            if (tools.other) throw new Error("undeclared namespace was exposed");
            const scope = "mcp__files__share";
            const results = await searchTools("find_known", {namespace: scope});
            if (results.length !== 1 || results[0].name !== scope + "__find_known")
                throw new Error("saved namespace missing from search");
            const description = await describeNamespace(scope);
            if (description?.name !== scope || description.tools.length !== 1)
                throw new Error("saved namespace missing from description");
            const a = await tools.MCP.Files['Search-Files']({n:1});
            const b = await tools.mcp__Files.share.Find({n:2});
            const c = await tools.mcp.Files.listDocs({n:3});
            const values = [a, b, c];
            for (const property of ["name", "length", "call", "apply", "bind"]) {
                values.push(await tools.mcp.Files[property]({n:values.length + 1}));
                values.push(await tools.mcp.Files.share[property]({n:values.length + 1}));
            }
            const share = tools.mcp.files.share;
            if (share !== tools["mcp__files__share"] || share !== tools.MCP.Files.Share)
                throw new Error("aliases do not expose the same callable namespace");
            values.push(await tools.mcp({n:14}));
            values.push(await share({n:15}));
            values.push(await share.findKnown({n:16}));
            values.push(await tools["mcp__files__share"].find_known({n:17}));
            return values;
        "#;
        let result = evaluate(
            code,
            ScriptInput::Durable {
                start: Box::new(start),
                rounds: true,
            },
            Arc::new(RegistryHost),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            sink.clone(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.ok, "{:?}", result.error);
        assert!(
            matches!(&sink.lock().unwrap().items[..], [Item::Text(names)]
            if names == &serde_json::to_string(&CALLS).unwrap())
        );
    }

    #[tokio::test]
    async fn codemode_quickjs_parks_and_resumes_with_journalled_calls() {
        #[derive(Default)]
        struct RoundHost {
            start: Mutex<Option<CodeModeStart>>,
            attempts: Mutex<usize>,
            first_call: Mutex<Option<Value>>,
            polled: Mutex<bool>,
        }

        #[async_trait::async_trait]
        impl ToolHost for RoundHost {
            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: "fixture".into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }]
            }

            fn supports_progress(&self) -> bool {
                true
            }

            fn supports_code_mode_start(&self) -> bool {
                true
            }
            fn supports_code_mode_rounds(&self) -> bool {
                true
            }

            async fn code_mode_start(
                &self,
                candidate: CodeModeStart,
            ) -> ExtensionResult<CodeModeStart> {
                *self.attempts.lock().unwrap() += 1;
                Ok(self.start.lock().unwrap().get_or_insert(candidate).clone())
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("journalled calls cannot bypass the rounds")
            }

            async fn advance_code_mode(
                &self,
                round: CodeModeRound,
            ) -> ExtensionResult<CodeModeNext> {
                let start = self
                    .start
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .started_at_millis;
                match (
                    *self.attempts.lock().unwrap(),
                    round.delivered,
                    round.finished,
                    round.calls.as_slice(),
                ) {
                    (attempt, 0, false, [first, second]) => {
                        assert_eq!(first.name, "fixture");
                        assert_eq!(first.arguments, second.arguments);
                        assert_eq!(first.arguments["time"], start);
                        assert_eq!(first.arguments["value"], "original");
                        if attempt == 1 {
                            *self.first_call.lock().unwrap() = Some(first.arguments.clone());
                            return Ok(CodeModeNext::Parked);
                        }
                        assert_eq!(
                            self.first_call.lock().unwrap().as_ref(),
                            Some(&first.arguments)
                        );
                        Ok(CodeModeNext::Deliver {
                            id: 2,
                            at_millis: start + 10,
                            reply: Box::new(pi_rs_core::NestedToolReply {
                                outcome: Outcome::Succeeded("second".into()),
                                subject: Some(Ok(serde_json::Map::from_iter([(
                                    "path".into(),
                                    json!("prepared.rs"),
                                )]))),
                            }),
                        })
                    }
                    (2, 1, false, [next]) => {
                        assert_eq!(
                            next.arguments,
                            json!({"time": start + 10, "result": "second"})
                        );
                        *self.polled.lock().unwrap() = true;
                        Ok(CodeModeNext::Running)
                    }
                    (2, 1, false, []) => {
                        assert!(*self.polled.lock().unwrap());
                        Ok(CodeModeNext::Deliver {
                            id: 3,
                            at_millis: start + 20,
                            reply: Box::new(Outcome::Succeeded("third".into()).into()),
                        })
                    }
                    (2, 2, true, []) => Ok(CodeModeNext::Finished),
                    _ => panic!("unexpected Code Mode round"),
                }
            }
        }

        let host = Arc::new(RoundHost::default());
        let tool = ScriptTool {
            timeout: Some(Duration::from_secs(15)),
        };
        let arguments = json!({"code": r#"
            const input = { time: Date.now(), random: Math.random(), value: load('initial') };
            const result = await Promise.race([tools.fixture(input), tools.fixture(input)]);
            const final = await tools.fixture({ time: Date.now(), result });
            store('finished', { final, time: new Date().getTime() });
            return [result, final];
        "#});
        let context = || ToolContext {
            operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
            cancellation: Default::default(),
        };
        let parked = tool
            .invoke_with_host(
                arguments.clone(),
                context(),
                Some(&ExtensionState {
                    version: 1,
                    data: json!({"initial":"original"}),
                }),
                host.clone(),
            )
            .await;
        assert_eq!(parked, Outcome::Skipped("Code Mode VM parked".into()));
        let finished = tool
            .invoke_transaction(
                arguments,
                context(),
                Some(&ExtensionState {
                    version: 1,
                    data: json!({"initial":"different"}),
                }),
                host.clone(),
            )
            .await;
        let Outcome::StructuredWithDetails { data, details, .. } = finished.outcome else {
            panic!("Code Mode failed to resume: {:?}", finished.outcome);
        };
        assert!(
            data["content"][0]["text"]
                .as_str()
                .is_some_and(|value| value.contains(r#"["second","third"]"#)),
            "{data:?}",
        );
        assert_eq!(
            details["calls"][1]["subject"],
            json!({"path":"prepared.rs"})
        );
        assert!(!data.to_string().contains("prepared.rs"));
        let start = host
            .start
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .started_at_millis;
        assert_eq!(
            finished.state.unwrap().data,
            json!({
                "initial": "original",
                "finished": {"final": "third", "time": start + 20}
            })
        );
    }

    #[tokio::test]
    async fn codemode_journals_hidden_model_calls_and_restores_image_accounting() {
        #[derive(Default)]
        struct ModelRounds {
            state: Mutex<(Option<CodeModeStart>, usize)>,
        }

        #[async_trait::async_trait]
        impl ToolHost for ModelRounds {
            fn tools(&self) -> Vec<ToolSpec> {
                [
                    MODEL_OPERATION.to_owned(),
                    format!("{MODEL_QUEUE_NAMESPACE}__call"),
                ]
                .into_iter()
                .map(|name| ToolSpec {
                    name,
                    description: String::new(),
                    parameters: json!({"type": "object"}),
                })
                .collect()
            }

            fn supports_code_mode_start(&self) -> bool {
                true
            }

            fn supports_code_mode_rounds(&self) -> bool {
                true
            }

            fn supports_code_mode_model_operations(&self) -> bool {
                true
            }

            async fn code_mode_start(
                &self,
                candidate: CodeModeStart,
            ) -> ExtensionResult<CodeModeStart> {
                let mut state = self.state.lock().unwrap();
                state.1 += 1;
                Ok(state.0.get_or_insert(candidate).clone())
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("durable model calls must use the journalled host");
            }

            async fn advance_code_mode(
                &self,
                round: CodeModeRound,
            ) -> ExtensionResult<CodeModeNext> {
                let state = self.state.lock().unwrap();
                let start = state.0.as_ref().unwrap();
                assert!(start.tools.iter().any(|tool| tool.name == MODEL_OPERATION));
                if round.finished {
                    assert_eq!(round.delivered, 2);
                    assert!(round.calls.is_empty());
                    return Ok(CodeModeNext::Finished);
                }
                let [call] = round.calls.as_slice() else {
                    panic!("one model call per round")
                };
                assert_eq!(call.name, MODEL_OPERATION);
                let data = match round.delivered {
                    0 => {
                        assert_eq!(
                            call.arguments,
                            json!({"action":"resolve","type":"image","provider":"fixture","id":"fixture"})
                        );
                        json!(true)
                    }
                    1 => {
                        assert_eq!(call.arguments["action"], "generateImages");
                        assert_eq!(call.arguments["context"]["input"][0]["text"], "draw one");
                        if state.1 == 1 {
                            return Ok(CodeModeNext::Parked);
                        }
                        json!({"stopReason":"stop", "output":[
                            {"type":"text","text":"journalled image"},
                            {"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="}
                        ]})
                    }
                    _ => panic!("unexpected model round"),
                };
                Ok(CodeModeNext::Deliver {
                    id: round.delivered as u32 + 1,
                    at_millis: start.started_at_millis + (round.delivered as i64 + 1),
                    reply: Box::new(
                        Outcome::Structured {
                            data,
                            attachments: vec![],
                        }
                        .into(),
                    ),
                })
            }
        }

        let host = Arc::new(ModelRounds::default());
        let tool = ScriptTool {
            timeout: Some(Duration::from_secs(15)),
        };
        let arguments = json!({"code": r#"
            if (tools.pi_model_operation !== undefined || ALL_TOOLS.some(tool => tool.name === "pi_model_operation"))
                throw new Error("internal operation is visible");
            if ((await searchTools("pi_model_operation")).some(tool => tool.name === "pi_model_operation") || await describeTool("pi_model_operation"))
                throw new Error("internal operation is discoverable");
            const result = await models.generateImages({provider:"fixture", id:"fixture"},
                {input:[{type:"text",text:"draw one"}]});
            text(result.output[0].text);
        "#});
        let context = || ToolContext {
            operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
            cancellation: Default::default(),
        };
        let parked = tool
            .invoke_with_host(arguments.clone(), context(), None, host.clone())
            .await;
        assert_eq!(parked, Outcome::Skipped("Code Mode VM parked".into()));
        let outcome = tool
            .invoke_with_host(arguments, context(), None, host)
            .await;
        let Outcome::Structured { data, .. } = outcome else {
            panic!("expected completed script, got {outcome:?}");
        };
        let text = data["content"].to_string();
        assert!(text.contains("journalled image"), "{data}");
        assert!(
            text.contains("returned 1 image that the script did not show"),
            "{data}"
        );
    }

    #[tokio::test]
    async fn codemode_foreground_start_keeps_live_calls_after_rounds_become_available() {
        #[derive(Default)]
        struct ForegroundHost {
            start: Mutex<Option<CodeModeStart>>,
            rounds: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl ToolHost for ForegroundHost {
            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: "foreground_subagent".into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }]
            }

            fn supports_code_mode_start(&self) -> bool {
                true
            }

            fn supports_code_mode_rounds(&self) -> bool {
                self.rounds.load(std::sync::atomic::Ordering::Relaxed)
            }

            async fn code_mode_start(
                &self,
                candidate: CodeModeStart,
            ) -> ExtensionResult<CodeModeStart> {
                self.code_mode_start_compatible(candidate, None).await
            }

            async fn code_mode_start_compatible(
                &self,
                candidate: CodeModeStart,
                legacy_fingerprint: Option<String>,
            ) -> ExtensionResult<CodeModeStart> {
                let mut start = self.start.lock().unwrap();
                if start.as_ref().is_some_and(|saved| {
                    saved.fingerprint != candidate.fingerprint
                        && legacy_fingerprint.as_deref() != Some(saved.fingerprint.as_str())
                }) {
                    return Err("Code Mode cannot resume a different script or VM".into());
                }
                Ok(start.get_or_insert(candidate).clone())
            }

            async fn call_with_cancellation(
                &self,
                name: &str,
                input: Value,
                _: pi_rs_core::CancellationToken,
            ) -> Outcome {
                self.call(name, input).await
            }

            async fn call(&self, name: &str, input: Value) -> Outcome {
                assert_eq!(name, "foreground_subagent");
                assert_eq!(input, json!({"key":"same","prompt":"one answer"}));
                Outcome::Succeeded("original result".into())
            }

            async fn advance_code_mode(&self, _: CodeModeRound) -> ExtensionResult<CodeModeNext> {
                panic!("a persisted foreground live call must keep its execution protocol")
            }
        }

        let host = Arc::new(ForegroundHost::default());
        let script = ScriptTool {
            timeout: Some(Duration::from_secs(15)),
        };
        let source = json!({"code": "return await tools.foreground_subagent({key:'same', prompt:'one answer'});"});
        for rounds in [false, true] {
            host.rounds
                .store(rounds, std::sync::atomic::Ordering::Relaxed);
            let outcome = script
                .invoke_with_host(
                    source.clone(),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation: Default::default(),
                    },
                    None,
                    host.clone(),
                )
                .await;
            let Outcome::Structured { data, .. } = outcome else {
                panic!("Code Mode foreground startup could not be replayed: {outcome:?}");
            };
            assert!(
                data["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("original result")
            );
        }
    }

    #[tokio::test]
    async fn codemode_quickjs_restores_startup_inputs_and_original_deadline() {
        #[derive(Default)]
        struct ReplayHost {
            saved: Mutex<Option<CodeModeStart>>,
            stalled: std::sync::atomic::AtomicBool,
            waiting: tokio::sync::Notify,
        }
        #[async_trait::async_trait]
        impl ToolHost for ReplayHost {
            fn tools(&self) -> Vec<ToolSpec> {
                let name = if self.saved.lock().unwrap().is_some() {
                    "replacement"
                } else {
                    "first"
                };
                vec![ToolSpec {
                    name: name.into(),
                    description: name.into(),
                    parameters: json!({"type":"object"}),
                }]
            }
            fn supports_code_mode_start(&self) -> bool {
                true
            }
            async fn code_mode_start(
                &self,
                mut candidate: CodeModeStart,
            ) -> ExtensionResult<CodeModeStart> {
                if self.stalled.load(std::sync::atomic::Ordering::SeqCst) {
                    self.waiting.notify_one();
                    return std::future::pending().await;
                }
                let mut saved = self.saved.lock().unwrap();
                if let Some(saved) = saved.as_ref() {
                    return Ok(saved.clone());
                }
                candidate.started_at_millis = 1234;
                *saved = Some(candidate.clone());
                Ok(candidate)
            }
            async fn call(&self, _: &str, _: Value) -> Outcome {
                unreachable!("the fixture only reads declarations")
            }
        }

        let script = ScriptTool { timeout: None };
        let host = Arc::new(ReplayHost::default());
        let code = r#"store("observation", {
            clock: Date.now(), constructed: new Date().getTime(),
            dateFunctionMatches: Date() === new Date(1234).toString(),
            iso: new Date(0).toISOString(),
            random: [Math.random(), Math.random()],
            catalog: ALL_TOOLS.map(tool => tool.name), original: load("input")
        });"#;
        async fn execute(
            script: &ScriptTool,
            host: Arc<dyn ToolHost>,
            code: &str,
            id: u8,
            previous: &ExtensionState,
        ) -> ToolReply {
            let context = ToolContext {
                operation_id: format!("0000000{id}-0000-0000-0000-000000000001")
                    .parse()
                    .unwrap(),
                cancellation: Default::default(),
            };
            script
                .invoke_transaction(json!({"code":code}), context, Some(previous), host)
                .await
        }
        let original = ExtensionState {
            version: 1,
            data: json!({"input":"initial"}),
        };
        let changed = ExtensionState {
            version: 1,
            data: json!({"input":"replacement"}),
        };
        let first = execute(&script, host.clone(), code, 1, &original)
            .await
            .state
            .unwrap()
            .data;
        let replay = execute(&script, host.clone(), code, 2, &changed)
            .await
            .state
            .unwrap()
            .data;
        assert_eq!(first, replay);
        let observation = &replay["observation"];
        assert_eq!(observation["clock"], 1234);
        assert_eq!(observation["constructed"], 1234);
        assert_eq!(observation["dateFunctionMatches"], true);
        assert_eq!(observation["iso"], "1970-01-01T00:00:00.000Z");
        assert_eq!(observation["catalog"], json!(["first"]));
        assert_eq!(observation["original"], "initial");
        assert_ne!(observation["random"][0], observation["random"][1]);

        let changed_script = execute(&script, host.clone(), "text('different')", 3, &changed).await;
        assert!(
            matches!(changed_script.outcome, Outcome::Failed(message) if message.contains("different script or VM"))
        );
        host.saved.lock().unwrap().as_mut().unwrap().timeout_millis = Some(50);
        let expired = execute(&script, host.clone(), code, 4, &changed).await;
        assert!(
            matches!(expired.outcome, Outcome::Failed(message) if message.contains("after 50 ms"))
        );
        assert!(expired.state.is_none());

        host.stalled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let token = pi_rs_core::CancellationToken::new();
        let blocked = script.invoke_transaction(
            json!({"code":code}),
            ToolContext {
                operation_id: "00000005-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: token.clone(),
            },
            Some(&changed),
            host.clone(),
        );
        tokio::pin!(blocked);
        tokio::select! {
            _ = host.waiting.notified() => {},
            reply = &mut blocked => panic!("startup returned early: {:?}", reply.outcome),
        }
        token.cancel();
        let cancelled = tokio::time::timeout(Duration::from_secs(1), blocked)
            .await
            .unwrap();
        assert!(
            matches!(cancelled.outcome, Outcome::Failed(message) if message.contains("cancelled during Code Mode startup"))
        );
    }

    #[test]
    fn codemode_declares_the_raw_source_grammar_for_compatible_providers() {
        let mut registry = pi_rs_core::Registry::default();
        registry.register(Arc::new(Codemode::default())).unwrap();
        let declarations = registry.active_tool_declarations();
        assert_eq!(declarations.len(), 1);
        let (syntax, definition, property) =
            pi_rs_core::resolve_openai_tool_grammar(&declarations[0])
                .unwrap()
                .unwrap();
        assert_eq!(syntax, pi_rs_core::ToolGrammarSyntax::Lark);
        assert_eq!(definition, SOURCE_GRAMMAR);
        assert_eq!(property, "code");
    }

    #[test]
    fn options_report_unknown_fields_in_javascript_key_order() {
        for (directive, first) in [
            (r#"{"other":0,"42":0,"7":0}"#, "7"),
            (r#"{"other":0,"01":0,"4294967295":0}"#, "other"),
            (r#"{"other":0,"01":0,"0":0}"#, "0"),
        ] {
            let code = format!("// @options: {directive}\ntext(1)");
            let error = options(&code, None).err().expect("unknown option");
            assert!(error.ends_with(&format!("got `{first}`")), "{error}");
        }
    }

    #[test]
    fn options_match_reference_source_validation() {
        let maximum = Some(Duration::from_secs(2));
        let (parsed, source) = options(
            "  // @options: {\"max_output_tokens\":0,\"timeout_ms\":25}\r\ntext(1)",
            maximum,
        )
        .unwrap();
        assert_eq!(parsed.max_output_tokens, 0);
        assert_eq!(parsed.timeout, Some(Duration::from_millis(25)));
        assert_eq!(source, "\ntext(1)");
        let (parsed, source) = options(
            "\u{feff}// @options: \u{feff}{\"max_output_tokens\":2}\u{feff}\ntext(1)",
            maximum,
        )
        .unwrap();
        assert_eq!(parsed.max_output_tokens, 2);
        assert_eq!(source, "\ntext(1)");
        for (invalid, expected) in [
            (
                "\u{feff}",
                "Expected JavaScript source text (non-empty). Provide JS only",
            ),
            ("text(1)\n\u{feff}// @options: {}", "found one on line 2"),
            (
                "// @options: {\ntext(1)",
                "Expected property name or '}' in JSON",
            ),
        ] {
            assert!(options(invalid, maximum).err().unwrap().contains(expected));
        }
        assert_eq!(options("\u{0085}", maximum).unwrap().1, "\u{0085}");
        for invalid in [
            "",
            "// @options: {}",
            "// @options: {}\n  ",
            "// @options: {\"yield\":1}\ntext(1)",
            "// @options: {\"timeout_ms\":null}\ntext(1)",
            "// @options: {\"timeout_ms\":2147483648}\ntext(1)",
            "// @options: {\"max_output_tokens\":1.5}\ntext(1)",
            "text(1)\n // @options: {}",
        ] {
            assert!(options(invalid, maximum).is_err(), "accepted {invalid:?}");
        }
        let reply = run("  // @options: {\"timeout_ms\":20}\nwhile (true) {}", None);
        assert!(matches!(reply.outcome, Outcome::Failed(_)));
        assert!(matches!(
            run("// @options: {\"yield\":1}\nstore('x', 1)", None).outcome,
            Outcome::Failed(_)
        ));
    }
    #[test]
    fn deadlines_are_optional_and_explicit_limits_are_combined() {
        assert_eq!(options("text(1)", None).unwrap().0.timeout, None);
        assert_eq!(
            options("// @options: {\"timeout_ms\":40}\ntext(1)", None)
                .unwrap()
                .0
                .timeout,
            Some(Duration::from_millis(40))
        );
        assert_eq!(
            options(
                "// @options: {\"timeout_ms\":40}\ntext(1)",
                Some(Duration::from_millis(20))
            )
            .unwrap()
            .0
            .timeout,
            Some(Duration::from_millis(20))
        );
    }
    #[tokio::test]
    async fn unbounded_script_honors_cancellation_during_host_call() {
        let cancellation = pi_rs_core::CancellationToken::new();
        let started = Arc::new(tokio::sync::Notify::new());
        let host = Arc::new(StartedHost {
            started: started.clone(),
            wait_for_cancellation: true,
        });
        let run = ScriptTool { timeout: None };
        let (reply, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                run.invoke_transaction(
                    json!({"code":"await tools.started({})"}),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation: cancellation.clone(),
                    },
                    None,
                    host,
                ),
                async {
                    started.notified().await;
                    cancellation.cancel();
                }
            )
        })
        .await
        .expect("expected pending host call to be cancelled");
        assert!(matches!(reply.outcome, Outcome::Failed(message) if message.contains("cancelled")));
    }

    struct StartedHost {
        started: Arc<tokio::sync::Notify>,
        wait_for_cancellation: bool,
    }
    #[async_trait::async_trait]
    impl ToolHost for StartedHost {
        fn cancellation_safe_calls(&self) -> bool {
            true
        }
        fn tools(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "started".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }]
        }
        async fn call(&self, _: &str, _: Value) -> Outcome {
            self.started.notify_one();
            if self.wait_for_cancellation {
                std::future::pending::<()>().await;
            }
            Outcome::Succeeded("ready".into())
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn current_thread_cancels_unbounded_cpu_loop() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let cancellation = pi_rs_core::CancellationToken::new();
        let started = Arc::new(tokio::sync::Notify::new());
        let (stop_watchdog, watchdog_stopped) = std::sync::mpsc::channel::<()>();
        let watchdog_fired = Arc::new(AtomicBool::new(false));
        let watchdog = {
            let cancellation = cancellation.clone();
            let watchdog_fired = watchdog_fired.clone();
            std::thread::spawn(move || {
                if watchdog_stopped
                    .recv_timeout(Duration::from_secs(3))
                    .is_err()
                {
                    watchdog_fired.store(true, Ordering::SeqCst);
                    cancellation.cancel();
                }
            })
        };
        let script_cancel = cancellation.clone();
        let host = Arc::new(StartedHost {
            started: started.clone(),
            wait_for_cancellation: false,
        });
        let script = tokio::spawn(async move {
            ScriptTool { timeout: None }.invoke_transaction(
                json!({"code":"await tools.started({}); store('uncommitted', true); while (true) {}"}),
                ToolContext { operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(), cancellation: script_cancel },
                None, host,
            ).await
        });
        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancellation.cancel();
        let reply = tokio::time::timeout(Duration::from_secs(1), script)
            .await
            .unwrap()
            .unwrap();
        let _ = stop_watchdog.send(());
        watchdog.join().unwrap();
        assert!(
            !watchdog_fired.load(Ordering::SeqCst),
            "current-thread executor was blocked"
        );
        assert!(matches!(reply.outcome, Outcome::Failed(message) if message.contains("cancelled")));
        assert!(reply.state.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_invocation_stops_busy_worker() {
        let started = Arc::new(tokio::sync::Notify::new());
        let host = Arc::new(StartedHost {
            started: started.clone(),
            wait_for_cancellation: false,
        });
        let weak_host = Arc::downgrade(&host);
        let cancellation = pi_rs_core::CancellationToken::new();
        let watchdog_cancel = cancellation.clone();
        let (stop_watchdog, watchdog_stopped) = std::sync::mpsc::channel::<()>();
        let watchdog = std::thread::spawn(move || {
            if watchdog_stopped
                .recv_timeout(Duration::from_secs(3))
                .is_err()
            {
                watchdog_cancel.cancel();
            }
        });
        let script = tokio::spawn(async move {
            ScriptTool { timeout: None }
                .invoke_transaction(
                    json!({"code":"await tools.started({}); while (true) {}"}),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation,
                    },
                    None,
                    host,
                )
                .await
        });
        started.notified().await;
        script.abort();
        let _ = script.await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak_host.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("worker kept running after invocation was dropped");
        let _ = stop_watchdog.send(());
        watchdog.join().unwrap();
    }
    #[test]
    fn deadline_expires_while_blocking_worker_startup_is_queued() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let (occupied, occupied_rx) = tokio::sync::oneshot::channel();
                let (release, release_rx) = tokio::sync::oneshot::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    occupied.send(()).unwrap();
                    let _ = release_rx.blocking_recv();
                });
                occupied_rx.await.unwrap();
                let started = Arc::new(tokio::sync::Notify::new());
                let host = Arc::new(StartedHost {
                    started: started.clone(),
                    wait_for_cancellation: false,
                });
                let reply = tokio::time::timeout(
                    Duration::from_secs(5),
                    ScriptTool { timeout: None }.invoke_transaction(
                        json!({"code":"// @options: {\"timeout_ms\":100}\nawait tools.started({}); store('discard', true);"}),
                        ToolContext {
                            operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                            cancellation: Default::default(),
                        },
                        None,
                        host,
                    ),
                )
                .await
                .expect("timeout reply must not wait for the blocking pool");
                assert!(matches!(
                    reply.outcome,
                    Outcome::Failed(message)
                        if message.contains("after 100 ms while waiting for codemode worker startup")
                            && message.contains("The script did not start.")
                ));
                assert!(reply.state.is_none());
                assert!(!blocker.is_finished());
                release.send(()).unwrap();
                blocker.await.unwrap();
                // Let Tokio process the aborted job from the queue.
                tokio::task::spawn_blocking(|| {}).await.unwrap();
                assert!(tokio::time::timeout(Duration::ZERO, started.notified()).await.is_err());
            });
    }

    struct RecordingHost {
        started: Mutex<Option<tokio::sync::oneshot::Sender<pi_rs_core::CancellationToken>>>,
        release_formatter: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    #[async_trait::async_trait]
    impl ToolHost for RecordingHost {
        fn tools(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "started".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }]
        }

        async fn call(&self, _: &str, _: Value) -> Outcome {
            unreachable!("expected a scoped nested call");
        }

        async fn call_with_cancellation(
            &self,
            _: &str,
            _: Value,
            cancellation: pi_rs_core::CancellationToken,
        ) -> Outcome {
            // Queue ahead of the formatter while the only blocking thread
            // still belongs to the script worker.
            let release = self.release_formatter.lock().unwrap().take().unwrap();
            tokio::task::spawn_blocking(move || {
                let _ = release.blocking_recv();
            });
            self.started
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(cancellation)
                .unwrap();
            std::future::pending().await
        }
    }

    #[test]
    fn deadline_cancels_nested_call_before_formatting_and_keeps_partial_image() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let (started, started_rx) = tokio::sync::oneshot::channel();
                let (release, release_rx) = tokio::sync::oneshot::channel();
                let host = Arc::new(RecordingHost {
                    started: Mutex::new(Some(started)),
                    release_formatter: Mutex::new(Some(release_rx)),
                });
                let script = tokio::spawn(async move {
                    ScriptTool { timeout: None }
                        .invoke_transaction(
                            json!({"code": concat!(
                                "// @options: {\"timeout_ms\":1000}\n",
                                "text('partial'); ",
                                "image({type:'image', mimeType:'image/png', data:'iVBORw0KGgo='}); ",
                                "store('discard', true); await tools.started({});"
                            )}),
                            ToolContext {
                                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                                cancellation: Default::default(),
                            },
                            None,
                            host,
                        )
                        .await
                });
                let nested = tokio::time::timeout(Duration::from_secs(5), started_rx)
                    .await
                    .expect("nested call did not start")
                    .unwrap();

                tokio::time::timeout(Duration::from_secs(5), nested.cancelled())
                    .await
                    .expect("nested call must receive cancellation before formatting");
                assert!(!script.is_finished());
                release.send(()).unwrap();

                let reply = tokio::time::timeout(Duration::from_secs(5), script)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(reply.state.is_none());
                assert!(reply.outcome.is_error());
                let Outcome::Structured { data, .. } = reply.outcome else {
                    panic!("a timed-out image should remain structured");
                };
                let content = data["content"].as_array().unwrap();
                let text = content
                    .iter()
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                for line in text.lines() {
                    if let Some(path) = line.strip_prefix("Image saved to ") {
                        std::fs::remove_file(path).unwrap();
                    }
                }
                assert!(text.contains("partial"));
                assert!(text.contains("Script timed out: Execution timed out after 1000 ms"));
                assert!(content.iter().any(|block| *block == json!({
                    "type":"image","mimeType":"image/png","data":"iVBORw0KGgo="
                })));
            });
    }

    #[tokio::test]
    async fn script_deadline_reports_timeout_for_compute_and_host_waits() {
        let host = Arc::new(StartedHost {
            started: Arc::new(tokio::sync::Notify::new()),
            wait_for_cancellation: true,
        });
        for operation in ["while (true) {}", "await tools.started({});"] {
            let reply = ScriptTool { timeout: None }
                .invoke_transaction(
                    json!({"code":format!(
                        "// @options: {{\"timeout_ms\":250}}\ntext('partial'); store('discard', true); {operation}",
                    )}),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation: Default::default(),
                    },
                    None,
                    host.clone(),
                )
                .await;
            let Outcome::Failed(message) = reply.outcome else {
                panic!("expected a deadline failure for {operation}");
            };
            assert!(message.contains("partial"), "{operation}: {message}");
            assert!(
                message.contains("Script timed out: Execution timed out after 250 ms"),
                "{operation}: {message}"
            );
            assert!(reply.state.is_none());
        }
        tokio::time::timeout(Duration::ZERO, host.started.notified())
            .await
            .expect("the host-wait case must reach the nested call");
    }

    #[tokio::test]
    async fn explicit_host_deadline_interrupts_busy_script() {
        let reply = ScriptTool { timeout: None }
            .invoke_transaction_with_timeout(
                json!({"code":"while (true) {}"}),
                ToolContext {
                    operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                    cancellation: Default::default(),
                },
                None,
                Arc::new(Host),
                Some(Duration::from_millis(20)),
            )
            .await;
        assert!(matches!(reply.outcome, Outcome::Failed(_)));
    }
    #[test]
    fn scripts_call_tools_and_commit_private_store_without_io_globals() {
        let reply = run(
            "text([typeof process, typeof require, typeof fetch, typeof setTimeout]); text(await tools.echo({text:'hello'})); console.log('log', 1); store('value', {n:7}); return load('value').n;",
            None,
        );
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!("{:?}", reply.outcome);
        };
        let text = data["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("undefined"));
        assert!(text.contains("hello"));
        assert!(text.contains("log 1"));
        assert_eq!(reply.state.as_ref().unwrap().data["value"]["n"], 7);
        assert!(!data.to_string().contains("\"value\""));
        let next = run("return load('value').n", reply.state.as_ref());
        assert!(next.outcome.tool_content().contains('7'));
    }
    #[test]
    fn failed_scripts_keep_output_and_rollback_store() {
        let state = ExtensionState {
            version: 1,
            data: json!({"value":1}),
        };
        let reply = run(
            "store('value',2); text('partial output'); throw new Error('fixture failure');",
            Some(&state),
        );
        assert!(reply.state.is_none());
        assert!(
            matches!(&reply.outcome, Outcome::Failed(message) if message.contains("partial output") && message.contains("fixture failure"))
        );
        assert_eq!(state.data["value"], 1);
    }
    #[test]
    fn store_requires_string_keys_and_enforces_value_boundaries() {
        let reply = run(
            r#"
            const attempt = f => { try { f(); return 'ok'; } catch (error) { return error.name; } };
            const longKey = 'k'.repeat(1100);
            text([
                attempt(() => store(1, 'bad')),
                attempt(() => load({})),
                attempt(() => store('function', () => 1)),
                attempt(() => store('maximum', 'x'.repeat(262142))),
                attempt(() => store('too-big', 'x'.repeat(262143))),
                attempt(() => store(longKey, 7)),
                load(longKey)
            ]);
        "#,
            None,
        );
        let Outcome::Structured { data, .. } = &reply.outcome else {
            panic!("{:?}", reply.outcome)
        };
        assert!(
            data["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains(r#"["TypeError","TypeError","TypeError","ok","RangeError","ok",7]"#),
            "{data}"
        );
        let state = reply.state.unwrap();
        assert_eq!(state.data["k".repeat(1100)], 7);
        assert!(state.data.get("1").is_none());
        assert!(state.data.get("too-big").is_none());
    }

    #[test]
    fn store_counts_special_keys_and_rolls_back_rejected_replacements() {
        let reply = run(
            r#"
            const attempt = f => { try { f(); return 'ok'; } catch (error) { return error.name; } };
            for (const key of ['a', 'b', 'c']) store(key, 'x'.repeat(262142));
            text([
                attempt(() => store('__proto__', 'y'.repeat(262131))),
                attempt(() => store('__proto__', 'y'.repeat(262130))),
                attempt(() => store('z', 0)),
                load('__proto__').length
            ]);
        "#,
            None,
        );
        let Outcome::Structured { data, .. } = &reply.outcome else {
            panic!("{:?}", reply.outcome)
        };
        assert!(
            data["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains(r#"["RangeError","ok","RangeError",262130]"#),
            "{data}"
        );
        let state = reply.state.unwrap();
        assert_eq!(state.data["__proto__"].as_str().unwrap().len(), 262130);
        assert!(state.data.get("z").is_none());
        let next = run(
            "text(load('__proto__').length); store('a', 'small'); store('z', 0); store('__proto__', undefined);",
            Some(&state),
        );
        assert!(next.outcome.tool_content().contains("262130"));
        let next_state = next.state.unwrap();
        assert_eq!(next_state.data["z"], 0);
        assert!(next_state.data.get("__proto__").is_none());
    }

    #[test]
    fn oversized_restored_store_can_be_reduced_one_key_at_a_time() {
        let state = ExtensionState {
            version: 1,
            data: json!({
                "a":"x".repeat(210000), "b":"x".repeat(210000), "c":"x".repeat(210000),
                "d":"x".repeat(210000), "e":"x".repeat(210000), "f":"x".repeat(210000)
            }),
        };
        let reply = run(
            "store('a', undefined); store('b', undefined); return load('c').length",
            Some(&state),
        );
        assert!(matches!(&reply.outcome, Outcome::Structured { .. }));
        let next = reply.state.unwrap();
        assert!(next.data.get("a").is_none());
        assert!(next.data.get("b").is_none());
        assert_eq!(next.data["c"].as_str().unwrap().len(), 210000);
    }
    #[test]
    fn reentrant_store_serialization_uses_current_entry_size() {
        let replacement = run(
            r#"
            const attempt = f => { try { f(); return 'ok'; } catch (error) { return error.name; } };
            for (const key of ['a', 'b', 'c']) store(key, 'x'.repeat(262142));
            store('target', 'small');
            text(attempt(() => store('target', {toJSON() {
                store('target', 'y'.repeat(262130));
                return 'z'.repeat(100);
            }})));
        "#,
            None,
        );
        let Outcome::Structured { data, .. } = &replacement.outcome else {
            panic!("{:?}", replacement.outcome)
        };
        assert!(data["content"][0]["text"].as_str().unwrap().ends_with("ok"));
        assert_eq!(
            replacement.state.unwrap().data["target"]
                .as_str()
                .unwrap()
                .len(),
            100
        );

        let deletion = run(
            r#"
            const attempt = f => { try { f(); return 'ok'; } catch (error) { return error.name; } };
            for (const key of ['a', 'b', 'c']) store(key, 'x'.repeat(262142));
            store('target', 'y'.repeat(262130));
            store('target', {toJSON() { store('target', undefined); return 'n'; }});
            text(attempt(() => store('overflow', 'z'.repeat(262140))));
        "#,
            None,
        );
        let Outcome::Structured { data, .. } = &deletion.outcome else {
            panic!("{:?}", deletion.outcome)
        };
        assert!(
            data["content"][0]["text"]
                .as_str()
                .unwrap()
                .ends_with("RangeError")
        );
        let state = deletion.state.unwrap();
        assert_eq!(state.data["target"], "n");
        assert!(state.data.get("overflow").is_none());
    }
    #[tokio::test]
    async fn output_limits_terminate_even_when_caught() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct CountingHost(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl ToolHost for CountingHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                ["side_effect", MODEL_OPERATION]
                    .into_iter()
                    .map(|name| ToolSpec {
                        name: name.into(),
                        description: String::new(),
                        parameters: json!({"type":"object"}),
                    })
                    .collect()
            }
            async fn call(&self, _: &str, _: Value) -> Outcome {
                self.0.fetch_add(1, Ordering::SeqCst);
                Outcome::Succeeded(String::new())
            }
        }
        for (overflow, after, calls_before) in [
            (
                "text('x'.repeat(16 * 1024 * 1024 + 1))",
                "await tools.side_effect({})",
                0,
            ),
            (
                "text('')",
                "await models.getModelsOfType('image')",
                MAX_ITEMS,
            ),
            (
                "text('x'.repeat(16 * 1024 * 1024 + 1))",
                "while (true) {}",
                0,
            ),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let code = format!(
                "store('uncommitted', true); try {{ {overflow}; }} catch (_) {{}} {after}; store('later', true);"
            );
            let sink = Arc::new(Mutex::new(Output {
                calls: calls_before,
                ..Output::default()
            }));
            let result = tokio::time::timeout(
                Duration::from_secs(15),
                evaluate(
                    &code,
                    ScriptInput::Live(json!({})),
                    Arc::new(CountingHost(calls.clone())),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation: Default::default(),
                    },
                    None,
                    sink.clone(),
                    None,
                ),
            )
            .await
            .expect("output limit must stop the worker");
            assert!(result.is_err());
            assert!(sink.lock().unwrap().limit_exceeded);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
        let reply = ScriptTool { timeout: None }
            .invoke_transaction(
                json!({"code":"store('uncommitted', true); try { text('x'.repeat(16 * 1024 * 1024 + 1)); } catch (_) { exit(); }"}),
                ToolContext { operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(), cancellation: Default::default() },
                None,
                Arc::new(Host),
            )
            .await;
        assert!(
            matches!(reply.outcome, Outcome::Failed(message) if message.contains("Script output limit exceeded"))
        );
        assert!(reply.state.is_none());
    }
    #[tokio::test]
    async fn output_breach_cancels_tokens_of_already_queued_calls() {
        struct QueuedHost {
            tokens: Mutex<Vec<pi_rs_core::CancellationToken>>,
            changed: tokio::sync::Notify,
        }
        #[async_trait::async_trait]
        impl ToolHost for QueuedHost {
            fn tools(&self) -> Vec<ToolSpec> {
                ["hold", "write", "ready"]
                    .into_iter()
                    .map(|name| ToolSpec {
                        name: name.into(),
                        description: String::new(),
                        parameters: json!({"type":"object"}),
                    })
                    .collect()
            }
            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("codemode must pass its invocation cancellation token")
            }
            async fn call_with_cancellation(
                &self,
                name: &str,
                _: Value,
                cancellation: pi_rs_core::CancellationToken,
            ) -> Outcome {
                if name == "ready" {
                    loop {
                        let notified = self.changed.notified();
                        if self.tokens.lock().unwrap().len() == 2 {
                            break;
                        }
                        notified.await;
                    }
                    return Outcome::Succeeded("queued".into());
                }
                self.tokens.lock().unwrap().push(cancellation.clone());
                self.changed.notify_one();
                cancellation.cancelled().await;
                Outcome::Skipped("cancelled".into())
            }
        }
        let host = Arc::new(QueuedHost {
            tokens: Mutex::new(vec![]),
            changed: tokio::sync::Notify::new(),
        });
        let parent = pi_rs_core::CancellationToken::new();
        let reply = tokio::time::timeout(Duration::from_secs(10), ScriptTool { timeout: None }.invoke_transaction(
            json!({"code":"tools.hold({}); tools.write({}); await tools.ready({}); try { text('x'.repeat(16 * 1024 * 1024 + 1)); } catch (_) {}"}),
            ToolContext { operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(), cancellation: parent.clone() }, None, host.clone(),
        )).await.expect("script stalled before output breach");
        assert!(
            matches!(reply.outcome, Outcome::Failed(message) if message.contains("Script output limit exceeded"))
        );
        assert!(!parent.is_cancelled());
        let tokens = host.tokens.lock().unwrap();
        assert_eq!(tokens.len(), 2);
        assert!(tokens.iter().all(|token| token.is_cancelled()));
    }
    #[test]
    fn deadline_interrupts_busy_loops_and_unresolved_promises() {
        for source in ["while (true) {}", "await new Promise(() => {})"] {
            let started = Instant::now();
            let reply = run(
                &format!("// @options: {{\"timeout_ms\":20}}\n{source}"),
                None,
            );
            assert!(matches!(reply.outcome, Outcome::Failed(_)));
            assert!(started.elapsed() < Duration::from_secs(1));
        }
    }

    #[tokio::test]
    async fn startup_progress_acknowledgement_does_not_trigger_promise_liveness() {
        struct AcknowledgingHost(Mutex<Option<tokio::sync::oneshot::Receiver<()>>>);

        #[async_trait::async_trait]
        impl ToolHost for AcknowledgingHost {
            fn tools(&self) -> Vec<ToolSpec> {
                Vec::new()
            }

            fn supports_progress(&self) -> bool {
                true
            }

            async fn report_progress(&self, value: Value) -> ExtensionResult<()> {
                assert_eq!(value["details"]["calls"], json!([]));
                let ack = self.0.lock().unwrap().take().expect("startup progress");
                ack.await
                    .map_err(|_| "startup acknowledgement dropped".into())
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("text-only script must not call a tool");
            }
        }

        for cancel in [false, true] {
            let (acknowledge, ack) = tokio::sync::oneshot::channel();
            let host = Arc::new(AcknowledgingHost(Mutex::new(Some(ack))));
            let cancellation = pi_rs_core::CancellationToken::new();
            let sink = Arc::new(Mutex::new(Output::default()));
            let mut script = std::pin::pin!(evaluate(
                "text('hello')",
                ScriptInput::Live(json!({})),
                host.clone(),
                ToolContext {
                    operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                    cancellation: cancellation.clone(),
                },
                None,
                sink.clone(),
                Some(Arc::new(tokio::sync::Mutex::new(NestedProgress {
                    operation: "fixture".into(),
                    calls: Vec::new(),
                    omitted: 0,
                    byte_omissions: 0,
                }))),
            ));

            assert!(futures_util::poll!(&mut script).is_pending());
            assert!(host.0.lock().unwrap().is_none());
            assert!(sink.lock().unwrap().items.is_empty());

            if cancel {
                cancellation.cancel();
                let Poll::Ready(Err(error)) = futures_util::poll!(&mut script) else {
                    panic!(
                        "cancellation must release the script while the acknowledgement is pending"
                    );
                };
                assert_eq!(error, "Script cancelled");
                assert!(acknowledge.is_closed());
                assert!(sink.lock().unwrap().items.is_empty());
            } else {
                acknowledge.send(()).unwrap();
                assert!(script.await.unwrap().unwrap().ok);
                assert!(
                    matches!(&sink.lock().unwrap().items[..], [Item::Text(text)] if text == "hello")
                );
            }
        }
    }

    #[tokio::test]
    async fn unresolved_promise_fails_without_a_deadline() {
        struct DelayedHost;

        #[async_trait::async_trait]
        impl ToolHost for DelayedHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: "fixture".into(),
                    description: "Wait for a fixture response".into(),
                    parameters: json!({"type": "object"}),
                }]
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Outcome::Succeeded("fixture returned".into())
            }
        }

        for source in [
            "text('before stall'); await new Promise(() => {});",
            "text(await tools.fixture({})); await new Promise(() => {});",
        ] {
            let reply = tokio::time::timeout(
                Duration::from_secs(5),
                ScriptTool { timeout: None }.invoke_transaction(
                    json!({"code":source}),
                    ToolContext {
                        operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                        cancellation: Default::default(),
                    },
                    None,
                    Arc::new(DelayedHost),
                ),
            )
            .await
            .expect("an idle script must release its worker with no configured deadline");
            let Outcome::Failed(error) = reply.outcome else {
                panic!("unresolved script unexpectedly completed");
            };
            let output = if source.contains("tools.fixture") {
                "fixture returned"
            } else {
                "before stall"
            };
            assert!(
                error.contains(output) && error.contains("promise that can never settle"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn discovery_validates_arguments_and_preserves_requested_limit() {
        struct Catalogue;
        #[async_trait::async_trait]
        impl ToolHost for Catalogue {
            fn tools(&self) -> Vec<ToolSpec> {
                (0..1001)
                    .map(|index| ToolSpec {
                        name: format!("fixture_{index}"),
                        description: "Fixture matching search".into(),
                        parameters: json!({"type":"object"}),
                    })
                    .collect()
            }

            async fn call(&self, _name: &str, _arguments: Value) -> Outcome {
                panic!("discovery must not invoke tools")
            }
        }
        let script = r#"
            for (const [invoke, expected] of [
                [() => searchTools(undefined), "searchTools() expects a query string"],
                [() => searchTools(3), "searchTools() expects a query string"],
                ...[0, -1, 1.5, "2", true].map(limit => [
                    () => searchTools("fixture", {limit}), "searchTools() limit must be a positive integer",
                ]),
                [() => searchTools("fixture", {namespace: 3}), "searchTools() namespace must be a string"],
                [() => describeTool(42), "describeTool() expects a tool name"],
                [() => describeNamespace(undefined), "describeNamespace() expects a namespace name"],
            ]) {
                let error;
                try { await invoke(); } catch (caught) { error = caught; }
                if (!error?.message.includes(expected)) throw new Error("Missing validation: " + expected);
            }
            const counts = [];
            for (const limit of [undefined, null, NaN, Infinity, 1, 1001, 1e100]) {
                counts.push((await searchTools("fixture", {limit})).length);
            }
            counts.push((await searchTools("fixture", {namespace: "", limit: 2})).length);
            counts.push((await searchTools("fixture", {namespace: "pi", limit: 2})).length);
            counts.push((await searchTools("fixture", {namespace: "missing", limit: 2})).length);
            text(JSON.stringify(counts));
        "#;
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(10)),
        }
        .invoke_transaction(
            json!({"code":script}),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(Catalogue),
        )
        .await;
        let output = reply.outcome.tool_content();
        assert!(!reply.outcome.is_error(), "{output}");
        assert!(output.contains("[8,8,8,8,1,1001,1001,2,2,0]"), "{output}");
    }

    #[test]
    fn api_renders_tool_signatures() {
        let reply = run(r#"text(await api("echo"));"#, None);
        let output = reply.outcome.tool_content();
        assert!(!reply.outcome.is_error(), "{output}");
        assert!(output.contains("tools.echo(args:"), "{output}");
        assert!(output.contains("Promise<unknown>"), "{output}");
    }

    #[test]
    fn output_types_render_composed_schemas() {
        let schema = json!({
            "type": "object",
            "properties": {
                "nullable": {"type": ["object", "null"], "properties": {"ok": {"type": "boolean"}}},
                "choices": {"items": {"oneOf": [{"type": "string"}, {"type": "null"}, {"type": "string"}]}},
                "rows": {"type": "array", "items": {"allOf": [
                    {"anyOf": [{"type": "string"}, {"type": "null"}]},
                    {"enum": ["ready", "queued"]},
                    {}
                ]}},
                "lookup": {"additionalProperties": {"type": ["integer", "null"]}},
                "literals": {"type": "array", "items": {"const": "a | b & c"}}
            }
        });
        assert_eq!(
            render_type(&schema, true, None),
            concat!(
                "{ nullable?: { ok?: boolean } | null; choices?: (string | null)[]; ",
                r#"rows?: ((string | null) & ("ready" | "queued"))[]; "#,
                r#"lookup?: Record<string, number | null>; literals?: "a | b & c"[] }"#,
            )
        );
    }

    #[test]
    fn output_types_keep_constraints_alongside_references_and_composition() {
        let schema = json!({
            "properties": {
                "all": {
                    "type": "object",
                    "properties": {"id": {"type": "string"}},
                    "required": ["id"],
                    "allOf": [{"type": "object", "properties": {"active": {"type": "boolean"}}, "required": ["active"]}]
                },
                "either": {"type": ["string", "null"], "anyOf": [{"const": "ready"}, {"type": "null"}]},
                "ref": {
                    "$ref": "#/$defs/NullableResult",
                    "properties": {"cursor": {"type": "string"}},
                    "required": ["cursor"]
                },
                "requiredOnly": {"$ref": "#/$defs/NullableResult", "required": ["items"]},
                "refEnum": {"$ref": "#/$defs/Text", "enum": ["ready", "queued"]},
                "unknown": {"allOf": [{}], "type": "integer"}
            },
            "$defs": {
                "NullableResult": {
                    "type": ["object", "null"],
                    "properties": {"items": {"type": "array", "items": {"type": "string"}}}
                },
                "Text": {"type": "string"}
            }
        });
        assert_eq!(
            render_type(&schema, true, None),
            concat!(
                "{ all?: { active: boolean } & { id: string }; ",
                r#"either?: ("ready" | null) & (string | null); "#,
                "ref?: ({ items?: string[] } | null) & ({ cursor: string } | null | boolean | number | string | unknown[]); ",
                "requiredOnly?: ({ items?: string[] } | null) & ({ items: unknown } | null | boolean | number | string | unknown[]); ",
                r#"refEnum?: string & ("ready" | "queued"); unknown?: number }"#,
            )
        );
    }

    #[test]
    fn output_compositions_keep_kind_specific_values_and_item_constraints() {
        let schema = json!({
            "properties": {
                "text": {"type": "string", "allOf": [{"required": ["id"]}]},
                "array": {"allOf": [
                    {"type": "array"},
                    {"properties": {"flag": {"type": "boolean"}}, "items": {"type": "string"}}
                ]},
                "reference": {"$ref": "#/$defs/Properties", "const": null},
                "mixed": {"type": ["object", "array"], "items": {"type": "integer"}},
                "nested": {"allOf": [
                    {"type": "object", "properties": {"value": {"required": ["id"]}}, "required": ["value"]},
                    {"type": "object", "properties": {"value": {"type": "string"}}, "required": ["value"]}
                ]}
            },
            "$defs": {"Properties": {"properties": {"id": {"type": "string"}}}}
        });
        assert_eq!(
            render_type(&schema, true, None),
            concat!(
                "{ text?: ({ id: unknown } | null | boolean | number | string | unknown[]) & string; ",
                "array?: unknown[] & ({ flag?: boolean } & Record<string, unknown> | null | boolean | number | string | string[]); ",
                "reference?: ({ id?: string } | null | boolean | number | string | unknown[]) & null; ",
                "mixed?: object & Record<string, unknown> | number[]; ",
                "nested?: { value: { id: unknown } | null | boolean | number | string | unknown[] } & { value: string } }",
            )
        );
    }

    #[test]
    fn output_types_widen_index_signatures_to_cover_fixed_fields() {
        let schema = json!({
            "properties": {
                "mixed": {
                    "title": "Mixed",
                    "properties": {"label": {"type": "string"}, "count": {"type": "integer"}, "copies": {"type": "integer"}},
                    "required": ["label"],
                    "additionalProperties": {"type": ["boolean", "null"]}
                },
                "untyped": {"properties": {"metadata": {}}, "additionalProperties": {"type": "boolean"}},
                "closed": {"properties": {"label": {"type": "string"}}, "additionalProperties": false}
            }
        });
        let mut aliases = NamedTypes::new();
        assert_eq!(
            render_type(&schema, true, Some(&mut aliases)),
            "{ mixed?: Mixed; untyped?: { metadata?: unknown; [key: string]: unknown }; closed?: { label?: string } }"
        );
        assert_eq!(
            aliases,
            vec![(
                "Mixed".into(),
                "{ label: string; count?: number; copies?: number; [key: string]: boolean | null | string | number | undefined }".into(),
            )]
        );
    }

    #[test]
    fn output_aliases_inline_keywords_and_renderer_type_names() {
        let fields: serde_json::Map<String, Value> =
            ["string", "class", "Promise", "Record", "Array", "$Valid"]
                .into_iter()
                .map(|title| {
                    (
                        title.into(),
                        json!({"title": title, "properties": {"value": {"type": "number"}}}),
                    )
                })
                .collect();
        let schema = json!({"properties": fields});
        let mut aliases = NamedTypes::new();
        let output = render_type(&schema, true, Some(&mut aliases));
        assert_eq!(
            aliases,
            vec![("$Valid".to_owned(), "{ value?: number }".to_owned())]
        );
        for title in ["string", "class", "Promise", "Record", "Array"] {
            assert!(
                output.contains(&format!("{title}?: {{ value?: number }}")),
                "{output}"
            );
        }
        assert!(output.contains("$Valid?: $Valid"), "{output}");
    }

    #[test]
    fn script_member_lookup_allows_unique_spellings_without_changing_discovery() {
        let reply = run(
            r#"
            if (tools.Echo !== tools.echo || tools["E-c.h_O"] !== tools.echo ||
                models.Classify !== models.classify ||
                models.get_available_of_type !== models.getAvailableOfType) {
                throw new Error("expected the existing callable");
            }
            if (!("echo" in tools) || "Echo" in tools || "absent" in tools ||
                tools.toString !== undefined || JSON.stringify(tools) !== "{}" ||
                (await tools) !== tools || !Object.isFrozen(tools) || !Object.isFrozen(models)) {
                throw new Error("lookup changed the catalog");
            }
            let error;
            try { void tools.cho; } catch (e) { error = e; }
            if (!(error instanceof TypeError) ||
                !error.message.includes("Did you mean tools.echo?") ||
                !error.message.includes('await api("cho")')) {
                throw new Error("missing discovery hint: " + error);
            }
            return await tools.Echo({text: "matched existing host tool"});
            "#,
            None,
        );
        assert!(
            matches!(reply.outcome, Outcome::Structured { .. })
                && reply
                    .outcome
                    .tool_content()
                    .contains("matched existing host tool"),
            "{:?}",
            reply.outcome
        );
    }

    #[tokio::test]
    async fn script_member_lookup_resolves_namespaces_and_rejects_ambiguous_names() {
        struct Catalog;

        #[async_trait::async_trait]
        impl ToolHost for Catalog {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                [
                    "web-search",
                    "web__status",
                    "web__search__detail",
                    "echo",
                    "e-cho",
                    "mcp__docs__list_users",
                    "mcp__docs__deep__count",
                    "mcp__docs__v2___search",
                    "mcp__changes__up_date",
                    "mcp__changes__update__preview",
                    "mcp__docs_v2__search",
                    "mcp__docsv2__search",
                    "mcp__docsv2__unique",
                    "mcp__lab__info",
                    "mcp___lab__info",
                    "mcp__wiki__list",
                    "mcp__wiki___search",
                    "mcp__wiki____edit",
                    "mcp__name__list_users",
                    "mcp__length__list_users",
                ]
                .into_iter()
                .map(|name| ToolSpec {
                    name: name.into(),
                    description: String::new(),
                    parameters: json!({"type": "object"}),
                })
                .collect()
            }

            async fn call(&self, name: &str, arguments: Value) -> Outcome {
                if matches!(
                    name,
                    "mcp__docs_v2__search" | "mcp__docsv2__search" | "mcp__wiki___search"
                ) {
                    return Outcome::Succeeded(name.into());
                }
                assert_eq!(name, "web-search");
                assert_eq!(arguments["query"], "example");
                Outcome::Succeeded("found".into())
            }
        }

        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({ "code": r#"
                const docs = tools.mcp.docs;
                if (docs !== tools.mcp__docs || tools.MCP.Docs.ListUsers !== tools.mcp__docs__list_users ||
                    tools.mcp.docs__deep__Count !== docs.deep.count ||
                    docs.deep.count !== tools.mcp__docs__deep__count || "mcp" in tools ||
                    Object.keys(docs).sort().join(",") !== "deep__count,list_users" || !Object.isFrozen(docs)) {
                    throw new Error("wrong namespace members");
                }
                for (const [member, expected] of [
                    [tools.mcp.docs_v2.search, tools.mcp__docs_v2__search],
                    [tools.mcp.docsv2.search, tools.mcp__docsv2__search],
                    [tools.MCP.docs_v2.search, tools.mcp__docs_v2__search],
                    [tools.mcp.name.list_users, tools.mcp__name__list_users],
                    [tools.mcp.length.list_users, tools.mcp__length__list_users],
                ]) {
                    if (typeof member !== "function" || member !== expected) throw new Error("wrong MCP route");
                }
                if (tools.mcp.lab.info !== tools.mcp__lab__info ||
                    tools.mcp.lab.Info !== tools.mcp__lab__info ||
                    tools.mcp.lab.info === tools.mcp___lab__info ||
                    tools.Web__Search !== tools.WebSearch || tools.Web___Search !== tools.WebSearch) {
                    throw new Error("wrong delimiter handling");
                }
                if (tools.mcp.changes.update.preview !== tools.mcp__changes__update__preview ||
                    tools.mcp.changes.up_date !== tools.mcp__changes__up_date ||
                    await tools.mcp.docsv2.Search() !== "mcp__docsv2__search") {
                    throw new Error("namespace resolved to a sibling or shadowed an unrelated member");
                }
                if (await tools.mcp__wiki___search() !== "mcp__wiki___search" ||
                    tools.mcp.wiki.list !== tools.mcp__wiki__list) {
                    throw new Error("exact name lost next to an ambiguous separator");
                }
                for (const server of ["docs_v2", "docsv2"]) {
                    const expected = "mcp__" + server + "__search";
                    if (await tools.MCP[server + "__Search"]() !== expected ||
                        await tools["mcp__" + server + "__Search"]() !== expected) {
                        throw new Error("wrong server " + server);
                    }
                }
                for (const [read, hint] of [
                    [() => tools.Echo, "Did you mean tools.echo, tools.e_cho?"],
                    [() => tools.mcp.Lab.Info, "Ambiguous namespace"],
                    [() => tools.mcp._lab.info, "Ambiguous namespace"],
                    [() => tools.mcp__LAB__INFO, "Ambiguous namespace"],
                    [() => tools.mcp.changes.update(), "is a namespace"],
                    [() => tools.mcp.wiki__Search, "Ambiguous namespace"],
                    [() => tools.mcp__wiki__Search, "Ambiguous namespace"],
                    [() => tools.mcp.wiki.search, "Ambiguous namespace"],
                    [() => tools.mcp.wiki_.list, "Ambiguous namespace"],
                    [() => tools.mcp.wiki__Edit, "Ambiguous namespace"],
                    [() => tools.mcp.docs_v2__Unique, "does not exist"],
                    [() => tools.mcp__docs_v2__Unique, "does not exist"],
                    [() => tools.mcp.DocsV2__Unique, "Ambiguous namespace"],
                    [() => tools.mcp.DocsV2.search, "Ambiguous namespace"],
                    [() => tools.MCP__DOCSV2.search, "Ambiguous namespace"],
                    [() => docs(), "is a namespace"],
                    [() => docs.Unknown, 'await api("mcp__docs.Unknown")'],
                ]) {
                    let error;
                    try { read(); } catch (e) { error = e; }
                    if (!(error instanceof TypeError) || !error.message.includes(hint)) {
                        throw new Error("expected " + hint + ", got " + error);
                    }
                }
                return await tools.WebSearch({query: "example"});
            "# }),
            ToolContext {
                operation_id: Default::default(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(Catalog),
        )
        .await;
        assert!(
            matches!(reply.outcome, Outcome::Structured { .. })
                && reply.outcome.tool_content().contains("found"),
            "{:?}",
            reply.outcome
        );
    }

    #[tokio::test]
    async fn script_member_lookup_respects_registered_servers_and_flat_collisions() {
        struct Registered;

        #[async_trait::async_trait]
        impl ToolHost for Registered {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                [
                    "web-search",
                    "web__search",
                    "mcpdocs__status",
                    "mcp__docs__list",
                    "mcp__docs__list_users",
                    "mcp__docs__name__status",
                    "mcp__docs__v2__up_date",
                    "mcp__docs__v2__update",
                    "mcp__docs__deep__count",
                    "mcp__docs__v2_preview__run",
                    "mcp__docsv2__preview",
                    "mcp__docs__v2__search",
                    "mcp__docs__V_3__search",
                    "mcp__docs__v3__search",
                    "mcp__docs__v4_search",
                    "mcp__DOCS__v4__search",
                    "mcp__lab__info",
                    "mcp___lab__info",
                    "mcp__lab___list",
                ]
                .into_iter()
                .map(|name| ToolSpec {
                    name: name.into(),
                    description: String::new(),
                    parameters: json!({"type": "object"}),
                })
                .collect()
            }

            fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
                [
                    ("mcp__docs__list", "mcp__docs"),
                    ("mcp__docs__list_users", "mcp__docs"),
                    ("mcp__docs__name__status", "mcp__docs__name"),
                    ("mcp__docs__v2__up_date", "mcp__docs"),
                    ("mcp__docs__v2__update", "mcp__docs__v2"),
                    ("mcp__docs__deep__count", "mcp__docs"),
                    ("mcp__docs__v2_preview__run", "mcp__docs"),
                    ("mcp__docsv2__preview", "mcp__docsv2"),
                    ("mcp__docs__v2__search", "mcp__docs__v2"),
                    ("mcp__docs__V_3__search", "mcp__docs"),
                    ("mcp__docs__v3__search", "mcp__docs__v3"),
                    ("mcp__docs__v4_search", "mcp__docs"),
                    ("mcp__DOCS__v4__search", "mcp__DOCS__v4"),
                    ("mcp__lab__info", "mcp__lab"),
                    ("mcp___lab__info", "mcp___lab"),
                    ("mcp__lab___list", "mcp__lab_"),
                ]
                .into_iter()
                .map(|(name, owner)| (name.into(), owner.into()))
                .collect()
            }

            async fn call(&self, name: &str, _: Value) -> Outcome {
                Outcome::Succeeded(name.into())
            }
        }

        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({ "code": r#"
                const v2 = await describeNamespace("mcp__docs__v2");
                if (v2?.name !== "mcp__docs__v2" ||
                    v2.tools.map(tool => tool.name).sort().join(",") !== "mcp__docs__v2__search,mcp__docs__v2__update")
                    throw new Error("wrong namespace membership " + JSON.stringify(v2));
                const docs = tools["mcp__docs"];
                if (!String(docs).startsWith("function ")) {
                    throw new Error("could not stringify the docs namespace");
                }
                const parent = await describeNamespace("docs");
                if (!parent.tools.some(tool => tool.name === "mcp__docs__v2__up_date") ||
                    parent.tools.some(tool => tool.name === "mcp__docs__v2__search"))
                    throw new Error("nested tool ownership was inferred from its name");
                const hits = await searchTools("search", {namespace: "docs__v2"});
                if (hits.length !== 1 || hits[0].name !== "mcp__docs__v2__search" ||
                    (await searchTools("search", {namespace: "mcp__docs"})).some(tool => tool.name === hits[0].name))
                    throw new Error("search crossed namespaces " + JSON.stringify(hits));
                if (await describeNamespace("docs__missing") !== undefined)
                    throw new Error("missing namespace resolved to its parent");
                for (const read of [
                    () => docs.name,
                    () => tools.Web__Search, () => tools.WebSearch,
                    () => tools.mcp.docs.V2Search, () => tools.mcp.docs.v2.Search,
                    () => tools.mcp.docs.v2__Search, () => tools.mcp.lab.List,
                    () => tools.mcp.docs.V2Update, () => tools.mcp__docs.V2Update,
                    () => tools.mcp.docs___V2Preview.Run,
                    () => tools.mcp.Lab.Info, () => tools.mcp.docs__v2.Update,
                    () => tools.MCP__Docs__V2.Update, () => tools.mcp.docs__v2__Update,
                    () => tools.mcp.docs.v3.search,
                    () => tools.MCP.Docs.V_3.Search,
                    () => tools.mcp.docs.V_3__search,
                    () => tools.mcp.docs__V_3__search,
                    () => tools.McpDocsV3Search,
                    () => tools.mcp.DOCS__v4__search,
                    () => tools.mcp["D-O-C-S__V-4__Search"],
                    () => tools.MCP__Docs__V4__Search,
                    () => tools.mcp.DOCS__V4Search,
                    () => tools.mcp.docs.V4Search,
                ]) {
                    let error;
                    try { read(); } catch (e) { error = e; }
                    if (!(error instanceof TypeError)) throw new Error("unexpected route: " + read);
                }
                if (await tools["web-search"]() !== "web-search" ||
                    await tools.web__search() !== "web__search" ||
                    await tools.McpDocs__ListUsers() !== "mcp__docs__list_users" ||
                    await tools["mcp__docs__name"].status() !== "mcp__docs__name__status" ||
                    await tools.mcp__docs__v2__up_date() !== "mcp__docs__v2__up_date" ||
                    await tools.mcp__docs__v2__update() !== "mcp__docs__v2__update" ||
                    await tools.mcp.docs.deep.Count() !== "mcp__docs__deep__count" ||
                    await tools.mcp.docs__V2Preview.Run() !== "mcp__docs__v2_preview__run" ||
                    await tools.mcp.docsv2.Preview() !== "mcp__docsv2__preview" ||
                    await tools.mcp__docs__v2__search() !== "mcp__docs__v2__search" ||
                    await tools.mcp__docs__V_3__search() !== "mcp__docs__V_3__search" ||
                    await tools.mcp__docs__v3__search() !== "mcp__docs__v3__search" ||
                    await tools.mcp.docs.v4_search() !== "mcp__docs__v4_search" ||
                    await tools.mcp__DOCS__v4__search() !== "mcp__DOCS__v4__search" ||
                    await tools.mcp.lab.Info() !== "mcp__lab__info" ||
                    await tools.mcp___lab__info() !== "mcp___lab__info" ||
                    await tools.mcp__lab___list() !== "mcp__lab___list") {
                    throw new Error("routed to a different server");
                }
                return "correct destination";
            "# }),
            ToolContext {
                operation_id: Default::default(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(Registered),
        )
        .await;
        assert!(
            matches!(reply.outcome, Outcome::Structured { .. })
                && reply.outcome.tool_content().contains("correct destination"),
            "{:?}",
            reply.outcome
        );
    }

    #[tokio::test]
    async fn mixed_mcp_members_and_api_keep_the_selected_server() {
        const REGISTERED: &[(&str, &str)] = &[
            ("mcp__docs__v2__lookup", "mcp__docs"),
            ("mcp__docs_v2__status", "mcp__docs_v2"),
            ("mcp__docs_v2__nested__read", "mcp__docs_v2"),
            ("mcp__docs_v2__failed", "mcp__docs_v2"),
            ("mcp__Docs_V2__failed", "mcp__Docs_V2"),
            ("mcp__docsv2__inspect", "mcp__docsv2"),
            ("mcp__guides__v2__lookup", "mcp__guides"),
            ("mcp___lab__info", "mcp___lab"),
            ("mcp__notes__v2__lookup", "mcp__notes"),
            ("mcp__notes__v2__status", "mcp__notes__v2"),
            ("mcp__docs__notes__read", "mcp__docs"),
            ("mcp__docs__notes_status", "mcp__docs"),
            ("mcp__docs__constructor", "mcp__docs"),
            ("mcp__docs__constructor__status", "mcp__docs__constructor"),
        ];

        struct Catalog(Mutex<Vec<String>>);

        #[async_trait::async_trait]
        impl ToolHost for Catalog {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                REGISTERED
                    .iter()
                    .map(|&(name, _)| ToolSpec {
                        name: name.into(),
                        description: String::new(),
                        parameters: json!({"type": "object"}),
                    })
                    .collect()
            }

            fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
                REGISTERED
                    .iter()
                    .map(|&(name, owner)| (name.into(), owner.into()))
                    .collect()
            }

            async fn call(&self, name: &str, _: Value) -> Outcome {
                self.0.lock().unwrap().push(name.into());
                if name == "mcp__docs_v2__failed" {
                    return Outcome::Failed("selected server failed".into());
                }
                Outcome::Succeeded(name.into())
            }
        }

        let host = Arc::new(Catalog(Mutex::new(Vec::new())));
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({ "code": r#"
                for (const [call, message] of [
                    [() => tools.mcp.docs_v2.Lookup(), "tools.mcp__docs_v2.Lookup does not exist"],
                    [() => tools.mcp.docs_v2__Lookup(), "tools.mcp__docs_v2.Lookup does not exist"],
                    [() => tools.MCP["docs_v2__Look-Up"](), "does not exist"],
                    [() => tools.mcp__docs_v2__Lookup(), "does not exist"],
                    [() => tools.mcp.guides_v2__Lookup(), "does not exist"],
                    [() => tools.mcp.DOCSV2__Lookup(), "Ambiguous namespace"],
                    [() => tools.mcp.Lab__Info(), "Ambiguous namespace"],
                    [() => tools.mcp.docs.notes.Status(), "does not exist"],
                    [() => tools.mcp.docs.notes__Status(), "does not exist"],
                    [() => tools.mcp.docs.constructor(), "Ambiguous namespace"],
                ]) {
                    let error;
                    try { await call(); } catch (caught) { error = caught; }
                    if (!(error instanceof TypeError) || !error.message.includes(message)) {
                        throw Error("unexpected route: " + call + " returned " + error);
                    }
                }
                let error;
                try { await tools.mcp.docs_v2__Failed(); } catch (caught) { error = caught; }
                if (!error?.message.includes("selected server failed")) throw Error(String(error));
                if (await tools.mcp__docs__v2__lookup() !== "mcp__docs__v2__lookup" ||
                    await tools.mcp.Docs_V2__Failed() !== "mcp__Docs_V2__failed" ||
                    await tools.mcp.docsv2__Inspect() !== "mcp__docsv2__inspect" ||
                    await tools.mcp.docs_v2__Nested.Read() !== "mcp__docs_v2__nested__read" ||
                    await tools.mcp__docs__constructor() !== "mcp__docs__constructor") {
                    throw Error("wrong MCP route");
                }

                for (const selector of [
                    "mcp.docs_v2__Lookup", "mcp__docs_v2.Lookup", "MCP/docs_v2/LOOKUP",
                    "mcp.guides_v2__Lookup", "mcp.DOCSV2.Lookup",
                    "mcp__docs__v2.Lookup", "docs__v2.Lookup", "mcp.Lab.Info",
                    "mcp__notes__v2.Lookup",
                    "mcp.docs.notes.Status", "mcp.docs.notes__Status",
                ]) {
                    const answer = await api(selector);
                    if (!answer.startsWith("// no namespace or tool named")) throw Error(answer);
                }
                for (const [selector, expected] of [
                    ["mcp.docs_v2.Failed", "mcp__docs_v2__failed"],
                    ["docs_v2.Failed", "mcp__docs_v2__failed"],
                    ["MCP/Docs_V2/FAILED", "mcp__Docs_V2__failed"],
                    ["mcp.docs_v2__Sta-tus", "mcp__docs_v2__status"],
                    ["mcp.docs_v2__Nested.Read", "mcp__docs_v2__nested__read"],
                    ["mcp__docs__v2__lookup", "mcp__docs__v2__lookup"],
                    ["mcp___lab__info", "mcp___lab__info"],
                    ["mcp__notes__v2__lookup", "mcp__notes__v2__lookup"],
                    ["mcp__notes__v2.Status", "mcp__notes__v2__status"],
                ]) {
                    const answer = await api(selector);
                    if (!answer.includes("tools." + expected + "(") ||
                        answer.split("tools.").length !== 2) throw Error(answer);
                }
                return "selected server preserved";
            "# }),
            ToolContext {
                operation_id: Default::default(),
                cancellation: Default::default(),
            },
            None,
            host.clone(),
        )
        .await;
        let output = reply.outcome.tool_content();
        assert!(!reply.outcome.is_error(), "{output}");
        assert!(output.contains("selected server preserved"), "{output}");
        assert_eq!(
            *host.0.lock().unwrap(),
            [
                "mcp__docs_v2__failed",
                "mcp__docs__v2__lookup",
                "mcp__Docs_V2__failed",
                "mcp__docsv2__inspect",
                "mcp__docs_v2__nested__read",
                "mcp__docs__constructor",
            ]
        );
    }

    #[tokio::test]
    async fn shortened_mcp_tools_reserve_their_registered_server() {
        const REGISTERED: &[(&str, &str)] = &[
            (
                "mcp__s_ssssssssssssssssssssssssssssssssssssssssssssssss_4c71fa80",
                "mcp__s_ssssssssssssssssssssssssssssssssssssssssssssssss",
            ),
            (
                "mcp__sssssssssssssssssssssssssssssssssssssssssssssssss__delete_x",
                "mcp__sssssssssssssssssssssssssssssssssssssssssssssssss",
            ),
            (
                "mcp__uuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuu__cece3be9",
                "mcp__uuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuu_",
            ),
            (
                "mcp__uuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuu__delete_x",
                "mcp__uuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuu",
            ),
            ("mcp__notes__v2__lookup", "mcp__notes"),
            (
                "mcp__notes__v2__very_long_member_very_long_member_very__a04928df",
                "mcp__notes__v2",
            ),
            ("mcp__notes__v2", "mcp__notes"),
        ];

        struct Catalog(Mutex<Vec<String>>);

        #[async_trait::async_trait]
        impl ToolHost for Catalog {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                REGISTERED
                    .iter()
                    .map(|&(name, _)| ToolSpec {
                        name: name.into(),
                        description: String::new(),
                        parameters: json!({"type": "object"}),
                    })
                    .collect()
            }

            fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
                REGISTERED
                    .iter()
                    .map(|&(name, owner)| (name.into(), owner.into()))
                    .collect()
            }

            async fn call(&self, name: &str, _: Value) -> Outcome {
                self.0.lock().unwrap().push(name.into());
                Outcome::Succeeded(name.into())
            }
        }

        let host = Arc::new(Catalog(Mutex::new(Vec::new())));
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({ "code": r#"
                const a = "s_" + "s".repeat(48);
                const b = "s".repeat(49);
                const u = "u".repeat(49);
                const flatA = "mcp__" + a + "_4c71fa80";
                const flatB = "mcp__" + b + "__delete_x";
                const hashedU = "mcp__" + u + "__cece3be9";
                const flatU = "mcp__" + u + "__delete_x";
                const flatNotes = "mcp__notes__v2__lookup";
                const flatNotesV2 = "mcp__notes__v2";
                const hashedNotes = "mcp__notes__v2__very_long_member_very_long_member_very__a04928df";

                for (const call of [
                    () => tools.mcp[a + "__Delete_X"](),
                    () => tools.mcp[a].Delete_X(),
                    () => tools["MCP__" + a + "__Delete_X"](),
                    () => tools["mcp__" + a].Delete_X(),
                    () => tools.mcp[b.toUpperCase() + "__Delete_X"](),
                    () => tools.mcp[u + "___Delete_X"](),
                    () => tools.mcp[u + "_"].Delete_X(),
                    () => tools.mcp[u].Cece3be9(),
                    () => tools.mcp[u + "__cece3be9"](),
                    () => tools.mcp.notes.V2(),
                    () => tools.mcp.notes__V2(),
                    () => tools.MCP__notes__V2(),
                    () => tools.mcp.notes.V2.Lookup(),
                    () => tools.mcp.notes__V2__Lookup(),
                ]) {
                    let error;
                    try { await call(); } catch (caught) { error = caught; }
                    if (!(error instanceof TypeError)) throw Error("unexpected route: " + call);
                }
                for (const [call, expected] of [
                    [() => tools[flatA](), flatA],
                    [() => tools.mcp[b + "__Delete_X"](), flatB],
                    [() => tools[hashedU](), hashedU],
                    [() => tools.mcp[u].Delete_X(), flatU],
                    [() => tools[flatNotes](), flatNotes],
                    [() => tools[hashedNotes](), hashedNotes],
                    [() => tools[flatNotesV2](), flatNotesV2],
                ]) {
                    if (await call() !== expected) throw Error("wrong tool for " + call);
                }

                for (const selector of [
                    "mcp." + a + "__Delete_X",
                    "mcp__" + a + ".Delete_X",
                    "MCP__" + a + "__Delete_X",
                    "mcp." + b.toUpperCase() + ".Delete_X",
                    "mcp." + u + "___Delete_X",
                    "mcp__" + u + "_.Delete_X",
                    "mcp." + u + ".Cece3be9",
                    "mcp.notes.V2",
                    "MCP__notes__V_2",
                    "mcp.notes.V2.Lookup",
                    "mcp.notes__V2.Lookup",
                    "MCP__notes__V2__Lookup",
                    "notes__V2__Lookup",
                ]) {
                    const answer = await api(selector);
                    if (!answer.startsWith("// no namespace or tool named")) throw Error(answer);
                }
                for (const [selector, expected] of [
                    [{namespace: "mcp__" + a}, flatA],
                    [{namespace: "mcp__" + u + "_"}, hashedU],
                    [{namespace: "mcp__notes__v2"}, hashedNotes],
                    ["mcp." + b + "__Delete_X", flatB],
                    ["MCP__" + b + "__Delete_X", flatB],
                    [hashedU, hashedU],
                    [flatNotes, flatNotes],
                    [flatNotesV2, flatNotesV2],
                ]) {
                    const answer = await api(selector);
                    if (!answer.includes("tools." + expected + "(") ||
                        answer.split("tools.").length !== 2) throw Error(answer);
                }
                return "shortened owners preserved";
            "# }),
            ToolContext {
                operation_id: Default::default(),
                cancellation: Default::default(),
            },
            None,
            host.clone(),
        )
        .await;
        let output = reply.outcome.tool_content();
        assert!(!reply.outcome.is_error(), "{output}");
        assert!(output.contains("shortened owners preserved"), "{output}");
        let expected: Vec<_> = REGISTERED.iter().map(|&(name, _)| name).collect();
        assert_eq!(host.0.lock().unwrap().as_slice(), expected.as_slice());
    }

    #[tokio::test]
    async fn discovery_uses_registered_mcp_namespaces() {
        const REGISTERED: [(&str, &str); 3] = [
            ("mcp__docs__v2__lookup__preview", "mcp__docs"),
            ("mcp__docs__v2__lookup__item", "mcp__docs__v2"),
            (
                "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5a07568f",
                "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssssssss",
            ),
        ];

        struct Catalogue;

        #[async_trait::async_trait]
        impl ToolHost for Catalogue {
            fn tools(&self) -> Vec<ToolSpec> {
                REGISTERED
                    .iter()
                    .map(|&(name, _)| ToolSpec {
                        name: name.into(),
                        description: "Lookup fixture".into(),
                        parameters: json!({"type": "object"}),
                    })
                    .collect()
            }

            fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
                REGISTERED
                    .iter()
                    .map(|&(name, namespace)| (name.into(), namespace.into()))
                    .collect()
            }

            fn script_tool_original_names(&self) -> BTreeMap<String, String> {
                let (published, namespace) = REGISTERED[2];
                BTreeMap::from([(published.into(), format!("{namespace}__get_widget"))])
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                panic!("discovery must not invoke tools")
            }
        }

        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({"code": r#"
                const expected = {
                    mcp__docs: "mcp__docs__v2__lookup__preview",
                    mcp__docs__v2: "mcp__docs__v2__lookup__item",
                    mcp__ssssssssssssssssssssssssssssssssssssssssssssssssssssss:
                        "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5a07568f",
                };
                const widgets = await searchTools("get_widget");
                if (widgets.length !== 1 || widgets[0].name !== Object.values(expected)[2]) {
                    throw new Error("search did not return the callable shortened name");
                }
                for (const [namespace, tool] of Object.entries(expected)) {
                    for (const selector of [namespace, namespace.slice("mcp__".length)]) {
                        const signature = await api({namespace: selector});
                        if (!signature.includes(`// ${namespace}\n`) ||
                            Object.values(expected).some(name =>
                                signature.includes(`tools.${name}(`) !== (name === tool))) {
                            throw new Error("Wrong API for " + selector + ": " + signature);
                        }
                        const described = await describeNamespace(selector);
                        if (described?.name !== namespace || described.tools.length !== 1 ||
                            described.tools[0].name !== tool) {
                            throw new Error("Wrong description for " + selector);
                        }
                        const found = await searchTools("lookup", {namespace: selector});
                        if (found.length !== 1 || found[0].name !== tool) {
                            throw new Error("Wrong search results for " + selector);
                        }
                    }
                }
                const missing = "mcp__docs__v2__missing";
                if (await describeNamespace(missing) !== undefined ||
                    (await searchTools("lookup", {namespace: missing})).length !== 0) {
                    throw new Error("Unknown namespace resolved to a parent");
                }
                return "registered namespaces matched";
            "#}),
            ToolContext {
                operation_id: Default::default(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(Catalogue),
        )
        .await;
        let output = reply.outcome.tool_content();
        assert!(!reply.outcome.is_error(), "{output}");
        assert!(output.contains("registered namespaces matched"), "{output}");
    }

    #[tokio::test]
    async fn discovery_renders_exact_callable_keys_for_colliding_aliases() {
        struct CollidingTools {
            has_mcp_builtin: bool,
        }

        #[async_trait::async_trait]
        impl ToolHost for CollidingTools {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }

            fn tools(&self) -> Vec<ToolSpec> {
                [
                    "foo-bar",
                    "foo_bar",
                    "3d",
                    "standalone-tool",
                    "ambiguous-tool",
                    "ambiguous.tool",
                    "mcp__builtin__list",
                    "mcp__other__builtin",
                ]
                .into_iter()
                .filter(|name| self.has_mcp_builtin || *name != "mcp__builtin__list")
                .map(|name| ToolSpec {
                    name: name.into(),
                    description: String::new(),
                    parameters: json!({"type": "object"}),
                })
                .collect()
            }

            fn script_output_schemas(&self) -> BTreeMap<String, Arc<Value>> {
                BTreeMap::from([
                    ("foo-bar".into(), Arc::new(json!({"type": "string"}))),
                    ("foo_bar".into(), Arc::new(json!({"type": "integer"}))),
                ])
            }

            async fn call(&self, name: &str, _arguments: Value) -> Outcome {
                if name == "foo_bar" {
                    return Outcome::Structured {
                        data: json!(7),
                        attachments: vec![],
                    };
                }
                Outcome::Succeeded(name.into())
            }
        }

        for has_mcp_builtin in [false, true] {
            let fixture = Arc::new(CollidingTools { has_mcp_builtin });
            let script = ScriptTool {
                timeout: Some(Duration::from_secs(2)),
            };
            let only = !has_mcp_builtin;
            let codemode = Codemode {
                only,
                ..Codemode::default()
            };
            let mut request = ModelRequest {
                model: "fixture".into(),
                messages: Vec::new(),
                tools: std::iter::once(script.spec())
                    .chain(fixture.tools())
                    .collect(),
                max_output_tokens: 16,
            };
            codemode
                .before_request(
                    &mut pi_rs_core::ContextRequest::new(&mut request),
                    RequestPurpose::Turn,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(request.tools.len() == 1, only);
            let help = &request.tools[0].description;
            for callable in [r#"tools["foo-bar"]"#, "tools.foo_bar", r#"tools["3d"]"#] {
                assert_eq!(
                    help.matches(&format!("{callable}(args:")).count(),
                    1,
                    "{help}"
                );
            }

            let reply = script.invoke_transaction(
                json!({"code": r#"
                    const hyphen = await api("foo-bar");
                    const underscore = await api("foo_bar");
                    const all = await api({namespace: "builtin"});
                    const hyphenCall = 'tools["foo-bar"](args:';
                    const underscoreCall = 'tools.foo_bar(args:';
                    if (!hyphen.includes(hyphenCall) || hyphen.includes(underscoreCall)) throw new Error(hyphen);
                    if (!underscore.includes(underscoreCall) || underscore.includes(hyphenCall)) throw new Error(underscore);
                    if (!all.includes(hyphenCall) || !all.includes(underscoreCall) || !all.includes('tools["3d"](args:')) {
                        throw new Error(all);
                    }
                    const hasMcp = ALL_TOOLS.some(tool => tool.name === "mcp__builtin__list");
                    for (const selector of ["mcp__builtin", {namespace: "mcp__builtin"}, {namespace: "MCP__Builtin"}]) {
                        const mcp = await api(selector);
                        if (mcp.includes(hyphenCall) || mcp.includes("tools.mcp__other__builtin(") ||
                            mcp.includes("tools.mcp__builtin__list(") !== hasMcp ||
                            mcp.startsWith("// no namespace or tool named") === hasMcp) {
                            throw new Error(mcp);
                        }
                    }
                    if (all.includes("tools.mcp__builtin__list(")) throw new Error(all);
                    const loose = await api("other.builtin");
                    if (!loose.includes("tools.mcp__other__builtin(")) throw new Error(loose);
                    for (const [key, callee, output] of [
                        ["foo-bar", hyphenCall, "string"],
                        ["foo_bar", underscoreCall, "number"],
                        ["3d", 'tools["3d"](args:', "unknown"],
                    ]) {
                        const described = await describeTool(key);
                        if (described?.name !== key ||
                            !described.declaration.includes(callee) ||
                            !described.declaration.endsWith(`Promise<${output}>;`)) {
                            throw new Error(JSON.stringify(described));
                        }
                    }
                    const alias = await describeTool("standalone_tool");
                    if (alias?.name !== "standalone-tool" || !alias.declaration.includes('tools["standalone-tool"](') ||
                        (await describeTool("ambiguous_tool")) !== undefined) {
                        throw new Error("incorrect alias resolution");
                    }
                    let aliasError;
                    try { await tools.ambiguous_tool(); } catch (e) { aliasError = e; }
                    if (aliasError?.message !== "ambiguous tool alias") throw new Error("ambiguous alias ran");
                    const called = [await tools["foo-bar"](), await tools.foo_bar(), await tools["3d"]()];
                    if (called.join(",") !== "foo-bar,7,3d") throw new Error(called.join(","));
                    return "called exact keys";
                "#}),
                ToolContext {
                    operation_id: Default::default(),
                    cancellation: Default::default(),
                },
                None,
                fixture,
            )
            .await;
            let output = reply.outcome.tool_content();
            assert!(!reply.outcome.is_error(), "{output}");
            assert!(output.contains("called exact keys"), "{output}");
        }
    }

    #[test]
    fn metadata_helpers_and_output_truncation_are_available() {
        let reply = run(
            "const found = await searchTools('reconciliation'); if (found[0]?.name !== 'echo') throw new Error('missing referenced tool'); const declaration = (await describeTool('echo')).declaration; if (!declaration.includes('string')) throw new Error('missing referenced type'); text(declaration); return (await describeNamespace('builtin')).tools.length;",
            None,
        );
        assert!(reply.outcome.tool_content().contains("Echo a value"));
        let reply = run(
            "// @options: {\"max_output_tokens\":10}\ntext('x'.repeat(1000));",
            None,
        );
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!();
        };
        let path = data["full_output_path"].as_str().unwrap();
        assert!(
            std::fs::read_to_string(path)
                .unwrap()
                .contains(&"x".repeat(1000))
        );
        assert!(
            data["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Warning: truncated output")
        );
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn memory_and_stack_limits_reject_excessive_allocations() {
        for code in [
            "new ArrayBuffer(512 * 1024 * 1024)",
            "function recurse() { recurse(); } recurse();",
        ] {
            assert!(matches!(run(code, None).outcome, Outcome::Failed(_)));
        }
        assert!(matches!(
            run("store('huge', 'x'.repeat(262145))", None).outcome,
            Outcome::Failed(_)
        ));
    }
    #[test]
    fn images_preserve_output_order_and_reuse_saved_files() {
        let data = base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\n\0");
        let mut output = Output::default();
        output.emit("text", "before".into(), "").unwrap();
        output.emit("image", data.clone(), "image/png").unwrap();
        output.emit("text", "between".into(), "").unwrap();
        output.emit("image", data, "image/png").unwrap();
        output.emit("text", "after".into(), "").unwrap();
        let value = output
            .finish(
                true,
                Duration::ZERO,
                None,
                10000,
                &pi_rs_core::CancellationToken::new(),
            )
            .unwrap()
            .deliver();
        let blocks = value["content"].as_array().unwrap();
        assert_eq!(
            blocks
                .iter()
                .map(|block| block["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["text", "image", "text", "image", "text"]
        );
        assert!(blocks[0]["text"].as_str().unwrap().contains("before"));
        assert!(blocks[2]["text"].as_str().unwrap().contains("between"));
        assert!(blocks[4]["text"].as_str().unwrap().contains("after"));
        assert_eq!(output.saved_images.len(), 1);
        std::fs::remove_file(
            output
                .saved_images
                .values()
                .next()
                .unwrap()
                .as_ref()
                .unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn image_save_failures_keep_successful_output_and_inline_content() {
        let output = Output {
            items: vec![Item::Image {
                mime: "image/png".into(),
                data: "image".into(),
                path: Err("disk unavailable".into()),
            }],
            ..Output::default()
        };
        let value = output
            .finish(
                true,
                Duration::ZERO,
                None,
                10000,
                &pi_rs_core::CancellationToken::new(),
            )
            .unwrap()
            .deliver();
        assert_eq!(value["isError"], false);
        assert!(
            value["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("could not be saved")
        );
        assert_eq!(value["content"][1]["type"], "image");
    }
    #[test]
    fn incremental_report_matches_untruncated_content() {
        let output = Output {
            items: vec![
                Item::Text("first\n".into()),
                Item::Text("".into()),
                Item::Image {
                    mime: "image/png".into(),
                    data: "image".into(),
                    path: Err("unavailable".into()),
                },
                Item::Text("\nlast".into()),
            ],
            console: vec!["界".into(), "😀\nnext".into()],
            ..Output::default()
        };
        let mut streamed = String::new();
        output.visit_report(
            Some(&Output::header(false, Duration::ZERO)),
            Some("failure"),
            |part| streamed.push_str(part),
        );
        let result = output
            .finish(
                false,
                Duration::ZERO,
                Some("failure"),
                10000,
                &pi_rs_core::CancellationToken::new(),
            )
            .unwrap()
            .deliver();
        let expected = result["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(streamed, expected);
        let truncated = output
            .finish(
                false,
                Duration::ZERO,
                Some("failure"),
                5,
                &pi_rs_core::CancellationToken::new(),
            )
            .unwrap()
            .deliver();
        let path = truncated["full_output_path"].as_str().unwrap();
        assert_eq!(std::fs::read_to_string(path).unwrap(), expected);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn preview_budget_excludes_status_and_image_locations() {
        let cancellation = pi_rs_core::CancellationToken::new();
        let mut output = Output::default();
        let preview = |output: &Output, tokens| {
            output
                .finish(true, Duration::ZERO, None, tokens, &cancellation)
                .unwrap()
                .deliver()
        };
        let silent = preview(&output, 0);
        assert!(silent["full_output_path"].is_null());
        assert_eq!(
            silent["content"][0]["text"],
            Output::header(true, Duration::ZERO)
        );

        let label = "Image saved to /tmp/a-lengthy-image-path.png";
        output.items.push(Item::Image {
            mime: "image/png".into(),
            data: "image".into(),
            path: Ok("/tmp/a-lengthy-image-path.png".into()),
        });
        let image_only = preview(&output, 0);
        assert!(image_only["full_output_path"].is_null());
        assert!(
            image_only["content"][0]["text"]
                .as_str()
                .unwrap()
                .ends_with(label)
        );
        assert_eq!(image_only["content"][1]["type"], "image");

        output.items.insert(0, Item::Text("abcd".into()));
        assert!(preview(&output, 1)["full_output_path"].is_null());
        let Item::Text(text) = &mut output.items[0] else {
            unreachable!()
        };
        text.push('\n');
        let truncated = preview(&output, 1);
        let content = truncated["content"].as_array().unwrap();
        let report = content[0]["text"].as_str().unwrap();
        assert!(report.starts_with(&Output::header(true, Duration::ZERO)));
        assert!(report.contains("original token count: 2"));
        assert!(report.contains("Total output lines: 2\n\nab…1 tokens truncated…d\n"));
        assert_eq!(content[1]["text"], label);
        assert_eq!(content[2]["type"], "image");
        let path = truncated["full_output_path"].as_str().unwrap();
        let transcript = std::fs::read_to_string(path).unwrap();
        assert!(transcript.ends_with(&format!("abcd\n{label}")));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn repeated_image_locations_respect_the_native_result_limit() {
        let cancellation = pi_rs_core::CancellationToken::new();
        let path = format!("/tmp/{}/image.png", "folder/".repeat(130));
        let mut output = Output::default();
        let images = MAX_INLINE_IMAGE_LABEL_BYTES / path.len() + 1;
        for _ in 0..images {
            output.items.push(Item::Image {
                mime: "image/png".into(),
                data: "iVBORw0KGgo=".into(),
                path: Ok(path.clone()),
            });
        }

        for text in [None, Some("text exceeds a one-token budget")] {
            if let Some(text) = text {
                output.items.push(Item::Text(text.into()));
            }
            let result = output
                .finish(true, Duration::ZERO, None, 1, &cancellation)
                .unwrap()
                .deliver();
            assert!(result.to_string().len() <= MAX_INLINE_BYTES);
            let content = result["content"].as_array().unwrap();
            assert!(content.iter().any(|block| {
                block["text"]
                    .as_str()
                    .is_some_and(|line| line.contains("and their locations omitted"))
            }));
            let transcript_path = result["full_output_path"].as_str().unwrap();
            assert!(
                content[0]["text"]
                    .as_str()
                    .unwrap()
                    .contains(&format!("[Full output: {transcript_path}]"))
            );
            let transcript = std::fs::read_to_string(transcript_path).unwrap();
            assert_eq!(transcript.matches(&path).count(), images);
            std::fs::remove_file(transcript_path).unwrap();
        }
    }

    #[test]
    fn output_budget_counts_utf16_and_keeps_supplementary_characters_intact() {
        let cancellation = pi_rs_core::CancellationToken::new();
        let header = "Script completed\nWall time: 0.000s\n";
        let budget = 40;
        let fits = "😀".repeat(budget / 2);
        let output = |text| Output {
            items: vec![Item::Text(text)],
            ..Output::default()
        };
        let fitting = output(fits.clone())
            .finish(true, Duration::ZERO, None, budget / 4, &cancellation)
            .unwrap()
            .deliver();
        assert!(fitting["full_output_path"].is_null());
        let overflowing = format!("{fits}😀");
        assert!(overflowing.chars().count() <= budget);
        let truncated = output(overflowing)
            .finish(true, Duration::ZERO, None, budget / 4, &cancellation)
            .unwrap()
            .deliver();
        let path = truncated["full_output_path"].as_str().unwrap();
        std::fs::remove_file(path).unwrap();

        let budget = 80;
        let prefix = "x".repeat(budget / 2 - 1);
        let suffix = "z".repeat(budget / 2 - 1);
        let text = format!("{prefix}😀{}😀{suffix}", "mid".repeat(20));
        let units = text.encode_utf16().count();
        let result = output(text.clone())
            .finish(true, Duration::ZERO, None, budget / 4, &cancellation)
            .unwrap()
            .deliver();
        let report = result["content"][0]["text"].as_str().unwrap();
        let omitted = (units - budget).div_ceil(4);
        assert!(report.contains(&format!("original token count: {}", units.div_ceil(4))));
        assert!(report.contains(&format!("{prefix}…{omitted} tokens truncated…{suffix}")));
        assert!(!report.contains('😀'));
        let path = result["full_output_path"].as_str().unwrap();
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            format!("{header}{text}")
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn output_counts_utf16_units_across_text_console_and_image() {
        let data = base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\n\0");
        let mut output = Output {
            utf16_units: MAX_OUTPUT - data.len() - 3,
            ..Output::default()
        };
        output.emit("text", "界".into(), "").unwrap();
        output.emit("console", "😀".into(), "").unwrap();
        output.emit("image", data, "image/png").unwrap();
        assert_eq!(output.utf16_units, MAX_OUTPUT);
        assert!(!output.limit_exceeded);
        assert!(output.emit("text", "a".into(), "").is_err());
        assert!(output.limit_exceeded);
        for path in output.saved_images.values().flatten() {
            std::fs::remove_file(path).unwrap();
        }
        let mut output = Output {
            utf16_units: MAX_OUTPUT - 1,
            ..Output::default()
        };
        assert!(output.emit("text", "😀".into(), "").is_err());
        assert_eq!(output.utf16_units, MAX_OUTPUT + 1);
    }

    #[tokio::test]
    async fn unicode_output_boundary_is_enforced_by_script_runtime() {
        for (code, expected_success) in [
            ("text('界'); console.log('😀')", true),
            ("text('界'); console.log('😀'); text('a')", false),
        ] {
            let sink = Arc::new(Mutex::new(Output {
                utf16_units: MAX_OUTPUT - 3,
                ..Output::default()
            }));
            let result = evaluate(
                code,
                ScriptInput::Live(json!({})),
                Arc::new(Host),
                ToolContext {
                    operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                    cancellation: Default::default(),
                },
                Some(ScriptDeadline::new(Instant::now(), Duration::from_secs(10)).unwrap()),
                sink.clone(),
                None,
            )
            .await;
            assert_eq!(result.is_ok(), expected_success);
            assert_eq!(sink.lock().unwrap().limit_exceeded, !expected_success);
        }
    }

    #[tokio::test]
    async fn image_limit_counts_base64_payload_not_wrapper() {
        let data = base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\n\0");
        let sink = Arc::new(Mutex::new(Output {
            utf16_units: MAX_OUTPUT - data.len(),
            ..Output::default()
        }));
        let code =
            format!("image({{type:'image', mimeType:'image/png', data:'{data}', extra:'界😀'}})");
        let result = evaluate(
            &code,
            ScriptInput::Live(json!({})),
            Arc::new(Host),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            Some(ScriptDeadline::new(Instant::now(), Duration::from_secs(10)).unwrap()),
            sink.clone(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.ok);
        let output = sink.lock().unwrap();
        assert_eq!(output.utf16_units, MAX_OUTPUT);
        for path in output.saved_images.values().flatten() {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[tokio::test]
    async fn maximum_size_multibyte_output_is_accepted() {
        let sink = Arc::new(Mutex::new(Output::default()));
        let result = evaluate(
            "text('界'.repeat(16 * 1024 * 1024))",
            ScriptInput::Live(json!({})),
            Arc::new(Host),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            Some(ScriptDeadline::new(Instant::now(), Duration::from_secs(30)).unwrap()),
            sink.clone(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.ok);
        let output = sink.lock().unwrap();
        assert_eq!(output.utf16_units, MAX_OUTPUT);
        assert!(matches!(&output.items[..], [Item::Text(text)] if text.len() == 3 * MAX_OUTPUT));
    }

    #[tokio::test]
    async fn full_invocation_streams_maximum_multibyte_output() {
        let reply = tokio::time::timeout(Duration::from_secs(30), ScriptTool { timeout: None }.invoke_transaction(
            json!({"code":"// @options: {\"max_output_tokens\":10}\ntext('界'.repeat(16 * 1024 * 1024));"}),
            ToolContext { operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(), cancellation: Default::default() },
            None, Arc::new(Host),
        )).await.expect("large output stalled");
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!("expected success")
        };
        let report = data["content"][0]["text"].as_str().unwrap();
        assert!(report.contains("Warning: truncated output"));
        assert!(report.contains("界"));
        assert!(report.len() < 4096);
        let path = data["full_output_path"].as_str().unwrap();
        assert!(std::fs::metadata(path).unwrap().len() >= (3 * MAX_OUTPUT) as u64);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn cancelled_queued_formatter_releases_permit_before_pool_drains() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let (occupied, occupied_rx) = tokio::sync::oneshot::channel();
                let (release, release_rx) = tokio::sync::oneshot::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    occupied.send(()).unwrap();
                    let _ = release_rx.blocking_recv();
                });
                occupied_rx.await.unwrap();

                let workers = WorkerPool::new(|| 1);
                let cancellation = pi_rs_core::CancellationToken::new();
                let permit = acquire_worker(&workers, &cancellation, None, WORKER_WAIT_LIMIT)
                    .await
                    .unwrap();
                let (ran, mut ran_rx) = tokio::sync::oneshot::channel();
                let formatter = format_output(permit, &cancellation, move || {
                    let _ = ran.send(());
                    None
                });
                tokio::pin!(formatter);
                assert!(futures_util::poll!(&mut formatter).is_pending());
                assert_eq!(workers.semaphore.available_permits(), 0);

                cancellation.cancel();
                let output = tokio::time::timeout(Duration::from_secs(2), &mut formatter)
                    .await
                    .expect("a cancelled formatter must return while the blocking pool is full")
                    .unwrap();
                assert!(output.is_none());
                assert_eq!(workers.semaphore.available_permits(), 1);
                assert!(!blocker.is_finished());

                release.send(()).unwrap();
                blocker.await.unwrap();
                tokio::task::spawn_blocking(|| {}).await.unwrap();
                assert!(matches!(
                    ran_rx.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Closed)
                ));
            });
    }

    #[tokio::test]
    async fn dropped_formatting_keeps_worker_bounded_and_removes_transcript() {
        let workers = WorkerPool::new(|| 1);
        let cancellation = pi_rs_core::CancellationToken::new();
        let permit = acquire_worker(&workers, &cancellation, None, WORKER_WAIT_LIMIT)
            .await
            .unwrap();
        let (created, path) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let task = tokio::spawn({
            let cancellation = cancellation.clone();
            async move {
                let _cancel_on_drop = cancellation.clone().drop_guard();
                let formatter_cancel = cancellation.clone();
                let output = format_output(permit, &cancellation, move || {
                    let mut output = Output::default();
                    output.emit("text", "界".repeat(1000), "").unwrap();
                    let formatted = output
                        .finish(true, Duration::ZERO, None, 1, &formatter_cancel)
                        .unwrap();
                    created
                        .send(
                            formatted.value["full_output_path"]
                                .as_str()
                                .unwrap()
                                .to_owned(),
                        )
                        .unwrap();
                    blocked.recv().unwrap();
                    Some(formatted)
                })
                .await
                .unwrap()
                .unwrap();
                output.deliver()
            }
        });
        let path = path.await.unwrap();
        assert!(std::path::Path::new(&path).exists());
        assert_eq!(workers.semaphore.available_permits(), 0);
        task.abort();
        let _ = task.await;
        assert!(cancellation.is_cancelled());
        assert_eq!(workers.semaphore.available_permits(), 0);
        release.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(5), workers.semaphore.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(permit);
        tokio::time::timeout(Duration::from_secs(5), async {
            while std::path::Path::new(&path).exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("undelivered transcript was retained");
    }

    #[test]
    fn formatting_checks_cancellation_between_utf8_safe_chunks() {
        let cancellation = pi_rs_core::CancellationToken::new();
        let mut chunks = 0;
        visit_chunks(&"界".repeat(100_000), &cancellation, |chunk| {
            assert!(chunk.len() <= 64 * 1024);
            chunks += 1;
            cancellation.cancel();
        });
        assert_eq!(chunks, 1);
    }
    #[test]
    fn cancellation_after_keep_before_commit_removes_transcript() {
        let token = pi_rs_core::CancellationToken::new();
        let mut output = Output::default();
        output.emit("text", "界".repeat(1000), "").unwrap();
        let formatted = output
            .finish(true, Duration::ZERO, None, 1, &token)
            .unwrap();
        let path = formatted.value["full_output_path"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut publication = formatted.publish();
        assert!(std::path::Path::new(&path).exists());
        token.cancel();
        assert!(!publication.commit_if_active(&token));
        drop(publication);
        assert!(!std::path::Path::new(&path).exists());

        let token = pi_rs_core::CancellationToken::new();
        let formatted = output
            .finish(true, Duration::ZERO, None, 1, &token)
            .unwrap();
        let path = formatted.value["full_output_path"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut publication = formatted.publish();
        assert!(publication.commit_if_active(&token));
        token.cancel();
        drop(publication);
        assert!(std::path::Path::new(&path).exists());
        std::fs::remove_file(path).unwrap();
    }

    struct DeadlineFormatGate {
        occupied: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    #[async_trait::async_trait]
    impl Tool for DeadlineFormatGate {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "hold_formatter".into(),
                description: "Queue a fixture ahead of the formatter".into(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            let occupied = self.occupied.lock().unwrap().take().unwrap();
            let release = self.release.lock().unwrap().take().unwrap();
            tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                let _ = release.blocking_recv();
            });
            Outcome::Succeeded("queued".into())
        }
    }

    struct DeadlineFormatExtension(Arc<DeadlineFormatGate>);

    impl Extension for DeadlineFormatExtension {
        fn id(&self) -> &str {
            "deadline-format-fixture"
        }

        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![self.0.clone()]
        }
    }

    const SDK_TEST_DEADLINE: Duration = Duration::from_secs(1);

    struct DeadlineModel;
    #[async_trait::async_trait]
    impl pi_rs_core::Model for DeadlineModel {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};
            let events = if let Some(content) = request.messages.iter().find_map(|message| {
                if let Message::Tool { content, .. } = message {
                    Some(content)
                } else {
                    None
                }
            }) {
                assert!(
                    content.contains("Script timed out: Execution timed out after 1000 ms")
                        && content.contains("before-timeout"),
                    "{content}"
                );
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else {
                vec![Ok(ModelEvent::Complete {
                    calls: vec![ToolCall {
                        id: "deadline".into(),
                        name: "codemode".into(),
                        arguments: json!({"code":"text('before-timeout'); store('discard', true); await tools.hold_formatter({}); while (true) {}"}).to_string(),
                    }],
                    usage: None,
                })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    #[test]
    fn public_sdk_explicit_timeouts_interrupt_busy_scripts() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(check_public_sdk_deadline());
    }

    async fn check_public_sdk_deadline() {
        for explicit_limits in [false, true] {
            // Keep the original public struct literal and Duration field usable.
            let extension = Codemode {
                only: false,
                inline_budget: 3000,
                timeout: if explicit_limits {
                    Duration::MAX
                } else {
                    SDK_TEST_DEADLINE
                },
            };
            let (occupied, occupied_rx) = tokio::sync::oneshot::channel();
            let (release, release_rx) = tokio::sync::oneshot::channel();
            let gate = DeadlineFormatGate {
                occupied: Mutex::new(Some(occupied)),
                release: Mutex::new(Some(release_rx)),
            };
            let mut builder = pi_rs_core::SessionBuilder::new(Arc::new(DeadlineModel), "fixture")
                .extension(Arc::new(extension))
                .unwrap()
                .extension(Arc::new(DeadlineFormatExtension(Arc::new(gate))))
                .unwrap();
            if explicit_limits {
                builder = builder.limits(pi_rs_core::Limits {
                    tool_timeout: SDK_TEST_DEADLINE,
                    ..Default::default()
                });
            }
            let mut session = builder.in_memory().unwrap();
            let (answer, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(session.prompt("test"), async {
                    // The queued fixture starts only once QuickJS releases the
                    // sole blocking thread. Keep the formatter queued briefly
                    // after that execution deadline.
                    occupied_rx.await.unwrap();
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    release.send(()).unwrap();
                })
            })
            .await
            .expect("the SDK turn should settle");

            let journal = session.journal().unwrap();
            let operations = journal.operations();
            assert!(
                matches!(&answer, Ok(answer) if answer == "done"),
                "explicit_limits={explicit_limits}: {answer:?}; journal={operations:?}"
            );
            assert!(operations.iter().any(|(invocation, state)| {
                invocation.call.name == "codemode"
                    && matches!(state, pi_rs_core::OperationState::Finished(Outcome::Failed(reason))
                        if reason.contains("Script timed out: Execution timed out after 1000 ms")
                            && reason.contains("before-timeout"))
            }), "{operations:?}");
            assert!(
                journal
                    .extension_states()
                    .get(ID)
                    .is_none_or(|state| state.data.get("discard").is_none())
            );
            drop(journal);
            session.close().await.unwrap();
        }
    }

    struct LargeImageModel;
    #[async_trait::async_trait]
    impl pi_rs_core::Model for LargeImageModel {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};
            let events = if let Some(content) = request.messages.iter().find_map(|message| {
                if let Message::Tool { content, .. } = message {
                    Some(content)
                } else {
                    None
                }
            }) {
                let value: Value = serde_json::from_str(content).unwrap();
                let blocks = value["data"]["content"].as_array().unwrap();
                let image = blocks
                    .iter()
                    .find(|block| block["type"] == "image")
                    .unwrap();
                assert!(image["data"].as_str().unwrap().len() > 1024 * 1024);
                let label = blocks[0]["text"].as_str().unwrap();
                let path = label
                    .lines()
                    .find_map(|line| line.strip_prefix("Image saved to "))
                    .unwrap();
                std::fs::remove_file(path).unwrap();
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else {
                let prefix =
                    base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\n\0");
                let code = format!(
                    "image({{type:'image',mimeType:'image/png',data:'{prefix}'+'AAAA'.repeat(300000)}}); store('saved',true);"
                );
                vec![Ok(ModelEvent::Complete {
                    calls: vec![ToolCall {
                        id: "image-script".into(),
                        name: "codemode".into(),
                        arguments: json!({"code":code}).to_string(),
                    }],
                    usage: None,
                })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }
    #[tokio::test]
    async fn large_inline_images_survive_the_journal_result_limit() {
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(LargeImageModel), "image")
            .extension(Arc::new(Codemode::default()))
            .unwrap()
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("image").await.unwrap(), "done");
        assert_eq!(
            session.journal().unwrap().extension_states()[ID].data["saved"],
            true
        );
        session.close().await.unwrap();
    }

    const HINT_TOOLS: [&str; 6] = [
        "read",
        "mcp__docs__look-up",
        "mcp__docs__find-file",
        "mcp__docs__find_file",
        "disabled",
        "tool_search",
    ];

    struct HintTools;
    impl Extension for HintTools {
        fn id(&self) -> &str {
            "hint-fixtures"
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            HINT_TOOLS
                .iter()
                .map(|&name| Arc::new(HintTool(name)) as Arc<dyn Tool>)
                .collect()
        }
    }

    struct HintTool(&'static str);
    #[async_trait::async_trait]
    impl Tool for HintTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.0.into(),
                description: "A fixture tool".into(),
                parameters: json!({"type":"object"}),
            }
        }
        fn is_model_declarable(&self) -> bool {
            self.0 == "read"
        }
        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded(self.0.into())
        }
    }

    struct HintModel {
        active: bool,
        only: bool,
    }

    #[async_trait::async_trait]
    impl pi_rs_core::Model for HintModel {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};
            let result = |id: &str| {
                request.messages.iter().find_map(|message| match message {
                    Message::Tool {
                        call_id,
                        content,
                        is_error,
                        ..
                    } if call_id == id => Some((content.as_str(), *is_error)),
                    _ => None,
                })
            };
            let fallback = Some((
                "Tool did not start: tool is not registered or advertised",
                true,
            ));
            let events = if result("read").is_some() {
                let assert_hint = |name: &str, callee: &str| {
                    let expected = format!(
                        "Tool did not start: Tool {name} is not available as a direct tool call: call it from a codemode script, as `await {callee}(args)`"
                    );
                    assert_eq!(result(name), Some((expected.as_str(), true)));
                };
                if self.only {
                    assert_hint("read", "tools.read");
                } else {
                    assert_eq!(result("read"), Some(("read", false)));
                }
                if self.active {
                    assert_hint("mcp__docs__look-up", "tools.mcp__docs__look_up");
                    assert_hint("mcp__docs__find-file", r#"tools["mcp__docs__find-file"]"#);
                    let (script, is_error) = result("script").unwrap();
                    assert!(!is_error, "{script}");
                    assert!(
                        script.contains("mcp__docs__look-up,mcp__docs__find-file"),
                        "{script}"
                    );
                } else {
                    assert_eq!(result("mcp__docs__look-up"), fallback);
                    assert_eq!(result("mcp__docs__find-file"), fallback);
                }
                for name in ["unknown", "disabled", "tool_search"] {
                    assert_eq!(result(name), fallback, "{name}");
                }
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else {
                assert_eq!(
                    request.tools.iter().any(|tool| tool.name == ID),
                    self.active
                );
                assert_eq!(
                    request.tools.iter().any(|tool| tool.name == "read"),
                    !self.only
                );
                let mut calls: Vec<_> = [
                    "read",
                    "mcp__docs__look-up",
                    "mcp__docs__find-file",
                    "unknown",
                    "disabled",
                    "tool_search",
                ]
                .into_iter()
                .map(|name| ToolCall {
                    id: name.into(),
                    name: name.into(),
                    arguments: "{}".into(),
                })
                .collect();
                if self.active {
                    calls.push(ToolCall {
                        id: "script".into(),
                        name: ID.into(),
                        arguments: json!({
                            "code": r#"text([await tools.mcp__docs__look_up({}), await tools["mcp__docs__find-file"]({})].join(","))"#
                        })
                        .to_string(),
                    });
                }
                vec![Ok(ModelEvent::Complete { calls, usage: None })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    #[tokio::test]
    async fn direct_call_hints_use_the_active_codemode_catalog() {
        for (active, only) in [(true, false), (true, true), (false, false)] {
            let mut registry = pi_rs_core::Registry::default();
            registry
                .register(Arc::new(Codemode {
                    only,
                    ..Codemode::default()
                }))
                .unwrap();
            registry.register(Arc::new(HintTools)).unwrap();
            registry.retain_tools(|tool| tool.name != "disabled");
            if !active {
                registry.set_active_tools(["read".into()]).unwrap();
            }
            let mut session =
                pi_rs_core::SessionBuilder::new(Arc::new(HintModel { active, only }), "fixture")
                    .registry(registry)
                    .in_memory()
                    .unwrap();
            assert_eq!(session.prompt("Try the tools").await.unwrap(), "done");
        }
    }

    struct ParallelTool(Arc<tokio::sync::Barrier>);
    #[async_trait::async_trait]
    impl Tool for ParallelTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "barrier".into(),
                description: "Concurrent read".into(),
                parameters: json!({"type":"object"}),
            }
        }
        fn execution(&self) -> pi_rs_core::ToolExecution {
            pi_rs_core::ToolExecution::ParallelRead
        }
        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            self.0.wait().await;
            Outcome::Succeeded("read".into())
        }
    }
    struct ParallelExtension(usize);
    impl Extension for ParallelExtension {
        fn id(&self) -> &str {
            "parallel-test"
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(ParallelTool(Arc::new(tokio::sync::Barrier::new(
                self.0,
            ))))]
        }
    }
    struct ParallelModel;
    #[async_trait::async_trait]
    impl pi_rs_core::Model for ParallelModel {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};
            let events = if let Some(content) = request.messages.iter().find_map(|message| {
                if let Message::Tool { content, .. } = message {
                    Some(content)
                } else {
                    None
                }
            }) {
                assert!(content.contains("Script completed"), "{content}");
                assert!(content.contains("read,read"), "{content}");
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else {
                vec![Ok(ModelEvent::Complete {
                    calls: vec![ToolCall {
                        id: "script".into(), name: "codemode".into(),
                        arguments: json!({"code":"text((await Promise.all([tools.barrier({call:1}), tools.barrier({call:2})])).join(','));"}).to_string(),
                    }], usage: None,
                })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }
    #[tokio::test]
    async fn javascript_parallel_calls_use_the_journaled_host() {
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(ParallelModel), "fixture")
            .extension(Arc::new(Codemode::default()))
            .unwrap()
            .extension(Arc::new(ParallelExtension(2)))
            .unwrap()
            .in_memory()
            .unwrap();
        let mut updates = Vec::new();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            session.prompt_with_observer("parallel", &mut |event| {
                if let Some(details) = codemode_update(event) {
                    updates.push(details);
                }
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, "done");
        assert_eq!(updates[0]["calls"], json!([]));
        assert_eq!(updates[1]["calls"][0]["status"], "running");
        assert_eq!(updates[2]["calls"][0]["status"], "running");
        assert_eq!(updates[2]["calls"][1]["status"], "running");
        let calls = updates.last().unwrap()["calls"].as_array().unwrap();
        for (index, call) in calls.iter().enumerate() {
            assert_eq!(call["status"], "ok");
            assert_eq!(call["args"], format!("{{\"call\":{}}}", index + 1));
            assert_eq!(call["id"], updates[2]["calls"][index]["id"]);
            assert!(call["durationMs"].is_u64());
        }
        assert_ne!(calls[0]["id"], calls[1]["id"]);
        assert_eq!(session.journal().unwrap().operations().len(), 3);
        session.close().await.unwrap();
    }

    fn codemode_update(event: pi_rs_core::Notification<'_>) -> Option<Value> {
        if let pi_rs_core::Notification::ToolProgress(
            pi_rs_core::LifecycleEvent::ToolExecutionUpdate {
                tool_name,
                partial_result,
                ..
            },
        ) = event
            && tool_name == ID
        {
            return Some(partial_result["details"].clone());
        }
        None
    }

    #[tokio::test]
    async fn codemode_settles_running_progress_on_sdk_abort_and_script_timeout() {
        use pi_rs_core::{Error, Event, Notification};
        for abort in [true, false] {
            let mut session = pi_rs_core::SessionBuilder::new(Arc::new(ParallelModel), "fixture")
                .extension(Arc::new(Codemode {
                    timeout: if abort {
                        Duration::MAX
                    } else {
                        Duration::from_millis(500)
                    },
                    ..Default::default()
                }))
                .unwrap()
                .extension(Arc::new(ParallelExtension(3)))
                .unwrap()
                .in_memory()
                .unwrap();
            let control = session.controls();
            let mut running = false;
            let mut settled = false;
            let mut root_operation = None;
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                session.prompt_with_observer("cancel", &mut |event| {
                    if let Notification::Committed(record) = &event {
                        match &record.event {
                            Event::Assistant { invocations, .. } => {
                                if let Some(root) =
                                    invocations.iter().find(|tool| tool.call.name == ID)
                                {
                                    root_operation = Some(root.operation_id);
                                }
                            }
                            Event::ToolFinished { operation_id, .. }
                                if Some(*operation_id) == root_operation =>
                            {
                                assert!(
                                    settled,
                                    "the settlement snapshot must precede the parent result"
                                );
                            }
                            _ => {}
                        }
                    }
                    if let Some(details) = codemode_update(event) {
                        let calls = details["calls"].as_array().unwrap();
                        if calls.len() == 2 && calls.iter().all(|call| call["status"] == "running")
                        {
                            running = true;
                            if abort {
                                control.abort();
                            }
                        }
                        if calls.len() == 2
                            && calls.iter().all(|call| call["status"] == "cancelled")
                        {
                            settled = true;
                        }
                    }
                }),
            )
            .await
            .unwrap();
            assert!(running && settled);
            if abort {
                assert!(
                    matches!(result, Err(Error::Cancelled | Error::Reconciliation(_))),
                    "{result:?}"
                );
                assert!(session.journal().unwrap().operations().iter().any(
                    |(invocation, state)| {
                        invocation.call.name == ID
                            && matches!(
                                state,
                                pi_rs_core::OperationState::Finished(Outcome::Unknown(_))
                            )
                    }
                ));
            } else {
                let operations = session.journal().unwrap().operations();
                assert!(
                    matches!(result, Err(Error::Reconciliation(id)) if
                        operations.iter().any(|(call, _)| call.operation_id == id && call.call.name == "barrier")
                    ),
                    "{result:?}"
                );
                // An interrupted child can require reconciliation before the
                // parent finishes formatting its timeout reply.
                let parent = operations
                    .iter()
                    .find(|(call, _)| call.call.name == ID)
                    .unwrap();
                match &parent.1 {
                    pi_rs_core::OperationState::Finished(Outcome::Failed(message)) => {
                        assert!(
                            message.contains("Script timed out: Execution timed out after 500 ms")
                        );
                    }
                    pi_rs_core::OperationState::Finished(Outcome::Unknown(reason)) => {
                        assert_eq!(reason, "cancelled after dispatch was committed");
                    }
                    state => panic!("unexpected parent state: {state:?}"),
                }
            }
            session.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn codemode_progress_keeps_subject_objects_whole_within_the_durable_limit() {
        let host = Host;
        let mut progress = NestedProgress {
            operation: "subject-test".into(),
            calls: Vec::new(),
            omitted: 0,
            byte_omissions: 0,
        };
        let subject = serde_json::Map::from_iter([("path".into(), json!("界".repeat(950)))]);
        for i in 0..MAX_PROGRESS_CALLS {
            let index = progress
                .start(&host, "write", "clipped args")
                .await
                .unwrap();
            let subject = if i == 0 {
                Err("subject callback failed".into())
            } else {
                Ok(subject.clone())
            };
            progress
                .complete(
                    &host,
                    index,
                    Instant::now(),
                    &Outcome::Succeeded(String::new()),
                    Some(subject),
                    false,
                )
                .await;
        }
        let snapshot = progress.snapshot(true);
        let calls = snapshot["details"]["calls"].as_array().unwrap();
        assert!(calls.len() > 1 && calls.len() < MAX_PROGRESS_CALLS);
        assert!(snapshot.to_string().len() < 32 * 1024);
        assert_eq!(
            snapshot["details"]["omittedCalls"],
            MAX_PROGRESS_CALLS - calls.len()
        );
        assert_eq!(calls[0]["diagnostics"][0]["code"], "subject_dropped");
        assert!(calls[0].get("subject").is_none());
        assert!(
            calls[1..]
                .iter()
                .all(|call| call["subject"] == json!(subject))
        );
    }

    #[tokio::test]
    async fn codemode_subject_details_leave_room_for_script_arguments_in_after_checkpoint() {
        struct SubjectHost;

        #[async_trait::async_trait]
        impl ToolHost for SubjectHost {
            fn tools(&self) -> Vec<ToolSpec> {
                Host.tools()
            }

            fn supports_progress(&self) -> bool {
                true
            }

            async fn call(&self, _: &str, _: Value) -> Outcome {
                unreachable!("Code Mode should request subject metadata")
            }

            async fn call_with_subject(
                &self,
                _: &str,
                _: Value,
                _: pi_rs_core::CancellationToken,
            ) -> pi_rs_core::NestedToolReply {
                pi_rs_core::NestedToolReply {
                    outcome: Outcome::Succeeded("done".into()),
                    subject: Some(Ok(serde_json::Map::from_iter([(
                        "path".into(),
                        json!("界".repeat(950)),
                    )]))),
                }
            }
        }

        let arguments = json!({"code": format!(
            "/*{}*/\nfor (let i = 0; i < 32; i++) await tools.echo({{}}); text('finished');",
            "x".repeat(40 * 1024)
        )});
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(5)),
        }
        .invoke_transaction(
            arguments.clone(),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(SubjectHost),
        )
        .await;
        let Outcome::StructuredWithDetails { data, details, .. } = &reply.outcome else {
            panic!("expected bounded subject details: {:?}", reply.outcome);
        };
        assert!(data.to_string().contains("finished"));
        let calls = details["calls"].as_array().unwrap();
        assert!(!calls.is_empty());
        assert_eq!(calls[0]["subject"], json!({"path":"界".repeat(950)}));
        assert_eq!(details["omittedCalls"], 32 - calls.len());
        let checkpoint = json!({
            "version": 1,
            "arguments": arguments,
            "outcome": &reply.outcome,
            "host_error": null,
            "diagnostics": [],
        });
        assert!(checkpoint.to_string().len() <= 65_536);
    }

    #[tokio::test]
    async fn codemode_abort_keeps_omissions_after_the_last_progress_snapshot() {
        use pi_rs_core::{Error, Message, ModelEvent, ModelStream, ToolCall};

        struct WaitingTool(Arc<tokio::sync::Notify>);
        #[async_trait::async_trait]
        impl Tool for WaitingTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "overflow_probe".into(),
                    description: "Reports when the last call is waiting".into(),
                    parameters: json!({"type":"object"}),
                }
            }

            async fn invoke(&self, args: Value, _: ToolContext) -> Outcome {
                if args["wait"] == true {
                    self.0.notify_one();
                    std::future::pending().await
                } else {
                    Outcome::Succeeded("done".into())
                }
            }
        }

        struct Tools(Arc<tokio::sync::Notify>);
        impl Extension for Tools {
            fn id(&self) -> &str {
                "progress-overflow-fixture"
            }

            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                vec![Arc::new(WaitingTool(self.0.clone()))]
            }
        }

        struct OverflowModel;
        #[async_trait::async_trait]
        impl pi_rs_core::Model for OverflowModel {
            async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
                assert!(
                    !request
                        .messages
                        .iter()
                        .any(|message| matches!(message, Message::Tool { .. }))
                );
                let code = format!(
                    "for (let i = 0; i < {}; i++) await tools.overflow_probe({{}}); await tools.overflow_probe({{wait:true}});",
                    MAX_PROGRESS_CALLS + 3
                );
                Ok(Box::pin(futures_util::stream::iter([Ok(
                    ModelEvent::Complete {
                        calls: vec![ToolCall {
                            id: "overflow-script".into(),
                            name: ID.into(),
                            arguments: json!({"code":code}).to_string(),
                        }],
                        usage: None,
                    },
                )])))
            }
        }

        let waiting = Arc::new(tokio::sync::Notify::new());
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(OverflowModel), "fixture")
            .extension(Arc::new(Codemode::default()))
            .unwrap()
            .extension(Arc::new(Tools(waiting.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut updates = Vec::new();
        let mut observe = |event: pi_rs_core::Notification<'_>| {
            if let Some(details) = codemode_update(event) {
                updates.push(details);
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            let (result, ()) = tokio::join!(
                session.prompt_with_observer("fixture", &mut observe),
                async {
                    // The fourth omitted call has entered the host and cannot
                    // return normally, so the reporter has to settle it.
                    waiting.notified().await;
                    control.abort();
                }
            );
            result
        })
        .await
        .unwrap();
        assert!(
            matches!(result, Err(Error::Cancelled | Error::Reconciliation(_))),
            "{result:?}"
        );
        assert_eq!(updates[updates.len() - 2]["omittedCalls"], 1);
        let terminal = updates.last().unwrap();
        assert_eq!(terminal["omittedCalls"], 4);
        let calls = terminal["calls"].as_array().unwrap();
        assert_eq!(calls.len(), MAX_PROGRESS_CALLS);
        assert!(calls.iter().all(|call| call["status"] == "ok"));
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn codemode_caps_previews_and_settles_unawaited_calls_on_success() {
        #[derive(Default)]
        struct Recorder(Mutex<Vec<Value>>);
        #[async_trait::async_trait]
        impl ToolHost for Recorder {
            fn tools(&self) -> Vec<ToolSpec> {
                Host.tools()
            }
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn supports_progress(&self) -> bool {
                true
            }
            async fn report_progress(&self, value: Value) -> ExtensionResult<()> {
                assert!(value.to_string().len() <= 1024 * 1024);
                self.0.lock().unwrap().push(value);
                Ok(())
            }
            async fn call(&self, _: &str, arguments: Value) -> Outcome {
                if arguments["hold"] == true {
                    return std::future::pending().await;
                }
                if arguments["fail"] == true {
                    return Outcome::Failed("😀".repeat(300));
                }
                Outcome::Succeeded("done".into())
            }
        }
        let host = Arc::new(Recorder::default());
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(5)),
        }
        .invoke_transaction(
            json!({"code":r#"
                    void tools.echo({hold:true});
                    for (let i = 0; i < 65; i++) {
                        try { await tools.echo({fail:true, text:'😀'.repeat(110)}); } catch (_) {}
                    }
                    store('settled', true);
                    text('result kept');
                "#}),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            host.clone(),
        )
        .await;
        assert!(
            matches!(reply.outcome, Outcome::Structured { .. }),
            "unexpected result while settling previews: {:?}",
            reply.outcome
        );
        assert!(reply.outcome.tool_content().contains("result kept"));
        assert_eq!(reply.state.unwrap().data["settled"], true);
        let updates = host.0.lock().unwrap();
        let details = &updates.last().unwrap()["details"];
        let calls = details["calls"].as_array().unwrap();
        assert_eq!(calls.len(), MAX_PROGRESS_CALLS);
        assert_eq!(details["omittedCalls"], 2);
        assert_eq!(calls[0]["status"], "cancelled");
        assert!(calls[0].get("durationMs").is_none());
        assert_eq!(calls[1]["status"], "error");
        for (field, limit) in [("args", ARGS_PREVIEW_UNITS), ("error", ERROR_PREVIEW_UNITS)] {
            let text = calls[1][field].as_str().unwrap();
            assert!(text.ends_with("..."));
            assert!(text.encode_utf16().count() <= limit);
        }
    }

    #[tokio::test]
    async fn output_breach_skips_queued_write_and_returns_tool_failure_to_model() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct QueueTool {
            name: &'static str,
            writes: Arc<AtomicUsize>,
            prepared: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl Tool for QueueTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: self.name.into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }
            }
            async fn prepare_arguments(&self, arguments: Value) -> ExtensionResult<Value> {
                if self.name == "hold" {
                    self.prepared.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<()>().await;
                }
                Ok(arguments)
            }
            async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
                self.writes.fetch_add(1, Ordering::SeqCst);
                Outcome::Succeeded("done".into())
            }
        }
        struct QueueExtension(Arc<AtomicUsize>, Arc<AtomicUsize>);
        impl Extension for QueueExtension {
            fn id(&self) -> &str {
                "queue-test"
            }
            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                ["hold", "write"]
                    .into_iter()
                    .map(|name| {
                        Arc::new(QueueTool {
                            name,
                            writes: self.0.clone(),
                            prepared: self.1.clone(),
                        }) as Arc<dyn Tool>
                    })
                    .collect()
            }
        }
        struct QueueModel;
        #[async_trait::async_trait]
        impl pi_rs_core::Model for QueueModel {
            async fn stream(
                &self,
                request: ModelRequest,
            ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
                use pi_rs_core::{Message, ModelEvent, ToolCall};
                let events = if let Some(content) =
                    request.messages.iter().find_map(|message| match message {
                        Message::Tool { content, .. } => Some(content),
                        _ => None,
                    }) {
                    assert!(
                        content.contains("Script output limit exceeded"),
                        "{content}"
                    );
                    vec![
                        Ok(ModelEvent::Text("done".into())),
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: None,
                        }),
                    ]
                } else {
                    vec![Ok(ModelEvent::Complete { calls: vec![ToolCall {
                        id:"script".into(), name:"codemode".into(),
                        arguments: json!({"code":"tools.hold({}); tools.write({}); await Promise.resolve(); text('x'.repeat(16 * 1024 * 1024 + 1));"}).to_string(),
                    }], usage: None })]
                };
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }
        let writes = Arc::new(AtomicUsize::new(0));
        let prepared = Arc::new(AtomicUsize::new(0));
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(QueueModel), "fixture")
            .extension(Arc::new(Codemode::default()))
            .unwrap()
            .extension(Arc::new(QueueExtension(writes.clone(), prepared.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(10), session.prompt("test"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer, "done");
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        assert_eq!(prepared.load(Ordering::SeqCst), 1);
        let operations = session.journal().unwrap().operations();
        assert!(
            operations
                .iter()
                .any(|(invocation, state)| invocation.call.name == "write"
                    && matches!(
                        state,
                        pi_rs_core::OperationState::Finished(Outcome::Skipped(_))
                    ))
        );
        session.close().await.unwrap();
    }
    #[tokio::test]
    async fn cancelled_nested_read_batch_retires_prepared_peers() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct BatchTool {
            name: &'static str,
            slow_started: Arc<tokio::sync::Notify>,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl Tool for BatchTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: self.name.into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }
            }
            fn execution(&self) -> pi_rs_core::ToolExecution {
                if self.name == "batch" {
                    pi_rs_core::ToolExecution::Sequential
                } else {
                    pi_rs_core::ToolExecution::ParallelRead
                }
            }
            async fn prepare_arguments(&self, args: Value) -> ExtensionResult<Value> {
                if self.name == "slow_read" {
                    self.slow_started.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(args)
            }
            async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Outcome::Succeeded("unexpected".into())
            }
            async fn invoke_with_host(
                &self,
                _: Value,
                context: ToolContext,
                _: Option<&ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> Outcome {
                if self.name != "batch" {
                    return self.invoke(json!({}), context).await;
                }
                let pending = tokio::spawn(async move {
                    host.call_batch(vec![
                        ("fast_read".into(), json!({})),
                        ("slow_read".into(), json!({})),
                    ])
                    .await
                });
                self.slow_started.notified().await;
                context.cancellation.cancel();
                let _ = pending.await;
                Outcome::Failed("batch cancelled".into())
            }
        }
        struct BatchExtension {
            slow_started: Arc<tokio::sync::Notify>,
            calls: Arc<AtomicUsize>,
        }
        impl Extension for BatchExtension {
            fn id(&self) -> &str {
                "batch-test"
            }
            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                ["batch", "fast_read", "slow_read"]
                    .into_iter()
                    .map(|name| {
                        Arc::new(BatchTool {
                            name,
                            slow_started: self.slow_started.clone(),
                            calls: self.calls.clone(),
                        }) as Arc<dyn Tool>
                    })
                    .collect()
            }
        }
        struct BatchModel;
        #[async_trait::async_trait]
        impl pi_rs_core::Model for BatchModel {
            async fn stream(
                &self,
                request: ModelRequest,
            ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
                use pi_rs_core::{Message, ModelEvent, ToolCall};
                let events = if let Some(content) =
                    request.messages.iter().find_map(|message| match message {
                        Message::Tool { content, .. } => Some(content),
                        _ => None,
                    }) {
                    assert!(content.contains("batch cancelled"), "{content}");
                    vec![
                        Ok(ModelEvent::Text("done".into())),
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: None,
                        }),
                    ]
                } else {
                    vec![Ok(ModelEvent::Complete {
                        calls: vec![ToolCall {
                            id: "batch".into(),
                            name: "batch".into(),
                            arguments: "{}".into(),
                        }],
                        usage: None,
                    })]
                };
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(BatchModel), "fixture")
            .extension(Arc::new(BatchExtension {
                slow_started: Arc::new(tokio::sync::Notify::new()),
                calls: calls.clone(),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), session.prompt("test"))
            .await
            .expect("cancelled batch stranded scheduler")
            .unwrap();
        assert_eq!(answer, "done");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let operations = session.journal().unwrap().operations();
        for name in ["fast_read", "slow_read"] {
            assert!(
                operations
                    .iter()
                    .any(|(invocation, state)| invocation.call.name == name
                        && matches!(
                            state,
                            pi_rs_core::OperationState::Finished(Outcome::Skipped(_))
                        ))
            );
        }
        session.close().await.unwrap();
    }
    #[tokio::test]
    async fn model_catalogue_validates_search_arguments_before_dispatch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct CatalogHost(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl ToolHost for CatalogHost {
            fn cancellation_safe_calls(&self) -> bool {
                true
            }
            fn tools(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: MODEL_OPERATION.into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }]
            }
            async fn call(&self, _: &str, args: Value) -> Outcome {
                self.0.fetch_add(1, Ordering::SeqCst);
                assert!(args["id"].is_null() || args["id"] == "fixture");
                Outcome::Structured {
                    data: json!([{"id":"fixture"}]),
                    attachments: vec![],
                }
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let code = r#"
            for (const call of [
                () => models.getModelsOfType('chat', 12),
                () => models.getAvailableOfType('image', {}),
                () => models.getModelOfType('classifier', 'fixture'),
                () => models.getModelOfType('chat', null, 'fixture'),
                () => models.getModelOfType('chat', 'fixture', 42),
                () => models.getModelsOfType('invalid'),
            ]) {
                let rejected = false;
                try { await call(); } catch (_) { rejected = true; }
                if (!rejected) throw new Error('invalid search accepted');
            }
            await models.getModelsOfType('chat', null);
            await models.getModelsOfType('chat', 'fixture', 'ignored');
            await models.getAvailableOfType('chat', NaN);
            const model = await models.getModelOfType('chat', new String('fixture'), 'fixture');
            if (model.id !== 'fixture') throw new Error('valid search failed');
            text('ok');
        "#;
        let reply = ScriptTool {
            timeout: Some(Duration::from_secs(2)),
        }
        .invoke_transaction(
            json!({"code":code}),
            ToolContext {
                operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                cancellation: Default::default(),
            },
            None,
            Arc::new(CatalogHost(calls.clone())),
        )
        .await;
        let Outcome::Structured { data, .. } = reply.outcome else {
            panic!("expected completed script")
        };
        assert_eq!(data["isError"], false, "{data}");
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn inline_declarations_select_by_utf16_cost_and_share_the_budget_between_namespaces() {
        let tool = |name: &str, description: String| ToolSpec {
            name: name.into(),
            description,
            parameters: json!({"type":"object"}),
        };
        let tools = [
            tool("mcp__a__expensive", "expensive".repeat(20)),
            tool("mcp__a__unicode", "猫😀".repeat(10)),
            tool("mcp__a__small", "a".into()),
            tool("mcp__b__other", "b".into()),
            tool("read", "native".into()),
        ];
        let cost = |index: usize| {
            inline_declaration(&tools[index])
                .encode_utf16()
                .count()
                .div_ceil(4)
        };
        let unicode_budget = cost(4) + cost(2) + cost(3) + cost(1);
        assert_eq!(
            inline_declarations(&tools, unicode_budget),
            [4, 1, 2, 3]
                .map(|index| inline_declaration(&tools[index]) + "\n")
                .concat()
        );
        let first_round = cost(4) + cost(2) + cost(3);
        assert_eq!(
            inline_declarations(&tools, first_round),
            [4, 2, 3]
                .map(|index| inline_declaration(&tools[index]) + "\n")
                .concat()
        );
        assert!(inline_declarations(&tools, 0).is_empty());
    }

    #[test]
    fn options_are_restricted_to_the_first_line() {
        let reply = run("text('first');\n// @options: {}", None);
        assert!(matches!(reply.outcome, Outcome::Failed(_)));
    }
}
