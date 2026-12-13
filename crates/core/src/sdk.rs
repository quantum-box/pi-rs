//! Owned session API for embedding the agent in long-lived native applications.
mod session_switch;

use crate::journal::CycledModelSelection;
use crate::runtime::time as platform_time;
use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{broadcast, mpsc};
use uuid::Uuid;

use crate::{
    Agent, CancellationToken, Compaction, Error, Extension, InputKind, InputSource, Limits,
    MemoryStore, Message, Model, ModelRequest, Notification, Observer, QueuedInput, QueuedMessage,
    Record, Registry, Result, Session,
};

/// Owned notifications. Request and record payloads can include private context.
#[derive(Clone, Debug)]
pub enum SessionEvent {
    Closed,
    RunStarted {
        run_id: Uuid,
    },
    Record(Arc<Record>),
    SessionInfoChanged {
        name: Option<String>,
    },
    /// Selected runtime registry at request preparation or dispatch. It may
    /// differ from the configured registry and contains extension source paths.
    ToolInventory {
        run_id: Uuid,
        phase: crate::ToolInventoryPhase,
        tools: Arc<Vec<crate::RegisteredToolInfo>>,
    },
    Request(Arc<ModelRequest>),
    Text(String),
    Reasoning(String),
    ToolCallDelta(crate::ToolCallDelta),
    ExtensionLifecycleError {
        extension: String,
        event: &'static str,
        message: String,
    },
    Retry(crate::RetryEvent),
    QueueUpdated {
        steering: Vec<String>,
        follow_up: Vec<String>,
    },
    RunEnded {
        run_id: Uuid,
        succeeded: bool,
    },
    /// Diagnostic for a failed run, including automatically triggered runs.
    RunFailed {
        run_id: Uuid,
        message: String,
    },
}

/// The new effective thinking level committed by an SDK selection.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ThinkingLevelChanged {
    pub level: String,
}

/// The `agent_settled` notification for one SDK run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RunSettlement {
    /// The ID reported by [`SessionEvent::RunStarted`].
    pub run_id: Uuid,
    /// Whether a run-wide abort was requested before settlement.
    pub aborted: bool,
}

/// A live partial tool result for presentation. Arguments and results may contain private data.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ToolProgressUpdate {
    /// Journal identity of this invocation, even if a provider reuses its call ID.
    pub operation_id: Uuid,
    pub tool_call_id: String,
    pub tool_name: String,
    /// The scheduler's bounded argument preview, or null when unavailable.
    pub args: serde_json::Value,
    pub partial_result: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_tool_call_id: Option<String>,
}

/// One live provider text or reasoning item update, scoped to its model request.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct AssistantContentEvent {
    /// Changes on a retry or subsequent model request.
    pub request_id: Uuid,
    /// The provider's item index within this request.
    pub index: u64,
    pub update: AssistantContentUpdate,
}

/// Lifecycle update for a provider item.
///
/// When the final reasoning content exceeds the response budget, `ReasoningEnd`
/// carries the reasoning already delivered as deltas for that item.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum AssistantContentUpdate {
    TextStart,
    TextDelta { delta: String },
    TextEnd { content: String },
    ReasoningStart { redacted: bool },
    ReasoningDelta { delta: String },
    ReasoningEnd { content: String },
}

/// Transient retry phases for a model-generated SDK branch summary.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BranchSummaryRetryEvent {
    Scheduled {
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    },
    AttemptStarted,
    Finished,
}

// Pi adds the source only to the attempt-start event. Keep that constant
// out of the Rust API while preserving the payload for Tauri consumers.
impl serde::Serialize for BranchSummaryRetryEvent {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let len = match self {
            Self::Scheduled { .. } => 5,
            Self::AttemptStarted => 2,
            Self::Finished => 1,
        };
        let mut event = serializer.serialize_struct("BranchSummaryRetryEvent", len)?;
        match self {
            Self::Scheduled {
                attempt,
                max_attempts,
                delay_ms,
                error_message,
            } => {
                event.serialize_field("type", "summarization_retry_scheduled")?;
                event.serialize_field("attempt", attempt)?;
                event.serialize_field("maxAttempts", max_attempts)?;
                event.serialize_field("delayMs", delay_ms)?;
                event.serialize_field("errorMessage", error_message)?;
            }
            Self::AttemptStarted => {
                event.serialize_field("type", "summarization_retry_attempt_start")?;
                event.serialize_field("source", "branchSummary")?;
            }
            Self::Finished => {
                event.serialize_field("type", "summarization_retry_finished")?;
            }
        }
        event.end()
    }
}

tokio::task_local! {
    static BRANCH_SUMMARY_RETRY_EVENTS: BranchSummaryRetrySink;
}

struct BranchSummaryRetrySink {
    status: crate::agent::CompactionStatus,
    sender: broadcast::WeakSender<BranchSummaryRetryEvent>,
}

// Capture the sender at the first scheduled retry. It remains available to
// Drop even if the navigation future is dropped outside the task-local scope.
#[derive(Default)]
pub(crate) struct BranchSummaryRetryPublication(
    Option<broadcast::WeakSender<BranchSummaryRetryEvent>>,
);

impl BranchSummaryRetryPublication {
    pub(crate) fn scheduled(
        &mut self,
        session: &Session,
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        message: &str,
    ) {
        if self.0.is_none() {
            self.0 = BRANCH_SUMMARY_RETRY_EVENTS
                .try_with(|scope| {
                    scope
                        .status
                        .same_session(&session.compaction_status)
                        .then(|| scope.sender.clone())
                })
                .ok()
                .flatten();
        }
        self.publish(|| BranchSummaryRetryEvent::Scheduled {
            attempt,
            max_attempts,
            delay_ms,
            error_message: message.to_owned(),
        });
    }

    pub(crate) fn attempt_started(&self) {
        self.publish(|| BranchSummaryRetryEvent::AttemptStarted);
    }

    fn publish(&self, event: impl FnOnce() -> BranchSummaryRetryEvent) {
        if let Some(sender) = self.0.as_ref().and_then(broadcast::WeakSender::upgrade)
            && sender.receiver_count() != 0
        {
            let _ = sender.send(event());
        }
    }
}

impl Drop for BranchSummaryRetryPublication {
    fn drop(&mut self) {
        self.publish(|| BranchSummaryRetryEvent::Finished);
    }
}

/// Transient progress of a native SDK compaction.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum CompactionEvent {
    Started {
        reason: crate::CompactionTrigger,
    },
    Ended {
        reason: crate::CompactionTrigger,
        result: Option<Box<SdkCompactionResult>>,
        aborted: bool,
        will_retry: bool,
        error_message: Option<String>,
    },
    RetryScheduled {
        reason: crate::CompactionTrigger,
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    },
    RetryAttemptStarted {
        reason: crate::CompactionTrigger,
    },
    RetryFinished {
        reason: crate::CompactionTrigger,
    },
}

/// A committed summary and its resulting context size. The record contains
/// the summary, retention boundary, pre-compaction tokens and optional usage.
#[derive(Clone, Debug)]
pub struct SdkCompactionResult {
    pub entry: Record,
    pub estimated_tokens_after: u64,
    pub details: Option<serde_json::Value>,
}

tokio::task_local! {
    static COMPACTION_EVENTS: CompactionScope;
}

struct CompactionScope {
    context: Arc<ActivityContext>,
    publication: RefCell<CompactionPublication>,
}

// One scope covers one SDK operation. Its drop also runs when the operation
// is abandoned during a provider call, a retry wait, or an extension hook.
struct CompactionPublication {
    manual_activity: Option<crate::agent::CompactionActivity>,
    sender: broadcast::WeakSender<Arc<CompactionEvent>>,
    active: Option<crate::CompactionTrigger>,
    committed: Option<Box<SdkCompactionResult>>,
    retrying: bool,
}

impl CompactionPublication {
    fn publish(&mut self, event: impl FnOnce() -> CompactionEvent) {
        let Some(sender) = self.sender.upgrade() else {
            return;
        };
        if self.active.is_none() && sender.receiver_count() == 0 {
            return;
        }
        let mut event = event();
        match &mut event {
            CompactionEvent::Started { reason } => self.active = Some(*reason),
            CompactionEvent::RetryScheduled { reason, .. } => {
                self.active.get_or_insert(*reason);
                self.retrying = true;
            }
            CompactionEvent::RetryFinished { .. } => self.retrying = false,
            CompactionEvent::Ended {
                result,
                aborted,
                error_message,
                ..
            } => {
                if let Some(committed) = self.committed.take() {
                    *result = Some(committed);
                    *aborted = false;
                    *error_message = None;
                }
                self.active = None;
                self.retrying = false;
            }
            CompactionEvent::RetryAttemptStarted { .. } => {}
        }
        let _ = sender.send(Arc::new(event));
    }
}

impl Drop for CompactionPublication {
    fn drop(&mut self) {
        drop(self.manual_activity.take());
        let Some(reason) = self.active else {
            return;
        };
        if self.retrying {
            self.publish(|| CompactionEvent::RetryFinished { reason });
        }
        self.publish(|| CompactionEvent::Ended {
            reason,
            result: None,
            aborted: true,
            will_retry: false,
            error_message: None,
        });
    }
}

fn with_compaction_publication(
    session: &Session,
    update: impl FnOnce(&SessionActivity, &mut CompactionPublication),
) {
    let _ = COMPACTION_EVENTS.try_with(|scope| {
        let activity = &scope.context.activity;
        if activity.compaction.same_session(&session.compaction_status) {
            update(activity, &mut scope.publication.borrow_mut());
        }
    });
}

pub(crate) fn publish_compaction_event(session: &Session, event: impl FnOnce() -> CompactionEvent) {
    with_compaction_publication(session, |_, state| state.publish(event));
}

// Keep the committed result across the asynchronous SessionCompact callbacks.
pub(crate) fn capture_committed_compaction(session: &Session, entry: &Record) {
    with_compaction_publication(session, |_, state| {
        if state.active.is_some() {
            state.committed = Some(Box::new(SdkCompactionResult {
                entry: entry.clone(),
                details: session
                    .record_metadata(entry.id)
                    .and_then(|metadata| metadata.get("details"))
                    .cloned(),
                estimated_tokens_after: session.estimated_context_tokens(),
            }));
        }
    });
}

pub(crate) fn publish_compaction_update(
    session: &Session,
    reason: crate::CompactionTrigger,
    update: &crate::AutoCompactionUpdate,
) {
    publish_compaction_event(session, || match update {
        crate::AutoCompactionUpdate::Started => CompactionEvent::Started { reason },
        crate::AutoCompactionUpdate::Completed {
            compaction_entry,
            details,
            estimated_tokens_after,
            will_retry,
        } => CompactionEvent::Ended {
            reason,
            result: Some(Box::new(SdkCompactionResult {
                entry: (**compaction_entry).clone(),
                details: details.clone(),
                estimated_tokens_after: *estimated_tokens_after,
            })),
            aborted: false,
            will_retry: *will_retry,
            error_message: None,
        },
        crate::AutoCompactionUpdate::Failed {
            aborted,
            error_message,
        } => CompactionEvent::Ended {
            reason,
            result: None,
            aborted: *aborted,
            will_retry: false,
            error_message: error_message.clone(),
        },
    });
}

pub(crate) struct ManualCompaction;

pub(crate) fn publish_manual_compaction_end(
    session: &Session,
    event: impl FnOnce() -> CompactionEvent,
) {
    with_compaction_publication(session, |activity, state| {
        let was_compacting = state.manual_activity.take().is_some();
        state.publish(event);
        if was_compacting && activity.is_idle() {
            activity.settled.cancel();
        }
    });
}

impl ManualCompaction {
    pub(crate) fn start(journal: &Session) {
        with_compaction_publication(journal, |_, state| {
            state.manual_activity = Some(journal.compaction_status.begin());
        });
        publish_compaction_update(
            journal,
            crate::CompactionTrigger::Manual,
            &crate::AutoCompactionUpdate::Started,
        );
    }

    fn finish(
        journal: &Session,
        first_record: usize,
        cancel: &CancellationToken,
        result: &Result<()>,
    ) {
        let reason = crate::CompactionTrigger::Manual;
        match result {
            Ok(()) => {
                if let Some(entry) = journal.records()[first_record..]
                    .iter()
                    .rev()
                    .find(|record| matches!(record.event, crate::Event::Compacted { .. }))
                {
                    publish_manual_compaction_end(journal, || CompactionEvent::Ended {
                        reason,
                        result: Some(Box::new(SdkCompactionResult {
                            entry: entry.clone(),
                            estimated_tokens_after: journal.estimated_context_tokens(),
                            details: journal
                                .record_metadata(entry.id)
                                .and_then(|metadata| metadata.get("details"))
                                .cloned(),
                        })),
                        aborted: false,
                        will_retry: false,
                        error_message: None,
                    });
                }
            }
            Err(error) => {
                let aborted = cancel.is_cancelled() || matches!(error, Error::Cancelled);
                publish_manual_compaction_end(journal, || CompactionEvent::Ended {
                    reason,
                    result: None,
                    aborted,
                    will_retry: false,
                    error_message: (!aborted).then(|| format!("Compaction failed: {error}")),
                });
            }
        }
    }
}

/// A live model tool-call block update, scoped to one request attempt.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ModelToolCallEvent {
    pub request_id: Uuid,
    /// The provider's tool index, or a generated index for completion-only calls.
    pub index: u64,
    /// The position in the assistant content array, including text and reasoning.
    pub content_index: u64,
    pub update: ModelToolCallUpdate,
}

/// Generation lifecycle for a tool call, before tool execution.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ModelToolCallUpdate {
    Start {
        id: String,
        name: String,
    },
    Delta {
        id: String,
        name: String,
        arguments: String,
    },
    End {
        call: crate::ToolCall,
    },
}

struct SessionActivity {
    run: crate::agent::RunStatus,
    compaction: crate::agent::CompactionStatus,
    settled: CancellationToken,
}

impl SessionActivity {
    fn is_idle(&self) -> bool {
        !self.run.is_active() && !self.compaction.is_compacting()
    }
}

struct ActivityContext {
    activity: Arc<SessionActivity>,
    parent: Option<Arc<Self>>,
    depth: usize,
}

impl ActivityContext {
    fn enter(activity: Arc<SessionActivity>) -> Arc<Self> {
        let parent = Self::current();
        let depth = parent.as_ref().map_or(0, |parent| parent.depth + 1);
        Arc::new(Self {
            activity,
            parent,
            depth,
        })
    }

    fn current() -> Option<Arc<Self>> {
        let published = COMPACTION_EVENTS
            .try_with(|scope| scope.context.clone())
            .ok();
        let scoped = SDK_ACTIVITY.try_with(Clone::clone).ok().flatten();
        // Runs use the existing compaction task-local to keep their future
        // stack small. Other operations and spawned callbacks use SDK_ACTIVITY.
        if let Some(scoped) = scoped
            && published
                .as_ref()
                .is_none_or(|published| scoped.depth >= published.depth)
        {
            return Some(scoped);
        }
        published
    }

    fn contains(&self, activity: &Arc<SessionActivity>) -> bool {
        std::iter::successors(Some(self), |context| context.parent.as_deref())
            .any(|context| Arc::ptr_eq(&context.activity, activity))
    }
}

tokio::task_local! {
    static SDK_ACTIVITY: Option<Arc<ActivityContext>>;
}

/// Capture the caller's SDK operations before handing a callback to another task.
pub(crate) fn inherit_activity<F: Future>(future: F) -> impl Future<Output = F::Output> {
    SDK_ACTIVITY.scope(ActivityContext::current(), future)
}

type SessionActivitySlot = Arc<Mutex<Option<Arc<SessionActivity>>>>;

struct RegisteredActivity {
    slot: SessionActivitySlot,
    handles: Arc<SessionActivity>,
}

impl RegisteredActivity {
    async fn scope<F: Future>(&self, future: F) -> F::Output {
        SDK_ACTIVITY
            .scope(Some(ActivityContext::enter(self.handles.clone())), future)
            .await
    }
}

impl Drop for RegisteredActivity {
    fn drop(&mut self) {
        let mut activity = self.slot.lock().expect("SDK session activity");
        if activity
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &self.handles))
        {
            *activity = None;
        }
        drop(activity);
        self.handles.settled.cancel();
    }
}

struct SessionEvents {
    regular: broadcast::Sender<SessionEvent>,
    compaction: broadcast::WeakSender<Arc<CompactionEvent>>,
    // In-flight observers can outlive close. Only the session owns these senders.
    tool_progress: broadcast::WeakSender<Arc<ToolProgressUpdate>>,
    assistant_content: broadcast::WeakSender<Arc<AssistantContentEvent>>,
    runs: RunEventSinks,
}

pub(crate) struct RunEventSinks {
    pub(crate) model_tool_calls: ModelToolCallSink,
    settlements: broadcast::WeakSender<RunSettlement>,
    input_branch: Arc<Mutex<CancellationToken>>,
}

impl RunEventSinks {
    pub(crate) fn pause_branch_input(&self) -> BranchInputPause<'_> {
        self.input_branch.lock().expect("input branch").cancel();
        BranchInputPause(&self.input_branch)
    }

    pub(crate) fn publish_settlement(&self, settlement: RunSettlement) {
        if let Some(sender) = self.settlements.upgrade() {
            let _ = sender.send(settlement);
        }
    }
}

pub(crate) struct BranchInputPause<'a>(&'a Mutex<CancellationToken>);

impl Drop for BranchInputPause<'_> {
    fn drop(&mut self) {
        *self.0.lock().expect("input branch") = CancellationToken::new();
    }
}

// Channel admission is synchronous once there is capacity. A checkout closes
// this admission before draining, and reopens it after publishing the new state.
#[derive(Clone)]
pub(crate) struct BranchInput {
    gate: Arc<Mutex<CancellationToken>>,
    token: CancellationToken,
}

impl BranchInput {
    fn capture(gate: &Arc<Mutex<CancellationToken>>) -> Self {
        Self {
            gate: gate.clone(),
            token: gate.lock().expect("input branch").clone(),
        }
    }

    fn changed() -> Error {
        Error::Session("tree handoff interrupted input before it was queued".into())
    }

    fn check(&self) -> Result<()> {
        if self.token.is_cancelled() {
            return Err(Self::changed());
        }
        Ok(())
    }

    async fn send(
        &self,
        sender: &mpsc::Sender<crate::AgentInput>,
        input: crate::AgentInput,
    ) -> Result<()> {
        let permit = tokio::select! {
            biased;
            _ = self.token.cancelled() => return Err(Self::changed()),
            permit = sender.reserve() => permit.map_err(|_| Error::Config("session is closed".into()))?,
        };
        let _gate = self.gate.lock().expect("input branch");
        self.check()?;
        permit.send(input);
        Ok(())
    }
}

impl SessionEvents {
    async fn with_compaction_events<T>(
        &self,
        activity: &RegisteredActivity,
        future: impl Future<Output = T>,
    ) -> T {
        COMPACTION_EVENTS
            .scope(
                CompactionScope {
                    context: ActivityContext::enter(activity.handles.clone()),
                    publication: RefCell::new(CompactionPublication {
                        manual_activity: None,
                        sender: self.compaction.clone(),
                        active: None,
                        committed: None,
                        retrying: false,
                    }),
                },
                future,
            )
            .await
    }

    fn with_run_events<T>(
        &self,
        activity: &RegisteredActivity,
        future: impl Future<Output = T>,
    ) -> impl Future<Output = T> {
        // Box before returning the scoped future so it only carries a pointer
        // when a callback polls another SDK session on the same stack.
        self.with_compaction_events(activity, Box::pin(future))
    }

    fn assistant_content_target(
        &self,
    ) -> Option<(broadcast::Sender<Arc<AssistantContentEvent>>, Uuid)> {
        let request_id = crate::agent::assistant_content_request_id()?;
        let sender = self.assistant_content.upgrade()?;
        (sender.receiver_count() != 0).then_some((sender, request_id))
    }
}

/// A configured extension command for native host command pickers.
/// `source_path` is a lossy UTF-8 rendering suitable for JSON; it is display
/// metadata and must not be used as a filesystem authorization boundary.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SdkRegisteredCommand {
    pub extension_id: String,
    pub name: String,
    pub invocation_name: String,
    pub description: Option<String>,
    pub source_path: Option<String>,
    pub source_kind: crate::ExtensionCommandSourceKind,
}

/// Result of navigating to a transcript entry through extension hooks.
#[derive(Clone, Debug)]
pub struct TreeNavigationResult {
    pub editor_text: Option<String>,
    pub summary_entry: Option<Box<Record>>,
}

/// Durable session totals with host-visible identity and active branch context.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SdkSessionStats {
    /// Pi-visible session ID, including an imported ID when present.
    pub session_id: String,
    /// Absolute session path when the SDK was given one.
    pub session_file: Option<PathBuf>,
    /// Native journal totals across all branches, with the native UUID.
    pub totals: crate::SessionStats,
    /// Active branch usage for the host-configured context window, if known.
    pub context_usage: Option<crate::ContextUsage>,
}

/// Direction in the host's ordered model list.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelCycleDirection {
    #[default]
    Forward,
    Backward,
}

/// An exact, case-sensitive provider and model identity for model cycling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModelCycleEntry<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    /// A per-model default in the available list, or an explicit override in the scope.
    pub thinking: Option<&'a str>,
}

impl<'a> ModelCycleEntry<'a> {
    fn identity(&self) -> (&'a str, &'a str) {
        (self.provider, self.model)
    }
}

/// The selected identity and effective thinking level committed to the session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelCycleResult {
    pub provider: String,
    pub model: String,
    pub thinking: String,
    pub is_scoped: bool,
}

/// Read-only picker state for the current session model in a host catalog.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionThinkingOptions {
    pub provider: String,
    pub model: String,
    /// The effective selection on the current branch, even if the catalog changed.
    pub level: String,
    /// The catalog's reasoning flag, if supplied.
    pub supports_thinking: Option<bool>,
    /// Host order, or Pi defaults when only the reasoning flag is known.
    /// An empty list disables all choices. None means no information is available.
    pub levels: Option<Vec<String>>,
    /// Whether the host supplied an explicit list, including an empty one.
    pub levels_declared: bool,
}

/// Host-authorized effective thinking levels for one exact provider and model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThinkingLevelCapabilities<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    /// Unique, case-sensitive levels in forward cycle order. Empty means unsupported.
    pub levels: &'a [&'a str],
}

/// A host client configured for one provider, model, and effective thinking level.
pub struct ThinkingLevelBinding {
    pub provider: String,
    pub model: String,
    /// The level after applying the host's provider clamp.
    pub level: String,
    pub client: Arc<dyn Model>,
}

struct ModelSelection {
    client: Arc<dyn Model>,
    provider: Option<String>,
    name: String,
    thinking: Option<String>,
}

fn next_cycle_index(
    current: Option<usize>,
    count: usize,
    direction: ModelCycleDirection,
) -> Option<usize> {
    match (current, count, direction) {
        (_, 0, _) | (Some(_), 1, _) => None,
        (None, _, ModelCycleDirection::Forward) => Some(0),
        (None, _, ModelCycleDirection::Backward) => Some(count - 1),
        (Some(index), _, ModelCycleDirection::Forward) => Some((index + 1) % count),
        (Some(index), _, ModelCycleDirection::Backward) => {
            Some(index.checked_sub(1).unwrap_or(count - 1))
        }
    }
}

// Admission tickets serialize independent control operations without holding a
// mutex while extension callbacks are running. Host messages bypass admission
// and are serviced by the session owner while its callback is pending.
#[derive(Default)]
struct InputAdmission {
    state: Mutex<InputAdmissionState>,
}

#[derive(Default)]
struct InputAdmissionState {
    next: u64,
    busy: bool,
    waiting: VecDeque<(u64, tokio::sync::oneshot::Sender<InputPermit>)>,
}

struct InputPermit {
    admission: Option<Arc<InputAdmission>>,
    ticket: u64,
}

impl InputAdmission {
    async fn acquire(self: &Arc<Self>) -> Result<InputPermit> {
        let receiver = {
            let mut state = self.state.lock().expect("input admission");
            let ticket = state.next;
            state.next = state
                .next
                .checked_add(1)
                .ok_or_else(|| Error::Config("input admission tickets exhausted".into()))?;
            if !state.busy {
                state.busy = true;
                return Ok(InputPermit {
                    admission: Some(self.clone()),
                    ticket,
                });
            }
            let (sender, receiver) = tokio::sync::oneshot::channel();
            state.waiting.push_back((ticket, sender));
            receiver
        };
        receiver
            .await
            .map_err(|_| Error::Config("input admission closed".into()))
    }

    fn try_acquire(self: &Arc<Self>) -> Result<InputPermit> {
        let mut state = self.state.lock().expect("input admission");
        if state.busy {
            return Err(Error::Session("session input control is in use".into()));
        }
        let ticket = state.next;
        state.next = ticket
            .checked_add(1)
            .ok_or_else(|| Error::Config("input admission tickets exhausted".into()))?;
        state.busy = true;
        Ok(InputPermit {
            admission: Some(self.clone()),
            ticket,
        })
    }

    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let mut state = self.state.lock().expect("input admission");
                match state.waiting.pop_front() {
                    Some(next) => next,
                    None => {
                        state.busy = false;
                        return;
                    }
                }
            };
            let (ticket, sender) = next;
            let permit = InputPermit {
                admission: Some(self.clone()),
                ticket,
            };
            match sender.send(permit) {
                Ok(()) => return,
                Err(mut permit) => {
                    // A cancelled waiter must not recursively release a long
                    // chain of cancelled tickets or hold the queue lock.
                    permit.admission = None;
                }
            }
        }
    }
}

impl Drop for InputPermit {
    fn drop(&mut self) {
        let _ = self.ticket;
        if let Some(admission) = self.admission.take() {
            admission.release();
        }
    }
}

#[derive(Clone)]
struct RunConfig {
    model: std::sync::Weak<dyn Model>,
    model_name: String,
    system_prompt: String,
    registry: std::sync::Weak<Registry>,
    limits: Limits,
}

#[derive(Clone)]
struct PendingStart {
    reason: crate::SessionStartReason,
    previous_session_file: Option<PathBuf>,
    begun: bool,
    completed_hooks: Arc<AtomicUsize>,
}

impl PendingStart {
    fn new(reason: crate::SessionStartReason, previous_session_file: Option<PathBuf>) -> Self {
        Self {
            reason,
            previous_session_file,
            begun: false,
            completed_hooks: Arc::default(),
        }
    }
}

// Track SDK installations by instance, independently of renderer snapshots and
// other host-held Arc clones. Legacy sharing is allowed until a reload claims
// exclusive lifecycle ownership.
struct ExtensionClaim {
    extension: Weak<dyn Extension>,
    ownership: ExtensionOwnership,
}

enum ExtensionOwnership {
    Legacy {
        installed: LegacyInstallations,
        pending: Vec<Weak<()>>,
        live: Vec<Weak<()>>,
        shutdown: LegacyShutdown,
    },
    Exclusive {
        owner: Weak<()>,
        retired: bool,
    },
}

enum LegacyInstallations {
    None,
    One(Weak<()>),
    Shared,
}

enum LegacyShutdown {
    Idle,
    Waiting { owner: Weak<()>, deferred: bool },
    Running,
}

enum ExtensionShutdown {
    Exclusive,
    Legacy(Weak<()>),
}

impl ExtensionShutdown {
    fn release(registry: &Arc<Registry>, scope: Arc<()>, exclusive: bool) -> Option<Self> {
        if exclusive {
            return (Arc::into_inner(scope).is_some() && Arc::strong_count(registry) == 1)
                .then_some(Self::Exclusive);
        }

        // Release the last fork and assign its shutdown claims under the same
        // lock as installation so a later owner always gets a distinct claim.
        let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
        let owner = Arc::downgrade(&scope);
        if Arc::into_inner(scope).is_none() || Arc::strong_count(registry) != 1 {
            return None;
        }
        for extension in &registry.extensions {
            let claim = extension_claim(&mut claims, extension);
            if let ExtensionOwnership::Legacy { live, shutdown, .. } = &mut claim.ownership
                && live.iter().any(|session| session.ptr_eq(&owner))
                && !live.iter().any(|session| session.strong_count() != 0)
            {
                *shutdown = LegacyShutdown::Waiting {
                    owner: owner.clone(),
                    deferred: false,
                };
            }
        }
        Some(Self::Legacy(owner))
    }
}

static EXTENSION_CLAIMS: Mutex<Vec<ExtensionClaim>> = Mutex::new(Vec::new());
static LEGACY_INSTALLATION_FINISHED: tokio::sync::Notify = tokio::sync::Notify::const_new();

fn extension_claim<'a>(
    claims: &'a mut Vec<ExtensionClaim>,
    extension: &Arc<dyn Extension>,
) -> &'a mut ExtensionClaim {
    let extension = Arc::downgrade(extension);
    let index = claims
        .iter()
        .position(|claim| claim.extension.ptr_eq(&extension))
        .unwrap_or_else(|| {
            claims.push(ExtensionClaim {
                extension,
                ownership: ExtensionOwnership::Legacy {
                    installed: LegacyInstallations::None,
                    pending: Vec::new(),
                    live: Vec::new(),
                    shutdown: LegacyShutdown::Idle,
                },
            });
            claims.len() - 1
        });
    &mut claims[index]
}

fn extension_owned_elsewhere(extension: &dyn Extension) -> Error {
    Error::Config(format!(
        "extension instance {} belongs to another SDK session",
        extension.id()
    ))
}

// A builder can call host-owned journal code before installation completes.
// Reserve its instances while that code runs without holding the claims lock.
struct LegacyExtensionReservation<'a> {
    extensions: &'a [Arc<dyn Extension>],
    owner: Weak<()>,
    committed: bool,
}

impl<'a> LegacyExtensionReservation<'a> {
    fn reserve(extensions: &'a [Arc<dyn Extension>], owner: &Arc<()>) -> Result<Self> {
        let owner = Arc::downgrade(owner);
        if !extensions.is_empty() {
            let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
            claims.retain(|claim| claim.extension.strong_count() > 0);
            for extension in extensions {
                let instance = Arc::downgrade(extension);
                if let Some(claim) = claims
                    .iter()
                    .find(|claim| claim.extension.ptr_eq(&instance))
                {
                    match &claim.ownership {
                        ExtensionOwnership::Exclusive { .. } => {
                            drop(claims);
                            return Err(extension_owned_elsewhere(extension.as_ref()));
                        }
                        ExtensionOwnership::Legacy {
                            shutdown: LegacyShutdown::Running,
                            ..
                        } => {
                            drop(claims);
                            return Err(Error::Config(format!(
                                "extension instance {} is shutting down; retry after close finishes",
                                extension.id()
                            )));
                        }
                        ExtensionOwnership::Legacy { .. } => {}
                    }
                }
            }
            for extension in extensions {
                let claim = extension_claim(&mut claims, extension);
                let ExtensionOwnership::Legacy { pending, .. } = &mut claim.ownership else {
                    unreachable!("checked legacy ownership");
                };
                pending.push(owner.clone());
            }
        }
        Ok(Self {
            extensions,
            owner,
            committed: false,
        })
    }

    fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for LegacyExtensionReservation<'_> {
    fn drop(&mut self) {
        if self.extensions.is_empty() {
            return;
        }
        let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
        for extension in self.extensions {
            let claim = extension_claim(&mut claims, extension);
            let ExtensionOwnership::Legacy {
                installed,
                pending,
                live,
                shutdown,
            } = &mut claim.ownership
            else {
                unreachable!("pending legacy installation prevents exclusive ownership");
            };
            pending.retain(|owner| !owner.ptr_eq(&self.owner));
            if self.committed {
                live.retain(|owner| owner.strong_count() != 0);
                if !live.iter().any(|owner| owner.ptr_eq(&self.owner)) {
                    live.push(self.owner.clone());
                }
                *shutdown = LegacyShutdown::Idle;
                match installed {
                    LegacyInstallations::None => {
                        *installed = LegacyInstallations::One(self.owner.clone());
                    }
                    LegacyInstallations::One(owner) if !owner.ptr_eq(&self.owner) => {
                        *installed = LegacyInstallations::Shared;
                    }
                    _ => {}
                }
            }
        }
        drop(claims);
        LEGACY_INSTALLATION_FINISHED.notify_waiters();
    }
}

// Reserve the last legacy connection while its async shutdown runs. Builder
// reservations can complete or fail without holding the claims lock across
// journal code; close waits for them only when no live owner can close later.
struct LegacyShutdownReservation<'a>(&'a Arc<dyn Extension>);

impl<'a> LegacyShutdownReservation<'a> {
    async fn acquire(
        extension: &'a Arc<dyn Extension>,
        owner: &Weak<()>,
        deferred: bool,
    ) -> Option<Self> {
        loop {
            let changed = LEGACY_INSTALLATION_FINISHED.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
                let claim = extension_claim(&mut claims, extension);
                let ExtensionOwnership::Legacy {
                    pending, shutdown, ..
                } = &mut claim.ownership
                else {
                    return None;
                };
                let LegacyShutdown::Waiting {
                    owner: current,
                    deferred: current_deferred,
                } = shutdown
                else {
                    return None;
                };
                if !current.ptr_eq(owner) || *current_deferred != deferred {
                    return None;
                }
                if pending.is_empty() {
                    *shutdown = LegacyShutdown::Running;
                    return Some(Self(extension));
                }
            }
            changed.await;
        }
    }
}

fn defer_legacy_shutdown(
    extension: &Arc<dyn Extension>,
    owner: &Weak<()>,
    timeout: std::time::Duration,
) -> Option<impl Future<Output = ()> + use<>> {
    {
        let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
        let claim = extension_claim(&mut claims, extension);
        let ExtensionOwnership::Legacy {
            shutdown:
                LegacyShutdown::Waiting {
                    owner: current,
                    deferred,
                },
            ..
        } = &mut claim.ownership
        else {
            return None;
        };
        if !current.ptr_eq(owner) || *deferred {
            return None;
        }
        *deferred = true;
    }

    // Rollback keeps this claim. A successful installation invalidates it.
    // This task owns only the connection, so close can release the session and events.
    let extension = extension.clone();
    let owner = owner.clone();
    Some(async move {
        if let Some(_reservation) =
            LegacyShutdownReservation::acquire(&extension, &owner, true).await
        {
            let _ = platform_time::timeout(timeout, extension.shutdown()).await;
        }
    })
}

impl Drop for LegacyShutdownReservation<'_> {
    fn drop(&mut self) {
        let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
        let claim = extension_claim(&mut claims, self.0);
        let ExtensionOwnership::Legacy { shutdown, .. } = &mut claim.ownership else {
            unreachable!("legacy shutdown reserves ownership");
        };
        *shutdown = LegacyShutdown::Idle;
    }
}

fn claim_exclusive_extensions(
    current: &[Arc<dyn Extension>],
    incoming: &[Arc<dyn Extension>],
    owner: &Arc<()>,
) -> Result<()> {
    if current.is_empty() && incoming.is_empty() {
        return Ok(());
    }
    let owner = Arc::downgrade(owner);
    let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
    claims.retain(|claim| claim.extension.strong_count() > 0);
    for extension in current.iter().chain(incoming) {
        let instance = Arc::downgrade(extension);
        let Some(claim) = claims
            .iter()
            .find(|claim| claim.extension.ptr_eq(&instance))
        else {
            continue;
        };
        let available = match &claim.ownership {
            ExtensionOwnership::Legacy {
                installed,
                pending,
                shutdown,
                ..
            } => {
                // A former legacy owner may already have shut down the connection.
                !matches!(shutdown, LegacyShutdown::Running)
                    && pending.is_empty()
                    && match installed {
                        LegacyInstallations::None => true,
                        LegacyInstallations::One(installed) => installed.ptr_eq(&owner),
                        LegacyInstallations::Shared => false,
                    }
            }
            ExtensionOwnership::Exclusive {
                owner: installed,
                retired,
            } => {
                if installed.ptr_eq(&owner) && *retired {
                    return Err(Error::Config(
                        "a retired extension instance cannot be reinstalled".into(),
                    ));
                }
                installed.ptr_eq(&owner)
            }
        };
        if !available {
            drop(claims);
            return Err(extension_owned_elsewhere(extension.as_ref()));
        }
    }
    for extension in current.iter().chain(incoming) {
        extension_claim(&mut claims, extension).ownership = ExtensionOwnership::Exclusive {
            owner: owner.clone(),
            retired: false,
        };
    }
    Ok(())
}

fn retire_extension_claims(extensions: &[Arc<dyn Extension>]) {
    if extensions.is_empty() {
        return;
    }
    let mut claims = EXTENSION_CLAIMS.lock().expect("SDK extension ownership");
    for extension in extensions {
        let claim = extension_claim(&mut claims, extension);
        let ExtensionOwnership::Exclusive { retired, .. } = &mut claim.ownership else {
            unreachable!("installed reload extension has an exclusive owner");
        };
        *retired = true;
    }
}

enum ScopedLifecycle<'a> {
    Start {
        cancellation: &'a CancellationToken,
        progress: &'a AtomicUsize,
    },
    ReloadShutdown,
}

struct SessionOwner {
    id: Uuid,
    pending_start: Mutex<Option<PendingStart>>,
    closed: CancellationToken,
    journal: std::sync::Weak<tokio::sync::Mutex<Session>>,
    published_queue: Mutex<Weak<crate::journal::PublishedQueue>>,
    input: std::sync::Weak<tokio::sync::Mutex<mpsc::Receiver<crate::AgentInput>>>,
    config: Mutex<RunConfig>,
}

impl SessionOwner {
    fn publish_queue(&self, journal: &mut Session) {
        let current = journal.publish_queue();
        *self
            .published_queue
            .lock()
            .expect("session queue publication") = current;
    }
}

const MAX_IDLE_INPUT_DEPTH: usize = 16;

struct IdleChildRequest {
    action: IdleChildAction,
    reply: tokio::sync::oneshot::Sender<Result<()>>,
    lifetime: CancellationToken,
    gate: Arc<Mutex<()>>,
}

enum IdleChildAction {
    Input(crate::AgentInput),
    AppendEntry(
        crate::extension::SessionAppend,
        tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
    ),
    ReadEntries(
        Option<String>,
        tokio::sync::oneshot::Sender<crate::ExtensionResult<Vec<crate::CustomEntryRecord>>>,
    ),
}

#[derive(Clone)]
struct IdleInputScope {
    owner: Arc<SessionOwner>,
    detached_hooks: Option<Weak<InputHooks>>,
    children: mpsc::UnboundedSender<IdleChildRequest>,
    host: Arc<dyn crate::ToolHost>,
    states: crate::ExtensionStates,
    cancellation: CancellationToken,
    lifetime: CancellationToken,
    gate: Arc<Mutex<()>>,
    depth: usize,
}

tokio::task_local! {
    static IDLE_INPUT_SCOPE: IdleInputScope;
}

impl IdleInputScope {
    fn is_closed(&self) -> bool {
        self.detached_hooks.is_none() && self.owner.closed.is_cancelled()
    }

    async fn submit(&self, input: crate::AgentInput) -> Result<()> {
        self.submit_action(IdleChildAction::Input(input)).await
    }

    async fn submit_action(&self, action: IdleChildAction) -> Result<()> {
        let (reply, receiver) = tokio::sync::oneshot::channel();
        self.children
            .send(IdleChildRequest {
                action,
                reply,
                lifetime: self.lifetime.clone(),
                gate: self.gate.clone(),
            })
            .map_err(|_| Error::Config("idle input callback has finished".into()))?;
        tokio::select! {
            biased;
            result = receiver => result.map_err(|_| Error::Config("idle input response was lost".into()))?,
            _ = self.lifetime.cancelled() => Err(Error::Config("idle input callback has finished".into())),
            _ = self.cancellation.cancelled() => Err(Error::Cancelled),
        }
    }
}

// Route callback host messages through the same lifetime-checked child lane as
// scoped controls. The owner checks expiry under the scope gate before writing.
struct ScopedIdleHost {
    inner: Arc<dyn crate::ToolHost>,
    scope: IdleInputScope,
    usage_scope: Option<CancellationToken>,
}

impl ScopedIdleHost {
    async fn append(&self, entry: crate::extension::SessionAppend) -> crate::ExtensionResult<()> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.scope
            .submit_action(IdleChildAction::AppendEntry(entry, reply))
            .await
            .map_err(|error| error.to_string())?;
        result
            .await
            .map_err(|_| "session append response lost".to_owned())?
    }
}

#[async_trait::async_trait]
impl crate::ToolHost for ScopedIdleHost {
    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        tokio::select! {
            biased;
            _ = self.scope.lifetime.cancelled() => crate::ClassifierResult::failure(request, Error::Cancelled),
            _ = self.scope.cancellation.cancelled() => crate::ClassifierResult::failure(request, Error::Cancelled),
            result = self.inner.classify(request, cancellation) => result,
        }
    }
    fn supports_custom_entries(&self) -> bool {
        !self.scope.lifetime.is_cancelled()
            && !self.scope.cancellation.is_cancelled()
            && !self.scope.is_closed()
    }
    fn supports_custom_entry_read(&self) -> bool {
        self.supports_custom_entries()
    }
    async fn append_entry(&self, entry: crate::CustomEntry) -> crate::ExtensionResult<()> {
        crate::journal::validate_custom_entry(&entry).map_err(|error| error.to_string())?;
        self.append(crate::extension::SessionAppend::Custom(entry))
            .await
    }
    fn with_callback_lifetime(
        &self,
        lifetime: CancellationToken,
    ) -> Option<Arc<dyn crate::ToolHost>> {
        Some(Arc::new(Self {
            inner: self.inner.clone(),
            scope: self.scope.clone(),
            usage_scope: Some(lifetime),
        }))
    }
    fn supports_usage_records(&self) -> bool {
        self.supports_custom_entries()
            && !self
                .usage_scope
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
    async fn append_usage(&self, record: crate::UsageRecord) -> crate::ExtensionResult<()> {
        if !self.supports_usage_records() {
            return Err("extension callback has ended".into());
        }
        self.append(crate::extension::SessionAppend::Usage(
            Box::new(record),
            self.usage_scope
                .clone()
                .or_else(|| Some(self.scope.lifetime.clone())),
        ))
        .await
    }
    async fn custom_entries(
        &self,
        custom_type: Option<&str>,
    ) -> crate::ExtensionResult<Vec<crate::CustomEntryRecord>> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.scope
            .submit_action(IdleChildAction::ReadEntries(
                custom_type.map(str::to_owned),
                reply,
            ))
            .await
            .map_err(|error| error.to_string())?;
        result
            .await
            .map_err(|_| "custom entry response lost".to_owned())?
    }
    fn supports_prevalidated_call_accounting(&self) -> bool {
        !self.scope.lifetime.is_cancelled() && self.inner.supports_prevalidated_call_accounting()
    }
    fn callback_scope_owner(&self) -> Option<Uuid> {
        Some(self.scope.owner.id)
    }
    fn tools(&self) -> Vec<crate::ToolSpec> {
        self.inner.tools()
    }
    fn supports_progress(&self) -> bool {
        self.inner.supports_progress()
    }
    fn has_ui(&self) -> bool {
        self.inner.has_ui()
    }
    fn supports_custom_messages(&self) -> bool {
        self.inner.supports_custom_messages()
    }
    fn supports_keyed_messages(&self) -> bool {
        false
    }
    fn for_extension(&self, extension_id: &str) -> Option<Arc<dyn crate::ToolHost>> {
        self.inner.for_extension(extension_id).map(|inner| {
            Arc::new(Self {
                inner,
                scope: self.scope.clone(),
                usage_scope: self.usage_scope.clone(),
            }) as Arc<dyn crate::ToolHost>
        })
    }
    async fn call(&self, name: &str, arguments: serde_json::Value) -> crate::Outcome {
        if self.scope.lifetime.is_cancelled() {
            return crate::Outcome::Skipped("idle input callback has finished".into());
        }
        self.inner.call(name, arguments).await
    }
    async fn call_batch(&self, calls: Vec<(String, serde_json::Value)>) -> Vec<crate::Outcome> {
        if self.scope.lifetime.is_cancelled() {
            return calls
                .into_iter()
                .map(|_| crate::Outcome::Skipped("idle input callback has finished".into()))
                .collect();
        }
        self.inner.call_batch(calls).await
    }
    async fn call_batch_prevalidated(
        &self,
        calls: Vec<(String, Option<serde_json::Value>)>,
    ) -> Vec<crate::Outcome> {
        if self.scope.lifetime.is_cancelled() {
            return calls
                .into_iter()
                .map(|_| crate::Outcome::Skipped("idle input callback has finished".into()))
                .collect();
        }
        self.inner.call_batch_prevalidated(calls).await
    }
    async fn report_progress(&self, partial: serde_json::Value) -> crate::ExtensionResult<()> {
        if self.scope.lifetime.is_cancelled() {
            return Err("idle input callback has finished".into());
        }
        self.inner.report_progress(partial).await
    }
    async fn ui(&self, request: crate::UiRequest) -> crate::ExtensionResult<crate::UiResponse> {
        if self.scope.lifetime.is_cancelled() {
            return Err("idle input callback has finished".into());
        }
        self.inner.ui(request).await
    }
    async fn send_message(
        &self,
        message: crate::CustomMessage,
        delivery: crate::CustomMessageDelivery,
    ) -> crate::ExtensionResult<()> {
        crate::journal::validate_custom_message(&message).map_err(|error| error.to_string())?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.scope
            .submit(crate::AgentInput::EnqueueCustom {
                message: crate::QueuedCustomMessage {
                    id: Uuid::new_v4(),
                    message,
                    delivery,
                },
                reply,
            })
            .await
            .map_err(|error| error.to_string())?;
        receive
            .await
            .map_err(|_| "custom message response lost".to_owned())?
            .map_err(|error| error.to_string())
    }
}

pub(crate) fn scope_callback_host(host: Arc<dyn crate::ToolHost>) -> Arc<dyn crate::ToolHost> {
    match IDLE_INPUT_SCOPE.try_with(|scope| scope.clone()) {
        Ok(scope) if host.callback_scope_owner() == Some(scope.owner.id) => {
            Arc::new(ScopedIdleHost {
                inner: host,
                scope,
                usage_scope: None,
            })
        }
        _ => host,
    }
}

// Marks the host with the owner whose journal services its messages. A nested
// session must never inherit the caller's task-local child lane.
struct OwnerBoundHost {
    inner: Arc<dyn crate::ToolHost>,
    owner_id: Uuid,
}
#[async_trait::async_trait]
impl crate::ToolHost for OwnerBoundHost {
    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        self.inner.classify(request, cancellation).await
    }
    fn supports_prevalidated_call_accounting(&self) -> bool {
        self.inner.supports_prevalidated_call_accounting()
    }
    fn with_callback_lifetime(
        &self,
        lifetime: CancellationToken,
    ) -> Option<Arc<dyn crate::ToolHost>> {
        self.inner.with_callback_lifetime(lifetime).map(|inner| {
            Arc::new(Self {
                inner,
                owner_id: self.owner_id,
            }) as Arc<dyn crate::ToolHost>
        })
    }
    fn supports_usage_records(&self) -> bool {
        self.inner.supports_usage_records()
    }
    async fn append_usage(&self, record: crate::UsageRecord) -> crate::ExtensionResult<()> {
        self.inner.append_usage(record).await
    }
    fn callback_scope_owner(&self) -> Option<Uuid> {
        Some(self.owner_id)
    }
    fn tools(&self) -> Vec<crate::ToolSpec> {
        self.inner.tools()
    }
    fn supports_progress(&self) -> bool {
        self.inner.supports_progress()
    }
    fn has_ui(&self) -> bool {
        self.inner.has_ui()
    }
    fn supports_custom_messages(&self) -> bool {
        self.inner.supports_custom_messages()
    }
    fn supports_keyed_messages(&self) -> bool {
        self.inner.supports_keyed_messages()
    }
    fn for_extension(&self, id: &str) -> Option<Arc<dyn crate::ToolHost>> {
        self.inner.for_extension(id).map(|inner| {
            Arc::new(Self {
                inner,
                owner_id: self.owner_id,
            }) as Arc<dyn crate::ToolHost>
        })
    }
    async fn call(&self, name: &str, args: serde_json::Value) -> crate::Outcome {
        self.inner.call(name, args).await
    }
    async fn call_batch(&self, calls: Vec<(String, serde_json::Value)>) -> Vec<crate::Outcome> {
        self.inner.call_batch(calls).await
    }
    async fn call_batch_prevalidated(
        &self,
        calls: Vec<(String, Option<serde_json::Value>)>,
    ) -> Vec<crate::Outcome> {
        self.inner.call_batch_prevalidated(calls).await
    }
    async fn report_progress(&self, partial: serde_json::Value) -> crate::ExtensionResult<()> {
        self.inner.report_progress(partial).await
    }
    async fn ui(&self, request: crate::UiRequest) -> crate::ExtensionResult<crate::UiResponse> {
        self.inner.ui(request).await
    }
    async fn send_message(
        &self,
        message: crate::CustomMessage,
        delivery: crate::CustomMessageDelivery,
    ) -> crate::ExtensionResult<()> {
        self.inner.send_message(message, delivery).await
    }
    async fn send_message_with_key(
        &self,
        message: crate::CustomMessage,
        delivery: crate::CustomMessageDelivery,
        key: &str,
    ) -> crate::ExtensionResult<()> {
        self.inner
            .send_message_with_key(message, delivery, key)
            .await
    }
}

#[derive(Clone)]
pub struct SessionControl {
    scope: Option<IdleInputScope>,
    owner: Arc<SessionOwner>,
    input: mpsc::Sender<crate::AgentInput>,
    active: ActiveRunSlot,
    // Reload spans two admissions. Keep it cancellable without making cloned
    // input controls interpret the handoff as a streaming model operation.
    reload_active: ActiveRunSlot,
    branch_summary_active: Arc<Mutex<Option<CancellationToken>>>,
    shutdown: CancellationToken,
    activity: SessionActivitySlot,
    auto_compaction: crate::AutoCompactionControl,
    retry: crate::RetryControl,
    input_hooks: Arc<Mutex<InputHooks>>,
    input_order: Arc<InputAdmission>,
    reload_callbacks: Arc<tokio::sync::RwLock<()>>,
    events: Weak<SessionEvents>,
    tool_timeout: std::time::Duration,
}

pub(crate) struct InputMessageHost {
    pub(crate) classifier: Option<Arc<dyn crate::Classifier>>,
    pub(crate) input: mpsc::Sender<crate::AgentInput>,
    pub(crate) session_id: Option<Uuid>,
    pub(crate) custom_messages: bool,
    pub(crate) branch_input: Option<BranchInput>,
    pub(crate) run: CancellationToken,
    pub(crate) callback: Option<CancellationToken>,
}

#[async_trait::async_trait]
impl crate::ToolHost for InputMessageHost {
    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        tokio::select! {
            biased;
            _ = self.input.closed() => crate::ClassifierResult::failure(request, Error::Cancelled),
            result = crate::classification::classify(
                self.classifier.as_ref(), request, cancellation,
                Some(self.callback.as_ref().unwrap_or(&self.run)),
            ) => result,
        }
    }

    fn with_callback_lifetime(
        &self,
        lifetime: CancellationToken,
    ) -> Option<Arc<dyn crate::ToolHost>> {
        Some(Arc::new(Self {
            classifier: self.classifier.clone(),
            input: self.input.clone(),
            session_id: self.session_id,
            custom_messages: self.custom_messages,
            branch_input: self.branch_input.clone(),
            run: self.run.clone(),
            callback: Some(lifetime),
        }))
    }

    fn supports_usage_records(&self) -> bool {
        !self.input.is_closed()
            && !self.run.is_cancelled()
            && !self
                .callback
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
    async fn append_usage(&self, record: crate::UsageRecord) -> crate::ExtensionResult<()> {
        crate::AgentInput::request_usage(
            &self.input,
            record,
            self.session_id,
            &self.run,
            self.callback.as_ref(),
        )
        .await
    }

    fn tools(&self) -> Vec<crate::ToolSpec> {
        Vec::new()
    }
    fn supports_custom_messages(&self) -> bool {
        self.custom_messages
    }
    async fn call(&self, _: &str, _: serde_json::Value) -> crate::Outcome {
        crate::Outcome::Skipped("tool calls unavailable in input hooks".into())
    }
    async fn send_message(
        &self,
        message: crate::CustomMessage,
        delivery: crate::CustomMessageDelivery,
    ) -> crate::ExtensionResult<()> {
        if !self.supports_custom_messages() {
            return Err("custom messages are unavailable for this input callback".into());
        }
        crate::journal::validate_custom_message(&message).map_err(|error| error.to_string())?;
        let delivery = if delivery == crate::CustomMessageDelivery::TriggerTurn {
            crate::CustomMessageDelivery::Steer
        } else {
            delivery
        };
        let (reply, receive) = tokio::sync::oneshot::channel();
        let input = crate::AgentInput::EnqueueCustom {
            message: crate::QueuedCustomMessage {
                id: Uuid::new_v4(),
                message,
                delivery,
            },
            reply,
        };
        if let Some(branch) = &self.branch_input {
            branch
                .send(&self.input, input)
                .await
                .map_err(|error| error.to_string())?;
        } else {
            self.input
                .send(input)
                .await
                .map_err(|_| "session is closed".to_owned())?;
        }
        receive
            .await
            .map_err(|_| "custom message response lost".to_owned())?
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone, Default)]
struct InputHooks {
    classifier: Option<Arc<dyn crate::Classifier>>,
    extensions: Vec<Arc<dyn Extension>>,
    lifecycle: Option<Registry>,
    states: crate::ExtensionStates,
}

impl InputHooks {
    fn new(registry: &Registry, session: &Session) -> Self {
        let extensions: Vec<_> = registry
            .extensions
            .iter()
            .filter(|extension| extension.handles_input())
            .cloned()
            .collect();
        let lifecycle = registry
            .has_session_lifecycle_hooks()
            .then(|| registry.clone());
        let states = if extensions.is_empty() && lifecycle.is_none() {
            Default::default()
        } else {
            session.extension_states()
        };
        Self {
            classifier: registry.classifier.clone(),
            extensions,
            lifecycle,
            states,
        }
    }
}

impl SessionControl {
    /// Capture the current idle callback's child lane for use in a spawned task.
    /// The returned control is valid only until that callback finishes.
    pub fn scoped(&self) -> Result<Self> {
        let _guard = self.scoped_guard()?;
        let scope = self
            .callback_scope()
            .ok_or_else(|| Error::Config("no idle input callback scope".into()))?;
        if scope.lifetime.is_cancelled() {
            return Err(Error::Config("idle input callback has finished".into()));
        }
        let mut control = self.clone();
        control.scope = Some(scope);
        Ok(control)
    }

    fn scoped_guard(&self) -> Result<Option<std::sync::MutexGuard<'_, ()>>> {
        let Some(scope) = &self.scope else {
            return Ok(None);
        };
        let guard = scope.gate.lock().expect("idle scope gate");
        if scope.lifetime.is_cancelled() {
            return Err(Error::Config("idle input callback has finished".into()));
        }
        Ok(Some(guard))
    }

    fn callback_scope(&self) -> Option<IdleInputScope> {
        let local = IDLE_INPUT_SCOPE
            .try_with(|scope| scope.clone())
            .ok()
            .filter(|scope| Arc::ptr_eq(&scope.owner, &self.owner));
        if let Some(explicit) = &self.scope {
            if !Arc::ptr_eq(&explicit.owner, &self.owner) {
                return None;
            }
            // An explicit handle remains bound to its original callback even
            // if it is used while another callback has a task-local scope.
            let mut scope = explicit.clone();
            if let Some(local) = local {
                scope.depth = scope.depth.max(local.depth);
            }
            return Some(scope);
        }
        local
    }

    fn callback_input_hooks(&self, scope: Option<&IdleInputScope>) -> InputHooks {
        scope
            .and_then(|scope| scope.detached_hooks.as_ref()?.upgrade())
            .map(|hooks| hooks.as_ref().clone())
            .unwrap_or_else(|| self.input_hooks.lock().expect("SDK input hooks").clone())
    }

    /// Read the session's automatic retry settings without locking its journal.
    pub fn retry_settings(&self) -> Result<crate::RetrySettings> {
        self.with_retry_control(crate::RetryControl::settings)
    }

    pub fn set_retry_settings(&self, settings: crate::RetrySettings) -> Result<()> {
        self.with_retry_control(|retry| retry.configure(settings))
    }

    /// Toggle automatic retries while preserving their configured limits and delay.
    /// An already scheduled retry continues unless it is cancelled separately.
    pub fn set_auto_retry_enabled(&self, enabled: bool) -> Result<()> {
        self.with_retry_control(|retry| retry.set_enabled(enabled))
    }

    /// Whether an automatic retry is currently waiting in backoff.
    pub fn is_retrying(&self) -> Result<bool> {
        self.with_retry_control(crate::RetryControl::is_retrying)
    }

    /// Read the current model-response retry attempt without locking the journal.
    ///
    /// The one-based attempt remains visible through backoff and the retried
    /// request. This returns zero outside a response retry, including during
    /// compaction or branch-summary retries.
    pub fn retry_attempt(&self) -> Result<u32> {
        self.with_retry_control(crate::RetryControl::response_attempt)
    }

    pub fn abort_retry(&self) -> Result<()> {
        self.with_retry_control(crate::RetryControl::abort)
    }

    fn with_retry_control<T>(
        &self,
        operation: impl FnOnce(&crate::RetryControl) -> T,
    ) -> Result<T> {
        let _guard = self.scoped_guard()?;
        if self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        Ok(operation(&self.retry))
    }

    pub fn set_auto_compaction_enabled(&self, enabled: bool) -> Result<()> {
        let _guard = self.scoped_guard()?;
        if self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        self.auto_compaction.set_enabled(enabled);
        Ok(())
    }
    /// Cancel an active manual or automatic context compaction.
    ///
    /// The cancellation window covers preparation and closes at the compaction
    /// commit boundary.
    pub fn abort_compaction(&self) {
        let Ok(_guard) = self.scoped_guard() else {
            return;
        };
        let _ = self.with_active_activity(|activity| activity.compaction.abort_compaction());
    }

    pub fn set_compaction_tokens(&self, settings: crate::CompactionTokens) -> Result<()> {
        let _guard = self.scoped_guard()?;
        if self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        self.auto_compaction.set_token_settings(settings);
        Ok(())
    }

    /// Whether the session is compacting or preparing a tree transition.
    ///
    /// This can be read while an operation holds the journal and does not
    /// require subscribing to compaction events.
    pub fn is_compacting(&self) -> Result<bool> {
        let _guard = self.scoped_guard()?;
        if self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        Ok(self
            .with_active_activity(|activity| activity.compaction.is_compacting())
            .unwrap_or(false))
    }

    /// Whether an agent run is active, including preflight and continuations.
    ///
    /// This can be read while a prompt owns the journal. It clears before the
    /// settled lifecycle hook and when a running future is dropped.
    pub fn is_streaming(&self) -> Result<bool> {
        let _guard = self.scoped_guard()?;
        if self.owner.closed.is_cancelled() || self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        Ok(self
            .with_active_activity(|activity| activity.run.is_active())
            .unwrap_or(false))
    }

    /// Whether the session has no active run, compaction, or tree transition.
    pub fn is_idle(&self) -> Result<bool> {
        let _guard = self.scoped_guard()?;
        if self.owner.closed.is_cancelled() || self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        Ok(self
            .with_active_activity(SessionActivity::is_idle)
            .unwrap_or(true))
    }

    /// Wait for the current SDK operation to settle, returning immediately if idle.
    ///
    /// This does not lock the session journal. Use a cloned control in a separate
    /// host task or command. A busy operation cannot wait for itself from one of
    /// its callbacks. Dropping the waiter leaves the operation running.
    pub async fn wait_for_idle(&self) -> Result<()> {
        let closed = || Error::Config("session is closed".into());
        let settled = {
            let _guard = self.scoped_guard()?;
            if self.owner.closed.is_cancelled() || self.input.is_closed() {
                return Err(closed());
            }
            // Capture the completion latch under the same lock that registers
            // and clears the operation. Completion remains visible to a waiter
            // even if it happens before the future below first polls the latch.
            let slot = self.activity.lock().expect("SDK session activity");
            let Some(activity) = slot.as_ref().filter(|activity| !activity.is_idle()) else {
                return Ok(());
            };
            let same_activity =
                ActivityContext::current().is_some_and(|context| context.contains(activity));
            if same_activity || self.callback_scope().is_some() {
                return Err(Error::Config(
                    "cannot wait for idle from an active session callback".into(),
                ));
            }
            activity.settled.clone()
        };
        tokio::select! {
            biased;
            _ = self.owner.closed.cancelled() => Err(closed()),
            _ = self.input.closed() => Err(closed()),
            _ = settled.cancelled() => Ok(()),
        }
    }

    fn with_active_activity<T>(&self, operation: impl FnOnce(&SessionActivity) -> T) -> Option<T> {
        self.activity
            .lock()
            .expect("SDK session activity")
            .as_deref()
            .map(operation)
    }

    fn register_activity(&self, journal: &Session) -> RegisteredActivity {
        let handles = Arc::new(SessionActivity {
            run: journal.run_status.clone(),
            compaction: journal.compaction_status.clone(),
            settled: CancellationToken::new(),
        });
        *self.activity.lock().expect("SDK session activity") = Some(handles.clone());
        RegisteredActivity {
            slot: self.activity.clone(),
            handles,
        }
    }

    pub async fn steer(&self, content: impl Into<String>) -> Result<Uuid> {
        self.enqueue(
            InputKind::Steer,
            content.into(),
            Vec::new(),
            InputSource::Extension,
        )
        .await
    }
    pub async fn follow_up(&self, content: impl Into<String>) -> Result<Uuid> {
        self.enqueue(
            InputKind::FollowUp,
            content.into(),
            Vec::new(),
            InputSource::Extension,
        )
        .await
    }
    pub async fn steer_with_images(
        &self,
        content: impl Into<String>,
        images: Vec<crate::ImageContent>,
    ) -> Result<Uuid> {
        self.enqueue(
            InputKind::Steer,
            content.into(),
            images,
            InputSource::Extension,
        )
        .await
    }
    pub async fn follow_up_with_images(
        &self,
        content: impl Into<String>,
        images: Vec<crate::ImageContent>,
    ) -> Result<Uuid> {
        self.enqueue(
            InputKind::FollowUp,
            content.into(),
            images,
            InputSource::Extension,
        )
        .await
    }

    /// Queue steering input with an explicit source for extension input hooks.
    /// Submissions within the session's callback scope use [InputSource::Extension].
    pub async fn steer_with_source(
        &self,
        content: impl Into<String>,
        images: Vec<crate::ImageContent>,
        source: InputSource,
    ) -> Result<Uuid> {
        self.enqueue(InputKind::Steer, content.into(), images, source)
            .await
    }

    /// Queue a follow-up with an explicit source for extension input hooks.
    /// Submissions within the session's callback scope use [InputSource::Extension].
    pub async fn follow_up_with_source(
        &self,
        content: impl Into<String>,
        images: Vec<crate::ImageContent>,
        source: InputSource,
    ) -> Result<Uuid> {
        self.enqueue(InputKind::FollowUp, content.into(), images, source)
            .await
    }

    async fn enqueue(
        &self,
        kind: InputKind,
        content: String,
        images: Vec<crate::ImageContent>,
        source: InputSource,
    ) -> Result<Uuid> {
        let id = Uuid::new_v4();
        let mut message = QueuedMessage {
            input: QueuedInput { id, kind, content },
            images,
        };
        message.validate()?;
        drop(self.scoped_guard()?);
        let child = self.callback_scope();
        if let Some(scope) = child {
            return self.enqueue_child(message, scope).await;
        }
        let branch = BranchInput::capture(
            &self
                .events
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?
                .runs
                .input_branch,
        );
        let order = tokio::select! {
            biased;
            _ = branch.token.cancelled() => return Err(BranchInput::changed()),
            order = self.input_order.acquire() => order?,
        };
        if self.owner.closed.is_cancelled() || self.input.is_closed() {
            return Err(Error::Config("session is closed".into()));
        }
        branch.check()?;
        let hooks = self.input_hooks.lock().expect("SDK input hooks").clone();
        if !hooks.extensions.is_empty() {
            let active = self.active.lock().expect("session control").clone();
            let Some(active) = active.filter(|token| !token.is_cancelled()) else {
                return self
                    .enqueue_idle(message, source, hooks, order, branch)
                    .await;
            };
            let event = crate::InputEvent {
                text: message.input.content,
                images: message.images,
                source,
                streaming_behavior: Some(kind),
            };
            let host = Arc::new(InputMessageHost {
                input: self.input.clone(),
                classifier: hooks.classifier.clone(),
                session_id: None,
                custom_messages: true,
                branch_input: Some(branch.clone()),
                run: active.as_ref().clone(),
                callback: None,
            });
            let prepared = tokio::select! {
                biased;
                _ = self.input.closed() => return Err(Error::Config("session is closed".into())),
                _ = branch.token.cancelled() => return Err(BranchInput::changed()),
                _ = active.cancelled() => return Err(Error::Cancelled),
                result = crate::extension::prepare_input_with_host_scoped(
                    &hooks.extensions, event, &hooks.states, host, &branch.token
                ) => result?,
            };
            let Some(prepared) = prepared else {
                branch.check()?;
                return Ok(id);
            };
            message.input.content = prepared.text;
            message.images = prepared.images;
            message.validate()?;
        }
        branch.send(&self.input, message.into()).await?;
        Ok(id)
    }
    async fn enqueue_child(
        &self,
        mut message: QueuedMessage,
        mut scope: IdleInputScope,
    ) -> Result<Uuid> {
        if scope.lifetime.is_cancelled() {
            return Err(Error::Config("idle input callback has finished".into()));
        }
        if scope.depth >= MAX_IDLE_INPUT_DEPTH {
            return Err(Error::Config(
                "idle input callback nesting limit exceeded".into(),
            ));
        }
        scope.depth += 1;
        let id = message.input.id;
        let hooks = self.callback_input_hooks(Some(&scope));
        if !hooks.extensions.is_empty() {
            let event = crate::InputEvent {
                text: std::mem::take(&mut message.input.content),
                images: std::mem::take(&mut message.images),
                source: InputSource::Extension,
                streaming_behavior: None,
            };
            let prepared = tokio::select! {
                biased;
                _ = scope.lifetime.cancelled() => return Err(Error::Config("idle input callback has finished".into())),
                _ = scope.cancellation.cancelled() => return Err(Error::Cancelled),
                result = IDLE_INPUT_SCOPE.scope(scope.clone(),
                    crate::extension::prepare_input_with_host(&hooks.extensions, event, &scope.states, scope.host.clone())) => result?,
            };
            let Some(prepared) = prepared else {
                return Ok(id);
            };
            message.input.content = prepared.text;
            message.images = prepared.images;
            message.validate()?;
        }
        scope.submit(message.into()).await?;
        Ok(id)
    }

    async fn enqueue_idle(
        &self,
        mut message: QueuedMessage,
        source: InputSource,
        hooks: InputHooks,
        order: InputPermit,
        branch: BranchInput,
    ) -> Result<Uuid> {
        let id = message.input.id;
        let closed = &self.owner.closed;
        let journal_owner = self
            .owner
            .journal
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let input_owner = self
            .owner
            .input
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let mut journal = tokio::select! {
            biased;
            _ = closed.cancelled() => return Err(Error::Config("session is closed".into())),
            _ = branch.token.cancelled() => return Err(BranchInput::changed()),
            journal = journal_owner.lock() => journal,
        };
        let mut inputs = tokio::select! {
            biased;
            _ = closed.cancelled() => return Err(Error::Config("session is closed".into())),
            _ = branch.token.cancelled() => return Err(BranchInput::changed()),
            inputs = input_owner.lock() => inputs,
        };
        if closed.is_cancelled() {
            return Err(Error::Config("session is closed".into()));
        }
        branch.check()?;
        self.owner.publish_queue(&mut journal);
        let events = self
            .events
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let mut observe = |event: Notification<'_>| {
            self.observe(&event);
            emit(&events, &event);
        };
        if let Some((_, return_to)) = journal.pending_tree_trigger_handoff() {
            crate::agent::finish_tree_handoff(
                &mut journal,
                &mut inputs,
                return_to,
                &mut observe,
                Some(&events.runs),
            )?;
            branch.check()?;
        }
        if let Some((provider, name, _)) = journal.model_identity_at(journal.head()) {
            let mut config = self.owner.config.lock().expect("run config");
            let registry = config
                .registry
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?;
            let model = selected_branch_client(
                &registry,
                &journal,
                journal.head(),
                provider.as_deref(),
                &name,
            )?
            .ok_or_else(|| {
                Error::Config(format!("session branch requires registered model {name}"))
            })?;
            config.model = Arc::downgrade(&model);
            config.model_name = name;
        } else {
            let config = self.owner.config.lock().expect("run config");
            let registry = config
                .registry
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?;
            let cached = config
                .model
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?;
            if !branch_client(&registry, journal.session_id(), None, &config.model_name)
                .is_some_and(|client| Arc::ptr_eq(&client, &cached))
            {
                return Err(Error::Config(format!(
                    "session branch requires registered model {}",
                    config.model_name
                )));
            }
        }
        let active = ActiveRun::register(&self.active, self.shutdown.child_token());
        self.start_pending(&mut journal, &active.token, &mut observe)
            .await?;
        let (sender, mut incoming) = mpsc::channel(32);
        let host: Arc<dyn crate::ToolHost> = Arc::new(OwnerBoundHost {
            inner: Arc::new(crate::agent::LifecycleMessageHost {
                usage_scope: None,
                sender,
                idle: true,
                classifier: hooks.classifier.clone(),
            }),
            owner_id: self.owner.id,
        });
        let (children, mut child_requests) = mpsc::unbounded_channel();
        let event = crate::InputEvent {
            text: std::mem::take(&mut message.input.content),
            images: std::mem::take(&mut message.images),
            source,
            streaming_behavior: None,
        };
        let states = journal.extension_states();
        let scope = IdleInputScope {
            owner: self.owner.clone(),
            detached_hooks: None,
            children,
            host: host.clone(),
            states: states.clone(),
            cancellation: active.token.as_ref().clone(),
            lifetime: CancellationToken::new(),
            gate: Arc::new(Mutex::new(())),
            depth: 0,
        };
        let future = IDLE_INPUT_SCOPE.scope(
            scope.clone(),
            crate::extension::prepare_input_with_host(&hooks.extensions, event, &states, host),
        );
        let prepared = pump_idle_callback(
            &mut journal,
            &mut observe,
            &mut incoming,
            &mut child_requests,
            &scope,
            future,
        )
        .await?;
        drop(child_requests);
        if let Some(prepared) = prepared {
            message.input.content = prepared.text;
            message.images = prepared.images;
            message.validate()?;
            // The receiver is held by this owner. Drain a full channel before
            // sending rather than awaiting capacity that only we can free.
            if self.input.capacity() == 0 {
                crate::agent::queue_inputs(&mut journal, &mut inputs, &mut observe)?;
            }
            self.input
                .try_send(message.into())
                .map_err(|_| Error::Config("session input channel is unavailable".into()))?;
        }
        let trigger = journal.pending_custom_trigger();
        // Host calls from the triggered run must be able to submit controls.
        drop(order);
        if let Some(trigger_id) = trigger {
            let config = self.owner.config.lock().expect("run config").clone();
            let model = config
                .model
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?;
            let registry = config
                .registry
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?;
            let agent = Agent {
                model: model.as_ref(),
                model_name: &config.model_name,
                registry: &registry,
                system_prompt: &config.system_prompt,
                limits: config.limits,
            };
            let activity = self.register_activity(&journal);
            let result = events
                .with_run_events(
                    &activity,
                    agent.run_correlated_for_sdk(
                        &mut journal,
                        trigger_id,
                        None,
                        &mut inputs,
                        &active.token,
                        &mut |event| emit_run_event(&events, self, &event),
                        &events.runs,
                    ),
                )
                .await;
            let final_inputs = active.finish_inputs(&mut journal, &mut inputs, &mut observe);
            result?;
            final_inputs?;
        } else {
            active.finish_inputs(&mut journal, &mut inputs, &mut observe)?;
        }
        Ok(id)
    }

    async fn start_pending(
        &self,
        journal: &mut Session,
        cancellation: &CancellationToken,
        observer: &mut Observer<'_>,
    ) -> Result<()> {
        let startup = self
            .owner
            .pending_start
            .lock()
            .expect("session startup")
            .as_mut()
            .map(|startup| {
                startup.begun = true;
                startup.clone()
            });
        if let Some(startup) = startup {
            let registry = self
                .owner
                .config
                .lock()
                .expect("run config")
                .registry
                .upgrade()
                .ok_or_else(|| Error::Config("session is closed".into()))?;
            self.notify_scoped_lifecycle(
                &registry,
                journal,
                crate::LifecycleEvent::SessionStart {
                    reason: startup.reason,
                    previous_session_file: startup.previous_session_file,
                },
                ScopedLifecycle::Start {
                    cancellation,
                    progress: &startup.completed_hooks,
                },
                observer,
            )
            .await?;
            self.owner
                .pending_start
                .lock()
                .expect("session startup")
                .take();
        }
        Ok(())
    }

    pub(crate) async fn run_scoped_idle_callback<T, F: std::future::Future<Output = T>>(
        &self,
        journal: &mut Session,
        states: &crate::ExtensionStates,
        classifier: Option<Arc<dyn crate::Classifier>>,
        cancellation: &CancellationToken,
        observer: &mut Observer<'_>,
        callback: impl FnOnce(Arc<dyn crate::ToolHost>) -> F,
    ) -> Result<T> {
        let (sender, mut incoming) = mpsc::channel(32);
        let host: Arc<dyn crate::ToolHost> = Arc::new(OwnerBoundHost {
            inner: Arc::new(crate::agent::LifecycleMessageHost {
                usage_scope: None,
                sender,
                idle: true,
                classifier,
            }),
            owner_id: self.owner.id,
        });
        let (children, mut child_requests) = mpsc::unbounded_channel();
        let scope = IdleInputScope {
            owner: self.owner.clone(),
            detached_hooks: None,
            children,
            host: host.clone(),
            states: states.clone(),
            cancellation: cancellation.clone(),
            lifetime: CancellationToken::new(),
            gate: Arc::new(Mutex::new(())),
            depth: 0,
        };
        let future = IDLE_INPUT_SCOPE.scope(scope.clone(), async {
            Ok(callback(scope_callback_host(host)).await)
        });
        let result = pump_idle_callback(
            journal,
            observer,
            &mut incoming,
            &mut child_requests,
            &scope,
            future,
        )
        .await?;
        // Scoped controls can handle their own message errors. A failed
        // journal write still makes the discovery result unusable.
        journal.ensure_writable()?;
        Ok(result)
    }

    async fn notify_scoped_lifecycle(
        &self,
        registry: &Registry,
        journal: &mut Session,
        event: crate::LifecycleEvent,
        delivery: ScopedLifecycle<'_>,
        observer: &mut Observer<'_>,
    ) -> Result<()> {
        if !registry.has_session_lifecycle_hooks() {
            return Ok(());
        }
        let (cancellation, progress, detached_hooks) = match delivery {
            ScopedLifecycle::Start {
                cancellation,
                progress,
            } => (cancellation.clone(), Some(progress), None),
            ScopedLifecycle::ReloadShutdown => (
                CancellationToken::new(),
                None,
                Some(Arc::new(InputHooks::new(registry, journal))),
            ),
        };
        let states = journal.extension_states();
        let (sender, mut incoming) = mpsc::channel(32);
        let host: Arc<dyn crate::ToolHost> = Arc::new(OwnerBoundHost {
            inner: Arc::new(crate::agent::LifecycleMessageHost {
                usage_scope: None,
                sender,
                idle: true,
                classifier: registry.classifier.clone(),
            }),
            owner_id: self.owner.id,
        });
        let (children, mut child_requests) = mpsc::unbounded_channel();
        let scope = IdleInputScope {
            owner: self.owner.clone(),
            detached_hooks: detached_hooks.as_ref().map(Arc::downgrade),
            children,
            host: host.clone(),
            states: states.clone(),
            cancellation,
            lifetime: CancellationToken::new(),
            gate: Arc::new(Mutex::new(())),
            depth: 0,
        };
        // Both lanes share the observer so a completed hook's error is
        // delivered before cancellation can drop the rest of startup.
        let observer = Mutex::new(observer);
        let observe = |event: Notification<'_>| {
            observer.lock().expect("SDK lifecycle observer")(event);
        };
        let mut lifecycle_observer = observe;
        let mut journal_observer = observe;
        let future = IDLE_INPUT_SCOPE.scope(scope.clone(), async {
            crate::lifecycle::notify_with_active_host(
                registry,
                event,
                &states,
                self.tool_timeout,
                &mut lifecycle_observer,
                crate::lifecycle::ActiveHost::Shared(host),
                progress,
            )
            .await;
            Ok(())
        });
        pump_idle_callback(
            journal,
            &mut journal_observer,
            &mut incoming,
            &mut child_requests,
            &scope,
            future,
        )
        .await
    }

    /// Send custom context during an active operation, acknowledged after journaling.
    pub async fn send_custom_message(
        &self,
        message: crate::CustomMessage,
        delivery: crate::CustomMessageDelivery,
    ) -> Result<()> {
        crate::journal::validate_custom_message(&message)?;
        self.queue_control(|reply| crate::AgentInput::EnqueueCustom {
            message: crate::QueuedCustomMessage {
                id: Uuid::new_v4(),
                message,
                delivery,
            },
            reply,
        })
        .await
    }
    /// Read the selected branch's committed input queue and both delivery modes.
    ///
    /// The snapshot is available during idle and active operations, including
    /// extension callbacks. Inputs buffered in the control channel become
    /// visible when the journal commits them.
    pub fn queue_snapshot(&self) -> Result<crate::SessionQueueSnapshot> {
        let scope = self.scoped_guard()?;
        if self.owner.closed.is_cancelled() {
            return Err(Error::Config("session is closed".into()));
        }
        let journal = self
            .owner
            .journal
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        // The public journal guard can also replace the journal in place.
        // Refresh the publication when the current journal is available.
        if let Ok(mut current) = journal.try_lock() {
            self.owner.publish_queue(&mut current);
        }
        let queue = self
            .owner
            .published_queue
            .lock()
            .expect("session queue publication")
            .upgrade()
            .ok_or_else(|| Error::Config("session queue is unavailable".into()))?;
        drop(journal);
        drop(scope);
        Ok(queue.snapshot())
    }

    /// Clear a running model operation's queue. Use the owned session method while idle.
    pub async fn clear_queued_inputs(&self) -> Result<Vec<QueuedMessage>> {
        self.queue_control(|reply| crate::AgentInput::ClearQueue { reply })
            .await
    }
    pub async fn set_queue_mode(&self, kind: InputKind, mode: crate::QueueMode) -> Result<()> {
        self.queue_control(|reply| crate::AgentInput::SetQueueMode { kind, mode, reply })
            .await
    }
    /// Save a display name and notify lifecycle extensions during an active operation.
    /// Use the owned session while idle.
    pub async fn set_session_name(&self, name: impl Into<String>) -> Result<()> {
        let scope = self.callback_scope();
        if scope
            .as_ref()
            .is_some_and(|scope| scope.depth >= MAX_IDLE_INPUT_DEPTH)
        {
            return Err(Error::Config(
                "idle input callback nesting limit exceeded".into(),
            ));
        }
        // The journal acknowledgement can precede the end of this callback.
        let _callback = if scope.is_none() {
            Some(tokio::select! {
                biased;
                _ = self.owner.closed.cancelled() => return Err(Error::Config("session is closed".into())),
                guard = self.reload_callbacks.read() => guard,
            })
        } else {
            None
        };
        let name = crate::sanitize_session_name(&name.into());
        let ((), run) = self
            .queue_control_with_run(|reply| crate::AgentInput::SetSessionName {
                name: name.clone(),
                reply,
            })
            .await?;
        let hooks = self.callback_input_hooks(scope.as_ref());
        if let Some(registry) = hooks.lifecycle {
            let events = self.events.upgrade();
            let mut observe = |notification: Notification<'_>| {
                if let Some(events) = &events {
                    emit(events, &notification);
                }
            };
            let host = scope
                .as_ref()
                .map(|scope| scope.host.clone())
                .unwrap_or_else(|| {
                    Arc::new(InputMessageHost {
                        input: self.input.clone(),
                        classifier: registry.classifier.clone(),
                        session_id: None,
                        custom_messages: true,
                        branch_input: None,
                        run: run.expect("active operation acknowledged rename"),
                        callback: None,
                    })
                });
            let future = crate::lifecycle::notify_with_host(
                &registry,
                crate::LifecycleEvent::SessionInfoChanged { name: Some(name) },
                &hooks.states,
                self.tool_timeout,
                &mut observe,
                host,
            );
            if let Some(mut scope) = scope {
                scope.depth += 1;
                IDLE_INPUT_SCOPE.scope(scope, future).await;
            } else {
                future.await;
            }
        }
        Ok(())
    }
    async fn queue_control<T>(
        &self,
        input: impl FnOnce(tokio::sync::oneshot::Sender<Result<T>>) -> crate::AgentInput,
    ) -> Result<T> {
        self.queue_control_with_run(input)
            .await
            .map(|(result, _)| result)
    }

    async fn queue_control_with_run<T>(
        &self,
        input: impl FnOnce(tokio::sync::oneshot::Sender<Result<T>>) -> crate::AgentInput,
    ) -> Result<(T, Option<CancellationToken>)> {
        drop(self.scoped_guard()?);
        let (reply, receiver) = tokio::sync::oneshot::channel();
        let child = self.callback_scope();
        if let Some(scope) = child {
            scope.submit(input(reply)).await?;
            return receiver
                .await
                .map_err(|_| Error::Config("queue control response was lost".into()))?
                .map(|result| (result, None));
        }
        let token = {
            let _order = tokio::select! {
                biased;
                _ = self.owner.closed.cancelled() => return Err(Error::Config("session is closed".into())),
                order = self.input_order.acquire() => order?,
            };
            let state = self.active.lock().expect("session control");
            let active = state.as_ref().ok_or_else(|| {
                Error::Config(
                    "queue controls require an active operation; use the owned session while idle"
                        .into(),
                )
            })?;
            if active.is_cancelled() {
                return Err(Error::Cancelled);
            }
            self.input
                .try_send(input(reply))
                .map_err(|_| Error::Config("queue control channel is unavailable".into()))?;
            active.clone()
        };
        tokio::select! {
            biased;
            result = receiver => result
                .map_err(|_| Error::Config("queue control response was lost".into()))?
                .map(|result| (result, Some(token.as_ref().clone()))),
            _ = token.cancelled() => Err(Error::Cancelled),
        }
    }
    pub fn abort(&self) {
        let Ok(_guard) = self.scoped_guard() else {
            return;
        };
        for operation in [&self.reload_active, &self.active] {
            if let Some(active) = operation.lock().expect("session control").as_ref() {
                active.cancel();
            }
        }
    }

    /// Cancel a pending tree-navigation hook or branch summary.
    ///
    /// The target exists during tree preparation and expires when the branch
    /// transition starts committing.
    pub fn abort_branch_summary(&self) {
        let Ok(_guard) = self.scoped_guard() else {
            return;
        };
        if let Some(summary) = self
            .branch_summary_active
            .lock()
            .expect("branch summary control")
            .as_ref()
        {
            summary.cancel();
        }
    }

    /// Permanently cancel active and subsequently registered runs while the
    /// owner waits to close the session. This does not itself close the session.
    pub fn request_shutdown(&self) {
        let Ok(_guard) = self.scoped_guard() else {
            return;
        };
        self.shutdown.cancel();
        if let Some(active) = self.active.lock().expect("session control").as_ref() {
            active.cancel();
        }
    }

    fn observe(&self, event: &Notification<'_>) {
        if let Notification::BranchState(states) = event {
            self.input_hooks.lock().expect("SDK input hooks").states = (*states).clone();
            return;
        }
        let Notification::Committed(record) = event else {
            return;
        };
        let states = match &record.event {
            crate::Event::ExtensionStates { states }
            | crate::Event::Compacted { states, .. }
            | crate::Event::ToolFinished { states, .. } => states,
            _ => return,
        };
        if !states.is_empty() {
            let mut hooks = self.input_hooks.lock().expect("SDK input hooks");
            if !hooks.extensions.is_empty() || hooks.lifecycle.is_some() {
                hooks.states.extend(states.clone());
            }
        }
    }
}

fn branch_client(
    registry: &Registry,
    session: Uuid,
    provider: Option<&str>,
    name: &str,
) -> Option<Arc<dyn Model>> {
    match provider {
        Some(provider) => registry
            .provider_branch_config(session, provider, name)
            .map(|(model, _)| model),
        None => registry.branch_model(session, name),
    }
}

fn selected_branch_client(
    registry: &Registry,
    journal: &Session,
    target: u64,
    provider: Option<&str>,
    name: &str,
) -> Result<Option<Arc<dyn Model>>> {
    Ok(match journal.cycled_model_at(target)? {
        Some(selection) => registry.cycled_model(journal.session_id(), &selection),
        None => branch_client(registry, journal.session_id(), provider, name),
    })
}

type CycledModelResolver =
    dyn Fn(Uuid, &str, &str, &str) -> Result<Option<Arc<dyn Model>>> + Send + Sync;

fn resolve_cycled_client(
    resolver: Option<&CycledModelResolver>,
    selection: &CycledModelSelection,
) -> Result<Option<Arc<dyn Model>>> {
    resolver.map_or(Ok(None), |resolve| {
        resolve(
            selection.id,
            &selection.provider,
            &selection.model,
            &selection.thinking,
        )
    })
}

/// A host-resolved client for a provider-qualified historical selection.
/// The host must resolve the effective endpoint and credentials from trusted
/// configuration; the SDK cannot inspect a model client's endpoint.
pub enum HistoricalModelResolution {
    /// Use a client for the exact requested provider and model.
    Historical(Arc<dyn Model>),
    /// Use a different host-selected provider and model.
    /// If that identity is already registered, return the same `Arc` to avoid
    /// replacing a potentially different endpoint or credential binding.
    Fallback {
        provider: String,
        model: String,
        client: Arc<dyn Model>,
    },
    /// No usable client is available; retain the existing missing-model error.
    Unavailable,
}

/// Describes an automatic fallback without exposing endpoints or credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalModelFallback {
    pub requested_provider: String,
    pub requested_model: String,
    pub provider: String,
    pub model: String,
}

/// Resolves from host-owned catalog, endpoint and credential policy. The
/// callback runs synchronously during construction and branch transitions and must not block.
pub trait HistoricalModelResolver: Send + Sync {
    fn resolve(&self, provider: &str, model: &str) -> Result<HistoricalModelResolution>;
}

impl<F> HistoricalModelResolver for F
where
    F: Fn(&str, &str) -> Result<HistoricalModelResolution> + Send + Sync,
{
    fn resolve(&self, provider: &str, model: &str) -> Result<HistoricalModelResolution> {
        self(provider, model)
    }
}

/// Builds an owned local session while retaining the provider-neutral core APIs.
///
/// ```no_run
/// use std::sync::Arc;
/// use pi_rs_core::{Model, Result, SessionBuilder};
///
/// async fn chat(model: Arc<dyn Model>) -> Result<()> {
///     let mut session = SessionBuilder::new(model, "my-model")
///         .system_prompt("You are an expert coding assistant.")
///         .open("session.jsonl")?;
///     let _events = session.subscribe();
///     let answer = session.prompt("Explain this project").await?;
///     println!("{answer}");
///     session.close().await
/// }
/// ```
pub struct SessionBuilder {
    model: Arc<dyn Model>,
    model_name: String,
    model_provider: Option<String>,
    system_prompt: String,
    registry: Registry,
    limits: Limits,
    tool_timeout_explicit: bool,
    branch_models: std::collections::BTreeMap<String, Arc<dyn Model>>,
    provider_models: std::collections::BTreeMap<(String, String), Arc<dyn Model>>,
    historical_model_resolver: Option<Arc<dyn HistoricalModelResolver>>,
    cycled_model_resolver: Option<Arc<CycledModelResolver>>,
}
impl SessionBuilder {
    pub fn new(model: Arc<dyn Model>, model_name: impl Into<String>) -> Self {
        Self {
            model,
            model_name: model_name.into(),
            model_provider: None,
            system_prompt: "You are a coding assistant running inside pi, a coding agent harness. Help users inspect files, run commands, and modify code.".into(),
            registry: Registry::default(),
            limits: Limits::default(),
            tool_timeout_explicit: false,
            branch_models: Default::default(),
            provider_models: Default::default(),
            historical_model_resolver: None,
            cycled_model_resolver: None,
        }
    }
    pub fn system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = prompt.into();
        self
    }
    /// Supply an extension registry. Sharing instances across SDK sessions is
    /// supported for ordinary use. Reload requires unshared instances.
    pub fn registry(mut self, registry: Registry) -> Self {
        self.registry = registry;
        self
    }
    /// Install a classifier on this builder's current registry.
    pub fn classifier(mut self, classifier: Arc<dyn crate::Classifier>) -> Self {
        self.registry.set_classifier(classifier);
        self
    }
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self.tool_timeout_explicit = true;
        self
    }
    pub fn extension(mut self, extension: Arc<dyn Extension>) -> Result<Self> {
        self.registry.register(extension)?;
        Ok(self)
    }
    /// Register a client for a historical model name, including reopened,
    /// navigated and forked branches. Names must distinguish provider clients.
    pub fn branch_model(mut self, name: impl Into<String>, model: Arc<dyn Model>) -> Result<Self> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(Error::Config("model name is empty".into()));
        }
        self.branch_models.insert(name, model);
        Ok(self)
    }
    /// Identify the provider of the initial client. Without this, it can only
    /// restore legacy selections that do not name a provider.
    pub fn provider(mut self, provider: impl Into<String>) -> Result<Self> {
        let provider = provider.into();
        if provider.trim().is_empty() {
            return Err(Error::Config("provider name is empty".into()));
        }
        self.model_provider = Some(provider);
        Ok(self)
    }

    /// Register a client for an exact provider and model identity.
    pub fn provider_branch_model(
        mut self,
        provider: impl Into<String>,
        name: impl Into<String>,
        model: Arc<dyn Model>,
    ) -> Result<Self> {
        let (provider, name) = (provider.into(), name.into());
        if provider.trim().is_empty() || name.trim().is_empty() {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        self.provider_models.insert((provider, name), model);
        Ok(self)
    }

    /// Opt in to host-controlled restoration or fallback for unavailable,
    /// provider-qualified historical models during construction and branch transitions.
    pub fn historical_model_resolver(mut self, resolver: Arc<dyn HistoricalModelResolver>) -> Self {
        self.historical_model_resolver = Some(resolver);
        self
    }
    /// Resolve a historical model cycle or thinking change by provider, model,
    /// and effective thinking level. Use [Self::cycled_model_resolver_with_id]
    /// when multiple selections with the same values need distinct clients.
    pub fn cycled_model_resolver(
        self,
        resolver: impl Fn(&str, &str, &str) -> Result<Option<Arc<dyn Model>>> + Send + Sync + 'static,
    ) -> Self {
        self.cycled_model_resolver_with_id(move |_, provider, model, level| {
            resolver(provider, model, level)
        })
    }

    /// Resolve a historical SDK selection by its journal binding ID, provider,
    /// model, and effective thinking level. The ID is available when recording
    /// the host mapping through [Session::model_binding_id_at].
    ///
    /// This synchronous callback returns a client authorized for the exact
    /// selection, or `None` if unavailable.
    pub fn cycled_model_resolver_with_id(
        mut self,
        resolver: impl Fn(Uuid, &str, &str, &str) -> Result<Option<Arc<dyn Model>>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.cycled_model_resolver = Some(Arc::new(resolver));
        self
    }

    pub fn open(self, path: impl AsRef<Path>) -> Result<AgentSession> {
        let path = std::path::absolute(path)?;
        let mut session = self.build(Session::open(&path)?)?;
        session.session_file = Some(path);
        Ok(session)
    }
    pub fn ui(mut self, ui: Arc<dyn crate::ExtensionUi>) -> Self {
        self.registry.set_ui(ui);
        self
    }
    pub fn in_memory(self) -> Result<AgentSession> {
        self.build(Session::with_store(MemoryStore::default())?)
    }
    pub fn build(mut self, mut session: Session) -> Result<AgentSession> {
        self.registry
            .omit_default_tool_timeout(!self.tool_timeout_explicit);
        if session.host_binding().is_some() {
            return Err(Error::Session(
                "managed sessions must be opened through their host".into(),
            ));
        }
        if self.model_name.trim().is_empty() {
            return Err(Error::Config("model name is empty".into()));
        }
        let extension_registration_scope = Arc::new(());
        let reservation = self
            .registry
            .reserve_startup_model_bindings(session.session_id())?;
        // Session::open already recovers interrupted handoffs, but callers can
        // also supply a custom store whose temporary branch is still checked out.
        crate::extension_boundary::repair_plan_on_open(&mut session)?;
        if self.historical_model_resolver.is_some() || self.cycled_model_resolver.is_some() {
            session.recover_tree_trigger_handoff()?;
        }
        // Resolve and commit any replacement before changing shared client
        // registrations, so resolver or journal failures cannot replace them.
        let mut resolved = None;
        let mut model_fallback = None;
        let cycled = session.cycled_model_at(session.head())?;
        let mut refreshed_cycles = Vec::new();
        if let Some(resolve) = self.cycled_model_resolver.as_deref() {
            // A new owner reauthorizes its selected binding and any distinct
            // binding startup needs to resume an interrupted tree trigger.
            let mut required_cycles = cycled.as_slice().to_vec();
            for target in session.pending_tree_trigger_heads() {
                if let Some(selection) = session.cycled_model_at(target)?
                    && !required_cycles.contains(&selection)
                {
                    required_cycles.push(selection);
                }
            }
            for selection in required_cycles {
                if let Some(client) = resolve_cycled_client(Some(resolve), &selection)? {
                    refreshed_cycles.push((selection, client));
                }
            }
        }
        if cycled.is_none()
            && let Some(resolver) = &self.historical_model_resolver
            && let Some((Some(provider), name, _)) = session.model_identity_at(session.head())
            && !(self.model_provider.as_deref() == Some(&provider) && self.model_name == name)
            && !self
                .provider_models
                .contains_key(&(provider.clone(), name.clone()))
            && branch_client(&self.registry, session.session_id(), Some(&provider), &name).is_none()
        {
            match resolver.resolve(&provider, &name)? {
                HistoricalModelResolution::Historical(client) => {
                    resolved = Some((provider, name, client));
                }
                HistoricalModelResolution::Fallback {
                    provider: replacement_provider,
                    model,
                    client,
                } => {
                    if replacement_provider.trim().is_empty() || model.trim().is_empty() {
                        return Err(Error::Config(
                            "fallback provider or model name is empty".into(),
                        ));
                    }
                    model_fallback = Some(HistoricalModelFallback {
                        requested_provider: provider,
                        requested_model: name,
                        provider: replacement_provider.clone(),
                        model: model.clone(),
                    });
                    resolved = Some((replacement_provider, model, client));
                }
                HistoricalModelResolution::Unavailable => {}
            }
        }
        // Stage every builder binding before publishing. The fallback
        // identity must not replace a different opaque client.
        if let Some((provider, name, client)) = &resolved {
            let same_default = self.model_provider.as_deref() == Some(provider.as_str())
                && self.model_name == *name;
            if (same_default && !Arc::ptr_eq(&self.model, client))
                || self
                    .provider_models
                    .get(&(provider.clone(), name.clone()))
                    .is_some_and(|existing| !Arc::ptr_eq(existing, client))
            {
                return Err(Error::Config(format!(
                    "model client changed while resolving {provider}/{name}"
                )));
            }
        }
        let mut bindings = Vec::new();
        for (name, model) in self.branch_models {
            bindings.push((None, name, model));
        }
        for ((provider, name), model) in self.provider_models {
            bindings.push((Some(provider), name, model));
        }
        bindings.push((
            self.model_provider.clone(),
            self.model_name.clone(),
            self.model.clone(),
        ));
        if let Some((provider, name, client)) = &resolved {
            bindings.push((Some(provider.clone()), name.clone(), client.clone()));
        }
        let guarded = resolved
            .as_ref()
            .map(|(provider, name, client)| (provider.as_str(), name.as_str(), client));
        // A request-only journal does not carry a provider. Record the initial
        // qualified choice before its first request, while leaving existing
        // historical selections (including unqualified ones) untouched.
        let initial_selection = session.model_identity_at(session.head()).is_none();
        let extension_registration = LegacyExtensionReservation::reserve(
            &self.registry.extensions,
            &extension_registration_scope,
        )?;
        self.registry.commit_session_model_bindings(
            &reservation,
            bindings,
            guarded,
            self.cycled_model_resolver
                .is_some()
                .then_some(refreshed_cycles.as_slice()),
            || {
                if let (Some((provider, name, _)), Some(_)) = (&resolved, &model_fallback) {
                    session.select_provider_model_atomic(provider, name)?;
                } else if initial_selection && let Some(provider) = &self.model_provider {
                    session.select_provider_model_atomic(provider, &self.model_name)?;
                }
                Ok(())
            },
        )?;
        extension_registration.commit();
        drop(reservation);
        if let Some((provider, name, client)) = resolved {
            self.model = client;
            self.model_name = name;
            self.model_provider = Some(provider);
        }
        // Registered historical models must be active even before startup
        // hooks run: synchronous checkout and fork can be called immediately.
        let model_identity_resolved = match session.model_identity_at(session.head()) {
            Some((provider, name, _)) => match selected_branch_client(
                &self.registry,
                &session,
                session.head(),
                provider.as_deref(),
                &name,
            )? {
                Some(client) => {
                    self.model = client;
                    self.model_name = name;
                    self.model_provider = provider;
                    true
                }
                None => false,
            },
            None => true,
        };
        let (sender, input) = mpsc::channel(32);
        let (thinking_level_changes, _) = broadcast::channel(32);
        let (tool_progress, _) = broadcast::channel(32);
        let (assistant_content, _) = broadcast::channel(64);
        let (compaction_events, _) = broadcast::channel(32);
        let (branch_summary_retry, _) = broadcast::channel(32);
        let (model_tool_calls, _) = broadcast::channel(64);
        let (run_settlements, _) = broadcast::channel(32);
        let events = Arc::new(SessionEvents {
            compaction: compaction_events.downgrade(),
            regular: broadcast::channel(64).0,
            tool_progress: tool_progress.downgrade(),
            assistant_content: assistant_content.downgrade(),
            runs: RunEventSinks {
                model_tool_calls: model_tool_calls.downgrade(),
                settlements: run_settlements.downgrade(),
                input_branch: Arc::new(Mutex::new(CancellationToken::new())),
            },
        });
        let weak_events = Arc::downgrade(&events);
        let tool_timeout = self.limits.tool_timeout;
        let auto_compaction = session.auto_compaction_control();
        let retry = session.retry_control();
        let input_hooks = Arc::new(Mutex::new(InputHooks::new(&self.registry, &session)));
        let session_id = session.session_id();
        let published_queue = session.publish_queue();
        let session = Arc::new(tokio::sync::Mutex::new(session));
        let input = Arc::new(tokio::sync::Mutex::new(input));
        let mut registry = self.registry;
        registry.isolate_mcp_runtime();
        registry.isolate_tool_runtime();
        let registry = Arc::new(registry);
        let owner = Arc::new(SessionOwner {
            id: Uuid::new_v4(),
            pending_start: Mutex::new(Some(PendingStart::new(
                crate::SessionStartReason::Startup,
                None,
            ))),
            closed: CancellationToken::new(),
            journal: Arc::downgrade(&session),
            published_queue: Mutex::new(published_queue),
            input: Arc::downgrade(&input),
            config: Mutex::new(RunConfig {
                model: Arc::downgrade(&self.model),
                model_name: self.model_name.clone(),
                system_prompt: self.system_prompt.clone(),
                registry: Arc::downgrade(&registry),
                limits: self.limits.clone(),
            }),
        });
        Ok(AgentSession {
            model: self.model,
            model_name: self.model_name,
            model_provider: self.model_provider,
            model_identity_resolved,
            system_prompt: self.system_prompt,
            registry,
            extension_registration_scope,
            exclusive_extensions: false,
            retired_extensions: Vec::new(),
            limits: self.limits,
            session_id,
            session,
            input,
            events: Some(events),
            tool_progress: Some(tool_progress),
            assistant_content: Some(assistant_content),
            compaction_events: Some(compaction_events),
            branch_summary_retry: Some(branch_summary_retry),
            model_tool_calls: Some(model_tool_calls),
            thinking_level_changes: Some(thinking_level_changes),
            thinking_level_before_revocation: None,
            run_settlements: Some(run_settlements),
            control: SessionControl {
                scope: None,
                owner,
                input: sender,
                active: Arc::new(Mutex::new(None)),
                reload_active: Arc::new(Mutex::new(None)),
                branch_summary_active: Arc::new(Mutex::new(None)),
                shutdown: CancellationToken::new(),
                activity: Arc::new(Mutex::new(None)),
                auto_compaction,
                retry,
                input_hooks,
                input_order: Arc::new(InputAdmission::default()),
                reload_callbacks: Arc::new(tokio::sync::RwLock::new(())),
                events: weak_events,
                tool_timeout,
            },
            closed: false,
            close_shutdown: None,
            reload_shutdown: None,
            session_file: None,
            model_fallback,
            historical_model_resolver: self.historical_model_resolver,
            cycled_model_resolver: self.cycled_model_resolver,
        })
    }
}

struct ReloadShutdown {
    result: Result<()>,
    retired: Vec<Arc<dyn Extension>>,
}

/// A session owns its model, registry and journal. The host can reload the registry while idle.
/// Use cloned controls while `prompt` is awaited. Await `close` for Quit hooks
/// and asynchronous cleanup of the current registry. Dropping the session lets
/// an accepted reload or close finish its cleanup on the running executor.
pub struct AgentSession {
    model: Arc<dyn Model>,
    model_name: String,
    model_provider: Option<String>,
    model_identity_resolved: bool,
    system_prompt: String,
    registry: Arc<Registry>,
    extension_registration_scope: Arc<()>,
    exclusive_extensions: bool,
    retired_extensions: Vec<Arc<dyn Extension>>,
    limits: Limits,
    session_id: Uuid,
    session: Arc<tokio::sync::Mutex<Session>>,
    input: Arc<tokio::sync::Mutex<mpsc::Receiver<crate::AgentInput>>>,
    control: SessionControl,
    events: Option<Arc<SessionEvents>>,
    tool_progress: Option<broadcast::Sender<Arc<ToolProgressUpdate>>>,
    assistant_content: Option<broadcast::Sender<Arc<AssistantContentEvent>>>,
    compaction_events: Option<broadcast::Sender<Arc<CompactionEvent>>>,
    branch_summary_retry: Option<broadcast::Sender<BranchSummaryRetryEvent>>,
    model_tool_calls: Option<broadcast::Sender<Arc<ModelToolCallEvent>>>,
    thinking_level_changes: Option<broadcast::Sender<ThinkingLevelChanged>>,
    // Keep the last effective level while a specific journal binding is revoked.
    thinking_level_before_revocation: Option<(Uuid, String)>,
    run_settlements: Option<broadcast::Sender<RunSettlement>>,
    closed: bool,
    close_shutdown: Option<tokio::sync::oneshot::Receiver<Result<()>>>,
    reload_shutdown: Option<tokio::sync::oneshot::Receiver<ReloadShutdown>>,
    session_file: Option<PathBuf>,
    model_fallback: Option<HistoricalModelFallback>,
    historical_model_resolver: Option<Arc<dyn HistoricalModelResolver>>,
    cycled_model_resolver: Option<Arc<CycledModelResolver>>,
}

#[derive(Clone)]
enum BranchResolution {
    Cycled {
        selection: CycledModelSelection,
        client: Arc<dyn Model>,
        require_existing: bool,
        inherited: bool,
    },
    Registered,
    Legacy {
        model: String,
        client: Arc<dyn Model>,
        inherited: bool,
    },
    Existing {
        provider: String,
        model: String,
        client: Arc<dyn Model>,
    },
    Inherited {
        provider: String,
        model: String,
        client: Arc<dyn Model>,
    },
    Historical {
        provider: String,
        model: String,
        client: Arc<dyn Model>,
    },
    Fallback {
        requested_provider: String,
        requested_model: String,
        provider: String,
        model: String,
        client: Arc<dyn Model>,
    },
}
impl AgentSession {
    /// The fallback chosen for the most recent construction or branch transition, if any.
    pub fn model_fallback(&self) -> Option<&HistoricalModelFallback> {
        self.model_fallback.as_ref()
    }
    fn resolve_cycled_branch(
        &self,
        selection: CycledModelSelection,
        inherited: bool,
    ) -> Result<BranchResolution> {
        let existing = self.registry.cycled_model(self.session_id, &selection);
        let require_existing = existing.is_some();
        let client = match existing {
            Some(client) => Some(client),
            None => resolve_cycled_client(self.cycled_model_resolver.as_deref(), &selection)?,
        }
        .ok_or_else(|| {
            Error::Config(format!(
                "session branch requires a client for cycled model {}/{} at {}",
                selection.provider, selection.model, selection.thinking,
            ))
        })?;
        Ok(BranchResolution::Cycled {
            selection,
            client,
            require_existing,
            inherited,
        })
    }

    fn resolve_branch_model(&self, journal: &Session, target: u64) -> Result<BranchResolution> {
        if let Some(selection) = journal.cycled_model_at(target)? {
            return self.resolve_cycled_branch(selection, false);
        }
        let Some((provider, name, _)) = journal.model_identity_at(target) else {
            let selection = if journal.session_id() == self.session_id {
                journal.cycled_model_at(journal.head())?
            } else {
                let source = self.journal()?;
                source.cycled_model_at(source.head())?
            };
            if let Some(selection) = selection {
                return self.resolve_cycled_branch(selection, true);
            }
            let current = if journal.session_id() == self.session_id {
                journal.model_identity_at(journal.head())
            } else {
                let source = self.journal()?;
                source.model_identity_at(source.head())
            };
            if let Some((Some(provider), name, _)) = &current {
                let client = branch_client(&self.registry, self.session_id, Some(provider), name)
                    .ok_or_else(|| {
                    Error::Config(format!("session branch requires registered model {name}"))
                })?;
                return Ok(BranchResolution::Inherited {
                    provider: provider.clone(),
                    model: name.clone(),
                    client,
                });
            }
            if let Some((None, name, _)) = &current {
                let client = branch_client(&self.registry, self.session_id, None, name)
                    .ok_or_else(|| {
                        Error::Config(format!("session branch requires registered model {name}"))
                    })?;
                return Ok(BranchResolution::Legacy {
                    model: name.clone(),
                    client,
                    inherited: true,
                });
            }
            if !self.model_identity_resolved {
                return Err(Error::Config(
                    "current session model is not registered".into(),
                ));
            }
            if let Some(provider) = &self.model_provider {
                let client = branch_client(
                    &self.registry,
                    self.session_id,
                    Some(provider),
                    &self.model_name,
                )
                .filter(|client| Arc::ptr_eq(client, &self.model))
                .ok_or_else(|| {
                    Error::Config(format!(
                        "session branch requires registered model {}",
                        self.model_name
                    ))
                })?;
                return Ok(BranchResolution::Inherited {
                    provider: provider.clone(),
                    model: self.model_name.clone(),
                    client,
                });
            }
            let client = branch_client(&self.registry, self.session_id, None, &self.model_name)
                .filter(|client| Arc::ptr_eq(client, &self.model))
                .ok_or_else(|| {
                    Error::Config(format!(
                        "session branch requires registered model {}",
                        self.model_name
                    ))
                })?;
            return Ok(BranchResolution::Legacy {
                model: self.model_name.clone(),
                client,
                inherited: true,
            });
        };
        if let Some(client) =
            branch_client(&self.registry, self.session_id, provider.as_deref(), &name)
        {
            return Ok(match provider {
                Some(provider) => BranchResolution::Existing {
                    provider,
                    model: name,
                    client,
                },
                None => BranchResolution::Legacy {
                    model: name,
                    client,
                    inherited: false,
                },
            });
        }
        if let (Some(provider), Some(resolver)) = (provider, &self.historical_model_resolver) {
            return match resolver.resolve(&provider, &name)? {
                HistoricalModelResolution::Historical(client) => Ok(BranchResolution::Historical {
                    provider,
                    model: name,
                    client,
                }),
                HistoricalModelResolution::Fallback {
                    provider: replacement,
                    model,
                    client,
                } => {
                    if replacement.trim().is_empty() || model.trim().is_empty() {
                        return Err(Error::Config(
                            "fallback provider or model name is empty".into(),
                        ));
                    }
                    Ok(BranchResolution::Fallback {
                        requested_provider: provider,
                        requested_model: name,
                        provider: replacement,
                        model,
                        client,
                    })
                }
                HistoricalModelResolution::Unavailable => Err(Error::Config(format!(
                    "session branch requires registered model {name}"
                ))),
            };
        }
        Err(Error::Config(format!(
            "session branch requires registered model {name}"
        )))
    }

    fn restore_branch_model(
        &mut self,
        journal: &Session,
        provider: Option<&str>,
        name: String,
    ) -> Result<()> {
        let model =
            selected_branch_client(&self.registry, journal, journal.head(), provider, &name)?
                .ok_or_else(|| {
                    Error::Config(format!("session branch requires registered model {name}"))
                })?;
        self.model = model;
        self.model_name = name;
        self.model_provider = provider.map(str::to_owned);
        self.model_identity_resolved = true;
        self.refresh_run_config();
        Ok(())
    }
    pub fn auto_compaction_enabled(&self) -> bool {
        self.control.auto_compaction.enabled()
    }
    pub fn controls(&self) -> SessionControl {
        self.control.clone()
    }

    /// Wait for the current SDK operation to settle.
    /// A host task that cannot borrow the session can use [SessionControl::wait_for_idle].
    pub async fn wait_for_idle(&self) -> Result<()> {
        self.control.wait_for_idle().await
    }

    /// A slow subscriber receives a broadcast lag error instead of blocking execution.
    /// Once close begins teardown, new subscribers receive a closed channel.
    pub fn subscribe(&self) -> broadcast::Receiver<SessionEvent> {
        match &self.events {
            Some(events) => events.regular.subscribe(),
            None => {
                let (sender, receiver) = broadcast::channel(1);
                drop(sender);
                receiver
            }
        }
    }

    /// Subscribe to future `agent_settled` notifications for SDK-owned runs.
    ///
    /// A run publishes after its settled lifecycle callbacks, before a separate
    /// run triggered by those callbacks starts. A run-wide abort preserves
    /// queued triggers for a later operation. An undelivered trigger can
    /// resume with its original ID and settles when it reaches a terminal
    /// boundary. A call that only replays a completed reply emits no settlement.
    /// A busy idle waiter is released when its SDK operation finishes, which
    /// may include additional runs.
    /// The stream retains up to 32 notifications, reports lag, and closes when
    /// the session closes. Subscribe before starting work to observe its settlement.
    pub fn subscribe_run_settlement(&self) -> broadcast::Receiver<RunSettlement> {
        match &self.run_settlements {
            Some(events) => events.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    /// Subscribe to live partial results for direct and control-triggered tool calls.
    ///
    /// Subscribe before starting work. The stream is transient and retains up to
    /// 32 updates. Slow receivers get a broadcast lag error and never hold up a
    /// tool. The stream closes on session close or drop. Final results and
    /// durable records remain available through [`Self::subscribe`].
    pub fn subscribe_tool_progress(&self) -> broadcast::Receiver<Arc<ToolProgressUpdate>> {
        match &self.tool_progress {
            Some(progress) => progress.subscribe(),
            None => broadcast::channel(1).1,
        }
    }
    /// Subscribe to provider text and reasoning item events produced by SDK runs.
    ///
    /// The stream is transient and retains up to 64 updates. It closes with the
    /// session. Legacy unindexed deltas still arrive on [`Self::subscribe`].
    /// A cancelled or failed attempt can leave an item without an end event.
    /// Use the request ID to distinguish attempts and committed records for the
    /// authoritative assistant response.
    pub fn subscribe_assistant_content(&self) -> broadcast::Receiver<Arc<AssistantContentEvent>> {
        match &self.assistant_content {
            Some(content) => content.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    /// Subscribe before starting manual compaction or a run that can compact.
    /// The stream retains up to 32 events and closes with this session.
    pub fn subscribe_compaction(&self) -> broadcast::Receiver<Arc<CompactionEvent>> {
        match &self.compaction_events {
            Some(events) => events.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    /// Subscribe before navigating with a model-generated branch summary.
    ///
    /// A sequence begins only if a retry is scheduled and ends once with
    /// [BranchSummaryRetryEvent::Finished], including when navigation is dropped.
    /// The stream retains up to 32 events, reports lag, and closes when the
    /// session closes or is dropped.
    pub fn subscribe_branch_summary_retry(&self) -> broadcast::Receiver<BranchSummaryRetryEvent> {
        match &self.branch_summary_retry {
            Some(events) => events.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    /// Observe model tool-call generation as it happens.
    ///
    /// Subscribe before the prompt to receive updates from the beginning. A
    /// subscription during a prompt receives future updates, including later
    /// deltas and ends for blocks that already opened, without replay.
    ///
    /// The stream retains 64 events and closes with the session. A retry has
    /// a new request ID. Interrupted blocks can be left open. An end event
    /// carries the final block arguments and does not authorize tool execution.
    pub fn subscribe_model_tool_calls(&self) -> broadcast::Receiver<Arc<ModelToolCallEvent>> {
        match &self.model_tool_calls {
            Some(events) => events.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    /// Subscribe to effective thinking level changes from the SDK model and thinking
    /// level setters and cycling methods.
    ///
    /// The event is published after the binding is committed and before selection
    /// hooks. Subscribe before changing the level or model. The stream retains up
    /// to 32 events and slow receivers get a broadcast lag error. Closing or
    /// dropping the session lets receivers drain buffered events before reporting
    /// closure.
    pub fn subscribe_thinking_level_changes(&self) -> broadcast::Receiver<ThinkingLevelChanged> {
        match &self.thinking_level_changes {
            Some(changes) => changes.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    /// Classify without a chat request, tool dispatch, or journal mutation.
    pub async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        crate::classification::classify(
            self.registry.classifier.as_ref(),
            request,
            cancellation,
            Some(&self.control.owner.closed),
        )
        .await
    }

    /// The stable, Pi-visible session ID. Imported journals can retain an
    /// external ID that differs from their native storage UUID.
    pub fn session_id(&self) -> Result<String> {
        Ok(self.journal()?.external_session_id())
    }

    /// The absolute path supplied to the SDK when opening or forking a session.
    /// In-memory sessions and caller-supplied journals have no SDK-managed path.
    pub fn session_file(&self) -> Option<&Path> {
        self.session_file.as_deref()
    }

    /// The latest committed display name, if set. A busy journal returns an error.
    pub fn session_name(&self) -> Result<Option<String>> {
        Ok(self.journal()?.name().map(str::to_owned))
    }

    /// Try to borrow the journal. Drop the guard before another session operation.
    pub fn journal(&self) -> Result<tokio::sync::MutexGuard<'_, Session>> {
        let mut journal = self
            .session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        self.control.owner.publish_queue(&mut journal);
        Ok(journal)
    }

    /// Wait asynchronously until the journal is available.
    pub async fn journal_async(&self) -> tokio::sync::MutexGuard<'_, Session> {
        let mut journal = self.session.lock().await;
        self.control.owner.publish_queue(&mut journal);
        journal
    }
    pub fn messages(&self) -> Result<Vec<Message>> {
        {
            let session = self.journal()?;
            session.conversation_at(session.head())
        }
    }
    /// Text of the latest qualifying assistant reply on the active branch.
    /// A normally completed reply with no text returns `None`. A busy journal
    /// returns an error, as with [`Self::messages`].
    pub fn get_last_assistant_text(&self) -> Result<Option<String>> {
        Ok(self.journal()?.last_assistant_text())
    }
    /// List fork choices in journal order across all branches.
    ///
    /// Each choice contains original user text and the entry ID to pass to
    /// [Self::fork_with_hooks]. Image-only and empty messages are omitted.
    /// Returns an error if the session is closed or its journal is busy.
    pub fn fork_messages(&self) -> Result<Vec<crate::ForkMessage>> {
        self.ensure_open()?;
        self.journal()?.fork_messages()
    }

    /// Usage and message counts across the complete durable session.
    pub fn statistics(&self) -> Result<crate::SessionStats> {
        Ok(self.journal()?.statistics())
    }

    /// Read the durable totals and current branch usage from one journal snapshot.
    ///
    /// Uses the configured [`Limits::context_window`] without calling the model.
    /// Returns an error if the session is closed or its journal is busy.
    pub fn session_stats(&self) -> Result<SdkSessionStats> {
        self.ensure_open()?;
        let journal = self.journal()?;
        Ok(SdkSessionStats {
            session_id: journal.external_session_id(),
            session_file: self.session_file.clone(),
            totals: journal.statistics(),
            context_usage: self
                .limits
                .context_window
                .and_then(|window| journal.context_usage(window)),
        })
    }

    /// Resolve the configured or provider-reported context window within the model timeout.
    pub async fn context_usage(&self) -> Result<Option<crate::ContextUsage>> {
        self.ensure_open()?;
        let (name, model) = {
            let journal = self.session.lock().await;
            if let Some((provider, name, _)) = journal.model_identity_at(journal.head()) {
                let model = selected_branch_client(
                    &self.registry,
                    &journal,
                    journal.head(),
                    provider.as_deref(),
                    &name,
                )?
                .ok_or_else(|| {
                    Error::Config(format!("session branch requires registered model {name}"))
                })?;
                (name, model)
            } else {
                (self.model_name.clone(), self.model.clone())
            }
        };
        let window = match self.limits.context_window {
            Some(window) => Some(window),
            None => platform_time::timeout(self.limits.model_timeout, model.context_window(&name))
                .await
                .ok()
                .flatten(),
        };
        let journal = self.session.lock().await;
        Ok(window.and_then(|window| journal.context_usage(window)))
    }

    pub fn tools(&self) -> Vec<crate::ToolSpec> {
        self.registry.tool_specs()
    }
    /// Names available for nested calls in the configured registry, ordered
    /// by name. Includes inactive tools. Per-request refreshes and dispatch
    /// policies can change availability during a run.
    pub fn callable_tool_names(&self) -> Vec<String> {
        self.registry.callable_tool_names()
    }

    /// Declared output schemas for programmatic calls in the configured registry.
    /// Tools without a schema are absent, even when callable.
    pub fn script_output_schemas(
        &self,
    ) -> std::collections::BTreeMap<String, Arc<serde_json::Value>> {
        self.registry.script_output_schemas()
    }

    /// Names of the configured tools selected for model advertisement.
    /// Branch system checkpoints and per-request registry refreshes can
    /// narrow or otherwise change the tools sent with an individual request.
    pub fn active_tool_names(&self) -> Vec<String> {
        self.registry
            .active_tool_specs()
            .into_iter()
            .map(|spec| spec.name)
            .collect()
    }

    /// Change the model-facing selection for future runs of this session.
    /// Branch system checkpoints still control their declared tool loadout.
    /// Registered tools remain available for orchestration. An unregistered
    /// name rejects the whole selection, matching native registry validation.
    pub fn set_active_tools(&mut self, names: impl IntoIterator<Item = String>) -> Result<()> {
        self.ensure_open()?;
        let journal = self.session.clone();
        let journal = journal
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        let mut registry = (*self.registry).clone();
        registry.set_active_tools(names)?;
        let input_hooks = InputHooks::new(&registry, &journal);
        self.registry = Arc::new(registry);
        self.refresh_run_config();
        *self.control.input_hooks.lock().expect("SDK input hooks") = input_hooks;
        Ok(())
    }

    /// Inspect the session's configured registry, including extension ownership
    /// and model-advertisement status for inactive as well as active tools.
    /// Per-request registry refreshes during a run are not reflected here.
    pub fn registered_tool_info(&self) -> Vec<crate::RegisteredToolInfo> {
        self.registry.registered_tool_info()
    }

    /// Look up a configured tool by its exact registered name, including inactive tools.
    /// Like the full inventory, this describes the session's configured registry,
    /// without per-request refreshes or authorization decisions.
    pub fn registered_tool(&self, name: &str) -> Option<crate::RegisteredToolInfo> {
        self.registry.registered_tool(name)
    }

    /// Snapshot the configured tool renderer chain for host presentation.
    pub fn tool_renderers(&self) -> crate::ToolRendererRegistry {
        self.registry.tool_renderers()
    }
    /// Snapshot configured custom-message renderers for the host presentation.
    pub fn custom_message_renderers(&self) -> crate::CustomMessageRenderers {
        self.registry.custom_message_renderers()
    }

    /// Snapshot configured branch-local entry renderers for a presentation host.
    pub fn custom_entry_renderers(&self) -> crate::CustomEntryRenderers {
        self.registry.custom_entry_renderers()
    }

    /// Snapshot configured Markdown transformers for a presentation host.
    pub fn markdown_transformers(&self) -> crate::MarkdownTransformers {
        self.registry.markdown_transformers()
    }

    /// Run the presentation host's registered autocomplete chain for this session.
    /// The host supplies its fallback and discards results for stale drafts.
    pub async fn autocomplete_chain(
        &self,
        providers: &[crate::AutocompleteCallback],
        call: &crate::AutocompleteCall,
        fallback: Option<crate::AutocompleteReply>,
    ) -> Option<crate::AutocompleteReply> {
        self.registry
            .autocomplete_chain(providers, call, fallback)
            .await
    }

    /// Drive delegated completions with a fallback that accepts rewritten inputs.
    pub async fn autocomplete_chain_with<F, Fut>(
        &self,
        providers: &[crate::AutocompleteCallback],
        call: &crate::AutocompleteCall,
        fallback: F,
    ) -> Option<crate::AutocompleteReply>
    where
        F: Fn(crate::AutocompleteCall) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = Option<crate::AutocompleteReply>> + Send,
    {
        self.registry
            .autocomplete_chain_with(providers, call, fallback)
            .await
    }

    /// Inspect configured extension commands, including collision-resolved
    /// invocation names and extension provenance. Prompt templates, skills and
    /// built-in host commands remain the host's responsibility. Per-request
    /// registry refreshes are not reflected in this configured snapshot.
    pub fn registered_commands(&self) -> Vec<SdkRegisteredCommand> {
        self.registry
            .registered_commands()
            .into_iter()
            .map(|command| SdkRegisteredCommand {
                extension_id: command.extension_id,
                name: command.name,
                invocation_name: command.invocation_name,
                description: command.description,
                source_path: command
                    .source_path
                    .map(|path| path.to_string_lossy().into_owned()),
                source_kind: command.source_kind,
            })
            .collect()
    }

    /// Execute a collision-resolved invocation returned by `registered_commands`.
    /// Unlike Pi's `prompt`, native `prompt` does not dispatch slash commands;
    /// hosts explicitly route commands through this method.
    pub async fn invoke_registered_command(
        &mut self,
        invocation: &str,
        arguments: &str,
    ) -> Result<Option<String>> {
        let command = self
            .registry
            .registered_commands()
            .into_iter()
            .find(|command| command.invocation_name == invocation)
            .ok_or_else(|| Error::Config("extension command is not registered".into()))?;
        self.extension_command_and_run(&command.extension_id, &command.name, arguments)
            .await
    }
    /// Snapshot the active branch's committed steering and follow-up inputs in
    /// journal order, including any image attachments. Inputs still in the
    /// control channel become visible once the session commits them.
    pub fn queued_inputs(&self) -> Result<Vec<QueuedMessage>> {
        Ok(self.journal()?.queued_inputs())
    }

    /// Read the selected branch's committed input queue and both delivery modes.
    pub fn queue_snapshot(&self) -> Result<crate::SessionQueueSnapshot> {
        self.control.queue_snapshot()
    }

    /// Read the active branch's committed delivery mode for this input kind.
    pub fn queue_mode(&self, kind: InputKind) -> Result<crate::QueueMode> {
        Ok(self.journal()?.queue_mode(kind))
    }

    pub fn pending_inputs(&self) -> Result<usize> {
        let input = self
            .input
            .try_lock()
            .map_err(|_| Error::Session("session input is in use".into()))?;
        Ok(input.len() + self.journal()?.queued_inputs().len())
    }
    /// Clear pending input while idle and emit a queue snapshot after recording any removals.
    pub fn clear_queued_inputs(&mut self) -> Result<Vec<QueuedMessage>> {
        self.ensure_open()?;
        let events = self.events.as_ref().expect("open session").clone();
        let mut input = self
            .input
            .try_lock()
            .map_err(|_| Error::Session("session input is in use".into()))?;
        let mut journal = self
            .session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        let mut observe = |event: Notification<'_>| emit(&events, &event);
        crate::agent::queue_inputs(&mut journal, &mut input, &mut observe)?;
        crate::agent::clear_queued_inputs(&mut journal, &mut observe)
    }
    pub fn set_queue_mode(&mut self, kind: InputKind, mode: crate::QueueMode) -> Result<()> {
        self.ensure_open()?;
        let count = self
            .session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .records()
            .len();
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .set_queue_mode(kind, mode)?;
        if count
            != self
                .session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?
                .records()
                .len()
        {
            self.emit_last()?;
        }
        Ok(())
    }
    pub fn model_name(&self) -> &str {
        &self.model_name
    }

    /// Provider of the selected runtime model. Legacy provider-less selections
    /// return `None`. Returns an error if the journal is busy, the historical
    /// model or client binding is unavailable, or direct journal changes have
    /// not been reconciled. This is a point-in-time check, not an authorization grant.
    pub fn model_provider(&self) -> Result<Option<&str>> {
        self.registered_model_level(&*self.journal()?)?;
        Ok(self.model_provider.as_deref())
    }

    /// Read the effective thinking level of the selected model on this branch.
    ///
    /// An unset level is `off`. Returns an error if the session is closed, the
    /// journal is busy or restoring a branch, or the model binding needs to be
    /// resolved or reconciled. This makes no provider calls.
    pub fn thinking_level(&self) -> Result<String> {
        self.ensure_open()?;
        let journal = self.journal()?;
        if journal.pending_tree_trigger_handoff().is_some() {
            return Err(Error::Session("session is restoring a branch".into()));
        }
        Ok(self
            .registered_model_level(&journal)?
            .unwrap_or_else(|| "off".into()))
    }

    /// Read the current thinking selection and its display choices together.
    ///
    /// Uses the same session checks as [Self::thinking_level]. Returns `None`
    /// for provider-less history and for identities outside this catalog.
    /// Defaults describe Pi's picker. Hosts still authorize and bind any change.
    pub fn thinking_options(
        &self,
        catalog: &crate::ModelCatalog,
    ) -> Result<Option<SessionThinkingOptions>> {
        let level = self.thinking_level()?;
        let Some(provider) = self.model_provider.as_deref() else {
            return Ok(None);
        };
        let Some(entry) = catalog.find(provider, &self.model_name) else {
            return Ok(None);
        };
        let supports_thinking = entry.info.and_then(|info| info.reasoning);
        let declared = catalog.thinking_levels(entry.provider, entry.model);
        let levels = match (declared, supports_thinking) {
            (Some(levels), _) => Some(levels.to_vec()),
            (None, Some(true)) => Some(
                ["off", "minimal", "low", "medium", "high"]
                    .map(str::to_owned)
                    .into(),
            ),
            (None, Some(false)) => Some(vec!["off".into()]),
            (None, None) => None,
        };
        Ok(Some(SessionThinkingOptions {
            provider: entry.provider.to_owned(),
            model: entry.model.to_owned(),
            level,
            supports_thinking,
            levels,
            levels_declared: declared.is_some(),
        }))
    }

    fn registered_model_level(&self, journal: &Session) -> Result<Option<String>> {
        let selection = journal.model_identity_at(journal.head());
        let matches_selection = selection.as_ref().is_none_or(|(provider, name, _)| {
            provider.as_deref() == self.model_provider.as_deref() && *name == self.model_name
        });
        let registered = selected_branch_client(
            &self.registry,
            journal,
            journal.head(),
            self.model_provider.as_deref(),
            &self.model_name,
        )?
        .is_some_and(|client| Arc::ptr_eq(&client, &self.model));
        if !self.model_identity_resolved || !matches_selection || !registered {
            return Err(Error::Config(
                "current session model is not registered or reconciled".into(),
            ));
        }
        Ok(selection.and_then(|(_, _, level)| level))
    }

    /// Supply a client for a historical model name in this session.
    pub fn register_branch_model(
        &self,
        name: impl Into<String>,
        model: Arc<dyn Model>,
    ) -> Result<()> {
        self.ensure_open()?;
        self.registry.register_session_branch_model(
            self.session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?
                .session_id(),
            name.into(),
            model,
        )
    }

    /// Register a historical client without conflating identical model IDs.
    pub fn register_provider_branch_model(
        &self,
        provider: &str,
        name: &str,
        model: Arc<dyn Model>,
    ) -> Result<()> {
        self.ensure_open()?;
        self.registry
            .register_session_provider_model(self.session_id, provider, name, model)
    }

    pub fn set_model(&mut self, model: Arc<dyn Model>, name: impl Into<String>) -> Result<()> {
        self.set_model_identity(model, None, name.into())
    }

    /// Select and register a client under its exact provider and model identity.
    pub fn set_provider_model(
        &mut self,
        model: Arc<dyn Model>,
        provider: &str,
        name: impl Into<String>,
    ) -> Result<()> {
        if provider.trim().is_empty() {
            return Err(Error::Config("provider name is empty".into()));
        }
        self.set_model_identity(model, Some(provider), name.into())
    }

    fn set_model_identity(
        &mut self,
        model: Arc<dyn Model>,
        provider: Option<&str>,
        name: String,
    ) -> Result<()> {
        self.apply_model_selection(&ModelSelection {
            client: model,
            provider: provider.map(str::to_owned),
            name,
            thinking: None,
        })
        .map(|_| ())
    }

    fn apply_model_selection(&mut self, selection: &ModelSelection) -> Result<String> {
        self.ensure_open()?;
        if selection.name.trim().is_empty()
            || selection
                .provider
                .as_deref()
                .is_some_and(|provider| provider.trim().is_empty())
        {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        let session = self.session.clone();
        let mut journal = session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        self.commit_model_selection(&mut journal, selection, false)
    }

    fn commit_model_selection(
        &mut self,
        journal: &mut Session,
        selection: &ModelSelection,
        thinking_only: bool,
    ) -> Result<String> {
        let ModelSelection {
            client,
            provider,
            name,
            thinking,
        } = selection;
        let provider = provider.as_deref();
        let count = journal.records().len();
        let previous_level = self
            .thinking_level_before_revocation
            .as_ref()
            .filter(|(binding_id, _)| {
                !self.model_identity_resolved
                    && journal.model_binding_id_at(journal.head()) == Some(*binding_id)
            })
            .map_or_else(
                || committed_thinking_level(journal),
                |(_, level)| level.clone(),
            );
        let revoked_binding = if let (Some(provider), Some(thinking)) = (provider, thinking) {
            let exact = CycledModelSelection {
                id: Uuid::new_v4(),
                provider: provider.into(),
                model: name.clone(),
                thinking: thinking.clone(),
            };
            let (_, revoked) = self.registry.commit_cycled_model(
                self.session_id,
                &exact,
                client.clone(),
                false,
                || journal.select_cycled_model(&exact, thinking_only),
            )?;
            revoked.then_some(exact.id)
        } else {
            let replaces_selected_client =
                journal.model_identity_at(journal.head()).is_some_and(
                    |(selected_provider, selected_name, _)| {
                        selected_provider.as_deref() == provider && selected_name == *name
                    },
                ) && branch_client(&self.registry, self.session_id, provider, name)
                    .is_some_and(|existing| !Arc::ptr_eq(&existing, client));
            if replaces_selected_client && let Some(provider) = provider {
                journal.select_provider_model_atomic(provider, name)?;
            } else {
                journal.select_provider_model(provider, name, None)?;
            }
            if let Some(provider) = provider {
                self.registry.register_session_provider_model(
                    self.session_id,
                    provider,
                    name,
                    client.clone(),
                )?;
            } else {
                self.registry.register_session_branch_model(
                    self.session_id,
                    name.clone(),
                    client.clone(),
                )?;
            }
            None
        };
        if count != journal.records().len()
            && let (Some(events), Some(record)) = (&self.events, journal.records().last())
        {
            emit(events, &Notification::Committed(record));
        }
        self.model = client.clone();
        self.model_name = name.clone();
        self.model_provider = provider.map(str::to_owned);
        self.model_identity_resolved = revoked_binding.is_none();
        self.refresh_run_config();
        if let Some(binding_id) = revoked_binding {
            self.thinking_level_before_revocation = Some((binding_id, previous_level));
            return Err(Error::Config(
                "model client was revoked during selection".into(),
            ));
        }
        self.thinking_level_before_revocation = None;
        if let Some(sender) = self
            .thinking_level_changes
            .as_ref()
            .filter(|sender| sender.receiver_count() != 0)
        {
            let level = committed_thinking_level(journal);
            if level != previous_level {
                let _ = sender.send(ThinkingLevelChanged { level });
            }
        }
        Ok(previous_level)
    }

    /// Set the model and await selection hooks after the journal is committed.
    /// Hosts with richer model metadata can provide a Pi-shaped descriptor; its
    /// `id` should identify the same model as `name`.
    pub async fn set_model_with_hooks(
        &mut self,
        model: Arc<dyn Model>,
        name: impl Into<String>,
        descriptor: serde_json::Value,
        previous_descriptor: Option<serde_json::Value>,
    ) -> Result<()> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(Error::Config("model name is empty".into()));
        }
        let provider = match descriptor.get("provider") {
            Some(serde_json::Value::String(provider)) if !provider.trim().is_empty() => {
                Some(provider.clone())
            }
            Some(_) => return Err(Error::Config("invalid model provider".into())),
            None => None,
        };
        self.select_model_with_hooks(
            ModelSelection {
                client: model,
                provider,
                name,
                thinking: None,
            },
            descriptor,
            previous_descriptor,
            crate::ModelSelectSource::Set,
        )
        .await
    }

    /// Cycle through an ordered snapshot of models authorized by the host.
    ///
    /// A nonempty scope replaces the available order and is filtered using the
    /// snapshot's exact provider and model identities. Duplicate identities keep
    /// their first entry in each list. An absent current identity starts at the
    /// first or last eligible entry, depending on direction. A no-op leaves the
    /// session untouched and skips the binding callback and selection hooks.
    ///
    /// The host supplies a synchronous callback to bind the selected identity
    /// and requested thinking level to an already authorized client. It returns
    /// the client and its effective thinking level (after any capability clamp).
    /// Requested levels prefer an explicit scope override, per-model default,
    /// global default, then the current SDK level (implicitly `off`).
    /// The SDK commits the model and effective level in a single session record
    /// before selection hooks. As with [Self::set_model_with_hooks], an error
    /// after commit can leave the new selection active. Application settings
    /// and the scope remain host-owned.
    pub async fn cycle_model(
        &mut self,
        direction: ModelCycleDirection,
        available: &[ModelCycleEntry<'_>],
        scoped: &[ModelCycleEntry<'_>],
        default_thinking: Option<&str>,
        bind: impl FnOnce(&str, &str, &str) -> Result<(Arc<dyn Model>, String)>,
    ) -> Result<Option<ModelCycleResult>> {
        self.ensure_open()?;
        let ((current_provider, current_model, current_thinking), supports_metadata) = {
            let journal = self.journal()?;
            let head = journal
                .pending_tree_trigger_handoff()
                .map_or(journal.head(), |(_, return_to)| return_to);
            (
                journal.model_identity_at(head).unwrap_or_else(|| {
                    (self.model_provider.clone(), self.model_name.clone(), None)
                }),
                journal.supports_record_metadata(),
            )
        };
        let is_scoped = !scoped.is_empty();
        let authorized: HashSet<_> = available.iter().map(ModelCycleEntry::identity).collect();
        let order = if is_scoped { scoped } else { available };
        let mut seen = HashSet::new();
        let eligible: Vec<_> = order
            .iter()
            .filter(|entry| authorized.contains(&entry.identity()) && seen.insert(entry.identity()))
            .collect();
        let current = eligible.iter().position(|entry| {
            Some(entry.provider) == current_provider.as_deref() && entry.model == current_model
        });
        let Some(index) = next_cycle_index(current, eligible.len(), direction) else {
            return Ok(None);
        };
        if !supports_metadata {
            return Err(Error::Session(
                "model cycling requires a store with record metadata".into(),
            ));
        }
        let next = eligible[index];
        if next.provider.trim().is_empty() || next.model.trim().is_empty() {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        let requested = next
            .thinking
            .or_else(|| {
                available
                    .iter()
                    .find(|entry| entry.identity() == next.identity())
                    .and_then(|entry| entry.thinking)
            })
            .or(default_thinking)
            .or(current_thinking.as_deref())
            .unwrap_or("off");
        let (client, thinking) = bind(next.provider, next.model, requested)?;
        if thinking.trim().is_empty() {
            return Err(Error::Config("effective thinking level is empty".into()));
        }
        let result = ModelCycleResult {
            provider: next.provider.into(),
            model: next.model.into(),
            thinking,
            is_scoped,
        };
        self.select_model_with_hooks(
            ModelSelection {
                client,
                provider: Some(result.provider.clone()),
                name: result.model.clone(),
                thinking: Some(result.thinking.clone()),
            },
            serde_json::json!({"provider": result.provider, "id": result.model}),
            None,
            crate::ModelSelectSource::Cycle,
        )
        .await?;
        Ok(Some(result))
    }

    /// Change the current model's thinking level and return the new effective level.
    ///
    /// The host binds the requested level for the exact current identity and can
    /// clamp it to a listed level. An unsupported model or an unchanged level
    /// returns `Ok(None)`. A request for the current listed level skips binding.
    /// The client must already be authorized and configured by the host.
    pub async fn set_thinking_level(
        &mut self,
        capabilities: ThinkingLevelCapabilities<'_>,
        requested: &str,
        bind: impl FnOnce(&str, &str, &str) -> Result<ThinkingLevelBinding>,
    ) -> Result<Option<String>> {
        self.update_thinking_level(capabilities, Some(requested), bind)
            .await
    }

    /// Advance through the current model's host-authorized levels, wrapping at the end.
    ///
    /// If the current level is absent, start at the first level. Return the
    /// changed effective level after any host clamp, or `Ok(None)` for a no-op.
    pub async fn cycle_thinking_level(
        &mut self,
        capabilities: ThinkingLevelCapabilities<'_>,
        bind: impl FnOnce(&str, &str, &str) -> Result<ThinkingLevelBinding>,
    ) -> Result<Option<String>> {
        self.update_thinking_level(capabilities, None, bind).await
    }

    async fn update_thinking_level(
        &mut self,
        capabilities: ThinkingLevelCapabilities<'_>,
        requested: Option<&str>,
        bind: impl FnOnce(&str, &str, &str) -> Result<ThinkingLevelBinding>,
    ) -> Result<Option<String>> {
        self.ensure_open()?;
        if self.control.shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let ThinkingLevelCapabilities {
            provider,
            model,
            levels,
        } = capabilities;
        if provider.trim().is_empty() || model.trim().is_empty() {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        let mut seen = HashSet::new();
        if levels
            .iter()
            .any(|level| level.trim().is_empty() || !seen.insert(*level))
            || requested.is_some_and(|level| level.trim().is_empty())
        {
            return Err(Error::Config(
                "thinking levels must be nonempty and capabilities must be unique".into(),
            ));
        }
        let (previous_level, requested, supports_metadata) = {
            let journal = self.journal()?;
            let previous = self.thinking_level_for(&journal, capabilities)?;
            let requested = requested.or_else(|| {
                let current = levels.iter().position(|level| *level == previous);
                next_cycle_index(current, levels.len(), ModelCycleDirection::Forward)
                    .map(|index| levels[index])
            });
            let Some(requested) =
                requested.filter(|requested| !levels.is_empty() && *requested != previous)
            else {
                return Ok(None);
            };
            (previous, requested, journal.supports_record_metadata())
        };

        let binding = bind(provider, model, requested)?;
        if binding.provider != provider || binding.model != model {
            return Err(Error::Config(
                "thinking client must match the current provider and model".into(),
            ));
        }
        if !levels.contains(&binding.level.as_str()) {
            return Err(Error::Config(
                "effective thinking level is outside the host capabilities".into(),
            ));
        }
        let level = binding.level;
        if previous_level == level {
            return Ok(None);
        }

        if !supports_metadata {
            return Err(Error::Session(
                "thinking level changes require a store with record metadata".into(),
            ));
        }
        self.start().await?;
        if self.control.shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // Startup can recover a transient branch. Check the effective selection
        // again under the journal guard used for the commit and notification.
        let session = self.session.clone();
        let mut journal = session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        if journal.pending_tree_trigger_handoff().is_some()
            || self.thinking_level_for(&journal, capabilities)? != previous_level
        {
            return Err(Error::Session(
                "thinking selection changed during startup".into(),
            ));
        }
        self.commit_model_selection(
            &mut journal,
            &ModelSelection {
                client: binding.client,
                provider: Some(binding.provider),
                name: binding.model,
                thinking: Some(level.clone()),
            },
            true,
        )?;
        if self.registry.has_model_selection_hooks() {
            self.notify_selection_in_journal(
                &mut journal,
                crate::LifecycleEvent::ThinkingLevelSelect {
                    level: level.clone(),
                    previous_level,
                },
            )
            .await?;
        }
        drop(journal);
        let _ = self.drain_idle_triggers().await?;
        Ok(Some(level))
    }

    fn thinking_level_for(
        &self,
        journal: &Session,
        capabilities: ThinkingLevelCapabilities<'_>,
    ) -> Result<String> {
        let target = journal
            .pending_tree_trigger_handoff()
            .map_or(journal.head(), |(_, return_to)| return_to);
        let (provider, model, level) = journal
            .model_identity_at(target)
            .unwrap_or_else(|| (self.model_provider.clone(), self.model_name.clone(), None));
        if provider.as_deref() != Some(capabilities.provider) || model != capabilities.model {
            return Err(Error::Config(
                "thinking capabilities must match the current provider and model".into(),
            ));
        }
        if selected_branch_client(&self.registry, journal, target, provider.as_deref(), &model)?
            .is_none()
        {
            return Err(Error::Config(
                "current session model binding is unavailable".into(),
            ));
        }
        Ok(level.unwrap_or_else(|| "off".into()))
    }

    async fn select_model_with_hooks(
        &mut self,
        selection: ModelSelection,
        descriptor: serde_json::Value,
        previous_descriptor: Option<serde_json::Value>,
        source: crate::ModelSelectSource,
    ) -> Result<()> {
        let (fallback_previous, startup_error, _) = self
            .start_with_fallback(Some(&selection), true, false, None)
            .await?;
        // A cycle that supplied the startup fallback has already committed
        // both the model and the effective thinking level.
        let (previous_provider, previous_name, previous_level) = match fallback_previous {
            Some(previous) => {
                if selection.thinking.is_none() {
                    self.apply_model_selection(&selection)?;
                }
                previous
            }
            None => {
                let previous_provider = {
                    let journal = self.journal()?;
                    journal
                        .model_identity_at(journal.head())
                        .and_then(|(provider, _, _)| provider)
                };
                let previous_name = self.model_name.clone();
                let previous_level = self.apply_model_selection(&selection)?;
                (previous_provider, previous_name, previous_level)
            }
        };
        let level = selection.thinking.as_deref().unwrap_or("off");
        if previous_level != level {
            self.notify_selection_event(crate::LifecycleEvent::ThinkingLevelSelect {
                level: level.into(),
                previous_level,
            })
            .await?;
        }
        let previous_descriptor = previous_descriptor.or_else(|| {
            matches!(source, crate::ModelSelectSource::Cycle).then(|| {
                let mut descriptor = serde_json::json!({"id": previous_name});
                if let Some(provider) = &previous_provider {
                    descriptor["provider"] = serde_json::json!(provider);
                }
                descriptor
            })
        });
        let descriptor_changed = previous_descriptor.as_ref().is_some_and(|previous| {
            previous
                .get("provider")
                .zip(descriptor.get("provider"))
                .is_some_and(|(left, right)| left != right)
                || previous
                    .get("id")
                    .zip(descriptor.get("id"))
                    .is_some_and(|(left, right)| left != right)
        });
        if previous_name != selection.name
            || previous_provider != selection.provider
            || descriptor_changed
        {
            self.notify_selection_event(crate::LifecycleEvent::ModelSelect {
                model: descriptor,
                previous_model: previous_descriptor,
                source,
            })
            .await?;
        }
        if let Some(error) = startup_error {
            return Err(error);
        }
        let _ = self.drain_idle_triggers().await?;
        Ok(())
    }

    async fn notify_selection_event(&mut self, event: crate::LifecycleEvent) -> Result<()> {
        if self.registry.has_model_selection_hooks() {
            self.notify_selection_in_journal(&mut *self.journal()?, event)
                .await?;
        }
        Ok(())
    }

    async fn notify_selection_in_journal(
        &self,
        journal: &mut Session,
        event: crate::LifecycleEvent,
    ) -> Result<()> {
        let events = self.events.as_ref().expect("open session");
        crate::lifecycle::notify_idle_with_host(
            &self.registry,
            journal,
            event,
            self.limits.tool_timeout,
            &mut |notification| emit(events, &notification),
        )
        .await
    }
    /// The host-configured base prompt used when preparing future requests.
    /// Extension context hooks can change the actual prompt for each request;
    /// this accessor does not execute hooks or report their effective output.
    /// Forks copy the configured value and can subsequently change it independently.
    pub fn configured_system_prompt(&self) -> &str {
        &self.system_prompt
    }

    pub fn set_system_prompt(&mut self, prompt: impl Into<String>) -> Result<()> {
        self.ensure_open()?;
        self.system_prompt = prompt.into();
        self.refresh_run_config();
        Ok(())
    }

    /// Ask the active extensions for resource paths after session startup or reload.
    /// Call [`Self::start`] to finish any pending startup before discovery.
    /// Discovery requires an idle, settled session and can be aborted with
    /// [`SessionControl::abort`]. Handler failures emit lifecycle errors while
    /// later handlers may still contribute resources.
    ///
    /// The event and returned paths are metadata. The host decides which paths
    /// may be read and how to resolve them. Callback journal writes are retained,
    /// and any requested model turn is left queued for an explicit run.
    pub async fn discover_extension_resources(
        &mut self,
        event: &crate::ResourceDiscoveryEvent,
    ) -> Result<Vec<crate::ExtensionResources>> {
        self.ensure_open()?;
        let _order = self.control.input_order.try_acquire()?;
        let _callbacks = self
            .control
            .reload_callbacks
            .clone()
            .try_write_owned()
            .map_err(|_| Error::Session("session extension callback is in use".into()))?;
        let mut journal = self
            .session
            .clone()
            .try_lock_owned()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        self.finish_reload_shutdown().await?;
        if self.control.shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }
        journal.ensure_idle_extension_work(
            "resume pending session work before discovering resources",
        )?;
        if self
            .control
            .owner
            .pending_start
            .lock()
            .expect("session startup")
            .is_some()
        {
            return Err(Error::Session(
                "finish session startup before discovering resources".into(),
            ));
        }
        let active = self.begin_run();
        let events = self.events.as_ref().expect("open session");
        self.registry
            .discover_resources_in_session_scoped(
                event,
                &mut journal,
                self.control.tool_timeout,
                &mut |notification| {
                    self.control.observe(&notification);
                    emit(events, &notification);
                },
                |extension, message| {
                    emit(
                        events,
                        &Notification::ExtensionLifecycleError {
                            extension,
                            event: "resources_discover",
                            message,
                        },
                    );
                },
                Some((&self.control, &active.token)),
            )
            .await
    }

    /// Install a fully prepared extension registry and optional base prompt.
    ///
    /// This operation accepts an idle, settled session with no live forks sharing
    /// its extension connections. The caller retains the candidate on rejection.
    /// Acceptance gives this session's fork family exclusive lifecycle ownership
    /// of its current and replacement instances. Instances that have been
    /// installed in another SDK session cannot participate in an owned reload.
    /// Preparation and permission decisions belong to the host. An absent prompt
    /// keeps the current prompt and its section boundaries. An absent candidate
    /// tool selection keeps the current explicit selection for tools still registered.
    ///
    /// Started sessions finish notifying the old registry of shutdown before
    /// starting the replacement. Once accepted, old shutdown runs to completion
    /// within its hook timeout even if the caller aborts or drops this future.
    /// The replacement remains installed. The next startup attempt resumes at
    /// the first unfinished hook.
    pub async fn reload(&mut self, update: &crate::RegistryUpdate) -> Result<()> {
        self.reload_at_acceptance(update, || {}).await
    }

    /// Reload a prepared registry and optional base prompt with host-owned state.
    ///
    /// Prepare `replacement` before calling this method. It uses the same
    /// admission and lifecycle rules as [`Self::reload`]. At acceptance, the
    /// registry and prompt are installed and the two host values are swapped
    /// while admission is still held. The old value is left in `replacement`
    /// for the host to dispose of. The swap never calls host code or drops
    /// either value.
    ///
    /// An error or a dropped future before acceptance leaves both values
    /// untouched. After acceptance, both the update and the swap remain in
    /// effect even if lifecycle work fails, the reload is cancelled, or the
    /// future is dropped.
    pub async fn reload_with_host_state<T>(
        &mut self,
        update: &crate::RegistryUpdate,
        current: &mut T,
        replacement: &mut T,
    ) -> Result<()> {
        self.reload_at_acceptance(update, || std::mem::swap(current, replacement))
            .await
    }

    async fn reload_at_acceptance(
        &mut self,
        update: &crate::RegistryUpdate,
        accept: impl FnOnce(),
    ) -> Result<()> {
        self.ensure_open()?;
        if Arc::strong_count(&self.extension_registration_scope) != 1 {
            return Err(Error::Config(
                "close sessions sharing these extension connections before reloading".into(),
            ));
        }
        let order = self.control.input_order.try_acquire()?;
        let callbacks = self
            .control
            .reload_callbacks
            .clone()
            .try_write_owned()
            .map_err(|_| Error::Session("session extension callback is in use".into()))?;
        let mut journal = self
            .session
            .clone()
            .try_lock_owned()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        self.finish_reload_shutdown().await?;
        if self.control.shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }
        journal.ensure_idle_extension_work(
            "resume pending session work before reloading extensions",
        )?;
        let started = {
            let startup = self
                .control
                .owner
                .pending_start
                .lock()
                .expect("session startup");
            if startup.as_ref().is_some_and(|startup| {
                startup.begun || matches!(startup.reason, crate::SessionStartReason::Reload)
            }) {
                return Err(Error::Session(
                    "finish the pending session start before reloading again".into(),
                ));
            }
            startup.is_none()
        };

        let mut registry = update.registry.clone();
        registry.prepare_session_reload(&self.registry);
        if update.system_prompt.is_none() {
            registry.host_system_prompt = self.registry.host_system_prompt.clone();
        }
        claim_exclusive_extensions(
            &self.registry.extensions,
            &registry.extensions,
            &self.extension_registration_scope,
        )?;
        self.exclusive_extensions = true;
        let reload = ActiveRun::register(
            &self.control.reload_active,
            self.control.shutdown.child_token(),
        );
        let mut retired = std::mem::take(&mut self.retired_extensions);
        let first_removed = retired.len();
        retired.extend(
            self.registry
                .extensions
                .iter()
                .filter(|extension| !registry.contains_extension_instance(extension))
                .cloned(),
        );
        retire_extension_claims(&retired[first_removed..]);
        let registry = Arc::new(registry);
        let old_registry = std::mem::replace(&mut self.registry, registry.clone());
        if let Some(prompt) = &update.system_prompt {
            self.system_prompt = prompt.clone();
        }
        self.refresh_run_config();
        if started {
            *self
                .control
                .owner
                .pending_start
                .lock()
                .expect("session startup") = Some(PendingStart::new(
                crate::SessionStartReason::Reload,
                self.session_file.clone(),
            ));
        }

        accept();

        // Once accepted, finish old shutdown even if the caller stops waiting.
        // Keep admission and the journal until old hooks and resource cleanup
        // finish. Scoped child controls continue to use the old input hooks.
        let (send, receive) = tokio::sync::oneshot::channel();
        self.reload_shutdown = Some(receive);
        let control = self.control.clone();
        let events = self.events.as_ref().expect("open session").clone();
        let target_session_file = self.session_file.clone();
        let shutdown = async move {
            let result = if started {
                control
                    .notify_scoped_lifecycle(
                        &old_registry,
                        &mut journal,
                        crate::LifecycleEvent::SessionShutdown {
                            reason: crate::SessionShutdownReason::Reload,
                            target_session_file,
                        },
                        ScopedLifecycle::ReloadShutdown,
                        &mut |event| {
                            control.observe(&event);
                            emit(&events, &event);
                        },
                    )
                    .await
            } else {
                Ok(())
            };
            {
                let mut hooks = control.input_hooks.lock().expect("SDK input hooks");
                if !control.owner.closed.is_cancelled() {
                    *hooks = InputHooks::new(&registry, &journal);
                }
            }
            drop(old_registry);
            drop(registry);
            Self::dispose_retired_extensions(&mut retired, control.tool_timeout, Some(&events))
                .await;
            drop(journal);
            drop(callbacks);
            drop(order);
            let _ = send.send(ReloadShutdown { result, retired });
        };
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        tokio::spawn(inherit_activity(shutdown));
        #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
        wasm_bindgen_futures::spawn_local(inherit_activity(shutdown));

        self.finish_reload_shutdown().await?;
        if reload.token.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if started {
            // A cloned control may deliver the same pending startup first.
            let (order, mut journal) = tokio::select! {
                biased;
                _ = reload.token.cancelled() => return Err(Error::Cancelled),
                result = async {
                    let order = self.control.input_order.acquire().await?;
                    Ok::<_, Error>((order, self.session.lock().await))
                } => result?,
            };
            self.control
                .start_pending(&mut journal, &reload.token, &mut |event| {
                    self.control.observe(&event);
                    emit(self.events.as_ref().expect("open session"), &event);
                })
                .await?;
            drop(journal);
            drop(order);
            self.drain_idle_triggers().await?;
        }
        if reload.token.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    async fn finish_reload_shutdown(&mut self) -> Result<()> {
        let Some(shutdown) = &mut self.reload_shutdown else {
            return Ok(());
        };
        let result = shutdown.await;
        self.reload_shutdown = None;
        let shutdown =
            result.map_err(|_| Error::Session("extension reload shutdown task failed".into()))?;
        self.retired_extensions = shutdown.retired;
        shutdown.result
    }

    // Shut down eligible connections in reverse registration order. A host
    // snapshot can keep one connection alive while others are ready to close.
    async fn dispose_retired_extensions(
        retired: &mut Vec<Arc<dyn Extension>>,
        timeout: std::time::Duration,
        events: Option<&SessionEvents>,
    ) {
        for index in (0..retired.len()).rev() {
            let extension = &retired[index];
            if Arc::strong_count(extension) != 1 {
                continue;
            }
            let failure =
                Self::shutdown_extension(extension, timeout, &ExtensionShutdown::Exclusive)
                    .await
                    .err();
            if let Some(message) = failure
                && let Some(events) = events
            {
                emit(
                    events,
                    &Notification::ExtensionLifecycleError {
                        extension: extension.id(),
                        event: "shutdown",
                        message: &message,
                    },
                );
            }
            retired.remove(index);
        }
    }

    async fn shutdown_extension(
        extension: &Arc<dyn Extension>,
        timeout: std::time::Duration,
        ownership: &ExtensionShutdown,
    ) -> crate::ExtensionResult<()> {
        let mut waiting_for_legacy = match ownership {
            ExtensionShutdown::Exclusive => None,
            ExtensionShutdown::Legacy(owner) => Some(owner),
        };
        let shutdown = async {
            let _reservation = if let Some(owner) = waiting_for_legacy {
                let reservation = LegacyShutdownReservation::acquire(extension, owner, false).await;
                waiting_for_legacy = None;
                let Some(reservation) = reservation else {
                    return Ok(());
                };
                Some(reservation)
            } else {
                None
            };
            extension.shutdown().await
        };
        match platform_time::timeout(timeout, shutdown).await {
            Ok(result) => result,
            Err(_) => {
                if let Some(owner) = waiting_for_legacy
                    && let Some(cleanup) = defer_legacy_shutdown(extension, owner, timeout)
                {
                    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
                    tokio::spawn(inherit_activity(cleanup));
                    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
                    wasm_bindgen_futures::spawn_local(inherit_activity(cleanup));
                }
                Err("extension shutdown timed out".into())
            }
        }
    }

    /// Register before forking. Forks share the existing registry and its connections.
    pub fn register_extension(&mut self, extension: Arc<dyn Extension>) -> Result<()> {
        self.ensure_open()?;
        if Arc::strong_count(&self.registry) != 1
            || Arc::strong_count(&self.extension_registration_scope) != 1
        {
            return Err(Error::Config(
                "register extensions before sharing this session with a fork".into(),
            ));
        }
        let journal = self
            .session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        let mut registry = self.registry.as_ref().clone();
        registry.register_session_extension(extension.clone())?;
        let instances = std::slice::from_ref(&extension);
        if self.exclusive_extensions {
            claim_exclusive_extensions(&[], instances, &self.extension_registration_scope)?;
        } else {
            LegacyExtensionReservation::reserve(instances, &self.extension_registration_scope)?
                .commit();
        }
        self.registry = Arc::new(registry);
        self.refresh_run_config();
        *self.control.input_hooks.lock().expect("SDK input hooks") =
            InputHooks::new(&self.registry, &journal);
        Ok(())
    }
    /// Check the current registry for declared handlers by exact Pi event name.
    /// See [`Registry::has_extension_handlers`] for legacy hook limitations.
    pub fn has_extension_handlers(&self, event_type: &str) -> bool {
        self.registry.has_extension_handlers(event_type)
    }

    /// Server declarations owned by the loaded extensions.
    pub fn registered_mcp_servers(&self) -> Vec<crate::RegisteredMcpServer> {
        self.registry.registered_mcp_servers()
    }

    /// Register or update an MCP declaration for a loaded extension and notify subscribers.
    pub async fn register_mcp_server(
        &mut self,
        extension_id: &str,
        server: crate::McpServerDeclaration,
    ) -> Result<()> {
        self.ensure_open()?;
        let mut journal = self
            .session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        self.registry
            .register_live_mcp_server(extension_id, server)?;
        self.notify_mcp_servers_changed(&mut journal, extension_id)
            .await;
        drop(journal);
        if let Err(error) = self.drain_idle_triggers().await {
            self.report_mcp_change_error(extension_id, &error);
        }
        Ok(())
    }

    /// Remove a declaration owned by the given extension and notify subscribers if it existed.
    pub async fn unregister_mcp_server(&mut self, extension_id: &str, name: &str) -> Result<bool> {
        self.ensure_open()?;
        let mut journal = self
            .session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?;
        if !self
            .registry
            .unregister_live_mcp_server(extension_id, name)?
        {
            return Ok(false);
        }
        self.notify_mcp_servers_changed(&mut journal, extension_id)
            .await;
        drop(journal);
        if let Err(error) = self.drain_idle_triggers().await {
            self.report_mcp_change_error(extension_id, &error);
        }
        Ok(true)
    }

    async fn notify_mcp_servers_changed(&self, session: &mut Session, extension_id: &str) {
        let events = self.events.as_ref().expect("open session");
        if let Err(error) = crate::lifecycle::notify_mcp_registrations_in_session(
            &self.registry,
            session,
            self.limits.tool_timeout,
            &mut |notification| emit(events, &notification),
        )
        .await
        {
            self.report_mcp_change_error(extension_id, &error);
        }
    }

    fn report_mcp_change_error(&self, extension_id: &str, error: &Error) {
        let events = self.events.as_ref().expect("open session");
        emit(
            events,
            &Notification::ExtensionLifecycleError {
                extension: extension_id,
                event: "mcp_servers_change",
                message: &error.to_string(),
            },
        );
    }

    /// Check out a branch after validating that its selected model is registered.
    pub fn checkout(&mut self, record: u64) -> Result<()> {
        self.ensure_open()?;
        let resolution = {
            let journal = self.journal()?;
            journal.validate_checkout(record)?;
            self.resolve_branch_model(&journal, record)?
        };
        let (revoked, selection, record, hooks) = {
            let mut journal = self
                .session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?;
            let revoked = match &resolution {
                BranchResolution::Cycled {
                    selection,
                    client,
                    require_existing,
                    inherited,
                } => {
                    self.registry
                        .commit_cycled_model(
                            self.session_id,
                            selection,
                            client.clone(),
                            *require_existing,
                            || {
                                if *inherited {
                                    journal
                                        .append_cycled_model_transition(
                                            crate::Event::BranchModelSelected {
                                                target: record,
                                                provider: selection.provider.clone(),
                                                model: selection.model.clone(),
                                            },
                                            selection,
                                        )
                                        .map(|_| ())
                                } else {
                                    journal.checkout(record)
                                }
                            },
                        )?
                        .1
                }
                BranchResolution::Legacy { model, client, .. } => {
                    self.registry
                        .commit_existing_legacy_model(
                            self.session_id,
                            model,
                            client.clone(),
                            || journal.checkout(record),
                        )?
                        .1
                }
                BranchResolution::Existing {
                    provider,
                    model,
                    client,
                } => {
                    self.registry
                        .commit_existing_session_model(
                            self.session_id,
                            provider,
                            model,
                            client.clone(),
                            || journal.checkout(record),
                        )?
                        .1
                }
                BranchResolution::Inherited {
                    provider,
                    model,
                    client,
                } => {
                    self.registry
                        .commit_existing_session_model(
                            self.session_id,
                            provider,
                            model,
                            client.clone(),
                            || journal.checkout_provider_model_atomic(record, provider, model),
                        )?
                        .1
                }
                BranchResolution::Fallback {
                    provider,
                    model,
                    client,
                    ..
                } => {
                    self.registry
                        .commit_resolved_session_model(
                            self.session_id,
                            provider,
                            model,
                            client.clone(),
                            || journal.checkout_provider_model_atomic(record, provider, model),
                        )?
                        .1
                }
                BranchResolution::Historical {
                    provider,
                    model,
                    client,
                } => {
                    self.registry
                        .commit_resolved_session_model(
                            self.session_id,
                            provider,
                            model,
                            client.clone(),
                            || journal.checkout(record),
                        )?
                        .1
                }
                BranchResolution::Registered => {
                    journal.checkout(record)?;
                    false
                }
            };
            (
                revoked,
                journal
                    .model_identity_at(journal.head())
                    .map(|(provider, model, _)| {
                        let client = selected_branch_client(
                            &self.registry,
                            &journal,
                            journal.head(),
                            provider.as_deref(),
                            &model,
                        )?;
                        Ok::<_, Error>(client.map(|client| (provider, model, client)))
                    })
                    .transpose()?
                    .flatten(),
                journal.records().last().cloned().expect("checkout record"),
                InputHooks::new(&self.registry, &journal),
            )
        };
        if !revoked
            && let BranchResolution::Legacy {
                model,
                client,
                inherited: true,
            } = &resolution
        {
            self.model = client.clone();
            self.model_name = model.clone();
            self.model_provider = None;
            self.model_identity_resolved = true;
            self.refresh_run_config();
        }
        match resolution {
            BranchResolution::Cycled { .. }
            | BranchResolution::Legacy { .. }
            | BranchResolution::Historical { .. }
            | BranchResolution::Inherited { .. }
            | BranchResolution::Existing { .. } => {
                self.model_fallback = None;
            }
            BranchResolution::Fallback {
                requested_provider,
                requested_model,
                provider,
                model,
                client: _,
            } => {
                self.model_fallback = Some(HistoricalModelFallback {
                    requested_provider,
                    requested_model,
                    provider,
                    model,
                });
            }
            BranchResolution::Registered => self.model_fallback = None,
        }
        *self.control.input_hooks.lock().expect("SDK input hooks") = hooks;
        if !revoked && let Some((provider, model, client)) = selection {
            self.model = client;
            self.model_name = model;
            self.model_provider = provider;
            self.model_identity_resolved = true;
            self.refresh_run_config();
        }
        emit(
            self.events.as_ref().expect("open session"),
            &Notification::Committed(&record),
        );
        Ok(())
    }

    /// Navigate like the terminal tree, retaining a selected user message as editor text.
    /// Controls can abort a pending extension hook or summary request.
    pub async fn navigate_tree(
        &mut self,
        selected: u64,
        options: crate::TreeNavigationOptions<'_>,
    ) -> Result<TreeNavigationResult> {
        self.ensure_open()?;
        let (initial_target, initial_resolution) = {
            let journal = self.session.lock().await;
            let target = journal.tree_navigation_target(selected)?;
            let resolution = match target {
                Some(target) if journal.model_identity_at(target).is_some() => {
                    Some(self.resolve_branch_model(&journal, target)?)
                }
                _ => None,
            };
            (target, resolution)
        };
        self.start().await?;
        let session = self.session.clone();
        let mut journal = session.lock().await;
        let target = journal.tree_navigation_target(selected)?;
        let resolution = match (target == initial_target, initial_resolution) {
            (true, Some(resolution)) => resolution,
            _ => match target {
                Some(target) => self.resolve_branch_model(&journal, target)?,
                None => BranchResolution::Registered,
            },
        };
        let first_record = journal.records().len();
        let editor_text = {
            journal
                .records()
                .iter()
                .find(|record| record.id == selected && selected != journal.head())
                .and_then(|record| match &record.event {
                    crate::Event::User { content, .. }
                    | crate::Event::UserWithImages { content, .. } => Some(content.clone()),
                    _ => None,
                })
        };
        let input = self.input.clone();
        let mut input_queue = input.lock().await;
        let active = self.begin_run();
        let activity = self.control.register_activity(&journal);
        let events = self.events.as_ref().expect("open session").clone();
        let agent = Agent {
            model: self.model.as_ref(),
            model_name: &self.model_name,
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: self.limits.clone(),
        };
        let control = self.control.clone();
        let mut observer = |event: Notification<'_>| {
            control.observe(&event);
            emit(&events, &event);
        };
        let revoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tree_resolution = match &resolution {
            BranchResolution::Registered => None,
            BranchResolution::Cycled {
                selection,
                client,
                require_existing,
                inherited,
            } => Some(crate::agent::TreeModelResolution {
                provider: selection.provider.clone(),
                model: selection.model.clone(),
                client: client.clone(),
                fallback: *inherited,
                require_existing: *require_existing,
                legacy: false,
                cycle: Some(selection.clone()),
                revoked: revoked.clone(),
            }),
            BranchResolution::Legacy { model, client, .. } => {
                Some(crate::agent::TreeModelResolution {
                    provider: String::new(),
                    model: model.clone(),
                    client: client.clone(),
                    fallback: false,
                    require_existing: true,
                    legacy: true,
                    cycle: None,
                    revoked: revoked.clone(),
                })
            }
            BranchResolution::Existing {
                provider,
                model,
                client,
            } => Some(crate::agent::TreeModelResolution {
                provider: provider.clone(),
                model: model.clone(),
                client: client.clone(),
                fallback: false,
                require_existing: true,
                legacy: false,
                cycle: None,
                revoked: revoked.clone(),
            }),
            BranchResolution::Inherited {
                provider,
                model,
                client,
            } => Some(crate::agent::TreeModelResolution {
                provider: provider.clone(),
                model: model.clone(),
                client: client.clone(),
                fallback: true,
                require_existing: true,
                legacy: false,
                cycle: None,
                revoked: revoked.clone(),
            }),
            BranchResolution::Historical {
                provider,
                model,
                client,
            } => Some(crate::agent::TreeModelResolution {
                provider: provider.clone(),
                model: model.clone(),
                client: client.clone(),
                fallback: false,
                require_existing: false,
                legacy: false,
                cycle: None,
                revoked: revoked.clone(),
            }),
            BranchResolution::Fallback {
                provider,
                model,
                client,
                ..
            } => Some(crate::agent::TreeModelResolution {
                provider: provider.clone(),
                model: model.clone(),
                client: client.clone(),
                fallback: true,
                require_existing: false,
                legacy: false,
                cycle: None,
                revoked: revoked.clone(),
            }),
        };
        let cancellation = crate::agent::TreeNavigationCancellation {
            run: &active.token,
            branch_summary: target.map(|_| {
                BranchSummaryAbort::register(&self.control.branch_summary_active, &active.token)
            }),
        };
        let retry_sink = BranchSummaryRetrySink {
            status: journal.compaction_status.clone(),
            sender: self
                .branch_summary_retry
                .as_ref()
                .expect("open session")
                .downgrade(),
        };
        let mut result = activity
            .scope(BRANCH_SUMMARY_RETRY_EVENTS.scope(
                retry_sink,
                agent.navigate_tree_with_resolution(
                    &mut journal,
                    selected,
                    options,
                    cancellation,
                    &mut observer,
                    tree_resolution,
                ),
            ))
            .await;
        let transition_committed = journal.records()[first_record..].iter().any(|record| {
            matches!(
                &record.event,
                crate::Event::BranchModelSelected { .. }
                    | crate::Event::BranchSummary {
                        target: Some(_),
                        ..
                    }
                    | crate::Event::Checkout { .. }
            )
        });
        // The agent has released the branch cancellation slot. Prefer a
        // cancellation accepted during preparation over a simultaneous error.
        if result.is_err() && !transition_committed && active.token.is_cancelled() {
            result = Err(Error::Cancelled);
        }
        if result.is_ok() || transition_committed {
            *self.control.input_hooks.lock().expect("SDK input hooks") =
                InputHooks::new(&self.registry, &journal);
            if !revoked.load(std::sync::atomic::Ordering::SeqCst)
                && let Some((provider, model, _)) = journal.model_identity_at(journal.head())
            {
                let restored = self.restore_branch_model(&journal, provider.as_deref(), model);
                if result.is_ok() && restored.is_ok() {
                    result = restored;
                } else if restored.is_err() {
                    revoked.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            if !revoked.load(std::sync::atomic::Ordering::SeqCst)
                && journal.model_identity_at(journal.head()).is_none()
                && let BranchResolution::Legacy {
                    model,
                    client,
                    inherited: true,
                } = &resolution
            {
                self.model = client.clone();
                self.model_name = model.clone();
                self.model_provider = None;
                self.model_identity_resolved = true;
                self.refresh_run_config();
            }
            self.model_fallback = match resolution {
                BranchResolution::Fallback {
                    requested_provider,
                    requested_model,
                    provider,
                    model,
                    ..
                } => Some(HistoricalModelFallback {
                    requested_provider,
                    requested_model,
                    provider,
                    model,
                }),
                _ => None,
            };
        }
        let final_inputs = active.finish_inputs(&mut journal, &mut input_queue, &mut observer);
        let result = result.and(final_inputs);
        // Let a hook-triggered turn install its own input and cancellation handles.
        // Existing navigation waiters still need the original settlement signal.
        drop(active);
        if let Err(error) = result {
            drop(input_queue);
            drop(journal);
            let _ = self.drain_idle_triggers().await;
            return Err(error);
        }
        let summary_entry = journal.records()[first_record..]
            .iter()
            .find(|record| matches!(record.event, crate::Event::BranchSummary { .. }))
            .cloned()
            .map(Box::new);
        drop(input_queue);
        drop(journal);
        if !revoked.load(std::sync::atomic::Ordering::SeqCst) {
            let _ = self.drain_idle_triggers().await?;
        }
        drop(activity);
        Ok(TreeNavigationResult {
            editor_text,
            summary_entry,
        })
    }
    pub fn set_name(&mut self, name: &str) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .set_name(name)?;
        self.emit_last()?;
        Ok(())
    }

    /// Save the name and deliver the resulting metadata to session lifecycle extensions.
    pub async fn set_name_with_hooks(&mut self, name: &str) -> Result<()> {
        self.start().await?;
        self.set_name(name)?;
        let name = self.session_name()?;
        self.notify_session_event(crate::LifecycleEvent::SessionInfoChanged { name })
            .await?;
        let _ = self.drain_idle_triggers().await?;
        Ok(())
    }

    /// Deliver the session start hook once. Model, tree, and hook-aware rename operations also start it.
    pub async fn start(&mut self) -> Result<()> {
        let (_, error, _) = self.start_with_fallback(None, true, false, None).await?;
        error.map_or(Ok(()), Err)
    }

    // Explicit model replacement is available during startup only when the
    // recovered branch's client is missing. Install it before startup hooks
    // can trigger work, while retaining the old selection for notifications.
    async fn start_with_fallback(
        &mut self,
        fallback: Option<&ModelSelection>,
        drain_triggers: bool,
        defer_startup: bool,
        correlated_preflight: Option<Uuid>,
    ) -> Result<(
        Option<(Option<String>, String, String)>,
        Option<Error>,
        bool,
    )> {
        self.ensure_open()?;
        self.finish_reload_shutdown().await?;
        let order = self.control.input_order.acquire().await?;
        let session = self.session.clone();
        let mut journal = session.lock().await;
        if !defer_startup && journal.pending_extension_boundary_run().is_some() {
            return Err(Error::Session(
                "pending extension boundary recovery must be resumed before startup".into(),
            ));
        }
        if !defer_startup && crate::agent::resumable_compaction_run(&journal).is_some() {
            return Err(Error::Session(
                "pending compaction recovery must be resumed before startup".into(),
            ));
        }
        let pending_preflight = journal.pending_before_agent_start_run();
        let resume_preflight =
            pending_preflight.is_some() && pending_preflight == correlated_preflight;
        if !defer_startup && !resume_preflight && pending_preflight.is_some() {
            return Err(Error::Session(
                "pending run preflight must be resumed before startup".into(),
            ));
        }
        if let Some((_, return_to)) = journal.pending_tree_trigger_handoff() {
            let mut inputs = self.input.lock().await;
            let events = self.events.as_ref().expect("open session");
            crate::agent::finish_tree_handoff(
                &mut journal,
                &mut inputs,
                return_to,
                &mut |event| {
                    self.control.observe(&event);
                    emit(events, &event);
                },
                Some(&events.runs),
            )?;
        }
        let mut replaced = None;
        let selected = journal.model_identity_at(journal.head());
        let missing_legacy = selected.is_none()
            && self.model_provider.is_none()
            && !branch_client(&self.registry, self.session_id, None, &self.model_name)
                .is_some_and(|client| Arc::ptr_eq(&client, &self.model));
        let current =
            selected.or_else(|| missing_legacy.then(|| (None, self.model_name.clone(), None)));
        if let Some((provider, name, _)) = current {
            if !missing_legacy
                && selected_branch_client(
                    &self.registry,
                    &journal,
                    journal.head(),
                    provider.as_deref(),
                    &name,
                )?
                .is_some()
            {
                self.restore_branch_model(&journal, provider.as_deref(), name)?;
            } else if let Some(selection) = fallback {
                let previous_level = self.commit_model_selection(&mut journal, selection, false)?;
                replaced = Some((provider, name, previous_level));
            } else if !missing_legacy {
                self.restore_branch_model(&journal, provider.as_deref(), name)?;
            } else {
                return Err(Error::Config(format!(
                    "session branch requires registered model {name}"
                )));
            }
        }
        let startup_result = if defer_startup || resume_preflight {
            Ok(())
        } else {
            let active = self.begin_run();
            let events = self.events.as_ref().expect("open session").clone();
            let mut observe = |event: Notification<'_>| {
                self.control.observe(&event);
                emit(&events, &event);
            };
            self.control
                .start_pending(&mut journal, &active.token, &mut observe)
                .await
        };
        drop(journal);
        drop(order);
        let startup_result = match startup_result {
            Ok(()) if drain_triggers && !resume_preflight => {
                self.drain_idle_triggers().await.map(|_| ())
            }
            Ok(()) => Ok(()),
            Err(error) => Err(error),
        };
        match startup_result {
            Ok(()) => Ok((replaced, None, resume_preflight)),
            Err(error) if replaced.is_some() => Ok((replaced, Some(error), resume_preflight)),
            Err(error) => Err(error),
        }
    }

    async fn drain_idle_triggers(&mut self) -> Result<Option<String>> {
        let mut journal = self.session.lock().await;
        let Some(trigger_id) = journal.pending_custom_trigger() else {
            return Ok(None);
        };
        let mut input_queue = self.input.lock().await;
        let active = self.begin_run();
        let events = self.events.as_ref().expect("open session").clone();
        let mut observe = |event: Notification<'_>| {
            self.control.observe(&event);
            emit(&events, &event);
        };
        let cycled = journal.cycled_model_at(journal.head())?;
        let model = match &cycled {
            Some(selection) => self
                .registry
                .cycled_model(self.session_id, selection)
                .ok_or_else(|| {
                    Error::Config("session branch requires its cycled model client".into())
                })?,
            None => self.model.clone(),
        };
        let agent = Agent {
            model: model.as_ref(),
            model_name: cycled
                .as_ref()
                .map_or(&self.model_name, |selection| &selection.model),
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: self.limits.clone(),
        };
        let activity = self.control.register_activity(&journal);
        let result = events
            .with_run_events(
                &activity,
                agent.run_correlated_for_sdk(
                    &mut journal,
                    trigger_id,
                    None,
                    &mut input_queue,
                    &active.token,
                    &mut |event| emit_run_event(&events, &self.control, &event),
                    &events.runs,
                ),
            )
            .await;
        let final_inputs = active.finish_inputs(&mut journal, &mut input_queue, &mut observe);
        let answer = result?;
        final_inputs?;
        Ok(Some(answer))
    }

    async fn notify_session_event(&mut self, event: crate::LifecycleEvent) -> Result<()> {
        if self.registry.has_session_lifecycle_hooks() {
            let events = self.events.as_ref().expect("open session");
            crate::lifecycle::notify_idle_with_host(
                &self.registry,
                &mut *self
                    .session
                    .try_lock()
                    .map_err(|_| Error::Session("session journal is in use".into()))?,
                event,
                self.limits.tool_timeout,
                &mut |notification| emit(events, &notification),
            )
            .await?;
        }
        Ok(())
    }
    /// Changes future model context while retaining the original transcript and effects.
    pub fn edit_context(
        &mut self,
        target: u64,
        replacement: Option<crate::ContextContent>,
    ) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .edit_context(target, replacement)?;
        self.emit_last()?;
        Ok(())
    }
    /// Commit an authoritative tool outcome and notify subscribers.
    pub fn reconcile_tool(&mut self, operation_id: Uuid, outcome: crate::Outcome) -> Result<()> {
        self.ensure_open()?;
        let mut journal = self.journal()?;
        journal.reconcile(operation_id, outcome)?;
        self.emit_last_record(&journal);
        Ok(())
    }

    /// Record a user shell result and notify subscribers without requesting a model turn.
    pub fn append_bash_execution(&mut self, execution: crate::BashExecution) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .append_bash_execution(execution)?;
        self.emit_last()?;
        Ok(())
    }

    /// Persist extension data on the active branch without changing model context.
    pub fn append_custom_entry(&mut self, entry: crate::CustomEntry) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .append_custom_entry(entry)?;
        self.emit_last()?;
        Ok(())
    }

    /// Persist an extension message in model context without starting a turn.
    pub fn append_custom_message(&mut self, message: crate::CustomMessage) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .append_custom_message(message)?;
        self.emit_last()?;
        Ok(())
    }

    /// Send a custom message from an idle host, optionally starting a model turn.
    ///
    /// When `trigger_turn` is false, the message is saved for the next turn and
    /// the model is not called. The returned answer is present only when a turn
    /// was requested and completed successfully.
    pub async fn send_custom_message(
        &mut self,
        message: crate::CustomMessage,
        trigger_turn: bool,
    ) -> Result<Option<String>> {
        self.start().await?;
        if trigger_turn {
            let events = self.events.as_ref().expect("open session").clone();
            crate::agent::queue_custom_message(
                &mut *self
                    .session
                    .try_lock()
                    .map_err(|_| Error::Session("session journal is in use".into()))?,
                crate::QueuedCustomMessage {
                    id: Uuid::new_v4(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                    message,
                },
                &mut |event| emit(&events, &event),
            )?;
            self.drain_idle_triggers().await
        } else {
            self.append_custom_message(message)?;
            Ok(None)
        }
    }
    /// Queue custom context for the next run without starting it.
    pub fn queue_custom_message_next_turn(&mut self, message: crate::CustomMessage) -> Result<()> {
        self.ensure_open()?;
        let events = self.events.as_ref().expect("open session").clone();
        crate::agent::queue_custom_message(
            &mut *self
                .session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?,
            crate::QueuedCustomMessage {
                id: Uuid::new_v4(),
                delivery: crate::CustomMessageDelivery::NextTurn,
                message,
            },
            &mut |event| emit(&events, &event),
        )
    }
    pub fn set_label(&mut self, target: u64, label: Option<String>) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .set_label(target, label)?;
        self.emit_last()?;
        Ok(())
    }
    pub fn fork_at(&self, record: u64) -> Result<Self> {
        self.ensure_open()?;
        let session = self.journal()?.fork_session_after_handoff(record)?;
        let resolution = self.resolve_branch_model(&session, session.head())?;
        self.fork_snapshot(session, resolution)
    }

    fn fork_snapshot(&self, mut session: Session, resolution: BranchResolution) -> Result<Self> {
        if let BranchResolution::Cycled {
            selection,
            client,
            require_existing,
            inherited,
        } = &resolution
        {
            if *inherited {
                session.select_cycled_model(selection, false)?;
            }
            let (fork, revoked) = self.registry.commit_cycled_model(
                self.session_id,
                selection,
                client.clone(),
                *require_existing,
                || self.fork_session(session, resolution.clone()),
            )?;
            if revoked {
                return Err(Error::Config(
                    "cycled model client was revoked while preparing fork".into(),
                ));
            }
            return Ok(fork);
        }
        if let BranchResolution::Fallback {
            provider, model, ..
        } = &resolution
        {
            session.select_provider_model_atomic(provider, model)?;
        }
        if let BranchResolution::Legacy { model, client, .. } = &resolution {
            let (fork, revoked) = self.registry.commit_existing_legacy_model(
                self.session_id,
                model,
                client.clone(),
                || self.fork_session(session, resolution.clone()),
            )?;
            if revoked {
                return Err(Error::Config(
                    "model client was revoked while preparing fork".into(),
                ));
            }
            return Ok(fork);
        }
        if let BranchResolution::Inherited {
            provider,
            model,
            client,
        }
        | BranchResolution::Existing {
            provider,
            model,
            client,
        } = &resolution
        {
            let (fork, revoked) = self.registry.commit_existing_session_model(
                self.session_id,
                provider,
                model,
                client.clone(),
                || self.fork_session(session, resolution.clone()),
            )?;
            if revoked {
                return Err(Error::Config(
                    "model client was revoked while preparing fork".into(),
                ));
            }
            return Ok(fork);
        }
        self.fork_session(session, resolution)
    }
    pub fn fork_to(&self, record: u64, destination: impl AsRef<Path>) -> Result<Self> {
        self.ensure_open()?;
        let destination = std::path::absolute(destination)?;
        let journal = self.journal()?;
        let snapshot = journal.fork_session_after_handoff(record)?;
        drop(journal);
        let resolution = self.resolve_branch_model(&snapshot, snapshot.head())?;
        self.fork_snapshot_to(snapshot, resolution, &destination)
    }

    fn fork_snapshot_to(
        &self,
        snapshot: Session,
        resolution: BranchResolution,
        destination: &Path,
    ) -> Result<Self> {
        // Resolve, register and initialize the complete fork before publishing
        // its journal. A failed resolver or client conflict leaves no file.
        let mut fork = self.fork_snapshot(snapshot, resolution)?;
        {
            let mut journal = fork.journal()?;
            journal.publish_and_bind_snapshot(destination)?;
        }
        fork.session_file = Some(destination.to_owned());
        Ok(fork)
    }
    /// Fork before or at an entry after consulting the source session's extensions.
    pub async fn fork_with_hooks(
        &mut self,
        entry_id: u64,
        position: crate::ForkPosition,
        destination: Option<&Path>,
    ) -> Result<Self> {
        self.ensure_open()?;
        let journal = self.journal()?;
        let record = journal
            .records()
            .iter()
            .find(|record| record.id == entry_id)
            .ok_or_else(|| Error::Session("invalid fork entry".into()))?;
        let resolved_entry = journal.fork_target_after_handoff(record.id)?;
        let target = if resolved_entry != record.id {
            resolved_entry
        } else {
            match position {
                crate::ForkPosition::Before => record.parent.unwrap_or(1),
                crate::ForkPosition::At => record.id,
            }
        };
        let target = journal.fork_target_after_handoff(target)?;
        let snapshot = journal.fork_session_after_handoff(target)?;
        drop(journal);
        let initial_resolution = if snapshot.model_identity_at(snapshot.head()).is_some() {
            Some(self.resolve_branch_model(&snapshot, snapshot.head())?)
        } else {
            None
        };
        self.start().await?;
        if self.registry.has_session_transition_hooks() {
            let events = self.events.as_ref().expect("open session");
            let transition = crate::BeforeSessionTransition::Fork { entry_id, position };
            let cancelled = self
                .registry
                .session_transition_cancelled_in_session(
                    &transition,
                    &mut *self
                        .session
                        .try_lock()
                        .map_err(|_| Error::Session("session journal is in use".into()))?,
                    self.limits.tool_timeout,
                    &mut |event| emit(events, &event),
                )
                .await?;
            let _ = self.drain_idle_triggers().await?;
            if cancelled {
                return Err(Error::Cancelled);
            }
        }
        let snapshot = self.journal()?.fork_session_after_handoff(target)?;
        let resolution = match initial_resolution {
            Some(resolution) => resolution,
            None => self.resolve_branch_model(&snapshot, snapshot.head())?,
        };
        match destination {
            Some(path) => self.fork_snapshot_to(snapshot, resolution, &std::path::absolute(path)?),
            None => self.fork_snapshot(snapshot, resolution),
        }
    }
    /// Serialize the committed selected branch in Pi's session JSONL format.
    ///
    /// The caller owns the destination. A busy or closed session returns an
    /// error. Sessions without a recorded working directory use ".".
    pub fn export_branch_jsonl(&self) -> Result<String> {
        self.ensure_open()?;
        let journal = self.journal()?;
        crate::pi_session::export_branch_jsonl(&journal)
    }

    pub fn export_jsonl(&self, destination: impl AsRef<Path>) -> Result<()> {
        self.ensure_open()?;
        self.session
            .try_lock()
            .map_err(|_| Error::Session("session journal is in use".into()))?
            .export_jsonl(destination)
    }
    fn fork_session(&self, session: Session, resolution: BranchResolution) -> Result<Self> {
        session.retry_control().configure(
            self.session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?
                .retry_control()
                .settings(),
        );
        let selection = session.model_identity_at(session.head());
        let (provider, model_name, model) = if let Some((provider, name, _)) = selection {
            let model = match &resolution {
                BranchResolution::Cycled { client, .. }
                | BranchResolution::Legacy { client, .. }
                | BranchResolution::Existing { client, .. }
                | BranchResolution::Inherited { client, .. }
                | BranchResolution::Historical { client, .. }
                | BranchResolution::Fallback { client, .. } => Some(client.clone()),
                BranchResolution::Registered => {
                    branch_client(&self.registry, self.session_id, provider.as_deref(), &name)
                }
            }
            .ok_or_else(|| {
                Error::Config(format!("session branch requires registered model {name}"))
            })?;
            (provider, name, model)
        } else {
            // A fork before the first model selection still uses the source's
            // active client. Preserve its qualified identity when it is known.
            match &resolution {
                BranchResolution::Legacy { model, client, .. } => {
                    (None, model.clone(), client.clone())
                }
                BranchResolution::Inherited {
                    provider,
                    model,
                    client,
                } => (Some(provider.clone()), model.clone(), client.clone()),
                _ => (
                    self.model_provider.clone(),
                    self.model_name.clone(),
                    self.model.clone(),
                ),
            }
        };
        session
            .auto_compaction_control()
            .set_enabled(self.auto_compaction_enabled());
        session.auto_compaction_control().set_token_settings(
            self.session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?
                .auto_compaction_control()
                .token_settings(),
        );
        let mut builder = SessionBuilder::new(model, model_name);
        if let Some(provider) = provider {
            builder = builder.provider(provider)?;
        }
        let mut fork = builder
            .system_prompt(self.system_prompt.clone())
            .limits(self.limits.clone())
            .build(session)?;
        self.registry.copy_session_branch_models(
            self.session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?
                .session_id(),
            fork.session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?
                .session_id(),
        );
        let mut fork_registry = self.registry.as_ref().clone();
        fork_registry.isolate_mcp_runtime();
        fork_registry.clear_dynamic_tools();
        fork.registry = Arc::new(fork_registry);
        fork.extension_registration_scope = self.extension_registration_scope.clone();
        fork.exclusive_extensions = self.exclusive_extensions;
        match resolution {
            BranchResolution::Cycled {
                selection, client, ..
            } => {
                let (_, revoked) = fork.registry.commit_cycled_model(
                    fork.session_id,
                    &selection,
                    client,
                    false,
                    || Ok(()),
                )?;
                if revoked {
                    return Err(Error::Config(
                        "cycled model client was revoked while preparing fork".into(),
                    ));
                }
                fork.model_identity_resolved = true;
            }
            BranchResolution::Existing {
                provider,
                model,
                client,
            }
            | BranchResolution::Inherited {
                provider,
                model,
                client,
            }
            | BranchResolution::Historical {
                provider,
                model,
                client,
            } => {
                let (_, revoked) = fork.registry.commit_resolved_session_model(
                    fork.session_id,
                    &provider,
                    &model,
                    client,
                    || Ok(()),
                )?;
                if revoked {
                    return Err(Error::Config(
                        "model client was revoked while preparing fork".into(),
                    ));
                }
            }
            BranchResolution::Fallback {
                requested_provider,
                requested_model,
                provider,
                model,
                client,
            } => {
                let (_, revoked) = fork.registry.commit_resolved_session_model(
                    fork.session_id,
                    &provider,
                    &model,
                    client,
                    || Ok(()),
                )?;
                if revoked {
                    return Err(Error::Config(
                        "model client was revoked while preparing fork".into(),
                    ));
                }
                fork.model_fallback = Some(HistoricalModelFallback {
                    requested_provider,
                    requested_model,
                    provider,
                    model,
                });
            }
            BranchResolution::Legacy { .. } | BranchResolution::Registered => {}
        }
        fork.historical_model_resolver = self.historical_model_resolver.clone();
        fork.cycled_model_resolver = self.cycled_model_resolver.clone();
        fork.refresh_run_config();
        *fork
            .control
            .owner
            .pending_start
            .lock()
            .expect("session startup") = Some(PendingStart::new(
            crate::SessionStartReason::Fork,
            self.session_file.clone(),
        ));
        fork.refresh_input_hooks()?;
        Ok(fork)
    }

    pub async fn prompt(&mut self, input: impl Into<String>) -> Result<String> {
        self.run_input(
            Some(input.into()),
            None,
            Uuid::new_v4(),
            Some(InputSource::Extension),
            false,
            &mut |_| {},
        )
        .await
    }
    /// Submit text and images as one durable user message.
    pub async fn prompt_with_images(
        &mut self,
        text: impl Into<String>,
        images: Vec<crate::ImageContent>,
    ) -> Result<String> {
        self.run_input(
            Some(text.into()),
            Some(images),
            Uuid::new_v4(),
            Some(InputSource::Extension),
            false,
            &mut |_| {},
        )
        .await
    }
    /// Submit a host prompt with a source for extension input hooks.
    /// Pass an empty image list for a text-only prompt. Source is hook metadata.
    pub async fn prompt_with_source(
        &mut self,
        text: impl Into<String>,
        images: Vec<crate::ImageContent>,
        source: InputSource,
    ) -> Result<String> {
        self.run_input(
            Some(text.into()),
            (!images.is_empty()).then_some(images),
            Uuid::new_v4(),
            Some(source),
            false,
            &mut |_| {},
        )
        .await
    }
    pub async fn prompt_with_observer(
        &mut self,
        input: impl Into<String>,
        observer: &mut Observer<'_>,
    ) -> Result<String> {
        self.run_input(
            Some(input.into()),
            None,
            Uuid::new_v4(),
            Some(InputSource::Extension),
            false,
            observer,
        )
        .await
    }
    pub async fn resume(&mut self) -> Result<String> {
        let (recovery, resumable_run) = {
            let journal = self.journal_async().await;
            (
                crate::agent::resumable_compaction_run(&journal),
                journal
                    .pending_extension_boundary_run()
                    .or_else(|| journal.pending_before_agent_start_run()),
            )
        };
        let (_, startup_error, _) = self
            .start_with_fallback(
                None,
                false,
                recovery.is_some() || resumable_run.is_some(),
                None,
            )
            .await?;
        if let Some(error) = startup_error {
            return Err(error);
        }
        if recovery.as_ref().is_some_and(|(_, model, _)| {
            model
                .as_ref()
                .is_some_and(|model| model != &self.model_name)
        }) {
            return Err(Error::Session(
                "pending compaction recovery requires its original model".into(),
            ));
        }
        if let Some((run_id, _, _)) = recovery.as_ref()
            && !self.registry.extensions.is_empty()
        {
            let journal = self.journal_async().await;
            let activity = self.control.register_activity(&journal);
            let agent = Agent {
                model: self.model.as_ref(),
                model_name: &self.model_name,
                registry: &self.registry,
                system_prompt: &self.system_prompt,
                limits: self.limits.clone(),
            };
            activity
                .scope(agent.settle_recovery_before_hooks(&journal, *run_id))
                .await?;
            return Err(Error::Session(
                "pending compaction recovery requires reconciliation after extensions changed"
                    .into(),
            ));
        }
        let run_id = recovery.map(|(run_id, _, _)| run_id).or(resumable_run);
        if run_id.is_none() {
            self.drain_idle_triggers().await?;
        }
        let result = self
            .run_input(
                None,
                None,
                run_id.unwrap_or_else(Uuid::new_v4),
                None,
                true,
                &mut |_| {},
            )
            .await;
        if result.is_ok() && run_id.is_some() {
            let unresolved = {
                let journal = self.journal_async().await;
                crate::agent::resumable_compaction_run(&journal).is_some()
            };
            if !unresolved {
                self.start().await?;
            }
        }
        result
    }
    /// A duplicate run ID follows the core's durable idempotency rules.
    /// Pass no input and the saved run ID to resume an interrupted preflight.
    pub async fn run(
        &mut self,
        input: Option<String>,
        run_id: Uuid,
        observer: &mut Observer<'_>,
    ) -> Result<String> {
        self.run_input(input, None, run_id, None, false, observer)
            .await
    }
    /// Run with ordered provider text and reasoning item events.
    pub async fn run_with_events(
        &mut self,
        input: Option<String>,
        run_id: Uuid,
        observer: &mut crate::AgentObserver<'_>,
    ) -> Result<String> {
        self.run_input_with_events(input, None, run_id, None, false, observer)
            .await
    }

    async fn run_input(
        &mut self,
        input: Option<String>,
        images: Option<Vec<crate::ImageContent>>,
        run_id: Uuid,
        input_source: Option<InputSource>,
        already_started: bool,
        observer: &mut Observer<'_>,
    ) -> Result<String> {
        let mut adapter = |event: crate::AgentEvent<'_>| match event {
            crate::AgentEvent::Notification(event) => observer(event),
            crate::AgentEvent::TextDelta { delta, .. } => observer(Notification::Text(delta)),
            crate::AgentEvent::ReasoningDelta { delta, .. } => {
                observer(Notification::Reasoning(delta))
            }
            _ => {}
        };
        self.run_input_with_events(
            input,
            images,
            run_id,
            input_source,
            already_started,
            &mut adapter,
        )
        .await
    }
    async fn run_input_with_events(
        &mut self,
        mut input: Option<String>,
        mut images: Option<Vec<crate::ImageContent>>,
        run_id: Uuid,
        input_source: Option<InputSource>,
        already_started: bool,
        observer: &mut crate::AgentObserver<'_>,
    ) -> Result<String> {
        let resume_preflight = if already_started {
            false
        } else {
            let correlated_preflight =
                (input_source.is_none() && input.is_none() && images.is_none()).then_some(run_id);
            let (_, error, resume_preflight) = self
                .start_with_fallback(None, true, false, correlated_preflight)
                .await?;
            if let Some(error) = error {
                return Err(error);
            }
            resume_preflight
        };
        let journal_owner = self
            .control
            .owner
            .journal
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let input_owner = self
            .control
            .owner
            .input
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let mut journal = journal_owner.lock().await;
        let mut input_queue = input_owner.lock().await;
        let active = self.begin_run();
        let events = self.events.as_ref().expect("open session").clone();
        let observe_event = std::sync::Mutex::new(|event: crate::AgentEvent<'_>| {
            emit_run_event(&events, &self.control, &event);
            observer(event);
        });
        let mut observe = |event: Notification<'_>| {
            (observe_event.lock().expect("agent event observer"))(crate::AgentEvent::Notification(
                event,
            ))
        };
        let config = self
            .control
            .owner
            .config
            .lock()
            .expect("run config")
            .clone();
        let registry = config
            .registry
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let model = config
            .model
            .upgrade()
            .ok_or_else(|| Error::Config("session is closed".into()))?;
        let agent = Agent {
            model: model.as_ref(),
            model_name: &config.model_name,
            registry: &registry,
            system_prompt: &config.system_prompt,
            limits: config.limits.clone(),
        };
        let activity = self.control.register_activity(&journal);
        let run = async {
            if let Some(source) = input_source
                && self.registry.has_input_hooks()
            {
                let event = crate::InputEvent {
                    text: input.take().unwrap_or_default(),
                    images: images.take().unwrap_or_default(),
                    source,
                    streaming_behavior: None,
                };
                let prepared = prepare_idle_input_with_host(
                    &self.registry,
                    &mut journal,
                    event,
                    &active.token,
                    &mut observe,
                    Some(&self.control),
                )
                .await?;
                let pending_trigger = journal.pending_custom_trigger();
                if let Some(trigger_id) = pending_trigger {
                    agent
                        .run_correlated_for_sdk(
                            &mut journal,
                            trigger_id,
                            None,
                            &mut input_queue,
                            &active.token,
                            &mut |event: crate::AgentEvent<'_>| {
                                (observe_event.lock().expect("agent event observer"))(event)
                            },
                            &events.runs,
                        )
                        .await?;
                }
                let Some(prepared) = prepared else {
                    return Ok(String::new());
                };
                input = Some(prepared.text);
                images = (!prepared.images.is_empty()).then_some(prepared.images);
            }
            // The image path publishes the initial message before entering
            // the core run. Its async lifecycle hooks are part of that run.
            let _image_activity = images.as_ref().map(|_| journal.run_status.begin());
            if let Some(images) = images {
                agent
                    .resolve_prior_turn_end(&mut journal, run_id, &active.token, &mut observe)
                    .await?;
                agent
                    .append_prompt_with_images(
                        &mut journal,
                        input.take().unwrap_or_default(),
                        images,
                        run_id,
                        &active.token,
                        &mut observe,
                    )
                    .await?;
                observe(Notification::Committed(
                    journal.records().last().expect("appended user message"),
                ));
            }
            agent
                .run_correlated_for_sdk(
                    &mut journal,
                    run_id,
                    input,
                    &mut input_queue,
                    &active.token,
                    &mut |event: crate::AgentEvent<'_>| {
                        (observe_event.lock().expect("agent event observer"))(event)
                    },
                    &events.runs,
                )
                .await
        };
        let mut result = events.with_run_events(&activity, run).await;
        let final_inputs = active.finish_inputs(&mut journal, &mut input_queue, &mut observe);
        drop(activity);
        if result.is_ok()
            && let Err(error) = final_inputs
        {
            result = Err(error);
        }
        if result.is_ok()
            && resume_preflight
            && crate::agent::resumable_compaction_run(&journal).is_none()
        {
            drop(active);
            drop(input_queue);
            drop(journal);
            self.start().await?;
        }
        result
    }
    pub fn extension_command(
        &mut self,
        extension: &str,
        command: &str,
        arguments: &str,
    ) -> Result<()> {
        self.ensure_open()?;
        let events = self.events.as_ref().expect("open session").clone();
        let agent = Agent {
            model: self.model.as_ref(),
            model_name: &self.model_name,
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: self.limits.clone(),
        };
        agent.extension_command(
            &mut *self
                .session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?,
            extension,
            command,
            arguments,
            &mut |event| {
                self.control.observe(&event);
                emit(&events, &event);
            },
        )
    }

    /// Execute an extension command and run the model if its effects request it.
    pub async fn extension_command_and_run(
        &mut self,
        extension: &str,
        command: &str,
        arguments: &str,
    ) -> Result<Option<String>> {
        self.start().await?;
        let events = self.events.as_ref().expect("open session").clone();
        let agent = Agent {
            model: self.model.as_ref(),
            model_name: &self.model_name,
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: self.limits.clone(),
        };
        let submission = agent.extension_command_with_submission(
            &mut *self
                .session
                .try_lock()
                .map_err(|_| Error::Session("session journal is in use".into()))?,
            extension,
            command,
            arguments,
            &mut |event| {
                self.control.observe(&event);
                emit(&events, &event);
            },
        )?;
        match submission {
            crate::ExtensionCommandSubmission::Handled => Ok(None),
            crate::ExtensionCommandSubmission::TriggerCustomMessage => {
                self.resume().await.map(Some)
            }
            crate::ExtensionCommandSubmission::UserMessage(input) => self
                .prompt_with_source(input.text, input.images, input.source)
                .await
                .map(Some),
        }
    }
    pub fn compact(&mut self, compaction: Compaction) -> Result<()> {
        let context = ActivityContext::current();
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|error| {
                            Error::Config(format!("could not start compaction runtime: {error}"))
                        })?;
                    let result = runtime
                        .block_on(SDK_ACTIVITY.scope(context, self.compact_with_hooks(compaction)));
                    // A timed-out extension may have spawned blocking work that
                    // cannot be cancelled. Do not wait forever for it at shutdown.
                    runtime.shutdown_timeout(std::time::Duration::from_millis(100));
                    result
                })
                .join()
                .map_err(|_| Error::Config("compaction worker panicked".into()))?
        })
    }
    /// Compact a supplied summary while servicing asynchronous extension host calls.
    pub async fn compact_with_hooks(&mut self, compaction: Compaction) -> Result<()> {
        self.start().await?;
        let mut journal = self.session.lock().await;
        let mut input_queue = self.input.lock().await;
        let active = self.begin_run();
        let events = self.events.as_ref().expect("open session").clone();
        let agent = Agent {
            model: self.model.as_ref(),
            model_name: &self.model_name,
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: self.limits.clone(),
        };
        let mut observer = |event: Notification<'_>| {
            self.control.observe(&event);
            emit(&events, &event);
        };
        let first_record = journal.records().len();
        let activity = self.control.register_activity(&journal);
        let result = events
            .with_compaction_events(&activity, async {
                let result = agent
                    .compact_with_host_and_inputs(
                        &mut journal,
                        compaction,
                        &active.token,
                        &mut observer,
                        &mut input_queue,
                    )
                    .await;
                let final_inputs =
                    active.finish_inputs(&mut journal, &mut input_queue, &mut observer);
                ManualCompaction::finish(&journal, first_record, &active.token, &result);
                result.and(final_inputs)
            })
            .await;
        drop(activity);
        drop(active);
        drop(input_queue);
        drop(journal);
        let triggered = self.drain_idle_triggers().await.map(|_| ());
        result.and(triggered)
    }
    pub async fn summarize(&mut self, keep_turns: usize) -> Result<()> {
        self.summarize_with_instructions(keep_turns, None).await
    }

    pub async fn summarize_with_instructions(
        &mut self,
        keep_turns: usize,
        instructions: Option<&str>,
    ) -> Result<()> {
        self.summarize_selected(Some(keep_turns), instructions)
            .await
    }

    pub async fn summarize_configured(&mut self, instructions: Option<&str>) -> Result<()> {
        self.summarize_selected(None, instructions).await
    }

    async fn summarize_selected(
        &mut self,
        keep_turns: Option<usize>,
        instructions: Option<&str>,
    ) -> Result<()> {
        self.start().await?;
        let mut journal = self.session.lock().await;
        let mut input_queue = self.input.lock().await;
        let active = self.begin_run();
        let events = self.events.as_ref().expect("open session").clone();
        let agent = Agent {
            model: self.model.as_ref(),
            model_name: &self.model_name,
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: self.limits.clone(),
        };
        let mut observer = |event: Notification<'_>| {
            self.control.observe(&event);
            emit(&events, &event);
        };
        let first_record = journal.records().len();
        let activity = self.control.register_activity(&journal);
        let result = events
            .with_compaction_events(&activity, async {
                let result = match keep_turns {
                    Some(keep_turns) => {
                        agent
                            .summarize_with_instructions(
                                &mut journal,
                                keep_turns,
                                &active.token,
                                &mut observer,
                                Some(&mut input_queue),
                                instructions,
                            )
                            .await
                    }
                    None => {
                        agent
                            .summarize_configured(
                                &mut journal,
                                &active.token,
                                &mut observer,
                                Some(&mut input_queue),
                                instructions,
                            )
                            .await
                    }
                };
                let final_inputs =
                    active.finish_inputs(&mut journal, &mut input_queue, &mut observer);
                if result.is_ok() {
                    ManualCompaction::finish(&journal, first_record, &active.token, &result);
                }
                result.and(final_inputs)
            })
            .await;
        drop(activity);
        drop(active);
        drop(input_queue);
        drop(journal);
        let triggered = self.drain_idle_triggers().await.map(|_| ());
        result.and(triggered)
    }
    /// Wait for accepted reload shutdown and send Quit to this session's
    /// started extensions before releasing SDK-owned connections. Once close
    /// begins teardown, dropping the waiter leaves that work running. Calling
    /// close again waits for the same teardown.
    pub async fn close(&mut self) -> Result<()> {
        if !self.closed {
            let reload_result = self.finish_reload_shutdown().await;
            self.close_shutdown = Some(self.begin_close(
                reload_result,
                crate::SessionShutdownReason::Quit,
                None,
                None,
            ));
        }

        let Some(shutdown) = &mut self.close_shutdown else {
            return Ok(());
        };
        let result = shutdown.await;
        self.close_shutdown = None;
        result.map_err(|_| Error::Session("session shutdown task did not complete".into()))?
    }

    fn begin_close(
        &mut self,
        reload_result: Result<()>,
        reason: crate::SessionShutdownReason,
        target_session_file: Option<PathBuf>,
        next_order: Option<InputPermit>,
    ) -> tokio::sync::oneshot::Receiver<Result<()>> {
        self.closed = true;
        drop(self.tool_progress.take());
        drop(self.assistant_content.take());
        let compaction_events = self.compaction_events.take();
        let run_settlements = self.run_settlements.take();
        drop(self.branch_summary_retry.take());
        drop(self.model_tool_calls.take());
        drop(self.thinking_level_changes.take());
        self.control.owner.closed.cancel();
        self.control.request_shutdown();

        let registry = std::mem::take(&mut self.registry);
        let registration_scope = std::mem::take(&mut self.extension_registration_scope);
        let exclusive_extensions = self.exclusive_extensions;
        let mut retired = std::mem::take(&mut self.retired_extensions);
        let control = self.control.clone();
        let session = self.session.clone();
        let input = self.input.clone();
        let events = self.events.take();
        let timeout = self.limits.tool_timeout;
        let session_id = self.session_id;
        let (send, receive) = tokio::sync::oneshot::channel();

        let shutdown = async move {
            {
                let mut input = input.lock().await;
                input.close();
                while input.try_recv().is_ok() {}
            }
            // Active cloned controls hold the input receiver until their
            // run or compaction scope has delivered its terminal events.
            drop(compaction_events);
            drop(run_settlements);
            let notification_result = {
                // A rename can outlive its journal acknowledgement. Drain
                // that callback lane before lifecycle or connection shutdown.
                let _callbacks = control.reload_callbacks.write().await;
                *control.input_hooks.lock().expect("SDK input hooks") = InputHooks::default();
                // Let cancelled cloned controls leave the final startup cursor.
                let mut journal = session.lock().await;
                let completed = control
                    .owner
                    .pending_start
                    .lock()
                    .expect("session startup")
                    .as_ref()
                    .map(|startup| startup.completed_hooks.load(Ordering::Relaxed));
                let result = if completed != Some(0) && registry.has_session_lifecycle_hooks() {
                    crate::lifecycle::notify_idle_session_entries(
                        &registry,
                        &mut journal,
                        crate::LifecycleEvent::SessionShutdown {
                            reason,
                            target_session_file,
                        },
                        timeout,
                        &mut |notification| {
                            if let Some(events) = &events {
                                emit(events, &notification);
                            }
                        },
                        completed,
                        None,
                    )
                    .await
                } else {
                    Ok(())
                };
                // A new owner can reopen the same UUID as soon as the
                // journal writer is released, and install new bindings.
                registry.remove_session_branch_models(session_id);
                journal.close_store();
                result
            };
            let mut failure = None;
            if let Some(shutdown) =
                ExtensionShutdown::release(&registry, registration_scope, exclusive_extensions)
            {
                for extension in registry.extensions.iter().rev() {
                    let result = Self::shutdown_extension(extension, timeout, &shutdown).await;
                    if let Err(error) = crate::extension::hook(extension.as_ref(), result) {
                        failure.get_or_insert(error);
                    }
                }
            }
            Self::dispose_retired_extensions(&mut retired, timeout, events.as_deref()).await;
            drop(registry);
            drop(retired);
            drop(session);
            if let Some(events) = events {
                let _ = events.regular.send(SessionEvent::Closed);
            }
            drop(next_order);
            let _ = send.send(
                reload_result
                    .and(notification_result)
                    .and(failure.map_or(Ok(()), Err)),
            );
        };
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        tokio::spawn(inherit_activity(shutdown));
        #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
        wasm_bindgen_futures::spawn_local(inherit_activity(shutdown));
        receive
    }
    fn refresh_run_config(&self) {
        *self.control.owner.config.lock().expect("run config") = RunConfig {
            model: Arc::downgrade(&self.model),
            model_name: self.model_name.clone(),
            system_prompt: self.system_prompt.clone(),
            registry: Arc::downgrade(&self.registry),
            limits: self.limits.clone(),
        };
    }
    fn emit_last(&self) -> Result<()> {
        let journal = self.journal()?;
        self.emit_last_record(&journal);
        Ok(())
    }
    fn emit_last_record(&self, journal: &Session) {
        if let (Some(events), Some(record)) = (&self.events, journal.records().last()) {
            emit(events, &Notification::Committed(record));
        }
    }
    fn refresh_input_hooks(&self) -> Result<()> {
        let journal = self.journal()?;
        *self.control.input_hooks.lock().expect("SDK input hooks") =
            InputHooks::new(&self.registry, &journal);
        Ok(())
    }
    fn ensure_open(&self) -> Result<()> {
        if self.closed {
            return Err(Error::Config("session is closed".into()));
        }
        if let Ok(mut journal) = self.session.try_lock() {
            self.control.owner.publish_queue(&mut journal);
        }
        Ok(())
    }
    fn begin_run(&self) -> ActiveRun {
        // A run triggered by reload inherits cancellation from the handoff.
        let token = self
            .control
            .reload_active
            .lock()
            .expect("session control")
            .as_deref()
            .unwrap_or(&self.control.shutdown)
            .child_token();
        ActiveRun::register(&self.control.active, token)
    }
}

fn committed_thinking_level(journal: &Session) -> String {
    journal
        .model_identity_at(journal.head())
        .and_then(|(_, _, level)| level)
        .unwrap_or_else(|| "off".into())
}

impl Drop for AgentSession {
    fn drop(&mut self) {
        self.control.owner.closed.cancel();
        self.control.abort();
        self.registry.remove_session_branch_models(self.session_id);
        *self.control.input_hooks.lock().expect("SDK input hooks") = InputHooks::default();
    }
}
struct IdleScopeGuard {
    lifetime: CancellationToken,
    gate: Arc<Mutex<()>>,
}
impl Drop for IdleScopeGuard {
    fn drop(&mut self) {
        let _guard = self.gate.lock().expect("idle scope gate");
        self.lifetime.cancel();
    }
}

pub(crate) async fn scope_extension_callback<F: std::future::Future>(
    owner: Option<Uuid>,
    future: F,
) -> F::Output {
    let parent = IDLE_INPUT_SCOPE
        .try_with(|scope| scope.clone())
        .ok()
        .filter(|scope| owner == Some(scope.owner.id));
    if let Some(mut scope) = parent {
        scope.lifetime = scope.lifetime.child_token();
        scope.host = Arc::new(ScopedIdleHost {
            inner: scope.host.clone(),
            scope: scope.clone(),
            usage_scope: None,
        });
        let _guard = IdleScopeGuard {
            lifetime: scope.lifetime.clone(),
            gate: scope.gate.clone(),
        };
        IDLE_INPUT_SCOPE.scope(scope, future).await
    } else {
        future.await
    }
}

async fn pump_idle_callback<T, F>(
    journal: &mut Session,
    observer: &mut Observer<'_>,
    incoming: &mut mpsc::Receiver<crate::agent::CallbackWriteRequest>,
    children: &mut mpsc::UnboundedReceiver<IdleChildRequest>,
    scope: &IdleInputScope,
    future: F,
) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    let _scope_guard = IdleScopeGuard {
        lifetime: scope.lifetime.clone(),
        gate: scope.gate.clone(),
    };
    tokio::pin!(future);
    let mut entry_error = None;
    enum Work {
        Message(
            crate::agent::CallbackWrite,
            tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
        ),
        Child(IdleChildRequest),
    }
    loop {
        tokio::select! {
            biased;
            _ = scope.owner.closed.cancelled(), if scope.detached_hooks.is_none() => return Err(entry_error.take().unwrap_or_else(|| Error::Config("session is closed".into()))),
            _ = scope.cancellation.cancelled() => return Err(entry_error.take().unwrap_or(Error::Cancelled)),
            result = &mut future => return match entry_error { Some(error) => Err(error), None => result },
            work = async {
                tokio::select! {
                    Some((message, reply)) = incoming.recv() => Work::Message(message, reply),
                    Some(child) = children.recv() => Work::Child(child),
                    else => std::future::pending().await,
                }
            } => match work {
            Work::Message(input, reply) => {
                if let Err(error) = input.acknowledge(journal, observer, true, reply) {
                    entry_error.get_or_insert(error);
                }
            }
            Work::Child(child) => {
                if child.reply.is_closed() { continue; }
                let guard = child.gate.lock().expect("idle scope gate");
                if child.lifetime.is_cancelled() || scope.cancellation.is_cancelled() || scope.is_closed() {
                    let _ = child.reply.send(Err(Error::Cancelled));
                    continue;
                }
                match child.action {
                    IdleChildAction::Input(input) => {
                        let result = input.apply(journal, observer);
                        let _ = child.reply.send(result);
                    }
                    IdleChildAction::AppendEntry(entry, reply) => {
                        if let Err(error) = entry.acknowledge(journal, reply, |_, record| observer(Notification::Committed(record))) {
                            entry_error.get_or_insert(error);
                        }
                        let _ = child.reply.send(Ok(()));
                    }
                    IdleChildAction::ReadEntries(custom_type, mut reply) => {
                        drop(guard);
                        if reply.is_closed() { let _ = child.reply.send(Ok(())); continue; }
                        tokio::select! {
                            biased;
                            _ = scope.owner.closed.cancelled(), if scope.detached_hooks.is_none() => return Err(entry_error.take().unwrap_or_else(|| Error::Config("session is closed".into()))),
                            _ = scope.cancellation.cancelled() => return Err(entry_error.take().unwrap_or(Error::Cancelled)),
                            result = &mut future => return match entry_error { Some(error) => Err(error), None => result },
                            _ = child.lifetime.cancelled() => { let _ = child.reply.send(Err(Error::Cancelled)); },
                            _ = reply.closed() => { let _ = child.reply.send(Ok(())); },
                            records = crate::extension::branch_custom_entries(journal, custom_type.as_deref()) => {
                                let _ = reply.send(records);
                                let _ = child.reply.send(Ok(()));
                            }
                        }
                    }
                }
            }}
        }
    }
}

/// Prepare an input while the session owner services durable extension messages.
/// The owner must continue polling this future until completion or cancellation;
/// acknowledging a host call before its journal write would lose messages on restart.
async fn prepare_idle_input_with_host(
    registry: &Registry,
    session: &mut Session,
    event: crate::InputEvent,
    cancellation: &CancellationToken,
    observer: &mut Observer<'_>,
    control: Option<&SessionControl>,
) -> Result<Option<crate::InputEvent>> {
    let states = session.extension_states();
    let (sender, mut incoming) = mpsc::channel(32);
    let host: Arc<dyn crate::ToolHost> = Arc::new(crate::agent::LifecycleMessageHost {
        usage_scope: None,
        sender,
        idle: true,
        classifier: registry.classifier.clone(),
    });
    if let Some(control) = control {
        let host: Arc<dyn crate::ToolHost> = Arc::new(OwnerBoundHost {
            inner: host,
            owner_id: control.owner.id,
        });
        let (children, mut child_requests) = mpsc::unbounded_channel();
        let scope = IdleInputScope {
            owner: control.owner.clone(),
            detached_hooks: None,
            children,
            host: host.clone(),
            states: states.clone(),
            cancellation: cancellation.clone(),
            lifetime: CancellationToken::new(),
            gate: Arc::new(Mutex::new(())),
            depth: 0,
        };
        let future = IDLE_INPUT_SCOPE.scope(
            scope.clone(),
            registry.prepare_input_with_host(event, &states, host),
        );
        return pump_idle_callback(
            session,
            observer,
            &mut incoming,
            &mut child_requests,
            &scope,
            future,
        )
        .await;
    }
    let future = registry.prepare_input_with_host(event, &states, host);
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            Some((input, reply)) = incoming.recv() => {
                input.acknowledge(session, observer, true, reply)?;
            }
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            result = &mut future => return result,
        }
    }
}
type ActiveRunSlot = Arc<Mutex<Option<Arc<CancellationToken>>>>;

pub(crate) struct BranchSummaryAbort<'a>(&'a Mutex<Option<CancellationToken>>);

impl<'a> BranchSummaryAbort<'a> {
    fn register(slot: &'a Mutex<Option<CancellationToken>>, token: &CancellationToken) -> Self {
        *slot.lock().expect("branch summary control") = Some(token.clone());
        Self(slot)
    }
}

impl Drop for BranchSummaryAbort<'_> {
    fn drop(&mut self) {
        *self.0.lock().expect("branch summary control") = None;
    }
}

struct ActiveRun {
    token: Arc<CancellationToken>,
    state: ActiveRunSlot,
}
impl ActiveRun {
    fn register(state: &ActiveRunSlot, token: CancellationToken) -> Self {
        let token = Arc::new(token);
        *state.lock().expect("session control") = Some(token.clone());
        Self {
            token,
            state: state.clone(),
        }
    }

    fn unregister(&self, state: &mut Option<Arc<CancellationToken>>) -> bool {
        if state
            .as_ref()
            .is_some_and(|token| Arc::ptr_eq(token, &self.token))
        {
            *state = None;
            true
        } else {
            false
        }
    }

    fn finish_inputs(
        &self,
        session: &mut Session,
        inputs: &mut mpsc::Receiver<crate::AgentInput>,
        observer: &mut Observer<'_>,
    ) -> Result<()> {
        let first_record = session.records().len();
        let result = {
            let mut state = self.state.lock().expect("session control");
            if self.unregister(&mut state) {
                crate::agent::queue_inputs(session, inputs, &mut |_| {})
            } else {
                Ok(())
            }
        };
        for record in &session.records()[first_record..] {
            observer(Notification::Committed(record));
        }
        result
    }
}
impl Drop for ActiveRun {
    fn drop(&mut self) {
        self.token.cancel();
        self.unregister(&mut self.state.lock().expect("session control"));
    }
}
fn send_assistant_content(
    sender: &broadcast::Sender<Arc<AssistantContentEvent>>,
    request_id: Uuid,
    event: &crate::AgentEvent<'_>,
) {
    use crate::AgentEvent;

    let (index, update) = match *event {
        AgentEvent::TextStart { index } => (index, AssistantContentUpdate::TextStart),
        AgentEvent::TextDelta { index, delta } => (
            index,
            AssistantContentUpdate::TextDelta {
                delta: delta.into(),
            },
        ),
        AgentEvent::TextEnd { index, content } => (
            index,
            AssistantContentUpdate::TextEnd {
                content: content.into(),
            },
        ),
        AgentEvent::ReasoningStart { index } => (
            index,
            AssistantContentUpdate::ReasoningStart {
                redacted: crate::redacted_reasoning_start(),
            },
        ),
        AgentEvent::ReasoningDelta { index, delta } => (
            index,
            AssistantContentUpdate::ReasoningDelta {
                delta: delta.into(),
            },
        ),
        AgentEvent::ReasoningEnd { index, content } => (
            index,
            AssistantContentUpdate::ReasoningEnd {
                content: content.into(),
            },
        ),
        _ => return,
    };
    let _ = sender.send(Arc::new(AssistantContentEvent {
        request_id,
        index,
        update,
    }));
}

pub(crate) type ModelToolCallSink = broadcast::WeakSender<Arc<ModelToolCallEvent>>;

pub(crate) fn emit_model_tool_call(
    sink: &ModelToolCallSink,
    request_id: Uuid,
    index: u64,
    content_index: u64,
    update: impl FnOnce() -> ModelToolCallUpdate,
) {
    if let Some(sender) = sink.upgrade().filter(|sender| sender.receiver_count() != 0) {
        let _ = sender.send(Arc::new(ModelToolCallEvent {
            request_id,
            index,
            content_index,
            update: update(),
        }));
    }
}

fn emit_run_event(events: &SessionEvents, control: &SessionControl, event: &crate::AgentEvent<'_>) {
    if let Some((sender, request_id)) = events.assistant_content_target() {
        send_assistant_content(&sender, request_id, event);
    }
    match event {
        crate::AgentEvent::Notification(notification) => {
            control.observe(notification);
            emit(events, notification);
        }
        crate::AgentEvent::TextDelta { delta, .. } => emit(events, &Notification::Text(delta)),
        crate::AgentEvent::ReasoningDelta { delta, .. } => {
            emit(events, &Notification::Reasoning(delta))
        }
        _ => {}
    }
}

fn emit(events: &SessionEvents, notification: &Notification<'_>) {
    if let Notification::ToolProgress(crate::LifecycleEvent::ToolExecutionUpdate {
        tool_call_id,
        tool_name,
        args,
        partial_result,
        parent_tool_call_id,
    }) = notification
    {
        if let Some(progress) = events.tool_progress.upgrade()
            && progress.receiver_count() != 0
            && let Ok(operation_id) = crate::agent::TOOL_PROGRESS_OPERATION_ID.try_with(|id| *id)
        {
            let _ = progress.send(Arc::new(ToolProgressUpdate {
                operation_id,
                tool_call_id: tool_call_id.clone(),
                tool_name: tool_name.clone(),
                args: args.clone(),
                partial_result: partial_result.clone(),
                parent_tool_call_id: parent_tool_call_id.clone(),
            }));
        }
        return;
    }
    let events = &events.regular;
    if events.receiver_count() == 0 {
        return;
    }
    let event = match notification {
        Notification::RunStarted { run_id } => SessionEvent::RunStarted { run_id: *run_id },
        Notification::RunEnded {
            run_id, succeeded, ..
        } => SessionEvent::RunEnded {
            run_id: *run_id,
            succeeded: *succeeded,
        },
        Notification::Committed(record) => SessionEvent::Record(Arc::new((*record).clone())),
        Notification::ToolInventory {
            run_id,
            phase,
            registry,
        } => SessionEvent::ToolInventory {
            run_id: *run_id,
            phase: *phase,
            tools: Arc::new(registry.registered_tool_info()),
        },
        Notification::Request(request) => SessionEvent::Request(Arc::new((*request).clone())),
        Notification::Text(text) => SessionEvent::Text((*text).into()),
        Notification::Reasoning(text) => {
            if matches!(
                crate::reasoning_event_metadata(),
                Some(
                    crate::ReasoningEventMetadata::Start { .. }
                        | crate::ReasoningEventMetadata::End { .. }
                )
            ) {
                return;
            }
            SessionEvent::Reasoning((*text).into())
        }
        Notification::ToolCallDelta(delta) => SessionEvent::ToolCallDelta((*delta).clone()),
        Notification::ExtensionLifecycleError {
            extension,
            event,
            message,
        } => SessionEvent::ExtensionLifecycleError {
            extension: (*extension).into(),
            event,
            message: (*message).into(),
        },
        Notification::Retry(event) => SessionEvent::Retry(event.clone()),
        Notification::SummaryRequest
        | Notification::ModelContext { .. }
        | Notification::ToolProgress(_)
        | Notification::BranchState(_) => return,
        Notification::QueueUpdated {
            steering,
            follow_up,
        } => SessionEvent::QueueUpdated {
            steering: steering.iter().map(|text| (*text).to_owned()).collect(),
            follow_up: follow_up.iter().map(|text| (*text).to_owned()).collect(),
        },
    };
    let _ = events.send(event);
    if let Notification::RunEnded {
        run_id,
        error: Some(error),
        ..
    } = notification
    {
        let _ = events.send(SessionEvent::RunFailed {
            run_id: *run_id,
            message: (*error).into(),
        });
    }
    if let Notification::Committed(record) = notification
        && let crate::Event::SessionInfo {
            name: Some(name), ..
        } = &record.event
    {
        let _ = events.send(SessionEvent::SessionInfoChanged {
            name: (!name.is_empty()).then(|| name.clone()),
        });
    }
}

#[cfg(test)]
mod reload_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scoped_idle_usage_rechecks_callback_lifetime_at_commit() {
        let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .in_memory()
            .unwrap();
        let owner = session.controls().owner.clone();
        let (sender, _messages) = mpsc::channel(1);
        let inner = Arc::new(OwnerBoundHost {
            owner_id: owner.id,
            inner: Arc::new(crate::agent::LifecycleMessageHost {
                classifier: None,
                sender,
                idle: true,
                usage_scope: None,
            }),
        });
        let (children, mut requests) = mpsc::unbounded_channel();
        let host = ScopedIdleHost {
            scope: IdleInputScope {
                owner,
                detached_hooks: None,
                children,
                host: inner.clone(),
                states: Default::default(),
                cancellation: CancellationToken::new(),
                lifetime: CancellationToken::new(),
                gate: Arc::new(Mutex::new(())),
                depth: 0,
            },
            inner,
            usage_scope: None,
        };
        let lifetime = CancellationToken::new();
        let scoped = crate::ToolHost::with_callback_lifetime(&host, lifetime.clone()).unwrap();
        let record: crate::UsageRecord = serde_json::from_value(serde_json::json!({
            "kind":"delegate","provider":"fixture","model":"child",
            "usage":{"input":1,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":1,
                     "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
        }))
        .unwrap();
        let pending = tokio::spawn(async move { scoped.append_usage(record).await });
        let request = requests.recv().await.unwrap();
        lifetime.cancel();
        assert!(!request.lifetime.is_cancelled());
        let IdleChildAction::AppendEntry(entry, reply) = request.action else {
            panic!("expected the usage append request");
        };
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        entry
            .acknowledge(&mut journal, reply, |_, _| {
                panic!("expired callback committed usage")
            })
            .unwrap();
        request.reply.send(Ok(())).unwrap();
        assert!(pending.await.unwrap().is_err());
        assert_eq!(journal.statistics().tokens.total, 0);
    }

    #[tokio::test]
    async fn expired_input_callback_cannot_write_usage_when_another_operation_drains_the_queue() {
        let (input, mut requests) = mpsc::channel(1);
        let active = CancellationToken::new();
        let host = InputMessageHost {
            classifier: None,
            input,
            session_id: None,
            custom_messages: true,
            branch_input: None,
            run: active.clone(),
            callback: None,
        };
        let lifetime = CancellationToken::new();
        let host = crate::ToolHost::with_callback_lifetime(&host, lifetime.clone()).unwrap();
        let record: crate::UsageRecord = serde_json::from_value(serde_json::json!({
            "kind":"delegate","provider":"fixture","model":"child",
            "usage":{"input":1,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":1,
                     "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
        }))
        .unwrap();
        let callback = host.clone();
        let pending =
            tokio::spawn(async move { crate::ToolHost::append_usage(&*callback, record).await });
        let request = requests.recv().await.unwrap();
        lifetime.cancel();
        assert!(!active.is_cancelled());
        assert!(!crate::ToolHost::supports_usage_records(&*host));

        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("a later operation".into(), vec![], None)
            .unwrap();
        let head = session.head();
        request.apply(&mut session, &mut |_| {}).unwrap();
        assert_eq!(session.head(), head);
        assert_eq!(session.statistics().tokens.total, 0);
        assert!(pending.await.unwrap().is_err());
    }

    use crate::{ModelEvent, ModelStream, ToolHost};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn dropping_replaced_input_admission_keeps_the_current_operation() {
        let slot: ActiveRunSlot = Arc::new(Mutex::new(None));
        let previous = ActiveRun::register(&slot, CancellationToken::new());
        let current = ActiveRun::register(&slot, CancellationToken::new());

        drop(previous);

        let state = slot.lock().unwrap();
        assert!(Arc::ptr_eq(state.as_ref().unwrap(), &current.token));
        assert!(!current.token.is_cancelled());
    }

    #[tokio::test]
    async fn sdk_host_wrappers_forward_prevalidated_batches_and_honor_scope() {
        struct Inner(AtomicUsize);
        #[async_trait::async_trait]
        impl ToolHost for Inner {
            fn tools(&self) -> Vec<crate::ToolSpec> {
                vec![]
            }
            fn supports_prevalidated_call_accounting(&self) -> bool {
                true
            }
            async fn call(&self, _: &str, _: serde_json::Value) -> crate::Outcome {
                panic!("batch should be forwarded")
            }
            async fn call_batch_prevalidated(
                &self,
                calls: Vec<(String, Option<serde_json::Value>)>,
            ) -> Vec<crate::Outcome> {
                self.0.fetch_add(calls.len(), Ordering::SeqCst);
                calls
                    .into_iter()
                    .map(|(name, value)| {
                        if value.is_some() {
                            crate::Outcome::Succeeded(name)
                        } else {
                            crate::Outcome::Skipped("oversized".into())
                        }
                    })
                    .collect()
            }
        }
        struct DefaultInner(AtomicUsize);
        #[async_trait::async_trait]
        impl ToolHost for DefaultInner {
            fn tools(&self) -> Vec<crate::ToolSpec> {
                vec![]
            }
            async fn call(&self, _: &str, _: serde_json::Value) -> crate::Outcome {
                self.0.fetch_add(1, Ordering::SeqCst);
                crate::Outcome::Succeeded("ok".into())
            }
        }
        let default_inner = Arc::new(DefaultInner(AtomicUsize::new(0)));
        let default_owner = OwnerBoundHost {
            inner: default_inner.clone(),
            owner_id: Uuid::new_v4(),
        };
        assert!(!default_owner.supports_prevalidated_call_accounting());
        let inner = Arc::new(Inner(AtomicUsize::new(0)));
        let owner = OwnerBoundHost {
            inner: inner.clone(),
            owner_id: Uuid::new_v4(),
        };
        assert!(owner.supports_prevalidated_call_accounting());
        let calls = || {
            vec![
                ("big".into(), None),
                ("valid".into(), Some(serde_json::json!({}))),
            ]
        };
        let denied =
            vec![crate::Outcome::Skipped("host cannot account for prevalidated calls".into()); 2];
        assert_eq!(default_inner.call_batch_prevalidated(calls()).await, denied);
        assert_eq!(default_owner.call_batch_prevalidated(calls()).await, denied);
        assert_eq!(default_inner.0.load(Ordering::SeqCst), 0);
        assert_eq!(
            default_inner
                .call_batch_prevalidated(vec![("valid".into(), Some(serde_json::json!({})))])
                .await,
            vec![crate::Outcome::Succeeded("ok".into())]
        );
        assert_eq!(default_inner.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            owner.call_batch_prevalidated(calls()).await,
            vec![
                crate::Outcome::Skipped("oversized".into()),
                crate::Outcome::Succeeded("valid".into())
            ]
        );
        let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .in_memory()
            .unwrap();
        let (children, _) = mpsc::unbounded_channel();
        let lifetime = CancellationToken::new();
        let scope = IdleInputScope {
            owner: session.controls().owner.clone(),
            detached_hooks: None,
            children,
            host: inner.clone(),
            states: Default::default(),
            cancellation: CancellationToken::new(),
            lifetime: lifetime.clone(),
            gate: Arc::new(Mutex::new(())),
            depth: 0,
        };
        let scoped = ScopedIdleHost {
            inner: inner.clone(),
            scope,
            usage_scope: None,
        };
        assert!(scoped.supports_prevalidated_call_accounting());
        let default_scoped = ScopedIdleHost {
            inner: default_inner.clone(),
            scope: scoped.scope.clone(),
            usage_scope: None,
        };
        assert!(!default_scoped.supports_prevalidated_call_accounting());
        assert_eq!(
            default_scoped.call_batch_prevalidated(calls()).await,
            denied
        );
        assert_eq!(default_inner.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            scoped.call_batch_prevalidated(calls()).await,
            vec![
                crate::Outcome::Skipped("oversized".into()),
                crate::Outcome::Succeeded("valid".into())
            ]
        );
        lifetime.cancel();
        assert!(!scoped.supports_prevalidated_call_accounting());
        assert_eq!(
            scoped.call_batch_prevalidated(calls()).await,
            vec![crate::Outcome::Skipped("idle input callback has finished".into()); 2]
        );
        assert_eq!(inner.0.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn default_and_explicit_sdk_limits_preserve_public_values() {
        let defaults = Limits::default();
        assert_eq!(defaults.tool_timeout, std::time::Duration::from_secs(30));
        let implicit = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .in_memory()
            .unwrap();
        assert!(implicit.registry.omit_default_tool_timeout);
        let explicit = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .limits(defaults)
            .in_memory()
            .unwrap();
        assert!(!explicit.registry.omit_default_tool_timeout);
        assert_eq!(
            explicit.limits.tool_timeout,
            std::time::Duration::from_secs(30)
        );
    }

    #[tokio::test]
    async fn shutdown_cancellation_is_inherited_by_new_runs() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .in_memory()
            .unwrap();
        let control = session.controls();
        let active = session.begin_run();
        control.abort();
        assert!(active.token.is_cancelled());
        drop(active);
        let next = session.begin_run();
        assert!(!next.token.is_cancelled(), "ordinary abort is not sticky");
        control.request_shutdown();
        assert!(next.token.is_cancelled());
        drop(next);
        let after_shutdown = session.begin_run();
        assert!(after_shutdown.token.is_cancelled());
        drop(after_shutdown);
        assert!(session.prompt("after shutdown").await.is_err());
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn configured_prompt_tracks_changes_and_forks_independently() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .system_prompt("initial")
            .in_memory()
            .unwrap();
        assert_eq!(session.configured_system_prompt(), "initial");
        session.set_system_prompt("updated").unwrap();
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert_eq!(fork.configured_system_prompt(), "updated");
        fork.set_system_prompt("fork prompt").unwrap();
        assert_eq!(session.configured_system_prompt(), "updated");
        assert_eq!(fork.configured_system_prompt(), "fork prompt");
        fork.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn shared_owner_tracks_configuration_and_releases_session_resources() {
        let first: Arc<dyn Model> = Arc::new(WaitingModel);
        let mut session = SessionBuilder::new(first, "first").in_memory().unwrap();
        let control = session.controls();
        session.set_system_prompt("updated prompt").unwrap();
        let second: Arc<dyn Model> = Arc::new(WaitingModel);
        session.set_model(second.clone(), "second").unwrap();
        session
            .register_extension(Arc::new(InputExtension))
            .unwrap();
        {
            let config = control.owner.config.lock().unwrap().clone();
            assert_eq!(config.model_name, "second");
            assert_eq!(config.system_prompt, "updated prompt");
            assert!(Arc::ptr_eq(&config.model.upgrade().unwrap(), &second));
            assert!(Arc::ptr_eq(
                &config.registry.upgrade().unwrap(),
                &session.registry
            ));
            assert!(config.registry.upgrade().unwrap().has_input_hooks());
            assert_eq!(config.limits.tool_timeout, session.limits.tool_timeout);
        }
        let head = session.journal().unwrap().head();
        let fork = session.fork_at(head).unwrap();
        {
            let config = fork.control.owner.config.lock().unwrap().clone();
            assert_eq!(config.model_name, "second");
            assert!(Arc::ptr_eq(
                &config.registry.upgrade().unwrap(),
                &fork.registry
            ));
        }
        drop(fork);
        session.close().await.unwrap();
        drop(session);
        drop(second);
        assert!(control.owner.journal.upgrade().is_none());
        assert!(control.owner.input.upgrade().is_none());
        assert!(
            control
                .owner
                .config
                .lock()
                .unwrap()
                .model
                .upgrade()
                .is_none()
        );
        assert!(
            control
                .owner
                .config
                .lock()
                .unwrap()
                .registry
                .upgrade()
                .is_none()
        );
    }

    #[tokio::test]
    async fn admission_tickets_keep_order_and_skip_cancelled_waiters() {
        let admission = Arc::new(InputAdmission::default());
        let first = admission.acquire().await.unwrap();
        let mut cancelled = Box::pin(admission.acquire());
        let mut third = Box::pin(admission.acquire());
        let mut fourth = Box::pin(admission.acquire());
        assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
        assert!(futures_util::poll!(third.as_mut()).is_pending());
        assert!(futures_util::poll!(fourth.as_mut()).is_pending());
        assert_eq!(first.ticket, 0);
        drop(cancelled);
        drop(first);
        let third = third.await.unwrap();
        assert_eq!(third.ticket, 2);
        assert!(futures_util::poll!(fourth.as_mut()).is_pending());
        drop(third);
        assert_eq!(fourth.await.unwrap().ticket, 3);
    }

    #[tokio::test]
    async fn journal_contention_is_reported_and_async_access_waits() {
        let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .in_memory()
            .unwrap();
        let guard = session.journal().unwrap();
        assert!(session.journal().is_err());
        let waiting = session.journal_async();
        tokio::pin!(waiting);
        assert!(
            platform_time::timeout(std::time::Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );
        drop(guard);
        assert!(
            platform_time::timeout(std::time::Duration::from_secs(1), waiting)
                .await
                .is_ok()
        );
    }

    struct CustomEntryExtension;
    struct CustomMessageExtension;
    impl Extension for CustomMessageExtension {
        fn id(&self) -> &str {
            "message-extension"
        }
        fn commands(&self) -> &[&str] {
            &["context"]
        }
        fn supports_command_effects(&self) -> bool {
            true
        }
        fn command_effects(
            &self,
            _: &str,
            _: &str,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::ExtensionCommandEffects> {
            Ok(crate::ExtensionCommandEffects {
                state: None,
                actions: vec![
                    crate::ExtensionCommandAction::Entry {
                        entry: crate::CustomEntry {
                            custom_type: "before".into(),
                            data: None,
                        },
                    },
                    crate::ExtensionCommandAction::Message {
                        message: crate::CustomMessage {
                            custom_type: "context".into(),
                            content: crate::ContextContent::Text("injected text".into()),
                            display: false,
                            details: Some(serde_json::json!({"private":"not model content"})),
                        },
                    },
                ],
            })
        }
    }

    #[test]
    fn extension_custom_messages_enter_context_and_follow_branch_edits() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(CustomMessageExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        let previous = session.journal().unwrap().head();
        session
            .extension_command("message-extension", "context", "")
            .unwrap();
        let records = session.journal().unwrap().records().to_vec();
        assert!(matches!(
            records[records.len() - 2].event,
            crate::Event::CustomEntry { .. }
        ));
        assert!(matches!(
            records.last().unwrap().event,
            crate::Event::CustomMessage { .. }
        ));
        let target = session.journal().unwrap().head();
        let messages = session.messages().unwrap();
        assert!(
            matches!(messages.last(), Some(Message::User { content }) if content == "injected text")
        );
        assert!(
            !serde_json::to_string(&messages)
                .unwrap()
                .contains("not model content")
        );
        session
            .edit_context(
                target,
                Some(crate::ContextContent::Text("replacement".into())),
            )
            .unwrap();
        assert!(
            matches!(session.messages().unwrap().last(), Some(Message::User { content }) if content == "replacement")
        );
        session.checkout(previous).unwrap();
        assert!(session.messages().unwrap().is_empty());
        session
            .append_custom_message(crate::CustomMessage {
                custom_type: "sdk".into(),
                content: crate::ContextContent::Text("sdk context".into()),
                display: true,
                details: None,
            })
            .unwrap();
        assert!(
            matches!(session.messages().unwrap().last(), Some(Message::User { content }) if content == "sdk context")
        );
    }
    impl Extension for CustomEntryExtension {
        fn id(&self) -> &str {
            "bookmark-extension"
        }
        fn commands(&self) -> &[&str] {
            &["bookmark"]
        }
        fn supports_command_entries(&self) -> bool {
            true
        }
        fn command_output(
            &self,
            _: &str,
            arguments: &str,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::ExtensionCommandOutput> {
            Ok(crate::ExtensionCommandOutput {
                state: None,
                entries: vec![crate::CustomEntry {
                    custom_type: "bookmark".into(),
                    data: Some(serde_json::json!({"note":arguments})),
                }],
            })
        }
    }

    #[test]
    fn custom_entries_are_branch_local_and_do_not_enter_model_context() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(CustomEntryExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        session
            .session
            .try_lock()
            .unwrap()
            .append_user_with_images("hello".into(), Vec::new(), None)
            .unwrap();
        let previous = session.journal().unwrap().head();
        let before = session.messages().unwrap();
        session
            .extension_command("bookmark-extension", "bookmark", "remember")
            .unwrap();
        let bookmarked = session.journal().unwrap().head();
        assert!(
            matches!(&session.journal().unwrap().records().last().unwrap().event, crate::Event::CustomEntry { entry } if entry.custom_type == "bookmark" && entry.data.as_ref().unwrap()["note"] == "remember")
        );
        assert_eq!(
            serde_json::to_value(session.messages().unwrap()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
        session.checkout(previous).unwrap();
        assert!(
            !session
                .journal()
                .unwrap()
                .branch()
                .iter()
                .any(|record| matches!(record.event, crate::Event::CustomEntry { .. }))
        );
        session.checkout(bookmarked).unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .branch()
                .iter()
                .any(|record| matches!(record.event, crate::Event::CustomEntry { .. }))
        );
        session
            .append_custom_entry(crate::CustomEntry {
                custom_type: "sdk".into(),
                data: None,
            })
            .unwrap();
        assert!(
            matches!(&session.journal().unwrap().records().last().unwrap().event, crate::Event::CustomEntry { entry } if entry.custom_type == "sdk")
        );
    }

    struct NameHook(Arc<Mutex<Vec<crate::LifecycleEvent>>>);

    struct SelectionHook(Arc<Mutex<Vec<crate::LifecycleEvent>>>);
    #[async_trait::async_trait]
    impl Extension for SelectionHook {
        fn id(&self) -> &str {
            "selection-hook"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_model_selection(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn sdk_model_selection_hooks_follow_committed_changes_and_skip_unchanged_models() {
        let notifications = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "first")
            .extension(Arc::new(SelectionHook(notifications.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        session
            .session
            .try_lock()
            .unwrap()
            .select_model("first", Some("high"))
            .unwrap();
        session
            .set_model_with_hooks(
                Arc::new(WaitingModel),
                "second",
                serde_json::json!({"id":"second", "provider":"fixture"}),
                Some(serde_json::json!({"id":"first", "provider":"fixture"})),
            )
            .await
            .unwrap();
        assert_eq!(
            session.journal().unwrap().model_selection(),
            Some(("second".into(), None))
        );
        session
            .set_model_with_hooks(
                Arc::new(WaitingModel),
                "second",
                serde_json::json!({"id":"second", "provider":"fixture"}),
                None,
            )
            .await
            .unwrap();
        let observed = notifications.lock().unwrap();
        assert_eq!(observed.len(), 2);
        assert!(
            matches!(&observed[0], crate::LifecycleEvent::ThinkingLevelSelect { previous_level, level } if previous_level == "high" && level == "off")
        );
        assert!(
            matches!(&observed[1], crate::LifecycleEvent::ModelSelect { model, previous_model: Some(previous), source: crate::ModelSelectSource::Set } if model["id"] == "second" && previous["id"] == "first")
        );
    }

    fn cycle_entry<'a>(
        provider: &'a str,
        model: &'a str,
        thinking: Option<&'a str>,
    ) -> ModelCycleEntry<'a> {
        ModelCycleEntry {
            provider,
            model,
            thinking,
        }
    }

    fn thinking_capabilities<'a>(levels: &'a [&'a str]) -> ThinkingLevelCapabilities<'a> {
        ThinkingLevelCapabilities {
            provider: "fixture",
            model: "shared",
            levels,
        }
    }

    fn thinking_client(provider: &str, model: &str, level: &str) -> ThinkingLevelBinding {
        ThinkingLevelBinding {
            provider: provider.into(),
            model: model.into(),
            level: level.into(),
            client: Arc::new(WaitingModel),
        }
    }

    #[tokio::test]
    async fn sdk_thinking_options_preserve_provider_order_and_effective_branch_selection() {
        let mut models = crate::ModelCatalogBuilder::new();
        for provider in ["fixture", "Fixture"] {
            models
                .register_with_info(
                    provider,
                    "shared",
                    Arc::new(WaitingModel),
                    crate::CatalogModelInfo {
                        reasoning: Some(true),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        models.set_thinking_levels("Fixture", "shared", []).unwrap();
        let levels = ["off", "high", "low"];
        models
            .set_thinking_levels("fixture", "shared", levels.map(str::to_owned))
            .unwrap();
        let catalog = models.build();
        let mut session = catalog
            .session_builder("fixture", "shared")
            .unwrap()
            .in_memory()
            .unwrap();
        let before = session.journal().unwrap().head();
        let initial = session.thinking_options(&catalog).unwrap().unwrap();
        assert_eq!(initial.level, "off");
        assert_eq!(initial.levels.as_deref().unwrap(), levels);
        assert!(initial.levels_declared);
        assert_eq!(initial.supports_thinking, Some(true));
        assert_eq!(session.journal().unwrap().head(), before);
        session
            .set_thinking_level(
                thinking_capabilities(&levels),
                "max",
                |provider, model, _| Ok(thinking_client(provider, model, "high")),
            )
            .await
            .unwrap();
        let changed = session.thinking_options(&catalog).unwrap().unwrap();
        assert_eq!(changed.level, "high");
        session.checkout(before).unwrap();
        assert_eq!(
            session.thinking_options(&catalog).unwrap().unwrap(),
            initial
        );
        let other = catalog
            .session_builder("Fixture", "shared")
            .unwrap()
            .in_memory()
            .unwrap();
        let disabled = other.thinking_options(&catalog).unwrap().unwrap();
        assert!(disabled.levels_declared);
        assert_eq!(disabled.levels, Some(vec![]));
        assert!(
            session
                .thinking_options(&crate::ModelCatalog::default())
                .unwrap()
                .is_none()
        );
        let busy = session.journal().unwrap();
        assert!(session.thinking_options(&catalog).is_err());
        drop(busy);
        session.close().await.unwrap();
        assert!(session.thinking_options(&catalog).is_err());
    }

    #[test]
    fn sdk_thinking_options_distinguish_defaults_unknown_and_providerless_models() {
        let mut models = crate::ModelCatalogBuilder::new();
        for (name, reasoning) in [
            ("enabled", Some(true)),
            ("disabled", Some(false)),
            ("unknown", None),
        ] {
            models
                .register_with_info(
                    "fixture",
                    name,
                    Arc::new(WaitingModel),
                    crate::CatalogModelInfo {
                        reasoning,
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let catalog = models.build();
        for (name, flag, expected) in [
            (
                "enabled",
                Some(true),
                Some(vec!["off", "minimal", "low", "medium", "high"]),
            ),
            ("disabled", Some(false), Some(vec!["off"])),
            ("unknown", None, None),
        ] {
            let session = catalog
                .session_builder("fixture", name)
                .unwrap()
                .in_memory()
                .unwrap();
            let options = session.thinking_options(&catalog).unwrap().unwrap();
            assert_eq!(options.supports_thinking, flag);
            assert_eq!(
                options.levels,
                expected.map(|v| v.into_iter().map(str::to_owned).collect())
            );
            assert!(!options.levels_declared);
            assert!(catalog.thinking_levels("fixture", name).is_none());
        }
        let legacy = SessionBuilder::new(Arc::new(WaitingModel), "enabled")
            .in_memory()
            .unwrap();
        assert!(legacy.thinking_options(&catalog).unwrap().is_none());
    }

    #[tokio::test]
    async fn sdk_thinking_level_cycles_in_host_order_and_emits_only_thinking_changes() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "shared")
            .provider("fixture")
            .unwrap()
            .extension(Arc::new(SelectionHook(observed.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let capabilities = thinking_capabilities(&["off", "high", "low"]);
        for (old, new) in [("off", "high"), ("high", "low"), ("low", "off")] {
            let changed = session
                .cycle_thinking_level(capabilities, |provider, model, requested| {
                    assert_eq!((provider, model, requested), ("fixture", "shared", new));
                    Ok(thinking_client(provider, model, requested))
                })
                .await
                .unwrap();
            assert_eq!(changed.as_deref(), Some(new));
            let journal = session.journal().unwrap();
            assert_eq!(
                journal.model_selection(),
                Some(("shared".into(), Some(new.into())))
            );
            assert_eq!(
                journal.record_metadata(journal.head()).unwrap()["sdkThinkingOnly"],
                true
            );
            assert!(
                matches!(observed.lock().unwrap().last(), Some(crate::LifecycleEvent::ThinkingLevelSelect {
                previous_level, level
            }) if previous_level == old && level == new)
            );
        }
        assert_eq!(observed.lock().unwrap().len(), 3);
        let before = session.journal().unwrap().records().len();
        assert_eq!(
            session
                .set_thinking_level(capabilities, "off", |_, _, _| panic!("already effective"))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            session
                .set_thinking_level(capabilities, "max", |provider, model, requested| {
                    assert_eq!(requested, "max");
                    Ok(thinking_client(provider, model, "off"))
                })
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            session
                .cycle_thinking_level(thinking_capabilities(&[]), |_, _, _| panic!("unsupported"))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            session
                .cycle_thinking_level(thinking_capabilities(&["off"]), |_, _, _| panic!(
                    "only current level"
                ))
                .await
                .unwrap(),
            None
        );
        assert_eq!(session.journal().unwrap().records().len(), before);
        assert_eq!(observed.lock().unwrap().len(), 3);
        let changed = session
            .cycle_thinking_level(
                thinking_capabilities(&["low", "high"]),
                |provider, model, level| {
                    assert_eq!(level, "low");
                    Ok(thinking_client(provider, model, "high"))
                },
            )
            .await
            .unwrap();
        assert_eq!(changed.as_deref(), Some("high"));
        assert_eq!(session.thinking_level().unwrap(), "high");
        assert_eq!(observed.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn sdk_thinking_level_rejects_unauthorized_identity_and_busy_or_closed_session() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "shared")
            .provider("fixture")
            .unwrap()
            .in_memory()
            .unwrap();
        let capabilities = thinking_capabilities(&["off", "high"]);
        let before = session.journal().unwrap().records().len();
        for (provider, model) in [("other", "shared"), ("fixture", "other")] {
            let unauthorized = ThinkingLevelCapabilities {
                provider,
                model,
                ..capabilities
            };
            assert!(
                session
                    .set_thinking_level(unauthorized, "high", |_, _, _| panic!(
                        "wrong capabilities"
                    ))
                    .await
                    .is_err()
            );
            assert!(
                session
                    .set_thinking_level(capabilities, "high", |_, _, level| {
                        Ok(thinking_client(provider, model, level))
                    })
                    .await
                    .is_err()
            );
        }
        assert!(
            session
                .set_thinking_level(capabilities, "high", |provider, model, _| {
                    Ok(thinking_client(provider, model, "low"))
                })
                .await
                .is_err()
        );
        assert_eq!(session.thinking_level().unwrap(), "off");
        assert_eq!(session.journal().unwrap().records().len(), before);
        assert_eq!(session.model_provider().unwrap(), Some("fixture"));

        let holder = session.session.clone();
        let guard = holder.lock().await;
        let read_error = session.thinking_level().unwrap_err();
        assert!(read_error.to_string().contains("journal is in use"));
        let error = session
            .cycle_thinking_level(capabilities, |_, _, _| panic!("busy"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("journal is in use"));
        drop(guard);
        session.close().await.unwrap();
        let read_error = session.thinking_level().unwrap_err();
        assert!(read_error.to_string().contains("session is closed"));
        let error = session
            .set_thinking_level(capabilities, "high", |_, _, _| panic!("closed"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("session is closed"));
    }

    #[tokio::test]
    async fn sdk_thinking_level_history_keeps_distinct_clients_through_checkout_fork_and_load() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("thinking.jsonl");
        let fork_path = root.path().join("fork.jsonl");
        let registry = Registry::default();
        let builder = || {
            SessionBuilder::new(Arc::new(ProviderBranchModel("initial")), "shared")
                .provider("fixture")
                .unwrap()
        };
        let mut session = builder().registry(registry.clone()).open(&path).unwrap();
        assert_eq!(session.thinking_level().unwrap(), "off");
        let capabilities = thinking_capabilities(&["off", "high", "low"]);
        let mut targets = Vec::new();
        let mut bindings = std::collections::BTreeMap::new();
        for (level, reply, reauthorized_reply) in [
            ("low", "old-low", "reauthorized-old-low"),
            ("high", "high", "reauthorized-high"),
            ("low", "new-low", "reauthorized-new-low"),
        ] {
            session
                .set_thinking_level(capabilities, level, |provider, model, level| {
                    Ok(ThinkingLevelBinding {
                        client: Arc::new(ProviderBranchModel(reply)),
                        ..thinking_client(provider, model, level)
                    })
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session.thinking_level().unwrap(), level);
            let journal = session.journal().unwrap();
            let target = journal.head();
            let binding_id = journal.model_binding_id_at(target).unwrap();
            assert!(
                bindings
                    .insert(binding_id, (level, reauthorized_reply))
                    .is_none()
            );
            targets.push(target);
        }
        assert_eq!(session.prompt("latest").await.unwrap(), "new-low");
        session.checkout(targets[0]).unwrap();
        let checkout_id = {
            let journal = session.journal().unwrap();
            let checkout = journal.records().last().unwrap();
            assert!(
                matches!(checkout.event, crate::Event::Checkout { target } if target == targets[0])
            );
            let previous_id = journal
                .model_binding_id_at(checkout.parent.unwrap())
                .unwrap();
            let destination_id = journal.model_binding_id_at(targets[0]).unwrap();
            assert_ne!(previous_id, destination_id);
            assert_eq!(
                journal.model_binding_id_at(checkout.id),
                Some(destination_id)
            );
            checkout.id
        };
        assert_eq!(session.prompt("checkout").await.unwrap(), "old-low");
        let mut fork = session.fork_to(targets[1], &fork_path).unwrap();
        assert_eq!(fork.thinking_level().unwrap(), "high");
        assert_eq!(session.thinking_level().unwrap(), "low");
        {
            let journal = fork.journal().unwrap();
            let binding_id = journal.model_binding_id_at(journal.head()).unwrap();
            assert_eq!(bindings[&binding_id], ("high", "reauthorized-high"));
        }
        assert_eq!(fork.prompt("fork").await.unwrap(), "high");
        fork.checkout(targets[0]).unwrap();
        assert_eq!(fork.thinking_level().unwrap(), "low");
        assert_eq!(fork.prompt("fork history").await.unwrap(), "old-low");
        fork.close().await.unwrap();
        drop(fork);
        session.close().await.unwrap();
        drop(session);

        let mut unresolved = builder().open(&path).unwrap();
        assert!(unresolved.thinking_level().is_err());
        assert!(unresolved.prompt("missing exact client").await.is_err());
        drop(unresolved);
        let mut reopened = builder()
            .registry(registry)
            .cycled_model_resolver_with_id(move |id, provider, model, level| {
                let (bound_level, reply) = bindings[&id];
                assert_eq!((provider, model, level), ("fixture", "shared", bound_level));
                Ok(Some(Arc::new(ProviderBranchModel(reply))))
            })
            .open(&path)
            .unwrap();
        {
            let journal = reopened.journal().unwrap();
            assert_eq!(
                journal.model_binding_id_at(checkout_id),
                journal.model_binding_id_at(targets[0])
            );
        }
        assert_eq!(reopened.thinking_level().unwrap(), "low");
        assert_eq!(
            reopened.prompt("reopened old low").await.unwrap(),
            "reauthorized-old-low"
        );
        reopened.checkout(targets[2]).unwrap();
        assert_eq!(
            reopened.prompt("reopened new low").await.unwrap(),
            "reauthorized-new-low"
        );
    }

    #[tokio::test]
    async fn sdk_thinking_level_checks_the_logical_model_during_handoff() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("temporary"), "shared", Some("off"))
            .unwrap();
        let temporary = journal.head();
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("fixture"), "shared", Some("high"))
            .unwrap();
        let selected = journal.head();
        journal
            .append(crate::Event::TreeTriggerHandoff {
                run_id: Uuid::new_v4(),
                return_to: selected,
            })
            .unwrap();
        journal.checkout(temporary).unwrap();
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "shared")
            .provider("fixture")
            .unwrap()
            .build(journal)
            .unwrap();
        let read_error = session.thinking_level().unwrap_err();
        assert!(read_error.to_string().contains("restoring a branch"));
        let capabilities = thinking_capabilities(&["off", "high", "low"]);
        let wrong = ThinkingLevelCapabilities {
            provider: "temporary",
            ..capabilities
        };
        assert!(
            session
                .cycle_thinking_level(wrong, |_, _, _| panic!("temporary model"))
                .await
                .is_err()
        );
        assert_eq!(
            session
                .set_thinking_level(capabilities, "high", |_, _, _| panic!("already effective"))
                .await
                .unwrap(),
            None
        );
        assert!(
            session
                .journal()
                .unwrap()
                .pending_tree_trigger_handoff()
                .is_some()
        );
        let changed = session
            .cycle_thinking_level(capabilities, |provider, model, level| {
                assert_eq!(level, "low");
                Ok(thinking_client(provider, model, level))
            })
            .await
            .unwrap();
        assert_eq!(changed.as_deref(), Some("low"));
        assert_eq!(session.model_provider().unwrap(), Some("fixture"));
        assert_eq!(session.thinking_level().unwrap(), "low");
        let journal = session.journal().unwrap();
        assert!(journal.pending_tree_trigger_handoff().is_none());
        assert!(journal.branch().iter().any(|record| record.id == selected));
        assert!(!journal.branch().iter().any(|record| record.id == temporary));
    }

    struct AbortThinkingStartup(Arc<tokio::sync::Notify>);

    #[async_trait::async_trait]
    impl Extension for AbortThinkingStartup {
        fn id(&self) -> &str {
            "abort-thinking-startup"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                self.0.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn sdk_thinking_level_abort_during_startup_preserves_selection() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "shared")
            .provider("fixture")
            .unwrap()
            .extension(Arc::new(AbortThinkingStartup(entered.clone())))
            .unwrap()
            .extension(Arc::new(SelectionHook(observed.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let capabilities = thinking_capabilities(&["off", "high"]);
        let before = session.journal().unwrap().head();
        let (result, ()) = tokio::join!(
            session.set_thinking_level(capabilities, "high", |provider, model, level| {
                Ok(thinking_client(provider, model, level))
            }),
            async {
                entered.notified().await;
                control.abort();
            }
        );
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(session.journal().unwrap().head(), before);
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(
            session
                .set_thinking_level(capabilities, "high", |provider, model, level| {
                    Ok(thinking_client(provider, model, level))
                })
                .await
                .unwrap()
                .as_deref(),
            Some("high")
        );
        assert_eq!(observed.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn sdk_model_cycle_filters_scopes_and_commits_effective_level_before_hooks() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .extension(Arc::new(SelectionHook(observed.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let available = [
            cycle_entry("b", "shared", Some("low")),
            cycle_entry("unlisted", "shared", None),
            cycle_entry("a", "shared", None),
            cycle_entry("c", "other", None),
        ];
        let scope = [
            cycle_entry("missing", "shared", None),
            cycle_entry("c", "other", None),
            cycle_entry("a", "shared", None),
            cycle_entry("b", "shared", Some("xhigh")),
            cycle_entry("b", "shared", Some("off")),
        ];
        let before = session.journal().unwrap().records().len();
        let result = session
            .cycle_model(
                ModelCycleDirection::Forward,
                &available,
                &scope,
                Some("medium"),
                |provider, model, requested| {
                    assert_eq!((provider, model, requested), ("b", "shared", "xhigh"));
                    Ok((Arc::new(ProviderBranchModel("b")), "high".into()))
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result,
            ModelCycleResult {
                provider: "b".into(),
                model: "shared".into(),
                thinking: "high".into(),
                is_scoped: true,
            }
        );
        assert_eq!(session.model_provider().unwrap(), Some("b"));
        {
            let journal = session.journal().unwrap();
            assert!(matches!(&journal.records()[before..], [record]
                if matches!(&record.event, crate::Event::ModelSelected { provider: Some(provider), model, thinking: Some(level) }
                    if provider == "b" && model == "shared" && level == "high")));
        }
        {
            let hooks = observed.lock().unwrap();
            assert!(matches!(hooks.as_slice(), [
                crate::LifecycleEvent::ThinkingLevelSelect { level, previous_level },
                crate::LifecycleEvent::ModelSelect { model, previous_model: Some(previous), source: crate::ModelSelectSource::Cycle },
            ] if level == "high" && previous_level == "off"
                && model["provider"] == "b" && previous["provider"] == "a"
                && model["id"] == "shared" && previous["id"] == "shared"));
        }
        assert_eq!(session.prompt("which client?").await.unwrap(), "b");
        for (direction, expected) in [
            (ModelCycleDirection::Forward, "c"),
            (ModelCycleDirection::Backward, "b"),
            (ModelCycleDirection::Backward, "a"),
            (ModelCycleDirection::Backward, "c"),
        ] {
            let result = session
                .cycle_model(
                    direction,
                    &available,
                    &scope,
                    None,
                    |provider, _, requested| {
                        assert_eq!(provider, expected);
                        Ok((Arc::new(WaitingModel), requested.into()))
                    },
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.provider, expected);
        }
    }

    #[tokio::test]
    async fn sdk_model_cycle_preserves_historical_clients_across_fork_checkout_and_reopen() {
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a-default")), "shared")
            .provider("a")
            .unwrap()
            .in_memory()
            .unwrap();
        let available = [
            cycle_entry("a", "shared", None),
            cycle_entry("b", "shared", None),
        ];
        let mut high = 0;
        for (provider, level, reply) in [
            ("a", "high", "a-high"),
            ("b", "off", "b-off"),
            ("a", "low", "a-low"),
        ] {
            if level == "high" {
                // Start from another provider so cycling chooses the first a binding.
                session
                    .set_provider_model(Arc::new(ProviderBranchModel("b-default")), "b", "shared")
                    .unwrap();
            }
            let result = session
                .cycle_model(
                    ModelCycleDirection::Forward,
                    &available,
                    &[],
                    Some(level),
                    |actual_provider, id, requested| {
                        assert_eq!(
                            (actual_provider, id, requested),
                            (provider, "shared", level)
                        );
                        Ok((Arc::new(ProviderBranchModel(reply)), requested.into()))
                    },
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.thinking, level);
            if level == "high" {
                high = session.journal().unwrap().head();
            }
        }
        let low = session.journal().unwrap().head();
        assert_eq!(session.prompt("current").await.unwrap(), "a-low");
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("fork.jsonl");
        let mut fork = session.fork_to(high, &path).unwrap();
        assert_eq!(fork.model_provider().unwrap(), Some("a"));
        assert_eq!(
            fork.journal().unwrap().model_selection(),
            Some(("shared".into(), Some("high".into())))
        );
        assert_eq!(fork.prompt("fork").await.unwrap(), "a-high");
        fork.close().await.unwrap();
        drop(fork);

        let mut unresolved =
            SessionBuilder::new(Arc::new(ProviderBranchModel("a-wrong")), "shared")
                .provider("a")
                .unwrap()
                .historical_model_resolver(Arc::new(|_: &str, _: &str| {
                    panic!("identity-only resolver must not resolve a cycle binding")
                }))
                .open(&path)
                .unwrap();
        assert!(unresolved.model_provider().is_err());
        let before = unresolved.journal().unwrap().records().len();
        assert!(unresolved.prompt("unresolved").await.is_err());
        assert_eq!(unresolved.journal().unwrap().records().len(), before);
        drop(unresolved);

        let mut reopened = SessionBuilder::new(Arc::new(ProviderBranchModel("a-wrong")), "shared")
            .provider("a")
            .unwrap()
            .cycled_model_resolver(|provider, model, level| {
                assert_eq!((provider, model, level), ("a", "shared", "high"));
                Ok(Some(Arc::new(ProviderBranchModel("a-high-restored"))))
            })
            .open(&path)
            .unwrap();
        assert_eq!(reopened.model_provider().unwrap(), Some("a"));
        assert_eq!(
            reopened
                .journal()
                .unwrap()
                .model_selection()
                .unwrap()
                .1
                .as_deref(),
            Some("high")
        );
        assert_eq!(
            reopened.prompt("reopened").await.unwrap(),
            "a-high-restored"
        );
        reopened
            .set_provider_model(Arc::new(ProviderBranchModel("a-manual")), "a", "shared")
            .unwrap();
        assert_eq!(
            reopened.journal().unwrap().model_selection().unwrap().1,
            None
        );
        assert_eq!(reopened.prompt("manual setter").await.unwrap(), "a-manual");

        session
            .navigate_tree(
                high,
                crate::TreeNavigationOptions {
                    summary: None,
                    replace_instructions: false,
                    label: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(session.prompt("tree").await.unwrap(), "a-high");
        session.checkout(low).unwrap();
        assert_eq!(session.prompt("latest selection").await.unwrap(), "a-low");
        session.checkout(high).unwrap();
        assert_eq!(session.model_provider().unwrap(), Some("a"));
        assert_eq!(
            session
                .journal()
                .unwrap()
                .model_selection()
                .unwrap()
                .1
                .as_deref(),
            Some("high")
        );
        assert_eq!(session.prompt("checked out").await.unwrap(), "a-high");
        session.checkout(1).unwrap();
        assert_eq!(
            session
                .journal()
                .unwrap()
                .model_selection()
                .unwrap()
                .1
                .as_deref(),
            Some("high")
        );
        assert_eq!(
            session.prompt("inherited selection").await.unwrap(),
            "a-high"
        );
    }

    #[tokio::test]
    async fn sdk_model_cycle_reopen_reauthorizes_bindings_in_a_reused_registry() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let registry = Registry::default();
        let builder = || {
            SessionBuilder::new(Arc::new(ProviderBranchModel("generic")), "shared")
                .provider("a")
                .unwrap()
                .registry(registry.clone())
        };
        let mut original = builder().open(&path).unwrap();
        let available = [
            cycle_entry("b", "shared", Some("high")),
            cycle_entry("a", "shared", Some("low")),
        ];
        for _ in 0..2 {
            original
                .cycle_model(
                    ModelCycleDirection::Forward,
                    &available,
                    &[],
                    None,
                    |_, _, level| Ok((Arc::new(ProviderBranchModel("stale")), level.into())),
                )
                .await
                .unwrap()
                .unwrap();
        }
        let (session_id, current, historical, historical_target) = {
            let journal = original.journal().unwrap();
            let target = journal
                .records()
                .iter()
                .find(|record| {
                    journal
                        .record_metadata(record.id)
                        .is_some_and(|metadata| metadata["sdkCycleThinking"] == "high")
                })
                .unwrap()
                .id;
            (
                journal.session_id(),
                journal.cycled_model_at(journal.head()).unwrap().unwrap(),
                journal.cycled_model_at(target).unwrap().unwrap(),
                target,
            )
        };
        original.close().await.unwrap();
        drop(original);
        // Seed stale host registrations explicitly. Closing a session may clear
        // its clients before a new owner opens the same journal.
        let seed_stale = |selections: &[&CycledModelSelection]| {
            registry.remove_session_branch_models(session_id);
            for selection in selections {
                registry
                    .commit_cycled_model(
                        session_id,
                        selection,
                        Arc::new(ProviderBranchModel("stale")),
                        false,
                        || Ok(()),
                    )
                    .unwrap();
            }
        };
        seed_stale(&[&current, &historical]);

        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let mut authorized = builder()
            .cycled_model_resolver(move |provider, model, level| {
                seen.lock().unwrap().push((
                    provider.to_owned(),
                    model.to_owned(),
                    level.to_owned(),
                ));
                Ok(Some(Arc::new(ProviderBranchModel("authorized"))))
            })
            .open(&path)
            .unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            [("a".into(), "shared".into(), "low".into())]
        );
        assert_eq!(authorized.prompt("current").await.unwrap(), "authorized");
        let head = authorized.journal().unwrap().head();
        let mut fork = authorized
            .fork_to(head, directory.path().join("fork.jsonl"))
            .unwrap();
        assert_eq!(fork.prompt("fork").await.unwrap(), "authorized");
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert!(registry.cycled_model(session_id, &historical).is_none());
        authorized.checkout(historical_target).unwrap();
        assert_eq!(
            calls.lock().unwrap()[1],
            ("b".into(), "shared".into(), "high".into())
        );
        assert_eq!(authorized.prompt("historical").await.unwrap(), "authorized");
        authorized.close().await.unwrap();
        drop(authorized);
        seed_stale(&[&historical]);

        let denied = Arc::new(AtomicUsize::new(0));
        let observed = denied.clone();
        let mut refused = builder()
            .cycled_model_resolver(move |provider, model, level| {
                assert_eq!((provider, model, level), ("b", "shared", "high"));
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .open(&path)
            .unwrap();
        assert_eq!(denied.load(Ordering::SeqCst), 1);
        assert!(registry.cycled_model(session_id, &historical).is_none());
        assert!(refused.model_provider().is_err());
        let before = refused.journal().unwrap().head();
        assert!(refused.prompt("denied").await.is_err());
        assert_eq!(refused.journal().unwrap().head(), before);
    }

    #[test]
    fn sdk_model_cycle_reopen_honors_revocation_inside_resolver() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Session::open(&path).unwrap();
        let selection = CycledModelSelection {
            id: Uuid::new_v4(),
            provider: "provider".into(),
            model: "shared".into(),
            thinking: "high".into(),
        };
        journal.select_cycled_model(&selection, false).unwrap();
        let session_id = journal.session_id();
        drop(journal);

        let registry = Registry::default();
        let stale = Arc::new(ProviderBranchModel("stale"));
        registry
            .register_session_provider_model(session_id, "provider", "shared", stale.clone())
            .unwrap();
        registry
            .commit_cycled_model(session_id, &selection, stale, false, || Ok(()))
            .unwrap();
        let resolver_registry = registry.clone();
        let result = SessionBuilder::new(Arc::new(ProviderBranchModel("generic")), "shared")
            .provider("provider")
            .unwrap()
            .registry(registry.clone())
            .cycled_model_resolver(move |provider, model, level| {
                assert_eq!((provider, model, level), ("provider", "shared", "high"));
                resolver_registry.remove_session_branch_models(session_id);
                assert!(
                    resolver_registry
                        .register_session_provider_model(
                            session_id,
                            provider,
                            model,
                            Arc::new(ProviderBranchModel("racing"))
                        )
                        .is_err()
                );
                Ok(Some(Arc::new(ProviderBranchModel(
                    "authorized before revocation",
                ))))
            })
            .open(&path);
        assert!(
            matches!(result, Err(Error::Config(message)) if message.contains("revoked during open"))
        );
        assert!(
            registry
                .provider_branch_config(session_id, "provider", "shared")
                .is_none()
        );
        assert!(registry.cycled_model(session_id, &selection).is_none());
    }

    #[tokio::test]
    async fn sdk_model_cycle_reopen_authorizes_pending_tree_handoff_atomically() {
        for outcome in [
            "resolver error",
            "refused",
            "revoked before start",
            "authorized",
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Session::open(&path).unwrap();
            let origin = CycledModelSelection {
                id: Uuid::new_v4(),
                provider: "provider".into(),
                model: "shared".into(),
                thinking: "high".into(),
            };
            let selected = CycledModelSelection {
                id: Uuid::new_v4(),
                ..origin.clone()
            };
            journal.select_cycled_model(&origin, false).unwrap();
            let id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "tree-trigger".into(),
                content: crate::ContextContent::Text("pending trigger".into()),
                display: true,
                details: None,
            };
            journal
                .append(crate::Event::TreeMessageQueued {
                    input: crate::QueuedCustomMessage {
                        id,
                        message: message.clone(),
                        delivery: crate::CustomMessageDelivery::TriggerTurn,
                    },
                })
                .unwrap();
            journal.set_run_id(Some(id));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: None,
                })
                .unwrap();
            journal
                .append(crate::Event::CustomMessageDelivered { id, message })
                .unwrap();
            journal.set_run_id(None);
            journal.checkout(1).unwrap();
            journal.select_cycled_model(&selected, true).unwrap();
            let return_to = journal.head();
            journal
                .begin_tree_trigger_handoff(id, None, |_| Ok(()))
                .unwrap()
                .unwrap();
            let session_id = journal.session_id();
            drop(journal);

            let registry = Registry::default();
            let stale: Arc<dyn Model> = Arc::new(ProviderBranchModel("stale"));
            registry
                .register_session_provider_model(session_id, "provider", "shared", stale.clone())
                .unwrap();
            for selection in [&selected, &origin] {
                registry
                    .commit_cycled_model(session_id, selection, stale.clone(), false, || Ok(()))
                    .unwrap();
            }
            let calls = Arc::new(Mutex::new(Vec::new()));
            let seen = calls.clone();
            let expected_ids = [selected.id, origin.id];
            let [selected_id, origin_id] = expected_ids;
            let reopened = SessionBuilder::new(Arc::new(ProviderBranchModel("generic")), "shared")
                .provider("provider")
                .unwrap()
                .registry(registry.clone())
                .cycled_model_resolver_with_id(move |binding_id, provider, model, level| {
                    assert_eq!((provider, model, level), ("provider", "shared", "high"));
                    seen.lock().unwrap().push(binding_id);
                    if binding_id == selected_id {
                        return Ok(Some(Arc::new(ProviderBranchModel("selected authorized"))));
                    }
                    assert_eq!(binding_id, origin_id);
                    match outcome {
                        "resolver error" => Err(Error::Config("origin resolver failed".into())),
                        "refused" => Ok(None),
                        _ => Ok(Some(Arc::new(ProviderBranchModel("origin authorized")))),
                    }
                })
                .open(&path);
            assert_eq!(*calls.lock().unwrap(), expected_ids);

            if outcome == "resolver error" {
                assert!(
                    matches!(reopened, Err(Error::Config(message)) if message == "origin resolver failed")
                );
                let (named, _) = registry
                    .provider_branch_config(session_id, "provider", "shared")
                    .unwrap();
                assert!(Arc::ptr_eq(&named, &stale));
                for selection in [&selected, &origin] {
                    assert!(Arc::ptr_eq(
                        &registry.cycled_model(session_id, selection).unwrap(),
                        &stale
                    ));
                }
                continue;
            }

            let mut session = reopened.unwrap();
            assert_eq!(session.journal().unwrap().head(), return_to);
            if outcome == "revoked before start" {
                let client = registry.cycled_model(session_id, &selected).unwrap();
                registry.remove_session_branch_models(session_id);
                registry
                    .commit_cycled_model(session_id, &selected, client, false, || Ok(()))
                    .unwrap();
            }
            let started = session.start().await;
            if outcome != "authorized" {
                assert_eq!(*calls.lock().unwrap(), expected_ids);
                assert!(started.is_err());
                let journal = session.journal().unwrap();
                assert_eq!(journal.head(), return_to);
                assert_eq!(journal.pending_custom_trigger(), Some(id));
                assert!(journal.pending_tree_trigger_handoff().is_none());
                assert!(
                    !journal
                        .records()
                        .iter()
                        .any(|record| matches!(record.event, crate::Event::ModelRequested { .. }))
                );
                continue;
            }

            started.unwrap();
            let answer = session.prompt("selected prompt").await.unwrap();
            assert_eq!(answer, "selected authorized");
            assert_eq!(*calls.lock().unwrap(), expected_ids);
            let journal = session.journal().unwrap();
            assert!(journal.pending_custom_trigger().is_none());
            assert!(journal.pending_tree_trigger_handoff().is_none());
            assert!(
                journal
                    .path(journal.head())
                    .iter()
                    .any(|record| record.id == return_to)
            );
            assert!(journal.records().iter().any(|record| {
                record.run_id == Some(id)
                    && matches!(&record.event,
                    crate::Event::Assistant { content, .. } if content == "origin authorized")
            }));
        }
    }

    #[tokio::test]
    async fn sdk_model_cycle_reopen_rejects_invalid_markers_and_preserves_ordinary_history() {
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let binding = Uuid::new_v4();
        for (index, metadata) in [
            json!({"sdkCycleBinding": binding}),
            json!({"sdkCycleThinking": "high"}),
            json!({"sdkThinkingOnly": true}),
            json!({"sdkCycleBinding": "broken", "sdkCycleThinking": "high"}),
            json!({"sdkCycleBinding": Uuid::nil(), "sdkCycleThinking": "high"}),
            json!({"sdkCycleBinding": binding, "sdkCycleThinking": null}),
            json!({"sdkCycleBinding": binding, "sdkCycleThinking": " "}),
            json!({"sdkCycleBinding": binding, "sdkCycleThinking": "low"}),
            json!({"sdkCycleBinding": binding, "sdkCycleThinking": "high", "sdkThinkingOnly": "true"}),
        ].into_iter().enumerate() {
            let path = directory.path().join(format!("corrupt-{index}.jsonl"));
            let mut journal = Session::open(&path).unwrap();
            let invalid = journal.append_with_record_metadata(crate::Event::ModelSelected {
                provider: Some("historical".into()),
                model: "shared".into(),
                thinking: Some("high".into()),
            }, metadata).unwrap().id;
            assert!(journal.model_binding_id_at(invalid).is_none());
            drop(journal);
            let builder = || SessionBuilder::new(Arc::new(ProviderBranchModel("legacy")), "shared")
                .historical_model_resolver(Arc::new(|_: &str, _: &str| panic!("legacy fallback")))
                .cycled_model_resolver(|_, _, _| panic!("malformed binding reached resolver"));
            let original = std::fs::read(&path).unwrap();
            assert!(matches!(builder().open(&path), Err(Error::Session(message)) if message.contains("invalid SDK cycle binding")));
            assert_eq!(std::fs::read(&path).unwrap(), original);

            let mut journal = Session::open(&path).unwrap();
            journal.append_with_record_metadata(crate::Event::ModelSelected {
                provider: None,
                model: "shared".into(),
                thinking: Some("low".into()),
            }, json!({"unrelatedHistory": true})).unwrap();
            drop(journal);
            let mut legacy = builder().open(&path).unwrap();
            assert!(matches!(legacy.checkout(invalid), Err(Error::Session(message)) if message.contains("invalid SDK cycle binding")));
            assert_eq!(legacy.model_provider().unwrap(), None);
            assert_eq!(legacy.thinking_level().unwrap(), "low");
            assert_eq!(legacy.prompt("ordinary history").await.unwrap(), "legacy");
        }

        let path = directory.path().join("thinking-only.jsonl");
        let mut journal = Session::open(&path).unwrap();
        journal.append_with_record_metadata(crate::Event::ModelSelected {
            provider: Some("historical".into()),
            model: "shared".into(),
            thinking: Some("high".into()),
        }, json!({"sdkCycleBinding": binding, "sdkCycleThinking": "high", "sdkThinkingOnly": true})).unwrap();
        drop(journal);
        let mut reopened = SessionBuilder::new(Arc::new(ProviderBranchModel("generic")), "shared")
            .cycled_model_resolver(|provider, model, level| {
                assert_eq!((provider, model, level), ("historical", "shared", "high"));
                Ok(Some(Arc::new(ProviderBranchModel("thinking-only"))))
            })
            .open(&path)
            .unwrap();
        assert_eq!(
            reopened.prompt("thinking-only marker").await.unwrap(),
            "thinking-only"
        );
    }

    #[tokio::test]
    async fn sdk_model_cycle_available_order_and_absent_current() {
        use ModelCycleDirection::{Backward, Forward};
        let available = [
            cycle_entry("z", "shared", None),
            cycle_entry("a", "shared", None),
        ];
        for (current, order, direction, expected) in [
            (Some("absent"), &available[..], Forward, "z"),
            (None, &available[..], Backward, "a"),
            (Some("a"), &available[..], Forward, "z"),
            (Some("z"), &available[..], Backward, "a"),
            (Some("a"), &available[..1], Forward, "z"),
            (Some("z"), &available[1..], Backward, "a"),
        ] {
            let builder = SessionBuilder::new(Arc::new(WaitingModel), "shared");
            let mut session = match current {
                Some(provider) => builder.provider(provider).unwrap(),
                None => builder,
            }
            .in_memory()
            .unwrap();
            let result = session
                .cycle_model(direction, order, &[], None, |provider, id, level| {
                    assert_eq!((provider, id, level), (expected, "shared", "off"));
                    Ok((Arc::new(WaitingModel), level.into()))
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.provider, expected);
            assert!(!result.is_scoped);
        }
    }

    #[tokio::test]
    async fn sdk_model_cycle_noops_have_no_side_effects() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .extension(Arc::new(ReplacementStartupHook(observed.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let before = session.journal().unwrap().records().len();
        let available = [
            cycle_entry("a", "shared", None),
            cycle_entry("b", "other", None),
        ];
        let unavailable = [
            cycle_entry("A", "shared", None),
            cycle_entry("missing", "other", None),
        ];
        for (list, scope) in [
            (&[][..], &[][..]),
            (&available[..1], &[][..]),
            (&available[..], &unavailable[..]),
            (&available[..], &available[..1]),
        ] {
            for direction in [ModelCycleDirection::Forward, ModelCycleDirection::Backward] {
                let result = session
                    .cycle_model(direction, list, scope, None, |_, _, _| {
                        panic!("no-op must not bind a client")
                    })
                    .await
                    .unwrap();
                assert_eq!(result, None);
            }
        }
        assert_eq!(session.journal().unwrap().records().len(), before);
        assert_eq!(session.model_provider().unwrap(), Some("a"));
        assert!(observed.lock().unwrap().is_empty());
        session.start().await.unwrap();
        assert!(matches!(
            observed.lock().unwrap().as_slice(),
            [crate::LifecycleEvent::SessionStart { .. }]
        ));
    }

    #[tokio::test]
    async fn sdk_model_cycle_thinking_precedence() {
        for (scoped, per_model, global, current, expected) in [
            (
                Some("minimal"),
                Some("low"),
                Some("medium"),
                Some("high"),
                "minimal",
            ),
            (None, Some("low"), Some("medium"), Some("high"), "low"),
            (None, None, Some("medium"), Some("high"), "medium"),
            (None, None, None, Some("high"), "high"),
            (None, None, None, None, "off"),
        ] {
            let mut session = SessionBuilder::new(Arc::new(WaitingModel), "old")
                .in_memory()
                .unwrap();
            session
                .journal()
                .unwrap()
                .select_model("old", current)
                .unwrap();
            let scope = [cycle_entry("provider", "new", scoped)];
            let available = [cycle_entry("provider", "new", per_model)];
            let result = session
                .cycle_model(
                    ModelCycleDirection::Forward,
                    &available,
                    &scope,
                    global,
                    |_, _, level| {
                        assert_eq!(level, expected);
                        Ok((Arc::new(WaitingModel), level.into()))
                    },
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.thinking, expected);
        }
    }

    #[tokio::test]
    async fn sdk_model_cycle_recovers_missing_client_with_one_selection_before_startup() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", Some("high"))
            .unwrap();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "default")
            .extension(Arc::new(ReplacementStartupHook(observed.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        let before = session.journal().unwrap().records().len();
        assert!(session.model_provider().is_err());
        let available = [cycle_entry("authorized", "shared", Some("low"))];
        session
            .cycle_model(
                ModelCycleDirection::Forward,
                &available,
                &[],
                None,
                |_, _, level| Ok((Arc::new(ProviderBranchModel("authorized")), level.into())),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.model_provider().unwrap(), Some("authorized"));
        let journal = session.journal().unwrap();
        let records = &journal.records()[before..];
        assert!(
            matches!(&records[0].event, crate::Event::ModelSelected { provider: Some(provider), thinking: Some(level), .. }
            if provider == "authorized" && level == "low")
        );
        assert_eq!(
            records
                .iter()
                .filter(|record| matches!(record.event, crate::Event::ModelSelected { .. }))
                .count(),
            1
        );
        assert!(records.iter().any(|record| matches!(&record.event, crate::Event::ModelRequested { model, .. } if model == "shared")));
        let hooks = observed.lock().unwrap();
        assert!(matches!(hooks.as_slice(), [
            crate::LifecycleEvent::SessionStart { .. },
            crate::LifecycleEvent::ThinkingLevelSelect { previous_level, level },
            crate::LifecycleEvent::ModelSelect { model, previous_model: Some(previous), source: crate::ModelSelectSource::Cycle },
        ] if previous_level == "high" && level == "low"
            && previous["provider"] == "historical" && model["provider"] == "authorized"));
    }

    #[tokio::test]
    async fn sdk_model_cycle_uses_the_logical_selection_during_handoff_recovery() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("temporary"), "shared", None)
            .unwrap();
        let temporary = journal.head();
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("selected"), "shared", Some("high"))
            .unwrap();
        let selected = journal.head();
        journal
            .append(crate::Event::TreeTriggerHandoff {
                run_id: Uuid::new_v4(),
                return_to: selected,
            })
            .unwrap();
        journal.checkout(temporary).unwrap();
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "shared")
            .provider("selected")
            .unwrap()
            .build(journal)
            .unwrap();
        let order = [
            cycle_entry("replacement", "shared", None),
            cycle_entry("temporary", "shared", None),
            cycle_entry("selected", "shared", None),
        ];
        assert!(
            session
                .cycle_model(
                    ModelCycleDirection::Forward,
                    &order[2..],
                    &[],
                    None,
                    |_, _, _| panic!("the lone model is already logically selected"),
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            session
                .journal()
                .unwrap()
                .pending_tree_trigger_handoff()
                .is_some()
        );
        let result = session
            .cycle_model(
                ModelCycleDirection::Forward,
                &order,
                &[],
                None,
                |provider, _, level| {
                    assert_eq!((provider, level), ("replacement", "high"));
                    Ok((Arc::new(WaitingModel), level.into()))
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.provider, "replacement");
        assert!(
            session
                .journal()
                .unwrap()
                .pending_tree_trigger_handoff()
                .is_none()
        );
    }

    struct FailedCycleStore(SeededStore);

    impl crate::SessionStore for FailedCycleStore {
        fn load(&mut self) -> Result<Vec<Record>> {
            self.0.load()
        }
        fn append(&mut self, record: &Record) -> Result<()> {
            self.0.append(record)
        }
        fn supports_record_metadata(&self) -> bool {
            true
        }
        fn append_with_metadata(
            &mut self,
            record: &Record,
            metadata: Option<&serde_json::Value>,
        ) -> Result<()> {
            assert!(metadata.is_some());
            self.0.append(record)
        }
    }

    #[tokio::test]
    async fn sdk_model_cycle_failed_append_does_not_install_the_client_or_emit_hooks() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let journal = Session::with_store(FailedCycleStore(SeededStore {
            records: Arc::new(Mutex::new(original.records().to_vec())),
            writes: Arc::new(AtomicUsize::new(0)),
            fail_on: 1,
        }))
        .unwrap();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("old")), "shared")
            .provider("old")
            .unwrap()
            .extension(Arc::new(SelectionHook(observed.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        let available = [cycle_entry("new", "shared", Some("low"))];
        let error = session
            .cycle_model(
                ModelCycleDirection::Forward,
                &available,
                &[],
                None,
                |_, _, level| Ok((Arc::new(ProviderBranchModel("new")), level.into())),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("fixture append failure"));
        assert_eq!(session.model_provider().unwrap(), Some("old"));
        assert!(
            branch_client(&session.registry, session.session_id, Some("new"), "shared").is_none()
        );
        assert!(observed.lock().unwrap().is_empty());
    }

    struct ReplacementStartupHook(Arc<Mutex<Vec<crate::LifecycleEvent>>>);
    #[async_trait::async_trait]
    impl Extension for ReplacementStartupHook {
        fn id(&self) -> &str {
            "replacement-startup"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        fn handles_model_selection(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(
                event,
                crate::LifecycleEvent::SessionStart { .. }
                    | crate::LifecycleEvent::ThinkingLevelSelect { .. }
                    | crate::LifecycleEvent::ModelSelect { .. }
            ) {
                self.0.lock().unwrap().push(event.clone());
            }
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "startup".into(),
                        content: crate::ContextContent::Text("start".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::TriggerTurn,
                )
                .await?;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn explicit_hook_model_replaces_revoked_selection_free_legacy_client() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("old")), "old")
            .extension(Arc::new(ReplacementStartupHook(observed.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        session
            .registry
            .remove_session_branch_models(session.session_id);
        session
            .set_model_with_hooks(
                Arc::new(NamedBranchModel("new")),
                "new",
                serde_json::json!({"id":"new", "provider":"fixture"}),
                None,
            )
            .await
            .unwrap();
        assert_eq!(session.journal().unwrap().model_provider(), Some("fixture"));
        assert_eq!(session.prompt("next").await.unwrap(), "new");
        assert!(
            observed
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, crate::LifecycleEvent::SessionStart { .. }))
        );
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn hook_aware_model_switch_replaces_missing_reopened_model_before_startup_triggers() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let mut original = SessionBuilder::new(Arc::new(NamedBranchModel("model-A")), "model-A")
            .open(&path)
            .unwrap();
        original
            .journal()
            .unwrap()
            .select_model("model-A", Some("high"))
            .unwrap();
        original.prompt("original").await.unwrap();
        original.close().await.unwrap();
        drop(original);

        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut reopened = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
            .extension(Arc::new(ReplacementStartupHook(observed.clone())))
            .unwrap()
            .open(&path)
            .unwrap();
        reopened
            .set_model_with_hooks(
                Arc::new(NamedBranchModel("model-B")),
                "model-B",
                serde_json::json!({"id":"model-B", "provider":"fixture"}),
                Some(serde_json::json!({"id":"model-A", "provider":"fixture"})),
            )
            .await
            .unwrap();
        assert_eq!(reopened.model_name(), "model-B");
        assert_eq!(
            reopened.journal().unwrap().model_provider(),
            Some("fixture")
        );
        assert_eq!(
            reopened.journal().unwrap().model_selection(),
            Some(("model-B".into(), None))
        );
        assert_eq!(
            reopened.journal().unwrap().model_provider(),
            Some("fixture")
        );
        assert!(
            reopened
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(
                    &record.event, crate::Event::ModelRequested { model, .. } if model == "model-B"
                ))
        );
        assert_eq!(reopened.prompt("next").await.unwrap(), "model-B");
        {
            let events = observed.lock().unwrap();
            assert!(matches!(events.as_slice(), [
            crate::LifecycleEvent::SessionStart { .. },
            crate::LifecycleEvent::ThinkingLevelSelect { previous_level, level },
            crate::LifecycleEvent::ModelSelect { model, previous_model: Some(previous), source: crate::ModelSelectSource::Set },
        ] if previous_level == "high" && level == "off" && model["id"] == "model-B" && previous["id"] == "model-A"));
        }
        reopened.close().await.unwrap();
    }

    struct FailingStartupModel(AtomicUsize);
    #[async_trait::async_trait]
    impl Model for FailingStartupModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert_eq!(request.model, "model-B");
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(Error::Model("startup fixture failure".into()));
            }
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("recovered".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }

    #[tokio::test]
    async fn failed_startup_trigger_still_notifies_committed_model_transition() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let mut original = SessionBuilder::new(Arc::new(NamedBranchModel("model-A")), "model-A")
            .open(&path)
            .unwrap();
        original
            .journal()
            .unwrap()
            .select_model("model-A", Some("high"))
            .unwrap();
        original.prompt("original").await.unwrap();
        original.close().await.unwrap();
        drop(original);

        let observed = Arc::new(Mutex::new(Vec::new()));
        let replacement = Arc::new(FailingStartupModel(AtomicUsize::new(0)));
        let mut reopened = SessionBuilder::new(replacement.clone(), "model-B")
            .extension(Arc::new(ReplacementStartupHook(observed.clone())))
            .unwrap()
            .open(&path)
            .unwrap();
        let error = reopened
            .set_model_with_hooks(
                replacement.clone(),
                "model-B",
                serde_json::json!({"id":"model-B", "provider":"fixture"}),
                Some(serde_json::json!({"id":"model-A", "provider":"fixture"})),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("startup fixture failure"));
        assert_eq!(
            reopened.journal().unwrap().model_selection(),
            Some(("model-B".into(), None))
        );
        {
            let events = observed.lock().unwrap();
            assert!(matches!(events.as_slice(), [
                crate::LifecycleEvent::SessionStart { .. },
                crate::LifecycleEvent::ThinkingLevelSelect { previous_level, level },
                crate::LifecycleEvent::ModelSelect { model, previous_model: Some(previous), source: crate::ModelSelectSource::Set },
            ] if previous_level == "high" && level == "off" && model["id"] == "model-B" && previous["id"] == "model-A"));
        }
        reopened
            .set_model_with_hooks(
                replacement,
                "model-B",
                serde_json::json!({"id":"model-B", "provider":"fixture"}),
                None,
            )
            .await
            .unwrap();
        assert_eq!(observed.lock().unwrap().len(), 3);
        assert_eq!(reopened.prompt("next").await.unwrap(), "recovered");
        reopened.close().await.unwrap();
    }

    struct ForkHook(Arc<std::sync::atomic::AtomicBool>);

    #[async_trait::async_trait]
    impl Extension for ForkHook {
        fn id(&self) -> &str {
            "fork-hook"
        }
        fn handles_session_transitions(&self) -> bool {
            true
        }
        async fn before_session_transition(
            &self,
            event: &crate::BeforeSessionTransition,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<bool> {
            assert!(matches!(event, crate::BeforeSessionTransition::Fork { .. }));
            Ok(self.0.load(Ordering::SeqCst))
        }
    }

    #[tokio::test]
    async fn sdk_fork_hook_can_veto_before_creating_a_destination() {
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("fork.jsonl");
        let veto = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .extension(Arc::new(ForkHook(veto.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        session.prompt("selected").await.unwrap();
        let entry_id = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .find(|record| {
                matches!(
                    &record.event, crate::Event::User { content, .. } if content == "selected"
                )
            })
            .unwrap()
            .id;
        let head = session.journal().unwrap().head();
        assert!(matches!(
            session
                .fork_with_hooks(entry_id, crate::ForkPosition::Before, Some(&destination))
                .await,
            Err(Error::Cancelled)
        ));
        assert!(!destination.exists());
        assert_eq!(session.journal().unwrap().head(), head);
        veto.store(false, Ordering::SeqCst);
        let before = session
            .fork_with_hooks(entry_id, crate::ForkPosition::Before, Some(&destination))
            .await
            .unwrap();
        assert_eq!(before.messages().unwrap().len(), 2);
        let at = session
            .fork_with_hooks(entry_id, crate::ForkPosition::At, None)
            .await
            .unwrap();
        assert!(
            matches!(at.messages().unwrap().last(), Some(Message::User { content }) if content == "selected")
        );
    }

    #[async_trait::async_trait]
    impl Extension for NameHook {
        fn id(&self) -> &str {
            "name-hook"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if matches!(
                event,
                crate::LifecycleEvent::SessionStart { .. }
                    | crate::LifecycleEvent::SessionInfoChanged { .. }
                    | crate::LifecycleEvent::SessionShutdown { .. }
            ) {
                self.0.lock().unwrap().push(event.clone());
            }
            Ok(())
        }
    }

    #[test]
    fn sdk_session_metadata_reports_persisted_identity_name_and_path() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.jsonl");
        let fork_path = directory.path().join("fork.jsonl");
        let builder = || SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo");

        let in_memory = builder().in_memory().unwrap();
        assert_eq!(in_memory.session_name().unwrap(), None);
        assert_eq!(in_memory.session_file(), None);
        assert_eq!(in_memory.session_stats().unwrap().session_file, None);

        let mut source = builder().open(&path).unwrap();
        {
            let mut journal = source.journal().unwrap();
            let native_id = journal.session_id();
            journal
                .append(crate::Event::SourceEntry {
                    format: "pi-rs:external-session-id".into(),
                    entry: serde_json::json!({"native_id":native_id,"id":"imported-session"}),
                })
                .unwrap();
        }
        let source_id = source.session_id().unwrap();
        assert_eq!(source_id, "imported-session");
        assert_eq!(source.session_file(), Some(path.as_path()));
        assert_eq!(source.session_name().unwrap(), None);
        source.set_name("  review  ").unwrap();
        let record = {
            let journal = source.journal().unwrap();
            assert!(source.session_name().is_err());
            assert!(source.session_stats().is_err());
            journal.head()
        };
        assert_eq!(source.session_name().unwrap().as_deref(), Some("review"));
        let stats = source.session_stats().unwrap();
        assert_eq!(stats.session_id, source_id);
        assert_ne!(stats.session_id, stats.totals.session_id.to_string());
        assert_eq!(stats.session_file.as_deref(), Some(path.as_path()));
        assert_eq!(stats.totals.session_name.as_deref(), Some("review"));
        let fork = source.fork_to(record, &fork_path).unwrap();
        assert_ne!(fork.session_id().unwrap(), source_id);
        assert_eq!(fork.session_file(), Some(fork_path.as_path()));
        let fork_stats = fork.session_stats().unwrap();
        assert_eq!(
            fork_stats.session_id,
            fork_stats.totals.session_id.to_string()
        );
        assert_ne!(fork_stats.session_id, source_id);
        assert_eq!(
            fork_stats.session_file.as_deref(),
            Some(fork_path.as_path())
        );
        drop(source);

        let mut reopened = builder().open(&path).unwrap();
        assert_eq!(reopened.session_id().unwrap(), source_id);
        assert_eq!(reopened.session_name().unwrap().as_deref(), Some("review"));
        assert_eq!(reopened.session_stats().unwrap(), stats);
        reopened.set_name(" ").unwrap();
        assert_eq!(reopened.session_name().unwrap(), None);
    }

    #[tokio::test]
    async fn sdk_name_updates_emit_committed_metadata_and_invoke_async_hooks() {
        let names = Arc::new(Mutex::new(Vec::new()));
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("session.jsonl");
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .extension(Arc::new(NameHook(names.clone())))
            .unwrap()
            .open(&source)
            .unwrap();
        let mut events = session.subscribe();
        for (input, expected) in [("  設計\nレビュー  ", Some("設計 レビュー")), (" ", None)]
        {
            session.set_name_with_hooks(input).await.unwrap();
            assert_eq!(session.journal().unwrap().name(), expected);
            assert!(
                matches!(events.try_recv().unwrap(), SessionEvent::Record(record)
                if matches!(record.event, crate::Event::SessionInfo { .. }))
            );
            assert!(
                matches!(events.try_recv().unwrap(), SessionEvent::SessionInfoChanged { name }
                if name.as_deref() == expected)
            );
        }
        session.start().await.unwrap();
        let head = session.journal().unwrap().head();
        let mut fork = session
            .fork_to(head, directory.path().join("fork.jsonl"))
            .unwrap();
        fork.prompt("begin fork").await.unwrap();
        fork.close().await.unwrap();
        session.close().await.unwrap();
        use crate::{
            LifecycleEvent as Event, SessionShutdownReason as Stop, SessionStartReason as Start,
        };
        assert!(matches!(names.lock().unwrap().as_slice(), [
            Event::SessionStart { reason: Start::Startup, .. },
            Event::SessionInfoChanged { name: Some(name) },
            Event::SessionInfoChanged { name: None },
            Event::SessionStart { reason: Start::Fork, previous_session_file: Some(previous) },
            Event::SessionShutdown { reason: Stop::Quit, .. },
            Event::SessionShutdown { reason: Stop::Quit, .. },
        ] if name == "設計 レビュー" && previous == &source));
        assert!(session.set_name_with_hooks("closed").await.is_err());
    }

    struct TreeOptionsHook;
    struct BeforeTreeMessages {
        cancel: bool,
        trigger: bool,
    }
    struct PausedBeforeTree {
        ready: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl Extension for PausedBeforeTree {
        fn id(&self) -> &str {
            "paused-before-tree"
        }
        fn handles_tree_navigation(&self) -> bool {
            true
        }
        async fn before_tree_with_host(
            &self,
            _: &crate::TreePreparation,
            _: Option<&crate::ExtensionState>,
            _: &CancellationToken,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::TreeDecision>> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "tree-crash".into(),
                    content: crate::ContextContent::Text("trigger".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            self.ready.notify_one();
            std::future::pending().await
        }
    }
    #[tokio::test]
    async fn before_tree_trigger_survives_interruption_after_acknowledgement() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let hook = Arc::new(PausedBeforeTree {
            ready: tokio::sync::Notify::new(),
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tree-crash.jsonl");
        let mut session =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .extension(hook.clone())
                .unwrap()
                .open(&path)
                .unwrap();
        session.prompt("first").await.unwrap();
        let selected = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .find(|record| matches!(record.event, crate::Event::User { .. }))
            .unwrap()
            .id;
        {
            let future = session.navigate_tree(selected, crate::TreeNavigationOptions::default());
            tokio::pin!(future);
            tokio::select! { _ = &mut future => panic!("tree hook did not pause"), _ = hook.ready.notified() => {} }
        }
        drop(session);
        let mut reopened =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .open(&path)
                .unwrap();
        reopened.start().await.unwrap();
        assert!(
            reopened
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        assert_eq!(requests.lock().unwrap().len(), 2);
        assert_eq!(reopened.journal().unwrap().records().iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "tree-crash")).count(), 1);
        drop(reopened);
        let mut reopened =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .open(&path)
                .unwrap();
        reopened.start().await.unwrap();
        assert_eq!(requests.lock().unwrap().len(), 2);
    }
    #[tokio::test]
    async fn before_tree_trigger_survives_checkout_before_run_creation() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tree-after-checkout.jsonl");
        let mut journal = Session::open(&path).unwrap();
        journal
            .append(crate::Event::User {
                content: "old".into(),
                input_id: None,
            })
            .unwrap();
        let id = Uuid::new_v4();
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id,
                    message: crate::CustomMessage {
                        custom_type: "tree-checkout-crash".into(),
                        content: crate::ContextContent::Text("trigger".into()),
                        display: false,
                        details: None,
                    },
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.checkout(1).unwrap();
        drop(journal);
        let mut reopened =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .open(&path)
                .unwrap();
        reopened.start().await.unwrap();
        assert_eq!(requests.lock().unwrap().len(), 1);
        assert!(
            reopened
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        assert_eq!(
            reopened
                .journal()
                .unwrap()
                .records()
                .iter()
                .filter(|record| matches!(record.event,
            crate::Event::CustomMessageDelivered { id: delivered, .. } if delivered == id))
                .count(),
            1
        );
        drop(reopened);
        let mut reopened =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .open(&path)
                .unwrap();
        reopened.start().await.unwrap();
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn interrupted_tree_trigger_restores_its_branch_after_checkout() {
        for delivered in [false, true] {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("tree-running.jsonl");
            let mut journal = Session::open(&path).unwrap();
            journal
                .append_user_with_images("branch A".into(), vec![], None)
                .unwrap();
            let trigger_id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "tree-running".into(),
                content: crate::ContextContent::Text("trigger".into()),
                display: false,
                details: None,
            };
            journal
                .append(crate::Event::TreeMessageQueued {
                    input: crate::QueuedCustomMessage {
                        id: trigger_id,
                        message: message.clone(),
                        delivery: crate::CustomMessageDelivery::TriggerTurn,
                    },
                })
                .unwrap();
            journal.set_run_id(Some(trigger_id));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: None,
                })
                .unwrap();
            if delivered {
                journal
                    .append(crate::Event::CustomMessageDelivered {
                        id: trigger_id,
                        message,
                    })
                    .unwrap();
            }
            journal.set_run_id(None);
            journal.checkout(1).unwrap();
            journal
                .append_user_with_images("branch B".into(), vec![], None)
                .unwrap();
            let branch_b = journal.head();
            drop(journal);
            let mut reopened =
                SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                    .open(&path)
                    .unwrap();
            reopened.start().await.unwrap();
            assert!(
                reopened
                    .journal()
                    .unwrap()
                    .pending_custom_trigger()
                    .is_none()
            );
            assert_eq!(reopened.journal().unwrap().head(), branch_b);
            assert_eq!(
                reopened
                    .journal()
                    .unwrap()
                    .records()
                    .iter()
                    .filter(|record| matches!(record.event,
                crate::Event::CustomMessageDelivered { id, .. } if id == trigger_id))
                    .count(),
                1
            );
            assert!(reopened.journal().unwrap().conversation_at(branch_b).unwrap().iter().any(|message| matches!(message, Message::User { content } if content == "branch B")));
            {
                let snapshots = requests.lock().unwrap();
                assert_eq!(snapshots.len(), 1);
                assert!(snapshots[0].iter().any(
                    |message| matches!(message, Message::User { content } if content == "branch A")
                ));
                assert!(!snapshots[0].iter().any(
                    |message| matches!(message, Message::User { content } if content == "branch B")
                ));
            }
            drop(reopened);
            let mut again =
                SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                    .open(&path)
                    .unwrap();
            again.start().await.unwrap();
            assert_eq!(requests.lock().unwrap().len(), 1);
            again.prompt("follow up B").await.unwrap();
            let snapshots = requests.lock().unwrap();
            assert!(snapshots[1].iter().any(
                |message| matches!(message, Message::User { content } if content == "branch B")
            ));
            assert!(!snapshots[1].iter().any(
                |message| matches!(message, Message::User { content } if content == "branch A")
            ));
        }
    }
    #[tokio::test]
    async fn automatic_trigger_drain_restores_origin_after_another_run() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let model = TreeCaptureModel(requests.clone());
        let registry = Registry::default();
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let trigger_id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "auto-tree".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        session
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: trigger_id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        session.set_run_id(Some(trigger_id));
        session
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        session
            .append(crate::Event::CustomMessageDelivered {
                id: trigger_id,
                message,
            })
            .unwrap();
        session.set_run_id(None);
        session.checkout(1).unwrap();
        session
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let branch_b = session.head();
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        let answer = agent
            .run_correlated(
                &mut session,
                Uuid::new_v4(),
                Some("new prompt".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(answer, "done");
        assert!(session.pending_custom_trigger().is_none());
        assert_eq!(
            session
                .records()
                .iter()
                .filter(|record| matches!(record.event,
            crate::Event::CustomMessageDelivered { id, .. } if id == trigger_id))
                .count(),
            1
        );
        assert!(
            session.conversation_at(branch_b).unwrap().iter().any(
                |message| matches!(message, Message::User { content } if content == "branch B")
            )
        );
        assert_eq!(requests.lock().unwrap().len(), 2);
        assert!(session.branch().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "new prompt")));
        assert!(!session.branch().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "branch A")));
    }

    struct BranchStateHook(Arc<Mutex<Vec<String>>>);
    #[async_trait::async_trait]
    impl Extension for BranchStateHook {
        fn id(&self) -> &str {
            "branch-state-hook"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            state: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            self.0.lock().unwrap().push(
                state
                    .and_then(|state| state.data.as_str())
                    .unwrap_or("missing")
                    .into(),
            );
            Ok(crate::InputAction::Continue)
        }
    }
    struct BranchModelProbe {
        expected: &'static str,
        names: Arc<Mutex<Vec<String>>>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        waits: AtomicUsize,
    }

    struct NamedBranchModel(&'static str);
    struct ProviderBranchModel(&'static str);
    struct SeededStore {
        records: Arc<Mutex<Vec<crate::Record>>>,
        writes: Arc<AtomicUsize>,
        fail_on: usize,
    }
    impl crate::SessionStore for SeededStore {
        fn load(&mut self) -> Result<Vec<crate::Record>> {
            Ok(self.records.lock().unwrap().clone())
        }
        fn append(&mut self, record: &crate::Record) -> Result<()> {
            if self.writes.fetch_add(1, Ordering::SeqCst) + 1 == self.fail_on {
                return Err(Error::Session("fixture append failure".into()));
            }
            self.records.lock().unwrap().push(record.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn inherited_model_cannot_restore_a_revoked_client() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .build(journal)
            .unwrap();
        session
            .registry
            .remove_session_branch_models(session.session_id);
        assert!(session.checkout(old).is_err());
        assert!(session.fork_at(old).is_err());
        assert!(
            session
                .navigate_tree(old, crate::TreeNavigationOptions::default())
                .await
                .is_err()
        );
        assert!(
            branch_client(&session.registry, session.session_id, Some("a"), "shared").is_none()
        );
    }

    #[test]
    fn inherited_model_reservation_does_not_restore_concurrently_revoked_binding() {
        let registry = Arc::new(Registry::default());
        let id = Uuid::new_v4();
        let client: Arc<dyn Model> = Arc::new(ProviderBranchModel("a"));
        registry
            .register_session_provider_model(id, "a", "shared", client.clone())
            .unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (continue_tx, continue_rx) = std::sync::mpsc::channel();
        let worker_registry = registry.clone();
        let worker_client = client.clone();
        let worker = std::thread::spawn(move || {
            worker_registry.commit_existing_session_model(id, "a", "shared", worker_client, || {
                ready_tx.send(()).unwrap();
                continue_rx.recv().unwrap();
                Ok(())
            })
        });
        ready_rx.recv().unwrap();
        registry.remove_session_branch_models(id);
        continue_tx.send(()).unwrap();
        assert!(worker.join().unwrap().unwrap().1);
        assert!(branch_client(&registry, id, Some("a"), "shared").is_none());
        assert!(
            registry
                .commit_existing_session_model(id, "a", "shared", client, || Ok(()))
                .is_err()
        );
    }

    #[tokio::test]
    async fn tree_inherits_the_model_restored_during_startup() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        journal
            .select_provider_model(Some("b"), "shared", None)
            .unwrap();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .provider_branch_model("b", "shared", Arc::new(ProviderBranchModel("b")))
            .unwrap()
            .build(journal)
            .unwrap();
        session
            .navigate_tree(old, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(session.journal().unwrap().model_provider(), Some("b"));
        assert_eq!(session.prompt("one").await.unwrap(), "b");
        assert_eq!(session.prompt("two").await.unwrap(), "b");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn checkout_before_startup_inherits_registered_historical_model() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        journal
            .select_provider_model(Some("b"), "shared", None)
            .unwrap();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .provider_branch_model("b", "shared", Arc::new(ProviderBranchModel("b")))
            .unwrap()
            .build(journal)
            .unwrap();
        session.checkout(old).unwrap();
        assert_eq!(session.journal().unwrap().model_provider(), Some("b"));
        assert_eq!(session.prompt("one").await.unwrap(), "b");
        assert_eq!(session.prompt("two").await.unwrap(), "b");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn unresolved_historical_model_cannot_silently_inherit_default() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        journal
            .select_provider_model(Some("missing"), "shared", None)
            .unwrap();
        let original_head = journal.head();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("default")), "shared")
            .provider("default")
            .unwrap()
            .build(journal)
            .unwrap();
        assert!(session.checkout(old).is_err());
        assert!(session.fork_at(old).is_err());
        assert!(
            session
                .navigate_tree(old, crate::TreeNavigationOptions::default())
                .await
                .is_err()
        );
        assert_eq!(session.journal().unwrap().head(), original_head);
        assert_eq!(session.journal().unwrap().model_provider(), Some("missing"));
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn legacy_current_client_is_inherited_across_transitions() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-A")), "model-A")
            .build(journal)
            .unwrap();
        session
            .journal()
            .unwrap()
            .select_model("model-B", None)
            .unwrap();
        session
            .register_branch_model("model-B", Arc::new(NamedBranchModel("model-B")))
            .unwrap();
        let mut fork = session.fork_at(old).unwrap();
        assert_eq!(fork.prompt("one").await.unwrap(), "model-B");
        assert_eq!(fork.prompt("two").await.unwrap(), "model-B");
        fork.close().await.unwrap();
        session.checkout(old).unwrap();
        assert_eq!(session.prompt("checkout").await.unwrap(), "model-B");
        session
            .navigate_tree(old, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(session.prompt("tree").await.unwrap(), "model-B");
        let mut hooked = session
            .fork_with_hooks(old, crate::ForkPosition::At, None)
            .await
            .unwrap();
        assert_eq!(hooked.prompt("hook").await.unwrap(), "model-B");
        hooked.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn legacy_revocation_blocks_selection_free_transitions_and_prompt() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "a")
            .build(journal)
            .unwrap();
        session.checkout(old).unwrap();
        session
            .registry
            .remove_session_branch_models(session.session_id);
        assert!(session.prompt("must not run").await.is_err());
        assert!(session.checkout(old).is_err());
        assert!(session.fork_at(old).is_err());
        assert!(
            session
                .navigate_tree(old, crate::TreeNavigationOptions::default())
                .await
                .is_err()
        );
        assert!(
            session
                .fork_with_hooks(old, crate::ForkPosition::At, None)
                .await
                .is_err()
        );
        session.close().await.unwrap();
    }

    #[test]
    fn legacy_reservation_detects_revocation_and_blocks_replacement() {
        let registry = Registry::default();
        let id = Uuid::new_v4();
        let client: Arc<dyn Model> = Arc::new(ProviderBranchModel("a"));
        registry
            .register_session_branch_model(id, "a".into(), client.clone())
            .unwrap();
        let (_, revoked) = registry
            .commit_existing_legacy_model(id, "a", client.clone(), || {
                assert!(
                    registry
                        .register_session_branch_model(id, "a".into(), client.clone())
                        .is_err()
                );
                registry.remove_session_branch_models(id);
                Ok(())
            })
            .unwrap();
        assert!(revoked);
        assert!(branch_client(&registry, id, None, "a").is_none());
        assert!(
            registry
                .commit_existing_legacy_model(id, "a", client, || Ok(()))
                .is_err()
        );
    }

    #[tokio::test]
    async fn direct_journal_selection_requires_current_registered_identity() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .build(journal)
            .unwrap();
        session
            .journal()
            .unwrap()
            .select_provider_model(Some("b"), "shared", None)
            .unwrap();
        assert!(session.checkout(old).is_err());
        assert!(session.fork_at(old).is_err());
        session
            .register_provider_branch_model("b", "shared", Arc::new(ProviderBranchModel("b")))
            .unwrap();
        let mut fork = session.fork_at(old).unwrap();
        assert_eq!(fork.prompt("fork").await.unwrap(), "b");
        fork.close().await.unwrap();
        session.checkout(old).unwrap();
        assert_eq!(session.prompt("checkout").await.unwrap(), "b");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn hooked_fork_reserves_the_model_restored_during_startup() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append(crate::Event::SessionInfo {
                name: Some("old".into()),
                cwd: None,
            })
            .unwrap();
        let old = journal.head();
        journal
            .select_provider_model(Some("b"), "shared", None)
            .unwrap();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("a")), "shared")
            .provider("a")
            .unwrap()
            .provider_branch_model("b", "shared", Arc::new(ProviderBranchModel("b")))
            .unwrap()
            .build(journal)
            .unwrap();
        let mut fork = session
            .fork_with_hooks(old, crate::ForkPosition::At, None)
            .await
            .unwrap();
        assert_eq!(fork.journal().unwrap().model_provider(), Some("b"));
        assert_eq!(fork.prompt("one").await.unwrap(), "b");
        assert_eq!(fork.prompt("two").await.unwrap(), "b");
        fork.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[test]
    fn initial_provider_selection_on_imported_head_is_atomic() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .append(crate::Event::SourceEntry {
                format: "pi".into(),
                entry: serde_json::json!({"type":"message"}),
            })
            .unwrap();
        let head = original.head();
        for fail_on in [1, 2] {
            let records = Arc::new(Mutex::new(original.records().to_vec()));
            let writes = Arc::new(AtomicUsize::new(0));
            let journal = Session::with_store(SeededStore {
                records: records.clone(),
                writes: writes.clone(),
                fail_on,
            })
            .unwrap();
            let result = SessionBuilder::new(Arc::new(ProviderBranchModel("provider")), "shared")
                .provider("provider")
                .unwrap()
                .build(journal);
            assert_eq!(writes.load(Ordering::SeqCst), 1);
            let restored = Session::from_records(records.lock().unwrap().clone()).unwrap();
            if fail_on == 1 {
                assert!(result.is_err());
                assert_eq!(restored.head(), head);
            } else {
                assert!(result.is_ok());
                assert_eq!(restored.head(), head + 1);
                assert_eq!(restored.model_provider(), Some("provider"));
            }
        }
    }

    #[tokio::test]
    async fn resolver_recovers_custom_store_handoff_before_selecting_model() {
        for registered in [false, true] {
            let mut original = Session::with_store(MemoryStore::default()).unwrap();
            original
                .select_provider_model(Some("temporary"), "shared", None)
                .unwrap();
            let temporary = original.head();
            original.checkout(1).unwrap();
            original
                .select_provider_model(Some("selected"), "shared", None)
                .unwrap();
            let selected = original.head();
            original
                .append(crate::Event::TreeTriggerHandoff {
                    run_id: Uuid::new_v4(),
                    return_to: selected,
                })
                .unwrap();
            original.checkout(temporary).unwrap();
            let store = SeededStore {
                records: Arc::new(Mutex::new(original.records().to_vec())),
                writes: Arc::new(AtomicUsize::new(0)),
                fail_on: usize::MAX,
            };
            let reopened = Session::with_store(store).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = calls.clone();
            let resolver = Arc::new(
                move |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                    observed.fetch_add(1, Ordering::SeqCst);
                    assert_eq!((provider, model), ("selected", "shared"));
                    Ok(HistoricalModelResolution::Historical(Arc::new(
                        ProviderBranchModel("selected"),
                    )))
                },
            );
            let mut builder =
                SessionBuilder::new(Arc::new(ProviderBranchModel("default")), "shared")
                    .provider("default")
                    .unwrap();
            if registered {
                builder = builder
                    .provider_branch_model(
                        "selected",
                        "shared",
                        Arc::new(ProviderBranchModel("selected")),
                    )
                    .unwrap();
            }
            let mut session = builder
                .historical_model_resolver(resolver)
                .build(reopened)
                .unwrap();
            assert_eq!(session.journal().unwrap().head(), selected);
            assert!(session.model_fallback().is_none());
            assert_eq!(calls.load(Ordering::SeqCst), usize::from(!registered));
            assert_eq!(session.prompt("resumed").await.unwrap(), "selected");
            session.close().await.unwrap();
        }
    }

    #[test]
    fn fallback_on_imported_source_is_one_atomic_selection_record() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        original
            .append(crate::Event::SourceEntry {
                format: "pi".into(),
                entry: serde_json::json!({"type":"model_change", "provider":"old", "modelId":"shared"}),
            })
            .unwrap();
        let head = original.head();
        for fail_on in [1, 2] {
            let records = Arc::new(Mutex::new(original.records().to_vec()));
            let writes = Arc::new(AtomicUsize::new(0));
            let journal = Session::with_store(SeededStore {
                records: records.clone(),
                writes: writes.clone(),
                fail_on,
            })
            .unwrap();
            let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "new".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("new")),
                })
            });
            let result = SessionBuilder::new(Arc::new(ProviderBranchModel("default")), "shared")
                .provider("default")
                .unwrap()
                .historical_model_resolver(resolver)
                .build(journal);
            assert_eq!(writes.load(Ordering::SeqCst), 1);
            let restored = Session::from_records(records.lock().unwrap().clone()).unwrap();
            if fail_on == 1 {
                assert!(result.is_err());
                assert_eq!(restored.head(), head);
                assert_eq!(restored.model_provider(), Some("old"));
            } else {
                assert!(result.is_ok());
                assert_eq!(restored.head(), head + 1);
                assert_eq!(restored.model_provider(), Some("new"));
                let records = restored.records();
                assert!(matches!(
                    records.last().unwrap().event,
                    crate::Event::ModelSelected { .. }
                ));
                assert_ne!(
                    records[head as usize - 1].timestamp,
                    records[head as usize].timestamp
                );
            }
        }
    }
    #[async_trait::async_trait]
    impl Model for ProviderBranchModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert_eq!(request.model, "shared");
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text(self.0.into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }

    #[tokio::test]
    async fn host_resolver_restores_exact_historical_client() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", Some("high"))
            .unwrap();
        let head = journal.head();
        let resolver = Arc::new(
            |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                assert_eq!((provider, model), ("historical", "shared"));
                // The host chooses the endpoint and checks credentials before returning a client.
                Ok(HistoricalModelResolution::Historical(Arc::new(
                    ProviderBranchModel("historical"),
                )))
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("default")), "shared")
            .provider("default")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert_eq!(session.journal().unwrap().head(), head);
        assert!(session.model_fallback().is_none());
        assert_eq!(session.prompt("test").await.unwrap(), "historical");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_resolver_restores_checkout_navigation_and_forks() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", Some("high"))
            .unwrap();
        let historical = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let current = journal.head();
        let resolver = Arc::new(
            |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                assert_eq!((provider, model), ("historical", "shared"));
                Ok(HistoricalModelResolution::Historical(Arc::new(
                    ProviderBranchModel("historical"),
                )))
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        let mut fork = session.fork_at(historical).unwrap();
        assert_eq!(fork.prompt("fork").await.unwrap(), "historical");
        fork.close().await.unwrap();
        session.checkout(historical).unwrap();
        assert_eq!(session.prompt("checkout").await.unwrap(), "historical");
        session
            .navigate_tree(current, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(session.prompt("current").await.unwrap(), "current");
        session
            .navigate_tree(historical, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(session.prompt("tree").await.unwrap(), "historical");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_fallback_checkout_can_be_forked_again() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("replacement")),
            })
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        session.checkout(target).unwrap();
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert_eq!(fork.prompt("re-fork").await.unwrap(), "replacement");
        fork.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_resolver_direct_tree_navigation_uses_exact_client() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", Some("high"))
            .unwrap();
        let historical = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let called = calls.clone();
        let resolver = Arc::new(
            move |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                assert_eq!((provider, model), ("historical", "shared"));
                called.fetch_add(1, Ordering::SeqCst);
                Ok(HistoricalModelResolution::Historical(Arc::new(
                    ProviderBranchModel("historical"),
                )))
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        session
            .navigate_tree(historical, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            session
                .journal()
                .unwrap()
                .model_selection()
                .unwrap()
                .1
                .as_deref(),
            Some("high")
        );
        assert_eq!(session.prompt("tree").await.unwrap(), "historical");
        session.close().await.unwrap();
    }

    #[test]
    fn historical_fallback_checkout_is_one_atomic_write() {
        for fail_on in [1, 2] {
            let mut original = Session::with_store(MemoryStore::default()).unwrap();
            original
                .select_provider_model(Some("historical"), "shared", Some("high"))
                .unwrap();
            let historical = original.head();
            original
                .select_provider_model(Some("current"), "shared", None)
                .unwrap();
            let current = original.head();
            let records = Arc::new(Mutex::new(original.records().to_vec()));
            let writes = Arc::new(AtomicUsize::new(0));
            let journal = Session::with_store(SeededStore {
                records: records.clone(),
                writes: writes.clone(),
                fail_on,
            })
            .unwrap();
            let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "replacement".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("replacement")),
                })
            });
            let mut session =
                SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
                    .provider("current")
                    .unwrap()
                    .historical_model_resolver(resolver)
                    .build(journal)
                    .unwrap();
            let mut events = session.subscribe();
            let result = session.checkout(historical);
            let observed = std::iter::from_fn(|| events.try_recv().ok()).any(|event| matches!(event, SessionEvent::Record(record) if matches!(record.event, crate::Event::BranchModelSelected { .. })));
            assert_eq!(writes.load(Ordering::SeqCst), 1);
            let restored = Session::from_records(records.lock().unwrap().clone()).unwrap();
            if fail_on == 1 {
                assert!(result.is_err());
                assert!(!observed);
                assert_eq!(restored.head(), current);
                assert_eq!(restored.model_provider(), Some("current"));
            } else {
                result.unwrap();
                assert!(observed);
                assert_eq!(restored.model_provider(), Some("replacement"));
                assert_eq!(restored.model_selection().unwrap().1, None);
            }
        }
    }

    #[tokio::test]
    async fn historical_fallback_tree_summary_and_persistent_fork_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.jsonl");
        let fork_path = dir.path().join("fork.jsonl");
        let mut journal = Session::open(&path).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", Some("high"))
            .unwrap();
        let historical = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let resolver = Arc::new(
            |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                assert_eq!((provider, model), ("historical", "shared"));
                Ok(HistoricalModelResolution::Fallback {
                    provider: "replacement".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("replacement")),
                })
            },
        );
        let hooks = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver.clone())
            .extension(Arc::new(TreePreflightHook(hooks.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        let mut fork = session.fork_to(historical, &fork_path).unwrap();
        assert_eq!(fork.prompt("fork").await.unwrap(), "replacement");
        fork.close().await.unwrap();
        drop(fork);
        let result = session
            .navigate_tree(
                historical,
                crate::TreeNavigationOptions {
                    summary: Some(crate::BranchSummaryOptions {
                        instructions: None,
                        reserve_tokens: 1024,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            result.summary_entry.unwrap().event,
            crate::Event::BranchSummary {
                fallback_model: Some(_),
                ..
            }
        ));
        assert_eq!(session.prompt("tree").await.unwrap(), "replacement");
        assert_eq!(&*hooks.lock().unwrap(), &["before", "after"]);
        session.close().await.unwrap();
        drop(session);
        let mut reopened = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .provider_branch_model(
                "replacement",
                "shared",
                Arc::new(ProviderBranchModel("replacement")),
            )
            .unwrap()
            .open(&path)
            .unwrap();
        assert_eq!(reopened.prompt("reopened").await.unwrap(), "replacement");
        reopened.close().await.unwrap();
        let mut reopened_fork =
            SessionBuilder::new(Arc::new(ProviderBranchModel("replacement")), "shared")
                .provider("replacement")
                .unwrap()
                .open(&fork_path)
                .unwrap();
        assert_eq!(
            reopened_fork.prompt("reopened fork").await.unwrap(),
            "replacement"
        );
        reopened_fork.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_fallback_tree_failed_transition_never_publishes_client() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let historical = original.head();
        original
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let head = original.head();
        let records = Arc::new(Mutex::new(original.records().to_vec()));
        let writes = Arc::new(AtomicUsize::new(0));
        let journal = Session::with_store(SeededStore {
            records: records.clone(),
            writes,
            fail_on: 1,
        })
        .unwrap();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("replacement")),
            })
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        let mut events = session.subscribe();
        assert!(
            session
                .navigate_tree(historical, crate::TreeNavigationOptions::default())
                .await
                .is_err()
        );
        assert!(!std::iter::from_fn(|| events.try_recv().ok()).any(|event| matches!(event, SessionEvent::Record(record) if matches!(record.event, crate::Event::BranchModelSelected { .. }))));
        assert!(
            branch_client(
                &session.registry,
                session.session_id,
                Some("replacement"),
                "shared"
            )
            .is_none()
        );
        assert!(session.model_fallback().is_none());
        let reopened = Session::from_records(records.lock().unwrap().clone()).unwrap();
        assert_eq!(reopened.head(), head);
        assert_eq!(reopened.model_provider(), Some("current"));
    }

    #[test]
    fn historical_fallback_does_not_replace_concurrent_registration() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let head = journal.head();
        let session_id = journal.session_id();
        let registry = Registry::default();
        let concurrent = Arc::new(ProviderBranchModel("concurrent"));
        let captured_registry = registry.clone();
        let captured = concurrent.clone();
        let resolver = Arc::new(
            move |_: &str, _: &str| -> Result<HistoricalModelResolution> {
                captured_registry.register_session_provider_model(
                    session_id,
                    "replacement",
                    "shared",
                    captured.clone(),
                )?;
                Ok(HistoricalModelResolution::Fallback {
                    provider: "replacement".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("resolver")),
                })
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry.clone())
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert!(session.checkout(target).is_err());
        assert_eq!(session.journal().unwrap().head(), head);
        let stored = branch_client(&registry, session_id, Some("replacement"), "shared").unwrap();
        let concurrent: Arc<dyn Model> = concurrent;
        assert!(Arc::ptr_eq(&stored, &concurrent));
    }

    #[test]
    fn historical_fallback_store_can_reenter_registry_without_deadlock() {
        struct ReentrantStore {
            records: Vec<crate::Record>,
            registry: Registry,
            session_id: Uuid,
        }
        impl crate::SessionStore for ReentrantStore {
            fn load(&mut self) -> Result<Vec<crate::Record>> {
                Ok(self.records.clone())
            }
            fn append(&mut self, record: &crate::Record) -> Result<()> {
                assert!(
                    self.registry
                        .register_session_provider_model(
                            self.session_id,
                            "replacement",
                            "shared",
                            Arc::new(ProviderBranchModel("wrong"))
                        )
                        .is_err()
                );
                self.registry.register_session_provider_model(
                    self.session_id,
                    "other",
                    "shared",
                    Arc::new(ProviderBranchModel("other")),
                )?;
                self.records.push(record.clone());
                Ok(())
            }
        }
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = original.head();
        original
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let registry = Registry::default();
        let journal = Session::with_store(ReentrantStore {
            records: original.records().to_vec(),
            registry: registry.clone(),
            session_id: original.session_id(),
        })
        .unwrap();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("replacement")),
            })
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry)
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        session.checkout(target).unwrap();
        assert_eq!(
            session.journal().unwrap().model_provider(),
            Some("replacement")
        );
    }

    #[tokio::test]
    async fn historical_fallback_revocation_during_write_fails_closed() {
        struct RevokingStore {
            records: Vec<crate::Record>,
            registry: Registry,
            session_id: Uuid,
        }
        impl crate::SessionStore for RevokingStore {
            fn load(&mut self) -> Result<Vec<crate::Record>> {
                Ok(self.records.clone())
            }
            fn append(&mut self, record: &crate::Record) -> Result<()> {
                self.registry.remove_session_branch_models(self.session_id);
                self.records.push(record.clone());
                Ok(())
            }
        }
        for mode in 0..3 {
            let mut original = Session::with_store(MemoryStore::default()).unwrap();
            original
                .select_provider_model(Some("historical"), "shared", None)
                .unwrap();
            let target = original.head();
            original
                .select_provider_model(Some("current"), "shared", None)
                .unwrap();
            let registry = Registry::default();
            let journal = Session::with_store(RevokingStore {
                records: original.records().to_vec(),
                registry: registry.clone(),
                session_id: original.session_id(),
            })
            .unwrap();
            let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "replacement".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("replacement")),
                })
            });
            let mut builder =
                SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
                    .provider("current")
                    .unwrap()
                    .registry(registry)
                    .historical_model_resolver(resolver);
            if mode == 2 {
                builder = builder
                    .extension(Arc::new(TreePreflightHook(Arc::new(
                        Mutex::new(Vec::new()),
                    ))))
                    .unwrap();
            }
            let mut session = builder.build(journal).unwrap();
            let mut events = session.subscribe();
            if mode != 0 {
                session
                    .navigate_tree(
                        target,
                        crate::TreeNavigationOptions {
                            summary: (mode == 2).then_some(crate::BranchSummaryOptions {
                                instructions: None,
                                reserve_tokens: 1024,
                            }),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
            } else {
                session.checkout(target).unwrap();
            }
            assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| matches!(event, SessionEvent::Record(record) if matches!(record.event, crate::Event::BranchModelSelected { .. } | crate::Event::BranchSummary { fallback_model: Some(_), .. }))));
            assert_eq!(
                session.journal().unwrap().model_provider(),
                Some("replacement")
            );
            assert!(
                branch_client(
                    &session.registry,
                    session.session_id,
                    Some("replacement"),
                    "shared"
                )
                .is_none()
            );
            assert!(session.prompt("must not dispatch").await.is_err());
        }
    }

    #[tokio::test]
    async fn historical_tree_revocation_after_commit_keeps_success_observable() {
        struct RevokeAfterTree(Registry, Uuid);
        #[async_trait::async_trait]
        impl Extension for RevokeAfterTree {
            fn id(&self) -> &str {
                "revoke-after-tree"
            }
            fn handles_tree_navigation(&self) -> bool {
                true
            }
            fn handles_lifecycle(&self) -> bool {
                true
            }
            async fn lifecycle(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<()> {
                if matches!(event, crate::LifecycleEvent::SessionTree { .. }) {
                    self.0.remove_session_branch_models(self.1);
                }
                Ok(())
            }
        }
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let id = journal.session_id();
        let registry = Registry::default();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("replacement")),
            })
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry.clone())
            .historical_model_resolver(resolver)
            .extension(Arc::new(RevokeAfterTree(registry, id)))
            .unwrap()
            .build(journal)
            .unwrap();
        let mut events = session.subscribe();
        session
            .navigate_tree(target, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| matches!(event, SessionEvent::Record(record) if matches!(record.event, crate::Event::BranchModelSelected { .. }))));
        assert!(session.prompt("must not dispatch").await.is_err());
    }

    #[test]
    fn historical_fallback_fork_conflict_does_not_publish_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fork.jsonl");
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("resolver")),
            })
        });
        let session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .provider_branch_model(
                "replacement",
                "shared",
                Arc::new(ProviderBranchModel("registered")),
            )
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert!(session.fork_to(target, &path).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn historical_fallback_partial_record_recovers_previous_branch() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial.jsonl");
        let mut journal = Session::open(&path).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let head = journal.head();
        let record = crate::Record {
            version: 4,
            id: journal.records().len() as u64 + 1,
            parent: Some(target),
            run_id: None,
            timestamp: None,
            event: crate::Event::BranchModelSelected {
                target,
                provider: "replacement".into(),
                model: "shared".into(),
            },
        };
        let bytes = serde_json::to_vec(&record).unwrap();
        drop(journal);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&bytes[..bytes.len() / 2]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let reopened = Session::open(&path).unwrap();
        assert_eq!(reopened.head(), head);
        assert_eq!(reopened.model_provider(), Some("current"));
        drop(reopened);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&bytes).unwrap();
        file.write_all(b"\n").unwrap();
        file.sync_all().unwrap();
        drop(file);
        let reopened = Session::open(&path).unwrap();
        assert_eq!(reopened.model_provider(), Some("replacement"));
        assert_eq!(reopened.records().last().unwrap().parent, Some(target));
    }

    #[test]
    fn historical_fallback_summary_is_rejected_by_v3_reader() {
        // This fixture reproduces the v3 reader's serde shape and version
        // check: unknown BranchSummary fields are ignored before validation.
        #[derive(serde::Deserialize)]
        #[allow(dead_code)]
        struct V3Record {
            version: u32,
            id: u64,
            parent: Option<u64>,
            event: V3Event,
        }
        #[derive(serde::Deserialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        #[allow(dead_code)]
        enum V3Event {
            Created {
                session_id: Uuid,
            },
            ModelSelected {
                model: String,
                thinking: Option<String>,
                provider: Option<String>,
            },
            BranchSummary {
                summary: String,
                #[serde(default)]
                extension_summary: Option<crate::ExtensionTreeSummary>,
                from: Option<u64>,
                target: Option<u64>,
                #[serde(default)]
                usage: Option<crate::Usage>,
                #[serde(default)]
                usage_metadata: Option<Box<crate::SummaryUsageMetadata>>,
                #[serde(default)]
                read_files: Vec<String>,
                #[serde(default)]
                modified_files: Vec<String>,
            },
            SessionInfo {
                name: Option<String>,
                cwd: Option<String>,
            },
        }
        fn read_v3(records: &[crate::Record]) -> bool {
            let mut version = 1;
            let mut head = 0;
            for (index, record) in records.iter().enumerate() {
                let Ok(old) =
                    serde_json::from_value::<V3Record>(serde_json::to_value(record).unwrap())
                else {
                    return false;
                };
                let expected_parent = match &old.event {
                    V3Event::BranchSummary { target, .. } => target.or((head != 0).then_some(head)),
                    _ => (head != 0).then_some(head),
                };
                if !(version..=3).contains(&old.version)
                    || old.id != index as u64 + 1
                    || old.parent != expected_parent
                {
                    return false;
                }
                version = old.version;
                head = old.id;
            }
            true
        }
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        assert!(read_v3(session.records()));
        let target = session.head();
        session
            .append(crate::Event::BranchSummary {
                summary: "summary".into(),
                fallback_model: Some(crate::BranchFallbackModel {
                    provider: "new".into(),
                    model: "shared".into(),
                }),
                extension_summary: None,
                from: Some(target),
                target: Some(target),
                usage: None,
                usage_metadata: None,
                read_files: vec![],
                modified_files: vec![],
            })
            .unwrap();
        let encoded = serde_json::to_value(session.records().last().unwrap()).unwrap();
        let parsed: V3Record = serde_json::from_value(encoded).unwrap();
        assert!(matches!(parsed.event, V3Event::BranchSummary { .. }));
        assert_eq!(parsed.version, 4);
        assert!(!read_v3(session.records()));
        let mut downgraded = session.records().to_vec();
        downgraded.last_mut().unwrap().version = 3;
        assert!(Session::from_records(downgraded).is_err());
        session
            .append(crate::Event::SessionInfo {
                name: None,
                cwd: None,
            })
            .unwrap();
        assert_eq!(session.records().last().unwrap().version, 4);
        assert!(Session::from_records(session.records().to_vec()).is_ok());
    }

    #[tokio::test]
    async fn historical_fork_recovers_handoff_before_publishing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fork.jsonl");
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .in_memory()
            .unwrap();
        let marker = {
            let mut journal = session.journal().unwrap();
            journal
                .select_provider_model(Some("current"), "shared", None)
                .unwrap();
            let return_to = journal.head();
            journal
                .append(crate::Event::TreeTriggerHandoff {
                    run_id: Uuid::new_v4(),
                    return_to,
                })
                .unwrap();
            journal.head()
        };
        let mut fork = session.fork_to(marker, &path).unwrap();
        assert!(path.exists());
        assert_eq!(fork.prompt("fork").await.unwrap(), "current");
        fork.close().await.unwrap();
        drop(fork);
        let mut reopened = Session::open(&path).unwrap();
        assert!(reopened.recover_tree_trigger_handoff().unwrap().is_none());
        drop(reopened);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_fork_resolves_handoff_before_selecting_temporary_branch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fork.jsonl");
        let hook_path = dir.path().join("hook-fork.jsonl");
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("return")), "shared")
            .provider("return")
            .unwrap()
            .provider_branch_model(
                "temporary",
                "shared",
                Arc::new(ProviderBranchModel("temporary")),
            )
            .unwrap()
            .provider_branch_model("other", "shared", Arc::new(ProviderBranchModel("other")))
            .unwrap()
            .in_memory()
            .unwrap();
        let (temporary_record, unrelated) = {
            let mut journal = session.journal().unwrap();
            journal
                .select_provider_model(Some("other"), "shared", None)
                .unwrap();
            journal
                .append_user_with_images("unrelated".into(), vec![], None)
                .unwrap();
            let unrelated = journal.head();
            journal.checkout(1).unwrap();
            journal
                .select_provider_model(Some("temporary"), "shared", None)
                .unwrap();
            journal
                .append_user_with_images("temporary before".into(), vec![], None)
                .unwrap();
            let temporary = journal.head();
            journal.checkout(1).unwrap();
            journal
                .select_provider_model(Some("return"), "shared", None)
                .unwrap();
            journal
                .append_user_with_images("selected context".into(), vec![], None)
                .unwrap();
            let return_to = journal.head();
            journal
                .append(crate::Event::TreeTriggerHandoff {
                    run_id: Uuid::new_v4(),
                    return_to,
                })
                .unwrap();
            journal.checkout(temporary).unwrap();
            journal
                .append_user_with_images("temporary after marker".into(), vec![], None)
                .unwrap();
            (journal.head(), unrelated)
        };
        let mut fork = session.fork_at(temporary_record).unwrap();
        let context = {
            let journal = fork.journal().unwrap();
            format!("{:?}", journal.conversation_at(journal.head()).unwrap())
        };
        assert!(context.contains("selected context"));
        assert!(!context.contains("temporary after marker"));
        assert_eq!(fork.prompt("fork").await.unwrap(), "return");
        fork.close().await.unwrap();
        let mut other = session.fork_at(unrelated).unwrap();
        assert_eq!(other.prompt("other").await.unwrap(), "other");
        other.close().await.unwrap();
        let mut persistent = session.fork_to(temporary_record, &path).unwrap();
        assert_eq!(persistent.prompt("persistent").await.unwrap(), "return");
        persistent.close().await.unwrap();
        drop(persistent);
        let mut reopened = SessionBuilder::new(Arc::new(ProviderBranchModel("return")), "shared")
            .provider("return")
            .unwrap()
            .open(&path)
            .unwrap();
        assert_eq!(reopened.prompt("reopened").await.unwrap(), "return");
        reopened.close().await.unwrap();
        assert_eq!(session.journal().unwrap().head(), temporary_record);
        let mut hooked = session
            .fork_with_hooks(temporary_record, crate::ForkPosition::At, Some(&hook_path))
            .await
            .unwrap();
        assert_eq!(hooked.prompt("hooked").await.unwrap(), "return");
        hooked.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_fork_hook_positions_resolve_selected_handoff_entry() {
        for (position, checkout_entry) in [
            (crate::ForkPosition::Before, false),
            (crate::ForkPosition::At, false),
            (crate::ForkPosition::Before, true),
            (crate::ForkPosition::At, true),
        ] {
            let mut session =
                SessionBuilder::new(Arc::new(ProviderBranchModel("return")), "shared")
                    .provider("return")
                    .unwrap()
                    .provider_branch_model(
                        "temporary",
                        "shared",
                        Arc::new(ProviderBranchModel("temporary")),
                    )
                    .unwrap()
                    .in_memory()
                    .unwrap();
            let selected = {
                let mut journal = session.journal().unwrap();
                journal
                    .select_provider_model(Some("temporary"), "shared", None)
                    .unwrap();
                let temporary = journal.head();
                journal.checkout(1).unwrap();
                journal
                    .select_provider_model(Some("return"), "shared", None)
                    .unwrap();
                let return_to = journal.head();
                journal
                    .append(crate::Event::TreeTriggerHandoff {
                        run_id: Uuid::new_v4(),
                        return_to,
                    })
                    .unwrap();
                journal.checkout(temporary).unwrap();
                let checkout = journal.records().last().unwrap().id;
                journal
                    .append_user_with_images("temporary".into(), vec![], None)
                    .unwrap();
                if checkout_entry {
                    checkout
                } else {
                    journal.head()
                }
            };
            let mut fork = session
                .fork_with_hooks(selected, position, None)
                .await
                .unwrap();
            assert_eq!(fork.prompt("test").await.unwrap(), "return");
            fork.close().await.unwrap();
            session.close().await.unwrap();
        }
    }

    #[test]
    fn historical_fork_accepts_settled_target_when_source_is_unsettled() {
        for handoff in [false, true] {
            let mut journal = Session::with_store(MemoryStore::default()).unwrap();
            journal
                .select_provider_model(Some("temporary"), "shared", None)
                .unwrap();
            let temporary = journal.head();
            journal.checkout(1).unwrap();
            journal
                .select_provider_model(Some("return"), "shared", None)
                .unwrap();
            let return_to = journal.head();
            if handoff {
                journal
                    .append(crate::Event::TreeTriggerHandoff {
                        run_id: Uuid::new_v4(),
                        return_to,
                    })
                    .unwrap();
            }
            journal.checkout(temporary).unwrap();
            journal
                .append(crate::Event::Assistant {
                    content: String::new(),
                    invocations: vec![crate::Invocation {
                        operation_id: Uuid::new_v4(),
                        call: crate::ToolCall {
                            id: "pending".into(),
                            name: "tool".into(),
                            arguments: "{}".into(),
                        },
                    }],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            let requested = if handoff { journal.head() } else { return_to };
            let fork =
                Session::from_records(journal.fork_records_after_handoff(requested).unwrap())
                    .unwrap();
            assert_eq!(fork.model_provider(), Some("return"));
            assert!(journal.conversation_at(journal.head()).is_err());
            assert!(journal.fork_records_after_handoff(0).is_err());
            if !handoff {
                assert!(journal.fork_records_after_handoff(journal.head()).is_err());
            }
        }
    }

    #[test]
    fn historical_fork_publish_failure_preserves_existing_destination() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fork.jsonl");
        std::fs::write(&path, b"existing user data").unwrap();
        let session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .in_memory()
            .unwrap();
        let target = session.journal().unwrap().head();
        assert!(session.fork_to(target, &path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"existing user data");
        assert!(std::fs::read_dir(dir.path()).unwrap().all(|entry| {
            let name = entry.unwrap().file_name();
            name == "fork.jsonl" || name == "fork.jsonl.lock"
        }));
    }

    #[test]
    fn historical_fork_publish_rejects_oversized_record_without_residue() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fork.jsonl");
        let mut snapshot = Session::with_store(MemoryStore::default()).unwrap();
        snapshot
            .append(crate::Event::SourceEntry {
                format: "fixture".into(),
                entry: serde_json::json!({"data":"x".repeat(16 * 1024 * 1024)}),
            })
            .unwrap();
        assert!(snapshot.publish_and_bind_snapshot(&path).is_err());
        assert!(!path.exists());
        assert!(
            std::fs::read_dir(dir.path())
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == "fork.jsonl.lock")
        );
    }

    #[tokio::test]
    async fn historical_fallback_fork_preflights_before_hooks_and_publication() {
        struct CountingForkHook(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl Extension for CountingForkHook {
            fn id(&self) -> &str {
                "count-fork"
            }
            fn handles_session_transitions(&self) -> bool {
                true
            }
            async fn before_session_transition(
                &self,
                _: &crate::BeforeSessionTransition,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<bool> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(false)
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fork.jsonl");
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Unavailable)
        });
        let hooks = Arc::new(AtomicUsize::new(0));
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .extension(Arc::new(CountingForkHook(hooks.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        assert!(
            session
                .fork_with_hooks(target, crate::ForkPosition::At, Some(&path))
                .await
                .is_err()
        );
        assert!(!path.exists());
        assert_eq!(hooks.load(Ordering::SeqCst), 0);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_fallback_cancelled_tree_does_not_publish_client() {
        struct CancelTree;
        #[async_trait::async_trait]
        impl Extension for CancelTree {
            fn id(&self) -> &str {
                "cancel-tree"
            }
            fn handles_tree_navigation(&self) -> bool {
                true
            }
            async fn before_tree(
                &self,
                _: &crate::TreePreparation,
                _: Option<&crate::ExtensionState>,
                _: &CancellationToken,
            ) -> crate::ExtensionResult<Option<crate::TreeDecision>> {
                Ok(Some(crate::TreeDecision {
                    cancel: true,
                    ..Default::default()
                }))
            }
        }
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let historical = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let head = journal.head();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("replacement")),
            })
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .extension(Arc::new(CancelTree))
            .unwrap()
            .build(journal)
            .unwrap();
        assert!(matches!(
            session
                .navigate_tree(historical, crate::TreeNavigationOptions::default())
                .await,
            Err(Error::Cancelled)
        ));
        assert_eq!(session.journal().unwrap().head(), head);
        assert!(
            branch_client(
                &session.registry,
                session.session_id,
                Some("replacement"),
                "shared"
            )
            .is_none()
        );
        assert!(session.model_fallback().is_none());
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn historical_fallback_tree_hook_trigger_uses_replacement_client() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("historical"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("current"), "shared", None)
            .unwrap();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "replacement".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("replacement")),
            })
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .historical_model_resolver(resolver)
            .extension(Arc::new(TreeLifecycleMessage))
            .unwrap()
            .build(journal)
            .unwrap();
        session
            .navigate_tree(target, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert!(session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::Assistant { content, .. } if content == "replacement")));
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn host_fallback_records_identity_and_reports_requested_model() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", Some("high"))
            .unwrap();
        let resolver = Arc::new(
            |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                assert_eq!((provider, model), ("old", "shared"));
                Ok(HistoricalModelResolution::Fallback {
                    provider: "new".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("fallback")),
                })
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("default")), "shared")
            .provider("default")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert_eq!(
            session.model_fallback(),
            Some(&HistoricalModelFallback {
                requested_provider: "old".into(),
                requested_model: "shared".into(),
                provider: "new".into(),
                model: "shared".into()
            })
        );
        assert_eq!(session.journal().unwrap().model_provider(), Some("new"));
        assert_eq!(session.prompt("test").await.unwrap(), "fallback");
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert_eq!(fork.prompt("fork").await.unwrap(), "fallback");
        fork.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn resolver_does_not_override_registered_or_legacy_clients() {
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            panic!("resolver must not run")
        });
        let mut qualified = Session::with_store(MemoryStore::default()).unwrap();
        qualified
            .select_provider_model(Some("a"), "shared", None)
            .unwrap();
        let mut known = SessionBuilder::new(Arc::new(ProviderBranchModel("known")), "shared")
            .provider("a")
            .unwrap()
            .historical_model_resolver(resolver.clone())
            .build(qualified)
            .unwrap();
        assert_eq!(known.prompt("known").await.unwrap(), "known");
        known.close().await.unwrap();
        let mut legacy = Session::with_store(MemoryStore::default()).unwrap();
        legacy.select_model("shared", None).unwrap();
        let mut old = SessionBuilder::new(Arc::new(ProviderBranchModel("legacy")), "shared")
            .historical_model_resolver(resolver)
            .build(legacy)
            .unwrap();
        assert_eq!(old.prompt("legacy").await.unwrap(), "legacy");
        old.close().await.unwrap();
    }

    #[tokio::test]
    async fn resolver_unavailable_keeps_missing_model_error() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let head = journal.head();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Unavailable)
        });
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("other")), "shared")
            .provider("other")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert!(session.start().await.is_err());
        assert_eq!(session.journal().unwrap().head(), head);
        assert!(session.model_fallback().is_none());
    }

    #[tokio::test]
    async fn host_endpoint_policy_can_reject_historical_credentials() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let resolver = Arc::new(
            move |provider: &str, model: &str| -> Result<HistoricalModelResolution> {
                observed.fetch_add(1, Ordering::SeqCst);
                assert_eq!((provider, model), ("old", "shared"));
                let configured_endpoint = "https://untrusted.example";
                let credential_endpoint = "https://official.example";
                if configured_endpoint != credential_endpoint {
                    return Ok(HistoricalModelResolution::Unavailable);
                }
                Ok(HistoricalModelResolution::Historical(Arc::new(
                    ProviderBranchModel("unsafe"),
                )))
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("default")), "shared")
            .provider("default")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert!(session.prompt("do not dispatch").await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(session.journal().unwrap().model_provider(), Some("old"));
    }

    #[test]
    fn failed_fallback_journal_write_does_not_replace_shared_client() {
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut journal = Session::with_store(FailingSelectionStore {
            inner: MemoryStore::default(),
            fail: fail.clone(),
        })
        .unwrap();
        journal
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let session_id = journal.session_id();
        let registry = Registry::default();
        let existing: Arc<dyn Model> = Arc::new(ProviderBranchModel("existing"));
        registry
            .register_session_provider_model(session_id, "default", "shared", existing.clone())
            .unwrap();
        fail.store(true, Ordering::SeqCst);
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "new".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("fallback")),
            })
        });
        assert!(
            SessionBuilder::new(Arc::new(ProviderBranchModel("replacement")), "shared")
                .provider("default")
                .unwrap()
                .registry(registry.clone())
                .historical_model_resolver(resolver)
                .build(journal)
                .is_err()
        );
        assert!(Arc::ptr_eq(
            &registry
                .provider_branch_config(session_id, "default", "shared")
                .unwrap()
                .0,
            &existing
        ));
        assert!(
            registry
                .provider_branch_config(session_id, "new", "shared")
                .is_none()
        );
    }

    #[test]
    fn startup_fallback_rejects_conflicting_clients_before_journal_write() {
        for source in ["default", "builder", "registry"] {
            let mut original = Session::with_store(MemoryStore::default()).unwrap();
            original
                .select_provider_model(Some("old"), "shared", None)
                .unwrap();
            let head = original.head();
            let records = Arc::new(Mutex::new(original.records().to_vec()));
            let writes = Arc::new(AtomicUsize::new(0));
            let journal = Session::with_store(SeededStore {
                records: records.clone(),
                writes: writes.clone(),
                fail_on: usize::MAX,
            })
            .unwrap();
            let session_id = journal.session_id();
            let existing: Arc<dyn Model> = Arc::new(ProviderBranchModel("existing"));
            let registry = Registry::default();
            if source == "registry" {
                registry
                    .register_session_provider_model(
                        session_id,
                        "fallback",
                        "shared",
                        existing.clone(),
                    )
                    .unwrap();
            }
            let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "fallback".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("resolver")),
                })
            });
            let mut builder = SessionBuilder::new(existing.clone(), "shared")
                .provider(if source == "default" {
                    "fallback"
                } else {
                    "current"
                })
                .unwrap()
                .registry(registry.clone())
                .historical_model_resolver(resolver);
            if source == "builder" {
                builder = builder
                    .provider_branch_model("fallback", "shared", existing.clone())
                    .unwrap();
            }
            assert!(builder.build(journal).is_err(), "{source}");
            assert_eq!(writes.load(Ordering::SeqCst), 0, "{source}");
            assert_eq!(
                Session::from_records(records.lock().unwrap().clone())
                    .unwrap()
                    .head(),
                head
            );
            if source == "registry" {
                let retained = registry
                    .provider_branch_config(session_id, "fallback", "shared")
                    .unwrap()
                    .0;
                assert!(Arc::ptr_eq(&retained, &existing));
            }
        }
    }

    #[tokio::test]
    async fn startup_fallback_accepts_the_same_registered_client() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let same: Arc<dyn Model> = Arc::new(ProviderBranchModel("fallback"));
        let returned = same.clone();
        let resolver = Arc::new(
            move |_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "fallback".into(),
                    model: "shared".into(),
                    client: returned.clone(),
                })
            },
        );
        let mut session = SessionBuilder::new(same, "shared")
            .provider("fallback")
            .unwrap()
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        assert_eq!(session.prompt("test").await.unwrap(), "fallback");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn startup_fallback_preserves_registered_client_limits() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let id = journal.session_id();
        let registry = Registry::default();
        let same: Arc<dyn Model> = Arc::new(ProviderBranchModel("fallback"));
        let limits = Limits {
            output_tokens_per_request: 1234,
            output_tokens_per_run: 2345,
            ..Default::default()
        };
        registry
            .register_session_provider_model_with_limits(
                id,
                "fallback",
                "shared",
                same.clone(),
                Some(limits),
            )
            .unwrap();
        let returned = same.clone();
        let resolver = Arc::new(
            move |_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "fallback".into(),
                    model: "shared".into(),
                    client: returned.clone(),
                })
            },
        );
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry.clone())
            .historical_model_resolver(resolver)
            .build(journal)
            .unwrap();
        let (client, effective) = registry
            .provider_branch_config(id, "fallback", "shared")
            .unwrap();
        assert!(Arc::ptr_eq(&client, &same));
        let effective = effective.unwrap();
        assert_eq!(effective.output_tokens_per_request, 1234);
        assert_eq!(effective.output_tokens_per_run, 2345);
        assert_eq!(session.prompt("test").await.unwrap(), "fallback");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn startup_fallback_reserves_binding_and_honors_reentrant_revocation() {
        struct ReentrantStore {
            records: Vec<crate::Record>,
            registry: Registry,
            session_id: Uuid,
            revoke: bool,
        }
        impl crate::SessionStore for ReentrantStore {
            fn load(&mut self) -> Result<Vec<crate::Record>> {
                Ok(self.records.clone())
            }
            fn append(&mut self, record: &crate::Record) -> Result<()> {
                if matches!(&record.event, crate::Event::ModelSelected { provider: Some(provider), .. } if provider == "fallback")
                {
                    assert!(
                        self.registry
                            .register_session_provider_model(
                                self.session_id,
                                "fallback",
                                "shared",
                                Arc::new(ProviderBranchModel("wrong"))
                            )
                            .is_err()
                    );
                    if self.revoke {
                        self.registry.remove_session_branch_models(self.session_id);
                    }
                }
                self.records.push(record.clone());
                Ok(())
            }
        }
        for revoke in [false, true] {
            let mut original = Session::with_store(MemoryStore::default()).unwrap();
            original
                .select_provider_model(Some("old"), "shared", None)
                .unwrap();
            let registry = Registry::default();
            let journal = Session::with_store(ReentrantStore {
                records: original.records().to_vec(),
                registry: registry.clone(),
                session_id: original.session_id(),
                revoke,
            })
            .unwrap();
            let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
                Ok(HistoricalModelResolution::Fallback {
                    provider: "fallback".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("fallback")),
                })
            });
            let id = journal.session_id();
            let result = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
                .provider("current")
                .unwrap()
                .registry(registry.clone())
                .historical_model_resolver(resolver)
                .build(journal);
            if revoke {
                assert!(
                    matches!(result, Err(Error::Config(message)) if message.contains("revoked during open"))
                );
                for provider in ["current", "fallback"] {
                    assert!(branch_client(&registry, id, Some(provider), "shared").is_none());
                }
            } else {
                let mut session = result.unwrap();
                assert_eq!(
                    session.journal().unwrap().model_provider(),
                    Some("fallback")
                );
                assert_eq!(session.prompt("test").await.unwrap(), "fallback");
                session.close().await.unwrap();
            }
        }
    }

    #[test]
    fn startup_fallback_revoked_by_resolver_leaves_journal_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Session::open(&path).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", Some("high"))
            .unwrap();
        let id = journal.session_id();
        drop(journal);
        let before = std::fs::read(&path).unwrap();

        let registry = Registry::default();
        let client: Arc<dyn Model> = Arc::new(ProviderBranchModel("cached"));
        let other_id = Uuid::new_v4();
        let cycle = CycledModelSelection {
            id: Uuid::new_v4(),
            provider: "cached".into(),
            model: "shared".into(),
            thinking: "high".into(),
        };
        for session_id in [id, other_id] {
            registry
                .register_session_provider_model(session_id, "cached", "shared", client.clone())
                .unwrap();
            registry
                .commit_cycled_model(session_id, &cycle, client.clone(), false, || Ok(()))
                .unwrap();
        }
        let resolver_registry = registry.clone();
        let result = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry.clone())
            .historical_model_resolver(Arc::new(move |provider: &str, model: &str| {
                assert_eq!((provider, model), ("old", "shared"));
                resolver_registry.remove_session_branch_models(id);
                Ok(HistoricalModelResolution::Fallback {
                    provider: "fallback".into(),
                    model: "shared".into(),
                    client: Arc::new(ProviderBranchModel("fallback")),
                })
            }))
            .open(&path);

        assert!(
            matches!(result, Err(Error::Config(message)) if message.contains("revoked during open"))
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        for provider in ["cached", "current", "fallback"] {
            assert!(branch_client(&registry, id, Some(provider), "shared").is_none());
        }
        assert!(registry.cycled_model(id, &cycle).is_none());

        let other_named = branch_client(&registry, other_id, Some("cached"), "shared").unwrap();
        let other_cycle = registry.cycled_model(other_id, &cycle).unwrap();
        assert!(Arc::ptr_eq(&other_named, &client));
        assert!(Arc::ptr_eq(&other_cycle, &client));
    }

    #[test]
    fn startup_fallback_rejects_other_session_reservation_before_write() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let records = Arc::new(Mutex::new(original.records().to_vec()));
        let writes = Arc::new(AtomicUsize::new(0));
        let journal = Session::with_store(SeededStore {
            records,
            writes: writes.clone(),
            fail_on: usize::MAX,
        })
        .unwrap();
        let id = journal.session_id();
        let registry = Registry::default();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "fallback".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("fallback")),
            })
        });
        let builder = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry.clone())
            .historical_model_resolver(resolver);
        let reservation = registry.reserve_startup_model_bindings(id).unwrap();
        registry
            .commit_session_model_bindings(&reservation, vec![], None, None, || {
                assert!(builder.build(journal).is_err());
                Ok(())
            })
            .unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn startup_fallback_rejects_other_identity_reservation_before_write() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        original
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let records = Arc::new(Mutex::new(original.records().to_vec()));
        let writes = Arc::new(AtomicUsize::new(0));
        let journal = Session::with_store(SeededStore {
            records,
            writes: writes.clone(),
            fail_on: usize::MAX,
        })
        .unwrap();
        let id = journal.session_id();
        let registry = Registry::default();
        let resolver = Arc::new(|_: &str, _: &str| -> Result<HistoricalModelResolution> {
            Ok(HistoricalModelResolution::Fallback {
                provider: "fallback".into(),
                model: "shared".into(),
                client: Arc::new(ProviderBranchModel("fallback")),
            })
        });
        let builder = SessionBuilder::new(Arc::new(ProviderBranchModel("current")), "shared")
            .provider("current")
            .unwrap()
            .registry(registry.clone())
            .historical_model_resolver(resolver);
        registry
            .commit_resolved_session_model(
                id,
                "unrelated",
                "shared",
                Arc::new(ProviderBranchModel("unrelated")),
                || {
                    assert!(builder.build(journal).is_err());
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn resolver_failure_or_invalid_fallback_does_not_change_the_journal() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let mut journal = Session::open(&path).unwrap();
        journal
            .select_provider_model(Some("old"), "shared", None)
            .unwrap();
        let head = journal.head();
        drop(journal);
        for invalid in [false, true] {
            let resolver = Arc::new(
                move |_: &str, _: &str| -> Result<HistoricalModelResolution> {
                    if invalid {
                        Ok(HistoricalModelResolution::Fallback {
                            provider: " ".into(),
                            model: "shared".into(),
                            client: Arc::new(ProviderBranchModel("invalid")),
                        })
                    } else {
                        Err(Error::Config("host rejected endpoint".into()))
                    }
                },
            );
            assert!(
                SessionBuilder::new(Arc::new(ProviderBranchModel("other")), "shared")
                    .provider("other")
                    .unwrap()
                    .historical_model_resolver(resolver)
                    .open(&path)
                    .is_err()
            );
            assert_eq!(Session::snapshot(&path).unwrap().head(), head);
            assert_eq!(
                Session::snapshot(&path).unwrap().model_provider(),
                Some("old")
            );
        }
    }

    #[tokio::test]
    async fn provider_identity_controls_reopen_checkout_and_fork() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("providers.jsonl");
        let a = Arc::new(ProviderBranchModel("provider-a"));
        let b = Arc::new(ProviderBranchModel("provider-b"));
        let mut first = SessionBuilder::new(a.clone(), "shared")
            .provider("a")
            .unwrap()
            .open(&path)
            .unwrap();
        first.set_provider_model(a.clone(), "a", "shared").unwrap();
        assert_eq!(first.prompt("a").await.unwrap(), "provider-a");
        let a_head = first.journal().unwrap().head();
        first.set_provider_model(b.clone(), "b", "shared").unwrap();
        assert_eq!(first.prompt("b").await.unwrap(), "provider-b");
        let b_head = first.journal().unwrap().head();
        first.close().await.unwrap();
        drop(first);

        let mut reopened = SessionBuilder::new(b.clone(), "shared")
            .provider("b")
            .unwrap()
            .provider_branch_model("a", "shared", a.clone())
            .unwrap()
            .open(&path)
            .unwrap();
        assert_eq!(reopened.prompt("reopened").await.unwrap(), "provider-b");
        reopened.checkout(a_head).unwrap();
        assert_eq!(reopened.prompt("checkout").await.unwrap(), "provider-a");
        let mut fork = reopened.fork_at(b_head).unwrap();
        assert_eq!(fork.prompt("fork").await.unwrap(), "provider-b");
        fork.close().await.unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn qualified_history_rejects_name_only_client_before_navigation() {
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("a"), "shared", None)
            .unwrap();
        let target = journal.head();
        journal
            .select_provider_model(Some("b"), "shared", None)
            .unwrap();
        let mut session =
            SessionBuilder::new(Arc::new(ProviderBranchModel("unqualified")), "shared")
                .provider_branch_model("b", "shared", Arc::new(ProviderBranchModel("provider-b")))
                .unwrap()
                .build(journal)
                .unwrap();
        session.start().await.unwrap();
        let head = session.journal().unwrap().head();
        assert!(session.checkout(target).is_err());
        assert!(
            session
                .navigate_tree(target, crate::TreeNavigationOptions::default())
                .await
                .is_err()
        );
        assert!(session.fork_at(target).is_err());
        assert_eq!(session.journal().unwrap().head(), head);
        assert_eq!(session.prompt("current").await.unwrap(), "provider-b");
        session
            .register_provider_branch_model(
                "a",
                "shared",
                Arc::new(ProviderBranchModel("provider-a")),
            )
            .unwrap();
        session.checkout(target).unwrap();
        assert_eq!(session.prompt("registered").await.unwrap(), "provider-a");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn qualified_reopen_rejects_an_unqualified_client_with_the_same_name() {
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("a"), "shared", None)
            .unwrap();
        let mut session = SessionBuilder::new(Arc::new(ProviderBranchModel("wrong")), "shared")
            .build(journal)
            .unwrap();
        let head = session.journal().unwrap().head();
        assert!(session.start().await.is_err());
        assert_eq!(session.journal().unwrap().head(), head);
        session
            .register_provider_branch_model("a", "shared", Arc::new(ProviderBranchModel("right")))
            .unwrap();
        assert_eq!(session.prompt("after registration").await.unwrap(), "right");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn failed_selection_does_not_replace_registered_client() {
        let old: Arc<dyn Model> = Arc::new(ProviderBranchModel("old"));
        let new: Arc<dyn Model> = Arc::new(ProviderBranchModel("new"));
        let mut session = SessionBuilder::new(old.clone(), "shared")
            .provider("a")
            .unwrap()
            .in_memory()
            .unwrap();
        session
            .set_provider_model(old.clone(), "a", "shared")
            .unwrap();
        let journal = session.session.clone();
        let guard = journal.lock().await;
        assert!(session.set_provider_model(new, "a", "shared").is_err());
        assert!(Arc::ptr_eq(
            &branch_client(&session.registry, session.session_id, Some("a"), "shared").unwrap(),
            &old
        ));
        drop(guard);
        assert_eq!(session.prompt("still old").await.unwrap(), "old");
        session.close().await.unwrap();
    }

    struct FailingSelectionStore {
        inner: crate::MemoryStore,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }
    impl crate::SessionStore for FailingSelectionStore {
        fn load(&mut self) -> Result<Vec<crate::Record>> {
            crate::SessionStore::load(&mut self.inner)
        }
        fn append(&mut self, record: &crate::Record) -> Result<()> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(Error::Session("fixture write failed".into()));
            }
            crate::SessionStore::append(&mut self.inner, record)
        }
    }

    #[test]
    fn failed_journal_write_does_not_replace_registered_client() {
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let journal = Session::with_store(FailingSelectionStore {
            inner: crate::MemoryStore::default(),
            fail: fail.clone(),
        })
        .unwrap();
        let old: Arc<dyn Model> = Arc::new(ProviderBranchModel("old"));
        let new: Arc<dyn Model> = Arc::new(ProviderBranchModel("new"));
        let mut session = SessionBuilder::new(old.clone(), "shared")
            .provider("a")
            .unwrap()
            .build(journal)
            .unwrap();
        fail.store(true, Ordering::SeqCst);
        assert!(session.set_provider_model(new, "a", "shared").is_err());
        assert!(Arc::ptr_eq(
            &branch_client(&session.registry, session.session_id, Some("a"), "shared").unwrap(),
            &old
        ));
    }

    #[tokio::test]
    async fn hook_selection_retains_provider_identity_for_identical_model_ids() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let a = Arc::new(ProviderBranchModel("a"));
        let b = Arc::new(ProviderBranchModel("b"));
        let mut session = SessionBuilder::new(a.clone(), "shared")
            .provider("a")
            .unwrap()
            .extension(Arc::new(SelectionHook(events.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        session.set_provider_model(a, "a", "shared").unwrap();
        let a_head = session.journal().unwrap().head();
        session
            .set_model_with_hooks(
                b,
                "shared",
                serde_json::json!({"provider":"b", "id":"shared"}),
                None,
            )
            .await
            .unwrap();
        assert_eq!(session.journal().unwrap().model_provider(), Some("b"));
        assert!(
            events
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, crate::LifecycleEvent::ModelSelect { .. }))
        );
        let b_head = session.journal().unwrap().head();
        assert_eq!(session.prompt("b").await.unwrap(), "b");
        session.checkout(a_head).unwrap();
        assert_eq!(session.prompt("a").await.unwrap(), "a");
        session.checkout(b_head).unwrap();
        assert_eq!(session.prompt("b again").await.unwrap(), "b");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn direct_tree_handoff_from_qualified_to_legacy_uses_legacy_client() {
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal.select_model("shared", None).unwrap();
        let id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "tree".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered { id, message })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("b"), "shared", None)
            .unwrap();
        let session = SessionBuilder::new(Arc::new(ProviderBranchModel("b")), "shared")
            .provider("b")
            .unwrap()
            .branch_model("shared", Arc::new(ProviderBranchModel("legacy")))
            .unwrap()
            .build(journal)
            .unwrap();
        let agent = Agent {
            model: session.model.as_ref(),
            model_name: &session.model_name,
            registry: &session.registry,
            system_prompt: &session.system_prompt,
            limits: session.limits.clone(),
        };
        let mut journal = session.session.lock().await;
        let mut input = session.input.lock().await;
        let answer = agent
            .run_correlated(
                &mut journal,
                id,
                None,
                &mut input,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(answer, "legacy");
        assert_eq!(journal.model_provider(), Some("b"));
    }
    struct TriggerFromIdleInput;
    #[async_trait::async_trait]
    impl Extension for TriggerFromIdleInput {
        fn id(&self) -> &str {
            "idle-branch-trigger"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "idle".into(),
                    content: crate::ContextContent::Text("trigger".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            Ok(crate::InputAction::Handled)
        }
    }
    #[async_trait::async_trait]
    impl Model for NamedBranchModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert_eq!(request.model, self.0);
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text(self.0.into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
        async fn context_window(&self, _: &str) -> Option<u32> {
            Some(if self.0 == "model-A" {
                100_000
            } else {
                200_000
            })
        }
    }

    #[tokio::test]
    async fn owned_session_restores_branch_model_client_for_navigation_and_forks() {
        let a = Arc::new(NamedBranchModel("model-A"));
        let b = Arc::new(NamedBranchModel("model-B"));
        let mut session = SessionBuilder::new(a.clone(), "model-A")
            .in_memory()
            .unwrap();
        session.set_model(a, "model-A").unwrap();
        assert_eq!(session.prompt("first").await.unwrap(), "model-A");
        let a_head = session.journal().unwrap().head();
        session.set_model(b, "model-B").unwrap();
        assert_eq!(session.prompt("second").await.unwrap(), "model-B");
        let b_head = session.journal().unwrap().head();

        session.checkout(a_head).unwrap();
        assert_eq!(session.model_name(), "model-A");
        assert_eq!(
            session
                .context_usage()
                .await
                .unwrap()
                .unwrap()
                .context_window,
            100_000
        );
        assert_eq!(session.prompt("after checkout").await.unwrap(), "model-A");
        session
            .navigate_tree(b_head, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(session.model_name(), "model-B");
        assert_eq!(session.prompt("after tree").await.unwrap(), "model-B");

        let mut fork = session.fork_at(a_head).unwrap();
        assert_eq!(fork.model_name(), "model-A");
        assert_eq!(fork.prompt("on fork").await.unwrap(), "model-A");
        assert_eq!(session.prompt("on original").await.unwrap(), "model-B");
        fork.close().await.unwrap();
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn owned_session_restores_registered_model_on_reopen_and_rejects_missing_client() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let a = Arc::new(NamedBranchModel("model-A"));
        let b = Arc::new(NamedBranchModel("model-B"));
        let mut first = SessionBuilder::new(a.clone(), "model-A")
            .open(&path)
            .unwrap();
        first.set_model(a.clone(), "model-A").unwrap();
        assert_eq!(first.prompt("save").await.unwrap(), "model-A");
        first.close().await.unwrap();
        drop(first);

        let mut missing = SessionBuilder::new(b.clone(), "model-B")
            .open(&path)
            .unwrap();
        assert!(missing.context_usage().await.is_err());
        let fork_path = root.path().join("missing-fork.jsonl");
        let head = missing.journal().unwrap().head();
        assert!(missing.fork_to(head, &fork_path).is_err());
        assert!(!fork_path.exists());
        assert!(
            missing
                .prompt("not sent")
                .await
                .unwrap_err()
                .to_string()
                .contains("requires registered model model-A")
        );
        missing.register_branch_model("model-A", a.clone()).unwrap();
        assert_eq!(
            missing.prompt("after registering").await.unwrap(),
            "model-A"
        );
        missing.close().await.unwrap();
    }

    #[tokio::test]
    async fn checkout_and_persistent_fork_reject_missing_branch_model_before_mutation() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source.jsonl");
        let a = Arc::new(NamedBranchModel("model-A"));
        let b = Arc::new(NamedBranchModel("model-B"));
        let mut source = SessionBuilder::new(a.clone(), "model-A")
            .open(&path)
            .unwrap();
        source.set_model(a, "model-A").unwrap();
        source.prompt("first").await.unwrap();
        let a_head = source.journal().unwrap().head();
        source.set_model(b.clone(), "model-B").unwrap();
        source.prompt("second").await.unwrap();
        source.close().await.unwrap();
        drop(source);

        let mut reopened = SessionBuilder::new(b, "model-B").open(&path).unwrap();
        let before = reopened.journal().unwrap().head();
        assert!(reopened.checkout(a_head).is_err());
        assert_eq!(reopened.journal().unwrap().head(), before);
        let fork_path = root.path().join("fork.jsonl");
        assert!(reopened.fork_to(a_head, &fork_path).is_err());
        assert!(!fork_path.exists());
        assert_eq!(reopened.prompt("unchanged").await.unwrap(), "model-B");
        reopened.close().await.unwrap();
    }

    struct TreePreflightHook(Arc<Mutex<Vec<&'static str>>>);
    #[async_trait::async_trait]
    impl Extension for TreePreflightHook {
        fn id(&self) -> &str {
            "tree-preflight"
        }
        fn handles_tree_navigation(&self) -> bool {
            true
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn before_tree(
            &self,
            _: &crate::TreePreparation,
            _: Option<&crate::ExtensionState>,
            _: &CancellationToken,
        ) -> crate::ExtensionResult<Option<crate::TreeDecision>> {
            self.0.lock().unwrap().push("before");
            Ok(Some(crate::TreeDecision {
                summary: Some(crate::TreeSummary {
                    summary: "extension summary".into(),
                    details: None,
                    usage: None,
                }),
                label: Some("hook label".into()),
                ..Default::default()
            }))
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionTree { .. }) {
                self.0.lock().unwrap().push("after");
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn tree_navigation_rejects_missing_destination_before_hooks_or_commit() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("tree.jsonl");
        let a = Arc::new(NamedBranchModel("model-A"));
        let b = Arc::new(NamedBranchModel("model-B"));
        let mut original = SessionBuilder::new(a.clone(), "model-A")
            .open(&path)
            .unwrap();
        original.set_model(a.clone(), "model-A").unwrap();
        original.prompt("branch A").await.unwrap();
        let target = original.journal().unwrap().head();
        original.set_model(b.clone(), "model-B").unwrap();
        original.prompt("branch B").await.unwrap();
        original.close().await.unwrap();
        drop(original);

        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(b, "model-B")
            .extension(Arc::new(TreePreflightHook(calls.clone())))
            .unwrap()
            .open(&path)
            .unwrap();
        session.start().await.unwrap();
        let mut events = session.subscribe();
        let (head, count, labels) = {
            let journal = session.journal().unwrap();
            (journal.head(), journal.records().len(), journal.labels())
        };
        for summarize in [false, true] {
            let options = crate::TreeNavigationOptions {
                summary: summarize.then_some(crate::BranchSummaryOptions {
                    instructions: None,
                    reserve_tokens: 1024,
                }),
                label: Some("requested"),
                ..Default::default()
            };
            let error = session.navigate_tree(target, options).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("requires registered model model-A")
            );
            let journal = session.journal().unwrap();
            assert_eq!(journal.head(), head);
            assert_eq!(journal.records().len(), count);
            assert_eq!(journal.labels(), labels);
            assert_eq!(session.model_name(), "model-B");
            assert!(events.try_recv().is_err());
            assert!(calls.lock().unwrap().is_empty());
        }
        session.register_branch_model("model-A", a).unwrap();
        let result = session
            .navigate_tree(
                target,
                crate::TreeNavigationOptions {
                    summary: Some(crate::BranchSummaryOptions {
                        instructions: None,
                        reserve_tokens: 1024,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let summary = result.summary_entry.unwrap();
        assert!(
            matches!(&summary.event, crate::Event::BranchSummary { summary, .. } if summary == "extension summary")
        );
        assert_eq!(
            session.journal().unwrap().labels()[&summary.id],
            "hook label"
        );
        assert_eq!(&*calls.lock().unwrap(), &["before", "after"]);
        assert_eq!(session.model_name(), "model-A");
        assert_eq!(session.prompt("after navigation").await.unwrap(), "model-A");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn idle_input_trigger_uses_restored_branch_model_before_session_start() {
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal.select_model("model-A", None).unwrap();
        let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
            .branch_model("model-A", Arc::new(NamedBranchModel("model-A")))
            .unwrap()
            .extension(Arc::new(TriggerFromIdleInput))
            .unwrap()
            .build(journal)
            .unwrap();
        session.controls().steer("hello").await.unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(
                    &record.event, crate::Event::ModelRequested { model, .. } if model == "model-A"
                ))
        );
        session.close().await.unwrap();
    }
    #[async_trait::async_trait]
    impl Model for BranchModelProbe {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert_eq!(request.model, self.expected);
            self.names.lock().unwrap().push(request.model.clone());
            if request.model == "model-A" && self.waits.fetch_add(1, Ordering::SeqCst) == 0 {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }
    #[tokio::test]
    async fn automatic_tree_handoff_uses_branch_model_and_input_hook_state_then_restores_both() {
        let names = Arc::new(Mutex::new(Vec::new()));
        let model_a = Arc::new(BranchModelProbe {
            expected: "model-A",
            names: names.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            waits: AtomicUsize::new(0),
        });
        let model_b = Arc::new(BranchModelProbe {
            expected: "model-B",
            names: names.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            waits: AtomicUsize::new(0),
        });
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal.select_model("model-A", None).unwrap();
        journal
            .append(crate::Event::ExtensionStates {
                states: [(
                    "branch-state-hook".into(),
                    crate::ExtensionState {
                        version: 1,
                        data: serde_json::json!("A"),
                    },
                )]
                .into_iter()
                .collect(),
            })
            .unwrap();
        journal
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let trigger_id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "branch-trigger".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: trigger_id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(trigger_id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: trigger_id,
                message,
            })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("provider"), "model-B", None)
            .unwrap();
        journal
            .append(crate::Event::ExtensionStates {
                states: [(
                    "branch-state-hook".into(),
                    crate::ExtensionState {
                        version: 1,
                        data: serde_json::json!("B"),
                    },
                )]
                .into_iter()
                .collect(),
            })
            .unwrap();
        journal
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let session = SessionBuilder::new(model_b, "model-B")
            .branch_model("model-A", model_a.clone())
            .unwrap()
            .extension(Arc::new(BranchStateHook(seen.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        let active = session.begin_run();
        let control = session.controls();
        let observer_control = control.clone();
        let mut observe = move |event: Notification<'_>| observer_control.observe(&event);
        let agent = Agent {
            model: session.model.as_ref(),
            model_name: &session.model_name,
            registry: &session.registry,
            system_prompt: &session.system_prompt,
            limits: session.limits.clone(),
        };
        let mut journal = session.session.lock().await;
        let mut input_queue = session.input.lock().await;
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(
                agent.run_correlated(
                    &mut journal,
                    Uuid::new_v4(),
                    Some("B prompt".into()),
                    &mut input_queue,
                    &active.token,
                    &mut observe
                ),
                async {
                    model_a.entered.notified().await;
                    control.steer("during A").await.unwrap();
                    model_a.release.notify_one();
                }
            )
        })
        .await
        .unwrap();
        drop(journal);
        assert_eq!(result.unwrap(), "done");
        control.steer("after B").await.unwrap();
        active
            .finish_inputs(
                &mut session.session.try_lock().unwrap(),
                &mut input_queue,
                &mut observe,
            )
            .unwrap();
        assert_eq!(&*seen.lock().unwrap(), &["A", "B"]);
        let names = names.lock().unwrap();
        assert_eq!(names[0], "model-B");
        assert!(names[1..].iter().all(|name| name == "model-A"));
        assert!(session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "B prompt")));
        assert!(!session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "branch A")));
    }

    #[tokio::test]
    async fn cross_provider_tree_handoff_uses_registered_origin_after_reopen() {
        let names = Arc::new(Mutex::new(Vec::new()));
        let model_a = Arc::new(BranchModelProbe {
            expected: "model-A",
            names: names.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            waits: AtomicUsize::new(0),
        });
        let model_b = Arc::new(BranchModelProbe {
            expected: "model-B",
            names: names.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            waits: AtomicUsize::new(0),
        });
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("provider-a"), "model-A", None)
            .unwrap();
        journal
            .append(crate::Event::ExtensionStates {
                states: [(
                    "branch-state-hook".into(),
                    crate::ExtensionState {
                        version: 1,
                        data: serde_json::json!("A"),
                    },
                )]
                .into_iter()
                .collect(),
            })
            .unwrap();
        journal
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let trigger_id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "branch-trigger".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: trigger_id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(trigger_id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: trigger_id,
                message,
            })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("provider-b"), "model-B", None)
            .unwrap();
        journal
            .append(crate::Event::ExtensionStates {
                states: [(
                    "branch-state-hook".into(),
                    crate::ExtensionState {
                        version: 1,
                        data: serde_json::json!("B"),
                    },
                )]
                .into_iter()
                .collect(),
            })
            .unwrap();
        journal
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let journal = Session::from_records(journal.records().to_vec()).unwrap();
        let session = SessionBuilder::new(model_b, "model-B")
            .extension(Arc::new(BranchStateHook(seen.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        session
            .registry
            .register_session_provider_model(
                session.session_id,
                "provider-a",
                "model-A",
                model_a.clone(),
            )
            .unwrap();
        let active = session.begin_run();
        let control = session.controls();
        let observer_control = control.clone();
        let mut observe = move |event: Notification<'_>| observer_control.observe(&event);
        let agent = Agent {
            model: session.model.as_ref(),
            model_name: &session.model_name,
            registry: &session.registry,
            system_prompt: &session.system_prompt,
            limits: session.limits.clone(),
        };
        let mut journal = session.session.lock().await;
        let mut input_queue = session.input.lock().await;
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(
                agent.run_correlated(
                    &mut journal,
                    Uuid::new_v4(),
                    Some("B prompt".into()),
                    &mut input_queue,
                    &active.token,
                    &mut observe
                ),
                async {
                    model_a.entered.notified().await;
                    control.steer("during A").await.unwrap();
                    model_a.release.notify_one();
                }
            )
        })
        .await
        .unwrap();
        drop(journal);
        assert_eq!(result.unwrap(), "done");
        control.steer("after B").await.unwrap();
        active
            .finish_inputs(
                &mut session.session.try_lock().unwrap(),
                &mut input_queue,
                &mut observe,
            )
            .unwrap();
        assert_eq!(&*seen.lock().unwrap(), &["A", "B"]);
        let names = names.lock().unwrap();
        assert_eq!(names[0], "model-B");
        assert!(names[1..].iter().all(|name| name == "model-A"));
        assert!(session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "B prompt")));
        assert!(!session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "branch A")));
    }

    #[tokio::test]
    async fn missing_tree_branch_model_is_reported_then_recovers_after_registration() {
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("provider"), "model-A", None)
            .unwrap();
        journal
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let run_id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "model-handoff".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: run_id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(run_id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: run_id,
                message,
            })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("provider"), "model-B", None)
            .unwrap();
        journal
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let branch_b = journal.head();
        let model_b = Arc::new(EchoModel(AtomicUsize::new(0)));
        let model_a = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model_b.clone(), "model-B")
            .provider("provider")
            .unwrap()
            .build(journal)
            .unwrap();
        assert!(
            session
                .start()
                .await
                .unwrap_err()
                .to_string()
                .contains("requires registered model model-A")
        );
        assert_eq!(session.journal().unwrap().head(), branch_b);
        assert_eq!(
            session.journal().unwrap().pending_custom_trigger(),
            Some(run_id)
        );
        session
            .register_provider_branch_model("provider", "model-A", model_a.clone())
            .unwrap();
        session.start().await.unwrap();
        assert_eq!(session.journal().unwrap().head(), branch_b);
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        assert_eq!(model_a.0.load(Ordering::SeqCst), 1);
        assert_eq!(model_b.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tree_handoff_uses_origin_compaction_tokens_without_changing_selected_settings() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .select_provider_model(Some("origin"), "origin-model", None)
            .unwrap();
        for index in 0..3 {
            journal
                .append_user_with_images(format!("old user {index}"), vec![], None)
                .unwrap();
            journal
                .append(crate::Event::Assistant {
                    content: format!("old assistant {index}"),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
        }
        let trigger = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "handoff-compaction".into(),
            content: crate::ContextContent::Text("origin trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: trigger,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(trigger));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: trigger,
                message,
            })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal
            .select_provider_model(Some("selected"), "selected-model", None)
            .unwrap();
        journal
            .append_user_with_images("selected branch".into(), vec![], None)
            .unwrap();
        let selected_tokens = crate::CompactionTokens {
            reserve_tokens: Some(0),
            keep_recent_tokens: Some(100_000),
        };
        journal
            .auto_compaction_control()
            .set_token_settings(selected_tokens);
        let origin = Arc::new(EchoModel(AtomicUsize::new(0)));
        let selected = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(selected, "selected-model")
            .provider("selected")
            .unwrap()
            .build(journal)
            .unwrap();
        session
            .registry
            .register_session_provider_model_with_limits(
                session.session_id,
                "origin",
                "origin-model",
                origin.clone(),
                Some(Limits {
                    context_window: Some(1_000),
                    output_tokens_per_request: 16,
                    output_tokens_per_run: 1_024,
                    compaction_tokens: Some(crate::CompactionTokens {
                        reserve_tokens: Some(1_000),
                        keep_recent_tokens: Some(0),
                    }),
                    ..Limits::default()
                }),
            )
            .unwrap();
        session.start().await.unwrap();
        let journal = session.journal().unwrap();
        assert!(
            journal
                .records()
                .iter()
                .any(|record| record.run_id == Some(trigger)
                    && matches!(record.event, crate::Event::Compacted { .. }))
        );
        assert_eq!(
            journal.auto_compaction_control().token_settings(),
            selected_tokens
        );
        assert!(origin.0.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn recovery_registry_separates_providers_with_the_same_model_name() {
        let registry = Registry::default();
        let session_id = Uuid::new_v4();
        let first: Arc<dyn Model> = Arc::new(EchoModel(AtomicUsize::new(0)));
        let second: Arc<dyn Model> = Arc::new(EchoModel(AtomicUsize::new(0)));
        registry
            .register_session_provider_model_with_limits(
                session_id,
                "provider-a",
                "shared",
                first.clone(),
                Some(Limits {
                    context_window: Some(12000),
                    output_tokens_per_request: 64,
                    ..Limits::default()
                }),
            )
            .unwrap();
        registry
            .register_session_provider_model_with_limits(
                session_id,
                "provider-b",
                "shared",
                second.clone(),
                Some(Limits {
                    context_window: Some(24000),
                    output_tokens_per_request: 128,
                    ..Limits::default()
                }),
            )
            .unwrap();
        assert!(Arc::ptr_eq(
            &registry
                .provider_branch_config(session_id, "provider-a", "shared")
                .unwrap()
                .0,
            &first
        ));
        assert!(Arc::ptr_eq(
            &registry
                .provider_branch_config(session_id, "provider-b", "shared")
                .unwrap()
                .0,
            &second
        ));
        let limits_a = registry
            .provider_branch_config(session_id, "provider-a", "shared")
            .unwrap()
            .1
            .unwrap();
        let limits_b = registry
            .provider_branch_config(session_id, "provider-b", "shared")
            .unwrap()
            .1
            .unwrap();
        assert_eq!(
            (limits_a.context_window, limits_a.output_tokens_per_request),
            (Some(12000), 64)
        );
        assert_eq!(
            (limits_b.context_window, limits_b.output_tokens_per_request),
            (Some(24000), 128)
        );
        assert!(
            registry
                .provider_branch_config(Uuid::new_v4(), "provider-a", "shared")
                .is_none()
        );
    }

    #[test]
    fn branch_model_instances_are_scoped_to_the_owning_session() {
        let registry = Registry::default();
        let first: Arc<dyn Model> = Arc::new(EchoModel(AtomicUsize::new(0)));
        let second: Arc<dyn Model> = Arc::new(EchoModel(AtomicUsize::new(0)));
        let first_session = SessionBuilder::new(first.clone(), "same-name")
            .registry(registry.clone())
            .in_memory()
            .unwrap();
        let second_session = SessionBuilder::new(second.clone(), "same-name")
            .registry(registry.clone())
            .in_memory()
            .unwrap();
        let first_id = first_session.journal().unwrap().session_id();
        let second_id = second_session.journal().unwrap().session_id();
        assert!(Arc::ptr_eq(
            &registry.branch_model(first_id, "same-name").unwrap(),
            &first
        ));
        assert!(Arc::ptr_eq(
            &registry.branch_model(second_id, "same-name").unwrap(),
            &second
        ));
        drop(first_session);
        assert!(registry.branch_model(first_id, "same-name").is_none());
        assert!(Arc::ptr_eq(
            &registry.branch_model(second_id, "same-name").unwrap(),
            &second
        ));
    }

    struct BranchFailureModel {
        cancel: bool,
        entered: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl Model for BranchFailureModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            if self.cancel {
                self.entered.notify_one();
                std::future::pending().await
            } else {
                Err(Error::Model("fixture failure".into()))
            }
        }
    }
    #[tokio::test]
    async fn tree_handoff_restores_selected_branch_on_failure_and_cancellation() {
        for cancel_run in [false, true] {
            let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
            journal
                .append_user_with_images("branch A".into(), vec![], None)
                .unwrap();
            let run_id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "branch-failure".into(),
                content: crate::ContextContent::Text("trigger".into()),
                display: false,
                details: None,
            };
            journal
                .append(crate::Event::TreeMessageQueued {
                    input: crate::QueuedCustomMessage {
                        id: run_id,
                        message: message.clone(),
                        delivery: crate::CustomMessageDelivery::TriggerTurn,
                    },
                })
                .unwrap();
            journal.set_run_id(Some(run_id));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: None,
                })
                .unwrap();
            journal
                .append(crate::Event::CustomMessageDelivered {
                    id: run_id,
                    message,
                })
                .unwrap();
            journal.set_run_id(None);
            journal.checkout(1).unwrap();
            journal
                .append_user_with_images("branch B".into(), vec![], None)
                .unwrap();
            let branch_b = journal.head();
            let model = Arc::new(BranchFailureModel {
                cancel: cancel_run,
                entered: tokio::sync::Notify::new(),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .build(journal)
                .unwrap();
            let control = session.controls();
            let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(session.start(), async {
                    if cancel_run {
                        model.entered.notified().await;
                        control.abort();
                    }
                })
            })
            .await
            .unwrap();
            assert!(result.is_err());
            assert_eq!(session.journal().unwrap().head(), branch_b);
            assert!(session.messages().unwrap().iter().any(
                |message| matches!(message, Message::User { content } if content == "branch B")
            ));
        }
    }

    #[tokio::test]
    async fn tree_handoff_restores_selected_branch_when_operation_remains_pending() {
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        journal
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let run_id = Uuid::new_v4();
        let operation_id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "pending-handoff".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: run_id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(run_id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: run_id,
                message,
            })
            .unwrap();
        journal
            .append(crate::Event::Assistant {
                content: String::new(),
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: crate::ToolCall {
                        id: "job".into(),
                        name: "missing-job".into(),
                        arguments: "{}".into(),
                    },
                }],
                usage: None,
                request_id: None,
            })
            .unwrap();
        journal
            .append(crate::Event::ToolStarted {
                operation_id,
                tool_execution: None,
            })
            .unwrap();
        journal
            .append(crate::Event::ToolFinished {
                operation_id,
                outcome: crate::Outcome::Pending {
                    reference: "pending".into(),
                },
                states: Default::default(),
            })
            .unwrap();
        journal
            .append(crate::Event::Run {
                state: crate::RunState::WaitingForOperation,
                initial: None,
            })
            .unwrap();
        journal.set_run_id(None);
        // Simulate a previously selected branch from a legacy checkout.
        journal
            .append(crate::Event::Checkout { target: 1 })
            .unwrap();
        journal
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let branch_b = journal.head();
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .build(journal)
            .unwrap();
        let mut settlements = session.subscribe_run_settlement();
        assert!(
            matches!(session.start().await, Err(Error::PendingOperation(id)) if id == operation_id)
        );
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert_eq!(session.journal().unwrap().head(), branch_b);
        assert_eq!(
            session.journal().unwrap().pending_custom_trigger(),
            Some(run_id)
        );
    }

    #[tokio::test]
    async fn start_restores_interrupted_tree_handoff_without_relocking_journal() {
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        journal
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let run_id = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "handoff-start".into(),
            content: crate::ContextContent::Text("trigger".into()),
            display: false,
            details: None,
        };
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: run_id,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(run_id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: run_id,
                message,
            })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let branch_b = journal.head();
        assert!(
            journal
                .begin_tree_trigger_handoff(run_id, None, |_| Ok(()))
                .unwrap()
                .is_some()
        );
        journal.set_run_id(Some(run_id));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Completed,
                initial: None,
            })
            .unwrap();
        journal.set_run_id(None);
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .build(journal)
            .unwrap();
        session.start().await.unwrap();
        assert_eq!(session.journal().unwrap().head(), branch_b);
    }

    #[test]
    fn nested_journal_reads_return_busy_instead_of_panicking() {
        let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .in_memory()
            .unwrap();
        assert!(session.fork_at(session.journal().unwrap().head()).is_err());
        let dir = tempfile::tempdir().unwrap();
        assert!(
            session
                .fork_to(
                    session.journal().unwrap().head(),
                    dir.path().join("fork.jsonl")
                )
                .is_err()
        );
        let guard = session.journal().unwrap();
        assert!(session.statistics().is_err());
        assert!(session.pending_inputs().is_err());
        drop(guard);
    }

    #[test]
    fn interrupted_tree_handoff_reopens_on_originally_selected_branch() {
        for completed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("handoff-crash.jsonl");
            let mut journal = Session::open(&path).unwrap();
            journal
                .append_user_with_images("branch A".into(), vec![], None)
                .unwrap();
            let run_id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "handoff-crash".into(),
                content: crate::ContextContent::Text("trigger".into()),
                display: false,
                details: None,
            };
            journal
                .append(crate::Event::TreeMessageQueued {
                    input: crate::QueuedCustomMessage {
                        id: run_id,
                        message: message.clone(),
                        delivery: crate::CustomMessageDelivery::TriggerTurn,
                    },
                })
                .unwrap();
            journal.set_run_id(Some(run_id));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: None,
                })
                .unwrap();
            journal
                .append(crate::Event::CustomMessageDelivered {
                    id: run_id,
                    message,
                })
                .unwrap();
            journal.set_run_id(None);
            journal.checkout(1).unwrap();
            journal
                .append_user_with_images("branch B".into(), vec![], None)
                .unwrap();
            let branch_b = journal.head();
            assert!(
                journal
                    .begin_tree_trigger_handoff(run_id, None, |_| Ok(()))
                    .unwrap()
                    .is_some()
            );
            if completed {
                journal.set_run_id(Some(run_id));
                journal
                    .append(crate::Event::Run {
                        state: crate::RunState::Completed,
                        initial: None,
                    })
                    .unwrap();
            }
            drop(journal);
            let restored = Session::open(&path).unwrap();
            assert_eq!(restored.head(), branch_b);
            assert_eq!(
                restored.pending_custom_trigger(),
                (!completed).then_some(run_id)
            );
            let count = restored.records().len();
            drop(restored);
            let again = Session::open(&path).unwrap();
            assert_eq!(again.head(), branch_b);
            assert_eq!(again.records().len(), count);
        }
    }
    #[async_trait::async_trait]
    impl Extension for BeforeTreeMessages {
        fn id(&self) -> &str {
            "before-tree-messages"
        }
        fn handles_tree_navigation(&self) -> bool {
            true
        }
        async fn before_tree_with_host(
            &self,
            _: &crate::TreePreparation,
            _: Option<&crate::ExtensionState>,
            _: &CancellationToken,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::TreeDecision>> {
            for (content, delivery) in [
                ("tree steer", crate::CustomMessageDelivery::Steer),
                ("tree follow", crate::CustomMessageDelivery::FollowUp),
                ("tree next", crate::CustomMessageDelivery::NextTurn),
                ("tree trigger", crate::CustomMessageDelivery::TriggerTurn),
            ] {
                if delivery == crate::CustomMessageDelivery::TriggerTurn && !self.trigger {
                    continue;
                }
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "tree-before".into(),
                        content: crate::ContextContent::Text(content.into()),
                        display: false,
                        details: None,
                    },
                    delivery,
                )
                .await?;
            }
            Ok(Some(crate::TreeDecision {
                cancel: self.cancel,
                ..Default::default()
            }))
        }
    }
    struct TreeCaptureModel(Arc<Mutex<Vec<Vec<Message>>>>);
    #[async_trait::async_trait]
    impl Model for TreeCaptureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            self.0.lock().unwrap().push(request.messages);
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }
    #[tokio::test]
    async fn before_tree_queued_messages_survive_checkout_cancel_and_reopen() {
        const CHILD: &str = "PI_RS_TREE_MESSAGE_TEST_CHILD";
        let mode = match std::env::var(CHILD) {
            Ok(mode) => mode,
            Err(_) => {
                // A parent process can terminate a child even if synchronous
                // journal I/O or a current-thread runtime stalls indefinitely.
                for mode in ["memory", "file"] {
                    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                        .args(["--exact", "sdk::tests::before_tree_queued_messages_survive_checkout_cancel_and_reopen", "--nocapture"])
                        .env(CHILD, mode)
                        .spawn().unwrap();
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
                    let status = loop {
                        if let Some(status) = child.try_wait().unwrap() {
                            break status;
                        }
                        if std::time::Instant::now() >= deadline {
                            let _ = child.kill();
                            let _ = child.wait();
                            panic!("{mode} tree fixture exceeded the 180-second watchdog");
                        }
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    };
                    assert!(
                        status.success(),
                        "{mode} tree fixture child failed: {status}"
                    );
                }
                return;
            }
        };
        assert!(matches!(mode.as_str(), "memory" | "file"));
        for cancel_tree in [false, true] {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("tree-messages.jsonl");
            let builder =
                SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                    .extension(Arc::new(BeforeTreeMessages {
                        cancel: cancel_tree,
                        trigger: true,
                    }))
                    .unwrap();
            let mut session = if mode == "file" {
                builder.open(&path).unwrap()
            } else {
                builder.in_memory().unwrap()
            };
            session.prompt("first").await.unwrap();
            let selected = session
                .journal()
                .unwrap()
                .records()
                .iter()
                .find(|record| matches!(record.event, crate::Event::User { .. }))
                .unwrap()
                .id;
            let result = session
                .navigate_tree(selected, crate::TreeNavigationOptions::default())
                .await;
            if cancel_tree {
                assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
            } else {
                result.unwrap();
            }
            assert!(
                session
                    .journal()
                    .unwrap()
                    .pending_custom_trigger()
                    .is_none()
            );
            assert_eq!(
                session
                    .journal()
                    .unwrap()
                    .records()
                    .iter()
                    .filter(|record| matches!(&record.event,
                crate::Event::CustomMessage { message } if message.custom_type == "tree-before"))
                    .count(),
                2
            );
            let snapshots = requests.lock().unwrap();
            assert_eq!(snapshots.len(), 2);
            let texts: Vec<_> = snapshots[1]
                .iter()
                .filter_map(|message| match message {
                    Message::User { content } => Some(content.as_str()),
                    _ => None,
                })
                .collect();
            assert!(texts.ends_with(&["tree trigger", "tree next"]), "{texts:?}");
            drop(snapshots);
            let records = (mode == "memory").then(|| session.journal().unwrap().records().to_vec());
            drop(session);
            if let Some(records) = records {
                let mut contents = Vec::new();
                for record in &records {
                    serde_json::to_writer(&mut contents, record).unwrap();
                    contents.push(b'\n');
                }
                std::fs::write(&path, contents).unwrap();
            }
            let restored = Session::open(&path).unwrap();
            assert!(restored.pending_custom_trigger().is_none());
            assert!(restored.queued_custom_messages().is_empty());
            assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
                crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "tree-before")).count(), 2);
        }
    }
    #[tokio::test]
    async fn before_tree_next_turn_survives_checkout_reopen_and_later_branch_switch() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tree-next.jsonl");
        let mut session =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .extension(Arc::new(BeforeTreeMessages {
                    cancel: false,
                    trigger: false,
                }))
                .unwrap()
                .open(&path)
                .unwrap();
        session.prompt("first").await.unwrap();
        let selected = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .find(|record| matches!(record.event, crate::Event::User { .. }))
            .unwrap()
            .id;
        session
            .navigate_tree(selected, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(session.journal().unwrap().queued_custom_messages().len(), 1);
        let head = session.journal().unwrap().head();
        let fork = session.fork_at(head).unwrap();
        assert_eq!(fork.journal().unwrap().queued_custom_messages().len(), 1);
        drop(fork);
        drop(session);
        let mut reopened =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .open(&path)
                .unwrap();
        reopened.prompt("second").await.unwrap();
        let snapshots = requests.lock().unwrap();
        let texts: Vec<_> = snapshots[1]
            .iter()
            .filter_map(|message| match message {
                Message::User { content } => Some(content.as_str()),
                _ => None,
            })
            .collect();
        assert!(texts.ends_with(&["second", "tree next"]), "{texts:?}");
        drop(snapshots);
        reopened.checkout(selected).unwrap();
        assert!(
            reopened
                .journal()
                .unwrap()
                .queued_custom_messages()
                .is_empty()
        );
    }
    struct TreeLifecycleMessage;
    #[async_trait::async_trait]
    impl Extension for TreeLifecycleMessage {
        fn id(&self) -> &str {
            "tree-lifecycle-message"
        }
        fn handles_tree_navigation(&self) -> bool {
            true
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionTree { .. }) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "tree".into(),
                        content: crate::ContextContent::Text("tree trigger".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::TriggerTurn,
                )
                .await?;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn tree_lifecycle_trigger_runs_on_destination_branch() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tree.jsonl");
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TreeLifecycleMessage))
            .unwrap()
            .open(&path)
            .unwrap();
        session.prompt("first").await.unwrap();
        let selected = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .find(|record| matches!(record.event, crate::Event::User { .. }))
            .unwrap()
            .id;
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.navigate_tree(selected, crate::TreeNavigationOptions::default()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        assert_eq!(session.journal().unwrap().branch().iter().filter(|record|
            matches!(&record.event, crate::Event::CustomMessageDelivered { message, .. }
                if message.custom_type == "tree")).count(), 1);
        drop(session);
        let restored = Session::open(&path).unwrap();
        assert!(restored.pending_custom_trigger().is_none());
        assert_eq!(restored.branch().iter().filter(|record|
            matches!(&record.event, crate::Event::CustomMessageDelivered { message, .. }
                if message.custom_type == "tree")).count(), 1);
    }

    #[async_trait::async_trait]
    impl Extension for TreeOptionsHook {
        fn id(&self) -> &str {
            "tree-options"
        }
        fn handles_tree_navigation(&self) -> bool {
            true
        }
        async fn before_tree(
            &self,
            preparation: &crate::TreePreparation,
            _: Option<&crate::ExtensionState>,
            _: &CancellationToken,
        ) -> crate::ExtensionResult<Option<crate::TreeDecision>> {
            assert_eq!(preparation.label.as_deref(), Some("SDK summary"));
            assert!(preparation.replace_instructions);
            assert_eq!(
                preparation.custom_instructions.as_deref(),
                Some("Preserve the decision")
            );
            Ok(Some(crate::TreeDecision::default()))
        }
    }

    #[tokio::test]
    async fn tree_navigation_restores_input_and_branch_state_and_emits_the_summary() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .extension(Arc::new(InputExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        session
            .extension_command("input-test", "prefix", "branch")
            .unwrap();
        session.prompt("second").await.unwrap();
        let selected = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .find_map(|record| {
                matches!(record.event, crate::Event::User { .. }).then_some(record.id)
            })
            .unwrap();
        let result = session
            .navigate_tree(selected, crate::TreeNavigationOptions::default())
            .await
            .unwrap();
        assert_eq!(result.editor_text.as_deref(), Some("FIRST"));
        assert!(result.summary_entry.is_none());
        assert!(session.messages().unwrap().is_empty());
        session.controls().follow_up("restored").await.unwrap();
        assert_eq!(
            session.clear_queued_inputs().unwrap()[0].input.content,
            "RESTORED"
        );
        session.prompt("new branch").await.unwrap();
        session
            .register_extension(Arc::new(TreeOptionsHook))
            .unwrap();
        let mut events = session.subscribe();
        let result = session
            .navigate_tree(
                selected,
                crate::TreeNavigationOptions {
                    summary: Some(crate::BranchSummaryOptions {
                        instructions: Some("Preserve the decision"),
                        reserve_tokens: 1024,
                    }),
                    replace_instructions: true,
                    label: Some("SDK summary"),
                },
            )
            .await
            .unwrap();
        let summary = result.summary_entry.unwrap();
        assert_eq!(
            summary.parent,
            session.journal().unwrap().records()[selected as usize - 1].parent
        );
        assert!(matches!(summary.event, crate::Event::BranchSummary { .. }));
        assert_eq!(
            session.journal().unwrap().labels()[&summary.id],
            "SDK summary"
        );
        let observed: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert!(
            observed.iter().any(
                |event| matches!(event, SessionEvent::Record(record) if record.id == summary.id)
            )
        );
        assert!(observed.iter().any(|event| matches!(event, SessionEvent::Request(request)
            if matches!(request.messages.last(), Some(Message::User { content })
                if content.ends_with("\n\nPreserve the decision") && !content.contains("Create a concise summary")))));
        session.close().await.unwrap();
        assert!(
            session
                .navigate_tree(selected, crate::TreeNavigationOptions::default())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn tree_summary_can_be_aborted_through_owned_session_controls() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        let selected = session.journal().unwrap().head();
        session.prompt("second").await.unwrap();
        session
            .set_model(Arc::new(WaitingModel), "waiting")
            .unwrap();
        let head = session.journal().unwrap().head();
        let control = session.controls();
        let mut events = session.subscribe();
        let driver = async {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            control.abort();
        };
        let (result, ()) = tokio::join!(
            session.navigate_tree(
                selected,
                crate::TreeNavigationOptions {
                    summary: Some(crate::BranchSummaryOptions {
                        instructions: None,
                        reserve_tokens: 1024,
                    }),
                    ..Default::default()
                }
            ),
            driver
        );
        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(
            session
                .journal()
                .unwrap()
                .branch()
                .iter()
                .any(|record| record.id == head)
        );
        assert!(
            !session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(
                    record.event,
                    crate::Event::Checkout { .. } | crate::Event::BranchSummary { .. }
                ))
        );
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn idle_queue_clear_returns_messages_and_records_the_removal() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
        session.controls().follow_up("queued").await.unwrap();
        assert_eq!(session.pending_inputs().unwrap(), 1);
        let removed = session.clear_queued_inputs().unwrap();
        assert_eq!(removed[0].input.content, "queued");
        assert_eq!(session.pending_inputs().unwrap(), 0);
        assert!(session.messages().unwrap().is_empty());
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn compaction_controls_are_shared_with_the_run_but_isolated_on_fork() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .in_memory()
            .unwrap();
        let control = session.controls();
        assert!(session.auto_compaction_enabled());
        control.set_auto_compaction_enabled(false).unwrap();
        assert!(!session.auto_compaction_enabled());
        control
            .set_compaction_tokens(crate::CompactionTokens {
                reserve_tokens: Some(123),
                keep_recent_tokens: Some(456),
            })
            .unwrap();
        session.prompt("fork point").await.unwrap();
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert!(!fork.auto_compaction_enabled());
        assert_eq!(
            fork.journal()
                .unwrap()
                .auto_compaction_control()
                .token_settings()
                .reserve_tokens,
            Some(123)
        );
        fork.controls()
            .set_compaction_tokens(crate::CompactionTokens::default())
            .unwrap();
        assert_eq!(
            session
                .journal()
                .unwrap()
                .auto_compaction_control()
                .token_settings()
                .reserve_tokens,
            Some(123)
        );
        fork.controls().set_auto_compaction_enabled(true).unwrap();
        assert!(fork.auto_compaction_enabled());
        assert!(!session.auto_compaction_enabled());
        fork.close().await.unwrap();
        session.close().await.unwrap();
        assert!(control.set_auto_compaction_enabled(true).is_err());
    }

    #[tokio::test]
    async fn token_retention_counts_shell_context_without_creating_extra_turns() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        session.prompt("second").await.unwrap();
        session
            .session
            .try_lock()
            .unwrap()
            .append_bash_execution(crate::BashExecution {
                command: "report".into(),
                output: "x".repeat(600),
                exit_code: Some(0),
                cancelled: false,
                truncated: false,
                full_output_path: None,
                exclude_from_context: false,
            })
            .unwrap();
        let target = ("report".encode_utf16().count() as u64 + 600).div_ceil(4) + 1;
        let control = session.journal().unwrap().auto_compaction_control();
        control.set_token_settings(crate::CompactionTokens {
            reserve_tokens: None,
            keep_recent_tokens: Some(target),
        });
        assert_eq!(
            control
                .retained_turns(&session.journal().unwrap(), 1)
                .unwrap(),
            1
        );
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn configured_summary_can_retain_an_assistant_inside_a_turn() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        session.prompt("second").await.unwrap();
        session
            .controls()
            .set_compaction_tokens(crate::CompactionTokens {
                reserve_tokens: None,
                keep_recent_tokens: Some(1),
            })
            .unwrap();
        session
            .summarize_configured(Some("Keep confirmed facts."))
            .await
            .unwrap();
        let messages = session.messages().unwrap();
        assert!(matches!(&messages[0], Message::User { content } if content.contains("answer 3")));
        assert!(
            matches!(&messages[1], Message::Assistant { content, .. } if content == "answer 2")
        );
        assert_eq!(messages.len(), 2);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn reference_retention_rejects_a_small_session_without_requesting_a_summary() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "echo")
            .limits(Limits {
                context_window: Some(2048),
                output_tokens_per_request: 128,
                ..Limits::default()
            })
            .in_memory()
            .unwrap();
        session.prompt("small session").await.unwrap();
        session
            .controls()
            .set_compaction_tokens(crate::CompactionTokens::pi_defaults())
            .unwrap();
        session.prompt("still a small session").await.unwrap();
        let error = session.summarize_configured(None).await.unwrap_err();
        assert!(error.to_string().contains("Nothing to compact"));
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert!(
            !session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(record.event, crate::Event::Compacted { .. }))
        );
        session.summarize(0).await.unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 3);
        session.close().await.unwrap();
    }

    struct CompactionHookMessages;
    #[async_trait::async_trait]
    impl Extension for CompactionHookMessages {
        fn id(&self) -> &str {
            "compaction-hook-messages"
        }
        async fn before_compaction_with_host(
            &self,
            _: &mut Compaction,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::Decision> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "compact-hook".into(),
                    content: crate::ContextContent::Text("before".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            Ok(crate::Decision::Allow)
        }
        async fn after_compaction_with_host(
            &self,
            _: &Compaction,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::ExtensionState>> {
            for (content, delivery) in [
                ("compact next", crate::CustomMessageDelivery::NextTurn),
                ("compact trigger", crate::CustomMessageDelivery::TriggerTurn),
            ] {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "compact-hook".into(),
                        content: crate::ContextContent::Text(content.into()),
                        display: false,
                        details: None,
                    },
                    delivery,
                )
                .await?;
            }
            Ok(None)
        }
    }
    #[tokio::test]
    async fn summary_compaction_hooks_journal_reentrant_messages_and_trigger() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("compaction-hooks.jsonl");
        let mut session =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .extension(Arc::new(CompactionHookMessages))
                .unwrap()
                .open(&path)
                .unwrap();
        session.prompt("first").await.unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.summarize(0))
            .await
            .unwrap()
            .unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        let snapshots = requests.lock().unwrap();
        assert_eq!(snapshots.len(), 3);
        let texts: Vec<_> = snapshots[2]
            .iter()
            .filter_map(|message| match message {
                Message::User { content } => Some(content.as_str()),
                _ => None,
            })
            .collect();
        assert!(
            texts.ends_with(&["compact trigger", "compact next"]),
            "{texts:?}"
        );
        drop(snapshots);
        drop(session);
        let restored = Session::open(&path).unwrap();
        assert!(restored.pending_custom_trigger().is_none());
        assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "compact-hook")).count(), 2);
    }

    #[tokio::test]
    async fn supplied_compaction_summary_can_service_host_calls() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut session =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .extension(Arc::new(CompactionHookMessages))
                .unwrap()
                .in_memory()
                .unwrap();
        session.prompt("first").await.unwrap();
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.compact_with_hooks(Compaction {
                summary: "supplied".into(),
                keep_turns: 0,
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let snapshots = requests.lock().unwrap();
        assert_eq!(snapshots.len(), 2);
        let texts: Vec<_> = snapshots[1]
            .iter()
            .filter_map(|message| match message {
                Message::User { content } => Some(content.as_str()),
                _ => None,
            })
            .collect();
        assert!(
            texts.ends_with(&["compact trigger", "compact next"]),
            "{texts:?}"
        );
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn synchronous_sdk_compact_services_reentrant_hooks_and_trigger() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut session =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .extension(Arc::new(CompactionHookMessages))
                .unwrap()
                .in_memory()
                .unwrap();
        session.prompt("first").await.unwrap();
        session
            .compact(Compaction {
                summary: "supplied".into(),
                keep_turns: 0,
            })
            .unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        let snapshots = requests.lock().unwrap();
        assert_eq!(snapshots.len(), 2);
        let texts: Vec<_> = snapshots[1]
            .iter()
            .filter_map(|message| match message {
                Message::User { content } => Some(content.as_str()),
                _ => None,
            })
            .collect();
        assert!(
            texts.ends_with(&["compact trigger", "compact next"]),
            "{texts:?}"
        );
    }

    struct ReentrantCompactionControl(Arc<Mutex<Option<SessionControl>>>);
    #[async_trait::async_trait]
    impl Extension for ReentrantCompactionControl {
        fn id(&self) -> &str {
            "reentrant-compaction-control"
        }
        async fn before_compaction_with_host(
            &self,
            _: &mut Compaction,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::Decision> {
            let control = self.0.lock().unwrap().clone().expect("control installed");
            control
                .steer("control input")
                .await
                .map_err(|error| error.to_string())?;
            Ok(crate::Decision::Allow)
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn synchronous_compaction_services_reentrant_control_input_hook() {
        let slot = Arc::new(Mutex::new(None));
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .limits(Limits {
                tool_timeout: std::time::Duration::from_secs(1),
                ..Limits::default()
            })
            .extension(Arc::new(InputMessageHook))
            .unwrap()
            .extension(Arc::new(ReentrantCompactionControl(slot.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        *slot.lock().unwrap() = Some(session.controls());
        session.prompt("first").await.unwrap();
        session
            .compact(Compaction {
                summary: "summary".into(),
                keep_turns: 0,
            })
            .unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .queued_custom_messages()
                .iter()
                .any(|(_, message)| message.message.content
                    == crate::ContextContent::Text("streaming hook".into()))
        );
        assert!(
            session
                .journal()
                .unwrap()
                .queued_inputs()
                .iter()
                .any(|input| input.input.content == "control input")
        );
    }

    struct NeverReturningCompaction(Arc<std::sync::atomic::AtomicBool>);
    #[async_trait::async_trait]
    impl Extension for NeverReturningCompaction {
        fn id(&self) -> &str {
            "never-returning-compaction"
        }
        async fn before_compaction_with_host(
            &self,
            _: &mut Compaction,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::Decision> {
            let released = self.0.clone();
            tokio::task::spawn_blocking(move || {
                while !released.load(Ordering::SeqCst) {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
            });
            std::future::pending().await
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn synchronous_compaction_times_out_unresponsive_hook() {
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watchdog = released.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            watchdog.store(true, Ordering::SeqCst);
        });
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .limits(Limits {
                tool_timeout: std::time::Duration::from_millis(30),
                ..Limits::default()
            })
            .extension(Arc::new(NeverReturningCompaction(released.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        let started = std::time::Instant::now();
        let error = session
            .compact(Compaction {
                summary: "summary".into(),
                keep_turns: 0,
            })
            .unwrap_err();
        released.store(true, Ordering::SeqCst);
        assert!(error.to_string().contains("compaction hook timed out"));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
    }

    struct CompactionLifecycleMessage;
    #[async_trait::async_trait]
    impl Extension for CompactionLifecycleMessage {
        fn id(&self) -> &str {
            "compaction-lifecycle-message"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(
                event,
                crate::LifecycleEvent::SessionCompact { .. }
                    | crate::LifecycleEvent::SessionCompactFailed { .. }
            ) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "compaction-lifecycle".into(),
                        content: crate::ContextContent::Text("after compact".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::TriggerTurn,
                )
                .await?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn compaction_lifecycle_trigger_is_journaled_and_runs_after_summary() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("compact.jsonl");
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(CompactionLifecycleMessage))
            .unwrap()
            .open(&path)
            .unwrap();
        session.prompt("first").await.unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.summarize(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 3);
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
        drop(session);
        let restored = Session::open(&path).unwrap();
        assert!(restored.pending_custom_trigger().is_none());
        assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "compaction-lifecycle")).count(), 1);
    }

    #[tokio::test]
    async fn failed_compaction_preserves_error_and_drains_lifecycle_trigger() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(CompactionLifecycleMessage))
            .unwrap()
            .in_memory()
            .unwrap();
        let result =
            platform_time::timeout(std::time::Duration::from_secs(3), session.summarize(0))
                .await
                .unwrap();
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Nothing to compact")
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
    }

    struct StatisticsModel {
        slow_discovery: bool,
        discoveries: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Model for StatisticsModel {
        async fn context_window(&self, _: &str) -> Option<u32> {
            self.discoveries.fetch_add(1, Ordering::SeqCst);
            if self.slow_discovery {
                std::future::pending::<()>().await;
            }
            Some(8192)
        }
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Metadata(crate::ModelMetadata {
                    cached_input_tokens: Some(2),
                    cost_usd: serde_json::Number::from_f64(0.125),
                    ..Default::default()
                })),
                Ok(ModelEvent::Text("answer".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: Some(crate::Usage {
                        input_tokens: 10,
                        output_tokens: 3,
                    }),
                }),
            ])))
        }
    }

    #[tokio::test]
    async fn sdk_fork_messages_use_original_text_across_reopened_branches() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.jsonl");
        let builder = || SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fork");
        let session = builder().open(&path).unwrap();
        let image = crate::ImageContent {
            data: "aW1hZ2U=".into(),
            mime_type: "image/png".into(),
        };
        let expected = {
            let mut journal = session.journal().unwrap();
            journal
                .append_user_with_images("root".into(), vec![], None)
                .unwrap();
            let root = journal.head();
            let first = journal
                .append(crate::Event::User {
                    content: "  ".into(),
                    input_id: None,
                })
                .unwrap()
                .id;
            journal
                .append_user_with_images(String::new(), vec![image.clone()], None)
                .unwrap();
            journal.checkout(root).unwrap();
            journal
                .append_user_with_images("second branch".into(), vec![image], None)
                .unwrap();
            let second = journal.head();
            journal
                .edit_context(second, Some(crate::ContextContent::Text("edited".into())))
                .unwrap();
            assert!(session.fork_messages().is_err());
            [
                crate::ForkMessage {
                    entry_id: root,
                    text: "root".into(),
                },
                crate::ForkMessage {
                    entry_id: first,
                    text: "  ".into(),
                },
                crate::ForkMessage {
                    entry_id: second,
                    text: "second branch".into(),
                },
            ]
        };
        drop(session);

        let mut session = builder().open(&path).unwrap();
        assert_eq!(session.fork_messages().unwrap(), expected);
        assert_eq!(
            serde_json::to_value(&expected[2]).unwrap(),
            serde_json::json!({"entryId":expected[2].entry_id, "text":"second branch"})
        );

        let mut fork = session
            .fork_with_hooks(expected[2].entry_id, crate::ForkPosition::Before, None)
            .await
            .unwrap();
        assert_eq!(fork.fork_messages().unwrap().len(), 1);
        assert_eq!(fork.fork_messages().unwrap()[0].text, "root");
        assert_eq!(session.fork_messages().unwrap(), expected);
        fork.close().await.unwrap();
        session.close().await.unwrap();
        assert!(session.fork_messages().is_err());
    }

    #[tokio::test]
    async fn sdk_session_stats_combine_all_branch_totals_with_current_context() {
        let mut session = SessionBuilder::new(
            Arc::new(StatisticsModel {
                slow_discovery: false,
                discoveries: AtomicUsize::new(0),
            }),
            "stats",
        )
        .limits(Limits {
            context_window: Some(4096),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
        assert_eq!(session.statistics().unwrap().cost, Some(0.0));
        session.prompt("hello").await.unwrap();
        let snapshot = session.session_stats().unwrap();
        let stats = snapshot.totals;
        assert_eq!(stats, session.statistics().unwrap());
        assert_eq!(stats, session.journal().unwrap().statistics());
        assert_eq!(stats.session_id, session.journal().unwrap().session_id());
        assert_eq!(snapshot.session_id, stats.session_id.to_string());
        assert_eq!(snapshot.session_file, None);
        assert_eq!((stats.user_messages, stats.assistant_messages), (1, 1));
        assert_eq!(
            (
                stats.tokens.input,
                stats.tokens.cache_read,
                stats.tokens.output,
                stats.tokens.total
            ),
            (8, 2, 3, 13)
        );
        assert_eq!(stats.cost, Some(0.125));
        let usage = session.context_usage().await.unwrap().unwrap();
        assert_eq!((usage.context_window, usage.tokens), (4096, Some(13)));
        assert_eq!(usage.percent, Some(13.0 / 4096.0 * 100.0));
        assert_eq!(snapshot.context_usage.as_ref(), Some(&usage));
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert_eq!(fork.statistics().unwrap().tokens, stats.tokens);
        assert_ne!(fork.statistics().unwrap().session_id, stats.session_id);
        session.summarize(0).await.unwrap();
        let compacted = session.session_stats().unwrap();
        assert_eq!(compacted.totals.tokens.total, 26);
        assert_eq!(compacted.context_usage.unwrap().tokens, None);
        let compacted_head = session.journal().unwrap().head();
        session.checkout(head).unwrap();
        let checked_out = session.session_stats().unwrap();
        assert_eq!(checked_out.totals, compacted.totals);
        assert_eq!(checked_out.context_usage, Some(usage));
        session.prompt("alternate branch").await.unwrap();
        session.checkout(compacted_head).unwrap();
        let restored = session.session_stats().unwrap();
        assert_eq!(restored.totals.tokens.total, 39);
        assert_eq!(
            (
                restored.totals.user_messages,
                restored.totals.assistant_messages
            ),
            (2, 2)
        );
        assert_eq!(restored.context_usage.unwrap().tokens, None);
        fork.close().await.unwrap();
        session.close().await.unwrap();
        assert!(session.context_usage().await.is_err());
        assert!(session.session_stats().is_err());
    }

    #[tokio::test]
    async fn sdk_context_discovery_is_bounded_and_used_without_an_override() {
        let model = Arc::new(StatisticsModel {
            slow_discovery: false,
            discoveries: AtomicUsize::new(0),
        });
        let mut session = SessionBuilder::new(model.clone(), "stats")
            .in_memory()
            .unwrap();
        assert_eq!(session.session_stats().unwrap().context_usage, None);
        assert_eq!(model.discoveries.load(Ordering::SeqCst), 0);
        assert_eq!(
            session
                .context_usage()
                .await
                .unwrap()
                .unwrap()
                .context_window,
            8192
        );
        assert_eq!(model.discoveries.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
        let mut session = SessionBuilder::new(
            Arc::new(StatisticsModel {
                slow_discovery: true,
                discoveries: AtomicUsize::new(0),
            }),
            "stats",
        )
        .limits(Limits {
            model_timeout: std::time::Duration::from_millis(5),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
        assert_eq!(session.context_usage().await.unwrap(), None);
        session.close().await.unwrap();
    }

    struct EchoModel(AtomicUsize);
    #[async_trait::async_trait]
    impl Model for EchoModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            let count = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text(format!("answer {count}"))),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }

    #[tokio::test]
    async fn sdk_last_assistant_text_treats_custom_finish_reason_without_calls_as_stop() {
        struct CustomFinish;
        #[async_trait::async_trait]
        impl Model for CustomFinish {
            async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("reply".into())),
                    Ok(ModelEvent::Metadata(crate::ModelMetadata {
                        finish_reason: Some("vendor-complete".into()),
                        ..Default::default()
                    })),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }
        let mut session = SessionBuilder::new(Arc::new(CustomFinish), "fixture")
            .in_memory()
            .unwrap();
        session.prompt("older").await.unwrap();
        session.prompt("newer").await.unwrap();
        let mut journal = session.journal().unwrap();
        let target = journal.current_message_entries().last().unwrap().0;
        journal
            .edit_context(target, Some(crate::ContextContent::Blocks(vec![])))
            .unwrap();
        drop(journal);
        assert_eq!(session.get_last_assistant_text().unwrap(), None);
    }

    #[tokio::test]
    async fn sdk_last_assistant_text_tracks_edits_branches_and_compaction() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .in_memory()
            .unwrap();
        assert_eq!(session.get_last_assistant_text().unwrap(), None);
        session.prompt("first").await.unwrap();
        let first = session.journal().unwrap().head();
        session.prompt("second").await.unwrap();
        let second = session
            .journal()
            .unwrap()
            .current_message_entries()
            .last()
            .unwrap()
            .0;
        let original = session.journal().unwrap().head();
        assert_eq!(
            session.get_last_assistant_text().unwrap().as_deref(),
            Some("answer 2")
        );

        session
            .journal()
            .unwrap()
            .edit_context(second, Some(crate::ContextContent::Blocks(vec![])))
            .unwrap();
        assert_eq!(session.get_last_assistant_text().unwrap(), None);
        session
            .journal()
            .unwrap()
            .edit_context(second, None)
            .unwrap();
        assert_eq!(
            session.get_last_assistant_text().unwrap().as_deref(),
            Some("answer 1")
        );

        session.checkout(first).unwrap();
        session.prompt("sibling").await.unwrap();
        assert_eq!(
            session.get_last_assistant_text().unwrap().as_deref(),
            Some("answer 3")
        );
        session.checkout(original).unwrap();
        session
            .journal()
            .unwrap()
            .edit_context(
                second,
                Some(crate::ContextContent::Text(
                    "\u{feff}\u{00a0}\u{0085} revised\u{3000}".into(),
                )),
            )
            .unwrap();
        assert_eq!(
            session.get_last_assistant_text().unwrap().as_deref(),
            Some("\u{0085} revised")
        );

        for (retain_from, expected) in [(Some(second), Some("\u{0085} revised")), (None, None)] {
            session
                .journal()
                .unwrap()
                .append(crate::Event::Compacted {
                    summary: "summary".into(),
                    system_prompt: None,
                    retain_from,
                    tokens_before: None,
                    states: Default::default(),
                    usage: None,
                    usage_metadata: None,
                })
                .unwrap();
            assert_eq!(
                session.get_last_assistant_text().unwrap().as_deref(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn sdk_last_assistant_text_includes_failed_and_cancelled_turn_partials() {
        struct PartialModel(AtomicUsize);
        #[async_trait::async_trait]
        impl Model for PartialModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                assert!(!request.messages.iter().any(|message| matches!(message,
                    Message::Assistant { content, .. } if content.contains("partial"))));
                let (text, error) = match self.0.fetch_add(1, Ordering::SeqCst) {
                    0 => ("failed partial", Error::Model("fixture failure".into())),
                    1 => ("cancelled partial", Error::Cancelled),
                    _ => ("\u{feff}\u{00a0}", Error::Model("fixture failure".into())),
                };
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text(text.into())),
                    Err(error),
                ])))
            }
        }
        let mut session =
            SessionBuilder::new(Arc::new(PartialModel(AtomicUsize::new(0))), "fixture")
                .in_memory()
                .unwrap();
        for (input, expected) in [
            ("fail", "failed partial"),
            ("cancel", "cancelled partial"),
            ("blank failure", "cancelled partial"),
        ] {
            assert!(session.prompt(input).await.is_err());
            assert_eq!(
                session.get_last_assistant_text().unwrap().as_deref(),
                Some(expected)
            );
            assert!(
                session
                    .messages()
                    .unwrap()
                    .iter()
                    .all(|message| !matches!(message, Message::Assistant { .. }))
            );
        }
    }

    #[tokio::test]
    async fn sdk_last_assistant_text_omits_partial_only_when_retry_is_scheduled() {
        struct RetryPartialModel {
            calls: AtomicUsize,
            terminal_text: &'static str,
        }
        #[async_trait::async_trait]
        impl Model for RetryPartialModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                assert!(request.messages.iter().all(|message| !matches!(message,
                    Message::Assistant { content, .. } if content.contains("partial"))));
                let events = match self.calls.fetch_add(1, Ordering::SeqCst) {
                    0 => vec![
                        Ok(ModelEvent::Text("previous answer".into())),
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: Some(crate::Usage {
                                input_tokens: 83,
                                output_tokens: 7,
                            }),
                        }),
                    ],
                    attempt => vec![
                        Ok(ModelEvent::Text(
                            if attempt == 1 {
                                "first partial"
                            } else {
                                self.terminal_text
                            }
                            .into(),
                        )),
                        Err(Error::RetryableModel("fixture failure".into())),
                    ],
                };
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        for (retry, cancel, terminal_text, expected) in [
            (false, false, "", "first partial"),
            (true, true, "", "previous answer"),
            (true, false, "", "previous answer"),
            (true, false, "terminal partial", "terminal partial"),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("retry.jsonl");
            let model = Arc::new(RetryPartialModel {
                calls: AtomicUsize::new(0),
                terminal_text,
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .open(&path)
                .unwrap();
            let controls = session.controls();
            controls
                .set_retry_settings(crate::RetrySettings {
                    enabled: retry,
                    max_retries: 1,
                    base_delay_ms: if cancel { 60_000 } else { 0 },
                    max_agent_delay_ms: 60_000,
                })
                .unwrap();
            session
                .journal()
                .unwrap()
                .append(crate::Event::Assistant {
                    content: String::new(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            session.prompt("first question").await.unwrap();
            let mut first_partial = None;
            let mut omission_committed = false;
            let error = session
                .prompt_with_observer("second question", &mut |notification| match notification {
                    crate::Notification::Committed(record) => match &record.event {
                        crate::Event::ModelFinished {
                            partial,
                            failure: Some(crate::ModelFailure::Retryable),
                            usage: crate::UsageReport::Unconfirmed,
                            ..
                        } if partial == "first partial" => first_partial = Some(record.id),
                        crate::Event::SourceEntry { format, .. }
                            if format == crate::journal::RETRY_SCHEDULED =>
                        {
                            omission_committed = true
                        }
                        _ => {}
                    },
                    crate::Notification::Retry(crate::RetryEvent::Start { .. }) => {
                        assert!(omission_committed);
                        if cancel {
                            controls.abort_retry().unwrap();
                        }
                    }
                    _ => {}
                })
                .await
                .unwrap_err();
            assert_eq!(matches!(error, Error::Cancelled), cancel);
            assert_eq!(omission_committed, retry);
            assert_eq!(
                model.calls.load(Ordering::SeqCst),
                if retry && !cancel { 3 } else { 2 }
            );
            assert_eq!(
                session.get_last_assistant_text().unwrap().as_deref(),
                Some(expected)
            );
            drop(session);

            let reopened = SessionBuilder::new(model, "fixture").open(&path).unwrap();
            assert_eq!(
                reopened.get_last_assistant_text().unwrap().as_deref(),
                Some(expected)
            );
            let journal = reopened.journal().unwrap();
            assert_eq!(journal.context_budget_estimate().usage_tokens, 90);
            assert_eq!(journal.context_usage_estimate().usage_tokens, 90);
            assert!(
                !journal
                    .records()
                    .iter()
                    .any(|record| matches!(record.event, crate::Event::ContextEdited { .. }))
            );
            let partial = &journal.records()[first_partial.unwrap() as usize - 1];
            assert!(matches!(&partial.event,
                crate::Event::ModelFinished { partial, usage: crate::UsageReport::Unconfirmed, .. }
                    if partial == "first partial"));
            assert!(
                journal
                    .current_messages()
                    .iter()
                    .all(|message| !matches!(message,
                Message::Assistant { content, .. } if content.contains("partial")))
            );
            assert!(
                journal
                    .current_messages()
                    .iter()
                    .any(|message| matches!(message,
                Message::Assistant { content, .. } if content.is_empty()))
            );
            if retry && cancel {
                let mut records = journal.records().to_vec();
                let marker = records.iter_mut().find(|record| matches!(&record.event,
                    crate::Event::SourceEntry { format, .. } if format == crate::journal::RETRY_SCHEDULED)).unwrap();
                marker.event = crate::Event::ContextEdited {
                    target: partial.id,
                    replacement: None,
                };
                let legacy = Session::from_records(records).unwrap();
                assert_eq!(
                    legacy.last_assistant_text().as_deref(),
                    Some("previous answer")
                );
                assert_eq!(
                    legacy.context_budget_estimate(),
                    journal.context_budget_estimate()
                );
                assert_eq!(
                    legacy.context_usage_estimate(),
                    journal.context_usage_estimate()
                );
                assert_eq!(legacy.current_messages(), journal.current_messages());

                let mut before_retry = Session::from_records(journal.records().to_vec()).unwrap();
                before_retry.checkout(partial.id).unwrap();
                assert_eq!(
                    before_retry.last_assistant_text().as_deref(),
                    Some("first partial")
                );
            }
        }
    }

    struct ResumeSettlementModel {
        summary_id: Uuid,
        attempts: std::sync::Mutex<Vec<(Uuid, crate::UsageReport, crate::ModelMetadata)>>,
        calls: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Model for ResumeSettlementModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("answer".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
        async fn record_usage_with_metadata(
            &self,
            id: Uuid,
            usage: &crate::UsageReport,
            metadata: &crate::ModelMetadata,
        ) -> Result<()> {
            if id == self.summary_id {
                let mut attempts = self.attempts.lock().unwrap();
                attempts.push((id, usage.clone(), metadata.clone()));
                if attempts.len() == 1 {
                    return Err(Error::RetryableModel("settlement unavailable".into()));
                }
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn sdk_resume_reopens_and_settles_saved_overflow_summaries() {
        use crate::journal::{Event, RecordedReply, RunState};
        for (silent, retried) in [(false, false), (true, false), (false, true), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("resume.jsonl");
            let run_id = Uuid::new_v4();
            let turn_id = Uuid::new_v4();
            let summary_id = Uuid::new_v4();
            let steering_id = Uuid::new_v4();
            let mut journal = Session::open(&path).unwrap();
            journal.select_model("fixture", None).unwrap();
            journal
                .append(Event::User {
                    content: "old".into(),
                    input_id: None,
                })
                .unwrap();
            journal
                .append(Event::Assistant {
                    content: "old reply".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            journal.set_run_id(Some(run_id));
            journal
                .append(Event::Run {
                    state: RunState::Running,
                    initial: Some("new".into()),
                })
                .unwrap();
            let boundary = journal
                .append(Event::User {
                    content: "new".into(),
                    input_id: Some(run_id),
                })
                .unwrap()
                .id;
            if silent {
                journal
                    .append(Event::ModelRequested {
                        model: "fixture".into(),
                        messages: 1,
                        tools: 0,
                        max_output_tokens: 16,
                        request_id: Some(turn_id),
                        context_head: None,
                        context_sha256: None,
                        context_transformed: None,
                        context_configuration_sha256: None,
                        tool_decision: None,
                    })
                    .unwrap();
                journal
                    .append(Event::ModelFinished {
                        request_id: turn_id,
                        metadata: Default::default(),
                        usage: crate::UsageReport::Measured {
                            usage: crate::Usage {
                                input_tokens: 1001,
                                output_tokens: 2,
                            },
                        },
                        failure: None,
                        partial: String::new(),
                        reply: Some(RecordedReply {
                            content: "answer".into(),
                            invocations: vec![],
                            advertised_tools: vec![],
                            max_output_tokens: 16,
                        }),
                    })
                    .unwrap();
                journal
                    .append(Event::Assistant {
                        content: "answer".into(),
                        invocations: vec![],
                        usage: Some(crate::Usage {
                            input_tokens: 1001,
                            output_tokens: 2,
                        }),
                        request_id: Some(turn_id),
                    })
                    .unwrap();
            }
            journal
                .append(Event::SourceEntry {
                    format: if silent {
                        "pi-rs:silent-overflow"
                    } else {
                        "pi-rs:overflow-recovery"
                    }
                    .into(),
                    entry: serde_json::json!({"requestId":turn_id}),
                })
                .unwrap();
            if retried {
                let first_attempt = Uuid::new_v4();
                journal
                    .append(Event::SourceEntry {
                        format: "pi-rs:overflow-retention-v1".into(),
                        entry: serde_json::json!({"boundary":boundary,"keepTurns":1,"splitTurn":false}),
                    })
                    .unwrap();
                journal
                    .append(Event::ModelRequested {
                        model: "fixture".into(),
                        messages: 1,
                        tools: 0,
                        max_output_tokens: 16,
                        request_id: Some(first_attempt),
                        context_head: None,
                        context_sha256: None,
                        context_transformed: None,
                        context_configuration_sha256: None,
                        tool_decision: None,
                    })
                    .unwrap();
                journal
                    .append(Event::ModelFinished {
                        request_id: first_attempt,
                        metadata: Default::default(),
                        usage: crate::UsageReport::Unconfirmed,
                        failure: Some(crate::ModelFailure::Retryable),
                        partial: String::new(),
                        reply: None,
                    })
                    .unwrap();
            }
            journal
                .append(Event::SourceEntry {
                    format: "pi-rs:overflow-retention-v1".into(),
                    entry: serde_json::json!({"boundary":boundary,"keepTurns":1,"splitTurn":false}),
                })
                .unwrap();
            journal
                .append(Event::ModelRequested {
                    model: "fixture".into(),
                    messages: 1,
                    tools: 0,
                    max_output_tokens: 16,
                    request_id: Some(summary_id),
                    context_head: None,
                    context_sha256: None,
                    context_transformed: None,
                    context_configuration_sha256: None,
                    tool_decision: None,
                })
                .unwrap();
            journal
                .append(Event::ModelFinished {
                    request_id: summary_id,
                    metadata: crate::ModelMetadata {
                        finish_reason: Some("stop".into()),
                        ..Default::default()
                    },
                    usage: crate::UsageReport::Measured {
                        usage: crate::Usage {
                            input_tokens: 9,
                            output_tokens: 3,
                        },
                    },
                    failure: None,
                    partial: "saved summary".into(),
                    reply: None,
                })
                .unwrap();
            if !silent {
                journal
                    .append(Event::InputQueued {
                        input: crate::QueuedInput {
                            id: steering_id,
                            kind: crate::InputKind::Steer,
                            content: "after recovery".into(),
                        },
                    })
                    .unwrap();
            }
            drop(journal);
            let model = Arc::new(ResumeSettlementModel {
                summary_id,
                attempts: std::sync::Mutex::new(Vec::new()),
                calls: AtomicUsize::new(0),
            });
            let limits = Limits {
                context_window: Some(1000),
                output_tokens_per_request: 16,
                model_requests: 2 + usize::from(retried),
                compaction_tokens: Some(crate::CompactionTokens {
                    reserve_tokens: Some(0),
                    keep_recent_tokens: None,
                }),
                ..Limits::default()
            };
            // Startup would append immediate context; recovery must be
            // classified before this callback can invalidate the summary.
            let guarded_model = Arc::new(ResumeSettlementModel {
                summary_id,
                attempts: std::sync::Mutex::new(Vec::new()),
                calls: AtomicUsize::new(0),
            });
            let mut guarded = SessionBuilder::new(guarded_model.clone(), "default")
                .branch_model("fixture", guarded_model.clone())
                .unwrap()
                .extension(Arc::new(IdleLifecycleMessages))
                .unwrap()
                .limits(limits.clone())
                .open(&path)
                .unwrap();
            assert!(
                guarded
                    .start()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("pending compaction recovery")
            );
            assert!(
                guarded
                    .prompt("new prompt")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("pending compaction recovery")
            );
            assert!(
                guarded
                    .resume()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("settlement unavailable")
            );
            guarded.close().await.unwrap();
            drop(guarded);
            let mut guarded = SessionBuilder::new(guarded_model.clone(), "default")
                .branch_model("fixture", guarded_model.clone())
                .unwrap()
                .extension(Arc::new(IdleLifecycleMessages))
                .unwrap()
                .limits(limits.clone())
                .open(&path)
                .unwrap();
            assert!(
                guarded
                    .resume()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("reconciliation")
            );
            assert!(
                !guarded
                    .journal()
                    .unwrap()
                    .records()
                    .iter()
                    .any(|record| matches!(&record.event,
                Event::CustomMessage { message, .. } if message.custom_type == "lifecycle"))
            );
            assert_eq!(guarded_model.calls.load(Ordering::SeqCst), 0);
            assert_eq!(guarded_model.attempts.lock().unwrap().len(), 2);
            guarded.close().await.unwrap();
            drop(guarded);
            let mut session = SessionBuilder::new(model.clone(), "default")
                .branch_model("fixture", model.clone())
                .unwrap()
                .limits(limits.clone())
                .open(&path)
                .unwrap();
            assert!(
                session
                    .resume()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("settlement unavailable")
            );
            assert!(
                !session
                    .journal()
                    .unwrap()
                    .records()
                    .iter()
                    .any(|r| matches!(r.event, Event::Compacted { .. }))
            );
            session.close().await.unwrap();
            drop(session);
            let mut session = SessionBuilder::new(model.clone(), "default")
                .branch_model("fixture", model.clone())
                .unwrap()
                .limits(limits)
                .open(&path)
                .unwrap();
            let mut compactions = session.subscribe_compaction();
            assert_eq!(session.resume().await.unwrap(), "answer");
            assert!(matches!(
                &*compactions.try_recv().unwrap(),
                CompactionEvent::Started {
                    reason: crate::CompactionTrigger::Overflow
                }
            ));
            assert!(matches!(&*compactions.try_recv().unwrap(),
                CompactionEvent::Ended { reason: crate::CompactionTrigger::Overflow,
                    result: Some(result), will_retry, aborted: false, error_message: None }
                if *will_retry != silent && matches!(&result.entry.event,
                    Event::Compacted { summary, .. } if summary == "saved summary")
            ));
            assert!(matches!(
                compactions.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
            assert_eq!(model.calls.load(Ordering::SeqCst), usize::from(!silent));
            {
                let attempts = model.attempts.lock().unwrap();
                assert_eq!(attempts.len(), 2);
                assert!(attempts.iter().all(|(id, usage, metadata)| *id == summary_id && matches!(usage, crate::UsageReport::Measured { usage } if usage.input_tokens == 9 && usage.output_tokens == 3) && metadata.finish_reason.as_deref() == Some("stop")));
            }
            assert!(session.journal().unwrap().records().iter().any(|r| matches!(&r.event, Event::Compacted { summary, .. } if summary == "saved summary")));
            if !silent {
                let journal = session.journal().unwrap();
                let compacted = journal.records().iter().position(|record| matches!(&record.event, Event::Compacted { summary, .. } if summary == "saved summary")).unwrap();
                let delivered = journal.records().iter().position(|record| matches!(&record.event, Event::User { input_id: Some(id), .. } if *id == steering_id)).unwrap();
                assert!(compacted < delivered);
            }
            assert_eq!(session.resume().await.unwrap(), "answer");
            assert_eq!(model.calls.load(Ordering::SeqCst), usize::from(!silent));
            assert_eq!(model.attempts.lock().unwrap().len(), 2);
            session.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn sdk_resume_handles_interrupted_compaction_markers_without_duplicate_requests() {
        use crate::journal::{Event, RecordedReply, RunState};
        for silent in [false, true] {
            for started in [false, true] {
                let summary_id = Uuid::new_v4();
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("interrupted.jsonl");
                let run_id = Uuid::new_v4();
                let turn_id = Uuid::new_v4();
                let mut journal = Session::open(&path).unwrap();
                journal
                    .append(Event::User {
                        content: "old".into(),
                        input_id: None,
                    })
                    .unwrap();
                journal
                    .append(Event::Assistant {
                        content: "old reply".into(),
                        invocations: vec![],
                        usage: None,
                        request_id: None,
                    })
                    .unwrap();
                journal.set_run_id(Some(run_id));
                journal
                    .append(Event::Run {
                        state: RunState::Running,
                        initial: Some("new".into()),
                    })
                    .unwrap();
                let boundary = journal
                    .append(Event::User {
                        content: "new".into(),
                        input_id: Some(run_id),
                    })
                    .unwrap()
                    .id;
                if silent {
                    journal
                        .append(Event::ModelRequested {
                            model: "fixture".into(),
                            messages: 1,
                            tools: 0,
                            max_output_tokens: 16,
                            request_id: Some(turn_id),
                            context_head: None,
                            context_sha256: None,
                            context_transformed: None,
                            context_configuration_sha256: None,
                            tool_decision: None,
                        })
                        .unwrap();
                    journal
                        .append(Event::ModelFinished {
                            request_id: turn_id,
                            metadata: Default::default(),
                            usage: crate::UsageReport::Measured {
                                usage: crate::Usage {
                                    input_tokens: 1001,
                                    output_tokens: 2,
                                },
                            },
                            failure: None,
                            partial: String::new(),
                            reply: Some(RecordedReply {
                                content: "answer".into(),
                                invocations: vec![],
                                advertised_tools: vec![],
                                max_output_tokens: 16,
                            }),
                        })
                        .unwrap();
                    journal
                        .append(Event::Assistant {
                            content: "answer".into(),
                            invocations: vec![],
                            usage: Some(crate::Usage {
                                input_tokens: 1001,
                                output_tokens: 2,
                            }),
                            request_id: Some(turn_id),
                        })
                        .unwrap();
                }
                journal
                    .append(Event::SourceEntry {
                        format: if silent {
                            "pi-rs:silent-overflow"
                        } else {
                            "pi-rs:overflow-recovery"
                        }
                        .into(),
                        entry: serde_json::json!({"requestId":turn_id}),
                    })
                    .unwrap();
                if started {
                    journal.append(Event::SourceEntry { format: "pi-rs:overflow-retention-v1".into(), entry: serde_json::json!({"boundary":boundary,"keepTurns":1,"splitTurn":false}) }).unwrap();
                    journal
                        .append(Event::ModelRequested {
                            model: "fixture".into(),
                            messages: 1,
                            tools: 0,
                            max_output_tokens: 16,
                            request_id: Some(summary_id),
                            context_head: None,
                            context_sha256: None,
                            context_transformed: None,
                            context_configuration_sha256: None,
                            tool_decision: None,
                        })
                        .unwrap();
                }
                let trigger = Uuid::new_v4();
                let steering_id = Uuid::new_v4();
                if started && !silent {
                    journal
                        .append(Event::InputQueued {
                            input: crate::QueuedInput {
                                id: steering_id,
                                kind: crate::InputKind::Steer,
                                content: "queued steering".into(),
                            },
                        })
                        .unwrap();
                    journal
                        .append(Event::CustomMessageQueued {
                            input: crate::QueuedCustomMessage {
                                id: trigger,
                                delivery: crate::CustomMessageDelivery::TriggerTurn,
                                message: crate::CustomMessage {
                                    custom_type: "queued".into(),
                                    content: crate::ContextContent::Text("later".into()),
                                    display: false,
                                    details: None,
                                },
                            },
                        })
                        .unwrap();
                }
                drop(journal);
                let model = Arc::new(ResumeSettlementModel {
                    summary_id,
                    attempts: std::sync::Mutex::new(Vec::new()),
                    calls: AtomicUsize::new(0),
                });
                let mut session = SessionBuilder::new(model.clone(), "fixture")
                    .limits(Limits {
                        context_window: if silent && !started { None } else { Some(1000) },
                        output_tokens_per_request: 16,
                        model_requests: 3,
                        compaction_tokens: Some(crate::CompactionTokens {
                            reserve_tokens: Some(0),
                            keep_recent_tokens: None,
                        }),
                        ..Limits::default()
                    })
                    .open(&path)
                    .unwrap();
                if silent && started {
                    session
                        .controls()
                        .set_auto_compaction_enabled(false)
                        .unwrap();
                }
                if started {
                    assert!(
                        session
                            .resume()
                            .await
                            .unwrap_err()
                            .to_string()
                            .contains("settlement unavailable")
                    );
                    assert!(!session.journal().unwrap().records().iter().any(|r| matches!(&r.event, Event::SourceEntry { format, .. } if format == "pi-rs:silent-overflow-skipped-v1")));
                }
                let result = session.resume().await;
                if silent {
                    assert_eq!(result.unwrap(), "answer");
                    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
                } else if started {
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("requires reconciliation")
                    );
                    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
                    assert!(
                        model
                            .attempts
                            .lock()
                            .unwrap()
                            .iter()
                            .all(|(id, usage, _)| *id == summary_id
                                && matches!(usage, crate::UsageReport::Unconfirmed))
                    );
                    assert_eq!(model.attempts.lock().unwrap().len(), 2);
                    assert!(
                        session
                            .journal()
                            .unwrap()
                            .queued_inputs()
                            .iter()
                            .any(|input| input.input.id == steering_id)
                    );
                    assert!(!session.journal().unwrap().records().iter().any(|record| matches!(&record.event, Event::User { input_id: Some(id), .. } if *id == steering_id)));
                    assert_eq!(
                        session.journal().unwrap().pending_custom_trigger(),
                        Some(trigger)
                    );
                } else {
                    assert_eq!(result.unwrap(), "answer");
                    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
                }
                session.close().await.unwrap();
                drop(session);
                if silent {
                    let mut reopened = SessionBuilder::new(model.clone(), "fixture")
                        .limits(Limits {
                            context_window: Some(1000),
                            output_tokens_per_request: 16,
                            model_requests: 3,
                            compaction_tokens: Some(crate::CompactionTokens {
                                reserve_tokens: Some(0),
                                keep_recent_tokens: None,
                            }),
                            ..Limits::default()
                        })
                        .open(&path)
                        .unwrap();
                    assert_eq!(reopened.prompt("next").await.unwrap(), "answer");
                    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
                    {
                        let attempts = model.attempts.lock().unwrap();
                        if started {
                            assert_eq!(attempts.len(), 2);
                            assert!(attempts.iter().all(|(id, usage, _)| *id == summary_id
                                && matches!(usage, crate::UsageReport::Unconfirmed)));
                        } else {
                            assert!(attempts.is_empty());
                        }
                    }
                    reopened.close().await.unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn sdk_resume_recovers_overflow_before_marker_without_resending_turn() {
        use crate::journal::{Event, ModelFailure, RecordedReply, RunState};
        for length in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("before-marker.jsonl");
            let run_id = Uuid::new_v4();
            let request_id = Uuid::new_v4();
            let mut journal = Session::open(&path).unwrap();
            journal
                .append(Event::User {
                    content: "old".into(),
                    input_id: None,
                })
                .unwrap();
            journal
                .append(Event::Assistant {
                    content: "old reply".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            journal.set_run_id(Some(run_id));
            journal
                .append(Event::Run {
                    state: RunState::Running,
                    initial: Some("new".into()),
                })
                .unwrap();
            // A completed compaction from an earlier turn of the same run
            // must not hide a later pre-marker overflow.
            journal
                .append(Event::SourceEntry {
                    format: "pi-rs:overflow-recovery".into(),
                    entry: serde_json::json!({"requestId":Uuid::new_v4()}),
                })
                .unwrap();
            journal
                .append(Event::Compacted {
                    summary: "earlier summary".into(),
                    system_prompt: None,
                    retain_from: None,
                    tokens_before: None,
                    states: Default::default(),
                    usage: None,
                    usage_metadata: None,
                })
                .unwrap();
            journal
                .append(Event::User {
                    content: "intervening turn".into(),
                    input_id: None,
                })
                .unwrap();
            journal
                .append(Event::Assistant {
                    content: "intervening answer".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            journal
                .append(Event::User {
                    content: "new".into(),
                    input_id: Some(run_id),
                })
                .unwrap();
            journal
                .append(Event::ModelRequested {
                    model: "fixture".into(),
                    messages: 1,
                    tools: 0,
                    max_output_tokens: 16,
                    request_id: Some(request_id),
                    context_head: None,
                    context_sha256: None,
                    context_transformed: None,
                    context_configuration_sha256: None,
                    tool_decision: None,
                })
                .unwrap();
            journal
                .append(Event::ModelFinished {
                    request_id,
                    metadata: crate::ModelMetadata {
                        finish_reason: Some(
                            if length {
                                "length"
                            } else {
                                "pi-rs:context-overflow"
                            }
                            .into(),
                        ),
                        ..Default::default()
                    },
                    usage: if length {
                        crate::UsageReport::Measured {
                            usage: crate::Usage {
                                input_tokens: 20,
                                output_tokens: 2,
                            },
                        }
                    } else {
                        crate::UsageReport::Unconfirmed
                    },
                    failure: (!length).then_some(ModelFailure::Failed),
                    partial: String::new(),
                    reply: length.then(|| RecordedReply {
                        content: "partial".into(),
                        invocations: vec![],
                        advertised_tools: vec![],
                        max_output_tokens: 16,
                    }),
                })
                .unwrap();
            drop(journal);
            for disabled in [false, true] {
                let gate_path = dir.path().join(format!("gate-{disabled}.jsonl"));
                std::fs::copy(&path, &gate_path).unwrap();
                let gate_model = Arc::new(ResumeSettlementModel {
                    summary_id: request_id,
                    attempts: std::sync::Mutex::new(Vec::new()),
                    calls: AtomicUsize::new(0),
                });
                let limits = Limits {
                    context_window: Some(1000),
                    output_tokens_per_request: 16,
                    model_requests: if disabled { 3 } else { 0 },
                    ..Limits::default()
                };
                let mut gated = SessionBuilder::new(gate_model.clone(), "fixture")
                    .limits(limits.clone())
                    .open(&gate_path)
                    .unwrap();
                if disabled {
                    gated.controls().set_auto_compaction_enabled(false).unwrap();
                }
                assert!(
                    gated
                        .resume()
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("settlement unavailable")
                );
                gated.close().await.unwrap();
                drop(gated);
                let mut gated = SessionBuilder::new(gate_model.clone(), "fixture")
                    .limits(limits)
                    .open(&gate_path)
                    .unwrap();
                if disabled {
                    gated.controls().set_auto_compaction_enabled(false).unwrap();
                }
                let _ = gated.resume().await;
                assert_eq!(gate_model.attempts.lock().unwrap().len(), 2);
                assert_eq!(gate_model.calls.load(Ordering::SeqCst), 0);
                gated.close().await.unwrap();
            }
            let model = Arc::new(ResumeSettlementModel {
                summary_id: request_id,
                attempts: std::sync::Mutex::new(Vec::new()),
                calls: AtomicUsize::new(0),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .limits(Limits {
                    context_window: Some(1000),
                    output_tokens_per_request: 16,
                    model_requests: 3,
                    compaction_tokens: Some(crate::CompactionTokens {
                        reserve_tokens: Some(0),
                        keep_recent_tokens: None,
                    }),
                    ..Limits::default()
                })
                .open(&path)
                .unwrap();
            assert!(
                session
                    .resume()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("settlement unavailable")
            );
            assert_eq!(model.calls.load(Ordering::SeqCst), 0);
            assert_eq!(session.resume().await.unwrap(), "answer");
            assert_eq!(model.attempts.lock().unwrap().len(), 2);
            assert_eq!(
                model.calls.load(Ordering::SeqCst),
                2,
                "only summary and retry may call the model"
            );
            assert!(
                session
                    .journal()
                    .unwrap()
                    .records()
                    .iter()
                    .any(|record| matches!(record.event, Event::Compacted { .. }))
            );
            session.close().await.unwrap();
        }
    }

    struct SilentFailureModel(AtomicUsize);
    #[async_trait::async_trait]
    impl Model for SilentFailureModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let call = self.0.fetch_add(1, Ordering::SeqCst);
            if request.messages.iter().any(|message| matches!(message, crate::Message::User { content } if content.starts_with("Summarize only this older conversation"))) {
                return Err(Error::Model("summary failed".into()));
            }
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("answer".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: Some(crate::Usage {
                        input_tokens: if call == 0 { 1001 } else { 1 },
                        output_tokens: 2,
                    }),
                }),
            ])))
        }
    }

    #[tokio::test]
    async fn silent_compaction_failure_does_not_block_the_next_prompt() {
        for model_requests in [1, 3] {
            let model = Arc::new(SilentFailureModel(AtomicUsize::new(0)));
            let mut journal = Session::with_store(MemoryStore::default()).unwrap();
            journal
                .append(crate::Event::User {
                    content: "old".into(),
                    input_id: None,
                })
                .unwrap();
            journal
                .append(crate::Event::Assistant {
                    content: "old reply".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .limits(Limits {
                    context_window: Some(1000),
                    output_tokens_per_request: 16,
                    model_requests,
                    compaction_tokens: Some(crate::CompactionTokens {
                        reserve_tokens: Some(0),
                        keep_recent_tokens: None,
                    }),
                    ..Limits::default()
                })
                .build(journal)
                .unwrap();
            assert_eq!(session.prompt("new").await.unwrap(), "answer");
            assert!(session.journal().unwrap().records().iter().any(|record| matches!(&record.event, crate::Event::SourceEntry { format, .. } if format == "pi-rs:silent-overflow-skipped-v1")));
            assert_eq!(session.prompt("next").await.unwrap(), "answer");
            assert_eq!(
                model.0.load(Ordering::SeqCst),
                if model_requests == 1 { 2 } else { 3 }
            );
            session.close().await.unwrap();
        }
    }

    struct TriggerCommand;
    impl Extension for TriggerCommand {
        fn id(&self) -> &str {
            "trigger"
        }
        fn commands(&self) -> &[&str] {
            &["trigger"]
        }
        fn supports_command_effects(&self) -> bool {
            true
        }
        fn command_effects(
            &self,
            _: &str,
            _: &str,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::ExtensionCommandEffects> {
            Ok(crate::ExtensionCommandEffects {
                state: None,
                actions: vec![crate::ExtensionCommandAction::TriggerMessage {
                    message: crate::CustomMessage {
                        custom_type: "trigger".into(),
                        content: crate::ContextContent::Text("go".into()),
                        display: false,
                        details: None,
                    },
                }],
            })
        }
    }

    #[tokio::test]
    async fn extension_command_can_trigger_model_turn() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TriggerCommand))
            .unwrap()
            .in_memory()
            .unwrap();
        assert!(session.extension_command("trigger", "trigger", "").is_err());
        assert!(session.messages().unwrap().is_empty());
        assert_eq!(
            session
                .extension_command_and_run("trigger", "trigger", "")
                .await
                .unwrap()
                .as_deref(),
            Some("answer 1")
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn resume_ignores_user_input_removed_from_context() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("first").await.unwrap(), "answer 1");
        let user = session
            .session
            .try_lock()
            .unwrap()
            .append(crate::Event::User {
                content: "removed".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        session.edit_context(user, None).unwrap();
        assert_eq!(session.resume().await.unwrap(), "answer 1");
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn idle_custom_message_can_trigger_a_fresh_model_turn() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let message = |content: &str| crate::CustomMessage {
            custom_type: "extension".into(),
            content: crate::ContextContent::Text(content.into()),
            display: false,
            details: None,
        };

        assert_eq!(
            session
                .send_custom_message(message("first"), false)
                .await
                .unwrap(),
            None
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        assert_eq!(
            session
                .send_custom_message(message("second"), true)
                .await
                .unwrap()
                .as_deref(),
            Some("answer 1")
        );
        assert_eq!(
            session
                .send_custom_message(message("third"), true)
                .await
                .unwrap()
                .as_deref(),
            Some("answer 2")
        );
        let messages = session.messages().unwrap();
        assert!(matches!(&messages[0], Message::User { content } if content == "first"));
        assert!(matches!(&messages[1], Message::User { content } if content == "second"));
        assert!(matches!(&messages[3], Message::User { content } if content == "third"));
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert_eq!(session.resume().await.unwrap(), "answer 2");
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        session
            .send_custom_message(message("removed"), false)
            .await
            .unwrap();
        let removed = session.journal().unwrap().head();
        session.edit_context(removed, None).unwrap();
        assert_eq!(session.resume().await.unwrap(), "answer 2");
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        session.close().await.unwrap();
    }
    struct ClosingExtension(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Extension for ClosingExtension {
        fn id(&self) -> &str {
            "closing-test"
        }
        async fn shutdown(&self) -> crate::ExtensionResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct InputExtension;

    struct ShutdownIdleHook {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Extension for ShutdownIdleHook {
        fn id(&self) -> &str {
            "shutdown-idle-hook"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            host.send_message(
                crate::CustomMessage {
                    custom_type: "shutdown-test".into(),
                    content: crate::ContextContent::Text("trigger".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            Ok(crate::InputAction::Continue)
        }
    }

    #[tokio::test]
    async fn idle_hook_inherits_shutdown_before_and_after_registration() {
        for shutdown_before_registration in [true, false] {
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let hook = Arc::new(ShutdownIdleHook {
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                calls: AtomicUsize::new(0),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .extension(hook.clone())
                .unwrap()
                .in_memory()
                .unwrap();
            session.start().await.unwrap();
            let control = session.controls();
            let journal = if shutdown_before_registration {
                Some(session.session.lock().await)
            } else {
                None
            };
            let submit_control = control.clone();
            let submit = tokio::spawn(async move { submit_control.follow_up("queued").await });
            platform_time::timeout(std::time::Duration::from_secs(3), async {
                if shutdown_before_registration {
                    while !control.input_order.state.lock().unwrap().busy {
                        tokio::task::yield_now().await;
                    }
                } else {
                    hook.entered.notified().await;
                }
            })
            .await
            .expect("idle submission did not reach its gate");
            control.request_shutdown();
            drop(journal);
            hook.release.notify_one();
            let result = platform_time::timeout(std::time::Duration::from_secs(3), submit)
                .await
                .expect("idle submission did not settle")
                .unwrap();
            assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
            assert_eq!(
                hook.calls.load(Ordering::SeqCst),
                usize::from(!shutdown_before_registration)
            );
            assert_eq!(model.0.load(Ordering::SeqCst), 0);
            session.close().await.unwrap();
        }
    }

    #[async_trait::async_trait]
    impl Extension for InputExtension {
        fn id(&self) -> &str {
            "input-test"
        }

        fn handles_input(&self) -> bool {
            true
        }

        fn commands(&self) -> &[&str] {
            &["prefix"]
        }

        fn command(
            &self,
            _: &str,
            arguments: &str,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::ExtensionState> {
            Ok(crate::ExtensionState {
                version: 1,
                data: serde_json::json!(arguments),
            })
        }

        async fn input(
            &self,
            event: &crate::InputEvent,
            state: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            assert_eq!(event.source, crate::InputSource::Extension);
            Ok(if event.text == "handled" {
                crate::InputAction::Handled
            } else {
                let mut text = match event.streaming_behavior {
                    Some(InputKind::Steer) => "steer:".to_owned(),
                    Some(InputKind::FollowUp) => "follow-up:".to_owned(),
                    None => String::new(),
                };
                if let Some(prefix) = state.and_then(|state| state.data.as_str()) {
                    text.push_str(prefix);
                    text.push(':');
                }
                text.push_str(&event.text.to_uppercase());
                crate::InputAction::Transform { text, images: None }
            })
        }
    }

    #[tokio::test]
    async fn queued_hooks_use_branch_state_and_preserve_images() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .extension(Arc::new(InputExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        let root = session.journal().unwrap().head();
        session
            .extension_command("input-test", "prefix", "branch")
            .unwrap();
        let controls = session.controls();
        controls.follow_up("handled").await.unwrap();
        assert_eq!(session.pending_inputs().unwrap(), 0);
        let image = crate::ImageContent {
            data: "aGVsbG8=".into(),
            mime_type: "image/png".into(),
        };
        let id = controls
            .steer_with_images("fixture", vec![image.clone()])
            .await
            .unwrap();
        let queued = session.clear_queued_inputs().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].input.id, id);
        assert_eq!(queued[0].input.content, "branch:FIXTURE");
        assert_eq!(queued[0].images, vec![image]);
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        fork.controls().follow_up("forked").await.unwrap();
        assert_eq!(
            fork.clear_queued_inputs().unwrap()[0].input.content,
            "branch:FORKED"
        );
        session.checkout(root).unwrap();
        controls.follow_up("root").await.unwrap();
        assert_eq!(
            session.clear_queued_inputs().unwrap()[0].input.content,
            "ROOT"
        );
    }

    #[tokio::test]
    async fn prompt_hooks_handle_or_transform_input_without_losing_images() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "echo")
            .extension(Arc::new(InputExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        let mut events = session.subscribe();
        assert_eq!(session.prompt("handled").await.unwrap(), "");
        assert!(events.try_recv().is_err());
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        let image = crate::ImageContent {
            data: "aGVsbG8=".into(),
            mime_type: "image/png".into(),
        };
        session
            .prompt_with_images("fixture", vec![image.clone()])
            .await
            .unwrap();
        assert!(session.messages().unwrap().iter().any(|message| matches!(
            message,
            Message::UserWithImages { content, images } if content == "FIXTURE" && images.as_slice() == std::slice::from_ref(&image)
        )));
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn session_owns_history_and_events_and_consumes_queued_followups() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model, "echo").in_memory().unwrap();
        let mut events = session.subscribe();
        session
            .controls()
            .follow_up("second question")
            .await
            .unwrap();
        assert_eq!(session.prompt("first question").await.unwrap(), "answer 2");
        assert_eq!(
            session
                .messages()
                .unwrap()
                .iter()
                .filter(|message| matches!(message, Message::User { .. }))
                .count(),
            2
        );
        assert_eq!(session.pending_inputs().unwrap(), 0);
        assert!(matches!(
            events.try_recv().unwrap(),
            SessionEvent::RunStarted { .. }
        ));
        session.close().await.unwrap();
        let mut closed = false;
        while let Ok(event) = events.try_recv() {
            closed |= matches!(event, SessionEvent::Closed);
        }
        assert!(closed);
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
        assert!(session.prompt("after close").await.is_err());
        assert!(session.controls().steer("after close").await.is_err());
    }
    #[tokio::test]
    async fn persistent_fork_and_export_reopen_without_overwriting() {
        let directory = tempfile::tempdir().unwrap();
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model, "echo").in_memory().unwrap();
        session.prompt("first").await.unwrap();
        let export = directory.path().join("export.jsonl");
        session.export_jsonl(&export).unwrap();
        assert!(session.export_jsonl(&export).is_err());
        let reopened = Session::open(&export).unwrap();
        assert_eq!(
            reopened.conversation_at(reopened.head()).unwrap(),
            session.messages().unwrap()
        );
        let path = directory.path().join("fork.jsonl");
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_to(head, &path).unwrap();
        assert_ne!(
            fork.journal().unwrap().session_id(),
            session.journal().unwrap().session_id()
        );
        let head = session.journal().unwrap().head();
        assert!(session.fork_to(head, &path).is_err());
        fork.prompt("second").await.unwrap();
        fork.close().await.unwrap();
        drop(fork);
        let reopened = Session::open(&path).unwrap();
        assert_eq!(reopened.conversation_at(reopened.head()).unwrap().len(), 4);
        assert_eq!(session.messages().unwrap().len(), 2);
    }
    #[tokio::test]
    async fn shared_extensions_close_only_after_the_last_fork() {
        let closed = Arc::new(AtomicUsize::new(0));
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model, "echo")
            .extension(Arc::new(ClosingExtension(closed.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert_eq!(fork.messages().unwrap(), session.messages().unwrap());
        assert_ne!(
            fork.journal().unwrap().session_id(),
            session.journal().unwrap().session_id()
        );
        session.close().await.unwrap();
        assert_eq!(closed.load(Ordering::SeqCst), 0);
        assert_eq!(fork.prompt("continue fork").await.unwrap(), "answer 2");
        fork.close().await.unwrap();
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        fork.close().await.unwrap();
        assert_eq!(closed.load(Ordering::SeqCst), 1);
    }
    struct TaskModel;
    #[async_trait::async_trait]
    impl Model for TaskModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let finished = request.messages.iter().any(|message| matches!(message, Message::Tool { content, .. } if content == "job result"));
            let calls = if finished {
                vec![]
            } else {
                vec![crate::ToolCall {
                    id: "job-call".into(),
                    name: "job".into(),
                    arguments: "{}".into(),
                }]
            };
            let mut events = Vec::new();
            if finished {
                events.push(Ok(ModelEvent::Text("done".into())));
            }
            events.push(Ok(ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }
    struct PollingJob {
        dispatched: AtomicUsize,
        polls: AtomicUsize,
        started: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl crate::Tool for PollingJob {
        fn can_poll(&self) -> bool {
            true
        }
        fn spec(&self) -> crate::ToolSpec {
            crate::ToolSpec {
                name: "job".into(),
                description: "Test job".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            self.dispatched.fetch_add(1, Ordering::SeqCst);
            crate::Outcome::Pending {
                reference: "job-1".into(),
            }
        }
        async fn poll(
            &self,
            reference: &str,
            context: crate::ToolContext,
        ) -> Option<crate::Outcome> {
            assert_eq!(reference, "job-1");
            if self.polls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.started.notify_one();
                context.cancellation.cancelled().await;
                return None;
            }
            Some(crate::Outcome::Succeeded("job result".into()))
        }
    }
    struct JobExtension(Arc<PollingJob>);
    impl Extension for JobExtension {
        fn id(&self) -> &str {
            "job-extension"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![self.0.clone()]
        }
    }
    #[tokio::test]
    async fn sdk_tool_selection_changes_model_requests_without_unregistering_tools() {
        struct ToolNamesModel;

        #[async_trait::async_trait]
        impl Model for ToolNamesModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let names = request
                    .tools
                    .into_iter()
                    .map(|spec| spec.name)
                    .collect::<Vec<_>>();
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text(format!("tools: {}", names.join(", ")))),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }

        let mut session = SessionBuilder::new(Arc::new(ToolNamesModel), "fixture")
            .extension(Arc::new(JobExtension(Arc::new(PollingJob {
                dispatched: AtomicUsize::new(0),
                polls: AtomicUsize::new(0),
                started: tokio::sync::Notify::new(),
            }))))
            .unwrap()
            .in_memory()
            .unwrap();

        assert_eq!(session.active_tool_names(), ["job"]);
        session.set_active_tools([]).unwrap();
        assert!(session.active_tool_names().is_empty());
        assert_eq!(session.tools()[0].name, "job");
        assert!(!session.registered_tool_info()[0].active);
        assert_eq!(session.prompt("show selection").await.unwrap(), "tools: ");

        session.set_active_tools(["job".into()]).unwrap();
        assert!(session.set_active_tools(["missing".into()]).is_err());
        assert_eq!(session.active_tool_names(), ["job"]);
        assert_eq!(
            session.prompt("show new selection").await.unwrap(),
            "tools: job"
        );

        let before_checkpoint = session.journal().unwrap().head();
        session
            .journal()
            .unwrap()
            .append(crate::Event::SystemCheckpoint {
                content: "Historical context".into(),
                sections: vec![],
                tools_added: vec![],
                tools_removed: vec![],
            })
            .unwrap();

        session.set_active_tools(["job".into()]).unwrap();
        assert_eq!(session.active_tool_names(), ["job"]);
        assert_eq!(
            session.prompt("show checkpoint selection").await.unwrap(),
            "tools: "
        );

        let mut before_checkpoint = session.fork_at(before_checkpoint).unwrap();
        assert_eq!(
            before_checkpoint
                .prompt("show fork selection")
                .await
                .unwrap(),
            "tools: job"
        );

        session.close().await.unwrap();
        assert!(session.set_active_tools([]).is_err());
    }

    struct LiveKeyResultHook(bool);
    struct LiveKeyTool(bool);
    #[async_trait::async_trait]
    impl crate::Tool for LiveKeyTool {
        fn spec(&self) -> crate::ToolSpec {
            <LifecycleMessageTool as crate::Tool>::spec(&LifecycleMessageTool)
        }
        fn can_poll(&self) -> bool {
            self.0
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            if self.0 {
                crate::Outcome::Pending {
                    reference: "live".into(),
                }
            } else {
                crate::Outcome::Succeeded("done".into())
            }
        }
        async fn poll(&self, _: &str, _: crate::ToolContext) -> Option<crate::Outcome> {
            Some(crate::Outcome::Succeeded("done".into()))
        }
    }
    #[async_trait::async_trait]
    impl Extension for LiveKeyResultHook {
        fn id(&self) -> &str {
            "live-key-result"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![Arc::new(LiveKeyTool(self.0))]
        }
        fn handles_tool_result(&self) -> bool {
            true
        }
        async fn tool_result_update_with_host(
            &self,
            _: &crate::ToolCall,
            _: &crate::Outcome,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::Outcome>> {
            if !host.supports_keyed_messages() {
                return Err("keyed messages unavailable".into());
            }
            host.send_message_with_key(
                crate::CustomMessage {
                    custom_type: "live-key".into(),
                    content: crate::ContextContent::Text("result".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::NextTurn,
                "result",
            )
            .await?;
            Ok(None)
        }
    }
    #[tokio::test]
    async fn live_and_live_polled_tool_results_support_keyed_messages() {
        for polling in [false, true] {
            let mut session = SessionBuilder::new(
                Arc::new(MessageDeliveryModel(Arc::new(Mutex::new(Vec::new())))),
                "fixture",
            )
            .extension(Arc::new(LiveKeyResultHook(polling)))
            .unwrap()
            .in_memory()
            .unwrap();
            session.prompt("prompt").await.unwrap();
            assert_eq!(session.journal().unwrap().records().iter().filter(|record| matches!(&record.event,
                crate::Event::CustomMessageQueued { input } if input.message.custom_type == "live-key")).count(), 1, "polling={polling}");
        }
    }

    struct PendingMessageHook;
    struct PendingKeyedResultHook {
        paused: tokio::sync::Notify,
        calls: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Extension for PendingKeyedResultHook {
        fn id(&self) -> &str {
            "pending-keyed-result"
        }
        fn handles_tool_result(&self) -> bool {
            true
        }
        async fn tool_result_update_with_host(
            &self,
            _: &crate::ToolCall,
            _: &crate::Outcome,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::Outcome>> {
            assert!(host.supports_keyed_messages());
            host.send_message_with_key(
                crate::CustomMessage {
                    custom_type: "poll-keyed".into(),
                    content: crate::ContextContent::Text("once".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
                "result",
            )
            .await?;
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.paused.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(None)
        }
    }

    #[tokio::test]
    async fn recovered_poll_result_key_survives_crash_before_finish_tool() {
        let job = Arc::new(PollingJob {
            dispatched: AtomicUsize::new(0),
            polls: AtomicUsize::new(0),
            started: tokio::sync::Notify::new(),
        });
        let mut original = SessionBuilder::new(Arc::new(TaskModel), "task")
            .extension(Arc::new(JobExtension(job.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = original.controls();
        let (result, ()) = tokio::join!(original.prompt("start job"), async {
            job.started.notified().await;
            control.abort();
        });
        assert!(matches!(result, Err(Error::Cancelled)));
        let run_id = original
            .journal()
            .unwrap()
            .records()
            .iter()
            .find_map(|record| match record.event {
                crate::Event::Run {
                    state: crate::RunState::Running,
                    ..
                } => record.run_id,
                _ => None,
            })
            .unwrap();
        let mut journal =
            Session::from_records(original.journal().unwrap().records().to_vec()).unwrap();
        let hook = Arc::new(PendingKeyedResultHook {
            paused: tokio::sync::Notify::new(),
            calls: AtomicUsize::new(0),
        });
        let mut registry = Registry::default();
        registry.register(Arc::new(JobExtension(job))).unwrap();
        registry.register(hook.clone()).unwrap();
        let agent = Agent {
            model: &TaskModel,
            model_name: "task",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(16);
        {
            let cancel = CancellationToken::new();
            let mut observer = |_: Notification<'_>| {};
            let future = agent.run_correlated(
                &mut journal,
                run_id,
                None,
                &mut inputs,
                &cancel,
                &mut observer,
            );
            tokio::pin!(future);
            tokio::select! { _ = &mut future => panic!("callback did not pause"), _ = hook.paused.notified() => {} }
        }
        let mut restored = Session::from_records(journal.records().to_vec()).unwrap();
        assert_eq!(
            agent
                .run_correlated(
                    &mut restored,
                    run_id,
                    None,
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {}
                )
                .await
                .unwrap(),
            "done"
        );
        assert_eq!(hook.calls.load(Ordering::SeqCst), 2);
        assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageQueued { input } if input.message.custom_type == "poll-keyed")).count(), 1);
    }

    #[async_trait::async_trait]
    impl Extension for PendingMessageHook {
        fn id(&self) -> &str {
            "pending-messages"
        }
        fn handles_tool_result(&self) -> bool {
            true
        }
        async fn before_tool_with_host(
            &self,
            _: &str,
            _: &serde_json::Value,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::Decision> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "poll".into(),
                    content: crate::ContextContent::Text("before poll".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            Ok(crate::Decision::Allow)
        }
        async fn tool_result_update_with_host(
            &self,
            _: &crate::ToolCall,
            _: &crate::Outcome,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::Outcome>> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "poll".into(),
                    content: crate::ContextContent::Text("after poll".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            Ok(None)
        }
    }
    #[tokio::test]
    async fn pending_job_survives_cancel_and_reopen_without_redispatch() {
        let job = Arc::new(PollingJob {
            dispatched: AtomicUsize::new(0),
            polls: AtomicUsize::new(0),
            started: tokio::sync::Notify::new(),
        });
        let mut session = SessionBuilder::new(Arc::new(TaskModel), "task")
            .extension(Arc::new(JobExtension(job.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let (result, ()) = tokio::join!(session.prompt("start job"), async {
            job.started.notified().await;
            control.abort();
        });
        assert!(matches!(result, Err(Error::Cancelled)));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pending.jsonl");
        session.export_jsonl(&path).unwrap();
        session.close().await.unwrap();
        drop(session);
        let mut session = SessionBuilder::new(Arc::new(TaskModel), "task")
            .extension(Arc::new(JobExtension(job.clone())))
            .unwrap()
            .extension(Arc::new(PendingMessageHook))
            .unwrap()
            .open(path)
            .unwrap();
        assert_eq!(
            platform_time::timeout(std::time::Duration::from_secs(3), session.resume())
                .await
                .unwrap()
                .unwrap(),
            "done"
        );
        let texts: Vec<_> = session
            .messages()
            .unwrap()
            .into_iter()
            .filter_map(|m| {
                if let Message::User { content } = m {
                    Some(content)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(texts, ["start job", "before poll", "after poll"]);
        assert_eq!(job.dispatched.load(Ordering::SeqCst), 1);
        assert_eq!(job.polls.load(Ordering::SeqCst), 2);
        session.close().await.unwrap();
    }
    struct MessageDeliveryModel(Arc<Mutex<Vec<Vec<Message>>>>);
    #[async_trait::async_trait]
    impl Model for MessageDeliveryModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let mut requests = self.0.lock().unwrap();
            requests.push(request.messages);
            let calls = if requests.len() == 1 {
                vec![crate::ToolCall {
                    id: "send".into(),
                    name: "send_messages".into(),
                    arguments: "{}".into(),
                }]
            } else {
                vec![]
            };
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete { calls, usage: None },
            )])))
        }
    }
    struct MessageDeliveryTool;
    #[async_trait::async_trait]
    impl crate::Tool for MessageDeliveryTool {
        fn spec(&self) -> crate::ToolSpec {
            crate::ToolSpec {
                name: "send_messages".into(),
                description: "queue messages".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            crate::Outcome::Failed("host required".into())
        }
        async fn invoke_with_host(
            &self,
            _: serde_json::Value,
            _: crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::Outcome {
            for (content, delivery) in [
                ("steer", crate::CustomMessageDelivery::Steer),
                ("follow", crate::CustomMessageDelivery::FollowUp),
                ("next", crate::CustomMessageDelivery::NextTurn),
                ("after", crate::CustomMessageDelivery::AfterTurn),
            ] {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "test".into(),
                        content: crate::ContextContent::Text(content.into()),
                        display: false,
                        details: Some(serde_json::json!({"value":content})),
                    },
                    delivery,
                )
                .await
                .unwrap();
            }
            crate::Outcome::Succeeded("tool result".into())
        }
    }
    struct MessageDeliveryExtension;
    impl Extension for MessageDeliveryExtension {
        fn id(&self) -> &str {
            "message-delivery"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![Arc::new(MessageDeliveryTool)]
        }
    }
    #[tokio::test]
    async fn tool_custom_messages_follow_boundaries_and_survive_restore() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut session =
            SessionBuilder::new(Arc::new(MessageDeliveryModel(requests.clone())), "fixture")
                .extension(Arc::new(MessageDeliveryExtension))
                .unwrap()
                .open(&path)
                .unwrap();
        session.prompt("first").await.unwrap();
        let snapshots = requests.lock().unwrap().clone();
        assert_eq!(snapshots.len(), 3);
        let text = |messages: &[Message]| {
            messages
                .iter()
                .filter_map(|m| match m {
                    Message::User { content } => Some(content.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(text(&snapshots[1]), ["first", "after", "steer"]);
        assert_eq!(text(&snapshots[2]), ["first", "after", "steer", "follow"]);
        let tool_pos = snapshots[1]
            .iter()
            .position(|m| matches!(m, Message::Tool { .. }))
            .unwrap();
        let steer_pos = snapshots[1]
            .iter()
            .position(|m| matches!(m, Message::User { content } if content == "steer"))
            .unwrap();
        assert!(tool_pos < steer_pos);
        assert_eq!(session.journal().unwrap().queued_custom_messages().len(), 1);
        let restored =
            Session::from_records(session.journal().unwrap().records().to_vec()).unwrap();
        assert_eq!(
            restored.queued_custom_messages()[0].1.delivery,
            crate::CustomMessageDelivery::NextTurn
        );
        drop(session);
        let mut session =
            SessionBuilder::new(Arc::new(MessageDeliveryModel(requests.clone())), "fixture")
                .extension(Arc::new(MessageDeliveryExtension))
                .unwrap()
                .open(&path)
                .unwrap();
        session.prompt("second").await.unwrap();
        let snapshots = requests.lock().unwrap();
        assert_eq!(
            text(snapshots.last().unwrap()),
            ["first", "after", "steer", "follow", "second", "next"]
        );
        assert!(
            session
                .journal()
                .unwrap()
                .queued_custom_messages()
                .is_empty()
        );
    }

    struct LifecycleMessageExtension;
    struct LifecycleMessageTool;
    #[async_trait::async_trait]
    impl crate::Tool for LifecycleMessageTool {
        fn spec(&self) -> crate::ToolSpec {
            crate::ToolSpec {
                name: "send_messages".into(),
                description: "test".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            crate::Outcome::Succeeded("tool result".into())
        }
    }
    #[async_trait::async_trait]
    impl Extension for LifecycleMessageExtension {
        fn id(&self) -> &str {
            "lifecycle-messages"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![Arc::new(LifecycleMessageTool)]
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_tool_execution_lifecycle(&self) -> bool {
            true
        }
        fn handles_tool_result(&self) -> bool {
            true
        }
        async fn tool_call_with_host(
            &self,
            _: &str,
            _: &mut serde_json::Value,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::Decision> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "hook".into(),
                    content: crate::ContextContent::Text("tool call".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            Ok(crate::Decision::Allow)
        }
        async fn tool_result_update_with_host(
            &self,
            _: &crate::ToolCall,
            _: &crate::Outcome,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::Outcome>> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "hook".into(),
                    content: crate::ContextContent::Text("tool result".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            Ok(None)
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            let (text, delivery) = match event {
                crate::LifecycleEvent::AgentStart { .. } => {
                    ("agent start", crate::CustomMessageDelivery::Steer)
                }
                crate::LifecycleEvent::ToolExecutionStart { .. } => {
                    ("tool start", crate::CustomMessageDelivery::Steer)
                }
                crate::LifecycleEvent::ToolExecutionEnd { .. } => {
                    ("tool end", crate::CustomMessageDelivery::Steer)
                }
                crate::LifecycleEvent::TurnEnd { turn_index: 0, .. } => {
                    ("turn end", crate::CustomMessageDelivery::AfterTurn)
                }
                _ => return Ok(()),
            };
            if matches!(event, crate::LifecycleEvent::AgentStart { .. }) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "lifecycle".into(),
                        content: crate::ContextContent::Text("next run".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::NextTurn,
                )
                .await?;
            }
            host.send_message(
                crate::CustomMessage {
                    custom_type: "lifecycle".into(),
                    content: crate::ContextContent::Text(text.into()),
                    display: false,
                    details: None,
                },
                delivery,
            )
            .await
        }
    }
    struct BeforePolicyMessage;
    #[async_trait::async_trait]
    impl Extension for BeforePolicyMessage {
        fn id(&self) -> &str {
            "before-policy-message"
        }
        fn handles_before_tool_host(&self) -> bool {
            true
        }
        async fn before_tool_with_host(
            &self,
            _: &str,
            _: &serde_json::Value,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::Decision> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "policy".into(),
                    content: crate::ContextContent::Text("policy".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            Ok(crate::Decision::Allow)
        }
    }
    #[tokio::test]
    async fn lifecycle_host_calls_are_reentrant_and_ordered_at_turn_boundaries() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut session =
            SessionBuilder::new(Arc::new(MessageDeliveryModel(requests.clone())), "fixture")
                .extension(Arc::new(LifecycleMessageExtension))
                .unwrap()
                .extension(Arc::new(BeforePolicyMessage))
                .unwrap()
                .in_memory()
                .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("first"))
            .await
            .expect("lifecycle host call deadlocked")
            .unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let text = |messages: &[Message]| {
            messages
                .iter()
                .filter_map(|m| match m {
                    Message::User { content } => Some(content.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(text(&requests[0]), ["first", "agent start"]);
        assert_eq!(
            text(&requests[1]),
            [
                "first",
                "agent start",
                "turn end",
                "tool start",
                "tool call",
                "policy",
                "tool result",
                "tool end"
            ]
        );
        let tool = requests[1]
            .iter()
            .position(|m| matches!(m, Message::Tool { .. }))
            .unwrap();
        let turn_end = requests[1]
            .iter()
            .position(|m| matches!(m, Message::User { content } if content == "turn end"))
            .unwrap();
        assert!(tool < turn_end);
        assert_eq!(session.journal().unwrap().queued_custom_messages().len(), 1);
        assert_eq!(
            session.journal().unwrap().queued_custom_messages()[0]
                .1
                .delivery,
            crate::CustomMessageDelivery::NextTurn
        );
    }

    struct RequestMessageHook(AtomicUsize);
    #[async_trait::async_trait]
    impl Extension for RequestMessageHook {
        fn id(&self) -> &str {
            "request-message"
        }
        async fn before_request_with_host(
            &self,
            _: &mut crate::ContextRequest<'_>,
            _: crate::RequestPurpose,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "request".into(),
                        content: crate::ContextContent::Text("request steer".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::Steer,
                )
                .await?;
            }
            Ok(crate::ContextChange::Unchanged)
        }
    }
    #[tokio::test]
    async fn provider_request_hook_message_is_journaled_and_delivered_after_current_request() {
        let count = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(count.clone(), "fixture")
            .extension(Arc::new(RequestMessageHook(AtomicUsize::new(0))))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("first"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count.0.load(Ordering::SeqCst), 2);
        let records = session.journal().unwrap().records().to_vec();
        let queued = records
            .iter()
            .position(|r| matches!(r.event, crate::Event::CustomMessageQueued { .. }))
            .unwrap();
        let first_request = records
            .iter()
            .position(|r| matches!(r.event, crate::Event::ModelRequested { .. }))
            .unwrap();
        let delivered = records
            .iter()
            .position(|r| matches!(r.event, crate::Event::CustomMessageDelivered { .. }))
            .unwrap();
        assert!(queued < first_request && first_request < delivered);
    }

    struct ContextMessageHook(AtomicUsize);
    #[async_trait::async_trait]
    impl Extension for ContextMessageHook {
        fn id(&self) -> &str {
            "context-message"
        }
        fn handles_context_with_system(&self) -> bool {
            true
        }
        async fn context_with_system_with_host(
            &self,
            _: &mut crate::ContextMessages<'_>,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "context".into(),
                        content: crate::ContextContent::Text("context steer".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::Steer,
                )
                .await?;
            }
            Ok(crate::ContextChange::Unchanged)
        }
    }
    #[tokio::test]
    async fn context_hook_message_waits_for_current_request() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(ContextMessageHook(AtomicUsize::new(0))))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("first"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        let records = session.journal().unwrap().records().to_vec();
        let request = records
            .iter()
            .position(|r| matches!(r.event, crate::Event::ModelRequested { .. }))
            .unwrap();
        let delivery = records
            .iter()
            .position(|r| matches!(r.event, crate::Event::CustomMessageDelivered { .. }))
            .unwrap();
        assert!(request < delivery);
    }

    struct InputMessageHook;
    #[async_trait::async_trait]
    impl Extension for InputMessageHook {
        fn id(&self) -> &str {
            "input-message"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            let text = if event.streaming_behavior.is_some() {
                "streaming hook"
            } else {
                "idle hook"
            };
            host.send_message(
                crate::CustomMessage {
                    custom_type: "input".into(),
                    content: crate::ContextContent::Text(text.into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            if event.streaming_behavior.is_none() {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "input".into(),
                        content: crate::ContextContent::Text("next".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::NextTurn,
                )
                .await?;
            }
            Ok(crate::InputAction::Continue)
        }
    }
    #[tokio::test]
    async fn initial_input_hook_messages_preserve_idle_and_next_turn_order() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(InputMessageHook))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("prompt"))
            .await
            .unwrap()
            .unwrap();
        let texts: Vec<_> = session
            .messages()
            .unwrap()
            .into_iter()
            .filter_map(|m| {
                if let Message::User { content } = m {
                    Some(content)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(texts, ["idle hook", "prompt", "next"]);
    }
    #[tokio::test]
    async fn streaming_input_hook_can_send_without_deadlocking_queue_order() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(InputMessageHook))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        let driver = async move {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            control.steer("queued user").await.unwrap();
            control.abort();
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("prompt"), driver)
        })
        .await
        .expect("input hook deadlocked");
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(
            session.journal().unwrap().queued_custom_messages()[0]
                .1
                .message
                .content,
            crate::ContextContent::Text("streaming hook".into())
        );
    }

    struct IdleLifecycleMessages;

    struct ScopedStartupEntries;
    #[async_trait::async_trait]
    impl Extension for ScopedStartupEntries {
        fn id(&self) -> &str {
            "scoped-startup-entries"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if !matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                return Ok(());
            }
            assert!(host.supports_custom_entries());
            assert!(host.supports_custom_entry_read());
            let previous = host.custom_entries(Some("startup")).await?;
            assert_eq!(previous.len(), 1);
            assert_eq!(
                previous[0].entry.data,
                Some(serde_json::json!({"before":true}))
            );
            host.append_entry(crate::CustomEntry {
                custom_type: "startup".into(),
                data: Some(serde_json::Value::Null),
            })
            .await?;
            let current = host.custom_entries(Some("startup")).await?;
            assert_eq!(current.len(), 2);
            assert_eq!(current[1].entry.data, Some(serde_json::Value::Null));
            host.send_message(
                crate::CustomMessage {
                    custom_type: "context".into(),
                    content: crate::ContextContent::Text("startup message".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn scoped_session_start_reads_and_appends_custom_entries() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(ScopedStartupEntries))
            .unwrap()
            .in_memory()
            .unwrap();
        session
            .append_custom_entry(crate::CustomEntry {
                custom_type: "startup".into(),
                data: Some(serde_json::json!({"before":true})),
            })
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.start())
            .await
            .unwrap()
            .unwrap();
        let journal = session.journal().unwrap();
        let entries: Vec<_> = journal
            .branch()
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::CustomEntry { entry } if entry.custom_type == "startup" => {
                    Some(entry.data.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            entries,
            [
                Some(serde_json::json!({"before":true})),
                Some(serde_json::Value::Null)
            ]
        );
        drop(journal);
        assert!(
            matches!(session.messages().unwrap().as_slice(), [Message::User { content }] if content == "startup message")
        );
        session.close().await.unwrap();
    }

    struct ScopedEntryFailure(Arc<std::sync::atomic::AtomicBool>);
    struct ScopedEntryFailureFollower(Arc<std::sync::atomic::AtomicBool>);
    #[async_trait::async_trait]
    impl Extension for ScopedEntryFailureFollower {
        fn id(&self) -> &str {
            "scoped-entry-follower"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(())
        }
    }
    #[async_trait::async_trait]
    impl Extension for ScopedEntryFailure {
        fn id(&self) -> &str {
            "scoped-entry-failure"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                let error = host
                    .append_entry(crate::CustomEntry {
                        custom_type: "failed".into(),
                        data: None,
                    })
                    .await
                    .unwrap_err();
                assert!(error.contains("fixture write failed"));
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn scoped_session_start_propagates_entry_store_failure() {
        struct FailingStore(crate::MemoryStore);
        impl crate::SessionStore for FailingStore {
            fn load(&mut self) -> Result<Vec<crate::Record>> {
                self.0.load()
            }
            fn append(&mut self, record: &crate::Record) -> Result<()> {
                if matches!(record.event, crate::Event::CustomEntry { .. }) {
                    return Err(Error::Session("fixture write failed".into()));
                }
                self.0.append(record)
            }
        }
        let journal = Session::with_store(FailingStore(crate::MemoryStore::default())).unwrap();
        let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let follower = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(ScopedEntryFailure(observed.clone())))
            .unwrap()
            .extension(Arc::new(ScopedEntryFailureFollower(follower.clone())))
            .unwrap()
            .build(journal)
            .unwrap();
        let error = platform_time::timeout(std::time::Duration::from_secs(3), session.start())
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("fixture write failed"));
        assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(follower.load(std::sync::atomic::Ordering::SeqCst));
    }

    struct ScopedEntryFailurePending(Arc<tokio::sync::Notify>);
    #[async_trait::async_trait]
    impl Extension for ScopedEntryFailurePending {
        fn id(&self) -> &str {
            "scoped-entry-failure-pending"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                let error = host
                    .append_entry(crate::CustomEntry {
                        custom_type: "failed".into(),
                        data: None,
                    })
                    .await
                    .unwrap_err();
                assert!(error.contains("fixture write failed"));
                self.0.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn scoped_entry_write_failure_takes_precedence_over_abort_and_close() {
        struct FailingStore(crate::MemoryStore);
        impl crate::SessionStore for FailingStore {
            fn load(&mut self) -> Result<Vec<crate::Record>> {
                self.0.load()
            }
            fn append(&mut self, record: &crate::Record) -> Result<()> {
                if matches!(record.event, crate::Event::CustomEntry { .. }) {
                    return Err(Error::Session("fixture write failed".into()));
                }
                self.0.append(record)
            }
        }
        for close in [false, true] {
            let ready = Arc::new(tokio::sync::Notify::new());
            let journal = Session::with_store(FailingStore(crate::MemoryStore::default())).unwrap();
            let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
                .extension(Arc::new(ScopedEntryFailurePending(ready.clone())))
                .unwrap()
                .build(journal)
                .unwrap();
            let control = session.controls();
            let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(session.start(), async {
                    ready.notified().await;
                    if close {
                        control.owner.closed.cancel();
                    } else {
                        control.abort();
                    }
                })
            })
            .await
            .unwrap();
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("fixture write failed")
            );
        }
    }

    struct ScopedEntryFlood(Arc<tokio::sync::Notify>);
    #[async_trait::async_trait]
    impl Extension for ScopedEntryFlood {
        fn id(&self) -> &str {
            "scoped-entry-flood"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                let progressed = Arc::new(tokio::sync::Notify::new());
                for _ in 0..48 {
                    let host = host.clone();
                    let progressed = progressed.clone();
                    tokio::spawn(async move {
                        while host
                            .append_entry(crate::CustomEntry {
                                custom_type: "flood".into(),
                                data: None,
                            })
                            .await
                            .is_ok()
                        {
                            progressed.notify_one();
                        }
                    });
                }
                progressed.notified().await;
                self.0.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn scoped_entry_producers_do_not_starve_abort() {
        let ready = Arc::new(tokio::sync::Notify::new());
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(ScopedEntryFlood(ready.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.start(), async {
                ready.notified().await;
                control.abort();
            })
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
    }

    #[tokio::test]
    async fn idle_entry_pump_prioritizes_completion_and_cancellation_over_queued_work() {
        for cancelled in [false, true] {
            let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
                .in_memory()
                .unwrap();
            let control = session.controls();
            let (sender, mut incoming) = mpsc::channel(32);
            let (children_sender, mut children) = mpsc::unbounded_channel();
            let scope = IdleInputScope {
                owner: control.owner.clone(),
                detached_hooks: None,
                children: children_sender.clone(),
                host: Arc::new(crate::agent::LifecycleMessageHost {
                    usage_scope: None,
                    sender,
                    idle: true,
                    classifier: None,
                }),
                states: Default::default(),
                cancellation: CancellationToken::new(),
                lifetime: CancellationToken::new(),
                gate: Arc::new(Mutex::new(())),
                depth: 0,
            };
            let mut journal = session.session.lock().await;
            let before = journal.records().len();
            let (inner, inner_response) = tokio::sync::oneshot::channel();
            let (outer, outer_response) = tokio::sync::oneshot::channel();
            assert!(
                children_sender
                    .send(IdleChildRequest {
                        action: IdleChildAction::AppendEntry(
                            crate::extension::SessionAppend::Custom(crate::CustomEntry {
                                custom_type: "queued".into(),
                                data: None
                            }),
                            inner
                        ),
                        reply: outer,
                        lifetime: scope.lifetime.clone(),
                        gate: scope.gate.clone(),
                    })
                    .is_ok()
            );
            if cancelled {
                scope.cancellation.cancel();
            }
            let future = async move {
                if cancelled {
                    std::future::pending::<()>().await;
                }
                Ok(())
            };
            let result = pump_idle_callback(
                &mut journal,
                &mut |_| {},
                &mut incoming,
                &mut children,
                &scope,
                future,
            )
            .await;
            if cancelled {
                assert!(matches!(result, Err(Error::Cancelled)));
            } else {
                assert!(result.is_ok());
            }
            assert_eq!(journal.records().len(), before);
            drop(children);
            assert!(outer_response.await.is_err());
            assert!(inner_response.await.is_err());
        }
    }

    struct ScopedLateEntryProducer {
        release: Arc<tokio::sync::Notify>,
        done: Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
    }
    #[async_trait::async_trait]
    impl Extension for ScopedLateEntryProducer {
        fn id(&self) -> &str {
            "scoped-late-entry"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if !matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                return Ok(());
            }
            let release = self.release.clone();
            let done = self.done.lock().unwrap().take().unwrap();
            tokio::spawn(async move {
                release.notified().await;
                let result = host
                    .append_entry(crate::CustomEntry {
                        custom_type: "late".into(),
                        data: None,
                    })
                    .await;
                let _ = done.send(result.is_err());
            });
            Ok(())
        }
    }
    struct ScopedLateEntryRelease {
        release: Arc<tokio::sync::Notify>,
        done: tokio::sync::Mutex<Option<tokio::sync::oneshot::Receiver<bool>>>,
    }
    #[async_trait::async_trait]
    impl Extension for ScopedLateEntryRelease {
        fn id(&self) -> &str {
            "scoped-late-release"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if !matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                return Ok(());
            }
            self.release.notify_one();
            let done = self.done.lock().await.take().unwrap();
            assert!(done.await.unwrap());
            Ok(())
        }
    }

    #[tokio::test]
    async fn scoped_session_start_rejects_previous_handler_late_entries() {
        let release = Arc::new(tokio::sync::Notify::new());
        let (done, received) = tokio::sync::oneshot::channel();
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(ScopedLateEntryProducer {
                release: release.clone(),
                done: Mutex::new(Some(done)),
            }))
            .unwrap()
            .extension(Arc::new(ScopedLateEntryRelease {
                release,
                done: tokio::sync::Mutex::new(Some(received)),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.start())
            .await
            .unwrap()
            .unwrap();
        assert!(!session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::CustomEntry { entry } if entry.custom_type == "late")));
        session.close().await.unwrap();
    }

    struct ScopedInputEntries;
    #[async_trait::async_trait]
    impl Extension for ScopedInputEntries {
        fn id(&self) -> &str {
            "scoped-input-entries"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            assert!(host.custom_entries(Some("input")).await?.is_empty());
            host.append_entry(crate::CustomEntry {
                custom_type: "input".into(),
                data: Some(serde_json::json!({"indexed":true})),
            })
            .await?;
            assert_eq!(host.custom_entries(Some("input")).await?.len(), 1);
            Ok(crate::InputAction::Continue)
        }
    }

    #[tokio::test]
    async fn scoped_idle_input_reads_and_appends_custom_entries() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(ScopedInputEntries))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("prompt"))
            .await
            .unwrap()
            .unwrap();
        assert!(session.journal().unwrap().branch().iter().any(|record| matches!(&record.event, crate::Event::CustomEntry { entry } if entry.custom_type == "input")));
        assert!(
            !serde_json::to_string(&session.messages().unwrap())
                .unwrap()
                .contains("indexed")
        );
        session.close().await.unwrap();
    }
    #[async_trait::async_trait]
    impl Extension for IdleLifecycleMessages {
        fn id(&self) -> &str {
            "idle-lifecycle-messages"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            let (text, delivery) = match event {
                crate::LifecycleEvent::SessionStart { .. } => {
                    ("session start", crate::CustomMessageDelivery::Steer)
                }
                crate::LifecycleEvent::AgentSettled { .. } => {
                    ("after settled", crate::CustomMessageDelivery::NextTurn)
                }
                _ => return Ok(()),
            };
            host.send_message(
                crate::CustomMessage {
                    custom_type: "lifecycle".into(),
                    content: crate::ContextContent::Text(text.into()),
                    display: false,
                    details: None,
                },
                delivery,
            )
            .await
        }
    }
    #[tokio::test]
    async fn session_start_and_settled_hooks_deliver_at_idle_boundaries() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(IdleLifecycleMessages))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("first"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        assert_eq!(session.journal().unwrap().queued_custom_messages().len(), 1);
        session.prompt("second").await.unwrap();
        let texts: Vec<_> = session
            .messages()
            .unwrap()
            .into_iter()
            .filter_map(|m| {
                if let Message::User { content } = m {
                    Some(content)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(texts, ["session start", "first", "second", "after settled"]);
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
    }

    struct TriggerFromLifecycle {
        settled: bool,
        fired: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl Extension for TriggerFromLifecycle {
        fn id(&self) -> &str {
            "trigger-lifecycle"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            let matching = if self.settled {
                matches!(event, crate::LifecycleEvent::AgentSettled { .. })
            } else {
                matches!(event, crate::LifecycleEvent::SessionStart { .. })
            };
            if matching && !self.fired.swap(true, Ordering::SeqCst) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "trigger".into(),
                        content: crate::ContextContent::Text("triggered".into()),
                        display: false,
                        details: Some(serde_json::json!({"test":true})),
                    },
                    crate::CustomMessageDelivery::TriggerTurn,
                )
                .await?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn idle_session_and_settled_callbacks_start_a_durable_triggered_run() {
        for settled in [false, true] {
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .extension(Arc::new(TriggerFromLifecycle {
                    settled,
                    fired: std::sync::atomic::AtomicBool::new(false),
                }))
                .unwrap()
                .in_memory()
                .unwrap();
            platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("user"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(model.0.load(Ordering::SeqCst), 2);
            let records = session.journal().unwrap().records().to_vec();
            let id = records
                .iter()
                .find_map(|record| match &record.event {
                    crate::Event::CustomMessageQueued { input }
                        if input.delivery == crate::CustomMessageDelivery::TriggerTurn =>
                    {
                        Some(input.id)
                    }
                    _ => None,
                })
                .unwrap();
            assert_eq!(records.iter().filter(|record| matches!(record.event, crate::Event::CustomMessageDelivered { id: delivered, .. } if delivered == id)).count(), 1);
            assert!(records.iter().any(|record| record.run_id == Some(id)
                && matches!(
                    record.event,
                    crate::Event::Run {
                        state: crate::RunState::Completed,
                        ..
                    }
                )));
            assert!(
                session
                    .journal()
                    .unwrap()
                    .pending_custom_trigger()
                    .is_none()
            );
        }
    }
    #[tokio::test]
    async fn settlement_is_published_before_a_settled_hook_trigger_starts() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TriggerFromLifecycle {
                settled: true,
                fired: std::sync::atomic::AtomicBool::new(false),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let mut settlements = session.subscribe_run_settlement();
        let prompt_id = Uuid::new_v4();
        let mut trigger_id = None;
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.run_with_events(Some("user".into()), prompt_id, &mut |event| {
                if let crate::AgentEvent::Notification(Notification::RunStarted { run_id }) = event
                    && run_id != prompt_id
                {
                    assert_eq!(
                        settlements.try_recv().unwrap(),
                        RunSettlement {
                            run_id: prompt_id,
                            aborted: false,
                        }
                    );
                    assert!(trigger_id.replace(run_id).is_none());
                }
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert_eq!(
            settlements.try_recv().unwrap(),
            RunSettlement {
                run_id: trigger_id.unwrap(),
                aborted: false,
            }
        );
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
    }

    struct SettledHandoffModel {
        resumed: Uuid,
        followup_state: crate::RunState,
        settlements: Mutex<Option<broadcast::Receiver<RunSettlement>>>,
        entered_followup: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl Model for SettledHandoffModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert_eq!(request.model, "model-A");
            let has_user_text = |text| {
                request
                    .messages
                    .iter()
                    .any(|message| matches!(message, Message::User { content } if content == text))
            };
            assert!(has_user_text("branch A"));
            assert!(!has_user_text("branch B"));
            assert!(!has_user_text("unrelated branch trigger"));
            if has_user_text("triggered") {
                assert_eq!(
                    self.settlements
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .try_recv()
                        .unwrap(),
                    RunSettlement {
                        run_id: self.resumed,
                        aborted: false,
                    }
                );
                if self.followup_state == crate::RunState::Cancelled {
                    self.entered_followup.notify_one();
                    return std::future::pending().await;
                }
                if self.followup_state == crate::RunState::Failed {
                    return Err(Error::Model("settled followup failed".into()));
                }
            }
            NamedBranchModel("model-A").stream(request).await
        }
    }

    fn seed_settled_handoff(journal: &mut Session, unrelated: Option<Uuid>) -> (Uuid, u64) {
        journal.select_model("model-A", None).unwrap();
        journal
            .append_user_with_images("branch A".into(), vec![], None)
            .unwrap();
        let resumed = Uuid::new_v4();
        let message = crate::CustomMessage {
            custom_type: "tree".into(),
            content: crate::ContextContent::Text("resume here".into()),
            display: false,
            details: None,
        };
        if let Some(unrelated) = unrelated {
            journal
                .append(crate::Event::CustomMessageQueued {
                    input: crate::QueuedCustomMessage {
                        id: unrelated,
                        message: crate::CustomMessage {
                            content: crate::ContextContent::Text("unrelated branch trigger".into()),
                            ..message.clone()
                        },
                        delivery: crate::CustomMessageDelivery::TriggerTurn,
                    },
                })
                .unwrap();
        }
        journal
            .append(crate::Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: resumed,
                    message: message.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.set_run_id(Some(resumed));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        journal
            .append(crate::Event::CustomMessageDelivered {
                id: resumed,
                message,
            })
            .unwrap();
        journal.set_run_id(None);
        journal.checkout(1).unwrap();
        journal.select_model("model-B", None).unwrap();
        journal
            .append_user_with_images("branch B".into(), vec![], None)
            .unwrap();
        let selected = journal.head();
        (resumed, selected)
    }

    #[tokio::test]
    async fn interrupted_tree_trigger_replay_drains_hook_work_without_republishing() {
        struct ReplayHook {
            resumed: Uuid,
            starts: AtomicUsize,
            paused: tokio::sync::Notify,
            queued_child: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl Extension for ReplayHook {
            fn id(&self) -> &str {
                "replay-handoff-trigger"
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle_with_host(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn crate::ToolHost>,
            ) -> crate::ExtensionResult<()> {
                match event {
                    crate::LifecycleEvent::AgentStart { run_id, .. } if *run_id == self.resumed => {
                        if self.starts.fetch_add(1, Ordering::SeqCst) == 1 {
                            self.paused.notify_one();
                            std::future::pending::<()>().await;
                        }
                    }
                    crate::LifecycleEvent::AgentSettled { aborted: false }
                        if self.starts.load(Ordering::SeqCst) == 3
                            && !self.queued_child.swap(true, Ordering::SeqCst) =>
                    {
                        host.send_message(
                            crate::CustomMessage {
                                custom_type: "after-replay".into(),
                                content: crate::ContextContent::Text("child trigger".into()),
                                display: false,
                                details: None,
                            },
                            crate::CustomMessageDelivery::TriggerTurn,
                        )
                        .await?;
                    }
                    _ => {}
                }
                Ok(())
            }
        }

        for handoff in [false, true] {
            let mut journal = Session::with_store(MemoryStore::default()).unwrap();
            let (resumed, selected) = seed_settled_handoff(&mut journal, None);
            let hook = Arc::new(ReplayHook {
                resumed,
                starts: AtomicUsize::new(0),
                paused: tokio::sync::Notify::new(),
                queued_child: std::sync::atomic::AtomicBool::new(false),
            });
            let origin_model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
                .branch_model("model-A", origin_model.clone())
                .unwrap()
                .extension(hook.clone())
                .unwrap()
                .build(journal)
                .unwrap();
            let mut settlements = session.subscribe_run_settlement();

            session.start().await.unwrap();
            assert_eq!(
                settlements.try_recv().unwrap(),
                RunSettlement {
                    run_id: resumed,
                    aborted: false,
                }
            );
            assert_eq!(origin_model.0.load(Ordering::SeqCst), 1);
            let origin = session
                .journal()
                .unwrap()
                .records()
                .iter()
                .rev()
                .find(|record| {
                    record.run_id == Some(resumed)
                        && matches!(
                            record.event,
                            crate::Event::Run {
                                state: crate::RunState::Completed,
                                ..
                            }
                        )
                })
                .unwrap()
                .id;
            session.checkout(origin).unwrap();

            {
                let mut observe = |_: Notification<'_>| {};
                let mut pending = Box::pin(session.run(None, resumed, &mut observe));
                platform_time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        result = &mut pending => panic!("replay start hook did not pause: {result:?}"),
                        _ = hook.paused.notified() => {}
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            if handoff {
                session.checkout(selected).unwrap();
            }
            let recovery_start = session.journal().unwrap().records().len();
            assert_eq!(
                session.journal().unwrap().pending_custom_trigger(),
                Some(resumed)
            );
            platform_time::timeout(std::time::Duration::from_secs(5), session.start())
                .await
                .unwrap()
                .unwrap();

            let journal = session.journal().unwrap();
            let recovery = &journal.records()[recovery_start..];
            assert!(!recovery.iter().any(|record| {
                record.run_id == Some(resumed)
                    && matches!(record.event, crate::Event::ModelRequested { .. })
            }));
            assert_eq!(
                recovery.iter().any(|record| matches!(
                    record.event, crate::Event::TreeTriggerHandoff { run_id, return_to }
                        if run_id == resumed && return_to == selected
                )),
                handoff
            );
            let child = recovery
                .iter()
                .find_map(|record| match &record.event {
                    crate::Event::CustomMessageQueued { input }
                        if record.run_id == Some(resumed)
                            && input.message.custom_type == "after-replay" =>
                    {
                        Some(input.id)
                    }
                    _ => None,
                })
                .unwrap();
            assert!(recovery.iter().any(|record| {
                record.run_id == Some(child)
                    && matches!(&record.event, crate::Event::ModelRequested { model, .. } if model == "model-A")
            }));
            assert_eq!(origin_model.0.load(Ordering::SeqCst), 2);
            assert_eq!(
                settlements.try_recv().unwrap(),
                RunSettlement {
                    run_id: child,
                    aborted: false,
                }
            );
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            assert!(journal.pending_tree_trigger_handoff().is_none());
            assert!(journal.pending_custom_trigger().is_none());
            if handoff {
                assert_eq!(journal.head(), selected);
            }
            assert_eq!(
                session.model_name(),
                if handoff { "model-B" } else { "model-A" }
            );
        }
    }

    #[tokio::test]
    async fn settled_hook_trigger_drains_on_its_tree_handoff_branch() {
        for state in [
            crate::RunState::Completed,
            crate::RunState::Failed,
            crate::RunState::Cancelled,
        ] {
            let mut journal = Session::with_store(MemoryStore::default()).unwrap();
            let unrelated = Uuid::new_v4();
            let (resumed, selected) = seed_settled_handoff(&mut journal, Some(unrelated));

            let origin = Arc::new(SettledHandoffModel {
                resumed,
                followup_state: state,
                settlements: Mutex::new(None),
                entered_followup: tokio::sync::Notify::new(),
            });
            let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
                .branch_model("model-A", origin.clone())
                .unwrap()
                .extension(Arc::new(TriggerFromLifecycle {
                    settled: true,
                    fired: std::sync::atomic::AtomicBool::new(false),
                }))
                .unwrap()
                .build(journal)
                .unwrap();
            *origin.settlements.lock().unwrap() = Some(session.subscribe_run_settlement());
            let mut settlements = session.subscribe_run_settlement();
            let control = session.controls();
            platform_time::timeout(std::time::Duration::from_secs(3), async {
                let (result, ()) = tokio::join!(session.start(), async {
                    if state == crate::RunState::Cancelled {
                        origin.entered_followup.notified().await;
                        control.abort();
                    }
                });
                if state == crate::RunState::Cancelled {
                    assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
                } else {
                    result.unwrap();
                }
            })
            .await
            .unwrap();

            let journal = session.journal().unwrap();
            let trigger = journal
                .records()
                .iter()
                .find_map(|record| match &record.event {
                    crate::Event::CustomMessageQueued { input }
                        if record.run_id == Some(resumed) =>
                    {
                        Some(input.id)
                    }
                    _ => None,
                })
                .unwrap();
            assert_eq!(
                settlements.try_recv().unwrap(),
                RunSettlement {
                    run_id: resumed,
                    aborted: false,
                }
            );
            assert_eq!(
                settlements.try_recv().unwrap(),
                RunSettlement {
                    run_id: trigger,
                    aborted: state == crate::RunState::Cancelled,
                }
            );
            let terminal = journal.records().iter().rev().find(|record| {
                record.run_id == Some(trigger)
                    && matches!(record.event, crate::Event::Run { state: actual, .. } if actual == state)
            }).unwrap();
            assert!(journal.path(terminal.id).iter().any(|record| {
                matches!(record.event, crate::Event::CustomMessageDelivered { id, .. } if id == trigger)
            }));
            assert!(
                !journal
                    .records()
                    .iter()
                    .any(|record| record.run_id == Some(unrelated))
            );
            assert_eq!(journal.head(), selected);
            assert!(journal.pending_tree_trigger_handoff().is_none());
            assert_eq!(journal.pending_custom_trigger(), None);
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            assert!(journal.branch().iter().all(|record| {
                record.run_id != Some(resumed) && record.run_id != Some(trigger)
            }));
            drop(journal);
            assert_eq!(session.model_name(), "model-B");
            assert_eq!(session.prompt("selected branch").await.unwrap(), "model-B");
        }
    }

    #[tokio::test]
    async fn tree_handoff_rejects_input_waiting_for_channel_capacity() {
        use futures_util::FutureExt;

        let session = SessionBuilder::new(Arc::new(NamedBranchModel("fixture")), "fixture")
            .in_memory()
            .unwrap();
        let events = &session.events.as_ref().unwrap().runs;
        let branch = BranchInput::capture(&events.input_branch);
        let (sender, mut receiver) = mpsc::channel(1);
        assert!(
            sender
                .try_send(QueuedInput::from("accepted".to_owned()).into())
                .is_ok()
        );
        let mut waiting = Box::pin(branch.send(
            &sender,
            QueuedInput::from("still waiting".to_owned()).into(),
        ));
        assert!(
            tokio::task::unconstrained(waiting.as_mut())
                .now_or_never()
                .is_none()
        );

        let pause = events.pause_branch_input();
        assert!(matches!(
            receiver.try_recv(),
            Ok(crate::AgentInput::Message(message)) if message.input.content == "accepted"
        ));
        drop(pause);

        assert!(matches!(
            waiting.await,
            Err(Error::Session(message)) if message == "tree handoff interrupted input before it was queued"
        ));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn steering_stays_on_its_side_of_a_settled_hook_handoff() {
        use futures_util::FutureExt;

        #[derive(Default)]
        struct DelayInput {
            selected: tokio::sync::Notify,
            child: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl Extension for DelayInput {
            fn id(&self) -> &str {
                "delay-handoff-input"
            }

            fn handles_input(&self) -> bool {
                true
            }

            async fn input(
                &self,
                event: &crate::InputEvent,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<crate::InputAction> {
                match event.text.as_str() {
                    "delayed selected steering" => self.selected.notified().await,
                    "delayed child follow-up" => self.child.notified().await,
                    _ => {}
                }
                Ok(crate::InputAction::Continue)
            }
        }

        let delay = Arc::new(DelayInput::default());
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        let (parent, selected) = seed_settled_handoff(&mut journal, None);
        let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
            .branch_model("model-A", Arc::new(NamedBranchModel("model-A")))
            .unwrap()
            .extension(Arc::new(TriggerFromLifecycle {
                settled: true,
                fired: std::sync::atomic::AtomicBool::new(false),
            }))
            .unwrap()
            .extension(delay.clone())
            .unwrap()
            .build(journal)
            .unwrap();
        let control = session.controls();
        let mut delayed_selected = Box::pin(control.steer("delayed selected steering"));
        let mut delayed_child = Box::pin(control.follow_up("delayed child follow-up"));
        let mut checkout = selected;
        let mut selected_input = None;
        let mut child_input = None;
        let mut child_steering_seen = false;
        // Run the pending parent with an observer instead of draining it during startup.
        session
            .run_input(None, None, parent, None, true, &mut |event| match event {
                Notification::Committed(record) => {
                    if let crate::Event::Checkout { target } = record.event {
                        checkout = target;
                    }
                    if record.run_id.is_some_and(|id| id != parent)
                        && matches!(
                            record.event,
                            crate::Event::Run {
                                state: crate::RunState::Completed,
                                ..
                            }
                        )
                    {
                        child_input = Some(
                            tokio::task::unconstrained(control.follow_up("late child follow-up"))
                                .now_or_never()
                                .expect("follow-up fits in the input channel")
                                .unwrap(),
                        );
                        assert!(
                            tokio::task::unconstrained(delayed_child.as_mut())
                                .now_or_never()
                                .is_none()
                        );
                    }
                }
                Notification::RunEnded { run_id, .. } if run_id == parent => {
                    assert_eq!(checkout, selected);
                    selected_input = Some(
                        tokio::task::unconstrained(control.steer("selected steering"))
                            .now_or_never()
                            .expect("steering fits in the input channel")
                            .unwrap(),
                    );
                    assert!(
                        tokio::task::unconstrained(delayed_selected.as_mut())
                            .now_or_never()
                            .is_none()
                    );
                }
                Notification::RunStarted { run_id } if run_id != parent => {
                    assert_ne!(checkout, selected);
                    delay.selected.notify_one();
                    assert!(matches!(
                        tokio::task::unconstrained(delayed_selected.as_mut()).now_or_never(),
                        Some(Err(Error::Session(message)))
                            if message == "tree handoff interrupted input before it was queued"
                    ));
                    tokio::task::unconstrained(control.steer("child steering"))
                        .now_or_never()
                        .expect("steering fits in the input channel")
                        .unwrap();
                }
                Notification::RunEnded { .. } => {
                    delay.child.notify_one();
                    assert!(matches!(
                        tokio::task::unconstrained(delayed_child.as_mut()).now_or_never(),
                        Some(Err(Error::Session(message)))
                            if message == "tree handoff interrupted input before it was queued"
                    ));
                }
                Notification::Request(request) => {
                    for message in &request.messages {
                        if let Message::User { content } = message {
                            assert_ne!(content, "selected steering");
                            assert_ne!(content, "delayed selected steering");
                            if content == "child steering" {
                                assert_eq!(request.model, "model-A");
                                child_steering_seen = true;
                            }
                        }
                    }
                }
                _ => {}
            })
            .await
            .unwrap();

        assert!(child_steering_seen);
        let journal = session.journal().unwrap();
        assert!(journal.branch().iter().any(|record| record.id == selected));
        let queued = journal.queued_inputs();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].input.id, selected_input.unwrap());
        assert_eq!(queued[0].input.content, "selected steering");
        let late_child = journal
            .records()
            .iter()
            .find(|record| {
                matches!(
                    &record.event, crate::Event::InputQueued { input }
                        if input.id == child_input.unwrap()
                )
            })
            .unwrap();
        assert_eq!(
            journal.model_identity_at(late_child.id).unwrap().1,
            "model-A"
        );
        assert!(journal.records().iter().all(|record| !matches!(
            &record.event, crate::Event::InputQueued { input }
                if input.content.starts_with("delayed ")
        )));
    }

    #[tokio::test]
    async fn undelivered_settled_hook_trigger_resumes_on_its_temporary_branch() {
        struct BlockChildPreflight(tokio::sync::Notify);

        #[async_trait::async_trait]
        impl Extension for BlockChildPreflight {
            fn id(&self) -> &str {
                "block-child-preflight"
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start(
                &self,
                event: &crate::BeforeAgentStartEvent,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<crate::BeforeAgentStartResult> {
                if matches!(&event.trigger, crate::AgentStartTrigger::Custom { message }
                    if message.custom_type == "trigger")
                {
                    self.0.notify_one();
                    std::future::pending().await
                } else {
                    Ok(Default::default())
                }
            }
        }

        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        let unrelated = Uuid::new_v4();
        let (parent, selected) = seed_settled_handoff(&mut journal, Some(unrelated));
        // Leave an ordinary cancelled, undelivered trigger on a sibling fork.
        let unrelated_queue = journal
            .records()
            .iter()
            .find(|record| {
                matches!(&record.event, crate::Event::CustomMessageQueued { input }
                if input.id == unrelated)
            })
            .unwrap()
            .id;
        journal.checkout(unrelated_queue).unwrap();
        journal.set_run_id(Some(unrelated));
        for state in [crate::RunState::Running, crate::RunState::Cancelled] {
            journal
                .append(crate::Event::Run {
                    state,
                    initial: None,
                })
                .unwrap();
        }
        journal.set_run_id(None);
        let sibling = journal.head();
        journal.checkout(selected).unwrap();

        let origin = Arc::new(NamedBranchModel("model-A"));
        let selected_model = Arc::new(NamedBranchModel("model-B"));
        let blocker = Arc::new(BlockChildPreflight(tokio::sync::Notify::new()));
        let mut session = SessionBuilder::new(selected_model.clone(), "model-B")
            .branch_model("model-A", origin.clone())
            .unwrap()
            .extension(blocker.clone())
            .unwrap()
            .extension(Arc::new(TriggerFromLifecycle {
                settled: true,
                fired: std::sync::atomic::AtomicBool::new(false),
            }))
            .unwrap()
            .build(journal)
            .unwrap();
        let control = session.controls();
        let mut settlements = session.subscribe_run_settlement();
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.start(), async {
                blocker.0.notified().await;
                control.abort();
            })
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
        assert_eq!(
            settlements.try_recv().unwrap(),
            RunSettlement {
                run_id: parent,
                aborted: false,
            }
        );
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );

        let (restored, child, cancelled) = {
            let journal = session.journal().unwrap();
            assert_eq!(journal.head(), selected);
            assert!(journal.pending_tree_trigger_handoff().is_none());
            let child = journal
                .records()
                .iter()
                .find_map(|record| match &record.event {
                    crate::Event::CustomMessageQueued { input }
                        if record.run_id == Some(parent) =>
                    {
                        Some(input.id)
                    }
                    _ => None,
                })
                .unwrap();
            let cancelled = journal
                .records()
                .iter()
                .find(|record| {
                    record.run_id == Some(child)
                        && matches!(
                            record.event,
                            crate::Event::Run {
                                state: crate::RunState::Cancelled,
                                ..
                            }
                        )
                })
                .unwrap()
                .id;
            assert!(!journal.records().iter().any(|record| {
                matches!(record.event, crate::Event::CustomMessageDelivered { id, .. } if id == child)
            }));
            for (head, pending) in [(selected, None), (sibling, Some(unrelated))] {
                assert_eq!(
                    journal
                        .fork_session_after_handoff(head)
                        .unwrap()
                        .pending_custom_trigger(),
                    pending
                );
            }
            (
                Session::from_records(journal.records().to_vec()).unwrap(),
                child,
                cancelled,
            )
        };
        session.close().await.unwrap();
        assert_eq!(restored.pending_custom_trigger(), Some(child));
        assert_eq!(restored.tree_trigger_handoff_target(child), Some(cancelled));
        assert_eq!(restored.tree_trigger_handoff_target(unrelated), None);

        let mut restarted = SessionBuilder::new(selected_model, "model-B")
            .branch_model("model-A", origin)
            .unwrap()
            .build(restored)
            .unwrap();
        let selected_input = restarted
            .controls()
            .follow_up("selected input")
            .await
            .unwrap();
        let mut settlements = restarted.subscribe_run_settlement();
        restarted.start().await.unwrap();
        restarted.start().await.unwrap();
        assert_eq!(
            settlements.try_recv().unwrap(),
            RunSettlement {
                run_id: child,
                aborted: false,
            }
        );
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert_eq!(restarted.model_name(), "model-B");

        let journal = restarted.journal().unwrap();
        assert!(journal.pending_tree_trigger_handoff().is_none());
        assert_eq!(journal.pending_custom_trigger(), None);
        let queued = journal.queued_inputs();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].input.id, selected_input);
        assert_eq!(queued[0].input.content, "selected input");
        let returned = journal.branch();
        assert!(returned.iter().any(|record| record.id == selected));
        assert!(returned.iter().all(|record| record.run_id != Some(child)));

        let resumed = &journal.records()[cancelled as usize..];
        assert!(
            resumed
                .iter()
                .all(|record| record.run_id != Some(unrelated))
        );
        let deliveries: Vec<_> = resumed
            .iter()
            .filter_map(|record| match record.event {
                crate::Event::CustomMessageDelivered { id, .. } => Some((id, record.run_id)),
                _ => None,
            })
            .collect();
        assert_eq!(deliveries, [(child, Some(child))]);
        let requests: Vec<_> = resumed
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::ModelRequested { model, .. } => {
                    Some((record.id, record.run_id, model.as_str()))
                }
                _ => None,
            })
            .collect();
        let [(request, Some(run_id), "model-A")] = requests.as_slice() else {
            panic!("expected one request on the temporary branch: {requests:?}");
        };
        assert_eq!(*run_id, child);
        let branch = journal.path(*request);
        assert!(branch.iter().any(|record| record.id == cancelled));
        assert!(
            !branch
                .iter()
                .any(|record| record.id == sibling || record.id == selected)
        );
    }

    #[tokio::test]
    async fn interrupted_handoff_keeps_admitted_input_on_the_child_branch() {
        use futures_util::FutureExt;

        #[derive(Default)]
        struct PauseChild {
            parent: Uuid,
            preflight: bool,
            input_hooks: bool,
            paused: std::sync::atomic::AtomicBool,
            started: tokio::sync::Notify,
            settling: tokio::sync::Notify,
            finish: tokio::sync::Notify,
            idle_inputs: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl Extension for PauseChild {
            fn id(&self) -> &str {
                "pause-child-handoff"
            }

            fn handles_before_agent_start(&self) -> bool {
                self.preflight
            }

            async fn before_agent_start(
                &self,
                event: &crate::BeforeAgentStartEvent,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<crate::BeforeAgentStartResult> {
                if matches!(&event.trigger, crate::AgentStartTrigger::Custom { message }
                    if message.custom_type == "trigger")
                    && !self.paused.swap(true, Ordering::SeqCst)
                {
                    self.started.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(Default::default())
            }

            fn handles_lifecycle(&self) -> bool {
                !self.preflight
            }

            async fn lifecycle_with_host(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&crate::ExtensionState>,
                _: Arc<dyn crate::ToolHost>,
            ) -> crate::ExtensionResult<()> {
                match event {
                    crate::LifecycleEvent::AgentStart { run_id, .. }
                        if *run_id != self.parent && !self.paused.swap(true, Ordering::SeqCst) =>
                    {
                        self.started.notify_one();
                        std::future::pending::<()>().await;
                    }
                    crate::LifecycleEvent::AgentSettled { aborted: true } => {
                        self.settling.notify_one();
                        self.finish.notified().await;
                    }
                    _ => {}
                }
                Ok(())
            }

            fn handles_input(&self) -> bool {
                self.input_hooks
            }

            async fn input(
                &self,
                event: &crate::InputEvent,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<crate::InputAction> {
                if event.streaming_behavior.is_none() {
                    self.idle_inputs.fetch_add(1, Ordering::SeqCst);
                }
                Ok(crate::InputAction::Continue)
            }
        }

        let timeout = std::time::Duration::from_secs(3);
        for (drop_start, input_hooks) in
            [(true, false), (true, true), (false, false), (false, true)]
        {
            let mut journal = Session::with_store(MemoryStore::default()).unwrap();
            let (parent, selected) = seed_settled_handoff(&mut journal, None);
            let hook = Arc::new(PauseChild {
                parent,
                preflight: drop_start,
                input_hooks,
                ..Default::default()
            });
            let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
                .branch_model("model-A", Arc::new(NamedBranchModel("model-A")))
                .unwrap()
                .extension(Arc::new(TriggerFromLifecycle {
                    settled: true,
                    fired: false.into(),
                }))
                .unwrap()
                .extension(hook.clone())
                .unwrap()
                .build(journal)
                .unwrap();
            let control = session.controls();
            let accepted = platform_time::timeout(timeout, async {
                let mut start = Box::pin(session.start());
                tokio::select! {
                    result = start.as_mut() => panic!("expected blocked child, got {result:?}"),
                    _ = hook.started.notified() => {}
                }
                if drop_start {
                    let accepted = control.steer("accepted child steering").await.unwrap();
                    drop(start);
                    if input_hooks {
                        assert!(matches!(
                            control.steer("idle after dropped start").await,
                            Err(Error::Session(message))
                                if message == "tree handoff interrupted input before it was queued"
                        ));
                    }
                    return Some(accepted);
                }

                control.abort();
                tokio::select! {
                    result = start.as_mut() => panic!("expected blocked settlement, got {result:?}"),
                    _ = hook.settling.notified() => {}
                }
                let mut steering = Box::pin(control.steer("steering during child settlement"));
                let admission = tokio::task::unconstrained(steering.as_mut()).now_or_never();
                hook.finish.notify_one();
                assert!(matches!(start.await, Err(Error::Cancelled)));
                if input_hooks {
                    assert!(admission.is_none());
                    assert!(matches!(
                        steering.await,
                        Err(Error::Session(message))
                            if message == "tree handoff interrupted input before it was queued"
                    ));
                    None
                } else {
                    Some(admission.expect("steering fits in the channel").unwrap())
                }
            })
            .await
            .unwrap();
            platform_time::timeout(timeout, session.start())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(hook.idle_inputs.load(Ordering::SeqCst), 0);

            let (child, input_record) = {
                let journal = session.journal().unwrap();
                assert_eq!(journal.head(), selected);
                assert!(journal.pending_custom_trigger().is_none());
                assert!(journal.queued_inputs().is_empty());
                let child = journal
                    .records()
                    .iter()
                    .find_map(|record| match &record.event {
                        crate::Event::CustomMessageQueued { input }
                            if record.run_id == Some(parent) =>
                        {
                            Some(input.id)
                        }
                        _ => None,
                    })
                    .unwrap();
                let input_record =
                    accepted.map(|id| {
                        let records = journal.records();
                        let queued = records
                        .iter()
                        .find(|record| matches!(
                            &record.event, crate::Event::InputQueued { input } if input.id == id
                        ))
                        .unwrap();
                        let delivered = records
                        .iter()
                        .find(|record| matches!(
                            record.event, crate::Event::User { input_id: Some(input_id), .. }
                                if input_id == id
                        ))
                        .unwrap();
                        assert_eq!(delivered.run_id, Some(child));
                        assert!(
                            journal
                                .path(delivered.id)
                                .iter()
                                .any(|record| record.id == queued.id)
                        );
                        queued.id
                    });
                (child, input_record)
            };

            if let Some(input_record) = input_record {
                session.checkout(input_record).unwrap();
                platform_time::timeout(timeout, session.start())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(matches!(
                    session.run(None, child, &mut |_| {}).await,
                    Err(Error::DuplicateRun(id)) if id == child
                ));
            }
            let journal = session.journal().unwrap();
            assert_eq!(
                journal
                    .records()
                    .iter()
                    .filter(|record| matches!(
                        record.event, crate::Event::CustomMessageDelivered { id, .. } if id == child
                    ))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn nested_hook_handoff_write_failure_reaches_start_and_recovers_on_reopen() {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum FailWrite {
            EntryCheckout,
            FirstRunning,
            ReturnCheckout,
        }

        struct FailingHandoffStore {
            persisted: Arc<Mutex<MemoryStore>>,
            handoffs: usize,
            child: Option<(Uuid, u64)>,
            fail_on: FailWrite,
        }

        impl crate::SessionStore for FailingHandoffStore {
            fn load(&mut self) -> Result<Vec<crate::Record>> {
                self.persisted.lock().unwrap().load()
            }

            fn append(&mut self, record: &crate::Record) -> Result<()> {
                self.append_with_metadata(record, None)
            }

            fn supports_record_metadata(&self) -> bool {
                true
            }

            fn append_with_metadata(
                &mut self,
                record: &crate::Record,
                metadata: Option<&serde_json::Value>,
            ) -> Result<()> {
                match record.event {
                    crate::Event::TreeTriggerHandoff { run_id, return_to } => {
                        self.handoffs += 1;
                        if self.handoffs == 2 {
                            self.child = Some((run_id, return_to));
                        }
                    }
                    crate::Event::Checkout { target }
                        if self.child.is_some_and(|(_, return_to)| {
                            let checkout = if target == return_to {
                                FailWrite::ReturnCheckout
                            } else {
                                FailWrite::EntryCheckout
                            };
                            self.fail_on == checkout
                        }) =>
                    {
                        return Err(Error::Session(
                            "fixture nested checkout write failed".into(),
                        ));
                    }
                    crate::Event::Run {
                        state: crate::RunState::Running,
                        ..
                    } if self.fail_on == FailWrite::FirstRunning
                        && self.child.is_some_and(|(id, _)| record.run_id == Some(id)) =>
                    {
                        return Err(Error::Session(
                            "fixture first child run write failed".into(),
                        ));
                    }
                    _ => {}
                }
                self.persisted
                    .lock()
                    .unwrap()
                    .append_with_metadata(record, metadata)
            }
        }

        for fail_on in [
            FailWrite::EntryCheckout,
            FailWrite::FirstRunning,
            FailWrite::ReturnCheckout,
        ] {
            let persisted = Arc::new(Mutex::new(MemoryStore::default()));
            let mut journal = Session::with_store(FailingHandoffStore {
                persisted: persisted.clone(),
                handoffs: 0,
                child: None,
                fail_on,
            })
            .unwrap();
            let unrelated = Uuid::new_v4();
            let (parent, selected) = seed_settled_handoff(&mut journal, Some(unrelated));
            let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
                .branch_model("model-A", Arc::new(NamedBranchModel("model-A")))
                .unwrap()
                .extension(Arc::new(TriggerFromLifecycle {
                    settled: true,
                    fired: std::sync::atomic::AtomicBool::new(false),
                }))
                .unwrap()
                .build(journal)
                .unwrap();

            let error = platform_time::timeout(std::time::Duration::from_secs(3), session.start())
                .await
                .unwrap()
                .unwrap_err();
            let expected_error = if fail_on == FailWrite::FirstRunning {
                "journal write failed; reopen before continuing"
            } else {
                "fixture nested checkout write failed"
            };
            assert!(matches!(error, Error::Session(message) if message == expected_error));
            let journal = session.journal().unwrap();
            assert!(journal.ensure_writable().is_err());
            let (marker, return_to) = journal.pending_tree_trigger_handoff().unwrap();
            assert_eq!(return_to, selected);
            let crate::Event::TreeTriggerHandoff { run_id: child, .. } =
                journal.records()[(marker - 1) as usize].event
            else {
                panic!("expected the child handoff marker");
            };
            assert_eq!(
                journal.model_selection().unwrap().0,
                if fail_on == FailWrite::EntryCheckout {
                    "model-B"
                } else {
                    "model-A"
                }
            );
            let temporary = journal.head();
            if fail_on == FailWrite::FirstRunning {
                let [entry] = &journal.records()[marker as usize..] else {
                    panic!("expected only the entry checkout after the child handoff marker");
                };
                assert!(
                    matches!(entry.event, crate::Event::Checkout { target } if target == temporary)
                );
                assert!(
                    journal
                        .records()
                        .iter()
                        .all(|record| record.run_id != Some(child))
                );
            }
            drop(journal);
            drop(session);

            // Reopen from the store's accepted records, independent of the
            // failed session's in-memory record list and head.
            let (records, metadata) = {
                let mut store = persisted.lock().unwrap();
                (
                    crate::SessionStore::load(&mut *store).unwrap(),
                    crate::SessionStore::load_record_metadata(&mut *store).unwrap(),
                )
            };
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("failed-handoff.jsonl");
            Session::from_records_with_metadata(records, metadata)
                .unwrap()
                .export_jsonl(&path)
                .unwrap();
            let mut restored = Session::open(&path).unwrap();
            assert_eq!(restored.head(), selected);
            assert_eq!(restored.model_selection().unwrap().0, "model-B");
            assert!(restored.pending_tree_trigger_handoff().is_none());
            if fail_on == FailWrite::EntryCheckout {
                let [restoration] = &restored.records()[marker as usize..] else {
                    panic!("expected only the restoration after the child handoff marker");
                };
                assert!(
                    matches!(restoration.event, crate::Event::Checkout { target } if target == selected)
                );
                assert_eq!(restored.pending_custom_trigger(), None);
                assert_eq!(restored.tree_trigger_handoff_target(child), None);
                let queue_entry = restored
                    .records()
                    .iter()
                    .find(|record| {
                        matches!(
                            &record.event, crate::Event::CustomMessageQueued { input }
                                if input.id == child
                        )
                    })
                    .unwrap()
                    .id;
                restored.checkout(queue_entry).unwrap();
                assert!(restored.is_pending_custom_trigger(child));
                continue;
            }
            if fail_on != FailWrite::FirstRunning {
                assert!(restored.pending_custom_trigger().is_none());
                continue;
            }

            assert_eq!(restored.pending_custom_trigger(), Some(child));
            assert_eq!(restored.tree_trigger_handoff_target(child), Some(temporary));
            let recovery_start = restored.records().len();
            let mut restarted =
                SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
                    .branch_model("model-A", Arc::new(NamedBranchModel("model-A")))
                    .unwrap()
                    .build(restored)
                    .unwrap();
            let mut settlements = restarted.subscribe_run_settlement();
            restarted.start().await.unwrap();
            restarted.start().await.unwrap();
            assert_eq!(
                settlements.try_recv().unwrap(),
                RunSettlement {
                    run_id: child,
                    aborted: false,
                }
            );
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );

            let journal = restarted.journal().unwrap();
            assert_eq!(journal.head(), selected);
            assert!(journal.pending_custom_trigger().is_none());
            let recovery = &journal.records()[recovery_start..];
            assert!(recovery.iter().all(|record| {
                record.run_id != Some(parent) && record.run_id != Some(unrelated)
            }));
            let deliveries: Vec<_> = recovery
                .iter()
                .filter_map(|record| match record.event {
                    crate::Event::CustomMessageDelivered { id, .. } => Some((id, record.run_id)),
                    _ => None,
                })
                .collect();
            assert_eq!(deliveries, [(child, Some(child))]);
            let requests: Vec<_> = recovery
                .iter()
                .filter_map(|record| match &record.event {
                    crate::Event::ModelRequested { model, .. } => {
                        Some((record.run_id, model.as_str()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(requests, [(Some(child), "model-A")]);
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum HandoffReplyFailure {
        Provider,
        Usage,
    }

    async fn check_nested_settled_hook_fifo(failure: Option<HandoffReplyFailure>) {
        struct QueueOnSettlement(AtomicUsize);
        #[async_trait::async_trait]
        impl Extension for QueueOnSettlement {
            fn id(&self) -> &str {
                "queue-on-settlement"
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            fn handles_session_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle_with_host(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn crate::ToolHost>,
            ) -> crate::ExtensionResult<()> {
                if matches!(event, crate::LifecycleEvent::AgentSettled { .. }) {
                    let messages: &[&str] = match self.0.fetch_add(1, Ordering::SeqCst) {
                        0 => &["trigger A", "trigger B"],
                        1 => &["trigger C"],
                        _ => &[],
                    };
                    for &text in messages {
                        host.send_message(
                            crate::CustomMessage {
                                custom_type: "settled-trigger".into(),
                                content: crate::ContextContent::Text(text.into()),
                                display: false,
                                details: None,
                            },
                            crate::CustomMessageDelivery::TriggerTurn,
                        )
                        .await?;
                    }
                }
                Ok(())
            }
        }

        struct FifoModel {
            requests: Mutex<Vec<Vec<Message>>>,
            failure: Option<HandoffReplyFailure>,
        }
        #[async_trait::async_trait]
        impl Model for FifoModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                assert_eq!(request.model, "model-A");
                let mut requests = self.requests.lock().unwrap();
                let index = requests.len();
                requests.push(request.messages);
                if index == 1 && self.failure.is_some() {
                    return Err(Error::Model("fixture provider failure".into()));
                }
                let reply = ["root reply", "reply A", "reply B", "reply C"][index];
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text(reply.into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
            async fn record_usage(&self, _: Uuid, _: &crate::UsageReport) -> Result<()> {
                if self.failure == Some(HandoffReplyFailure::Usage)
                    && self.requests.lock().unwrap().len() == 2
                {
                    return Err(Error::Model("fixture usage settlement failure".into()));
                }
                Ok(())
            }
        }

        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        let (_, selected) = seed_settled_handoff(&mut journal, Some(Uuid::new_v4()));
        let origin = Arc::new(FifoModel {
            requests: Mutex::new(Vec::new()),
            failure,
        });
        let mut session = SessionBuilder::new(Arc::new(NamedBranchModel("model-B")), "model-B")
            .branch_model("model-A", origin.clone())
            .unwrap()
            .extension(Arc::new(QueueOnSettlement(AtomicUsize::new(0))))
            .unwrap()
            .build(journal)
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.start())
            .await
            .unwrap()
            .unwrap();

        let root = vec!["branch A", "resume here"];
        let mut a = root.clone();
        a.extend(["root reply", "trigger A"]);
        let mut expected = vec![root, a.clone()];
        let usage_failed = failure == Some(HandoffReplyFailure::Usage);
        if !usage_failed {
            let mut b = a;
            if failure.is_none() {
                b.push("reply A");
            }
            b.push("trigger B");
            let mut c = b.clone();
            c.extend(["reply B", "trigger C"]);
            expected.extend([b, c]);
        }
        let requests = origin.requests.lock().unwrap();
        assert_eq!(requests.len(), expected.len());
        for (request, expected) in requests.iter().zip(expected) {
            let context: Vec<_> = request
                .iter()
                .filter_map(|message| match message {
                    Message::User { content } | Message::Assistant { content, .. } => {
                        Some(content.as_str())
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(context, expected);
        }

        let journal = session.journal().unwrap();
        assert_eq!(journal.head(), selected);
        assert_eq!(journal.model_selection().unwrap().0, "model-B");
        assert!(journal.pending_tree_trigger_handoff().is_none());
        let queued = journal.records().iter().filter(|record| {
            matches!(&record.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "settled-trigger")
        }).count();
        assert_eq!(queued, 3);
        let delivered: Vec<_> = journal
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::CustomMessageDelivered { id, message }
                    if message.custom_type == "settled-trigger" =>
                {
                    let crate::ContextContent::Text(text) = &message.content else {
                        panic!("expected text trigger")
                    };
                    Some((*id, text.as_str()))
                }
                _ => None,
            })
            .collect();
        let expected_deliveries: &[&str] = if usage_failed {
            &["trigger A"]
        } else {
            &["trigger A", "trigger B", "trigger C"]
        };
        assert_eq!(
            delivered
                .iter()
                .map(|(_, text)| *text)
                .collect::<Vec<_>>()
                .as_slice(),
            expected_deliveries,
        );
        let a = delivered[0].0;
        let a_state = journal
            .records()
            .iter()
            .rev()
            .find_map(|record| match record.event {
                crate::Event::Run { state, .. } if record.run_id == Some(a) => Some(state),
                _ => None,
            });
        assert_eq!(
            a_state,
            Some(if failure.is_some() {
                crate::RunState::Failed
            } else {
                crate::RunState::Completed
            })
        );
    }

    #[tokio::test]
    async fn nested_settled_hook_triggers_follow_journal_fifo_on_the_handoff_branch() {
        check_nested_settled_hook_fifo(None).await;
    }

    #[tokio::test]
    async fn settled_provider_failure_preserves_remaining_handoff_fifo() {
        check_nested_settled_hook_fifo(Some(HandoffReplyFailure::Provider)).await;
    }

    #[tokio::test]
    async fn usage_settlement_failure_stops_remaining_handoff_fifo() {
        check_nested_settled_hook_fifo(Some(HandoffReplyFailure::Usage)).await;
    }

    #[tokio::test]
    async fn aborted_run_leaves_its_settled_hook_trigger_queued() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(TriggerFromLifecycle {
                settled: true,
                fired: std::sync::atomic::AtomicBool::new(false),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        let mut settlements = session.subscribe_run_settlement();
        let prompt_id = Uuid::new_v4();
        let (result, settlement) =
            platform_time::timeout(std::time::Duration::from_secs(3), async {
                let mut observe = |_: Notification<'_>| {};
                tokio::join!(
                    session.run(Some("user".into()), prompt_id, &mut observe),
                    async {
                        while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
                        let mut wait = std::pin::pin!(control.wait_for_idle());
                        assert!(futures_util::poll!(wait.as_mut()).is_pending());
                        control.abort();
                        wait.await.unwrap();
                        settlements.try_recv().unwrap()
                    }
                )
            })
            .await
            .expect("aborting the prompt must finish with its trigger still queued");
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(
            settlement,
            RunSettlement {
                run_id: prompt_id,
                aborted: true
            }
        );
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert!(control.is_idle().unwrap());
        let journal = session.journal().unwrap();
        let trigger_id = journal
            .pending_custom_trigger()
            .expect("settled hook queued a trigger");
        assert_ne!(trigger_id, prompt_id);
        assert_eq!(journal.queued_custom_messages().len(), 1);
        assert!(!journal.records().iter().any(|record| {
            record.run_id == Some(trigger_id)
                || matches!(record.event, crate::Event::CustomMessageDelivered { id, .. } if id == trigger_id)
        }));
    }

    #[tokio::test]
    async fn completed_reply_replay_skips_settlement_but_follow_up_settles() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut settlements = session.subscribe_run_settlement();
        let run_id = Uuid::new_v4();
        let expected = RunSettlement {
            run_id,
            aborted: false,
        };
        let mut observe = |_: Notification<'_>| {};

        assert_eq!(
            session
                .run(Some("hi".into()), run_id, &mut observe)
                .await
                .unwrap(),
            "answer 1"
        );
        assert_eq!(settlements.try_recv().unwrap(), expected);

        assert_eq!(
            session.run(None, run_id, &mut observe).await.unwrap(),
            "answer 1"
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        assert!(control.is_idle().unwrap());
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );

        control.follow_up("new work").await.unwrap();
        assert_eq!(
            session.run(None, run_id, &mut observe).await.unwrap(),
            "answer 2"
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert_eq!(settlements.try_recv().unwrap(), expected);
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
    }

    #[tokio::test]
    async fn saved_reply_with_fresh_or_interrupted_compaction_publishes_one_settlement() {
        struct OverflowModel {
            calls: AtomicUsize,
            interrupt: bool,
            summary_started: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl Model for OverflowModel {
            async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
                let index = self.calls.fetch_add(1, Ordering::SeqCst);
                if index == 2 && self.interrupt {
                    self.summary_started.notify_one();
                    return std::future::pending().await;
                }
                let text = ["history", "answer", "summary"][index];
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text(text.into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: Some(crate::Usage {
                            input_tokens: if index == 1 { 1001 } else { 10 },
                            output_tokens: 2,
                        }),
                    }),
                ])))
            }
        }

        for interrupt in [false, true] {
            let model = Arc::new(OverflowModel {
                calls: AtomicUsize::new(0),
                interrupt,
                summary_started: tokio::sync::Notify::new(),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .limits(Limits {
                    model_requests: 2,
                    context_window: Some(1000),
                    output_tokens_per_request: 16,
                    compaction_tokens: Some(crate::CompactionTokens {
                        reserve_tokens: Some(0),
                        keep_recent_tokens: None,
                    }),
                    ..Limits::default()
                })
                .in_memory()
                .unwrap();
            let control = session.controls();
            control.set_auto_compaction_enabled(false).unwrap();
            let mut observe = |_: Notification<'_>| {};
            session
                .run(Some("old".into()), Uuid::new_v4(), &mut observe)
                .await
                .unwrap();
            let mut settlements = session.subscribe_run_settlement();
            let run_id = Uuid::new_v4();
            let expected = RunSettlement {
                run_id,
                aborted: false,
            };
            assert_eq!(
                session
                    .run(Some("new".into()), run_id, &mut observe)
                    .await
                    .unwrap(),
                "answer"
            );
            assert_eq!(settlements.try_recv().unwrap(), expected);
            assert_eq!(model.calls.load(Ordering::SeqCst), 2);

            control.set_auto_compaction_enabled(true).unwrap();
            if interrupt {
                platform_time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    result = Box::pin(session.run(None, run_id, &mut observe)) => panic!("expected pending summary, got {result:?}"),
                    _ = model.summary_started.notified() => {}
                }
            }).await.unwrap();
                assert_eq!(
                    settlements.try_recv(),
                    Err(broadcast::error::TryRecvError::Empty)
                );
                assert_eq!(session.resume().await.unwrap(), "answer");
                assert!(session.journal().unwrap().records().iter().any(|record| {
                matches!(&record.event, crate::Event::SourceEntry { format, .. } if format == "pi-rs:silent-overflow-skipped-v1")
            }));
            } else {
                assert_eq!(
                    session.run(None, run_id, &mut observe).await.unwrap(),
                    "answer"
                );
                assert_eq!(model.calls.load(Ordering::SeqCst), 3);
                assert!(session.journal().unwrap().records().iter().any(|record| {
            matches!(&record.event, crate::Event::Compacted { summary, .. } if summary == "summary")
        }));
            }
            assert_eq!(settlements.try_recv().unwrap(), expected);
            assert_eq!(
                session.run(None, run_id, &mut observe).await.unwrap(),
                "answer"
            );
            assert_eq!(model.calls.load(Ordering::SeqCst), 3);
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
        }
    }

    #[tokio::test]
    async fn replay_with_a_queued_next_turn_and_idle_resume_skip_settlement() {
        struct QueueOnReplay(AtomicUsize);
        #[async_trait::async_trait]
        impl Extension for QueueOnReplay {
            fn id(&self) -> &str {
                "queue-on-replay"
            }
            fn handles_lifecycle(&self) -> bool {
                true
            }
            async fn lifecycle_with_host(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn crate::ToolHost>,
            ) -> crate::ExtensionResult<()> {
                if matches!(event, crate::LifecycleEvent::AgentStart { .. })
                    && self.0.fetch_add(1, Ordering::SeqCst) == 1
                {
                    host.send_message(
                        crate::CustomMessage {
                            custom_type: "later".into(),
                            content: crate::ContextContent::Text("next turn".into()),
                            display: false,
                            details: None,
                        },
                        crate::CustomMessageDelivery::NextTurn,
                    )
                    .await?;
                }
                Ok(())
            }
        }

        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(QueueOnReplay(AtomicUsize::new(0))))
            .unwrap()
            .in_memory()
            .unwrap();
        let mut settlements = session.subscribe_run_settlement();
        let mut observe = |_: Notification<'_>| {};
        let id = Uuid::new_v4();
        session
            .run(Some("first".into()), id, &mut observe)
            .await
            .unwrap();
        assert_eq!(settlements.try_recv().unwrap().run_id, id);
        assert_eq!(
            session.run(None, id, &mut observe).await.unwrap(),
            "answer 1"
        );
        assert_eq!(session.journal().unwrap().queued_custom_messages().len(), 1);
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert_eq!(session.resume().await.unwrap(), "answer 1");
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 1);

        assert_eq!(session.prompt("second").await.unwrap(), "answer 2");
        assert_ne!(settlements.try_recv().unwrap().run_id, id);
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert!(
            session
                .journal()
                .unwrap()
                .queued_custom_messages()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn interrupted_replay_and_unfinished_turn_have_distinct_settlements() {
        struct PauseHook {
            replay: bool,
            hits: AtomicUsize,
            paused: tokio::sync::Notify,
        }
        #[async_trait::async_trait]
        impl Extension for PauseHook {
            fn id(&self) -> &str {
                "pause-settlement"
            }
            fn handles_lifecycle(&self) -> bool {
                true
            }
            async fn lifecycle_with_host(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&crate::ExtensionState>,
                _: Arc<dyn crate::ToolHost>,
            ) -> crate::ExtensionResult<()> {
                let relevant = if self.replay {
                    matches!(event, crate::LifecycleEvent::AgentStart { .. })
                } else {
                    matches!(event, crate::LifecycleEvent::TurnEnd { .. })
                };
                if relevant && self.hits.fetch_add(1, Ordering::SeqCst) == usize::from(self.replay)
                {
                    self.paused.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            }
        }

        for replay in [true, false] {
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let hook = Arc::new(PauseHook {
                replay,
                hits: AtomicUsize::new(0),
                paused: tokio::sync::Notify::new(),
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .extension(hook.clone())
                .unwrap()
                .in_memory()
                .unwrap();
            let mut settlements = session.subscribe_run_settlement();
            let mut observe = |_: Notification<'_>| {};
            let id = Uuid::new_v4();
            let input = if replay {
                session
                    .run(Some("first".into()), id, &mut observe)
                    .await
                    .unwrap();
                assert_eq!(settlements.try_recv().unwrap().run_id, id);
                None
            } else {
                Some("first".into())
            };
            {
                let mut pending = Box::pin(session.run(input, id, &mut observe));
                platform_time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        result = &mut pending => panic!("callback did not pause: {result:?}"),
                        _ = hook.paused.notified() => {}
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            if replay {
                assert_eq!(
                    session.run(None, id, &mut observe).await.unwrap(),
                    "answer 1"
                );
            } else {
                assert_eq!(session.resume().await.unwrap(), "answer 1");
                assert_eq!(hook.hits.load(Ordering::SeqCst), 2);
                assert!(!settlements.try_recv().unwrap().aborted);
            }
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            assert_eq!(session.resume().await.unwrap(), "answer 1");
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            assert_eq!(model.0.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn aborted_undelivered_trigger_settles_only_after_restart() {
        struct BlockPreflight(tokio::sync::Notify);

        #[async_trait::async_trait]
        impl Extension for BlockPreflight {
            fn id(&self) -> &str {
                "block-trigger-preflight"
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start(
                &self,
                event: &crate::BeforeAgentStartEvent,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<crate::BeforeAgentStartResult> {
                assert!(matches!(
                    &event.trigger,
                    crate::AgentStartTrigger::Custom { .. }
                ));
                self.0.notify_one();
                std::future::pending().await
            }
        }

        let run_id = Uuid::new_v4();
        let mut journal = Session::with_store(MemoryStore::default()).unwrap();
        crate::agent::queue_custom_message(
            &mut journal,
            crate::QueuedCustomMessage {
                id: run_id,
                delivery: crate::CustomMessageDelivery::TriggerTurn,
                message: crate::CustomMessage {
                    custom_type: "trigger".into(),
                    content: crate::ContextContent::Text("pending".into()),
                    display: false,
                    details: None,
                },
            },
            &mut |_| {},
        )
        .unwrap();
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let hook = Arc::new(BlockPreflight(tokio::sync::Notify::new()));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(hook.clone())
            .unwrap()
            .build(journal)
            .unwrap();
        let control = session.controls();
        let mut settlements = session.subscribe_run_settlement();
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.start(), async {
                hook.0.notified().await;
                let mut wait = std::pin::pin!(control.wait_for_idle());
                assert!(futures_util::poll!(wait.as_mut()).is_pending());
                control.abort();
                wait.await.unwrap();
            })
        })
        .await
        .expect("aborting the trigger must release the idle waiter");
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );

        let restored = {
            let journal = session.journal().unwrap();
            assert_eq!(journal.pending_custom_trigger(), Some(run_id));
            assert!(journal.records().iter().any(|record| {
                record.run_id == Some(run_id)
                    && matches!(
                        record.event,
                        crate::Event::Run {
                            state: crate::RunState::Cancelled,
                            ..
                        }
                    )
            }));
            Session::from_records(journal.records().to_vec()).unwrap()
        };
        session.close().await.unwrap();

        let mut restarted = SessionBuilder::new(model.clone(), "fixture")
            .build(restored)
            .unwrap();
        let mut settlements = restarted.subscribe_run_settlement();
        // resume() drains the pending trigger, then reads its answer with a
        // fresh run ID. Only the completed trigger publishes a settlement.
        assert_eq!(restarted.resume().await.unwrap(), "answer 1");
        restarted.start().await.unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        assert_eq!(restarted.journal().unwrap().pending_custom_trigger(), None);
        assert_eq!(
            settlements.try_recv().unwrap(),
            RunSettlement {
                run_id,
                aborted: false,
            }
        );
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
    }

    #[tokio::test]
    async fn interrupted_trigger_handoff_resumes_same_run_without_duplicate_delivery() {
        for phase in 0..4 {
            let id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "trigger".into(),
                content: crate::ContextContent::Text("recover".into()),
                display: false,
                details: None,
            };
            let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id,
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                    message: message.clone(),
                },
                &mut |_| {},
            )
            .unwrap();
            if phase >= 1 {
                journal.set_run_id(Some(id));
                journal
                    .append(crate::Event::Run {
                        state: crate::RunState::Running,
                        initial: None,
                    })
                    .unwrap();
                if phase >= 2 {
                    journal
                        .append(crate::Event::CustomMessageDelivered { id, message })
                        .unwrap();
                }
                if phase == 3 {
                    journal
                        .append(crate::Event::Assistant {
                            content: "already answered".into(),
                            invocations: vec![],
                            usage: None,
                            request_id: None,
                        })
                        .unwrap();
                }
                journal.set_run_id(None);
            }
            let restored = Session::from_records(journal.records().to_vec()).unwrap();
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .build(restored)
                .unwrap();
            let mut settlements = session.subscribe_run_settlement();
            session.start().await.unwrap();
            session.start().await.unwrap();
            assert_eq!(
                model.0.load(Ordering::SeqCst),
                usize::from(phase != 3),
                "phase {phase}"
            );
            assert_eq!(
                settlements.try_recv().unwrap(),
                RunSettlement {
                    run_id: id,
                    aborted: false,
                },
                "phase {phase}"
            );
            assert_eq!(
                settlements.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );
            assert_eq!(session.journal().unwrap().records().iter().filter(|r| matches!(r.event, crate::Event::CustomMessageDelivered { id: delivered, .. } if delivered == id)).count(), 1);
            assert!(
                session
                    .journal()
                    .unwrap()
                    .pending_custom_trigger()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn waiting_and_undelivered_cancelled_triggers_resume_on_start() {
        for state in [
            crate::RunState::WaitingForOperation,
            crate::RunState::WaitingForReconciliation,
            crate::RunState::Cancelled,
        ] {
            let id = Uuid::new_v4();
            let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id,
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                    message: crate::CustomMessage {
                        custom_type: "trigger".into(),
                        content: crate::ContextContent::Text("pending".into()),
                        display: false,
                        details: None,
                    },
                },
                &mut |_| {},
            )
            .unwrap();
            journal.set_run_id(Some(id));
            journal
                .append(crate::Event::Run {
                    state,
                    initial: None,
                })
                .unwrap();
            journal.set_run_id(None);
            let restored = Session::from_records(journal.records().to_vec()).unwrap();
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .build(restored)
                .unwrap();
            session.start().await.unwrap();
            assert_eq!(model.0.load(Ordering::SeqCst), 1, "{state:?}");
            assert!(
                session
                    .journal()
                    .unwrap()
                    .pending_custom_trigger()
                    .is_none()
            );
            assert_eq!(session.journal().unwrap().records().iter().filter(|r| matches!(r.event, crate::Event::CustomMessageDelivered { id: delivered, .. } if delivered == id)).count(), 1);
        }
    }

    #[tokio::test]
    async fn delivered_waiting_triggers_resume_but_delivered_cancelled_trigger_does_not() {
        for (state, should_resume) in [
            (crate::RunState::WaitingForOperation, true),
            (crate::RunState::WaitingForReconciliation, true),
            (crate::RunState::Cancelled, false),
        ] {
            let id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "trigger".into(),
                content: crate::ContextContent::Text("already delivered".into()),
                display: false,
                details: None,
            };
            let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id,
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                    message: message.clone(),
                },
                &mut |_| {},
            )
            .unwrap();
            journal.set_run_id(Some(id));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: None,
                })
                .unwrap();
            journal
                .append(crate::Event::CustomMessageDelivered { id, message })
                .unwrap();
            journal
                .append(crate::Event::Run {
                    state,
                    initial: None,
                })
                .unwrap();
            journal.set_run_id(None);
            let restored = Session::from_records(journal.records().to_vec()).unwrap();
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .build(restored)
                .unwrap();
            session.start().await.unwrap();
            assert_eq!(
                model.0.load(Ordering::SeqCst),
                usize::from(should_resume),
                "{state:?}"
            );
            assert_eq!(session.journal().unwrap().records().iter().filter(|r| matches!(r.event, crate::Event::CustomMessageDelivered { id: delivered, .. } if delivered == id)).count(), 1);
        }
    }

    #[tokio::test]
    async fn earlier_waiting_trigger_resumes_after_a_later_completed_run() {
        for delivered in [false, true] {
            let id = Uuid::new_v4();
            let message = crate::CustomMessage {
                custom_type: "trigger".into(),
                content: crate::ContextContent::Text("recover earlier".into()),
                display: false,
                details: None,
            };
            let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id,
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                    message: message.clone(),
                },
                &mut |_| {},
            )
            .unwrap();
            journal.set_run_id(Some(id));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: None,
                })
                .unwrap();
            if delivered {
                journal
                    .append(crate::Event::CustomMessageDelivered { id, message })
                    .unwrap();
            }
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::WaitingForOperation,
                    initial: None,
                })
                .unwrap();
            let later = Uuid::new_v4();
            journal.set_run_id(Some(later));
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: Some("later".into()),
                })
                .unwrap();
            journal
                .append(crate::Event::User {
                    content: "later".into(),
                    input_id: Some(later),
                })
                .unwrap();
            journal
                .append(crate::Event::Assistant {
                    content: "later answer".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            journal
                .append(crate::Event::Run {
                    state: crate::RunState::Completed,
                    initial: None,
                })
                .unwrap();
            journal.set_run_id(None);
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .build(Session::from_records(journal.records().to_vec()).unwrap())
                .unwrap();
            session.start().await.unwrap();
            assert_eq!(model.0.load(Ordering::SeqCst), 1, "delivered={delivered}");
            assert!(
                session
                    .journal()
                    .unwrap()
                    .pending_custom_trigger()
                    .is_none()
            );
            assert_eq!(session.journal().unwrap().records().iter().filter(|r| matches!(r.event, crate::Event::CustomMessageDelivered { id: x, .. } if x == id)).count(), 1);
        }
    }

    struct ReplayStartHook {
        ready: Arc<tokio::sync::Notify>,
        calls: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Extension for ReplayStartHook {
        fn id(&self) -> &str {
            "replay-start"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::AgentStart { .. }) {
                let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
                let message = crate::CustomMessage {
                    custom_type: "start".into(),
                    content: crate::ContextContent::Text(
                        if attempt == 0 { "once" } else { "changed path" }.into(),
                    ),
                    display: false,
                    details: None,
                };
                if attempt == 0 {
                    host.send_message(message, crate::CustomMessageDelivery::Steer)
                        .await?;
                    self.ready.notify_one();
                    std::future::pending::<()>().await;
                } else {
                    host.send_message(message, crate::CustomMessageDelivery::Steer)
                        .await?;
                }
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn unkeyed_agent_start_replay_accepts_changed_paths() {
        let ready = Arc::new(tokio::sync::Notify::new());
        let hook = Arc::new(ReplayStartHook {
            ready: ready.clone(),
            calls: AtomicUsize::new(0),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = EchoModel(AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        let cancel = CancellationToken::new();
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        let mut observer = |_: Notification<'_>| {};
        let (first, ()) = tokio::join!(
            agent.run_correlated(
                &mut session,
                run_id,
                Some("prompt".into()),
                &mut inputs,
                &cancel,
                &mut observer
            ),
            async {
                ready.notified().await;
                cancel.cancel();
            }
        );
        assert!(matches!(first, Err(Error::Cancelled)));
        let original = session.records().to_vec();
        for before_delivery in [false, true] {
            let mut records = original.clone();
            if before_delivery {
                let index = records
                    .iter()
                    .position(|record| {
                        matches!(record.event, crate::Event::CustomMessageQueued { .. })
                    })
                    .unwrap();
                records.truncate(index + 1);
            }
            let mut session = Session::from_records(records).unwrap();
            agent
                .run_correlated(
                    &mut session,
                    run_id,
                    None,
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(session.records().iter().filter(|r| matches!(&r.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "start")).count(), 2);
            assert_eq!(session.records().iter().filter(|r| matches!(&r.event, crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "start")).count(), 2);
        }
        assert_eq!(hook.calls.load(Ordering::SeqCst), 3);
    }

    struct KeyedCallbackHook {
        phase: &'static str,
        ready: Arc<tokio::sync::Notify>,
        calls: AtomicUsize,
    }
    impl KeyedCallbackHook {
        async fn send(&self, host: Arc<dyn crate::ToolHost>) -> crate::ExtensionResult<()> {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
            let keys = if attempt == 0 {
                ["first", "second"]
            } else {
                ["second", "first"]
            };
            for key in keys {
                host.send_message_with_key(
                    crate::CustomMessage {
                        custom_type: "keyed".into(),
                        content: crate::ContextContent::Text(key.into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::Steer,
                    key,
                )
                .await?;
            }
            if attempt == 0 {
                self.ready.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }
    #[async_trait::async_trait]
    impl Extension for KeyedCallbackHook {
        fn id(&self) -> &str {
            "keyed-callback"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_context_with_system(&self) -> bool {
            self.phase == "context"
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if (self.phase == "agent_start"
                && matches!(event, crate::LifecycleEvent::AgentStart { .. }))
                || (self.phase == "turn_start"
                    && matches!(event, crate::LifecycleEvent::TurnStart { .. }))
            {
                self.send(host).await?;
            }
            Ok(())
        }
        async fn before_request_with_host(
            &self,
            _: &mut crate::ContextRequest<'_>,
            _: crate::RequestPurpose,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            if self.phase == "before_request" {
                self.send(host).await?;
            }
            Ok(crate::ContextChange::Unchanged)
        }
        async fn context_with_system_with_host(
            &self,
            _: &mut crate::ContextMessages<'_>,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            if self.phase == "context" {
                self.send(host).await?;
            }
            Ok(crate::ContextChange::Unchanged)
        }
    }
    #[tokio::test]
    async fn keyed_callbacks_replay_after_crash_in_changed_order_without_duplicates() {
        for phase in ["agent_start", "before_request", "context", "turn_start"] {
            let ready = Arc::new(tokio::sync::Notify::new());
            let hook = Arc::new(KeyedCallbackHook {
                phase,
                ready: ready.clone(),
                calls: AtomicUsize::new(0),
            });
            let mut registry = Registry::default();
            registry.register(hook.clone()).unwrap();
            let model = EchoModel(AtomicUsize::new(0));
            let agent = Agent {
                model: &model,
                model_name: "fixture",
                registry: &registry,
                system_prompt: "test",
                limits: Limits::default(),
            };
            let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
            let run_id = Uuid::new_v4();
            let cancel = CancellationToken::new();
            let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
            let mut observer = |_: Notification<'_>| {};
            let (first, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(
                    agent.run_correlated(
                        &mut session,
                        run_id,
                        Some("prompt".into()),
                        &mut inputs,
                        &cancel,
                        &mut observer
                    ),
                    async {
                        ready.notified().await;
                        cancel.cancel();
                    }
                )
            })
            .await
            .unwrap();
            assert!(matches!(first, Err(Error::Cancelled)), "{phase}");
            let mut session = Session::from_records(session.records().to_vec()).unwrap();
            agent
                .run_correlated(
                    &mut session,
                    run_id,
                    None,
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(hook.calls.load(Ordering::SeqCst), 2, "{phase}");
            assert_eq!(session.records().iter().filter(|r| matches!(&r.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "keyed")).count(), 2, "{phase}");
            assert_eq!(session.records().iter().filter(|r| matches!(&r.event, crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "keyed")).count(), 2, "{phase}");
        }
    }

    struct TurnEndRecoveryHook {
        before_first: bool,
        calls: AtomicUsize,
        paused: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl Extension for TurnEndRecoveryHook {
        fn id(&self) -> &str {
            "turn-end-recovery"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            let crate::LifecycleEvent::TurnEnd {
                turn_index: 0,
                messages,
                ..
            } = event
            else {
                return Ok(());
            };
            let first_attempt = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
            for (index, key) in ["one", "two"].into_iter().enumerate() {
                if first_attempt && (index == 0) == self.before_first {
                    self.paused.notify_one();
                    std::future::pending::<()>().await;
                }
                host.send_message_with_key(
                    crate::CustomMessage {
                        custom_type: "turn-end-recovery".into(),
                        content: crate::ContextContent::Text(format!("{key}:{}", messages.len())),
                        display: false,
                        details: None,
                    },
                    if key == "one" {
                        crate::CustomMessageDelivery::AfterTurn
                    } else {
                        crate::CustomMessageDelivery::NextTurn
                    },
                    key,
                )
                .await?;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn turn_end_recovers_before_and_between_keyed_sends() {
        for before_first in [true, false] {
            let hook = Arc::new(TurnEndRecoveryHook {
                before_first,
                calls: AtomicUsize::new(0),
                paused: tokio::sync::Notify::new(),
            });
            let mut registry = Registry::default();
            registry.register(hook.clone()).unwrap();
            let model = EchoModel(AtomicUsize::new(0));
            let agent = Agent {
                model: &model,
                model_name: "fixture",
                registry: &registry,
                system_prompt: "test",
                limits: Limits::default(),
            };
            let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
            let run_id = Uuid::new_v4();
            session.set_run_id(Some(run_id));
            session
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: Some("prompt".into()),
                })
                .unwrap();
            session
                .append(crate::Event::User {
                    content: "prompt".into(),
                    input_id: Some(run_id),
                })
                .unwrap();
            session
                .append(crate::Event::Assistant {
                    content: "answer".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            session.set_run_id(None);
            let cancel = CancellationToken::new();
            let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(16);
            let mut observer = |_: Notification<'_>| {};
            let (first, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(
                    agent.run_correlated(
                        &mut session,
                        run_id,
                        None,
                        &mut inputs,
                        &cancel,
                        &mut observer
                    ),
                    async {
                        hook.paused.notified().await;
                        cancel.cancel();
                    }
                )
            })
            .await
            .unwrap();
            assert!(matches!(first, Err(Error::Cancelled)));
            assert!(!session.records().iter().any(|record| matches!(&record.event,
                crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "turn-end-recovery")));
            let mut restored = Session::from_records(session.records().to_vec()).unwrap();
            let answer = agent
                .run_correlated(
                    &mut restored,
                    run_id,
                    None,
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(answer, "answer");
            assert_eq!(model.0.load(Ordering::SeqCst), 0);
            assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
                crate::Event::CustomMessageQueued { input } if input.message.custom_type == "turn-end-recovery")).count(), 2);
            assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
                crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "turn-end-recovery")).count(), 1);
            assert_eq!(
                restored
                    .records()
                    .iter()
                    .filter(|record| matches!(
                        record.event,
                        crate::Event::TurnEndCallbacksCompleted { .. }
                    ))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn new_run_finishes_cancelled_trigger_turn_end_before_deferred_delivery() {
        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: false,
            calls: AtomicUsize::new(0),
            paused: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = EchoModel(AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let old_run = Uuid::new_v4();
        let initial = crate::CustomMessage {
            custom_type: "trigger".into(),
            content: crate::ContextContent::Text("start".into()),
            display: false,
            details: None,
        };
        session
            .append(crate::Event::CustomMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: old_run,
                    message: initial.clone(),
                    delivery: crate::CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        session.set_run_id(Some(old_run));
        session
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: None,
            })
            .unwrap();
        session
            .append(crate::Event::CustomMessageDelivered {
                id: old_run,
                message: initial,
            })
            .unwrap();
        let assistant_record = session
            .append(crate::Event::Assistant {
                content: "old answer".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            })
            .unwrap()
            .id;
        session.set_run_id(None);
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(16);
        let cancel = CancellationToken::new();
        let mut observer = |_: Notification<'_>| {};
        let (first, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(
                agent.run_correlated(
                    &mut session,
                    old_run,
                    None,
                    &mut inputs,
                    &cancel,
                    &mut observer
                ),
                async {
                    hook.paused.notified().await;
                    cancel.cancel();
                }
            )
        })
        .await
        .unwrap();
        assert!(matches!(first, Err(Error::Cancelled)));
        assert!(session.pending_custom_trigger().is_none());
        let mut restored = Session::from_records(session.records().to_vec()).unwrap();
        let new_run = Uuid::new_v4();
        agent
            .run_correlated(
                &mut restored,
                new_run,
                Some("new prompt".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        let records = restored.records();
        let completed = records.iter().position(|record| matches!(record.event, crate::Event::TurnEndCallbacksCompleted { assistant_record: id } if id == assistant_record)).unwrap();
        let delivered = records.iter().position(|record| matches!(&record.event, crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "turn-end-recovery")).unwrap();
        let user = records.iter().position(|record| matches!(&record.event, crate::Event::User { content, .. } if content == "new prompt")).unwrap();
        assert!(completed < delivered && delivered < user);
        assert_eq!(records.iter().filter(|record| record.run_id == Some(old_run) && matches!(&record.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "turn-end-recovery")).count(), 2);
    }

    #[tokio::test]
    async fn image_prompt_resolves_previous_turn_before_journaling_input() {
        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: false,
            calls: AtomicUsize::new(1),
            paused: tokio::sync::Notify::new(),
        });
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut journal = Session::with_store(crate::MemoryStore::default()).unwrap();
        let previous = Uuid::new_v4();
        journal.set_run_id(Some(previous));
        journal
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: Some("old".into()),
            })
            .unwrap();
        journal
            .append(crate::Event::User {
                content: "old".into(),
                input_id: Some(previous),
            })
            .unwrap();
        let assistant_record = journal
            .append(crate::Event::Assistant {
                content: "old answer".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            })
            .unwrap()
            .id;
        journal.set_run_id(None);
        let mut session =
            SessionBuilder::new(Arc::new(TreeCaptureModel(requests.clone())), "fixture")
                .extension(hook)
                .unwrap()
                .build(journal)
                .unwrap();
        session
            .prompt_with_images(
                "new image",
                vec![crate::ImageContent {
                    data: "aGVsbG8=".into(),
                    mime_type: "image/png".into(),
                }],
            )
            .await
            .unwrap();
        let records = session.journal().unwrap().records().to_vec();
        let completed = records.iter().position(|record| matches!(record.event,
            crate::Event::TurnEndCallbacksCompleted { assistant_record: id } if id == assistant_record)).unwrap();
        let delivered = records.iter().position(|record| record.run_id == Some(previous) && matches!(&record.event,
            crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "turn-end-recovery")).unwrap();
        let image = records
            .iter()
            .position(|record| {
                matches!(&record.event,
            crate::Event::UserWithImages { content, .. } if content == "new image")
            })
            .unwrap();
        assert!(completed < delivered && delivered < image);
        let snapshots = requests.lock().unwrap();
        assert_eq!(snapshots.len(), 1);
        let before = snapshots[0]
            .iter()
            .position(|message| matches!(message, Message::User { content } if content == "one:1"))
            .unwrap();
        let image = snapshots[0].iter().position(|message| matches!(message, Message::UserWithImages { content, .. } if content == "new image")).unwrap();
        assert!(before < image);
    }

    #[tokio::test]
    async fn unfinished_turn_end_runs_before_recovered_tool_turn_advances() {
        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: false,
            calls: AtomicUsize::new(1),
            paused: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let agent = Agent {
            model: &TaskModel,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        let operation_id = Uuid::new_v4();
        session.set_run_id(Some(run_id));
        session
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: Some("prompt".into()),
            })
            .unwrap();
        session
            .append(crate::Event::User {
                content: "prompt".into(),
                input_id: Some(run_id),
            })
            .unwrap();
        session
            .append(crate::Event::Assistant {
                content: String::new(),
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: crate::ToolCall {
                        id: "job-call".into(),
                        name: "job".into(),
                        arguments: "{}".into(),
                    },
                }],
                usage: None,
                request_id: None,
            })
            .unwrap();
        session
            .append(crate::Event::ToolStarted {
                operation_id,
                tool_execution: None,
            })
            .unwrap();
        session
            .append(crate::Event::ToolFinished {
                operation_id,
                outcome: crate::Outcome::Succeeded("job result".into()),
                states: Default::default(),
            })
            .unwrap();
        session.set_run_id(None);
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        let answer = agent
            .run_correlated(
                &mut session,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(answer, "done");
        let records = session.records();
        let end = records
            .iter()
            .position(|record| {
                matches!(record.event, crate::Event::TurnEndCallbacksCompleted { .. })
            })
            .unwrap();
        let request = records
            .iter()
            .position(|record| matches!(record.event, crate::Event::ModelRequested { .. }))
            .unwrap();
        assert!(end < request);
        assert_eq!(records.iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageQueued { input } if input.message.custom_type == "turn-end-recovery")).count(), 2);
    }

    #[tokio::test]
    async fn legacy_completed_turn_does_not_repeat_turn_end_on_resume() {
        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: false,
            calls: AtomicUsize::new(1),
            paused: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = EchoModel(AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut original = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        original.set_run_id(Some(run_id));
        original
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: Some("prompt".into()),
            })
            .unwrap();
        original
            .append(crate::Event::User {
                content: "prompt".into(),
                input_id: Some(run_id),
            })
            .unwrap();
        original
            .append(crate::Event::Assistant {
                content: "answer".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            })
            .unwrap();
        let mut legacy = original.records().to_vec();
        for record in &mut legacy {
            record.version = 2;
        }
        let mut restored = Session::from_records(legacy).unwrap();
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        let answer = agent
            .run_correlated(
                &mut restored,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(answer, "answer");
        assert_eq!(hook.calls.load(Ordering::SeqCst), 1);
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        assert!(
            !restored.records().iter().any(|record| matches!(
                record.event,
                crate::Event::TurnEndCallbacksCompleted { .. }
            ))
        );
    }

    #[tokio::test]
    async fn upgraded_v2_journal_recovers_new_interrupted_turn_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.jsonl");
        let mut legacy = Session::with_store(MemoryStore::default()).unwrap();
        legacy.set_run_id(Some(Uuid::new_v4()));
        legacy
            .append(crate::Event::Assistant {
                content: "old answer".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            })
            .unwrap();
        let mut records = legacy.records().to_vec();
        for record in &mut records {
            record.version = 2;
        }
        let contents = records
            .iter()
            .map(|record| serde_json::to_string(record).unwrap() + "\n")
            .collect::<String>();
        std::fs::write(&path, contents).unwrap();

        let new_run = Uuid::new_v4();
        let assistant_id = {
            let mut session = Session::open(&path).unwrap();
            session.set_run_id(Some(new_run));
            session
                .append(crate::Event::Run {
                    state: crate::RunState::Running,
                    initial: Some("new prompt".into()),
                })
                .unwrap();
            session
                .append(crate::Event::User {
                    content: "new prompt".into(),
                    input_id: Some(new_run),
                })
                .unwrap();
            let assistant = session
                .append(crate::Event::Assistant {
                    content: "new answer".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                })
                .unwrap();
            assert_eq!(assistant.version, crate::journal::TURN_END_JOURNAL_VERSION);
            assistant.id
        }; // Simulate interruption after the assistant record, before turn-end callbacks.

        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: false,
            calls: AtomicUsize::new(1),
            paused: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = EchoModel(AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut reopened = Session::open(&path).unwrap();
        assert_eq!(reopened.records()[0].version, 2);
        agent
            .resolve_prior_turn_end(
                &mut reopened,
                Uuid::new_v4(),
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(
            hook.calls.load(Ordering::SeqCst),
            2,
            "only the new turn must invoke the callback"
        );
        assert!(reopened.records().iter().any(|record| matches!(record.event, crate::Event::TurnEndBoundaryApplied { assistant_record } if assistant_record == assistant_id)));
    }

    struct LegacyDeferredModel;
    #[async_trait::async_trait]
    impl Model for LegacyDeferredModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let tool = request.messages.iter().position(|message| matches!(message, Message::Tool { content, .. } if content == "job result")).unwrap();
            let deferred = request.messages.iter().position(|message| matches!(message, Message::User { content } if content == "legacy deferred")).unwrap();
            assert!(tool < deferred);
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }
    #[tokio::test]
    async fn legacy_tool_turn_delivers_deferred_context_before_next_request() {
        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: false,
            calls: AtomicUsize::new(1),
            paused: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let agent = Agent {
            model: &LegacyDeferredModel,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut original = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        let operation_id = Uuid::new_v4();
        original.set_run_id(Some(run_id));
        original
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: Some("prompt".into()),
            })
            .unwrap();
        original
            .append(crate::Event::User {
                content: "prompt".into(),
                input_id: Some(run_id),
            })
            .unwrap();
        original
            .append(crate::Event::Assistant {
                content: String::new(),
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: crate::ToolCall {
                        id: "job-call".into(),
                        name: "job".into(),
                        arguments: "{}".into(),
                    },
                }],
                usage: None,
                request_id: None,
            })
            .unwrap();
        original
            .append(crate::Event::ToolStarted {
                operation_id,
                tool_execution: None,
            })
            .unwrap();
        original
            .append(crate::Event::ToolFinished {
                operation_id,
                outcome: crate::Outcome::Succeeded("job result".into()),
                states: Default::default(),
            })
            .unwrap();
        original
            .append(crate::Event::CustomMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: Uuid::new_v4(),
                    delivery: crate::CustomMessageDelivery::AfterTurn,
                    message: crate::CustomMessage {
                        custom_type: "legacy".into(),
                        content: crate::ContextContent::Text("legacy deferred".into()),
                        display: false,
                        details: None,
                    },
                },
            })
            .unwrap();
        let mut records = original.records().to_vec();
        for record in &mut records {
            record.version = 2;
        }
        let mut restored = Session::from_records(records).unwrap();
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        assert_eq!(
            agent
                .run_correlated(
                    &mut restored,
                    run_id,
                    None,
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {}
                )
                .await
                .unwrap(),
            "done"
        );
        assert_eq!(hook.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn recovery_applies_deferred_context_after_completed_turn_end_once() {
        let hook = Arc::new(TurnEndRecoveryHook {
            before_first: true,
            calls: AtomicUsize::new(0),
            paused: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = EchoModel(AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        session.set_run_id(Some(run_id));
        session
            .append(crate::Event::Run {
                state: crate::RunState::Running,
                initial: Some("prompt".into()),
            })
            .unwrap();
        session
            .append(crate::Event::User {
                content: "prompt".into(),
                input_id: Some(run_id),
            })
            .unwrap();
        let assistant_record = session
            .append(crate::Event::Assistant {
                content: "answer".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            })
            .unwrap()
            .id;
        let message_id = Uuid::new_v4();
        session
            .append(crate::Event::CustomMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: message_id,
                    delivery: crate::CustomMessageDelivery::AfterTurn,
                    message: crate::CustomMessage {
                        custom_type: "deferred".into(),
                        content: crate::ContextContent::Text("context".into()),
                        display: false,
                        details: None,
                    },
                },
            })
            .unwrap();
        session
            .append(crate::Event::TurnEndCallbacksCompleted { assistant_record })
            .unwrap();
        session.set_run_id(None);
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        let answer = agent
            .run_correlated(
                &mut session,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(answer, "answer");
        assert_eq!(hook.calls.load(Ordering::SeqCst), 0);
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        let restored = Session::from_records(session.records().to_vec()).unwrap();
        assert_eq!(
            restored
                .records()
                .iter()
                .filter(|record| matches!(record.event,
            crate::Event::CustomMessageDelivered { id, .. } if id == message_id))
                .count(),
            1
        );
    }

    struct ScopedKeyHook(&'static str);

    struct RetryOnceModel(AtomicUsize);
    #[async_trait::async_trait]
    impl Model for RetryOnceModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(Error::RetryableModel("retry".into()));
            }
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            )])))
        }
    }
    #[tokio::test]
    async fn sdk_controls_report_and_toggle_automatic_retry_during_backoff() {
        let model = Arc::new(RetryOnceModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let control = session.controls();
        control
            .set_retry_settings(crate::RetrySettings {
                enabled: false,
                max_retries: 2,
                base_delay_ms: 60_000,
                max_agent_delay_ms: 80_000,
            })
            .unwrap();
        assert_eq!(control.retry_attempt().unwrap(), 0);
        assert!(!control.retry_settings().unwrap().enabled);
        assert!(!control.is_retrying().unwrap());
        control.set_auto_retry_enabled(true).unwrap();
        assert!(control.retry_settings().unwrap().enabled);

        let mut events = session.subscribe();
        let mut settlements = session.subscribe_run_settlement();
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("retry from the host"), async {
                loop {
                    if let SessionEvent::Retry(crate::RetryEvent::Start {
                        attempt,
                        max_attempts,
                        delay_ms,
                        ..
                    }) = events.recv().await.unwrap()
                    {
                        assert_eq!((attempt, max_attempts, delay_ms), (1, 2, 60_000));
                        break;
                    }
                }
                assert!(control.is_retrying().unwrap());
                assert_eq!(control.retry_attempt().unwrap(), 1);
                control.set_auto_retry_enabled(false).unwrap();
                let settings = control.retry_settings().unwrap();
                assert!(!settings.enabled);
                assert_eq!(
                    (
                        settings.max_retries,
                        settings.base_delay_ms,
                        settings.max_agent_delay_ms
                    ),
                    (2, 60_000, 80_000)
                );
                assert!(control.is_retrying().unwrap());
                control.abort_retry().unwrap();
            })
        })
        .await
        .expect("the host should cancel the backoff");
        assert!(matches!(result, Err(Error::Cancelled)));
        let settlement = settlements.try_recv().unwrap();
        assert!(!settlement.aborted);
        assert_eq!(
            settlements.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );
        assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| {
            matches!(event, SessionEvent::RunEnded { run_id, succeeded: false }
                if run_id == settlement.run_id)
        }));
        assert_eq!(control.retry_attempt().unwrap(), 0);
        assert!(!control.is_retrying().unwrap());
        assert_eq!(model.0.load(Ordering::SeqCst), 1);

        session.close().await.unwrap();
        assert!(control.is_retrying().is_err());
        assert!(control.retry_attempt().is_err());
        assert!(control.retry_settings().is_err());
        assert!(control.set_auto_retry_enabled(true).is_err());
    }

    struct RetryAttemptModel {
        calls: std::sync::atomic::AtomicU32,
        entered_retry: mpsc::UnboundedSender<u32>,
        release_retry: tokio::sync::Semaphore,
        last_attempt_succeeds: bool,
    }

    #[async_trait::async_trait]
    impl Model for RetryAttemptModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            let attempt = self.calls.fetch_add(1, Ordering::Relaxed);
            if attempt != 0 {
                self.entered_retry.send(attempt).unwrap();
                self.release_retry.acquire().await.unwrap().forget();
            }
            if attempt < 2 || !self.last_attempt_succeeds {
                return Err(Error::RetryableModel("retry".into()));
            }
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            )])))
        }
    }

    fn retry_attempt_fixture(
        last_attempt_succeeds: bool,
    ) -> (
        AgentSession,
        Arc<RetryAttemptModel>,
        mpsc::UnboundedReceiver<u32>,
    ) {
        let (entered_retry, observed_retry) = mpsc::unbounded_channel();
        let model = Arc::new(RetryAttemptModel {
            calls: std::sync::atomic::AtomicU32::new(0),
            entered_retry,
            release_retry: tokio::sync::Semaphore::new(0),
            last_attempt_succeeds,
        });
        let session = SessionBuilder::new(model.clone(), "retry fixture")
            .in_memory()
            .unwrap();
        session
            .controls()
            .set_retry_settings(crate::RetrySettings {
                enabled: true,
                max_retries: 2,
                base_delay_ms: 0,
                max_agent_delay_ms: 0,
            })
            .unwrap();
        (session, model, observed_retry)
    }

    #[tokio::test]
    async fn sdk_retry_attempt_remains_visible_during_reissued_requests() {
        for succeeds in [true, false] {
            let (mut session, model, mut observed_retry) = retry_attempt_fixture(succeeds);
            let control = session.controls();
            let mut ended_successfully = false;
            let mut observe = |notification: Notification<'_>| {
                if let Notification::Retry(crate::RetryEvent::End {
                    success: true,
                    attempt,
                    ..
                }) = notification
                {
                    assert_eq!(control.retry_attempt().unwrap(), attempt);
                    ended_successfully = true;
                }
            };
            let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(
                    session.prompt_with_observer("response retry", &mut observe),
                    async {
                        for attempt in 1..=2 {
                            assert_eq!(observed_retry.recv().await, Some(attempt));
                            assert_eq!(control.retry_attempt().unwrap(), attempt);
                            assert!(!control.is_retrying().unwrap());
                            model.release_retry.add_permits(1);
                        }
                    }
                )
            })
            .await
            .expect("both retries should reach the model");
            assert_eq!(result.is_ok(), succeeds);
            assert_eq!(ended_successfully, succeeds);
            assert_eq!(control.retry_attempt().unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn sdk_retry_attempt_clears_when_the_prompt_future_is_dropped() {
        let (mut session, _model, mut observed_retry) = retry_attempt_fixture(true);
        let control = session.controls();
        let mut prompt = Box::pin(session.prompt("drop during retry"));
        platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::select! {
                attempt = observed_retry.recv() => assert_eq!(attempt, Some(1)),
                result = &mut prompt => panic!("retry did not pause at the model: {result:?}"),
            }
        })
        .await
        .expect("the first retry should reach the model");
        assert_eq!(control.retry_attempt().unwrap(), 1);
        drop(prompt);
        assert_eq!(control.retry_attempt().unwrap(), 0);
    }

    struct PrepareRetryModel(AtomicUsize);
    #[async_trait::async_trait]
    impl Model for PrepareRetryModel {
        async fn prepare_context<'a>(
            &'a self,
            _: &ModelRequest,
        ) -> Result<Option<Arc<dyn Model + 'a>>> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(Error::RetryableModel("prepare again".into()))
            } else {
                Ok(None)
            }
        }
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            )])))
        }
    }
    struct RetryTurnStartHook;
    #[async_trait::async_trait]
    impl Extension for RetryTurnStartHook {
        fn id(&self) -> &str {
            "retry-turn-start"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::TurnStart { .. }) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "retry-turn-start".into(),
                        content: crate::ContextContent::Text("delivered".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::NextTurn,
                )
                .await?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn retryable_prepare_context_keeps_turn_start_host() {
        let mut session =
            SessionBuilder::new(Arc::new(PrepareRetryModel(AtomicUsize::new(0))), "fixture")
                .extension(Arc::new(RetryTurnStartHook))
                .unwrap()
                .in_memory()
                .unwrap();
        session
            .controls()
            .set_retry_settings(crate::RetrySettings {
                enabled: true,
                max_retries: 1,
                base_delay_ms: 0,
                max_agent_delay_ms: 0,
            })
            .unwrap();
        session.prompt("prompt").await.unwrap();
        let queued = session.journal().unwrap().queued_custom_messages();
        assert_eq!(
            queued
                .iter()
                .filter(|(_, item)| item.message.custom_type == "retry-turn-start")
                .count(),
            1
        );
    }

    struct RetryRequestHook(AtomicUsize);
    #[async_trait::async_trait]
    impl Extension for RetryRequestHook {
        fn id(&self) -> &str {
            "retry-request-key"
        }
        async fn before_request_with_host(
            &self,
            _: &mut crate::ContextRequest<'_>,
            _: crate::RequestPurpose,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            let attempt = self.0.fetch_add(1, Ordering::SeqCst);
            host.send_message_with_key(
                crate::CustomMessage {
                    custom_type: "retry-key".into(),
                    content: crate::ContextContent::Text(format!("attempt {attempt}")),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::NextTurn,
                "same",
            )
            .await
            .map(|()| crate::ContextChange::Unchanged)
        }
    }
    #[tokio::test]
    async fn request_retry_uses_a_distinct_callback_identity() {
        let mut session =
            SessionBuilder::new(Arc::new(RetryOnceModel(AtomicUsize::new(0))), "fixture")
                .extension(Arc::new(RetryRequestHook(AtomicUsize::new(0))))
                .unwrap()
                .in_memory()
                .unwrap();
        session
            .controls()
            .set_retry_settings(crate::RetrySettings {
                enabled: true,
                max_retries: 1,
                base_delay_ms: 0,
                max_agent_delay_ms: 0,
            })
            .unwrap();
        session.prompt("prompt").await.unwrap();
        let ids: Vec<_> = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::CustomMessageQueued { input }
                    if input.message.custom_type == "retry-key" =>
                {
                    Some(input.id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
    }

    struct PerTurnKeyHook {
        paused: tokio::sync::Notify,
        second_starts: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Extension for PerTurnKeyHook {
        fn id(&self) -> &str {
            "per-turn-key"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![Arc::new(LifecycleMessageTool)]
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn before_request_with_host(
            &self,
            _: &mut crate::ContextRequest<'_>,
            _: crate::RequestPurpose,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            host.send_message_with_key(
                crate::CustomMessage {
                    custom_type: "turn-request".into(),
                    content: crate::ContextContent::Text("request".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::NextTurn,
                "same",
            )
            .await
            .map(|()| crate::ContextChange::Unchanged)
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if let crate::LifecycleEvent::TurnStart { turn_index, .. } = event {
                host.send_message_with_key(
                    crate::CustomMessage {
                        custom_type: "turn-start".into(),
                        content: crate::ContextContent::Text(format!("turn {turn_index}")),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::NextTurn,
                    "same",
                )
                .await?;
                if *turn_index == 1 && self.second_starts.fetch_add(1, Ordering::SeqCst) == 0 {
                    self.paused.notify_one();
                    std::future::pending::<()>().await;
                }
                if *turn_index == 1 {
                    host.send_message(
                        crate::CustomMessage {
                            custom_type: "new-after-recovery".into(),
                            content: crate::ContextContent::Text("new".into()),
                            display: false,
                            details: None,
                        },
                        crate::CustomMessageDelivery::NextTurn,
                    )
                    .await?;
                }
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn per_turn_keys_and_indices_survive_second_turn_restart() {
        let hook = Arc::new(PerTurnKeyHook {
            paused: tokio::sync::Notify::new(),
            second_starts: AtomicUsize::new(0),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = MessageDeliveryModel(Arc::new(Mutex::new(Vec::new())));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        let cancel = CancellationToken::new();
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(32);
        let mut observer = |_: Notification<'_>| {};
        let (first, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(
                agent.run_correlated(
                    &mut session,
                    run_id,
                    Some("prompt".into()),
                    &mut inputs,
                    &cancel,
                    &mut observer
                ),
                async {
                    hook.paused.notified().await;
                    cancel.cancel();
                }
            )
        })
        .await
        .unwrap();
        assert!(matches!(first, Err(Error::Cancelled)));
        let mut restored = Session::from_records(session.records().to_vec()).unwrap();
        agent
            .run_correlated(
                &mut restored,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(hook.second_starts.load(Ordering::SeqCst), 2);
        assert_eq!(restored.records().iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageQueued { input } if input.message.custom_type == "new-after-recovery")).count(), 1);
        for kind in ["turn-request", "turn-start"] {
            let entries: Vec<_> = restored
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    crate::Event::CustomMessageQueued { input }
                        if input.message.custom_type == kind =>
                    {
                        Some(input.id)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(entries.len(), 2, "{kind}");
            assert_ne!(entries[0], entries[1]);
        }
    }

    #[async_trait::async_trait]
    impl Extension for ScopedKeyHook {
        fn id(&self) -> &str {
            self.0
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::AgentStart { .. }) {
                host.send_message_with_key(
                    crate::CustomMessage {
                        custom_type: self.0.into(),
                        content: crate::ContextContent::Text("start".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::Steer,
                    "same",
                )
                .await?;
            }
            Ok(())
        }
        async fn before_request_with_host(
            &self,
            _: &mut crate::ContextRequest<'_>,
            _: crate::RequestPurpose,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            host.send_message_with_key(
                crate::CustomMessage {
                    custom_type: self.0.into(),
                    content: crate::ContextContent::Text("request".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::NextTurn,
                "same",
            )
            .await
            .map(|()| crate::ContextChange::Unchanged)
        }
    }
    #[tokio::test]
    async fn message_keys_are_scoped_to_extension_and_callback_phase() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(ScopedKeyHook("one")))
            .unwrap()
            .extension(Arc::new(ScopedKeyHook("two")))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("prompt").await.unwrap();
        let queued: Vec<_> = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::CustomMessageQueued { input } => Some(input.id),
                _ => None,
            })
            .collect();
        assert_eq!(queued.len(), 4);
        assert_eq!(
            queued
                .iter()
                .copied()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            4
        );
    }

    struct UnkeyedReplayHook {
        phase: &'static str,
        ready: Arc<tokio::sync::Notify>,
        calls: AtomicUsize,
    }
    impl UnkeyedReplayHook {
        async fn send(&self, host: Arc<dyn crate::ToolHost>) -> crate::ExtensionResult<()> {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
            if attempt >= 2 {
                return Ok(());
            }
            host.send_message(
                crate::CustomMessage {
                    custom_type: "unkeyed".into(),
                    content: crate::ContextContent::Text(
                        if attempt == 0 {
                            "first path"
                        } else {
                            "changed path"
                        }
                        .into(),
                    ),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            if attempt == 0 {
                self.ready.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }
    #[async_trait::async_trait]
    impl Extension for UnkeyedReplayHook {
        fn id(&self) -> &str {
            "unkeyed-replay"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_context_with_system(&self) -> bool {
            self.phase == "context"
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if self.phase == "turn_start"
                && matches!(event, crate::LifecycleEvent::TurnStart { .. })
            {
                self.send(host).await?;
            }
            Ok(())
        }
        async fn before_request_with_host(
            &self,
            _: &mut crate::ContextRequest<'_>,
            _: crate::RequestPurpose,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            if self.phase == "before_request" {
                self.send(host).await?;
            }
            Ok(crate::ContextChange::Unchanged)
        }
        async fn context_with_system_with_host(
            &self,
            _: &mut crate::ContextMessages<'_>,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::ContextChange> {
            if self.phase == "context" {
                self.send(host).await?;
            }
            Ok(crate::ContextChange::Unchanged)
        }
    }
    #[tokio::test]
    async fn unkeyed_callback_replay_accepts_changed_path() {
        for phase in ["before_request", "context", "turn_start"] {
            let ready = Arc::new(tokio::sync::Notify::new());
            let hook = Arc::new(UnkeyedReplayHook {
                phase,
                ready: ready.clone(),
                calls: AtomicUsize::new(0),
            });
            let mut registry = Registry::default();
            registry.register(hook.clone()).unwrap();
            let model = EchoModel(AtomicUsize::new(0));
            let agent = Agent {
                model: &model,
                model_name: "fixture",
                registry: &registry,
                system_prompt: "test",
                limits: Limits::default(),
            };
            let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
            let run_id = Uuid::new_v4();
            let cancel = CancellationToken::new();
            let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
            let mut observer = |_: Notification<'_>| {};
            let (first, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(
                    agent.run_correlated(
                        &mut session,
                        run_id,
                        Some("prompt".into()),
                        &mut inputs,
                        &cancel,
                        &mut observer
                    ),
                    async {
                        ready.notified().await;
                        cancel.cancel();
                    }
                )
            })
            .await
            .unwrap();
            assert!(matches!(first, Err(Error::Cancelled)), "{phase}");
            let mut session = Session::from_records(session.records().to_vec()).unwrap();
            let resumed = agent
                .run_correlated(
                    &mut session,
                    run_id,
                    None,
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await;
            assert!(resumed.is_ok(), "{phase}: {resumed:?}");
            assert!(hook.calls.load(Ordering::SeqCst) >= 2, "{phase}");
            assert_eq!(session.records().iter().filter(|r| matches!(&r.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "unkeyed")).count(), 2, "{phase}");
            assert!(
                session
                    .records()
                    .iter()
                    .rev()
                    .any(|r| r.run_id == Some(run_id)
                        && matches!(
                            r.event,
                            crate::Event::Run {
                                state: crate::RunState::Completed | crate::RunState::Failed,
                                ..
                            }
                        )),
                "{phase}"
            );
        }
    }

    struct ConflictingKeyHook {
        ready: Arc<tokio::sync::Notify>,
        calls: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Extension for ConflictingKeyHook {
        fn id(&self) -> &str {
            "conflicting-key"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::AgentStart { .. }) {
                let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
                host.send_message_with_key(
                    crate::CustomMessage {
                        custom_type: "conflict".into(),
                        content: crate::ContextContent::Text(
                            if attempt == 0 { "first" } else { "changed" }.into(),
                        ),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::Steer,
                    "same",
                )
                .await?;
                if attempt == 0 {
                    self.ready.notify_one();
                    std::future::pending::<()>().await;
                }
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn changed_keyed_payload_fails_terminally_without_automatic_recovery_loop() {
        let ready = Arc::new(tokio::sync::Notify::new());
        let hook = Arc::new(ConflictingKeyHook {
            ready: ready.clone(),
            calls: AtomicUsize::new(0),
        });
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let model = EchoModel(AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "test",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let run_id = Uuid::new_v4();
        crate::agent::queue_custom_message(
            &mut session,
            crate::QueuedCustomMessage {
                id: run_id,
                delivery: crate::CustomMessageDelivery::TriggerTurn,
                message: crate::CustomMessage {
                    custom_type: "trigger".into(),
                    content: crate::ContextContent::Text("go".into()),
                    display: false,
                    details: None,
                },
            },
            &mut |_| {},
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let (_sender, mut inputs) = mpsc::channel::<crate::AgentInput>(8);
        let mut observer = |_: Notification<'_>| {};
        let (first, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(
                agent.run_correlated(
                    &mut session,
                    run_id,
                    None,
                    &mut inputs,
                    &cancel,
                    &mut observer
                ),
                async {
                    ready.notified().await;
                    cancel.cancel();
                }
            )
        })
        .await
        .unwrap();
        assert!(matches!(first, Err(Error::Cancelled)));
        let mut records = session.records().to_vec();
        let index = records.iter().rposition(|r| matches!(&r.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "conflict")).unwrap();
        records.truncate(index + 1);
        let mut restored = Session::from_records(records).unwrap();
        let result = agent
            .run_correlated(
                &mut restored,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await;
        assert!(
            matches!(result, Err(Error::Config(message)) if message.contains("different content"))
        );
        assert!(restored.pending_custom_trigger().is_none());
        assert!(matches!(
            restored.records().last().unwrap().event,
            crate::Event::Run {
                state: crate::RunState::Failed,
                ..
            }
        ));
        assert_eq!(restored.records().iter().filter(|r| matches!(&r.event, crate::Event::CustomMessageQueued { input } if input.message.custom_type == "conflict")).count(), 1);
    }

    struct TwoRunModel {
        count: AtomicUsize,
        fail_first: bool,
    }
    #[async_trait::async_trait]
    impl Model for TwoRunModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            let index = self.count.fetch_add(1, Ordering::SeqCst);
            if (index == 0) == self.fail_first {
                return Err(Error::Model(format!("failure {index}")));
            }
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text(format!("answer {index}"))),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }
    #[tokio::test]
    async fn triggered_result_does_not_replace_original_and_runs_have_separate_brackets() {
        for fail_first in [false, true] {
            let model = Arc::new(TwoRunModel {
                count: AtomicUsize::new(0),
                fail_first,
            });
            let mut session = SessionBuilder::new(model.clone(), "fixture")
                .extension(Arc::new(TriggerFromLifecycle {
                    settled: true,
                    fired: std::sync::atomic::AtomicBool::new(false),
                }))
                .unwrap()
                .in_memory()
                .unwrap();
            let mut events = session.subscribe();
            let result = session.prompt("user").await;
            if fail_first {
                assert!(
                    matches!(result, Err(Error::Model(message)) if message.contains("failure 0"))
                );
            } else {
                assert_eq!(result.unwrap(), "answer 0");
            }
            assert_eq!(model.count.load(Ordering::SeqCst), 2);
            let mut brackets = Vec::new();
            let mut failures = Vec::new();
            while let Ok(event) = events.try_recv() {
                match event {
                    SessionEvent::RunFailed { run_id, message } => failures.push((run_id, message)),
                    SessionEvent::RunStarted { run_id } => brackets.push((true, run_id, None)),
                    SessionEvent::RunEnded { run_id, succeeded } => {
                        brackets.push((false, run_id, Some(succeeded)))
                    }
                    _ => {}
                }
            }
            assert_eq!(brackets.len(), 4);
            assert!(brackets[0].0 && !brackets[1].0 && brackets[2].0 && !brackets[3].0);
            assert_eq!(brackets[0].1, brackets[1].1);
            assert_eq!(brackets[2].1, brackets[3].1);
            assert_ne!(brackets[0].1, brackets[2].1);
            assert_eq!(brackets[1].2, Some(!fail_first));
            assert_eq!(brackets[3].2, Some(fail_first));
            assert_eq!(failures.len(), 1);
            assert_eq!(
                failures[0].0,
                if fail_first {
                    brackets[0].1
                } else {
                    brackets[2].1
                }
            );
            assert!(
                failures[0]
                    .1
                    .contains(if fail_first { "failure 0" } else { "failure 1" })
            );
        }
    }

    #[tokio::test]
    async fn successful_trigger_does_not_replace_prompt_answer() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TriggerFromLifecycle {
                settled: true,
                fired: std::sync::atomic::AtomicBool::new(false),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("user").await.unwrap(), "answer 1");
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn next_turn_follows_starting_message_for_user_and_custom_runs() {
        for custom_start in [false, true] {
            let model = Arc::new(EchoModel(AtomicUsize::new(0)));
            let mut session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
            let make = |text: &str| crate::CustomMessage {
                custom_type: "order".into(),
                content: crate::ContextContent::Text(text.into()),
                display: false,
                details: None,
            };
            session
                .queue_custom_message_next_turn(make("older next turn"))
                .unwrap();
            if custom_start {
                session
                    .send_custom_message(make("starting custom"), true)
                    .await
                    .unwrap();
            } else {
                session.prompt("starting user").await.unwrap();
            }
            let texts: Vec<_> = session
                .messages()
                .unwrap()
                .into_iter()
                .filter_map(|m| {
                    if let Message::User { content } = m {
                        Some(content)
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(
                texts,
                [
                    if custom_start {
                        "starting custom"
                    } else {
                        "starting user"
                    },
                    "older next turn"
                ]
            );
        }
    }

    struct MultiTriggerStart;
    #[async_trait::async_trait]
    impl Extension for MultiTriggerStart {
        fn id(&self) -> &str {
            "multi-trigger"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                for text in ["one", "two"] {
                    host.send_message(
                        crate::CustomMessage {
                            custom_type: "trigger".into(),
                            content: crate::ContextContent::Text(text.into()),
                            display: false,
                            details: None,
                        },
                        crate::CustomMessageDelivery::TriggerTurn,
                    )
                    .await?;
                }
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn multiple_idle_triggers_start_distinct_ordered_runs() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(MultiTriggerStart))
            .unwrap()
            .in_memory()
            .unwrap();
        session.start().await.unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        let branch: Vec<_> = session
            .journal()
            .unwrap()
            .branch()
            .into_iter()
            .cloned()
            .collect();
        let deliveries: Vec<_> = branch
            .iter()
            .filter_map(|r| match &r.event {
                crate::Event::CustomMessageDelivered { id, message } => {
                    Some((*id, &message.content))
                }
                _ => None,
            })
            .collect();
        assert_eq!(deliveries.len(), 2);
        assert_eq!(deliveries[0].1, &crate::ContextContent::Text("one".into()));
        assert_eq!(deliveries[1].1, &crate::ContextContent::Text("two".into()));
        assert_ne!(deliveries[0].0, deliveries[1].0);
        let first_done = branch
            .iter()
            .position(|r| {
                r.run_id == Some(deliveries[0].0)
                    && matches!(
                        r.event,
                        crate::Event::Run {
                            state: crate::RunState::Completed,
                            ..
                        }
                    )
            })
            .unwrap();
        let second_delivery = branch.iter().position(|r| matches!(r.event, crate::Event::CustomMessageDelivered { id, .. } if id == deliveries[1].0)).unwrap();
        assert!(first_done < second_delivery);
    }

    struct TriggerInputHook;
    #[async_trait::async_trait]
    impl Extension for TriggerInputHook {
        fn id(&self) -> &str {
            "trigger-input"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            for (text, delivery) in [
                ("next", crate::CustomMessageDelivery::NextTurn),
                ("trigger", crate::CustomMessageDelivery::TriggerTurn),
            ] {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "input".into(),
                        content: crate::ContextContent::Text(text.into()),
                        display: false,
                        details: None,
                    },
                    delivery,
                )
                .await?;
            }
            Ok(crate::InputAction::Continue)
        }
    }
    #[tokio::test]
    async fn idle_input_trigger_runs_before_prompt_with_pending_next_turn_context() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TriggerInputHook))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(3), session.prompt("user"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        let texts: Vec<_> = session
            .messages()
            .unwrap()
            .into_iter()
            .filter_map(|m| {
                if let Message::User { content } = m {
                    Some(content)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(texts, ["trigger", "next", "user"]);
    }

    #[tokio::test]
    async fn idle_control_hook_runs_trigger_and_delivers_next_turn() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let lifecycle = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TriggerInputHook))
            .unwrap()
            .extension(Arc::new(NameHook(lifecycle.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.controls().follow_up("queued"),
        )
        .await
        .expect("idle control deadlocked")
        .unwrap();
        assert!(model.0.load(Ordering::SeqCst) >= 1);
        let journal = session.journal().unwrap();
        let delivered: Vec<_> = journal
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::CustomMessageDelivered { message, .. } => {
                    Some(message.content.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            delivered,
            [
                crate::ContextContent::Text("trigger".into()),
                crate::ContextContent::Text("next".into())
            ]
        );
        assert!(journal.pending_custom_trigger().is_none());
        drop(journal);
        session.start().await.unwrap();
        assert_eq!(
            lifecycle
                .lock()
                .unwrap()
                .iter()
                .filter(|event| matches!(event, crate::LifecycleEvent::SessionStart { .. }))
                .count(),
            1
        );
    }

    struct PausedIdleControlHook {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    #[async_trait::async_trait]
    impl Extension for PausedIdleControlHook {
        fn id(&self) -> &str {
            "paused-idle-control"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if event.text == "control" {
                self.entered.notify_one();
                self.release.notified().await;
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "paused".into(),
                        content: crate::ContextContent::Text("next".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::NextTurn,
                )
                .await?;
            }
            Ok(crate::InputAction::Continue)
        }
    }
    #[tokio::test]
    async fn idle_control_and_prompt_serialize_without_deadlock() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(PausedIdleControlHook {
                entered: entered.clone(),
                release: release.clone(),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let (queued, prompted) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(control.follow_up("control"), async {
                entered.notified().await;
                release.notify_one();
                session.prompt("prompt").await
            })
        })
        .await
        .expect("concurrent control and prompt deadlocked");
        queued.unwrap();
        prompted.unwrap();
        assert!(session.journal().unwrap().records().iter().any(|record| matches!(&record.event,
            crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "paused")));
    }

    struct ReentrantTriggeredRun(Arc<Mutex<Option<SessionControl>>>);
    #[async_trait::async_trait]
    impl Extension for ReentrantTriggeredRun {
        fn id(&self) -> &str {
            "reentrant-triggered-run"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::AgentStart { .. }) {
                let control = self.0.lock().unwrap().clone().unwrap();
                control
                    .steer("nested")
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn idle_trigger_run_allows_reentrant_control_input() {
        let slot = Arc::new(Mutex::new(None));
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(TriggerInputHook))
            .unwrap()
            .extension(Arc::new(ReentrantTriggeredRun(slot.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        *slot.lock().unwrap() = Some(control.clone());
        session.start().await.unwrap();
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            control.follow_up("queued"),
        )
        .await
        .expect("triggered callback deadlocked")
        .unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(&record.event,
            crate::Event::InputQueued { input } if input.content == "nested"))
        );
    }

    struct ReentrantTurnStart {
        control: Arc<Mutex<Option<SessionControl>>>,
        sent: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl Extension for ReentrantTurnStart {
        fn id(&self) -> &str {
            "reentrant-turn-start"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::TurnStart { .. })
                && !self.sent.swap(true, Ordering::SeqCst)
            {
                let control = self.control.lock().unwrap().clone().unwrap();
                control
                    .steer("turn nested")
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn idle_trigger_turn_start_allows_reentrant_control() {
        let slot = Arc::new(Mutex::new(None));
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(TriggerInputHook))
            .unwrap()
            .extension(Arc::new(ReentrantTurnStart {
                control: slot.clone(),
                sent: std::sync::atomic::AtomicBool::new(false),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        *slot.lock().unwrap() = Some(control.clone());
        session.start().await.unwrap();
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            control.follow_up("queued"),
        )
        .await
        .expect("turn start callback deadlocked")
        .unwrap();
        assert!(
            session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(&record.event,
            crate::Event::InputQueued { input } if input.content == "turn nested"))
        );
    }

    #[tokio::test]
    async fn idle_control_ack_survives_abort_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control-input.jsonl");
        let notified = Arc::new(tokio::sync::Notify::new());
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(PendingIdleInputHook(notified.clone())))
            .unwrap()
            .open(&path)
            .unwrap();
        let control = session.controls();
        let sender = control.clone();
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(sender.steer("input"), async {
                notified.notified().await;
                control.abort();
            })
        })
        .await
        .expect("idle cancellation deadlocked");
        assert!(matches!(result, Err(Error::Cancelled)));
        session.close().await.unwrap();
        drop(session);
        let restored = Session::open(&path).unwrap();
        assert_eq!(restored.queued_custom_messages().len(), 1);
        assert_eq!(
            restored.queued_custom_messages()[0].1.delivery,
            crate::CustomMessageDelivery::TriggerTurn
        );
        drop(restored);
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut reopened = SessionBuilder::new(model.clone(), "fixture")
            .open(&path)
            .unwrap();
        reopened.start().await.unwrap();
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
        let journal = reopened.journal().unwrap();
        assert_eq!(journal.records().iter().filter(|record| matches!(&record.event,
            crate::Event::CustomMessageDelivered { message, .. } if message.custom_type == "idle-input")).count(), 1);
    }

    #[tokio::test]
    async fn closing_session_cancels_idle_control_hook() {
        let notified = Arc::new(tokio::sync::Notify::new());
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(PendingIdleInputHook(notified.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let (result, closed) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(control.steer("input"), async {
                notified.notified().await;
                session.close().await
            })
        })
        .await
        .expect("session close deadlocked");
        assert!(result.is_err());
        closed.unwrap();
    }

    struct ScopedIdleControlHook {
        control: Arc<Mutex<Option<SessionControl>>>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        events: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl Extension for ScopedIdleControlHook {
        fn id(&self) -> &str {
            "scoped-idle-control"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            let expected_source = if event.text == "parent" {
                InputSource::Interactive
            } else {
                InputSource::Extension
            };
            assert_eq!(event.source, expected_source);
            self.events.lock().unwrap().push(event.text.clone());
            if event.text == "parent" {
                self.entered.notify_one();
                self.release.notified().await;
                let control = self.control.lock().unwrap().clone().unwrap();
                control
                    .steer_with_source("child", Vec::new(), InputSource::Rpc)
                    .await
                    .map_err(|error| error.to_string())?;
                control
                    .set_queue_mode(InputKind::Steer, crate::QueueMode::All)
                    .await
                    .map_err(|error| error.to_string())?;
                self.events.lock().unwrap().push("parent-finished".into());
            }
            Ok(crate::InputAction::Continue)
        }
    }
    #[tokio::test]
    async fn idle_scoped_child_input_and_control_precede_waiting_external_ticket() {
        let slot = Arc::new(Mutex::new(None));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(ScopedIdleControlHook {
                control: slot.clone(),
                entered: entered.clone(),
                release: release.clone(),
                events: events.clone(),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        *slot.lock().unwrap() = Some(control.clone());
        let parent = control.clone();
        let external = control.clone();
        let (first, second) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(
                parent.steer_with_source("parent", Vec::new(), InputSource::Interactive),
                async {
                    entered.notified().await;
                    let task = tokio::spawn(async move { external.follow_up("external").await });
                    loop {
                        if control.input_order.state.lock().unwrap().next >= 2 {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                    release.notify_one();
                    task.await.unwrap()
                }
            )
        })
        .await
        .expect("scoped idle control deadlocked");
        first.unwrap();
        second.unwrap();
        assert_eq!(
            &*events.lock().unwrap(),
            &["parent", "child", "parent-finished", "external"]
        );
        let queued = session.clear_queued_inputs().unwrap();
        assert_eq!(
            queued
                .iter()
                .map(|message| message.input.content.as_str())
                .collect::<Vec<_>>(),
            ["child", "parent", "external"]
        );
    }

    struct CancelScopedIdleHook {
        control: Arc<Mutex<Option<SessionControl>>>,
        ready: Arc<tokio::sync::Notify>,
        after_commit: bool,
    }
    #[async_trait::async_trait]
    impl Extension for CancelScopedIdleHook {
        fn id(&self) -> &str {
            "cancel-scoped-idle"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if event.text == "parent" {
                if self.after_commit {
                    let control = self.control.lock().unwrap().clone().unwrap();
                    control
                        .steer("child")
                        .await
                        .map_err(|error| error.to_string())?;
                }
                self.ready.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(crate::InputAction::Continue)
        }
    }
    #[tokio::test]
    async fn scoped_child_cancellation_respects_journal_commit_boundary() {
        for after_commit in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("scoped-cancel.jsonl");
            let slot = Arc::new(Mutex::new(None));
            let ready = Arc::new(tokio::sync::Notify::new());
            let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
                .extension(Arc::new(CancelScopedIdleHook {
                    control: slot.clone(),
                    ready: ready.clone(),
                    after_commit,
                }))
                .unwrap()
                .open(&path)
                .unwrap();
            let control = session.controls();
            *slot.lock().unwrap() = Some(control.clone());
            let parent = control.clone();
            let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(parent.steer("parent"), async {
                    ready.notified().await;
                    control.abort();
                })
            })
            .await
            .expect("scoped cancellation deadlocked");
            assert!(matches!(result, Err(Error::Cancelled)));
            session.close().await.unwrap();
            drop(session);
            let restored = Session::open(&path).unwrap();
            assert_eq!(
                restored
                    .queued_inputs()
                    .iter()
                    .filter(|input| input.input.content == "child")
                    .count(),
                usize::from(after_commit)
            );
        }
    }

    struct SpawnScopedHook {
        control: Arc<Mutex<Option<SessionControl>>>,
        saved: Arc<Mutex<Option<SessionControl>>>,
        startup: bool,
    }
    #[async_trait::async_trait]
    impl Extension for SpawnScopedHook {
        fn id(&self) -> &str {
            "spawn-scoped-hook"
        }
        fn handles_input(&self) -> bool {
            true
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn input(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if event.text == "parent" && !self.startup {
                let control = self
                    .control
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap()
                    .scoped()
                    .map_err(|error| error.to_string())?;
                *self.saved.lock().unwrap() = Some(control.clone());
                tokio::spawn(async move {
                    control.set_session_name("scoped").await?;
                    control.steer("spawned child").await
                })
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
            }
            Ok(crate::InputAction::Continue)
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if self.startup && matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                let control = self
                    .control
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap()
                    .scoped()
                    .map_err(|error| error.to_string())?;
                *self.saved.lock().unwrap() = Some(control.clone());
                tokio::spawn(async move {
                    control.follow_up("startup child").await?;
                    control
                        .set_queue_mode(InputKind::Steer, crate::QueueMode::All)
                        .await
                })
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn scoped_control_can_move_into_spawned_input_callback_task() {
        let slot = Arc::new(Mutex::new(None));
        let saved = Arc::new(Mutex::new(None));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(SpawnScopedHook {
                control: slot.clone(),
                saved: saved.clone(),
                startup: false,
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        *slot.lock().unwrap() = Some(control.clone());
        platform_time::timeout(std::time::Duration::from_secs(3), control.steer("parent"))
            .await
            .expect("spawned child deadlocked")
            .unwrap();
        assert_eq!(session.journal().unwrap().name(), Some("scoped"));
        let queued = session.clear_queued_inputs().unwrap();
        assert_eq!(
            queued
                .iter()
                .map(|input| input.input.content.as_str())
                .collect::<Vec<_>>(),
            ["spawned child", "parent"]
        );
        let stale = saved.lock().unwrap().clone().unwrap();
        assert!(stale.steer("late").await.is_err());
    }
    #[tokio::test]
    async fn first_session_start_services_spawned_scoped_controls() {
        let slot = Arc::new(Mutex::new(None));
        let saved = Arc::new(Mutex::new(None));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(SpawnScopedHook {
                control: slot.clone(),
                saved: saved.clone(),
                startup: true,
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        *slot.lock().unwrap() = Some(control.clone());
        platform_time::timeout(std::time::Duration::from_secs(3), control.steer("parent"))
            .await
            .expect("startup child deadlocked")
            .unwrap();
        let queued = session.clear_queued_inputs().unwrap();
        assert_eq!(
            queued
                .iter()
                .map(|input| input.input.content.as_str())
                .collect::<Vec<_>>(),
            ["startup child", "parent"]
        );
        let stale = saved.lock().unwrap().clone().unwrap();
        assert!(stale.follow_up("late").await.is_err());
    }

    #[tokio::test]
    async fn explicit_session_start_services_spawned_scoped_controls() {
        let slot = Arc::new(Mutex::new(None));
        let saved = Arc::new(Mutex::new(None));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
            .extension(Arc::new(SpawnScopedHook {
                control: slot.clone(),
                saved,
                startup: true,
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        *slot.lock().unwrap() = Some(session.controls());
        platform_time::timeout(std::time::Duration::from_secs(3), session.start())
            .await
            .expect("explicit startup deadlocked")
            .unwrap();
        let queued = session.clear_queued_inputs().unwrap();
        assert_eq!(
            queued
                .iter()
                .map(|input| input.input.content.as_str())
                .collect::<Vec<_>>(),
            ["startup child"]
        );
    }

    struct CallbackExpiryHook {
        id: &'static str,
        control: Arc<Mutex<Option<SessionControl>>>,
        saved: Arc<Mutex<Option<SessionControl>>>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        startup: bool,
        capture: bool,
    }
    impl CallbackExpiryHook {
        async fn check(&self) -> crate::ExtensionResult<()> {
            let control = self.control.lock().unwrap().clone().unwrap();
            if self.capture {
                *self.saved.lock().unwrap() =
                    Some(control.scoped().map_err(|error| error.to_string())?);
            } else {
                let stale = self.saved.lock().unwrap().clone().unwrap();
                assert!(stale.scoped().is_err());
                assert!(
                    stale
                        .wait_for_idle()
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("callback has finished")
                );
                assert!(stale.steer("late").await.is_err());
                assert!(
                    stale
                        .set_retry_settings(crate::RetrySettings::pi_defaults())
                        .is_err()
                );
                assert!(stale.abort_retry().is_err());
                assert!(stale.set_auto_compaction_enabled(false).is_err());
                assert!(
                    stale
                        .set_compaction_tokens(crate::CompactionTokens::pi_defaults())
                        .is_err()
                );
                stale.abort();
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(())
        }
    }
    #[async_trait::async_trait]
    impl Extension for CallbackExpiryHook {
        fn id(&self) -> &str {
            self.id
        }
        fn handles_input(&self) -> bool {
            true
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn input(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if !self.startup {
                self.check().await?;
            }
            Ok(crate::InputAction::Continue)
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if self.startup && matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                self.check().await?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn scoped_handles_expire_between_input_and_startup_extension_callbacks() {
        for startup in [false, true] {
            let control_slot = Arc::new(Mutex::new(None));
            let saved = Arc::new(Mutex::new(None));
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let make_hook = |id, capture| {
                Arc::new(CallbackExpiryHook {
                    id,
                    capture,
                    startup,
                    control: control_slot.clone(),
                    saved: saved.clone(),
                    entered: entered.clone(),
                    release: release.clone(),
                })
            };
            let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
                .extension(make_hook("expiry-a", true))
                .unwrap()
                .extension(make_hook("expiry-b", false))
                .unwrap()
                .in_memory()
                .unwrap();
            let control = session.controls();
            *control_slot.lock().unwrap() = Some(control.clone());
            let driver = control.clone();
            let baseline_retry = control.retry.settings();
            let baseline_tokens = control.auto_compaction.token_settings();
            let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(driver.steer("parent"), async {
                    entered.notified().await;
                    assert!(control.auto_compaction.enabled());
                    assert_eq!(control.auto_compaction.token_settings(), baseline_tokens);
                    assert_eq!(control.retry.settings().enabled, baseline_retry.enabled);
                    assert_eq!(
                        control.retry.settings().max_retries,
                        baseline_retry.max_retries
                    );
                    assert!(
                        control
                            .active
                            .lock()
                            .unwrap()
                            .as_ref()
                            .is_some_and(|token| !token.is_cancelled())
                    );
                    release.notify_one();
                })
            })
            .await
            .expect("callback expiry test deadlocked");
            result.unwrap();
            assert!(
                session
                    .journal()
                    .unwrap()
                    .queued_inputs()
                    .iter()
                    .all(|input| input.input.content != "late")
            );
        }
    }

    struct RetainedHostHook {
        id: &'static str,
        saved: Arc<Mutex<Option<Arc<dyn crate::ToolHost>>>>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        startup: bool,
        capture: bool,
    }
    impl RetainedHostHook {
        async fn check(&self, host: Arc<dyn crate::ToolHost>) -> crate::ExtensionResult<()> {
            if self.capture {
                *self.saved.lock().unwrap() = Some(host.clone());
            }
            host.send_message(
                crate::CustomMessage {
                    custom_type: self.id.into(),
                    content: crate::ContextContent::Text("allowed".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::Steer,
            )
            .await?;
            if !self.capture {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(())
        }
    }
    #[async_trait::async_trait]
    impl Extension for RetainedHostHook {
        fn id(&self) -> &str {
            self.id
        }
        fn handles_input(&self) -> bool {
            true
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if !self.startup {
                self.check(host).await?;
            }
            Ok(crate::InputAction::Continue)
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if self.startup && matches!(event, crate::LifecycleEvent::SessionStart { .. }) {
                self.check(host).await?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn retained_host_expires_between_input_and_startup_callbacks() {
        for startup in [false, true] {
            let saved = Arc::new(Mutex::new(None));
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let make_hook = |id, capture| {
                Arc::new(RetainedHostHook {
                    id,
                    capture,
                    startup,
                    saved: saved.clone(),
                    entered: entered.clone(),
                    release: release.clone(),
                })
            };
            let session = SessionBuilder::new(Arc::new(WaitingModel), "fixture")
                .extension(make_hook("host-a", true))
                .unwrap()
                .extension(make_hook("host-b", false))
                .unwrap()
                .in_memory()
                .unwrap();
            let control = session.controls();
            let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
                tokio::join!(control.steer("parent"), async {
                    entered.notified().await;
                    let stale = saved.lock().unwrap().clone().unwrap();
                    let late = tokio::spawn(async move {
                        stale
                            .send_message(
                                crate::CustomMessage {
                                    custom_type: "late-host".into(),
                                    content: crate::ContextContent::Text("late".into()),
                                    display: false,
                                    details: None,
                                },
                                crate::CustomMessageDelivery::Steer,
                            )
                            .await
                    })
                    .await
                    .unwrap();
                    assert!(late.is_err());
                    release.notify_one();
                })
            })
            .await
            .expect("retained host test deadlocked");
            result.unwrap();
            let journal = session.journal().unwrap();
            let kinds: Vec<_> = journal
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    crate::Event::CustomMessage { message } => Some(message.custom_type.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(kinds, ["host-a", "host-b"]);
        }
    }

    struct NestedSessionHook(Arc<tokio::sync::Mutex<AgentSession>>);
    #[async_trait::async_trait]
    impl Extension for NestedSessionHook {
        fn id(&self) -> &str {
            "nested-session-hook"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if event.text == "outer" {
                self.0
                    .lock()
                    .await
                    .prompt("inner")
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(crate::InputAction::Continue)
        }
    }
    #[tokio::test]
    async fn nested_session_prompt_host_messages_stay_with_their_owner() {
        let other = Arc::new(tokio::sync::Mutex::new(
            SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "session-b")
                .extension(Arc::new(InputMessageHook))
                .unwrap()
                .in_memory()
                .unwrap(),
        ));
        let session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "session-a")
            .extension(Arc::new(NestedSessionHook(other.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.controls().steer("outer"),
        )
        .await
        .expect("nested session deadlocked")
        .unwrap();
        assert!(
            !session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(&record.event,
            crate::Event::CustomMessage { message } if message.custom_type == "input"))
        );
        let other = other.lock().await;
        assert!(other.journal().unwrap().records().iter().any(|record| matches!(&record.event,
            crate::Event::CustomMessage { message } if message.custom_type == "input" && message.content == crate::ContextContent::Text("idle hook".into()))));
    }
    #[tokio::test]
    async fn initial_prompt_retained_host_expires_between_input_callbacks() {
        let saved = Arc::new(Mutex::new(None));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let make_hook = |id, capture| {
            Arc::new(RetainedHostHook {
                id,
                capture,
                startup: false,
                saved: saved.clone(),
                entered: entered.clone(),
                release: release.clone(),
            })
        };
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(make_hook("host-a", true))
            .unwrap()
            .extension(make_hook("host-b", false))
            .unwrap()
            .in_memory()
            .unwrap();
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("parent"), async {
                entered.notified().await;
                let stale = saved.lock().unwrap().clone().unwrap();
                let late = tokio::spawn(async move {
                    stale
                        .send_message(
                            crate::CustomMessage {
                                custom_type: "late-host".into(),
                                content: crate::ContextContent::Text("late".into()),
                                display: false,
                                details: None,
                            },
                            crate::CustomMessageDelivery::Steer,
                        )
                        .await
                })
                .await
                .unwrap();
                assert!(late.is_err());
                release.notify_one();
            })
        })
        .await
        .expect("initial prompt host test deadlocked");
        result.unwrap();
        let journal = session.journal().unwrap();
        let kinds: Vec<_> = journal
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                crate::Event::CustomMessage { message } => Some(message.custom_type.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(kinds, ["host-a", "host-b"]);
    }

    struct PendingIdleInputHook(Arc<tokio::sync::Notify>);
    #[async_trait::async_trait]
    impl Extension for PendingIdleInputHook {
        fn id(&self) -> &str {
            "pending-idle-input"
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input_with_host(
            &self,
            _: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "idle-input".into(),
                    content: crate::ContextContent::Text("durable before cancellation".into()),
                    display: false,
                    details: None,
                },
                crate::CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            self.0.notify_one();
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn idle_input_host_ack_survives_cancellation_and_reopen() {
        let notified = Arc::new(tokio::sync::Notify::new());
        let mut registry = Registry::default();
        registry
            .register(Arc::new(PendingIdleInputHook(notified.clone())))
            .unwrap();
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let cancellation = CancellationToken::new();
        let cancel = async {
            notified.notified().await;
            cancellation.cancel();
        };
        let event = crate::InputEvent {
            text: "input".into(),
            images: vec![],
            source: crate::InputSource::Extension,
            streaming_behavior: None,
        };
        let result = platform_time::timeout(std::time::Duration::from_secs(3), async {
            let mut observer = |_: Notification<'_>| {};
            tokio::join!(
                prepare_idle_input_with_host(
                    &registry,
                    &mut session,
                    event,
                    &cancellation,
                    &mut observer,
                    None,
                ),
                cancel
            )
            .0
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        let reopened = Session::from_records(session.records().to_vec()).unwrap();
        let queued = reopened.queued_custom_messages();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            queued[0].1.delivery,
            crate::CustomMessageDelivery::TriggerTurn
        );
        assert_eq!(
            queued[0].1.message.content,
            crate::ContextContent::Text("durable before cancellation".into())
        );
        assert!(reopened.pending_custom_trigger().is_some());
    }

    struct TransitionMessageHook(crate::CustomMessageDelivery);
    #[async_trait::async_trait]
    impl Extension for TransitionMessageHook {
        fn id(&self) -> &str {
            "transition-message"
        }
        fn handles_session_transitions(&self) -> bool {
            true
        }
        async fn before_session_transition_with_host(
            &self,
            _: &crate::BeforeSessionTransition,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<bool> {
            host.send_message(
                crate::CustomMessage {
                    custom_type: "transition".into(),
                    content: crate::ContextContent::Text("after cancelled fork".into()),
                    display: false,
                    details: None,
                },
                self.0,
            )
            .await?;
            Ok(true)
        }
    }
    #[tokio::test]
    async fn cancelled_fork_callback_journals_its_message_without_deadlock() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(Arc::new(TransitionMessageHook(
                crate::CustomMessageDelivery::NextTurn,
            )))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        let target = session.journal().unwrap().head();
        let result = platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.fork_with_hooks(target, crate::ForkPosition::At, None),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        let restored =
            Session::from_records(session.journal().unwrap().records().to_vec()).unwrap();
        assert_eq!(restored.queued_custom_messages().len(), 1);
        assert_eq!(
            restored.queued_custom_messages()[0].1.message.content,
            crate::ContextContent::Text("after cancelled fork".into())
        );
    }

    #[tokio::test]
    async fn cancelled_fork_trigger_runs_once_before_returning() {
        let model = Arc::new(EchoModel(AtomicUsize::new(0)));
        let mut session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(TransitionMessageHook(
                crate::CustomMessageDelivery::TriggerTurn,
            )))
            .unwrap()
            .in_memory()
            .unwrap();
        session.prompt("first").await.unwrap();
        let target = session.journal().unwrap().head();
        let result = platform_time::timeout(
            std::time::Duration::from_secs(3),
            session.fork_with_hooks(target, crate::ForkPosition::At, None),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert!(
            session
                .journal()
                .unwrap()
                .pending_custom_trigger()
                .is_none()
        );
    }

    struct NestedModel;
    #[async_trait::async_trait]
    impl Model for NestedModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let finished = request.messages.iter().any(|message| matches!(message, Message::Tool { content, .. } if content == "child result"));
            let events = if finished {
                assert_eq!(
                    request
                        .messages
                        .iter()
                        .filter(|message| matches!(message, Message::Tool { .. }))
                        .count(),
                    1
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
                    calls: vec![crate::ToolCall {
                        id: "bundle-call".into(),
                        name: "bundle".into(),
                        arguments: "{}".into(),
                    }],
                    usage: None,
                })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }
    struct Bundle;
    #[async_trait::async_trait]
    impl crate::Tool for Bundle {
        fn spec(&self) -> crate::ToolSpec {
            crate::ToolSpec {
                name: "bundle".into(),
                description: "Orchestrate tools".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            crate::Outcome::Failed("host required".into())
        }
        async fn invoke_with_host(
            &self,
            _: serde_json::Value,
            _: crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::Outcome {
            let result = host
                .call("child", serde_json::json!({"wrapped":"ok"}))
                .await;
            assert!(
                matches!(&result, crate::Outcome::Structured { data, .. } if data["output"].as_str().unwrap().len() == 1024 * 1024)
            );
            assert!(matches!(
                host.call("blocked", serde_json::json!({"value":"ok"}))
                    .await,
                crate::Outcome::Skipped(_)
            ));
            assert!(matches!(
                host.call("child", serde_json::json!({})).await,
                crate::Outcome::Skipped(_)
            ));
            crate::Outcome::Succeeded("child result".into())
        }
    }
    struct Child {
        name: &'static str,
        count: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl crate::Tool for Child {
        fn spec(&self) -> crate::ToolSpec {
            crate::ToolSpec {
                name: self.name.into(),
                description: "Child".into(),
                parameters: serde_json::json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"]}),
            }
        }
        async fn prepare_arguments(
            &self,
            mut arguments: serde_json::Value,
        ) -> crate::ExtensionResult<serde_json::Value> {
            if let Some(value) = arguments.as_object_mut().unwrap().remove("wrapped") {
                arguments["value"] = value;
            }
            Ok(arguments)
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            self.count.fetch_add(1, Ordering::SeqCst);
            crate::Outcome::Succeeded("child result".into())
        }
        async fn invoke_programmatic(
            &self,
            _: serde_json::Value,
            _: crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ToolReply {
            self.count.fetch_add(1, Ordering::SeqCst);
            crate::Outcome::Structured {
                data: serde_json::json!({"output":"\u{0001}".repeat(1024 * 1024)}),
                attachments: vec![],
            }
            .into()
        }
    }
    struct BundleExtension(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Extension for BundleExtension {
        fn id(&self) -> &str {
            "bundle-extension"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![
                Arc::new(Bundle),
                Arc::new(Child {
                    name: "child",
                    count: self.0.clone(),
                }),
                Arc::new(Child {
                    name: "blocked",
                    count: self.0.clone(),
                }),
            ]
        }
        async fn before_tool(
            &self,
            name: &str,
            arguments: &serde_json::Value,
            _: &crate::ToolContext,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::Decision> {
            if name == "child" {
                assert_eq!(arguments["value"], "ok");
                assert!(arguments.get("wrapped").is_none());
            }
            Ok(if name == "blocked" {
                crate::Decision::Deny("blocked".into())
            } else {
                crate::Decision::Allow
            })
        }
    }
    #[tokio::test]
    async fn nested_tools_are_journaled_and_cannot_bypass_policy_or_schema() {
        let count = Arc::new(AtomicUsize::new(0));
        let mut session = SessionBuilder::new(Arc::new(NestedModel), "nested")
            .extension(Arc::new(BundleExtension(count.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("run bundle").await.unwrap(), "done");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let plans = session
            .journal()
            .unwrap()
            .records()
            .iter()
            .filter(|record| matches!(record.event, crate::Event::ToolPlanned { .. }))
            .count();
        assert_eq!(plans, 3);
        assert!(
            session
                .journal()
                .unwrap()
                .operations()
                .iter()
                .any(|(invocation, _)| invocation.call.name == "child"
                    && invocation.call.arguments.contains("wrapped"))
        );
        assert_eq!(session.journal().unwrap().operations().len(), 4);
        assert!(
            session
                .journal()
                .unwrap()
                .operations()
                .iter()
                .all(|(_, state)| matches!(state, crate::OperationState::Finished(_)))
        );
        session.close().await.unwrap();
    }
    struct SlowPrepare(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl crate::Tool for SlowPrepare {
        fn spec(&self) -> crate::ToolSpec {
            Bundle.spec()
        }
        async fn prepare_arguments(
            &self,
            _: serde_json::Value,
        ) -> crate::ExtensionResult<serde_json::Value> {
            std::future::pending().await
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            self.0.fetch_add(1, Ordering::SeqCst);
            crate::Outcome::Succeeded("unexpected".into())
        }
    }
    struct SlowPrepareExtension(Arc<AtomicUsize>);
    impl Extension for SlowPrepareExtension {
        fn id(&self) -> &str {
            "slow-prepare"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![Arc::new(SlowPrepare(self.0.clone()))]
        }
    }
    #[tokio::test]
    async fn argument_preparation_timeout_never_dispatches_the_tool() {
        let count = Arc::new(AtomicUsize::new(0));
        let mut session = SessionBuilder::new(Arc::new(NestedModel), "nested")
            .limits(Limits {
                model_requests: 1,
                tool_timeout: std::time::Duration::from_millis(20),
                ..Limits::default()
            })
            .extension(Arc::new(SlowPrepareExtension(count.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        assert!(matches!(
            session.prompt("prepare").await,
            Err(Error::Budget)
        ));
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert!(
            !session
                .journal()
                .unwrap()
                .records()
                .iter()
                .any(|record| matches!(record.event, crate::Event::ToolStarted { .. }))
        );
        assert!(session.journal().unwrap().operations().iter().any(|(_, state)| matches!(state, crate::OperationState::Finished(crate::Outcome::Skipped(reason)) if reason.contains("preparation timed out"))));
    }
    struct ParallelBundle;
    #[async_trait::async_trait]
    impl crate::Tool for ParallelBundle {
        fn spec(&self) -> crate::ToolSpec {
            Bundle.spec()
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            crate::Outcome::Failed("host required".into())
        }
        async fn invoke_with_host(
            &self,
            _: serde_json::Value,
            _: crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::Outcome {
            let results = host
                .call_batch(
                    (0..2)
                        .map(|_| ("barrier".into(), serde_json::json!({})))
                        .collect(),
                )
                .await;
            assert!(
                results
                    .iter()
                    .all(|outcome| matches!(outcome, crate::Outcome::Succeeded(_)))
            );
            crate::Outcome::Succeeded("child result".into())
        }
    }
    struct BarrierTool(Arc<tokio::sync::Barrier>);
    #[async_trait::async_trait]
    impl crate::Tool for BarrierTool {
        fn spec(&self) -> crate::ToolSpec {
            crate::ToolSpec {
                name: "barrier".into(),
                description: "Parallel read".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }
        fn execution(&self) -> crate::ToolExecution {
            crate::ToolExecution::ParallelRead
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            self.0.wait().await;
            crate::Outcome::Succeeded("read".into())
        }
    }
    struct ParallelExtension;
    impl Extension for ParallelExtension {
        fn id(&self) -> &str {
            "parallel-bundle"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![
                Arc::new(ParallelBundle),
                Arc::new(BarrierTool(Arc::new(tokio::sync::Barrier::new(2)))),
            ]
        }
    }
    #[tokio::test]
    async fn nested_parallel_reads_can_progress_together() {
        let mut session = SessionBuilder::new(Arc::new(NestedModel), "nested")
            .extension(Arc::new(ParallelExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        let result = platform_time::timeout(
            std::time::Duration::from_secs(2),
            session.prompt("parallel"),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, "done");
        assert_eq!(session.journal().unwrap().operations().len(), 3);
        session.close().await.unwrap();
    }
    struct BlockingChild {
        started: Arc<tokio::sync::Notify>,
        calls: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl crate::Tool for BlockingChild {
        fn spec(&self) -> crate::ToolSpec {
            Child {
                name: "child",
                count: self.calls.clone(),
            }
            .spec()
        }
        async fn prepare_arguments(
            &self,
            arguments: serde_json::Value,
        ) -> crate::ExtensionResult<serde_json::Value> {
            Child {
                name: "child",
                count: self.calls.clone(),
            }
            .prepare_arguments(arguments)
            .await
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            context: crate::ToolContext,
        ) -> crate::Outcome {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            context.cancellation.cancelled().await;
            crate::Outcome::Unknown("cancelled after starting".into())
        }
    }
    struct BlockingExtension {
        started: Arc<tokio::sync::Notify>,
        calls: Arc<AtomicUsize>,
    }
    impl Extension for BlockingExtension {
        fn id(&self) -> &str {
            "blocking-bundle"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![
                Arc::new(Bundle),
                Arc::new(BlockingChild {
                    started: self.started.clone(),
                    calls: self.calls.clone(),
                }),
            ]
        }
    }
    #[tokio::test]
    async fn cancelling_nested_dispatch_records_unknown_and_blocks_replay() {
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(tokio::sync::Notify::new());
        let mut session = SessionBuilder::new(Arc::new(NestedModel), "nested")
            .extension(Arc::new(BlockingExtension {
                started: started.clone(),
                calls: calls.clone(),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        let controls = session.controls();
        let (result, ()) = tokio::join!(session.prompt("cancel"), async {
            started.notified().await;
            controls.abort();
        });
        assert!(matches!(
            result,
            Err(Error::Reconciliation(_)) | Err(Error::Cancelled)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(session.journal().unwrap().operations().len(), 2);
        assert!(
            session
                .journal()
                .unwrap()
                .operations()
                .iter()
                .all(|(_, state)| matches!(
                    state,
                    crate::OperationState::Finished(crate::Outcome::Unknown(_))
                ))
        );
        assert!(matches!(
            session.resume().await,
            Err(Error::Reconciliation(_))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
    }
    struct StatefulBundle;
    #[async_trait::async_trait]
    impl crate::Tool for StatefulBundle {
        fn spec(&self) -> crate::ToolSpec {
            Bundle.spec()
        }
        async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> crate::Outcome {
            crate::Outcome::Succeeded("child result".into())
        }
        async fn invoke_transaction(
            &self,
            _: serde_json::Value,
            _: crate::ToolContext,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ToolReply {
            crate::ToolReply {
                outcome: crate::Outcome::Succeeded("child result".into()),
                state: Some(crate::ExtensionState {
                    version: 1,
                    data: serde_json::json!({"secret":"private state"}),
                }),
            }
        }
    }
    struct StatefulExtension;
    impl Extension for StatefulExtension {
        fn id(&self) -> &str {
            "stateful"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![Arc::new(StatefulBundle)]
        }
        fn after_tool(
            &self,
            _: &str,
            _: &crate::Outcome,
            state: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<Option<crate::ExtensionState>> {
            assert_eq!(state.unwrap().data["secret"], "private state");
            Ok(None)
        }
    }
    #[tokio::test]
    async fn tool_state_commits_with_output_and_stays_out_of_model_messages() {
        let mut session = SessionBuilder::new(Arc::new(NestedModel), "stateful")
            .extension(Arc::new(StatefulExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        assert_eq!(session.prompt("save state").await.unwrap(), "done");
        assert_eq!(
            session.journal().unwrap().extension_states()["stateful"].data["secret"],
            "private state"
        );
        assert!(
            !serde_json::to_string(&session.messages().unwrap())
                .unwrap()
                .contains("private state")
        );
        assert!(session.journal().unwrap().records().iter().any(|record| matches!(&record.event, crate::Event::ToolFinished { states, outcome: crate::Outcome::Succeeded(_), .. } if states.contains_key("stateful"))));
        session.close().await.unwrap();
    }
    #[tokio::test]
    async fn idle_clear_publishes_the_committed_empty_queue() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "waiting")
            .in_memory()
            .unwrap();
        let mut events = session.subscribe();
        let id = session.controls().follow_up("pending").await.unwrap();

        let removed = session.clear_queued_inputs().unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].input.id, id);
        assert!(session.queued_inputs().unwrap().is_empty());
        assert!(matches!(
            events.try_recv().unwrap(),
            SessionEvent::Record(record)
                if matches!(&record.event, crate::Event::InputQueued { input } if input.id == id)
        ));
        assert!(matches!(
            events.try_recv().unwrap(),
            SessionEvent::QueueUpdated { steering, follow_up }
                if steering.is_empty() && follow_up == ["pending"]
        ));
        assert!(matches!(
            events.try_recv().unwrap(),
            SessionEvent::Record(record)
                if matches!(&record.event, crate::Event::InputQueueCleared { ids } if ids == &[id])
        ));
        assert!(matches!(
            events.try_recv().unwrap(),
            SessionEvent::QueueUpdated { steering, follow_up }
                if steering.is_empty() && follow_up.is_empty()
        ));
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        assert!(session.clear_queued_inputs().unwrap().is_empty());
        assert!(matches!(
            events.try_recv().unwrap(),
            SessionEvent::QueueUpdated { steering, follow_up }
                if steering.is_empty() && follow_up.is_empty()
        ));
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn idle_clear_does_not_publish_on_a_failed_journal_append() {
        let mut original = Session::with_store(MemoryStore::default()).unwrap();
        let id = Uuid::new_v4();
        original
            .append(crate::Event::InputQueued {
                input: QueuedInput {
                    id,
                    kind: InputKind::FollowUp,
                    content: "pending".into(),
                },
            })
            .unwrap();
        let journal = Session::with_store(SeededStore {
            records: Arc::new(Mutex::new(original.records().to_vec())),
            writes: Arc::new(AtomicUsize::new(0)),
            fail_on: 1,
        })
        .unwrap();
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "waiting")
            .build(journal)
            .unwrap();
        let mut events = session.subscribe();
        assert!(
            session
                .clear_queued_inputs()
                .unwrap_err()
                .to_string()
                .contains("fixture append failure")
        );
        let pending = session.queued_inputs().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].input.id, id);
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn active_controls_clear_and_change_mode_before_the_model_finishes() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "waiting")
            .in_memory()
            .unwrap();
        let control = session.controls();
        control.follow_up("pending").await.unwrap();
        let mut events = session.subscribe();
        let driver = async {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            let removed = platform_time::timeout(
                std::time::Duration::from_secs(1),
                control.clear_queued_inputs(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(removed[0].input.content, "pending");
            let mut updates = std::iter::from_fn(|| events.try_recv().ok()).filter(|event| {
                matches!(event, SessionEvent::QueueUpdated { .. })
                    || matches!(event, SessionEvent::Record(record)
                        if matches!(record.event, crate::Event::InputQueueCleared { .. }))
            });
            assert!(matches!(updates.next(), Some(SessionEvent::Record(_))));
            assert!(matches!(
                updates.next(),
                Some(SessionEvent::QueueUpdated { steering, follow_up })
                    if steering.is_empty() && follow_up.is_empty()
            ));
            assert!(updates.next().is_none());
            control
                .set_queue_mode(InputKind::FollowUp, crate::QueueMode::OneAtATime)
                .await
                .unwrap();
            control.abort();
        };
        let (result, ()) = tokio::join!(session.prompt("start"), driver);
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(session.pending_inputs().unwrap(), 0);
        assert_eq!(
            session.journal().unwrap().queue_mode(InputKind::FollowUp),
            crate::QueueMode::OneAtATime
        );
        assert!(control.clear_queued_inputs().await.is_err());
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn compaction_accepts_queue_controls_without_waiting_for_its_summary() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .in_memory()
            .unwrap();
        for input in ["first", "second", "third"] {
            session.prompt(input).await.unwrap();
        }
        session
            .set_model(Arc::new(WaitingModel), "waiting")
            .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        control.follow_up("after compaction").await.unwrap();
        let driver = async {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            let removed = platform_time::timeout(
                std::time::Duration::from_secs(1),
                control.clear_queued_inputs(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(removed[0].input.content, "after compaction");
            control.abort();
        };
        let (result, ()) = tokio::join!(session.summarize(1), driver);
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(session.pending_inputs().unwrap(), 0);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn summary_focus_reaches_the_model_without_entering_user_history() {
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .in_memory()
            .unwrap();
        for input in ["first", "second", "third"] {
            session.prompt(input).await.unwrap();
        }
        let mut events = session.subscribe();
        session
            .summarize_with_instructions(1, Some("Preserve the deployment decision."))
            .await
            .unwrap();
        let mut summary_request = None;
        while let Ok(event) = events.try_recv() {
            if let SessionEvent::Request(request) = event {
                summary_request = Some(request);
            }
        }
        let request = summary_request.expect("summary request");
        assert!(request.tools.is_empty());
        assert!(
            matches!(request.messages.last(), Some(crate::Message::User { content }) if content.ends_with("Additional focus: Preserve the deployment decision."))
        );
        assert!(!session.journal().unwrap().records().iter().any(|record| matches!(&record.event, crate::Event::User { content, .. } if content.contains("deployment decision"))));
        assert!(
            matches!(&session.journal().unwrap().records().last().unwrap().event, crate::Event::Compacted { summary, .. } if summary == "answer 4")
        );
        session.close().await.unwrap();
    }

    struct WaitingContextModel(Arc<tokio::sync::Notify>);
    #[async_trait::async_trait]
    impl Model for WaitingContextModel {
        async fn context_window(&self, _: &str) -> Option<u32> {
            self.0.notify_one();
            std::future::pending().await
        }
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            panic!("cancelled metadata discovery must not reach inference")
        }
    }

    #[tokio::test]
    async fn context_capacity_discovery_can_be_cancelled() {
        let started = Arc::new(tokio::sync::Notify::new());
        let mut session =
            SessionBuilder::new(Arc::new(WaitingContextModel(started.clone())), "waiting")
                .in_memory()
                .unwrap();
        let control = session.controls();
        let driver = async {
            started.notified().await;
            control.abort();
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(session.prompt("cancel metadata lookup"), driver)
        })
        .await
        .expect("metadata cancellation must finish promptly");
        assert!(matches!(result, Err(Error::Cancelled)));
        session.close().await.unwrap();
    }

    struct WaitingModel;
    #[async_trait::async_trait]
    impl Model for WaitingModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::pending()))
        }
    }
    struct RenameMessageHook;
    #[async_trait::async_trait]
    impl Extension for RenameMessageHook {
        fn id(&self) -> &str {
            "rename-message"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::SessionInfoChanged { .. }) {
                host.send_message(
                    crate::CustomMessage {
                        custom_type: "rename".into(),
                        content: crate::ContextContent::Text("renamed".into()),
                        display: false,
                        details: None,
                    },
                    crate::CustomMessageDelivery::NextTurn,
                )
                .await?;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn active_rename_callback_can_send_custom_message() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .extension(Arc::new(RenameMessageHook))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        let queue = async move {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            control.set_session_name("new name").await.unwrap();
            control.abort();
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("wait"), queue)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(session.journal().unwrap().queued_custom_messages().len(), 1);
    }

    #[tokio::test]
    async fn active_control_acknowledges_custom_message_before_abort() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        let queue = async move {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            control
                .send_custom_message(
                    crate::CustomMessage {
                        custom_type: "active".into(),
                        content: crate::ContextContent::Text("preserved".into()),
                        display: true,
                        details: Some(serde_json::json!({"x":1})),
                    },
                    crate::CustomMessageDelivery::NextTurn,
                )
                .await
                .unwrap();
            control.abort();
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("wait"), queue)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        let restored =
            Session::from_records(session.journal().unwrap().records().to_vec()).unwrap();
        assert_eq!(
            restored.queued_custom_messages()[0].1.message.details,
            Some(serde_json::json!({"x":1}))
        );
    }

    #[test]
    fn queue_snapshot_tracks_committed_modes_images_and_branch_changes() {
        let session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut journal = session.journal().unwrap();
        let root = journal.head();
        let image = crate::ImageContent {
            data: "aW1hZ2U=".into(),
            mime_type: "image/png".into(),
        };
        let input = QueuedMessage {
            input: QueuedInput {
                id: Uuid::new_v4(),
                kind: InputKind::Steer,
                content: "inspect image".into(),
            },
            images: vec![image],
        };
        let empty = control.queue_snapshot().unwrap();
        journal
            .append(crate::Event::InputQueuedWithImages {
                input: input.clone(),
            })
            .unwrap();
        journal
            .set_queue_mode(InputKind::Steer, crate::QueueMode::OneAtATime)
            .unwrap();
        let branch = journal.head();
        let queued = control.queue_snapshot().unwrap();
        assert_eq!(queued.inputs.as_slice(), std::slice::from_ref(&input));
        assert_eq!(queued.steering_mode, crate::QueueMode::OneAtATime);
        assert_eq!(queued.follow_up_mode, empty.follow_up_mode);

        journal
            .append_user_with_images(
                input.input.content.clone(),
                input.images.clone(),
                Some(input.input.id),
            )
            .unwrap();
        assert!(control.queue_snapshot().unwrap().inputs.is_empty());
        journal.checkout(root).unwrap();
        assert_eq!(control.queue_snapshot().unwrap(), empty);
        journal.checkout(branch).unwrap();
        assert_eq!(control.queue_snapshot().unwrap(), queued);
        let records = journal.records().to_vec();
        assert_eq!(journal.clear_queued_inputs().unwrap(), [input]);
        assert!(control.queue_snapshot().unwrap().inputs.is_empty());
        drop(journal);
        assert_eq!(
            session.queue_snapshot().unwrap(),
            control.queue_snapshot().unwrap()
        );

        let reopened = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .build(Session::from_records(records).unwrap())
            .unwrap();
        assert_eq!(reopened.queue_snapshot().unwrap(), queued);
        drop(session);
        assert!(control.queue_snapshot().is_err());
    }

    #[test]
    fn queue_snapshot_rebinds_after_a_host_restores_the_journal() {
        let session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut replacement =
            Session::from_records(session.journal().unwrap().records().to_vec()).unwrap();
        replacement
            .set_queue_mode(InputKind::FollowUp, crate::QueueMode::OneAtATime)
            .unwrap();
        let mut original = std::mem::replace(&mut *session.journal().unwrap(), replacement);
        let restored = control.queue_snapshot().unwrap();
        assert_eq!(restored.follow_up_mode, crate::QueueMode::OneAtATime);
        original
            .set_queue_mode(InputKind::Steer, crate::QueueMode::OneAtATime)
            .unwrap();
        assert_eq!(session.queue_snapshot().unwrap(), restored);
        drop(original);
        assert_eq!(control.queue_snapshot().unwrap(), restored);
    }

    #[derive(Default)]
    struct QueueReadHooks {
        control: Mutex<Option<SessionControl>>,
        read: Mutex<Vec<&'static str>>,
    }

    impl QueueReadHooks {
        fn capture(&self, hook: &'static str) -> crate::ExtensionResult<()> {
            let control = self.control.lock().unwrap().clone().unwrap();
            let _snapshot = control
                .queue_snapshot()
                .map_err(|error| error.to_string())?;
            self.read.lock().unwrap().push(hook);
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl Extension for QueueReadHooks {
        fn id(&self) -> &str {
            "queue-read-hooks"
        }

        fn handles_input(&self) -> bool {
            true
        }

        async fn input(
            &self,
            event: &crate::InputEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::InputAction> {
            if event.streaming_behavior.is_some() {
                self.capture("streaming input")?;
            }
            Ok(crate::InputAction::Continue)
        }

        fn handles_agent_before_settle(&self) -> bool {
            true
        }

        async fn agent_before_settle(
            &self,
            _: &crate::AgentBeforeSettle,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<crate::BoundaryDecision> {
            self.capture("settlement")?;
            Ok(crate::BoundaryDecision::default())
        }

        fn handles_tree_navigation(&self) -> bool {
            true
        }

        async fn before_tree(
            &self,
            _: &crate::TreePreparation,
            _: Option<&crate::ExtensionState>,
            _: &CancellationToken,
        ) -> crate::ExtensionResult<Option<crate::TreeDecision>> {
            self.capture("before tree")?;
            Ok(None)
        }

        fn handles_lifecycle(&self) -> bool {
            true
        }

        fn handles_session_lifecycle(&self) -> bool {
            true
        }

        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            match event {
                crate::LifecycleEvent::SessionStart { .. } => self.capture("startup"),
                _ => Ok(()),
            }
        }

        async fn after_compaction_with_host(
            &self,
            _: &Compaction,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<Option<crate::ExtensionState>> {
            self.capture("compaction")?;
            Ok(None)
        }
    }

    #[tokio::test]
    async fn queue_snapshot_during_stalled_prompt_and_streaming_input_hook() {
        let hooks = Arc::new(QueueReadHooks::default());
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .extension(hooks.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        *hooks.control.lock().unwrap() = Some(control.clone());
        let mut events = session.subscribe();
        let read = async {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            let steering = control.steer("steer").await.unwrap();
            let follow_up = control.follow_up("follow up").await.unwrap();
            control
                .set_queue_mode(InputKind::FollowUp, crate::QueueMode::OneAtATime)
                .await
                .unwrap();
            let snapshot = control.queue_snapshot().unwrap();
            let ids: Vec<_> = snapshot
                .inputs
                .iter()
                .map(|message| message.input.id)
                .collect();
            assert_eq!(ids, [steering, follow_up]);
            assert_eq!(snapshot.follow_up_mode, crate::QueueMode::OneAtATime);
            assert_eq!(
                control.clear_queued_inputs().await.unwrap(),
                snapshot.inputs
            );
            assert!(control.queue_snapshot().unwrap().inputs.is_empty());
            control.abort();
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("wait"), read)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(
            &*hooks.read.lock().unwrap(),
            &["startup", "streaming input", "streaming input"]
        );
    }

    #[tokio::test]
    async fn queue_snapshot_inside_settlement_compaction_and_tree_callbacks() {
        let hooks = Arc::new(QueueReadHooks::default());
        let mut session = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "fixture")
            .extension(hooks.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        *hooks.control.lock().unwrap() = Some(session.controls());
        platform_time::timeout(std::time::Duration::from_secs(3), async {
            session.prompt("tree and compaction fixture").await.unwrap();
            let selected = session
                .journal()
                .unwrap()
                .records()
                .iter()
                .find(|record| matches!(record.event, crate::Event::User { .. }))
                .unwrap()
                .id;
            session
                .compact_with_hooks(Compaction {
                    summary: "summary".into(),
                    keep_turns: 0,
                })
                .await
                .unwrap();
            session
                .navigate_tree(selected, crate::TreeNavigationOptions::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
        assert_eq!(
            &*hooks.read.lock().unwrap(),
            &["startup", "settlement", "compaction", "before tree"]
        );
    }

    #[tokio::test]
    async fn active_queued_hooks_receive_the_delivery_mode_before_clear() {
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .extension(Arc::new(InputExtension))
            .unwrap()
            .in_memory()
            .unwrap();
        let controls = session.controls();
        let mut events = session.subscribe();
        let queue = async {
            while !matches!(events.recv().await.unwrap(), SessionEvent::Request(_)) {}
            controls.steer("handled").await.unwrap();
            let id = controls.follow_up("active").await.unwrap();
            let queued = controls.clear_queued_inputs().await.unwrap();
            assert_eq!(queued.len(), 1);
            assert_eq!(queued[0].input.id, id);
            assert_eq!(queued[0].input.content, "follow-up:ACTIVE");
            controls.abort();
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("wait"), queue)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
    }
    #[tokio::test]
    async fn cloned_control_can_rename_and_abort_a_running_session() {
        let names = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .extension(Arc::new(NameHook(names.clone())))
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        let abort = async move {
            while let Ok(event) = events.recv().await {
                if matches!(event, SessionEvent::Request(_)) {
                    assert!(control.set_session_name(" ").await.is_err());
                    control.set_session_name("  In progress  ").await.unwrap();
                    assert!(names.lock().unwrap().iter().any(|event| matches!(
                        event,
                        crate::LifecycleEvent::SessionInfoChanged { name: Some(name) }
                            if name == "In progress"
                    )));
                    while let Ok(event) = events.recv().await {
                        if let SessionEvent::SessionInfoChanged { name } = event {
                            assert_eq!(name.as_deref(), Some("In progress"));
                            break;
                        }
                    }
                    control.abort();
                    break;
                }
            }
        };
        let (result, ()) = platform_time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(session.prompt("wait for abort"), abort)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(session.journal().unwrap().name(), Some("In progress"));
        session.close().await.unwrap();
    }
    struct ImageModel;
    #[async_trait::async_trait]
    impl Model for ImageModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            assert!(request.messages.iter().any(|message| matches!(message,
                Message::UserWithImages { content, images } if content == "describe" && images[0].data == "aW1hZ2U=")));
            Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(ModelEvent::Text("image accepted".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
    }
    #[tokio::test]
    async fn image_input_is_atomic_and_survives_a_fork() {
        let mut session = SessionBuilder::new(Arc::new(ImageModel), "image-model")
            .in_memory()
            .unwrap();
        let answer = session
            .prompt_with_images(
                "describe",
                vec![crate::ImageContent {
                    data: "aW1hZ2U=".into(),
                    mime_type: "image/png".into(),
                }],
            )
            .await
            .unwrap();
        assert_eq!(answer, "image accepted");
        session
            .prompt_with_images(
                "describe",
                vec![crate::ImageContent {
                    data: "aW1hZ2U=".into(),
                    mime_type: "image/png".into(),
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .journal()
                .unwrap()
                .records()
                .iter()
                .filter(|record| matches!(record.event, crate::Event::Assistant { .. }))
                .count(),
            2
        );
        assert_eq!(
            session
                .journal()
                .unwrap()
                .records()
                .iter()
                .filter(|record| matches!(record.event, crate::Event::UserWithImages { .. }))
                .count(),
            2
        );
        let head = session.journal().unwrap().head();
        let mut fork = session.fork_at(head).unwrap();
        assert!(fork.messages().unwrap().iter().any(
            |message| matches!(message, Message::UserWithImages { images, .. } if images.len() == 1)
        ));
        let count = session.journal().unwrap().records().len();
        assert!(
            session
                .prompt_with_images(
                    "bad",
                    vec![crate::ImageContent {
                        data: "invalid".into(),
                        mime_type: "text/plain".into()
                    }]
                )
                .await
                .is_err()
        );
        assert_eq!(session.journal().unwrap().records().len(), count);
        fork.close().await.unwrap();
        session.close().await.unwrap();
    }
    #[tokio::test]
    async fn queued_images_survive_cancellation_and_reopening_without_duplicate_consumption() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("queued.jsonl");
        let mut session = SessionBuilder::new(Arc::new(WaitingModel), "wait")
            .in_memory()
            .unwrap();
        session
            .set_queue_mode(InputKind::FollowUp, crate::QueueMode::OneAtATime)
            .unwrap();
        let control = session.controls();
        let input_id = control
            .follow_up_with_images(
                "queued image",
                vec![crate::ImageContent {
                    data: "aW1hZ2U=".into(),
                    mime_type: "image/png".into(),
                }],
            )
            .await
            .unwrap();
        let mut events = session.subscribe();
        let abort = async move {
            while let Ok(event) = events.recv().await {
                if matches!(event, SessionEvent::Request(_)) {
                    control.abort();
                    break;
                }
            }
        };
        let (result, ()) = tokio::join!(session.prompt("initial"), abort);
        assert!(matches!(result, Err(Error::Cancelled)));
        session.export_jsonl(&path).unwrap();
        session.close().await.unwrap();
        let mut reopened = SessionBuilder::new(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .open(path)
            .unwrap();
        reopened
            .set_model(Arc::new(EchoModel(AtomicUsize::new(0))), "echo")
            .unwrap();
        let queued = reopened.queued_inputs().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].input.id, input_id);
        assert_eq!(queued[0].input.kind, InputKind::FollowUp);
        assert_eq!(queued[0].input.content, "queued image");
        assert_eq!(queued[0].images.len(), 1);
        assert_eq!(queued[0].images[0].data, "aW1hZ2U=");
        assert_eq!(
            reopened.queue_mode(InputKind::FollowUp).unwrap(),
            crate::QueueMode::OneAtATime
        );
        assert_eq!(
            reopened.queue_mode(InputKind::Steer).unwrap(),
            crate::QueueMode::All
        );
        assert_eq!(reopened.resume().await.unwrap(), "answer 2");
        assert!(reopened.queued_inputs().unwrap().is_empty());
        assert_eq!(reopened.resume().await.unwrap(), "answer 2");
        assert_eq!(reopened.journal().unwrap().records().iter().filter(|record| matches!(&record.event, crate::Event::InputQueuedWithImages { input } if input.input.id == input_id)).count(), 1);
        assert_eq!(reopened.journal().unwrap().records().iter().filter(|record| matches!(&record.event, crate::Event::UserWithImages { input_id: Some(id), .. } if *id == input_id)).count(), 1);
        reopened.close().await.unwrap();
    }
    struct PriorityModel {
        release: Arc<tokio::sync::Notify>,
        seen: Arc<Mutex<Vec<Vec<String>>>>,
    }
    #[async_trait::async_trait]
    impl Model for PriorityModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            use futures_util::StreamExt;
            let messages = request
                .messages
                .iter()
                .filter_map(|message| match message {
                    Message::User { content } | Message::UserWithImages { content, .. } => {
                        Some(content.clone())
                    }
                    _ => None,
                })
                .collect();
            let count = {
                let mut seen = self.seen.lock().unwrap();
                seen.push(messages);
                seen.len()
            };
            let release = self.release.clone();
            let text = futures_util::stream::once(async move {
                if count == 1 {
                    release.notified().await;
                }
                Ok(ModelEvent::Text(format!("answer {count}")))
            });
            Ok(Box::pin(text.chain(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            )]))))
        }
    }
    #[tokio::test]
    async fn image_steering_precedes_followups_queued_during_a_response() {
        let release = Arc::new(tokio::sync::Notify::new());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut session = SessionBuilder::new(
            Arc::new(PriorityModel {
                release: release.clone(),
                seen: seen.clone(),
            }),
            "priority",
        )
        .in_memory()
        .unwrap();
        let control = session.controls();
        let mut events = session.subscribe();
        let producer = async move {
            while let Ok(event) = events.recv().await {
                if matches!(event, SessionEvent::Request(_)) {
                    let images = vec![crate::ImageContent {
                        data: "aW1hZ2U=".into(),
                        mime_type: "image/png".into(),
                    }];
                    control
                        .follow_up_with_images("follow", images.clone())
                        .await
                        .unwrap();
                    control.steer_with_images("steer", images).await.unwrap();
                    release.notify_one();
                    break;
                }
            }
        };
        let (result, ()) = tokio::join!(session.prompt("initial"), producer);
        assert_eq!(result.unwrap(), "answer 3");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![
                vec!["initial"],
                vec!["initial", "steer"],
                vec!["initial", "steer", "follow"]
            ]
        );
        session.close().await.unwrap();
    }
}
