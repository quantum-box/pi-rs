//! Observation hooks for sessions, agent runs, and completed model turns.
use crate::runtime::time as platform_time;
use std::path::PathBuf;
use std::time::Duration;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    ExtensionStates, Message, Notification, Observer, Record, Registry, RunState, Session,
    ToolHost, Usage,
};

/// Branch navigation as selected by the user, before any session changes.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TreePreparation {
    #[serde(alias = "target_id")]
    pub target_id: u64,
    #[serde(alias = "old_leaf_id")]
    pub old_leaf_id: u64,
    #[serde(alias = "common_ancestor_id")]
    pub common_ancestor_id: Option<u64>,
    #[serde(alias = "entries_to_summarize")]
    pub entries_to_summarize: Vec<Record>,
    #[serde(alias = "user_wants_summary")]
    pub user_wants_summary: bool,
    #[serde(alias = "custom_instructions")]
    pub custom_instructions: Option<String>,
    #[serde(default, alias = "replace_instructions")]
    pub replace_instructions: bool,
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TreeDecision {
    pub cancel: bool,
    pub summary: Option<TreeSummary>,
    #[serde(alias = "custom_instructions")]
    pub custom_instructions: Option<String>,
    #[serde(alias = "replace_instructions")]
    pub replace_instructions: Option<bool>,
    pub label: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TreeSummary {
    pub summary: String,
    #[serde(
        default,
        deserialize_with = "TreeSummary::deserialize_details",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<serde_json::Value>,
    pub usage: Option<Usage>,
}

impl TreeSummary {
    fn deserialize_details<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<serde_json::Value>, D::Error> {
        serde_json::Value::deserialize(deserializer).map(Some)
    }
}

/// Presence marks a branch summary supplied by an extension.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExtensionTreeSummary {
    pub details: Option<serde_json::Value>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStartReason {
    Startup,
    Reload,
    New,
    Resume,
    Fork,
}

/// How a model was selected by the host.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelSelectSource {
    Set,
    Cycle,
    Restore,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionShutdownReason {
    Quit,
    Reload,
    New,
    Resume,
    Fork,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionSwitchReason {
    New,
    Resume,
}

/// What initiated a model-generated context compaction.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionReason {
    Manual,
    Threshold,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkPosition {
    Before,
    At,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum BeforeSessionTransition {
    #[serde(rename = "session_before_switch")]
    Switch {
        reason: SessionSwitchReason,
        #[serde(rename = "targetSessionFile", alias = "target_session_file")]
        target_session_file: Option<PathBuf>,
    },
    #[serde(rename = "session_before_fork")]
    Fork {
        #[serde(rename = "entryId", alias = "entry_id")]
        entry_id: u64,
        position: ForkPosition,
    },
}

impl BeforeSessionTransition {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Switch { .. } => "session_before_switch",
            Self::Fork { .. } => "session_before_fork",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LifecycleEvent {
    ModelSelect {
        model: serde_json::Value,
        #[serde(rename = "previousModel")]
        previous_model: Option<serde_json::Value>,
        source: ModelSelectSource,
    },
    ThinkingLevelSelect {
        level: String,
        #[serde(rename = "previousLevel")]
        previous_level: String,
    },
    SessionInfoChanged {
        name: Option<String>,
    },
    SessionCompact {
        #[serde(rename = "compactionEntry")]
        compaction_entry: Box<Record>,
        #[serde(rename = "fromExtension")]
        from_extension: bool,
        reason: CompactionReason,
        #[serde(rename = "willRetry")]
        will_retry: bool,
    },
    SessionCompactFailed {
        reason: CompactionReason,
        #[serde(rename = "errorMessage", skip_serializing_if = "Option::is_none")]
        error_message: Option<String>,
        aborted: bool,
        #[serde(rename = "willRetry")]
        will_retry: bool,
        #[serde(rename = "fromExtension")]
        from_extension: bool,
    },
    SessionStart {
        reason: SessionStartReason,
        #[serde(rename = "previousSessionFile", alias = "previous_session_file")]
        previous_session_file: Option<PathBuf>,
    },
    SessionShutdown {
        reason: SessionShutdownReason,
        #[serde(rename = "targetSessionFile", alias = "target_session_file")]
        target_session_file: Option<PathBuf>,
    },
    AgentStart {
        #[serde(rename = "sessionId", alias = "session_id")]
        session_id: Uuid,
        #[serde(rename = "runId", alias = "run_id")]
        run_id: Uuid,
        model: String,
    },
    AgentEnd {
        #[serde(rename = "sessionId", alias = "session_id")]
        session_id: Uuid,
        #[serde(rename = "runId", alias = "run_id")]
        run_id: Uuid,
        state: RunState,
        messages: Vec<LifecycleMessage>,
    },
    /// The run is idle after retries, compaction and queued continuations.
    AgentSettled {
        aborted: bool,
    },
    UiPromptStart {
        reason: crate::UiPromptReason,
        kind: crate::UiPromptKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
    },
    UiPromptEnd {
        reason: crate::UiPromptReason,
        kind: crate::UiPromptKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
    },
    TurnStart {
        #[serde(rename = "runId", alias = "run_id")]
        run_id: Uuid,
        #[serde(rename = "turnIndex", alias = "turn_index")]
        turn_index: u32,
        timestamp: u64,
        recovered: bool,
    },
    TurnEnd {
        #[serde(rename = "runId", alias = "run_id")]
        run_id: Uuid,
        #[serde(rename = "turnIndex", alias = "turn_index")]
        turn_index: u32,
        messages: Vec<LifecycleMessage>,
    },
    McpServersChange {
        servers: Vec<crate::RegisteredMcpServer>,
    },
    ToolExecutionStart {
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        args: serde_json::Value,
        #[serde(rename = "parentToolCallId", skip_serializing_if = "Option::is_none")]
        parent_tool_call_id: Option<String>,
    },
    ToolExecutionUpdate {
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        args: serde_json::Value,
        #[serde(rename = "partialResult")]
        partial_result: serde_json::Value,
        #[serde(rename = "parentToolCallId", skip_serializing_if = "Option::is_none")]
        parent_tool_call_id: Option<String>,
    },
    ToolExecutionEnd {
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        result: crate::Outcome,
        #[serde(rename = "isError")]
        is_error: bool,
        #[serde(rename = "durationMs", skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        #[serde(rename = "parentToolCallId", skip_serializing_if = "Option::is_none")]
        parent_tool_call_id: Option<String>,
    },
    SessionTree {
        #[serde(rename = "newLeafId", alias = "new_leaf_id")]
        new_leaf_id: u64,
        #[serde(rename = "oldLeafId", alias = "old_leaf_id")]
        old_leaf_id: u64,
        #[serde(rename = "summaryEntry", alias = "summary_entry")]
        summary_entry: Option<Box<Record>>,
        #[serde(rename = "fromExtension", alias = "from_extension")]
        from_extension: Option<bool>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LifecycleMessage {
    #[serde(alias = "record_id")]
    pub record_id: u64,
    pub message: Message,
}

impl LifecycleEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::ModelSelect { .. } => "model_select",
            Self::ThinkingLevelSelect { .. } => "thinking_level_select",
            Self::SessionInfoChanged { .. } => "session_info_changed",
            Self::SessionCompact { .. } => "session_compact",
            Self::SessionCompactFailed { .. } => "session_compact_failed",
            Self::SessionStart { .. } => "session_start",
            Self::SessionShutdown { .. } => "session_shutdown",
            Self::AgentStart { .. } => "agent_start",
            Self::AgentEnd { .. } => "agent_end",
            Self::AgentSettled { .. } => "agent_settled",
            Self::UiPromptStart { .. } => "ui_prompt_start",
            Self::UiPromptEnd { .. } => "ui_prompt_end",
            Self::TurnStart { .. } => "turn_start",
            Self::TurnEnd { .. } => "turn_end",
            Self::McpServersChange { .. } => "mcp_servers_change",
            Self::ToolExecutionStart { .. } => "tool_execution_start",
            Self::ToolExecutionUpdate { .. } => "tool_execution_update",
            Self::ToolExecutionEnd { .. } => "tool_execution_end",
            Self::SessionTree { .. } => "session_tree",
        }
    }
}

// Shared by notification delivery and SDK queries. Capability flags must
// belong to the same extension, especially for tool progress.
pub(crate) fn handles_event(extension: &dyn crate::Extension, kind: &str) -> bool {
    match kind {
        "mcp_servers_change" => extension.handles_mcp_servers_change(),
        _ if !extension.handles_lifecycle() => false,
        "agent_start" | "agent_end" | "agent_settled" | "turn_start" | "turn_end" => true,
        "model_select" | "thinking_level_select" => extension.handles_model_selection(),
        "session_start"
        | "session_shutdown"
        | "session_info_changed"
        | "session_compact"
        | "session_compact_failed" => extension.handles_session_lifecycle(),
        "session_tree" => extension.handles_tree_navigation(),
        "ui_prompt_start" | "ui_prompt_end" => extension.handles_ui_prompt_lifecycle(),
        "tool_execution_start" | "tool_execution_end" => {
            extension.handles_tool_execution_lifecycle()
        }
        "tool_execution_update" => {
            extension.handles_tool_execution_lifecycle()
                && extension.handles_tool_execution_updates()
        }
        _ => false,
    }
}

pub(crate) fn now() -> u64 {
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    {
        js_sys::Date::now().max(0.0) as u64
    }
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

pub(crate) fn messages(session: &Session, include: impl Fn(u64) -> bool) -> Vec<LifecycleMessage> {
    session
        .current_message_entries()
        .into_iter()
        .filter(|(id, _)| include(*id))
        .map(|(record_id, mut message)| {
            if let Message::Assistant { replay, .. } = &mut message {
                *replay = None;
            }
            LifecycleMessage { record_id, message }
        })
        .collect()
}

pub(crate) fn enabled(registry: &Registry) -> bool {
    registry
        .extensions
        .iter()
        .any(|extension| extension.handles_lifecycle())
}

/// Whether delivery completed within the lifecycle budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleNotificationOutcome {
    /// Delivery finished. Individual extension errors are reported to the observer.
    Completed,
    /// The lifecycle runner's deadline expired while delivering the event.
    TimedOut,
}

pub async fn notify(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
) {
    notify_with_outcome(registry, event, states, timeout, observer).await;
}

/// Deliver the event and return the lifecycle runner's deadline outcome.
pub async fn notify_with_outcome(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
) -> LifecycleNotificationOutcome {
    notify_inner(
        registry,
        event,
        states,
        timeout,
        (observer, &mut |_| true, None, None, None),
        None,
        None,
    )
    .await
}

#[doc(hidden)]
pub async fn notify_filtered(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
    mut include: impl FnMut(&str) -> bool + Send,
) {
    notify_inner(
        registry,
        event,
        states,
        timeout,
        (observer, &mut include, None, None, None),
        None,
        None,
    )
    .await;
}

/// Deliver a read-only lifecycle event with access to frontend presentation.
#[doc(hidden)]
pub async fn notify_filtered_with_ui(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
    mut include: impl FnMut(&str) -> bool + Send,
) {
    notify_inner(
        registry,
        event,
        states,
        timeout,
        (observer, &mut include, registry.ui.as_ref(), None, None),
        None,
        None,
    )
    .await;
}

type UsageRequest = (
    crate::UsageRecord,
    crate::CancellationToken,
    tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
);

/// Deliver a lifecycle event while its caller commits usage through the session owner.
#[doc(hidden)]
pub async fn notify_with_usage<Fut>(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
    with_ui: bool,
    mut append: impl FnMut(crate::UsageRecord, crate::CancellationToken) -> Fut + Send,
) -> LifecycleNotificationOutcome
where
    Fut: std::future::Future<Output = crate::ExtensionResult<()>> + Send,
{
    let (sender, mut requests) = tokio::sync::mpsc::channel::<UsageRequest>(32);
    let mut include = |_: &str| true;
    let ui = if with_ui { registry.ui.as_ref() } else { None };
    let future = notify_inner(
        registry,
        event,
        states,
        timeout,
        (observer, &mut include, ui, None, Some(&sender)),
        None,
        None,
    );
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            outcome = &mut future => return outcome,
            Some((record, scope, reply)) = requests.recv() => {
                if reply.is_closed() || scope.is_cancelled() {
                    continue;
                }
                let result = tokio::select! {
                    biased;
                    outcome = &mut future => return outcome,
                    result = append(record, scope) => result,
                };
                let _ = reply.send(result);
            }
        }
    }
}

struct LifecycleUiHost {
    extension: std::sync::Weak<dyn crate::Extension>,
    ui: Option<std::sync::Arc<dyn crate::ExtensionUi>>,
    classifier: Option<std::sync::Arc<dyn crate::Classifier>>,
    cancellation: crate::CancellationToken,
    usage: Option<tokio::sync::mpsc::Sender<UsageRequest>>,
}

#[async_trait::async_trait]
impl ToolHost for LifecycleUiHost {
    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &crate::CancellationToken,
    ) -> crate::ClassifierResult {
        crate::classification::classify(
            self.classifier.as_ref(),
            request,
            cancellation,
            Some(&self.cancellation),
        )
        .await
    }

    fn tools(&self) -> Vec<crate::ToolSpec> {
        Vec::new()
    }

    async fn call(&self, _: &str, _: serde_json::Value) -> crate::Outcome {
        crate::Outcome::Skipped("nested tools are unavailable in this lifecycle callback".into())
    }

    fn supports_usage_records(&self) -> bool {
        self.usage.as_ref().is_some_and(|usage| !usage.is_closed())
            && !self.cancellation.is_cancelled()
    }

    async fn append_usage(&self, record: crate::UsageRecord) -> crate::ExtensionResult<()> {
        let sender = self
            .usage
            .as_ref()
            .ok_or("session usage recording is unavailable")?;
        let (reply, response) = tokio::sync::oneshot::channel();
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err("extension callback has ended".into()),
            sent = sender.send((record, self.cancellation.clone(), reply)) =>
                sent.map_err(|_| "session usage recording is unavailable".to_owned())?,
        }
        tokio::select! {
            biased;
            result = response => result.map_err(|_| "usage recording response lost".to_owned())?,
            _ = self.cancellation.cancelled() => Err("extension callback has ended".into()),
        }
    }

    fn has_ui(&self) -> bool {
        self.ui.is_some() && !self.cancellation.is_cancelled()
    }

    async fn ui(&self, request: crate::UiRequest) -> crate::ExtensionResult<crate::UiResponse> {
        request.validate()?;
        let ui = self
            .ui
            .as_ref()
            .ok_or("interactive extension UI is unavailable")?;
        if self.cancellation.is_cancelled() {
            return Err("extension UI cancelled".into());
        }
        use crate::UiRequest::{
            InvalidateFooterRenderer, InvalidateHeaderRenderer, InvalidateWidgetRenderer,
            SetFooterRenderer, SetHeaderRenderer, SetWidgetRenderer,
        };
        if matches!(
            request,
            SetHeaderRenderer { .. }
                | SetFooterRenderer { .. }
                | InvalidateHeaderRenderer
                | InvalidateFooterRenderer
                | SetWidgetRenderer { .. }
                | InvalidateWidgetRenderer { .. }
        ) {
            let extension = self
                .extension
                .upgrade()
                .ok_or("extension callback has finished")?;
            let owner = extension.id();
            let cancellation = &self.cancellation;
            match request {
                SetHeaderRenderer { enabled } => {
                    let renderer = enabled
                        .then(|| {
                            extension
                                .header_renderer()
                                .ok_or("extension has no header renderer")
                        })
                        .transpose()?;
                    ui.set_header_renderer(owner, renderer, cancellation)?;
                }
                SetFooterRenderer { enabled } => {
                    let renderer = enabled
                        .then(|| {
                            extension
                                .footer_renderer()
                                .ok_or("extension has no footer renderer")
                        })
                        .transpose()?;
                    ui.set_footer_renderer(owner, renderer, cancellation)?;
                }
                InvalidateHeaderRenderer => ui.invalidate_header_renderer(owner, cancellation)?,
                InvalidateFooterRenderer => ui.invalidate_footer_renderer(owner, cancellation)?,
                SetWidgetRenderer {
                    key,
                    enabled,
                    placement,
                } => {
                    let factory = || extension.widget_renderer(&key);
                    ui.set_widget_renderer(
                        owner,
                        &key,
                        placement,
                        enabled.then_some(&factory as &crate::WidgetRendererFactory<'_>),
                        cancellation,
                    )
                    .await?;
                }
                InvalidateWidgetRenderer { key } => {
                    ui.invalidate_widget_renderer(owner, &key, cancellation)?;
                }
                _ => unreachable!("renderer lifecycle request"),
            }
            return Ok(crate::UiResponse::Cancelled);
        }
        if request.needs_response()
            && !matches!(
                request,
                crate::UiRequest::GetAllThemes
                    | crate::UiRequest::GetTheme { .. }
                    | crate::UiRequest::GetActiveTheme
                    | crate::UiRequest::SetTheme { .. }
                    | crate::UiRequest::SetAutocompleteProvider { .. }
                    | crate::UiRequest::SetAutocompleteCallback { .. }
            )
        {
            return Err("lifecycle presentation does not support prompts".into());
        }
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => Err("extension UI cancelled".into()),
            response = ui.request(request.clone(), self.cancellation.clone()) => {
                let response = response?;
                if request.accepts_response(&response) { Ok(response) }
                else { Err("invalid extension UI response".into()) }
            }
        }
    }
}

pub(crate) async fn notify_with_host(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
    host: std::sync::Arc<dyn crate::ToolHost>,
) {
    notify_with_active_host(
        registry,
        event,
        states,
        timeout,
        observer,
        ActiveHost::Shared(host),
        None,
    )
    .await;
}

#[derive(Clone)]
pub(crate) enum ActiveHost {
    Shared(std::sync::Arc<dyn ToolHost>),
    TurnEnd {
        host: std::sync::Arc<crate::agent::CallbackRootHost>,
        cancellation: crate::CancellationToken,
    },
    AgentStart {
        scoped: crate::agent::AgentStartHost,
        mcp: std::sync::Arc<dyn ToolHost>,
    },
}

pub(crate) async fn notify_with_active_host(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
    host: ActiveHost,
    progress: Option<&std::sync::atomic::AtomicUsize>,
) {
    notify_inner(
        registry,
        event,
        states,
        timeout,
        (observer, &mut |_| true, None, progress, None),
        Some(host),
        None,
    )
    .await;
}

pub(crate) async fn notify_idle_with_host(
    registry: &Registry,
    session: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
) -> crate::Result<()> {
    notify_session_with_host(registry, session, event, timeout, observer, true).await
}

/// Deliver an idle lifecycle event while the caller owns the session journal.
pub async fn notify_in_session(
    registry: &Registry,
    session: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
) -> crate::Result<()> {
    notify_idle_with_host(registry, session, event, timeout, observer).await
}

/// Deliver a session-start event and expose each custom entry with its
/// committed journal before acknowledging the append to the extension.
pub async fn notify_session_start_with_entries(
    registry: &Registry,
    session: &mut Session,
    reason: SessionStartReason,
    previous_session_file: Option<std::path::PathBuf>,
    timeout: Duration,
    observer: &mut Observer<'_>,
    mut on_entry: impl FnMut(&Session, &crate::Record) + Send,
) -> crate::Result<()> {
    notify_idle_session_entries(
        registry,
        session,
        LifecycleEvent::SessionStart {
            reason,
            previous_session_file,
        },
        timeout,
        observer,
        None,
        Some(&mut on_entry),
    )
    .await
}

pub(crate) async fn notify_session_with_host(
    registry: &Registry,
    session: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
    idle: bool,
) -> crate::Result<()> {
    notify_session_compaction_with_host(registry, session, event, timeout, observer, idle, None)
        .await
}

pub(crate) async fn notify_session_compaction_with_host(
    registry: &Registry,
    session: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
    idle: bool,
    compaction: Option<(crate::CompactionTrigger, Option<serde_json::Value>)>,
) -> crate::Result<()> {
    if idle
        && compaction.is_none()
        && matches!(
            event,
            LifecycleEvent::SessionStart { .. }
                | LifecycleEvent::SessionShutdown { .. }
                | LifecycleEvent::SessionInfoChanged { .. }
        )
    {
        return notify_idle_session_entries(
            registry, session, event, timeout, observer, None, None,
        )
        .await;
    }
    notify_session_callback(
        registry,
        session,
        Some(event),
        timeout,
        observer,
        idle,
        compaction,
    )
    .await
}

pub(crate) async fn notify_mcp_registrations_in_session(
    registry: &Registry,
    session: &mut Session,
    timeout: Duration,
    observer: &mut Observer<'_>,
) -> crate::Result<()> {
    notify_session_callback(registry, session, None, timeout, observer, true, None).await
}

async fn notify_session_callback(
    registry: &Registry,
    session: &mut Session,
    event: Option<LifecycleEvent>,
    timeout: Duration,
    observer: &mut Observer<'_>,
    idle: bool,
    compaction: Option<(crate::CompactionTrigger, Option<serde_json::Value>)>,
) -> crate::Result<()> {
    let states = session.extension_states();
    let (sender, mut incoming) = tokio::sync::mpsc::channel(32);
    let host = std::sync::Arc::new(crate::agent::LifecycleMessageHost {
        usage_scope: None,
        sender,
        idle,
        classifier: registry.classifier.clone(),
        ui: None,
    });
    let mut errors = Vec::new();
    let mut host_error = None;
    let mut collect = |event: Notification<'_>| {
        if let Notification::ExtensionLifecycleError {
            extension,
            event,
            message,
        } = event
        {
            errors.push((extension.to_owned(), event, message.to_owned()));
        }
    };
    {
        let mut include_all = |_: &str| true;
        let future = async {
            match event {
                Some(event) => {
                    notify_inner(
                        registry,
                        event,
                        &states,
                        timeout,
                        (&mut collect, &mut include_all, None, None, None),
                        Some(ActiveHost::Shared(host)),
                        compaction,
                    )
                    .await;
                }
                None => {
                    deliver_mcp_changes(registry, &states, timeout, &mut collect, Some(host)).await
                }
            }
        };
        tokio::pin!(future);
        let live_model = session.live_model.clone();
        loop {
            tokio::select! {
                biased;
                Some((input, reply)) = incoming.recv() => {
                    if let Err(error) = input.acknowledge(session, observer, idle, reply) {
                        host_error.get_or_insert(error);
                    }
                }
                control = crate::LiveModelControl::ready(live_model.as_ref()) => {
                    control.commit_pending(session, observer);
                }
                _ = &mut future => break,
            }
        }
    }
    for (extension, event, message) in &errors {
        observer(Notification::ExtensionLifecycleError {
            extension,
            event,
            message,
        });
    }
    match host_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

type CommittedEntryObserver<'a> = dyn FnMut(&Session, &crate::Record) + Send + 'a;

pub(crate) async fn notify_idle_session_entries(
    registry: &Registry,
    session: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
    limit: Option<usize>,
    on_entry: Option<&mut CommittedEntryObserver<'_>>,
) -> crate::Result<()> {
    notify_entry_hooks(
        registry,
        session,
        event,
        timeout,
        observer,
        limit,
        EntryScope::Owned(on_entry),
    )
    .await
}

// A persistent frontend can still be accepting UI actions during startup.
// Only acquire the journal for an individual request, never across a hook.
enum EntryScope<'a, 'b> {
    Owned(Option<&'a mut CommittedEntryObserver<'b>>),
    Worker {
        interactive: bool,
        open: &'a mut (dyn FnMut(bool) -> crate::Result<Session> + Send),
    },
}

impl EntryScope<'_, '_> {
    fn access<'s>(
        &mut self,
        session: &'s mut Session,
        lease: &'s mut Option<Session>,
        write: bool,
    ) -> crate::Result<&'s mut Session> {
        match self {
            Self::Owned(_) => Ok(session),
            Self::Worker { open, .. } => {
                let current = open(write)?;
                if current.session_id() != session.session_id() || current.host_binding().is_some()
                {
                    return Err(crate::Error::Session(
                        "worker session changed during startup".into(),
                    ));
                }
                Ok(lease.insert(current))
            }
        }
    }
}

/// Deliver a persistent frontend's startup hook. The opener returns a fresh
/// snapshot for reads and an existing, exclusively held journal for writes.
#[doc(hidden)]
pub async fn notify_worker_session_start(
    registry: &Registry,
    snapshot: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
    interactive: bool,
    mut open: impl FnMut(bool) -> crate::Result<Session> + Send,
) -> crate::Result<()> {
    if !matches!(event, LifecycleEvent::SessionStart { .. }) || snapshot.host_binding().is_some() {
        return Err(crate::Error::Session(
            "expected an unmanaged worker session start".into(),
        ));
    }
    notify_entry_hooks(
        registry,
        snapshot,
        event,
        timeout,
        observer,
        None,
        EntryScope::Worker {
            interactive,
            open: &mut open,
        },
    )
    .await
}

async fn notify_entry_hooks(
    registry: &Registry,
    session: &mut Session,
    event: LifecycleEvent,
    timeout: Duration,
    observer: &mut Observer<'_>,
    limit: Option<usize>,
    mut access: EntryScope<'_, '_>,
) -> crate::Result<()> {
    use crate::extension::{SessionEntryHost, SessionEntryRequest, branch_custom_entries};
    let states = session.extension_states();
    let deadline = platform_time::Instant::now() + timeout.min(Duration::from_secs(10));
    let mut errors = Vec::new();
    let mut host_error = None;
    for extension in registry
        .extensions
        .iter()
        .filter(|extension| extension.handles_lifecycle() && extension.handles_session_lifecycle())
        .take(limit.unwrap_or(usize::MAX))
    {
        let (sender, mut messages) = tokio::sync::mpsc::channel(32);
        let (entry_sender, mut entries) = tokio::sync::mpsc::channel(32);
        let cancellation = crate::CancellationToken::new();
        let _lifetime = cancellation.clone().drop_guard();
        let host = std::sync::Arc::new(SessionEntryHost {
            usage_scope: Some(cancellation.clone()),
            messages: match &access {
                EntryScope::Owned(_) => std::sync::Arc::new(crate::agent::LifecycleMessageHost {
                    usage_scope: None,
                    classifier: registry.classifier.clone(),
                    sender,
                    idle: true,
                    ui: None,
                }),
                EntryScope::Worker { interactive, .. } => std::sync::Arc::new(LifecycleUiHost {
                    extension: std::sync::Arc::downgrade(extension),
                    ui: registry.ui.clone().filter(|_| *interactive),
                    classifier: registry.classifier.clone(),
                    cancellation,
                    usage: None,
                }),
            },
            entries: entry_sender,
            asking: None,
        });
        enum Request {
            Entry(SessionEntryRequest),
            Message(
                crate::agent::CallbackWrite,
                tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
            ),
        }
        let result = {
            let registration = (matches!(event, LifecycleEvent::SessionStart { .. })
                && extension.supports_tool_registration_on_start())
            .then(|| crate::extension::RegistrationScope::new(registry, extension.id()))
            .flatten();
            let future = platform_time::timeout_at(
                deadline,
                crate::sdk::scope_extension_callback(host.callback_scope_owner(), async {
                    let host = crate::sdk::scope_callback_host(host);
                    let host = registration.as_ref().map_or_else(
                        || host.clone(),
                        |registration| registration.host(Some(host.clone())),
                    );
                    if let Some(scope) = registry.mcp_callback_scope(extension.as_ref()) {
                        extension
                            .lifecycle_with_mcp_registry(
                                &event,
                                states.get(extension.id()),
                                host,
                                scope.host(),
                            )
                            .await
                    } else {
                        extension
                            .lifecycle_with_host(&event, states.get(extension.id()), host)
                            .await
                    }
                }),
            );
            tokio::pin!(future);
            'callback: loop {
                tokio::select! {
                    biased;
                    result = &mut future => break result,
                    request = async {
                        tokio::select! {
                            Some(entry) = entries.recv() => Request::Entry(entry),
                            Some((message, reply)) = messages.recv() => Request::Message(message, reply),
                            else => std::future::pending().await,
                        }
                    } => match request {
                        Request::Entry(SessionEntryRequest::Append(entry, reply)) => {
                            if reply.is_closed() { continue; }
                            let mut lease = None;
                            let session = match access.access(session, &mut lease, true) {
                                Ok(session) => session,
                                Err(error) => { let _ = reply.send(Err(error.to_string())); continue; }
                            };
                            if let Err(error) = entry.acknowledge(session, reply, |session, record| {
                                if let EntryScope::Owned(Some(on_entry)) = &mut access {
                                    on_entry(session, record);
                                }
                                observer(Notification::Committed(record));
                            }) {
                                host_error.get_or_insert(error);
                            }
                        }
                        Request::Entry(SessionEntryRequest::List(custom_type, mut reply)) => {
                            if reply.is_closed() { continue; }
                            let mut lease = None;
                            let session = match access.access(session, &mut lease, false) {
                                Ok(session) => session,
                                Err(error) => { let _ = reply.send(Err(error.to_string())); continue; }
                            };
                            tokio::select! {
                                biased;
                                result = &mut future => break 'callback result,
                                _ = reply.closed() => {},
                                result = branch_custom_entries(session, custom_type.as_deref()) => { let _ = reply.send(result); }
                            }
                        }
                        Request::Message(input, reply) => {
                            if let Err(error) = input.acknowledge(session, observer, true, reply) {
                                host_error.get_or_insert(error);
                            }
                        }
                    }
                }
            }
        };
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => errors.push((extension.id().to_owned(), error)),
            Err(_) => errors.push((extension.id().to_owned(), "lifecycle hook timed out".into())),
        }
    }
    for (extension, message) in &errors {
        observer(Notification::ExtensionLifecycleError {
            extension,
            event: event.kind(),
            message,
        });
    }
    let change_result = match access {
        EntryScope::Owned(_) => {
            notify_mcp_registrations_in_session(registry, session, timeout, observer).await
        }
        EntryScope::Worker { .. } => {
            deliver_mcp_changes(registry, &states, timeout, observer, None).await;
            Ok(())
        }
    };
    match host_error {
        Some(error) => Err(error),
        None => change_result,
    }
}

type LifecycleObservers<'a, 'observer> = (
    &'a mut Observer<'observer>,
    &'a mut (dyn FnMut(&str) -> bool + Send + 'a),
    Option<&'a std::sync::Arc<dyn crate::ExtensionUi>>,
    Option<&'a std::sync::atomic::AtomicUsize>,
    Option<&'a tokio::sync::mpsc::Sender<UsageRequest>>,
);

async fn notify_inner(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    (observer, include, ui, progress, usage): LifecycleObservers<'_, '_>,
    host: Option<ActiveHost>,
    compaction: Option<(crate::CompactionTrigger, Option<serde_json::Value>)>,
) -> LifecycleNotificationOutcome {
    let outcome = notify_inner_once(
        registry,
        event,
        states,
        timeout,
        (observer, include, ui, progress, usage),
        host.clone(),
        compaction,
    )
    .await;
    let mcp_host = host.map(|host| match host {
        ActiveHost::Shared(host) => host,
        ActiveHost::TurnEnd { host, .. } => host,
        ActiveHost::AgentStart { mcp, .. } => mcp,
    });
    deliver_mcp_changes(registry, states, timeout, observer, mcp_host).await;
    outcome
}

async fn deliver_mcp_changes(
    registry: &Registry,
    states: &ExtensionStates,
    timeout: Duration,
    observer: &mut Observer<'_>,
    host: Option<std::sync::Arc<dyn ToolHost>>,
) {
    let runtime = &registry.mcp_servers;
    let Some(mut delivery) = runtime.begin_delivery() else {
        return;
    };
    let began = platform_time::Instant::now();
    let budget = timeout.min(Duration::from_secs(10));
    // A callback can enqueue new changes while processing a notification.
    // Limit one delivery wave even when the runtime clock is paused.
    for _ in 0..32 {
        let remaining = budget.saturating_sub(began.elapsed());
        if remaining.is_zero() {
            return;
        }
        let Some(change) = delivery.next_change() else {
            return;
        };
        notify_inner_once(
            registry,
            LifecycleEvent::McpServersChange {
                servers: change.servers(),
            },
            states,
            remaining,
            (
                observer,
                &mut |_| true,
                None,
                Some(&change.completed_hooks),
                None,
            ),
            host.clone().map(ActiveHost::Shared),
            None,
        )
        .await;
        delivery.complete_change();
        tokio::task::yield_now().await;
    }
}

async fn notify_inner_once(
    registry: &Registry,
    event: LifecycleEvent,
    states: &ExtensionStates,
    timeout: Duration,
    (observer, include, ui, progress, usage): LifecycleObservers<'_, '_>,
    host: Option<ActiveHost>,
    compaction: Option<(crate::CompactionTrigger, Option<serde_json::Value>)>,
) -> LifecycleNotificationOutcome {
    use std::sync::atomic::Ordering::Relaxed;

    let budget = timeout.min(Duration::from_secs(10));
    let started = platform_time::Instant::now();
    let deadline = started + budget;
    let completed = progress.map_or(0, |progress| progress.load(Relaxed));
    let kind = event.kind();
    let extensions = registry
        .extensions
        .iter()
        .filter(|extension| handles_event(extension.as_ref(), kind));
    let mut outcome = LifecycleNotificationOutcome::Completed;
    for (index, extension) in extensions.enumerate().skip(completed) {
        let result = platform_time::timeout_at(
            deadline,
            crate::sdk::scope_extension_callback(
                match &host {
                    Some(ActiveHost::Shared(host)) => host.callback_scope_owner(),
                    _ => None,
                },
                async {
                    if !include(extension.id()) {
                        return Ok(());
                    }
                    let registration = (matches!(event, LifecycleEvent::SessionStart { .. })
                        && extension.supports_tool_registration_on_start())
                    .then(|| crate::extension::RegistrationScope::new(registry, extension.id()))
                    .flatten();
                    match &host {
                        Some(host) => {
                            let _lifetime;
                            let scoped = match host {
                                ActiveHost::Shared(host) => {
                                    let lifetime = crate::CancellationToken::new();
                                    _lifetime = lifetime.clone().drop_guard();
                                    let host = host
                                        .for_extension(extension.id())
                                        .unwrap_or_else(|| host.clone());
                                    let scoped =
                                        host.with_callback_lifetime(lifetime).unwrap_or(host);
                                    crate::sdk::scope_callback_host(scoped)
                                }
                                ActiveHost::TurnEnd { host, cancellation } => {
                                    let lifetime = crate::CancellationToken::new();
                                    _lifetime = lifetime.clone().drop_guard();
                                    host.for_turn_end(
                                        extension.id(),
                                        lifetime,
                                        cancellation.clone(),
                                        deadline,
                                    )
                                }
                                ActiveHost::AgentStart { scoped: host, .. } => {
                                    let lifetime = host.cancellation.child_token();
                                    _lifetime = lifetime.clone().drop_guard();
                                    host.for_extension(extension.id(), lifetime, started, budget)
                                }
                            };
                            let scoped = registration.as_ref().map_or_else(
                                || scoped.clone(),
                                |registration| registration.host(Some(scoped.clone())),
                            );
                            if let Some((trigger, metadata)) = &compaction {
                                extension
                                    .compaction_lifecycle_with_host(
                                        &event,
                                        *trigger,
                                        metadata.as_ref(),
                                        states.get(extension.id()),
                                        scoped,
                                    )
                                    .await
                            } else if let Some(scope) =
                                registry.mcp_callback_scope(extension.as_ref())
                            {
                                extension
                                    .lifecycle_with_mcp_registry(
                                        &event,
                                        states.get(extension.id()),
                                        scoped,
                                        scope.host(),
                                    )
                                    .await
                            } else {
                                extension
                                    .lifecycle_with_host(&event, states.get(extension.id()), scoped)
                                    .await
                            }
                        }
                        None => {
                            let cancellation = crate::CancellationToken::new();
                            let _lifetime = cancellation.clone().drop_guard();
                            let ui_host = (ui.is_some()
                                || usage.is_some()
                                || (registry.classifier.is_some()
                                    && extension.supports_lifecycle_classification()))
                            .then(|| {
                                std::sync::Arc::new(LifecycleUiHost {
                                    extension: std::sync::Arc::downgrade(extension),
                                    ui: ui.cloned(),
                                    classifier: registry.classifier.clone(),
                                    cancellation,
                                    usage: usage.cloned(),
                                })
                                    as std::sync::Arc<dyn crate::ToolHost>
                            });
                            let ui_host = match &registration {
                                Some(registration) => Some(registration.host(ui_host)),
                                None => ui_host,
                            };
                            if let Some(scope) = registry.mcp_callback_scope(extension.as_ref()) {
                                extension
                                    .lifecycle_with_mcp_registry(
                                        &event,
                                        states.get(extension.id()),
                                        ui_host.unwrap_or_else(|| std::sync::Arc::new(McpOnlyHost)),
                                        scope.host(),
                                    )
                                    .await
                            } else if let Some(ui_host) = ui_host {
                                extension
                                    .lifecycle_with_host(
                                        &event,
                                        states.get(extension.id()),
                                        ui_host,
                                    )
                                    .await
                            } else {
                                extension
                                    .lifecycle(&event, states.get(extension.id()))
                                    .await
                            }
                        }
                    }
                },
            ),
        )
        .await;
        if let Some(progress) = progress {
            progress.store(index + 1, Relaxed);
        }
        let error = match result {
            Ok(Ok(())) => continue,
            Ok(Err(error)) => error,
            Err(_) => {
                outcome = LifecycleNotificationOutcome::TimedOut;
                "lifecycle hook timed out".into()
            }
        };
        observer(Notification::ExtensionLifecycleError {
            extension: extension.id(),
            event: event.kind(),
            message: &error,
        });
    }
    outcome
}

struct McpOnlyHost;

#[async_trait::async_trait]
impl crate::ToolHost for McpOnlyHost {
    fn tools(&self) -> Vec<crate::ToolSpec> {
        Vec::new()
    }

    async fn call(&self, _: &str, _: serde_json::Value) -> crate::Outcome {
        crate::Outcome::Skipped("tool calls are unavailable in this lifecycle callback".into())
    }
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use serde_json::json;

    struct SessionEntryHook(&'static str, std::sync::Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait::async_trait]
    impl crate::Extension for SessionEntryHook {
        fn id(&self) -> &str {
            self.0
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            _: &LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            host: std::sync::Arc<dyn crate::ToolHost>,
        ) -> crate::ExtensionResult<()> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let previous = host.custom_entries(Some("lifecycle")).await?;
            host.append_entry(crate::CustomEntry {
                custom_type: "lifecycle".into(),
                data: Some(json!({"prior":previous.len()})),
            })
            .await?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn session_lifecycle_reads_and_writes_entries_in_extension_order() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let seen = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(SessionEntryHook("first", seen.clone())))
            .unwrap();
        registry
            .register(Arc::new(SessionEntryHook("second", seen.clone())))
            .unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        notify_idle_with_host(
            &registry,
            &mut session,
            LifecycleEvent::SessionStart {
                reason: SessionStartReason::Startup,
                previous_session_file: None,
            },
            Duration::from_secs(2),
            &mut |_| {},
        )
        .await
        .unwrap();
        let entries = crate::extension::branch_custom_entries(&mut session, Some("lifecycle"))
            .await
            .unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 2);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].entry.data, Some(json!({"prior":0})));
        assert_eq!(entries[1].entry.data, Some(json!({"prior":1})));
    }

    #[tokio::test]
    async fn session_lifecycle_continues_after_entry_store_failure() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        struct FailingStore(crate::MemoryStore);
        impl crate::SessionStore for FailingStore {
            fn load(&mut self) -> crate::Result<Vec<crate::Record>> {
                self.0.load()
            }
            fn append(&mut self, record: &crate::Record) -> crate::Result<()> {
                if matches!(record.event, crate::Event::CustomEntry { .. }) {
                    return Err(crate::Error::Session("fixture write failed".into()));
                }
                self.0.append(record)
            }
        }
        let seen = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(SessionEntryHook("first", seen.clone())))
            .unwrap();
        registry
            .register(Arc::new(SessionEntryHook("second", seen.clone())))
            .unwrap();
        let mut session = Session::with_store(FailingStore(crate::MemoryStore::default())).unwrap();
        let result = notify_idle_with_host(
            &registry,
            &mut session,
            LifecycleEvent::SessionShutdown {
                reason: SessionShutdownReason::Quit,
                target_session_file: None,
            },
            Duration::from_secs(2),
            &mut |_| {},
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("fixture write failed")
        );
        assert_eq!(seen.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn session_shutdown_runs_after_startup_entry_failure() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };
        struct FailingStore(crate::MemoryStore);
        impl crate::SessionStore for FailingStore {
            fn load(&mut self) -> crate::Result<Vec<crate::Record>> {
                self.0.load()
            }
            fn append(&mut self, record: &crate::Record) -> crate::Result<()> {
                if matches!(record.event, crate::Event::CustomEntry { .. }) {
                    return Err(crate::Error::Session("startup write failed".into()));
                }
                self.0.append(record)
            }
        }
        struct Cleanup(Arc<AtomicBool>, Arc<AtomicBool>);
        #[async_trait::async_trait]
        impl crate::Extension for Cleanup {
            fn id(&self) -> &str {
                "cleanup"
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
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<()> {
                if matches!(event, LifecycleEvent::SessionShutdown { .. }) {
                    self.0.store(true, Ordering::SeqCst);
                }
                Ok(())
            }
            async fn shutdown(&self) -> crate::ExtensionResult<()> {
                self.1.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
        let shutdown = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(SessionEntryHook(
                "writer",
                Arc::new(AtomicUsize::new(0)),
            )))
            .unwrap();
        registry
            .register(Arc::new(Cleanup(shutdown.clone(), closed.clone())))
            .unwrap();
        let mut session = Session::with_store(FailingStore(crate::MemoryStore::default())).unwrap();
        let start = notify_idle_with_host(
            &registry,
            &mut session,
            LifecycleEvent::SessionStart {
                reason: SessionStartReason::Startup,
                previous_session_file: None,
            },
            Duration::from_secs(2),
            &mut |_| {},
        )
        .await;
        assert!(
            start
                .unwrap_err()
                .to_string()
                .contains("startup write failed")
        );
        let _ = notify_idle_with_host(
            &registry,
            &mut session,
            LifecycleEvent::SessionShutdown {
                reason: SessionShutdownReason::Quit,
                target_session_file: None,
            },
            Duration::from_secs(2),
            &mut |_| {},
        )
        .await;
        registry.shutdown().await.unwrap();
        assert!(shutdown.load(Ordering::SeqCst));
        assert!(closed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn detailed_compaction_callback_receives_trigger_and_committed_metadata() {
        use std::sync::{Arc, Mutex};
        struct Hook(Arc<Mutex<Option<serde_json::Value>>>);
        #[async_trait::async_trait]
        impl crate::Extension for Hook {
            fn id(&self) -> &str {
                "detailed-compaction"
            }
            fn handles_lifecycle(&self) -> bool {
                true
            }
            fn handles_session_lifecycle(&self) -> bool {
                true
            }
            async fn compaction_lifecycle_with_host(
                &self,
                _: &LifecycleEvent,
                trigger: crate::CompactionTrigger,
                metadata: Option<&serde_json::Value>,
                _: Option<&crate::ExtensionState>,
                _: Arc<dyn crate::ToolHost>,
            ) -> crate::ExtensionResult<()> {
                *self.0.lock().unwrap() = Some(json!({"trigger":trigger,"metadata":metadata}));
                Ok(())
            }
        }
        let seen = Arc::new(Mutex::new(None));
        let mut registry = Registry::default();
        registry.register(Arc::new(Hook(seen.clone()))).unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let metadata = json!({"details":{"source":"hook"}});
        let record = session
            .append_with_record_metadata(
                crate::Event::Compacted {
                    summary: "summary".into(),
                    system_prompt: None,
                    retain_from: None,
                    tokens_before: None,
                    states: Default::default(),
                    usage: None,
                    usage_metadata: None,
                },
                metadata.clone(),
            )
            .unwrap()
            .clone();
        notify_session_compaction_with_host(
            &registry,
            &mut session,
            LifecycleEvent::SessionCompact {
                compaction_entry: Box::new(record),
                from_extension: true,
                reason: CompactionReason::Threshold,
                will_retry: true,
            },
            Duration::from_secs(1),
            &mut |_| {},
            true,
            Some((crate::CompactionTrigger::Overflow, Some(metadata.clone()))),
        )
        .await
        .unwrap();
        assert_eq!(
            *seen.lock().unwrap(),
            Some(json!({"trigger":"overflow","metadata":metadata}))
        );
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    #[tokio::test]
    async fn terminal_snapshot_lifecycle_ui_expires_after_the_callback() {
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct Ui(Mutex<usize>);
        #[async_trait::async_trait]
        impl crate::ExtensionUi for Ui {
            async fn request(
                &self,
                request: crate::UiRequest,
                _: crate::CancellationToken,
            ) -> crate::ExtensionResult<crate::UiResponse> {
                *self.0.lock().unwrap() += 1;
                match request {
                    crate::UiRequest::SetHeader { .. } => Ok(crate::UiResponse::Cancelled),
                    crate::UiRequest::GetAllThemes => Ok(crate::UiResponse::Themes(vec![])),
                    _ => panic!("unexpected lifecycle UI request"),
                }
            }
        }

        #[derive(Default)]
        struct Extension(Mutex<Option<Arc<dyn ToolHost>>>);
        #[async_trait::async_trait]
        impl crate::Extension for Extension {
            fn id(&self) -> &str {
                "presentation"
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            fn handles_session_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle_with_host(
                &self,
                _: &LifecycleEvent,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> crate::ExtensionResult<()> {
                assert!(host.has_ui());
                assert!(host.tools().is_empty());
                assert!(!host.supports_custom_entries());
                host.ui(crate::UiRequest::SetHeader { lines: None }).await?;
                assert_eq!(
                    host.ui(crate::UiRequest::GetAllThemes).await?,
                    crate::UiResponse::Themes(vec![])
                );
                assert!(
                    host.ui(crate::UiRequest::Confirm {
                        title: "Blocked prompt".into(),
                        message: "Lifecycle presentation cannot wait for input.".into(),
                        timeout: None,
                    })
                    .await
                    .is_err()
                );
                *self.0.lock().unwrap() = Some(host);
                Ok(())
            }
        }

        let ui = Arc::new(Ui::default());
        let extension = Arc::new(Extension::default());
        let mut registry = Registry::default();
        registry.set_ui(ui.clone());
        registry.register(extension.clone()).unwrap();
        notify_filtered_with_ui(
            &registry,
            LifecycleEvent::SessionStart {
                reason: SessionStartReason::Startup,
                previous_session_file: None,
            },
            &ExtensionStates::default(),
            Duration::from_secs(1),
            &mut |_| panic!("lifecycle callback failed"),
            |_| true,
        )
        .await;
        let host = extension.0.lock().unwrap().take().unwrap();
        assert!(!host.has_ui());
        assert!(
            host.ui(crate::UiRequest::SetHeader { lines: None })
                .await
                .is_err()
        );
        assert_eq!(*ui.0.lock().unwrap(), 2);
    }

    #[test]
    fn transition_and_lifecycle_fields_use_pi_names() {
        let fork = BeforeSessionTransition::Fork {
            entry_id: 42,
            position: ForkPosition::Before,
        };
        assert_eq!(
            serde_json::to_value(&fork).unwrap(),
            json!({"type":"session_before_fork","entryId":42,"position":"before"})
        );
        assert!(
            serde_json::from_value::<BeforeSessionTransition>(
                json!({"type":"session_before_fork","entry_id":42,"position":"before"})
            )
            .is_ok()
        );
        let start = LifecycleEvent::SessionStart {
            reason: SessionStartReason::Resume,
            previous_session_file: Some("previous.jsonl".into()),
        };
        let value = serde_json::to_value(&start).unwrap();
        assert_eq!(value["previousSessionFile"], "previous.jsonl");
        assert!(value.get("previous_session_file").is_none());
        let tree = LifecycleEvent::SessionTree {
            new_leaf_id: 4,
            old_leaf_id: 2,
            summary_entry: None,
            from_extension: Some(true),
        };
        let value = serde_json::to_value(&tree).unwrap();
        assert_eq!(value["newLeafId"], 4);
        assert_eq!(value["oldLeafId"], 2);
        assert_eq!(value["fromExtension"], true);
        assert!(value.get("summary_entry").is_none());
    }

    #[test]
    fn tree_summary_details_distinguish_explicit_null_from_omission() {
        for details in [
            None,
            Some(serde_json::Value::Null),
            Some(json!({"files": []})),
        ] {
            let mut summary = json!({"summary": "Saved summary", "usage": null});
            if let Some(details) = &details {
                summary["details"] = details.clone();
            }
            let decision: TreeDecision =
                serde_json::from_value(json!({"summary": summary})).unwrap();
            assert_eq!(decision.summary.as_ref().unwrap().details, details);
            assert_eq!(serde_json::to_value(decision).unwrap()["summary"], summary);
        }
    }

    #[test]
    fn tree_decisions_accept_pi_and_previous_native_field_names() {
        for value in [
            json!({"customInstructions":"custom","replaceInstructions":true}),
            json!({"custom_instructions":"custom","replace_instructions":true}),
        ] {
            let decision: TreeDecision = serde_json::from_value(value).unwrap();
            assert_eq!(decision.custom_instructions.as_deref(), Some("custom"));
            assert_eq!(decision.replace_instructions, Some(true));
            let encoded = serde_json::to_value(decision).unwrap();
            assert_eq!(encoded["customInstructions"], "custom");
            assert_eq!(encoded["replaceInstructions"], true);
        }
        let preparation = TreePreparation {
            target_id: 3,
            old_leaf_id: 5,
            common_ancestor_id: Some(2),
            entries_to_summarize: Vec::new(),
            user_wants_summary: true,
            custom_instructions: Some("custom".into()),
            replace_instructions: false,
            label: None,
        };
        let encoded = serde_json::to_value(preparation).unwrap();
        assert_eq!(encoded["targetId"], 3);
        assert_eq!(encoded["oldLeafId"], 5);
        assert_eq!(encoded["commonAncestorId"], 2);
        assert_eq!(encoded["userWantsSummary"], true);
        assert_eq!(encoded["customInstructions"], "custom");
        assert!(encoded.get("target_id").is_none());
    }
}
