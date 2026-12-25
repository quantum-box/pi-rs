//! Persistent native frontend worker. Idle workers release the journal between requests.
use std::collections::{HashMap, HashSet};
use std::io::BufRead;
use std::path::PathBuf;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use pi_rs::{
    AgentInput, CancellationToken, Compaction, Error, InputKind, LifecycleEvent, QueueMode,
    QueuedMessage, Result, Session, SessionShutdownReason, SessionStartReason,
};
use pi_rs_workbench::coding::{CodingTools, UserShellExecution};
use pi_rs_workbench::image_profile::{ImageResizeProfile, normalize_content};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use super::{
    Cli, observe, operation_models::LlamaCachePolicy, output, rpc_messages::MetadataSource, runtime,
};

mod queue;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum AutocompleteSuggestionFiles {
    Attachment,
    Path,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum TranscriptMarkdownKind {
    User,
    Assistant,
    AssistantThinking,
    Custom,
}

impl TranscriptMarkdownKind {
    fn normal(self) -> Option<pi_rs::MarkdownMessageType> {
        match self {
            Self::User => Some(pi_rs::MarkdownMessageType::User),
            Self::Assistant => Some(pi_rs::MarkdownMessageType::Assistant),
            Self::AssistantThinking => Some(pi_rs::MarkdownMessageType::AssistantThinking),
            Self::Custom => None,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TranscriptMarkdownContext {
    pub(super) message_type: TranscriptMarkdownKind,
    pub(super) is_streaming: bool,
    pub(super) available_width: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) message_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) timestamp: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Request {
    #[serde(skip)]
    TriggerCustom {
        run_id: Uuid,
    },
    Configure {
        model: String,
        #[serde(default)]
        relay_model_override: Option<super::model_profiles::RelayModelOverride>,
        thinking: Option<String>,
        #[serde(default)]
        reported_thinking: bool,
        #[serde(default)]
        reported_reasoning: Option<bool>,
        session: PathBuf,
    },
    SelectLiveModel(LiveModelRequest),
    CacheWarmingChanged,
    TransportChanged,
    RenderChrome {
        id: Uuid,
        renderer: Uuid,
        context: super::extension_ui::ChromeRenderContext,
    },
    RenderTool {
        id: Uuid,
        operation: Uuid,
        records: ToolRenderRecords,
        options: ToolRenderOptions,
        #[serde(default)]
        partial: Option<pi_rs::ToolRenderResult>,
    },
    RenderToolPreview {
        id: Uuid,
        tool_name: String,
        tool_call_id: String,
        args: serde_json::Value,
        options: ToolRenderOptions,
    },
    #[serde(alias = "edit_preview_presented")]
    EditPreviewReady {
        operation_id: Uuid,
    },
    HttpIdleTimeoutChanged,
    RenderTranscriptExtension {
        id: Uuid,
        record_id: u64,
        options: pi_rs::CustomMessageRenderOptions,
    },
    Autocomplete {
        id: Uuid,
        providers: Vec<pi_rs::AutocompleteCallback>,
        call: pi_rs::AutocompleteCall,
        fallback: Option<pi_rs::AutocompleteReply>,
        #[serde(default)]
        fallback_files: Option<AutocompleteSuggestionFiles>,
    },
    AutocompleteFallback {
        id: Uuid,
        query: Uuid,
        reply: Option<pi_rs::AutocompleteReply>,
        #[serde(default)]
        files: Option<AutocompleteSuggestionFiles>,
    },
    CancelAutocomplete {
        id: Uuid,
    },
    TransformTranscriptMarkdown {
        id: Uuid,
        markdown: String,
        context: TranscriptMarkdownContext,
    },
    CheckSessionTransition {
        id: Uuid,
        event: pi_rs::BeforeSessionTransition,
        /// The host serves UI requests while it waits for the answer.
        #[serde(default)]
        dialogs: bool,
    },
    SessionInfoChanged {
        session: PathBuf,
        name: Option<String>,
    },
    SelectionChanged {
        id: Uuid,
        session: PathBuf,
        event: LifecycleEvent,
    },
    Prompt {
        content: Option<String>,
        #[serde(default)]
        queued_only: bool,
        #[serde(default)]
        require_command: bool,
        #[serde(default, rename = "_terminal_command_probe")]
        command_probe: Option<String>,
        /// Typed on the owner's phone.
        #[serde(default)]
        remote: bool,
        #[serde(default)]
        images: Vec<pi_rs::ImageContent>,
        #[serde(default)]
        rpc: bool,
        id: Option<serde_json::Value>,
        #[serde(default, rename = "_rpc_operation")]
        rpc_operation: Option<u64>,
        #[serde(skip)]
        preflight: Option<Arc<RpcPromptPreflight>>,
    },
    Extension {
        extension_id: String,
        command: String,
        arguments: String,
    },
    Compact {
        summary: Option<String>,
        keep_turns: usize,
        instructions: Option<String>,
        #[serde(default)]
        use_token_settings: bool,
        #[serde(default)]
        rpc: bool,
        id: Option<serde_json::Value>,
        #[serde(default, rename = "_rpc_operation")]
        rpc_operation: Option<u64>,
    },
    BranchSummary {
        selected: u64,
        instructions: Option<String>,
        reserve_tokens: u64,
        summarize: bool,
    },
    Steer {
        content: String,
        #[serde(default)]
        remote: bool,
        #[serde(default)]
        images: Vec<pi_rs::ImageContent>,
    },
    Followup {
        content: String,
        #[serde(default)]
        images: Vec<pi_rs::ImageContent>,
    },
    ActivePrompt {
        run: super::process::RpcModelRun,
        content: String,
        kind: Option<InputKind>,
        id: Option<serde_json::Value>,
    },
    QueueInput {
        message: QueuedMessage,
        command: String,
        id: Option<serde_json::Value>,
        #[serde(rename = "_rpc_prompt_operation")]
        prompt_operation: Option<u64>,
        #[serde(skip)]
        preflight: Option<Arc<RpcPromptPreflight>>,
    },
    Review {
        child: PathBuf,
        from_record: Option<u64>,
        resume: bool,
        task: String,
    },
    McpStatus {
        #[serde(default)]
        inspect: bool,
    },
    Bash {
        command: String,
        #[serde(default)]
        exclude_from_context: bool,
        request_id: Option<serde_json::Value>,
    },
    AbortBash,
    ExtensionUiThemeClaim {
        id: Uuid,
    },
    ExtensionUiResponse {
        id: Uuid,
        value: pi_rs::UiResponse,
    },
    ClearQueue(queue::ClearQueue),
    #[serde(skip)]
    IdleClearQueue {
        id: Option<serde_json::Value>,
        ready: oneshot::Receiver<oneshot::Sender<()>>,
    },
    #[serde(skip)]
    WaitForQueueClear {
        ready: oneshot::Receiver<()>,
    },
    SetSessionName {
        name: String,
        id: Option<serde_json::Value>,
    },
    SetSessionLabel {
        target: u64,
        label: Option<String>,
        id: Option<serde_json::Value>,
    },
    SetQueueMode {
        kind: InputKind,
        mode: QueueMode,
        id: Option<serde_json::Value>,
    },
    SetAutoCompaction {
        enabled: bool,
        id: Option<serde_json::Value>,
    },
    SetAutoRetry {
        enabled: bool,
        id: Option<serde_json::Value>,
    },
    AbortRetry {
        id: Option<serde_json::Value>,
    },
    GetCommands {
        id: Option<serde_json::Value>,
    },
    GetShareContext {
        id: Option<serde_json::Value>,
        session: PathBuf,
    },
    ReadSession {
        request: serde_json::Value,
        path: PathBuf,
        context_window: Option<u32>,
        state: serde_json::Value,
    },
    Cancel,
    CancelRpc {
        operation: u64,
    },
    StopPromptPreparation,
    Shutdown {
        #[serde(default)]
        force: bool,
        reason: Option<SessionShutdownReason>,
        target_session_file: Option<PathBuf>,
    },
}
impl Request {
    fn queued_prompt() -> Self {
        Self::Prompt {
            content: None,
            queued_only: true,
            require_command: false,
            command_probe: None,
            remote: false,
            images: Vec::new(),
            rpc: false,
            id: None,
            rpc_operation: None,
            preflight: None,
        }
    }

    fn rpc_operation(&self) -> Option<u64> {
        match self {
            Self::Prompt { rpc_operation, .. } | Self::Compact { rpc_operation, .. } => {
                *rpc_operation
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ToolRenderRecords {
    pub invocation: u64,
    pub started: Option<u64>,
    pub result: Option<u64>,
    #[serde(default)]
    pub progress: u64,
    #[serde(default)]
    pub authorized_edit: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ToolRenderOptions {
    pub expanded: bool,
    pub show_images: bool,
    pub output_pad: usize,
    pub expand_key: Option<String>,
    pub width: Option<usize>,
}

impl ToolRenderOptions {
    fn apply(self, context: &mut pi_rs::ToolRenderContext) {
        context.expanded = self.expanded;
        context.show_images = self.show_images;
        context.output_pad = self.output_pad;
        context.expand_key = self.expand_key;
        context.width = self.width;
    }
}

struct ReaderControls {
    rpc_commands: Arc<queue::RpcCommands>,
    stop: CancellationToken,
    shutdown_prompt: CancellationToken,
    snapshot: Arc<Mutex<SessionSnapshot>>,
    render_transcript: bool,
    auto_compaction: pi_rs::AutoCompactionControl,
    retry: pi_rs::RetryControl,
    command_catalog: Arc<Mutex<serde_json::Value>>,
    resources: Arc<Mutex<super::resources::Resources>>,
    resources_ready: tokio::sync::watch::Receiver<bool>,
    share_ready: tokio::sync::watch::Receiver<bool>,
    registry: pi_rs::Registry,
    render_registry: Arc<Mutex<pi_rs::Registry>>,
    lifecycle_timeout: std::time::Duration,
    rpc_selection_hooks: Option<RpcSelectionHooks>,
    rpc_phase: Option<Arc<super::process::RpcPhase>>,
    trace: bool,
    terminal_managed: bool,
    edit_preview: Option<Arc<runtime::EditPreviewState>>,
    shell: ShellRunner,
}

#[derive(Deserialize)]
struct LiveModelRequest {
    id: Uuid,
    provider: String,
    model: String,
    thinking: Option<String>,
    reported_reasoning: Option<bool>,
    reported_thinking: bool,
    relay_model_override: Option<super::model_profiles::RelayModelOverride>,
    // An omitted field keeps the worker's snapshot. Null restores the bundled catalog.
    #[serde(default, deserialize_with = "deserialize_openrouter_catalog")]
    openrouter_catalog: Option<Value>,
}

fn deserialize_openrouter_catalog<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

// The live request can move to a relay alias after this run has started.
// Reconstruct the matching profile from the journal notification so that a
// newer staged selection cannot change the settings for this request.
fn live_tool_profile(
    initial: &Cli,
    selected: &pi_rs::ObservedLiveModel,
) -> Option<Box<Cli>> {
    if selected.recorded_model.is_none() && initial.model_profiles.relay_model_override.is_none() {
        return None;
    }
    let mut args = Box::new(initial.clone());
    args.model_profiles.relay_model_override = selected.recorded_model.as_deref().and_then(|id| {
        let provider = initial.model_profiles.provider(&selected.provider)?;
        initial.relay_model_override(&provider, id, &selected.model)
    });
    Some(args)
}

pub(super) fn terminal_live_model_request(id: Uuid, selected: &Cli) -> Value {
    json!({
        "type": "select_live_model",
        "id": id,
        "provider": selected.provider.id(),
        "model": selected.model,
        "thinking": selected.thinking,
        "reported_thinking": super::thinking::reported(selected).is_some(),
        "reported_reasoning": super::thinking::adopted_reasoning(selected),
        "relay_model_override": selected.model_profiles.relay_model_override,
        "openrouter_catalog": selected.model_profiles.openrouter_snapshot(),
    })
}

type AdoptedModel = (Cli, super::image_policy::WorkbenchModel, bool);

struct LiveModelRun {
    mcp_catalog: Option<Arc<super::runtime::LiveMcpCatalog>>,
    id: Uuid,
    session_id: Uuid,
    args: Arc<Cli>,
    control: pi_rs::LiveModelControl,
    chat_operations: Option<Arc<super::operation_models::Operations>>,
    // An applied selection can explicitly have no resize profile.
    applied_image_profile: Arc<Mutex<Option<Option<ImageResizeProfile>>>>,
    rpc_adopted: Option<Arc<Mutex<Option<AdoptedModel>>>>,
    latest: Option<(
        Arc<pi_rs::LiveModelSelection>,
        super::image_policy::WorkbenchModel,
        bool,
    )>,
}

impl LiveModelRun {
    fn new(
        args: &Cli,
        rpc: bool,
        session_id: Uuid,
        runtime: Option<&runtime::Runtime>,
    ) -> Self {
        Self {
            mcp_catalog: runtime.and_then(|runtime| runtime.provider.mcp_catalog.clone()),
            id: Uuid::new_v4(),
            session_id,
            args: Arc::new(args.clone()),
            control: pi_rs::LiveModelControl::default(),
            chat_operations: runtime
                .filter(|_| !rpc)
                .and_then(runtime::Runtime::model_operations)
                .cloned()
                .map(Arc::new),
            applied_image_profile: Default::default(),
            rpc_adopted: rpc.then(|| Arc::new(Mutex::new(None))),
            latest: None,
        }
    }

    fn stage_selection(
        &mut self,
        args: Cli,
        selection: Arc<pi_rs::LiveModelSelection>,
        adapter: super::image_policy::WorkbenchModel,
        reported_thinking: bool,
    ) {
        let args = Arc::new(args);
        let image_profile = args.model_image_resize();
        let applied = self.applied_image_profile.clone();
        let chat_operations = self.chat_operations.clone();
        let applied_args = args.clone();
        // Publish the settings captured by this selection only after the
        // journal owner applies it, even when its model ID has not changed.
        self.control.select_for_model_on_apply(
            selection.clone(),
            args.saved_relay_model().map(str::to_owned),
            move || {
                *applied.lock().expect("live image profile") = Some(image_profile);
                if let Some(operations) = &chat_operations {
                    operations.update_chat_model(
                        &applied_args,
                        &applied_args.provider,
                        &applied_args.model,
                    );
                }
            },
        );
        self.latest = Some((selection, adapter, reported_thinking));
        self.args = args;
    }
}

struct RpcPromptPreflight {
    operation: Option<u64>,
    handled: AtomicBool,
    completed_run: AtomicBool,
}

impl RpcPromptPreflight {
    fn new(operation: Option<u64>) -> Self {
        Self {
            operation,
            handled: AtomicBool::new(false),
            completed_run: AtomicBool::new(false),
        }
    }
}

struct RpcQueuedPrompt {
    preflight: Arc<RpcPromptPreflight>,
    id: Option<serde_json::Value>,
    idle_when_prepared: bool,
}

#[derive(Default)]
struct ControlState {
    live_model: Option<LiveModelRun>,
    token: Option<CancellationToken>,
    rpc_prompt_preparing: bool,
    // Kept until the journal owner takes or acknowledges the matching Enqueue.
    rpc_queued_prompts: HashMap<Uuid, RpcQueuedPrompt>,
    rpc_prompt_preflight: Option<Arc<RpcPromptPreflight>>,
    agent_input_scope: Option<CancellationToken>,
    input_image_profile: Option<ImageResizeProfile>,
    queued: usize,
    pending_cancel: bool,
    pending_rpc_cancels: std::collections::HashSet<u64>,
    queued_rpc_operations: std::collections::HashSet<u64>,
    rpc_operation: Option<u64>,
    model_run: Option<ActiveModelRun>,
    shell: Option<CancellationToken>,
    shutdown: Option<(SessionShutdownReason, Option<PathBuf>)>,
    force_shutdown: bool,
}

#[derive(Clone)]
struct ActiveModelRun {
    generation: u64,
    id: Uuid,
    scope: pi_rs::ActiveExtensionCommandScope,
}

impl ControlState {
    fn queued_image_profile(&self) -> Option<ImageResizeProfile> {
        self.live_model
            .as_ref()
            .and_then(|run| {
                *run.applied_image_profile
                    .lock()
                    .expect("live image profile")
            })
            .unwrap_or(self.input_image_profile)
    }

    fn rpc_model_run(&self, generation: u64) -> Option<&ActiveModelRun> {
        self.model_run
            .as_ref()
            .filter(|run| generation != 0 && run.generation == generation)
    }

    fn interactive_model_run(&self) -> Option<&ActiveModelRun> {
        self.model_run
            .as_ref()
            .filter(|run| run.generation == 0 && self.agent_input_scope.is_some())
    }

    fn command_run_is_active(&self, run: &ActiveModelRun) -> bool {
        let current = if run.generation == 0 {
            self.interactive_model_run()
        } else {
            self.rpc_model_run(run.generation)
        };
        current.is_some_and(|current| current.id == run.id)
    }

    fn begin_model_run(
        &mut self,
        phase: Option<&super::process::RpcPhase>,
        id: Uuid,
        scope: pi_rs::ActiveExtensionCommandScope,
    ) {
        self.model_run = Some(ActiveModelRun {
            generation: phase.map_or(0, super::process::RpcPhase::begin_model_run),
            id,
            scope,
        });
    }

    fn end_model_run(&mut self, id: Uuid, phase: Option<&super::process::RpcPhase>) {
        if self.model_run.as_ref().is_some_and(|run| run.id == id) {
            self.clear_model_run(phase);
        }
    }

    fn clear_model_run(&mut self, phase: Option<&super::process::RpcPhase>) {
        self.model_run = None;
        self.set_agent_input_active(false);
        if let Some(phase) = phase {
            phase.clear_model_run();
        }
    }

    fn set_agent_input_active(&mut self, active: bool) {
        if active {
            if self.agent_input_scope.is_none() {
                self.agent_input_scope = self.token.as_ref().map(CancellationToken::child_token);
            }
        } else if let Some(scope) = self.agent_input_scope.take() {
            scope.cancel();
        }
    }

    fn cancel_rpc(&mut self, operation: u64, phase: Option<u64>) {
        if self.rpc_operation == Some(operation) {
            if let Some(cancel) = &self.token {
                cancel.cancel();
            }
        } else if self.queued_rpc_operations.contains(&operation)
            || (self.token.is_none() && self.queued > 0 && phase == Some(operation))
        {
            self.pending_rpc_cancels.insert(operation);
        }
    }
}

pub(super) async fn resize_extension_images(
    text: &mut String,
    images: &mut Vec<pi_rs::ImageContent>,
    profile: Option<ImageResizeProfile>,
    auto_resize: bool,
) -> Result<()> {
    if auto_resize && !images.is_empty() {
        let profile = profile.unwrap_or_default();
        let originals = std::mem::take(images);
        let (prepared, hints) = tokio::task::spawn_blocking(move || {
            let mut prepared = Vec::with_capacity(originals.len());
            let mut hints = Vec::new();
            for image in originals {
                match normalize_content(image, profile) {
                    Ok(image) => prepared.push(image),
                    Err(error) => hints.push(format!("[Image omitted: {error}]")),
                }
            }
            (prepared, hints)
        })
        .await
        .map_err(|error| Error::Config(format!("image preparation failed: {error}")))?;
        *images = prepared;
        if !hints.is_empty() {
            text.push_str("\n\n");
            text.push_str(&hints.join("\n"));
        }
    }
    Ok(())
}

struct SessionSnapshot {
    records: Vec<pi_rs::Record>,
    input_usage: Option<queue::InputUsageWatch>,
    record_metadata: std::collections::BTreeMap<u64, serde_json::Value>,
    verified_metadata: std::collections::BTreeMap<u64, serde_json::Value>,
    share_records: Vec<Arc<pi_rs::Record>>,
    revision: u64,
    entries: Option<super::rpc_entries::Cursor>,
    replay: pi_rs::pi_import::StreamVerifier,
    deferred_from: Option<usize>,
    deferred_until: Option<u64>,
    projection_error: Option<String>,
    #[cfg(test)]
    validation_attempts: usize,
    share_base: Option<Arc<super::sessions::ShareContext>>,
    share_pending: bool,
}

impl SessionSnapshot {
    fn session_id(&self) -> Uuid {
        match self.records[0].event {
            pi_rs::Event::Created { session_id } => session_id,
            _ => unreachable!("sessions always start with a creation record"),
        }
    }

    fn new(records: Vec<pi_rs::Record>, emit_entries: bool) -> Self {
        let mut entries = emit_entries.then(super::rpc_entries::Cursor::default);
        let mut replay = pi_rs::pi_import::StreamVerifier::new();
        if let Some(cursor) = &mut entries {
            match replay.advance(&records, &Default::default(), false) {
                Ok(None) => cursor.set_verified_counts(replay.counts()),
                _ => cursor.invalidate(),
            }
            let _ = replay.take_new_counts();
            cursor.advance(&records, None);
        }
        let share_records = records.iter().cloned().map(Arc::new).collect();
        Self {
            records,
            input_usage: None,
            record_metadata: Default::default(),
            verified_metadata: Default::default(),
            share_records,
            revision: 0,
            entries,
            replay,
            deferred_from: None,
            deferred_until: None,
            projection_error: None,
            #[cfg(test)]
            validation_attempts: 0,
            share_base: None,
            share_pending: false,
        }
    }

    fn transcript_render_record(
        &self,
        record_id: u64,
        messages: &pi_rs::CustomMessageRenderers,
        entries: &pi_rs::CustomEntryRenderers,
    ) -> Option<TranscriptRenderRecord> {
        let index = self
            .records
            .binary_search_by_key(&record_id, |record| record.id)
            .ok()?;
        let record = &self.records[index];
        match &record.event {
            pi_rs::Event::CustomMessage { message }
            | pi_rs::Event::CustomMessageDelivered { message, .. }
                if message.display && messages.contains(&message.custom_type) =>
            {
                Some(TranscriptRenderRecord::Message {
                    message: message.clone(),
                    timestamp: record.timestamp.clone(),
                })
            }
            pi_rs::Event::CustomEntry { entry } if entries.contains(&entry.custom_type) => {
                Some(TranscriptRenderRecord::Entry(pi_rs::CustomEntryRecord {
                    id: record_id,
                    entry: entry.clone(),
                }))
            }
            _ => None,
        }
    }

    fn tool_render_records(&self, records: ToolRenderRecords) -> [Option<Arc<pi_rs::Record>>; 3] {
        let get = |id| {
            self.share_records
                .binary_search_by_key(&id, |record| record.id)
                .ok()
                .map(|index| self.share_records[index].clone())
        };
        [
            get(records.invocation),
            records.started.and_then(get),
            records.result.and_then(get),
        ]
    }

    fn tool_render_invocation(
        operation: Uuid,
        record: &pi_rs::Record,
    ) -> Option<&pi_rs::Invocation> {
        match &record.event {
            pi_rs::Event::Assistant { invocations, .. } => invocations
                .iter()
                .find(|call| call.operation_id == operation),
            pi_rs::Event::ToolPlanned { invocation, .. }
                if invocation.operation_id == operation =>
            {
                Some(invocation)
            }
            _ => None,
        }
    }

    fn authorized_edit_render_shell(
        operation: Uuid,
        invocation: Option<&pi_rs::Record>,
        shell: Option<pi_rs::ToolRenderShell>,
    ) -> Option<pi_rs::RenderedTool> {
        let shell = shell?;
        let invocation = Self::tool_render_invocation(operation, invocation?)?;
        (invocation.call.name == "edit").then_some(pi_rs::RenderedTool {
            shell,
            ..Default::default()
        })
    }

    fn tool_render_context(
        operation: Uuid,
        [invocation, started, result]: [Option<Arc<pi_rs::Record>>; 3],
        options: ToolRenderOptions,
        cwd: &std::path::Path,
        authorized_edit: Option<serde_json::Value>,
    ) -> Option<pi_rs::ToolRenderContext> {
        let invocation = Self::tool_render_invocation(operation, invocation.as_deref()?)?;
        let args = authorized_edit
            .filter(|_| invocation.call.name == "edit")
            .unwrap_or_else(|| {
                pi_rs::parse_tool_arguments(&invocation.call.arguments)
                    .unwrap_or_else(|_| json!({}))
            });
        let mut context =
            pi_rs::ToolRenderContext::new(&invocation.call.name, &invocation.call.id, args, cwd);
        let started = started.as_deref().filter(|record| {
            matches!(&record.event, pi_rs::Event::ToolStarted { operation_id, .. } if *operation_id == operation)
        });
        let timestamp = |record: &pi_rs::Record| {
            chrono::DateTime::parse_from_rfc3339(record.timestamp.as_deref()?).ok()
        };
        context.execution_started = started.is_some();
        context.args_complete = true;
        options.apply(&mut context);
        if let Some(record) = result.as_deref() {
            let outcome = match &record.event {
                pi_rs::Event::ToolFinished {
                    operation_id,
                    outcome,
                    ..
                }
                | pi_rs::Event::ToolReconciled {
                    operation_id,
                    outcome,
                } if *operation_id == operation => outcome,
                _ => return None,
            };
            let mut result = super::rpc_events::tool_event_result_value(
                &outcome.tool_content(),
                Some(outcome),
                Some(outcome.is_structured()),
            );
            let duration_ms =
                started
                    .and_then(timestamp)
                    .zip(timestamp(record))
                    .and_then(|(start, end)| {
                        u64::try_from(end.signed_duration_since(start).num_milliseconds()).ok()
                    });
            context.result = Some(pi_rs::ToolRenderResult {
                content: result["content"].take(),
                details: result
                    .as_object_mut()
                    .and_then(|result| result.remove("details")),
                is_partial: false,
                is_error: outcome.is_error(),
                duration_ms,
            });
        }
        Some(context)
    }

    fn from_session(session: &Session, emit_entries: bool) -> Self {
        let mut snapshot = Self::new(session.records().to_vec(), false);
        snapshot.record_metadata = session
            .records()
            .iter()
            .filter_map(|record| {
                session
                    .record_metadata(record.id)
                    .map(|metadata| (record.id, metadata.clone()))
            })
            .collect();
        snapshot.verified_metadata = snapshot.record_metadata.clone();
        if emit_entries {
            let mut cursor = super::rpc_entries::Cursor::default();
            snapshot.replay = pi_rs::pi_import::StreamVerifier::new();
            match session.validated_pi_conversion_counts().and_then(|counts| {
                match snapshot
                    .replay
                    .advance(&snapshot.records, &snapshot.record_metadata, true)?
                {
                    None => Ok(counts),
                    Some(_) => Err(Error::Session("incomplete imported Pi conversion".into())),
                }
            }) {
                Ok(counts) => cursor.set_verified_counts(&counts),
                Err(_) => cursor.invalidate(),
            }
            let _ = snapshot.replay.take_new_counts();
            cursor.advance(
                &snapshot.records,
                Some(MetadataSource::Snapshot(&snapshot.record_metadata)),
            );
            snapshot.entries = Some(cursor);
        }
        snapshot
    }

    #[cfg(test)]
    fn share_snapshot(&self) -> Result<super::sessions::ShareSnapshot> {
        if self.share_pending {
            return Err(Error::Config(
                "Model request context is changing; try sharing again".into(),
            ));
        }
        let session = Session::from_records_with_metadata(
            self.records.clone(),
            self.record_metadata.clone(),
        )?;
        let base = self
            .share_base
            .as_ref()
            .ok_or_else(|| Error::Config("share context is not ready".into()))?;
        let (system_prompt, _) =
            session.effective_system_context(&base.system_prompt, base.tools.clone());
        let context = super::sessions::ShareContext {
            system_prompt,
            tools: base.tools.clone(),
        };
        Ok(super::sessions::ShareSnapshot {
            session_id: session.session_id(),
            head: session.head(),
            context,
        })
    }

    fn track_share_event(&mut self, event: &pi_rs::Notification<'_>, summary: &mut bool) {
        match event {
            pi_rs::Notification::ModelContext {
                system_prompt,
                registry,
            } => {
                self.revision = self.revision.wrapping_add(1);
                self.share_base = Some(Arc::new(super::sessions::ShareContext {
                    system_prompt: (*system_prompt).into(),
                    tools: registry.active_tool_specs(),
                }));
            }
            pi_rs::Notification::SummaryRequest => *summary = true,
            pi_rs::Notification::Committed(record)
                if matches!(record.event, pi_rs::Event::ModelRequested { .. }) =>
            {
                self.revision = self.revision.wrapping_add(1);
                self.share_pending = true;
            }
            pi_rs::Notification::Request(_) => {
                self.revision = self.revision.wrapping_add(1);
                // Pi shares agent state, not request-only context transforms.
                self.share_pending = false;
                *summary = false;
            }
            _ => {}
        }
    }

    fn settle_share_context(&mut self) {
        self.revision = self.revision.wrapping_add(1);
        self.share_pending = false;
    }

    fn refresh(&mut self, session: &Session) -> Vec<serde_json::Value> {
        if let Some(usage) = &self.input_usage {
            usage.refresh(session);
        }
        let preserve_deferred = self.deferred_from.zip(self.deferred_until).is_some_and(|(start, _)| {
            session.records().len() >= self.records.len()
                && self.records.iter().zip(session.records()).all(|(old, new)|
                    matches!((serde_json::to_vec(old), serde_json::to_vec(new)), (Ok(a), Ok(b)) if a == b))
                && self.records.get(start).is_some()
        });
        let prefix_metadata_same = self.deferred_from.is_none_or(|start| {
            self.records.iter().take(start + 1).all(|record| {
                self.record_metadata.get(&record.id) == session.record_metadata(record.id)
            })
        });
        self.revision = self.revision.wrapping_add(1);
        self.records = session.records().to_vec();
        self.record_metadata = session
            .records()
            .iter()
            .filter_map(|record| {
                session
                    .record_metadata(record.id)
                    .map(|metadata| (record.id, metadata.clone()))
            })
            .collect();
        self.verified_metadata = self.record_metadata.clone();
        self.share_records = self.records.iter().cloned().map(Arc::new).collect();
        if preserve_deferred {
            let (start, end) = self
                .deferred_from
                .zip(self.deferred_until)
                .expect("pending conversion");
            let Some(cursor) = &mut self.entries else {
                return Vec::new();
            };
            if !prefix_metadata_same {
                self.replay = pi_rs::pi_import::StreamVerifier::new();
                self.replay.set_authoritative_end(&self.records);
                match self
                    .replay
                    .advance(&self.records[..start], &self.record_metadata, false)
                {
                    Ok(None) => {}
                    _ => {
                        cursor.invalidate();
                        return Vec::new();
                    }
                }
                *cursor = super::rpc_entries::Cursor::default();
                cursor.set_verified_counts(self.replay.counts());
                let _ = self.replay.take_new_counts();
                cursor.advance(
                    &self.records[..start],
                    Some(MetadataSource::Snapshot(&self.record_metadata)),
                );
            }
            if (self.records.len() as u64) < end {
                if !prefix_metadata_same {
                    match self
                        .replay
                        .advance(&self.records, &self.record_metadata, false)
                    {
                        Ok(Some(next)) => self.deferred_until = Some(next),
                        _ => cursor.invalidate(),
                    }
                }
                return Vec::new();
            }
            match self
                .replay
                .advance(&self.records[..end as usize], &self.record_metadata, false)
            {
                Ok(None) => {}
                _ => {
                    cursor.invalidate();
                    return Vec::new();
                }
            }
            for (id, count) in self.replay.take_new_counts() {
                cursor.set_verified_count(id, count);
            }
            let mut emitted = Vec::new();
            for index in start..end as usize {
                emitted.extend(cursor.appended(
                    &self.records[..end as usize],
                    index,
                    self.record_metadata.get(&self.records[index].id),
                    &self.record_metadata,
                ));
            }
            self.deferred_from = None;
            self.deferred_until = None;
            return emitted;
        }
        self.deferred_from = None;
        self.deferred_until = None;
        if let Some(cursor) = &mut self.entries {
            *cursor = super::rpc_entries::Cursor::default();
            self.replay = pi_rs::pi_import::StreamVerifier::new();
            match session.validated_pi_conversion_counts().and_then(|counts| {
                match self
                    .replay
                    .advance(&self.records, &self.record_metadata, true)?
                {
                    None => Ok(counts),
                    Some(_) => Err(Error::Session("incomplete imported Pi conversion".into())),
                }
            }) {
                Ok(counts) => cursor.set_verified_counts(&counts),
                Err(_) => cursor.invalidate(),
            }
            let _ = self.replay.take_new_counts();
            cursor.advance(
                &self.records,
                Some(MetadataSource::Snapshot(&self.record_metadata)),
            );
        }
        Vec::new()
    }

    // The disk read may have completed before an in-flight run settled.
    // Only advance this append-only snapshot when every retained record agrees.
    #[cfg(test)]
    fn refresh_if_extends(&mut self, session: &Session) {
        let current = session.records();
        if self.records.is_empty() || current.len() < self.records.len() {
            return;
        }
        let extends = self.records.iter().zip(current).all(|(previous, next)| {
            matches!((serde_json::to_vec(previous), serde_json::to_vec(next)), (Ok(a), Ok(b)) if a == b)
        });
        if extends {
            let _ = self.refresh(session);
        }
    }

    #[cfg(test)]
    fn record(&mut self, record: &pi_rs::Record) -> Vec<serde_json::Value> {
        self.record_with_metadata(record, pi_rs::record_event_metadata(record.id))
    }

    fn record_with_metadata(
        &mut self,
        record: &pi_rs::Record,
        metadata: Option<serde_json::Value>,
    ) -> Vec<serde_json::Value> {
        if let Some(usage) = &self.input_usage {
            usage.observe(&self.records, record);
        }
        self.revision = self.revision.wrapping_add(1);
        let metadata_changed = metadata
            .as_ref()
            .is_some_and(|value| self.record_metadata.get(&record.id) != Some(value))
            || (record.id <= self.records.len() as u64
                && self.verified_metadata.get(&record.id) != self.record_metadata.get(&record.id));
        if let Some(value) = &metadata {
            self.record_metadata.insert(record.id, value.clone());
        }
        let mut changed = false;
        let replacing = if let Some(existing) =
            self.records.get_mut(record.id.saturating_sub(1) as usize)
        {
            changed = metadata_changed
                || !matches!((serde_json::to_vec(&*existing), serde_json::to_vec(record)), (Ok(a), Ok(b)) if a == b);
            *existing = record.clone();
            self.share_records[record.id.saturating_sub(1) as usize] = Arc::new(record.clone());
            true
        } else {
            self.records.push(record.clone());
            self.share_records.push(Arc::new(record.clone()));
            false
        };
        let Some(cursor) = &mut self.entries else {
            return Vec::new();
        };
        let processed = cursor.processed();
        if replacing && !changed && self.deferred_from.is_none() && record.id as usize <= processed
        {
            return Vec::new();
        }
        let repairing_invalid =
            replacing && changed && cursor.is_invalid() && self.deferred_from.is_none();
        let start = self.deferred_from.unwrap_or(if repairing_invalid {
            self.records.len()
        } else {
            processed
        });
        let observed_end = if replacing {
            (record.id as usize)
                .max(processed)
                .max(if repairing_invalid {
                    self.records.len()
                } else {
                    0
                })
        } else {
            self.records.len()
        };
        if self
            .deferred_until
            .is_some_and(|end| (observed_end as u64) < end)
            && !changed
        {
            return Vec::new();
        }
        if cursor.is_invalid() && !changed && self.deferred_until.is_none() {
            return Vec::new();
        }
        if changed {
            self.replay.restart();
            *cursor = super::rpc_entries::Cursor::default();
        }
        #[cfg(test)]
        {
            self.validation_attempts += 1;
        }
        match self
            .replay
            .advance(&self.records[..observed_end], &self.record_metadata, false)
        {
            Ok(Some(end)) => {
                self.deferred_from = Some(start);
                self.deferred_until = Some(end);
                return Vec::new();
            }
            Err(error) => {
                cursor.invalidate();
                self.projection_error = Some(error.to_string());
                self.deferred_from = Some(start);
                self.deferred_until = None;
                return Vec::new();
            }
            Ok(None) => {}
        }
        for (id, count) in self.replay.take_new_counts() {
            cursor.set_verified_count(id, count);
            if let Some(value) = self.record_metadata.get(&id) {
                self.verified_metadata.insert(id, value.clone());
            } else {
                self.verified_metadata.remove(&id);
            }
        }
        if changed {
            cursor.advance(
                &self.records[..start],
                Some(MetadataSource::Snapshot(&self.record_metadata)),
            );
            self.verified_metadata = self.record_metadata.clone();
        }
        let mut emitted = Vec::new();
        for index in start..observed_end {
            emitted.extend(cursor.appended(
                &self.records[..observed_end],
                index,
                self.record_metadata.get(&self.records[index].id),
                &self.record_metadata,
            ));
        }
        self.deferred_from = None;
        self.deferred_until = None;
        emitted
    }
}

/// A headless entry stream creates its projection on the first usage commit.
pub(super) struct JsonUsageEntries {
    enabled: bool,
    projection: Option<JsonUsageProjection>,
}

struct JsonUsageProjection {
    cursor: super::rpc_entries::Cursor,
    records: Vec<pi_rs::Record>,
    metadata: std::collections::BTreeMap<u64, serde_json::Value>,
}

impl JsonUsageEntries {
    pub(super) fn new(args: &Cli) -> Self {
        Self { enabled: args.mode == Some(super::OutputMode::Json), projection: None }
    }

    pub(super) fn observe(&mut self, args: &Cli, event: &pi_rs::Notification<'_>) {
        let pi_rs::Notification::Committed(record) = event else { return; };
        if !self.enabled || (self.projection.is_none() && !matches!(record.event, pi_rs::Event::UsageRecorded { .. })) {
            return;
        }

        let next_index = self.projection.as_ref().map_or(
            record.id.saturating_sub(1) as usize,
            |projection| projection.cursor.processed(),
        );
        if record.id as usize <= next_index {
            return;
        }
        if self.projection.is_none() || record.id as usize > next_index + 1 {
            // An implicit compatibility marker can advance the journal without
            // an observer event. Reconcile only at first use or when one is missing.
            let result = Session::snapshot(&args.session).and_then(|session| {
                let mut cursor = super::rpc_entries::Cursor::default();
                cursor.set_verified_counts(&session.validated_pi_conversion_counts()?);
                let prefix = session.records().get(..next_index)
                    .ok_or_else(|| Error::Session("session changed while projecting usage".into()))?;
                cursor.advance(prefix, Some(MetadataSource::Session(&session)));
                Ok(JsonUsageProjection {
                    cursor,
                    records: session.records().to_vec(),
                    metadata: session.records().iter()
                        .filter_map(|record| session.record_metadata(record.id).cloned().map(|metadata| (record.id, metadata)))
                        .collect(),
                })
            });
            match result {
                Ok(projection) => self.projection = Some(projection),
                Err(error) => {
                    output(json!({"type":"session_projection_error","error":error.to_string()}));
                    return;
                }
            }
        } else if let Some(projection) = &mut self.projection {
            projection.records.push((*record).clone());
            if let Some(metadata) = pi_rs::record_event_metadata(record.id) {
                projection.metadata.insert(record.id, metadata);
            }
        }

        let projection = self.projection.as_mut().expect("usage projection");
        for index in next_index..projection.records.len() {
            for entry in projection.cursor.appended(&projection.records, index, None, &projection.metadata) {
                if entry["type"] == "usage" {
                    output(json!({"type":"entry_appended","entry":entry}));
                }
            }
        }
    }
}

fn emit_refreshed_entries(entries: Vec<serde_json::Value>) {
    for entry in entries {
        output(json!({"type":"entry_appended","entry":entry}));
    }
}

fn refresh_snapshot(snapshot: &Mutex<SessionSnapshot>, session: &Session) {
    let entries = { snapshot.lock().expect("session snapshot").refresh(session) };
    emit_refreshed_entries(entries);
}

pub(super) fn check_startup_session(session: &Session, expected_id: Option<Uuid>) -> Result<()> {
    if expected_id.is_some_and(|id| session.session_id() != id) {
        return Err(Error::Session(
            "worker session changed during startup".into(),
        ));
    }
    Ok(())
}

fn open_existing_startup_session(args: &Cli, expected_id: Uuid) -> Result<Session> {
    if args.resume_requires_existing() {
        super::program_resume::open_bound_session_at_with_id(args, &args.session, Some(expected_id))
    } else {
        Session::open_existing_with_id(&args.session, Some(expected_id))
    }
}

fn open_initial_snapshot(
    args: &Cli,
    emit_entries: bool,
    expected_id: Option<Uuid>,
) -> Result<(SessionSnapshot, Uuid)> {
    let session = if args.resume_requires_existing() {
        super::program_resume::snapshot_bound_session(args)?
    } else {
        match Session::snapshot(&args.session) {
            Err(Error::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound && expected_id.is_none() =>
            {
                args.open_session()?
            }
            result => result?,
        }
    };
    check_startup_session(&session, expected_id)?;
    if emit_entries {
        session.validated_pi_conversion_counts()?;
    }
    // Any exclusive lock acquired while creating the journal ends when this
    // function returns, before the worker opens the session for a run.
    Ok((
        SessionSnapshot::from_session(&session, emit_entries),
        session.session_id(),
    ))
}

fn snapshot_for_share(
    active: &Mutex<ControlState>,
    snapshot: &Mutex<SessionSnapshot>,
    current: Option<Session>,
) -> Result<super::sessions::ShareSnapshot> {
    snapshot_for_share_with_hook(active, snapshot, current, || {})
}

fn snapshot_for_share_with_hook(
    active: &Mutex<ControlState>,
    snapshot: &Mutex<SessionSnapshot>,
    current: Option<Session>,
    hook: impl FnOnce(),
) -> Result<super::sessions::ShareSnapshot> {
    let changed = || Error::Config("Share context changed; try sharing again".into());
    let (revision, count, base, pending, emit_entries, idle, record_metadata) = {
        let state = active.lock().expect("worker control");
        let snapshot = snapshot.lock().expect("session snapshot");
        (
            snapshot.revision,
            snapshot.share_records.len(),
            snapshot.share_base.clone(),
            snapshot.share_pending,
            snapshot.entries.is_some(),
            state.token.is_none() && state.queued == 0,
            snapshot.record_metadata.clone(),
        )
    };
    if pending {
        return Err(Error::Config(
            "Model request context is changing; try sharing again".into(),
        ));
    }
    let mut records = Vec::with_capacity(count);
    while records.len() < count {
        let snapshot = snapshot.lock().expect("session snapshot");
        if snapshot.revision != revision {
            return Err(changed());
        }
        let end = (records.len() + 64).min(count);
        records.extend_from_slice(&snapshot.share_records[records.len()..end]);
    }
    hook();
    let extends = idle && current.as_ref().is_some_and(|current| {
        !records.is_empty() && current.records().len() >= records.len()
            && records.iter().zip(current.records()).all(|(previous, next)| {
                matches!((serde_json::to_vec(previous.as_ref()), serde_json::to_vec(next)), (Ok(a), Ok(b)) if a == b)
            })
    });
    let prepared = if extends {
        Some(SessionSnapshot::from_session(
            current.as_ref().expect("checked"),
            emit_entries,
        ))
    } else {
        None
    };
    let session = if extends {
        current.expect("checked")
    } else {
        Session::from_records_with_metadata(
            records
                .iter()
                .map(|record| record.as_ref().clone())
                .collect(),
            record_metadata,
        )?
    };
    let base = base.ok_or_else(|| Error::Config("share context is not ready".into()))?;
    let (system_prompt, _) =
        session.effective_system_context(&base.system_prompt, base.tools.clone());
    let context = super::sessions::ShareContext {
        system_prompt,
        tools: base.tools.clone(),
    };
    let result = super::sessions::ShareSnapshot {
        session_id: session.session_id(),
        head: session.head(),
        context,
    };
    let state = active.lock().expect("worker control");
    let mut snapshot = snapshot.lock().expect("session snapshot");
    if snapshot.revision != revision || idle != (state.token.is_none() && state.queued == 0) {
        return Err(changed());
    }
    let old = prepared.map(|prepared| {
        snapshot.revision = snapshot.revision.wrapping_add(1);
        (
            std::mem::replace(&mut snapshot.records, prepared.records),
            std::mem::replace(&mut snapshot.record_metadata, prepared.record_metadata),
            std::mem::replace(&mut snapshot.share_records, prepared.share_records),
            std::mem::replace(&mut snapshot.entries, prepared.entries),
        )
    });
    drop(snapshot);
    drop(state);
    drop(old);
    Ok(result)
}

async fn share_snapshot_background<F>(
    active: Arc<Mutex<ControlState>>,
    snapshot: Arc<Mutex<SessionSnapshot>>,
    slots: Arc<tokio::sync::Semaphore>,
    read: F,
) -> Result<super::sessions::ShareSnapshot>
where
    F: FnOnce() -> Option<Session> + Send + 'static,
{
    let permit = slots
        .try_acquire_owned()
        .map_err(|_| Error::Config("Share context is already being read".into()))?;
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("share-snapshot".into())
        .spawn(move || {
            let _permit = permit;
            let idle = {
                let state = active.lock().expect("worker control");
                state.token.is_none() && state.queued == 0
            };
            let current = if idle { read() } else { None };
            let _ = send.send(snapshot_for_share(&active, &snapshot, current));
        })
        .map_err(|_| Error::Config("Share context reader could not start".into()))?;
    receive
        .await
        .map_err(|_| Error::Config("Share context reader stopped".into()))?
}

struct ShellRunner {
    tools: Arc<CodingTools>,
    cwd: std::path::PathBuf,
    timeout: Option<std::time::Duration>,
    completed: mpsc::Sender<ShellCompletion>,
}

struct QueueMessageHost {
    inputs: mpsc::Sender<AgentInput>,
    cancellation: CancellationToken,
}
#[async_trait::async_trait]
impl pi_rs::ToolHost for QueueMessageHost {
    fn tools(&self) -> Vec<pi_rs::ToolSpec> {
        Vec::new()
    }
    fn supports_custom_messages(&self) -> bool {
        true
    }
    async fn call(&self, _: &str, _: serde_json::Value) -> pi_rs::Outcome {
        pi_rs::Outcome::Skipped("tool calls unavailable in shell hooks".into())
    }
    async fn send_message(
        &self,
        message: pi_rs::CustomMessage,
        delivery: pi_rs::CustomMessageDelivery,
    ) -> pi_rs::ExtensionResult<()> {
        let (reply, response) = tokio::sync::oneshot::channel();
        let input = AgentInput::EnqueueCustom {
            message: pi_rs::QueuedCustomMessage {
                id: Uuid::new_v4(),
                delivery,
                message,
            },
            reply,
        };
        tokio::select! { biased; _ = self.cancellation.cancelled() => return Err("shell callback cancelled".into()), result = self.inputs.send(input) => result.map_err(|_| "session owner unavailable".to_owned())? }
        tokio::select! { biased; result = response => result.map_err(|_| "message acknowledgement lost".to_owned())?.map_err(|error| error.to_string()), _ = self.cancellation.cancelled() => Err("shell callback cancelled".into()) }
    }
}

struct ShellCompletion {
    id: Uuid,
    request_id: Option<serde_json::Value>,
    result: Result<UserShellExecution>,
}

pub fn run(
    args: Cli,
    ready: Option<tokio::sync::oneshot::Sender<()>>,
) -> std::pin::Pin<Box<impl Future<Output = Result<()>>>> {
    // Keep the long-lived worker's future out of the frontend stack frame.
    Box::pin(run_worker(args, ready))
}

fn worker_run_aborted(
    result: &Result<()>,
    rpc_preflight: bool,
    admitted: bool,
    cancel: &CancellationToken,
) -> bool {
    // Keep the error result and carry a concurrent abort to RPC settlement.
    match result {
        Err(Error::Cancelled) => true,
        Err(Error::Budget) if rpc_preflight || admitted => cancel.is_cancelled(),
        Err(Error::Extension { .. }) if admitted => cancel.is_cancelled(),
        _ => false,
    }
}

async fn run_worker(
    mut args: Cli,
    mut ready: Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<()> {
    let super::process::WorkerSessionTransition {
        reason: startup_reason,
        previous_session_file,
        expected_session_id,
    } = std::env::var(super::process::SESSION_TRANSITION_ENV)
        .ok()
        .and_then(|value| serde_json::from_str(&value).ok())
        .unwrap_or(super::process::WorkerSessionTransition {
            reason: SessionStartReason::Startup,
            previous_session_file: None,
            expected_session_id: None,
        });
    let mut model_reports_thinking = super::thinking::reported(&args).is_some();
    let mut runtime = runtime::configure(&args, true).await?;
    let rpc_phase = if args.mode == Some(super::OutputMode::Rpc) {
        let commands: Vec<_> = runtime
            .registry
            .registered_commands()
            .into_iter()
            .map(|command| command.invocation_name)
            .collect();
        let phase = super::process::RpcPhase::open(&commands)?.map(Arc::new);
        super::output(json!({"type":"worker_extension_sources", "sources":runtime.extension_sources}));
        phase
    } else {
        None
    };
    let mut ui = super::extension_ui::Broker::new(args.terminal_managed_worker);
    ui.autocomplete_extensions = runtime
        .registry
        .autocomplete_extension_ids()
        .map(str::to_owned)
        .collect();
    let ui = Arc::new(ui);
    let base_theme_paths = runtime.resources.themes.clone();
    ui.refresh_themes(&base_theme_paths);
    runtime.registry.set_ui(ui.clone());
    if args.acp_permissions || args.remote_approvals {
        super::acp::permission::connect(
            ui.clone(),
            args.acp_permissions,
            super::remote::terminal::registered(),
        );
    }
    let edit_preview = (args.terminal_managed_worker && args.stdin_control && args.mode.is_none())
        .then(|| {
            let renderers = runtime.registry.tool_renderers().resolve("edit", &|| None);
            let shell = renderers.as_ref().map(|renderers| renderers.shell);
            let has_edit_callbacks = renderers
                .is_some_and(|renderers| renderers.call.is_some() || renderers.result.is_some());
            Arc::new(runtime::EditPreviewState::new(shell, has_edit_callbacks))
        });
    if let Some(frames) = &edit_preview {
        runtime
            .registry
            .set_authorized_tool_preview(Arc::new(runtime::EditPreview::new(
                runtime.coding_workspace.clone(),
                frames.clone(),
            )));
    }
    let active = Arc::new(Mutex::new(ControlState::default()));
    let stopping = Arc::new(AtomicBool::new(false));
    let (commands, mut requests) = mpsc::channel(32);
    let (shell_completed, mut shell_results) = mpsc::channel(1);
    let stop = CancellationToken::new();
    let rpc_commands = Arc::new(queue::RpcCommands::default());
    let shutdown_prompt = CancellationToken::new();
    let selection_interrupt = CancellationToken::new();
    let (inputs, mut queued) = mpsc::channel(32);
    let discover_resources = runtime.registry.has_resource_discovery_hooks();
    let (snapshot, initial_session_id) = open_initial_snapshot(
        &args,
        args.mode == Some(super::OutputMode::Rpc),
        expected_session_id,
    )?;
    let replacement = rpc_phase.is_some() && !matches!(startup_reason, SessionStartReason::Startup);
    let expected_session_id = expected_session_id.or(replacement.then_some(initial_session_id));
    let snapshot = Arc::new(Mutex::new(snapshot));
    let command_catalog = Arc::new(Mutex::new(runtime.command_catalog(&args)));
    let shared_resources = Arc::new(Mutex::new(runtime.resources.clone()));
    let render_registry = Arc::new(Mutex::new(runtime.registry.clone()));
    let (resources_ready, ready_receiver) = tokio::sync::watch::channel(!discover_resources);
    let (share_ready, share_receiver) = tokio::sync::watch::channel(false);
    let rpc_selection = (args.mode == Some(super::OutputMode::Rpc)
        && runtime.registry.has_model_selection_hooks())
    .then(|| RpcSelectionHooks::start(
        runtime.registry.clone(), inputs.clone(), args.tool_timeout(), args.trace,
    ));
    let rpc_selection_hooks = rpc_selection.as_ref().map(|(hooks, _)| hooks);
    read_requests(
        commands,
        inputs.clone(),
        active.clone(),
        stopping.clone(),
        ui.clone(),
        ReaderControls {
            rpc_commands: rpc_commands.clone(),
            stop: stop.clone(),
            shutdown_prompt: shutdown_prompt.clone(),
            snapshot: snapshot.clone(),
            render_transcript: args.terminal_managed_worker,
            auto_compaction: runtime.auto_compaction.clone(),
            retry: runtime.retry.clone(),
            command_catalog: command_catalog.clone(),
            resources: shared_resources.clone(),
            resources_ready: ready_receiver,
            share_ready: share_receiver,
            registry: runtime.registry.clone(),
            render_registry: render_registry.clone(),
            lifecycle_timeout: args.tool_timeout(),
            rpc_selection_hooks: rpc_selection_hooks.cloned(),
            rpc_phase: rpc_phase.clone(),
            trace: args.trace,
            terminal_managed: args.terminal_managed_worker,
            edit_preview,
            shell: ShellRunner {
                cwd: args.workspace.clone(),
                tools: Arc::new(
                    CodingTools::local(&args.workspace)?
                        .with_shell_config(runtime::shell_config(&args)),
                ),
                timeout: args.tool_timeout_secs.map(std::time::Duration::from_secs),
                completed: shell_completed,
            },
        },
    );
    let signal_active = active.clone();
    let signal_stopping = stopping.clone();
    let signal_stop = stop.clone();
    let signal_rpc_commands = rpc_commands.clone();
    let signal_selection_interrupt = selection_interrupt.clone();
    if !args.terminal_managed_worker {
        super::install_ctrl_c(move || {
            signal_rpc_commands.stop_callbacks();
            signal_stopping.store(true, Ordering::SeqCst);
            signal_stop.cancel();
            signal_selection_interrupt.cancel();
            cancel_active(&signal_active);
        })
        .await;
    }
    super::startup_ready(&mut ready);
    if args.terminal_managed_worker {
        // Slash catalogs can also offer literal paths. The worker owns the
        // inventory of registered extension commands.
        let commands = runtime.registry.registered_commands();
        let idle: Vec<_> = commands
            .iter()
            .filter(|command| runtime.registry.is_conversation_command(command))
            .map(|command| command.invocation_name.clone())
            .collect();
        let names: Vec<_> = commands
            .into_iter()
            .map(|command| command.invocation_name)
            .collect();
        output(json!({"type":"autocomplete_extension_commands","names":names,"idle":idle}));
    }
    let startup = async {
        notify_worker_start(
            &args,
            &runtime,
            &snapshot,
            startup_reason,
            previous_session_file,
            expected_session_id,
        )
        .await?;
        let mut session = Session::snapshot(&args.session)?;
        check_startup_session(&session, expected_session_id)?;
        // Startup entry writes have already released their journal locks.
        // Discovery needs its own writer only if it can save state.
        if (!args.terminal_managed_worker || discover_resources) && session.host_binding().is_none() {
            session = if let Some(id) = expected_session_id {
                open_existing_startup_session(&args, id)?
            } else {
                args.open_session()?
            };
        }
        let needs_recovery_refresh =
            snapshot.lock().expect("session snapshot").records.len() != session.records().len();
        if needs_recovery_refresh {
            refresh_snapshot(&snapshot, &session);
        }
        let discovered = runtime
            .discover_resources_observed(
                &args,
                &mut session,
                if matches!(startup_reason, SessionStartReason::Reload) {
                    pi_rs::ResourceDiscoveryReason::Reload
                } else {
                    pi_rs::ResourceDiscoveryReason::Startup
                },
                &mut |event| observe_snapshot(event, args.trace, &snapshot),
            )
            .await?;
        if replacement {
            // A rename can also replace the journal path while discovery holds its writer.
            // The parent publishes the buffered startup entries only after readiness.
            check_startup_session(&Session::snapshot(&args.session)?, expected_session_id)?;
        }
        *render_registry.lock().expect("tool renderer registry") = runtime.registry.clone();
        let refreshed = {
            let mut snapshot = snapshot.lock().expect("session snapshot");
            let entries = snapshot.refresh(&session);
            snapshot.share_base = Some(Arc::new(runtime.share_base()));
            entries
        };
        emit_refreshed_entries(refreshed);
        share_ready.send_replace(true);
        let startup_trigger = pending_worker_run(&session);
        if args.remote_approvals {
            super::acp::permission::turn_starts(&session, startup_trigger.is_some());
        }
        drop(session);
        *shared_resources.lock().expect("resource catalog") = runtime.resources.clone();
        *command_catalog.lock().expect("command catalog") = runtime.command_catalog(&args);
        if runtime.registry.has_resource_discovery_hooks() {
            ui.refresh_themes(&runtime.resources.themes);
            output(json!({"type":"resources_discovered","resources":discovered}));
        }
        resources_ready.send_replace(true);
        if rpc_phase.is_some() {
            // Ordered after the final startup entry and after discovery releases
            // its writer. An immediate fork or clone can now open the journal.
            output(json!({"type":"worker_session_started","pid":std::process::id()}));
        }
        Ok::<_, Error>(startup_trigger)
    };
    // Stop after the parent has given startup and accepted controls their grace period.
    let startup_result = tokio::select! {
        biased;
        _ = stop.cancelled(), if rpc_phase.is_some() => Ok(None),
        result = startup => result,
    };
    let mut startup_trigger = match startup_result {
        Ok(trigger) => trigger,
        Err(error) => {
            // Discovery can already own MCP sessions. Join cleanup before
            // exiting the worker and preserve the startup error.
            let _ = runtime.close().await;
            return Err(error);
        }
    };
    if args.terminal_managed_worker {
        let messages = runtime.registry.custom_message_renderers();
        let entries = runtime.registry.custom_entry_renderers();
        let markdown = runtime.registry.markdown_transformers();
        output(json!({
            "type":"backend_ready",
            "extension_packages":if matches!(startup_reason, SessionStartReason::Startup) {
                runtime.loaded_extension_packages.as_slice()
            } else {
                &[]
            },
            "custom_message_renderers":messages.types().collect::<Vec<_>>(),
            "custom_entry_renderers":entries.types().collect::<Vec<_>>(),
            "tool_rendering":true,
            "markdown_transformers":!markdown.is_empty(),
            "custom_markdown_transformers":markdown.has_custom()
        }));
    } else if !stop.is_cancelled() {
        output(json!({"type":"backend_ready"}));
    }
    let mcp_notice_cancel = CancellationToken::new();
    let _mcp_notice_guard = mcp_notice_cancel.clone().drop_guard();
    if args.terminal_managed_worker {
        let notice = runtime.mcp_startup_auth_notice();
        let ui = ui.clone();
        let cancel = mcp_notice_cancel.clone();
        tokio::spawn(async move {
            let message = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                message = notice => message,
            };
            if !cancel.is_cancelled()
                && let Some(message) = message
            {
                let _ = pi_rs::ExtensionUi::request(
                    ui.as_ref(),
                    pi_rs::UiRequest::Notify {
                        message,
                        level: Some("warning".into()),
                    },
                    cancel,
                )
                .await;
            }
        });
    }
    let mut resume_inputs = ResumeInputs::default();
    let mut post_run_inputs = Vec::new();
    let mut pending_discovery_trigger = None;
    #[cfg(debug_assertions)]
    let queue_resume_gate = std::env::var_os("PI_RS_TEST_RPC_QUEUE_RESUME_GATE").map(PathBuf::from);
    let cache = super::cache_warming::Controller::default();
    while !stopping.load(Ordering::SeqCst) {
        // Shutdown drains the startup trigger before any reserved RPC request.
        let startup_run = startup_trigger.take();
        let (request, scheduled) = if let Some(run_id) =
            startup_run.or_else(|| pending_discovery_trigger.take())
        {
            (Request::TriggerCustom { run_id }, false)
        } else {
            tokio::select! {
                _ = stop.cancelled() => break,
                Some(shell) = shell_results.recv() => {
                    cache.clear(&args.session, "conversation context changed");
                    save_shell(shell, &args, &snapshot, &active);
                    continue;
                }
                receipt = cache.wait() => {
                    if let Some(receipt) = receipt {
                        receipt.persist(&args.session, &cache, |record| {
                            observe_snapshot(pi_rs::Notification::Committed(record), args.trace, &snapshot);
                        });
                    }
                    continue;
                }
                request = requests.recv() => match request { Some(request) => (request, true), None => break },
                input = queued.recv() => match input {
                    Some(input) => {
                        let capacity = queued.max_capacity();
                        let pending = std::iter::from_fn(|| queued.try_recv().ok()).take(capacity);
                        let inputs = std::iter::once(input).chain(pending).inspect(|input| {
                            cache.observe_idle_input(&args.session, input);
                        });
                        match apply_idle_inputs(&args, &snapshot, &active, inputs, &mut resume_inputs, None) {
                            Ok((_, Some(run_id))) => (Request::TriggerCustom { run_id }, false),
                            Ok((true, None)) if requests.is_empty() => (Request::queued_prompt(), false),
                            Ok((_, None)) => continue,
                            Err(error) => { output(json!({"type":"error","message":error.to_string()})); continue; }
                        }
                    }
                    None => break,
                },
                _ = async {
                    #[cfg(debug_assertions)]
                    if let Some(path) = &queue_resume_gate {
                        let release = path.join("release-queue-resume");
                        while !release.exists() {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                    }
                }, if requests.is_empty() && queued.is_empty() && (!resume_inputs.ids.is_empty() || !post_run_inputs.is_empty()) => {
                    // A clear can arrive after select evaluates the guard.
                    // Apply pending work before choosing a continuation.
                    if !requests.is_empty() || !queued.is_empty() {
                        continue;
                    }
                    // A clear or an intervening turn can consume the inputs
                    // that requested this continuation before we select it.
                    let mut scheduled = std::mem::take(&mut resume_inputs.ids);
                    scheduled.extend(post_run_inputs.drain(..));
                    if !args.open_session().is_ok_and(|session| {
                        session.queued_inputs().iter().any(|message| scheduled.contains(&message.input.id))
                    }) {
                        resume_inputs.acknowledge_prompts();
                        #[cfg(debug_assertions)]
                        if let Some(path) = &queue_resume_gate {
                            let _ = std::fs::write(path.join("queue-resume-settled"), "");
                        }
                        continue;
                    }
                    (Request::queued_prompt(), false)
                },
            }
        };
        if let Request::WaitForQueueClear { ready } = request {
            let _ = drain_queue_through_clear(
                &args,
                &snapshot,
                &active,
                IdleQueue {
                    queued: &mut queued,
                    resume_inputs: &mut resume_inputs,
                    pending_trigger: &mut pending_discovery_trigger,
                },
                ready,
                &stop,
            )
            .await;
            continue;
        }
        cache.clear(&args.session, "conversation context changed");
        if stopping.load(Ordering::SeqCst) {
            break;
        }
        if matches!(request, Request::CacheWarmingChanged) {
            continue;
        }
        if matches!(request, Request::TransportChanged) {
            match args.settings.reload_with_fallback(
                &args.workspace,
                args.trusted,
                &args.settings,
                args.project_workspace.as_ref(),
            ) {
                Ok(settings) => {
                    args.settings
                        .apply_worker_settings(&settings, &["transport"]);
                    runtime.update_codex_transport(&args.settings);
                }
                Err(error) => output(json!({"type":"error","message":error.to_string()})),
            }
            continue;
        }
        if matches!(request, Request::HttpIdleTimeoutChanged) {
            let result = (|| {
                let settings = args.settings.reload_with_fallback(
                    &args.workspace,
                    args.trusted,
                    &args.settings,
                    args.project_workspace.as_ref(),
                )?;
                let mut updated = args.clone();
                updated
                    .settings
                    .apply_worker_settings(&settings, &["httpIdleTimeoutMs"]);
                if updated.settings.http_idle_timeout() != args.settings.http_idle_timeout() {
                    runtime.update_http_idle_timeout(&updated, model_reports_thinking)?;
                }
                args.settings = updated.settings;
                Ok::<(), Error>(())
            })();
            if let Err(error) = result {
                output(json!({"type":"error","message":error.to_string()}));
            }
            continue;
        }
        if let Request::CheckSessionTransition { id, event, dialogs } = request {
            let result = tokio::select! {
                result = async {
                    if runtime.registry.has_session_transition_hooks() {
                        match args.open_session() {
                            Ok(mut session) if session.host_binding().is_none() => {
                                let observer = &mut |notification: pi_rs::Notification<'_>| {
                                    observe_snapshot(notification, args.trace, &snapshot)
                                };
                                let result = if dialogs {
                                    runtime
                                        .registry
                                        .session_transition_cancelled_with_dialogs(
                                            &event,
                                            &mut session,
                                            args.tool_timeout(),
                                            observer,
                                        )
                                        .await
                                } else {
                                    runtime
                                        .registry
                                        .session_transition_cancelled_in_session(
                                            &event,
                                            &mut session,
                                            args.tool_timeout(),
                                            observer,
                                        )
                                        .await
                                };
                                pending_discovery_trigger = session.pending_custom_trigger();
                                result
                            }
                            Ok(_) => Err(Error::Session(
                                "managed session transitions require their host".into(),
                            )),
                            Err(error) => Err(error),
                        }
                    } else {
                        Ok(false)
                    }
                } => result,
                _ = async {
                    while !stopping.load(Ordering::SeqCst) { tokio::time::sleep(std::time::Duration::from_millis(50)).await; }
                } => Err(Error::Cancelled),
            };
            match result {
                Ok(cancelled) => output(
                    json!({"type":"session_transition_checked","id":id,"cancelled":cancelled}),
                ),
                Err(error) => output(
                    json!({"type":"session_transition_checked","id":id,"error":error.to_string()}),
                ),
            }
            continue;
        }
        if let Request::SessionInfoChanged { session, name } = request {
            if session == args.session {
                notify_session_lifecycle(
                    &args,
                    &runtime,
                    &snapshot,
                    LifecycleEvent::SessionInfoChanged { name },
                )
                .await;
            }
            continue;
        }
        if let Request::SelectionChanged { id, session, event } = request {
            if session == args.session
                && runtime.registry.has_model_selection_hooks()
                && let Ok(session) = Session::snapshot(&args.session)
                && session.host_binding().is_none()
                && matches!(
                    event,
                    LifecycleEvent::ModelSelect { .. } | LifecycleEvent::ThinkingLevelSelect { .. }
                )
            {
                if let Some(hooks) = rpc_selection_hooks {
                    let thinking = matches!(event, LifecycleEvent::ThinkingLevelSelect { .. });
                    let result = match hooks.enqueue(event, session.extension_states(), session.session_id()) {
                        Ok(_) if thinking => Ok(()),
                        Ok(mut completion) => loop {
                            // A model selection can wait for an earlier thinking callback.
                            // Keep the idle journal owner draining requests until both settle.
                            tokio::select! {
                                result = &mut completion => break result.unwrap_or(Err(Error::Cancelled)),
                                _ = wait_for_stopping(&stopping) => break Err(Error::Cancelled),
                                Some(input) = queued.recv() => {
                                    let capacity = queued.max_capacity();
                                    let pending = std::iter::from_fn(|| queued.try_recv().ok()).take(capacity);
                                    match apply_idle_inputs(&args, &snapshot, &active, std::iter::once(input).chain(pending), &mut resume_inputs, None) {
                                        Ok((_, trigger)) => pending_discovery_trigger = trigger,
                                        Err(error) => output(json!({"type":"error","message":error.to_string()})),
                                    }
                                }
                            }
                        },
                        Err(error) => Err(error),
                    };
                    let mut notification = json!({"type":"selection_notified","id":id});
                    if let Err(error) = result {
                        notification["error"] = json!(error.to_string());
                    }
                    output(notification);
                    continue;
                }
                tokio::select! {
                    _ = notify_session_lifecycle(&args, &runtime, &snapshot, event) => (),
                    _ = wait_for_stopping(&stopping) => (),
                }
            }
            output(json!({"type":"selection_notified","id":id}));
            continue;
        }
        if let Request::IdleClearQueue { id, ready } = request {
            let result = clear_idle_queue(
                &args,
                &snapshot,
                &active,
                IdleQueue {
                    queued: &mut queued,
                    resume_inputs: &mut resume_inputs,
                    pending_trigger: &mut pending_discovery_trigger,
                },
                ready,
                &stop,
            )
            .await;
            control_response("clear_queue", id, result);
            continue;
        }
        if let Request::Configure {
            model,
            relay_model_override,
            thinking,
            reported_thinking,
            reported_reasoning,
            session,
        } = request
        {
            let session = args.canonical_resume_path(session);
            let previous_session = args.session.clone();
            let switched = previous_session != session;
            if switched {
                resume_inputs.ids.clear();
                resume_inputs.acknowledge_prompts();
                post_run_inputs.clear();
                ui.clear_chrome_renderers().await;
                share_ready.send_replace(false);
                if runtime.registry.has_resource_discovery_hooks() {
                    resources_ready.send_replace(false);
                }
                notify_session_lifecycle(
                    &args,
                    &runtime,
                    &snapshot,
                    LifecycleEvent::SessionShutdown {
                        reason: SessionShutdownReason::Resume,
                        target_session_file: Some(session.clone()),
                    },
                )
                .await;
            }
            let model_changed = args.model != model;
            args.model = model;
            args.model_profiles.relay_model_override = relay_model_override;
            if args.uses_llama_chat_router() {
                let cache_policy = if model_changed && args.llama_chat_model().is_none() {
                    LlamaCachePolicy::ReadWrite
                } else {
                    LlamaCachePolicy::ReadOnly
                };
                args.refresh_llama_chat_catalog(cache_policy).await;
            }
            args.thinking_profile = (reported_thinking || reported_reasoning.is_some())
                .then(|| (args.model.clone(), Vec::new(), reported_reasoning));
            args.thinking = thinking;
            if args.uses_llama_chat_router() {
                super::thinking::adjust(&mut args);
            }
            args.session = session;
            runtime.configure_model_options(&args, reported_thinking)?;
            model_reports_thinking = reported_thinking;
            refresh_snapshot(&snapshot, &args.open_session()?);
            if switched {
                runtime.registry.clear_dynamic_tools();
                ui.refresh_themes(&base_theme_paths);
                notify_worker_start(
                    &args,
                    &runtime,
                    &snapshot,
                    SessionStartReason::Resume,
                    Some(previous_session),
                    None,
                )
                .await?;
                let mut session = Session::snapshot(&args.session)?;
                if session.host_binding().is_none() {
                    session = args.open_session()?;
                }
                let discovered = runtime
                    .discover_resources_observed(
                        &args,
                        &mut session,
                        pi_rs::ResourceDiscoveryReason::Startup,
                        &mut |event| observe_snapshot(event, args.trace, &snapshot),
                    )
                    .await?;
                *render_registry.lock().expect("tool renderer registry") = runtime.registry.clone();
                refresh_snapshot(&snapshot, &session);
                pending_discovery_trigger = pending_worker_run(&session);
                drop(session);
                *shared_resources.lock().expect("resource catalog") = runtime.resources.clone();
                *command_catalog.lock().expect("command catalog") = runtime.command_catalog(&args);
                if runtime.registry.has_resource_discovery_hooks() {
                    ui.refresh_themes(&runtime.resources.themes);
                    output(json!({"type":"resources_discovered","resources":discovered}));
                }
                resources_ready.send_replace(true);
            }
            {
                let mut snapshot = snapshot.lock().expect("session snapshot");
                snapshot.share_base = Some(Arc::new(runtime.share_base()));
                snapshot.revision = snapshot.revision.wrapping_add(1);
            }
            share_ready.send_replace(true);
            continue;
        }
        post_run_inputs.clear();
        let idle_callback_operation = matches!(
            &request,
            Request::BranchSummary { .. } | Request::Compact { .. }
        );
        #[cfg(debug_assertions)]
        let test_pause_after_trigger = matches!(&request, Request::TriggerCustom { .. });
        let resume_queued = matches!(
            &request,
            Request::Prompt { .. }
                | Request::TriggerCustom { .. }
                | Request::Compact { .. }
                | Request::Review { .. }
                | Request::Extension { .. }
        );
        let compact_response = match &request {
            Request::Compact { rpc: true, id, .. } => Some(id.clone()),
            _ => None,
        };
        let mut prompt_response = match &request {
            Request::Prompt { rpc: true, id, .. } => Some(id.clone()),
            _ => None,
        };
        let queued_prompt = matches!(&request, Request::Prompt { queued_only: true, .. });
        if queued_prompt {
            resume_inputs.ids.clear();
        } else {
            // An intervening operation keeps these inputs on the ordinary queue.
            resume_inputs.acknowledge_prompts();
        }
        let preflight = match &request {
            Request::Prompt { preflight, .. } => preflight.clone(),
            _ => None,
        };
        let mut input_handled = false;
        let rpc_agent = prompt_response.is_some()
            || (args.mode == Some(super::OutputMode::Rpc)
                && (queued_prompt || matches!(&request, Request::TriggerCustom { .. })));
        let mut started = !rpc_agent;
        let mut agent_preflight = rpc_agent && queued_prompt;
        let mut rpc_preflight_input_id = None;
        let mut compact_result = serde_json::Value::Null;
        let cancel = CancellationToken::new();
        let session_id = snapshot.lock().expect("session snapshot").session_id();
        let (live_model, rpc_operation, preflight) = {
            let mut state = active.lock().expect("worker control");
            state.token = Some(cancel.clone());
            state.set_agent_input_active(false);
            state.input_image_profile = args.model_image_resize();
            let reserved = request.rpc_operation();
            state.rpc_operation = rpc_phase.as_ref().map(|phase| {
                if let Some(operation) = reserved {
                    phase.activate(operation);
                    operation
                } else if scheduled
                    && matches!(
                        &request,
                        Request::Prompt { rpc: true, .. } | Request::Compact { rpc: true, .. }
                    )
                    && phase.snapshot().0 != 0
                {
                    // Direct serve clients predating reservation IDs can
                    // still supply the current shared operation.
                    let operation = phase.snapshot().0;
                    phase.activate(operation);
                    operation
                } else {
                    phase.begin()
                }
            });
            let preflight = preflight.or_else(|| {
                (rpc_agent && state.rpc_operation.is_some())
                    .then(|| Arc::new(RpcPromptPreflight::new(state.rpc_operation)))
            });
            state.rpc_prompt_preflight = preflight.clone();
            if let Some(operation) = state.rpc_operation {
                state.queued_rpc_operations.remove(&operation);
                if state.pending_rpc_cancels.remove(&operation) {
                    cancel.cancel();
                }
            }
            state.live_model = (rpc_agent
                || (args.terminal_managed_worker && matches!(&request, Request::Prompt { .. })))
            .then(|| {
                let mut run = LiveModelRun::new(
                    &args,
                    rpc_agent,
                    session_id,
                    Some(&runtime),
                );
                if let Some(hooks) = rpc_selection_hooks.filter(|_| rpc_agent) {
                    run.control = pi_rs::LiveModelControl::with_catalog_usage(hooks.catalog_usage.clone());
                }
                run
            });
            if scheduled {
                state.queued = state.queued.saturating_sub(1);
            }
            if std::mem::take(&mut state.pending_cancel) || stopping.load(Ordering::SeqCst) {
                cancel.cancel();
            }
            (
                state.live_model.as_ref().map(|run| run.control.clone()),
                state.rpc_operation,
                preflight,
            )
        };
        if rpc_agent {
            output(json!({"type":"agent_preparing","_rpc_operation":rpc_operation}));
        } else {
            output(
                json!({"type":"agent_started","thinking":args.thinking.as_deref().unwrap_or("off"),"_rpc_operation":rpc_operation}),
            );
        }
        let mut completed_shells = Vec::new();
        let mut run_session = None;
        let mut retry_wait_cancelled = false;
        let mut cache_capture = super::cache_warming::Capture::new(
            &args,
            matches!(&request, Request::Prompt { .. }),
            cache.clone(),
            runtime.provider.mcp_catalog.clone(),
        );
        let extension_input_enabled = matches!(
            &request,
            Request::Prompt { .. } | Request::Extension { .. } | Request::TriggerCustom { .. }
        );
        // The worker operation carries the complete command state. Pin it
        // before either task-local scope so wrapping and polling it cannot
        // copy that state through several Windows debug stack frames.
        let operation = Box::pin(async {
            if matches!(&request, Request::McpStatus { inspect: false }) {
                prepare_worker_mcp(&mut runtime, &args, ui.as_ref(), &cancel, false, None).await?;
            }
            let session = run_session.insert(args.open_session()?);
            let command_scope = extension_input_enabled
                .then(|| session.active_extension_command_scope(cancel.clone()));
            let begin_prompt_preparation = || {
                let mut control = active.lock().expect("worker control");
                if cancel.is_cancelled() || (rpc_agent && shutdown_prompt.is_cancelled()) {
                    return Err(Error::Cancelled);
                }
                control.rpc_prompt_preparing = rpc_agent;
                Ok(())
            };
            let accept_prompt_start = || {
                let mut control = active.lock().expect("worker control");
                // Serialize accepting the start with shutdown. Once accepted,
                // the operation follows the normal worker shutdown path.
                if cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                control.rpc_prompt_preparing = false;
                let adopted = control
                    .live_model
                    .as_ref()
                    .and_then(|run| run.rpc_adopted.as_ref())
                    .map(|adopted| adopted.lock().expect("adopted RPC model"));
                let selected = adopted
                    .as_deref()
                    .and_then(Option::as_ref)
                    .map_or(&args, |(selected, _, _)| selected);
                Ok(selected.thinking.as_deref().unwrap_or("off").to_owned())
            };
            session.set_auto_compaction_control(runtime.auto_compaction.clone());
            session.set_retry_control(runtime.retry.clone());
            if let Some(control) = &live_model {
                session.set_live_model_control(control.clone());
            }
            if session.host_binding().is_some() {
                return Err(Error::Session(
                    "a managed session must be opened by its host".into(),
                ));
            }
            if session.working_directory().is_none() {
                session.set_working_directory(&args.workspace)?;
            }
            args.record_automatic_model_selection(session)?;
            if args.worker_settings_stdin {
                initialize_queue_modes_from_settings(session, &args.settings)?;
            } else {
                let mut queue_args = args.clone();
                let _ = initialize_queue_modes(session, &mut queue_args)?;
            }
            let refreshed = {
                let mut snapshot = snapshot.lock().expect("session snapshot");
                let entries = snapshot.refresh(session);
                snapshot.share_base = Some(Arc::new(runtime.share_base()));
                entries
            };
            emit_refreshed_entries(refreshed);
            *render_registry.lock().expect("tool renderer registry") = runtime.registry.clone();
            cache_capture.initialize(session, &runtime.registry);
            let agent = runtime.agent(&args, session);
            let mut tool_model_context = live_model
                .as_ref()
                .map(|_| runtime.live_tool_model_context(&args, session));
            let mut summary_request = false;
            let mut observer = |event: pi_rs::Notification<'_>| {
                match &event {
                    pi_rs::Notification::RunStarted { .. } => retry_wait_cancelled = false,
                    pi_rs::Notification::ToolInventory {
                        phase: pi_rs::ToolInventoryPhase::RequestPreparation,
                        ..
                    } if rpc_agent => {
                        output(json!({"type":super::rpc_events::REQUEST_PREPARATION_EVENT}));
                    }
                    pi_rs::Notification::Committed(record) => {
                        if let (pi_rs::Event::Run { state, .. }, Some(run_id)) =
                            (&record.event, record.run_id)
                        {
                            retry_wait_cancelled = *state == pi_rs::RunState::Cancelled
                                && pi_rs::record_event_metadata(record.id)
                                    .is_some_and(|metadata| metadata["retryWaitCancelled"] == true);
                            let mut control = active.lock().expect("worker control");
                            if *state == pi_rs::RunState::Running {
                                if let Some(scope) = &command_scope {
                                    control.begin_model_run(
                                        rpc_phase.as_deref(),
                                        run_id,
                                        scope.clone(),
                                    );
                                }
                            } else {
                                // The terminal record precedes the idle agent_end hook.
                                control.end_model_run(run_id, rpc_phase.as_deref());
                            }
                        }
                        let live = pi_rs::observed_live_model();
                        let selection = match (&record.event, live.as_ref()) {
                            (pi_rs::Event::ModelSelected { .. }, Some(live)) => Some(live),
                            (pi_rs::Event::SourceEntry { format, .. }, Some(live))
                                if format == "pi-rs:request-identity" =>
                            {
                                Some(live)
                            }
                            _ => None,
                        };
                        let profile = selection.and_then(|selected| live_tool_profile(&args, selected));
                        let tool_model = if let Some(selection) = selection {
                            Some((
                                profile.as_deref().unwrap_or(&args),
                                selection.provider.as_str(),
                                selection.model.as_str(),
                                selection.thinking.as_deref(),
                            ))
                        } else if let pi_rs::Event::ModelSelected {
                            provider,
                            model,
                            thinking,
                        } = &record.event
                        {
                            Some((
                                &args,
                                provider
                                    .as_deref()
                                    .unwrap_or(super::providers::Provider::Ollama.id()),
                                model.as_str(),
                                thinking.as_deref(),
                            ))
                        } else {
                            None
                        };
                        if let Some((profile_args, provider, model, thinking)) = tool_model {
                            active.lock().expect("worker control").input_image_profile =
                                profile_args.model_profiles.provider(provider).and_then(
                                    |provider| {
                                        profile_args.model_image_resize_for(&provider, model)
                                    },
                                );
                            if let Some(update) = tool_model_context.as_mut() {
                                // Terminal selections publish their captured chat catalog in
                                // the apply callback. Keep the notification path for RPC.
                                let update_chat_catalog = selection.is_none() || rpc_agent;
                                update(
                                    profile_args,
                                    provider,
                                    model,
                                    thinking,
                                    update_chat_catalog,
                                );
                            }
                        }
                    }
                    pi_rs::Notification::RunEnded {
                        run_id,
                        succeeded,
                        error,
                    } => {
                        if rpc_agent {
                            output(json!({
                                "type":super::rpc_events::RUN_ENDED_EVENT,
                                "runId":run_id,"success":succeeded,"errorMessage":error
                            }));
                        }
                        let mut control = active.lock().expect("worker control");
                        control.end_model_run(*run_id, rpc_phase.as_deref());
                        if rpc_agent {
                            // The run and its end hooks have settled. A chained
                            // trigger must pass prompt preparation again.
                            control.rpc_prompt_preparing = true;
                            if shutdown_prompt.is_cancelled() {
                                cancel.cancel();
                            }
                        }
                    }
                    _ => {}
                }
                snapshot
                    .lock()
                    .expect("session snapshot")
                    .track_share_event(&event, &mut summary_request);
                cache_capture.observe(&event);
                observe_snapshot(event, args.trace, &snapshot);
            };
            if args.remote_approvals
                && matches!(
                    &request,
                    Request::Prompt {
                        queued_only: false,
                        remote: false,
                        ..
                    } | Request::Extension { .. }
                        | Request::Review { .. }
                )
            {
                super::acp::permission::turn_starts(
                    session,
                    pending_worker_run(session).is_some(),
                );
            }
            match request {
                Request::TriggerCustom { run_id } => {
                    if pending_worker_run(session) != Some(run_id) {
                        return Err(Error::Session("run is no longer pending".into()));
                    }
                    if rpc_agent && session.pending_before_agent_start_run() == Some(run_id) {
                        rpc_preflight_input_id = Some(run_id);
                    }
                    if startup_run.is_none() {
                        begin_prompt_preparation()?;
                    }
                    let agent = prepare_worker_run(
                        &mut runtime,
                        &args,
                        ui.as_ref(),
                        &cancel,
                        rpc_agent.then_some(&shutdown_prompt),
                        session,
                        &snapshot,
                        &mut observer,
                    )
                    .await?;
                    *render_registry.lock().expect("tool renderer registry") =
                        agent.registry.clone();
                    agent_preflight = rpc_agent;
                    let answer = Box::pin(agent.run_correlated_for_worker(
                        session,
                        run_id,
                        None,
                        false,
                        &mut queued,
                        &cancel,
                        &mut |run_id| {
                            let thinking = accept_prompt_start()?;
                            if rpc_agent {
                                started = true;
                                output(json!({"type":"agent_started","runId":run_id,"thinking":thinking,"_rpc_operation":rpc_operation}));
                            }
                            Ok(())
                        },
                        &mut |event| match event {
                            pi_rs::AgentEvent::Notification(event) => observer(event),
                            event if args.trace => {
                                let mut event = super::agent_stream_event_json(event);
                                if args.mode == Some(super::OutputMode::Rpc) {
                                    super::attach_redacted_reasoning(&mut event);
                                }
                                output(super::trace_agent_event_json(event));
                            }
                            _ => {}
                        },
                    ))
                    .await?;
                    output(json!({"type":"answer","content":answer}));
                }
                Request::Prompt {
                    mut content,
                    mut images,
                    queued_only,
                    require_command,
                    command_probe,
                    rpc,
                    ..
                } => {
                    if session.pending_before_agent_start_run().is_some() {
                        return Err(Error::Session(
                            "resume the pending run preflight before submitting a prompt".into(),
                        ));
                    }
                    // As in upstream pi, a new prompt continues past an
                    // interrupted tool call instead of staying blocked.
                    let closed = session.close_interrupted_tools()?;
                    for record in &session.records()[session.records().len() - closed..] {
                        observer(pi_rs::Notification::Committed(record));
                    }
                    let mut queued_start_model = None;
                    if queued_only {
                        begin_prompt_preparation()?;
                        if session.queued_inputs().is_empty()
                            && !session.queued_custom_messages().iter().any(|(_, message)| {
                                matches!(
                                    message.delivery,
                                    pi_rs::CustomMessageDelivery::Steer
                                        | pi_rs::CustomMessageDelivery::FollowUp
                                )
                            })
                        {
                            return Ok(());
                        }
                    }
                    let command_probe = command_probe
                        .as_deref()
                        .filter(|_| args.terminal_managed_worker && !rpc);
                    use pi_rs::ExtensionCommandSubmission as Submission;
                    let mut extension_input = false;
                    if let Some(input) = command_probe.or(content.as_deref()) {
                        let dispatched = match agent
                            .try_conversation_command(session, input, rpc, &cancel, &mut observer)
                            .await
                        {
                            Ok(None) => agent.try_extension_command_with_submission(
                                session,
                                input,
                                rpc,
                                &mut observer,
                            ),
                            handled => handled,
                        };
                        match dispatched {
                            Err(pi_rs::CommandDispatchError::Callback { id, message }) => {
                                let name = input
                                    .split_whitespace()
                                    .next()
                                    .unwrap_or(input)
                                    .trim_start_matches('/');
                                output(
                                    json!({"type":"extension_error","extension":id,"extensionPath":format!("command:{name}"),"event":"command","message":message}),
                                );
                                return Ok(());
                            }
                            Err(pi_rs::CommandDispatchError::Other(error)) => return Err(error),
                            Ok(Some(submission)) => {
                                let starts_run = match submission {
                                    Submission::Handled => false,
                                    Submission::TriggerCustomMessage => {
                                        content = None;
                                        images.clear();
                                        true
                                    }
                                    Submission::UserMessage(input) => {
                                        if let Some(input) = agent
                                            .prepare_extension_user_input_in_session(
                                                session,
                                                input,
                                                &cancel,
                                                &mut observer,
                                            )
                                            .await?
                                        {
                                            content = Some(input.text);
                                            images = input.images;
                                            extension_input = true;
                                            true
                                        } else {
                                            pending_discovery_trigger = session.pending_custom_trigger();
                                            false
                                        }
                                    }
                                };
                                if let Some(id) = prompt_response.take() {
                                    control_response(
                                        "prompt",
                                        id,
                                        Ok(json!({"disposition":"handled"})),
                                    );
                                }
                                if !starts_run {
                                    return Ok(());
                                }
                            }
                            Ok(None) => {
                                if let Some(probe) = command_probe {
                                    if runtime.resources.has_prompt_command(probe) {
                                        content = Some(probe.to_owned());
                                    } else if let Some(input) = content.as_deref() {
                                        output(json!({"type":"prompt_fallback","content":input}));
                                    }
                                }
                            }
                        }
                    }
                    // The parent left a slash prompt's images for this side of
                    // the command match.
                    if !extension_input
                        && command_probe
                            .or(content.as_deref())
                            .is_some_and(|input| input.starts_with('/'))
                        && let Some(profile) = args.model_image_resize()
                    {
                        images = images
                            .into_iter()
                            .map(|image| normalize_content(image, profile))
                            .collect::<Result<Vec<_>>>()?;
                    }
                    if !extension_input
                        && runtime.registry.has_input_hooks()
                        && (content.is_some() || !images.is_empty())
                    {
                        let event = pi_rs::InputEvent {
                            text: content.take().unwrap_or_default(),
                            images,
                            source: if args.mode == Some(super::OutputMode::Rpc) {
                                pi_rs::InputSource::Rpc
                            } else {
                                pi_rs::InputSource::Interactive
                            },
                            streaming_behavior: None,
                        };
                        let prepared = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(Error::Cancelled),
                            result = runtime.registry.prepare_input_in_session(
                                event, session, &mut observer,
                            ) => result?,
                        };
                        let Some(prepared) = prepared else {
                            pending_discovery_trigger = session.pending_custom_trigger();
                            input_handled = true;
                            return Ok(());
                        };
                        content = Some(prepared.text);
                        images = prepared.images;
                    }
                    let mut content = content
                        .map(|input| {
                            if extension_input {
                                return Ok(input);
                            }
                            let expanded = runtime.resources.expand(&input);
                            if require_command && expanded.is_none() {
                                return Err(Error::Config("Unknown command. Use /help.".into()));
                            }
                            Ok(expanded.unwrap_or(input))
                        })
                        .transpose()?;
                    if images.is_empty()
                        && content
                            .as_ref()
                            .is_some_and(|content| content.trim().is_empty())
                    {
                        return Err(Error::Config("empty user input".into()));
                    }
                    // Let an input hook acknowledge a handled prompt before
                    // rejecting a continuation after shutdown.
                    if !queued_only {
                        begin_prompt_preparation()?;
                    }
                    let agent = prepare_worker_run(
                        &mut runtime,
                        &args,
                        ui.as_ref(),
                        &cancel,
                        rpc_agent.then_some(&shutdown_prompt),
                        session,
                        &snapshot,
                        &mut observer,
                    )
                    .await?;
                    *render_registry.lock().expect("tool renderer registry") =
                        agent.registry.clone();
                    if queued_only {
                        let mut observe_delivery = |event: pi_rs::Notification<'_>| {
                            // Delivery can commit input before returning Cancelled.
                            if let pi_rs::Notification::Committed(record) = &event {
                                match &record.event {
                                    pi_rs::Event::User {
                                        input_id: Some(id), ..
                                    }
                                    | pi_rs::Event::UserWithImages {
                                        input_id: Some(id), ..
                                    } => {
                                        agent_preflight = false;
                                        if prompt_response.is_none() {
                                            prompt_response = resume_inputs.take_prompt(*id);
                                        }
                                    }
                                    pi_rs::Event::CustomMessageDelivered { .. } => {
                                        agent_preflight = false;
                                    }
                                    _ => {}
                                }
                            }
                            observer(event);
                        };
                        let delivered = if rpc_agent {
                            agent
                                .apply_rpc_queued_inputs(session, &cancel, &mut observe_delivery)
                                .await?
                        } else if live_model.is_some() && args.settings.resize_model_images()
                        {
                            let (delivered, model) = agent
                                .apply_worker_queued_inputs(session, &cancel, &mut observe_delivery)
                                .await?;
                            queued_start_model = model;
                            delivered
                        } else {
                            agent
                                .apply_queued_inputs_with_lifecycle(
                                    session,
                                    &cancel,
                                    &mut observe_delivery,
                                )
                                .await?
                        };
                        // Other prompts are already queued, even if this batch
                        // starts a model run for an earlier steering input.
                        resume_inputs.acknowledge_prompts();
                        if !delivered {
                            return Ok(());
                        }
                        begin_prompt_preparation()?;
                    } else {
                        agent_preflight = rpc_agent;
                    }
                    let run_id = Uuid::new_v4();
                    if !rpc_agent && !extension_input && !images.is_empty() {
                        agent
                            .append_prompt_with_images(
                                session,
                                content.take().unwrap_or_default(),
                                std::mem::take(&mut images),
                                run_id,
                                &cancel,
                                &mut observer,
                            )
                            .await?;
                        observer(pi_rs::Notification::Committed(
                            session.records().last().expect("appended user input"),
                        ));
                    }
                    let mut on_started = |run_id| {
                        let thinking = accept_prompt_start()?;
                        if rpc_agent {
                            if !started && let Some(id) = prompt_response.take() {
                                control_response(
                                    "prompt",
                                    id,
                                    Ok(json!({"disposition":"started"})),
                                );
                            }
                            started = true;
                            output(
                                json!({"type":"agent_started","runId":run_id,"thinking":thinking,"_rpc_operation":rpc_operation}),
                            );
                        }
                        Ok(())
                    };
                    let mut observe_run = |event: pi_rs::AgentEvent<'_>| match event {
                        pi_rs::AgentEvent::Notification(event) => observer(event),
                        event if args.trace => {
                            let mut event = super::agent_stream_event_json(event);
                            if args.mode == Some(super::OutputMode::Rpc) {
                                super::attach_redacted_reasoning(&mut event);
                            }
                            output(super::trace_agent_event_json(event));
                        }
                        _ => {}
                    };
                    let extension_image = extension_input && !images.is_empty();
                    let input = if images.is_empty() {
                        content.map(|text| (text, images))
                    } else {
                        Some((content.unwrap_or_default(), images))
                    };
                    if rpc_agent && extension_image {
                        // A cancelled image preflight can still commit this input.
                        rpc_preflight_input_id = Some(run_id);
                    }
                    let answer = Box::pin(agent.run_correlated_for_worker_with_queue(
                        session,
                        run_id,
                        input,
                        extension_image,
                        queued_start_model,
                        &mut queued,
                        &cancel,
                        &mut on_started,
                        &mut observe_run,
                    ))
                    .await?;
                    output(json!({"type":"answer","content":answer}));
                }
                Request::Extension {
                    extension_id,
                    command,
                    arguments,
                } => {
                    use pi_rs::ExtensionCommandSubmission as Submission;
                    let submission = match agent
                        .conversation_command(
                            session,
                            &extension_id,
                            &command,
                            &arguments,
                            false,
                            &cancel,
                            &mut observer,
                        )
                        .await
                        .map_err(pi_rs::CommandDispatchError::into_error)?
                    {
                        Some(submission) => submission,
                        None => agent.extension_command_with_submission(
                            session,
                            &extension_id,
                            &command,
                            &arguments,
                            &mut observer,
                        )?,
                    };
                    let input = match submission {
                        Submission::Handled => return Ok(()),
                        Submission::TriggerCustomMessage => None,
                        Submission::UserMessage(input) => {
                            let Some(input) = agent
                                .prepare_extension_user_input_in_session(
                                    session,
                                    input,
                                    &cancel,
                                    &mut observer,
                                )
                                .await?
                            else {
                                pending_discovery_trigger = session.pending_custom_trigger();
                                return Ok(());
                            };
                            Some((input.text, input.images))
                        }
                    };
                    let agent = prepare_worker_run(
                        &mut runtime,
                        &args,
                        ui.as_ref(),
                        &cancel,
                        None,
                        session,
                        &snapshot,
                        &mut observer,
                    )
                    .await?;
                    *render_registry.lock().expect("tool renderer registry") =
                        agent.registry.clone();
                    let run_id = Uuid::new_v4();
                    let answer = Box::pin(agent.run_correlated_for_worker(
                        session,
                        run_id,
                        input,
                        true,
                        &mut queued,
                        &cancel,
                        &mut |_| Ok(()),
                        &mut |event| match event {
                            pi_rs::AgentEvent::Notification(event) => observer(event),
                            event if args.trace => {
                                let mut event = super::agent_stream_event_json(event);
                                if args.mode == Some(super::OutputMode::Rpc) {
                                    super::attach_redacted_reasoning(&mut event);
                                }
                                output(super::trace_agent_event_json(event));
                            }
                            _ => {}
                        },
                    ))
                    .await?;
                    output(json!({"type":"answer","content":answer}));
                }
                Request::Compact {
                    summary: Some(summary),
                    keep_turns,
                    ..
                } => {
                    agent
                        .compact_with_host_and_inputs(
                            session,
                            Compaction {
                                summary,
                                keep_turns,
                            },
                            &cancel,
                            &mut observer,
                            &mut queued,
                        )
                        .await?
                }
                Request::Compact {
                    summary: None,
                    keep_turns,
                    instructions,
                    use_token_settings,
                    ..
                } => {
                    let tokens_before = session.estimated_context_tokens();
                    let previous_records = session.records().len();
                    if use_token_settings {
                        agent
                            .summarize_configured(
                                session,
                                &cancel,
                                &mut observer,
                                Some(&mut queued),
                                instructions.as_deref(),
                            )
                            .await?;
                    } else {
                        agent
                            .summarize_with_instructions(
                                session,
                                keep_turns,
                                &cancel,
                                &mut observer,
                                Some(&mut queued),
                                instructions.as_deref(),
                            )
                            .await?;
                    }
                    if let Some(record) = session.records()[previous_records..]
                        .iter()
                        .rfind(|record| matches!(record.event, pi_rs::Event::Compacted { .. }))
                        && let pi_rs::Event::Compacted {
                            summary,
                            retain_from,
                            tokens_before: recorded_tokens,
                            ..
                        } = &record.event
                    {
                        compact_result = json!({
                            "summary": summary,
                            "firstKeptEntryId": retain_from.unwrap_or(record.id).to_string(),
                            "tokensBefore": recorded_tokens.unwrap_or(tokens_before),
                            "estimatedTokensAfter": session.estimated_context_tokens(),
                        });
                        super::rpc_entries::add_summary_usage(
                            &mut compact_result,
                            session.records(),
                            record,
                        );
                        if let Some(details) = session
                            .record_metadata(record.id)
                            .and_then(|metadata| metadata.get("details"))
                        {
                            compact_result["details"] = details.clone();
                        }
                    }
                }
                Request::BranchSummary {
                    selected,
                    instructions,
                    reserve_tokens,
                    summarize,
                } => {
                    Box::pin(agent.navigate_tree(
                        session,
                        selected,
                        summarize.then_some(pi_rs::BranchSummaryOptions {
                            instructions: instructions.as_deref(),
                            reserve_tokens,
                        }),
                        &cancel,
                        &mut observer,
                    ))
                    .await?;
                }
                Request::McpStatus { inspect } => {
                    if inspect {
                        runtime.manage_mcp(&args, &ui, &cancel).await?;
                    } else {
                        runtime.mcp_status(&args).await?;
                    }
                }
                Request::Review {
                    child,
                    from_record,
                    resume,
                    task,
                } => {
                    let mut child = Session::open(child)?;
                    child.set_auto_compaction_control(runtime.auto_compaction.clone());
                    child.set_retry_control(runtime.retry.clone());
                    let review = pi_rs_review::Review {
                        task: &task,
                        from_record,
                        resume,
                        timeout: std::time::Duration::from_secs(args.model_timeout_secs),
                        output_budget: args.output_budget,
                        allowed_tools: ["read_text", "lookup_order", "read", "grep", "find", "ls"]
                            .into_iter()
                            .filter(|name| runtime.registry.has_tool(name))
                            .map(str::to_owned)
                            .collect(),
                    };
                    let parent_id = session.session_id();
                    let child_id = child.session_id();
                    let mut child_observer = |event: pi_rs::Notification<'_>| {
                        if let pi_rs::Notification::Committed(record) = event {
                            let mut event = if args.trace {
                                json!({"type":"record","record":record})
                            } else {
                                super::metadata(record)
                            };
                            event["review_parent_session"] = json!(parent_id);
                            event["review_child_session"] = json!(child_id);
                            output(event);
                        }
                    };
                    let answer = review
                        .run_with_controls(
                            &agent,
                            session,
                            &mut child,
                            &cancel,
                            &mut child_observer,
                            Some(pi_rs_review::ReviewControls {
                                inputs: &mut queued,
                                observer: &mut observer,
                            }),
                        )
                        .await?;
                    output(
                        json!({"type":"review_answer","content":answer,"child_session":child.session_id(),"parent_session":session.session_id()}),
                    );
                }
                _ => return Err(Error::Config("invalid worker operation".into())),
            }
            Ok::<(), Error>(())
        });
        let auto_resize = args.settings.resize_model_images();
        let admitted_control = active.clone();
        let operation = pi_rs::with_admitted_queue_image_preparer(
            move |mut text, mut images| {
                let profile = admitted_control
                    .lock()
                    .expect("worker control")
                    .queued_image_profile();
                async move {
                    // RPC and terminal attachments already passed the admission
                    // checks. A model switch or input hook can change their fit.
                    resize_extension_images(&mut text, &mut images, profile, auto_resize).await?;
                    Ok((text, images))
                }
            },
            operation,
        );
        let image_control = active.clone();
        let operation = pi_rs::with_user_image_preparer(
            move |mut text, mut images, delivery| {
                let profile = match delivery {
                    // A staged route has already been applied by the journal owner.
                    pi_rs::UserImagePreparation::Initial(_) => {
                        image_control.lock().expect("worker control").input_image_profile
                    }
                    pi_rs::UserImagePreparation::Queued => {
                        image_control.lock().expect("worker control").queued_image_profile()
                    }
                };
                async move {
                    resize_extension_images(&mut text, &mut images, profile, auto_resize).await?;
                    Ok((text, images))
                }
            },
            operation,
        );
        let operation = pi_rs::with_before_settle_error_callback(
            move |error| {
                if rpc_agent {
                    output(super::rpc_events::before_settle_error_event(error));
                }
            },
            operation,
        );
        let operation_phase = rpc_phase.clone();
        let operation_control = active.clone();
        let mut operation = Box::pin(pi_rs::with_agent_run_activity_callback(
            move |activity| {
                let mut control = operation_control.lock().expect("worker control");
                let phase = match activity {
                    pi_rs::AgentRunActivity::Active => {
                        control.set_agent_input_active(extension_input_enabled);
                        1
                    }
                    pi_rs::AgentRunActivity::StartHooksCompleted(id) => {
                        if let Some(phase) = &operation_phase
                            && let Some(run) = control.model_run.as_ref().filter(|run| run.id == id)
                        {
                            phase.mark_model_run_started(run.generation);
                        }
                        return;
                    }
                    pi_rs::AgentRunActivity::Settled => {
                        control.clear_model_run(operation_phase.as_deref());
                        2
                    }
                };
                if let (Some(rpc_phase), Some(operation)) = (&operation_phase, rpc_operation) {
                    rpc_phase.set_phase(operation, phase);
                }
            },
            operation,
        ));
        let mut pending_usage = None;
        let mut result = loop {
            tokio::select! {
                result = &mut operation => break result,
                receipt = cache.wait(), if pending_usage.is_none() => {
                    if let Some(input) = receipt.and_then(|receipt| receipt.account(&cache))
                        && let Err(mpsc::error::TrySendError::Full(input)) = inputs.try_send(input)
                    {
                        pending_usage = Some(input);
                    }
                }
                permit = inputs.reserve(), if pending_usage.is_some() && !cache.is_parked() => {
                    if let Ok(permit) = permit && !cache.is_parked() {
                        permit.send(pending_usage.take().expect("pending cache usage"));
                    }
                }
                Some(shell) = shell_results.recv(), if completed_shells.len() < 32 => {
                    finish_shell(&shell, &active);
                    if let Ok(execution) = shell.result {
                        completed_shells.push(execution);
                    }
                }
            }
        };
        drop(operation);
        // Shutdown can cancel queue preflight before any input is delivered.
        let shutdown_error = result
            .as_ref()
            .err()
            .filter(|_| shutdown_prompt.is_cancelled());
        resume_inputs.finish_prompts(shutdown_error);
        let live = {
            let mut state = active.lock().expect("worker control");
            state.token = None;
            state.rpc_prompt_preparing = false;
            state.set_agent_input_active(false);
            state.rpc_operation = None;
            state.clear_model_run(rpc_phase.as_deref());
            if let (Some(phase), Some(operation)) = (&rpc_phase, rpc_operation)
                && compact_response.is_none()
            {
                phase.set_phase(operation, 0);
            }
            state.live_model.take()
        };
        let adopted = if let Some(live) = live {
            settle_live_model(live, &args, &snapshot, run_session.as_mut())
        } else {
            None
        };
        snapshot
            .lock()
            .expect("session snapshot")
            .settle_share_context();
        if let (Some(input), Some(session)) = (pending_usage, run_session.as_mut()) {
            let recorded = input.apply(session, &mut |event| {
                observe_snapshot(event, args.trace, &snapshot)
            });
            result = result.and(recorded);
        }
        cache_capture.settle(
            run_session
                .as_ref()
                .filter(|_| result.is_ok() && completed_shells.is_empty() && adopted.is_none()),
        );
        drop(cache_capture);
        if let Some((selected, adapter, reported_thinking)) = adopted {
            args = selected;
            model_reports_thinking = reported_thinking;
            runtime.adopt_model(&args, adapter);
        }
        for execution in completed_shells {
            let recorded = match run_session.as_mut() {
                Some(session) => record_shell(session, &execution, &args, &snapshot),
                None => args.open_session().and_then(|mut session| {
                    record_shell(&mut session, &execution, &args, &snapshot)
                }),
            };
            if let Err(error) = recorded {
                output(
                    json!({"type":"error","message":format!("Could not record shell output: {error}")}),
                );
            }
        }
        if idle_callback_operation {
            pending_discovery_trigger = run_session.as_ref().and_then(pending_worker_run);
        }
        // A resumed preflight can have committed its user message in an earlier
        // process. Use the selected branch to verify admission without replaying it.
        let committed_initial_input = !started
            && rpc_preflight_input_id.is_some_and(|input_id| {
                run_session.as_ref().is_some_and(|session| {
                    session.branch().iter().any(|record| {
                        matches!(
                            record.event,
                            pi_rs::Event::User { input_id: Some(id), .. }
                                | pi_rs::Event::UserWithImages { input_id: Some(id), .. }
                                if id == input_id
                        )
                    })
                })
            });
        drop(run_session);
        if result.is_ok()
            && !cancel.is_cancelled()
            && !shutdown_prompt.is_cancelled()
            && let Some(preflight) = preflight
        {
            preflight.handled.store(input_handled, Ordering::Release);
            preflight.completed_run.store(started, Ordering::Release);
        }
        if started && rpc_agent {
            resume_inputs.ids.clear();
        }
        // A message hook can be cancelled after committing the next input,
        // before the model starts. Resume only if that attempt made progress.
        let resumed_input_committed = queued_prompt && !agent_preflight;
        // An explicit abort can leave accepted input queued even if the RPC
        // prompt never started. A cancelled queue resume still needs progress.
        let aborted_rpc_start = rpc_agent
            && !started
            && !queued_prompt
            && cancel.is_cancelled()
            && !shutdown_prompt.is_cancelled()
            && !stopping.load(Ordering::SeqCst)
            && matches!(&result, Err(Error::Cancelled));
        if (started || resumed_input_committed || aborted_rpc_start)
            && resume_queued
            && (result.is_ok() || matches!(&result, Err(Error::Cancelled)))
            && let Ok(session) = args.open_session()
        {
            post_run_inputs.extend(
                session.queued_inputs().into_iter().map(|message| message.input.id),
            );
        }
        if let Some(id) = prompt_response {
            control_response(
                "prompt",
                id,
                result
                    .as_ref()
                    .map(|_| {
                        let disposition = if queued_prompt { "queued" } else { "handled" };
                        json!({"disposition":disposition})
                    })
                    .map_err(|error| Error::Config(error.to_string())),
            );
        } else if compact_response.is_none()
            && let Err(error) = &result
        {
            output(json!({"type":"error","message":error.to_string()}));
        }
        // abort_retry ends the wait without asking to abort the whole agent run.
        // Both operations return Cancelled, but only abort signals the run token.
        let retry_only = retry_wait_cancelled
            && matches!(result, Err(Error::Cancelled))
            && !cancel.is_cancelled();
        let aborted = !retry_only
            && worker_run_aborted(
                &result,
                agent_preflight && !started,
                committed_initial_input || (rpc_agent && started),
                &cancel,
            );
        let mut settlement = json!({
            "type":"agent_settled",
            "success":result.is_ok(),
            "aborted":aborted,
            "started":started,
            "preflight":agent_preflight,
            "_rpc_operation":rpc_operation,
            "_rpc_committed_initial_input":committed_initial_input
        });
        if rpc_agent && let Err(error) = &result {
            settlement["_rpc_error"] = json!(error.to_string());
        }
        output(settlement);
        #[cfg(debug_assertions)]
        if queued_prompt && let Some(path) = &queue_resume_gate {
            let _ = std::fs::write(path.join("queue-resume-settled"), "");
        }
        #[cfg(debug_assertions)]
        if test_pause_after_trigger
            && let Some(path) = std::env::var_os("PI_RS_TEST_RPC_TRIGGER_SETTLED_GATE")
        {
            let path = PathBuf::from(path);
            let _ = std::fs::write(path.join("trigger-settled"), "");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while !path.join("release-trigger").exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
        if let Some(id) = compact_response {
            if let (Some(phase), Some(operation)) = (&rpc_phase, rpc_operation) {
                phase.set_phase(operation, 0);
            }
            control_response_with_operation(
                "compact",
                id,
                result.map(|_| compact_result),
                rpc_operation,
            );
        }
    }
    mcp_notice_cancel.cancel();
    resume_inputs.acknowledge_prompts();
    finish_with_usage(rpc_commands.drain(), &mut queued, &args, &snapshot).await;
    while let Ok(request) = requests.try_recv() {
        if let Request::SessionInfoChanged { session, name } = request
            && session == args.session
        {
            notify_session_lifecycle(&args, &runtime, &snapshot, LifecycleEvent::SessionInfoChanged { name })
                .await;
        }
    }
    ui.clear_chrome_renderers().await;
    cancel_active(&active);
    let shell_pending = active.lock().expect("worker control").shell.is_some();
    if shell_pending && let Some(shell) = shell_results.recv().await {
        save_shell(shell, &args, &snapshot, &active);
    }
    if let Some((hooks, task)) = rpc_selection {
        let forced = active.lock().expect("worker control").force_shutdown;
        finish_with_usage(
            hooks.finish(task, forced, &selection_interrupt),
            &mut queued,
            &args,
            &snapshot,
        )
        .await;
    }
    drop(queued);
    let (reason, target_session_file) = active
        .lock()
        .expect("worker control")
        .shutdown
        .take()
        .unwrap_or((SessionShutdownReason::Quit, None));
    notify_session_lifecycle(
        &args,
        &runtime,
        &snapshot,
        LifecycleEvent::SessionShutdown {
            reason,
            target_session_file,
        },
    )
    .await;
    runtime.close().await
}

#[allow(clippy::too_many_arguments)]
async fn prepare_worker_run<'a>(
    runtime: &'a mut runtime::Runtime,
    args: &'a Cli,
    ui: &dyn pi_rs::ExtensionUi,
    cancel: &CancellationToken,
    shutdown_prompt: Option<&CancellationToken>,
    session: &mut Session,
    snapshot: &Mutex<SessionSnapshot>,
    observer: &mut (dyn FnMut(pi_rs::Notification<'_>) + Send),
) -> Result<pi_rs::Agent<'a>> {
    let preparation = prepare_worker_mcp(runtime, args, ui, cancel, true, shutdown_prompt);
    session.wait_for_tool_catalog(observer, preparation).await?;
    snapshot.lock().expect("session snapshot").share_base = Some(Arc::new(runtime.share_base()));
    // The worker observer may have updated the shell while discovery was pending.
    Ok(runtime.agent_with_current_shell_context(args, session))
}

async fn prepare_worker_mcp(
    runtime: &mut runtime::Runtime,
    args: &Cli,
    ui: &dyn pi_rs::ExtensionUi,
    cancel: &CancellationToken,
    first_prompt: bool,
    shutdown_prompt: Option<&CancellationToken>,
) -> Result<()> {
    let prepare = runtime.prepare_mcp(args, ui, cancel, first_prompt);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Error::Cancelled),
        result = prepare => result,
        // Let preparation that is already ready finish during startup drain.
        _ = async {
            match shutdown_prompt {
                Some(shutdown) => shutdown.cancelled().await,
                None => std::future::pending().await,
            }
        } => Err(Error::Cancelled),
    }
}

async fn finish_with_usage(
    finish: impl std::future::Future<Output = ()>,
    queued: &mut mpsc::Receiver<AgentInput>,
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
) {
    tokio::pin!(finish);
    loop {
        tokio::select! {
            biased;
            _ = &mut finish => break,
            Some(input) = queued.recv() => {
                // Drop unread command inputs to release their journal waiters.
                // Selection callbacks still need their usage writes acknowledged.
                if matches!(input, AgentInput::AppendUsage { .. })
                    && let Err(error) = apply_idle_queue(args, snapshot, input, None)
                {
                    output(json!({"type":"error","message":error.to_string()}));
                }
            }
        }
    }
}

#[derive(Default)]
struct ResumeInputs {
    ids: HashSet<Uuid>,
    prompts: Vec<(Uuid, Option<serde_json::Value>)>,
}

impl ResumeInputs {
    fn take_prompt(&mut self, input_id: Uuid) -> Option<Option<serde_json::Value>> {
        let index = self.prompts.iter().position(|(id, _)| *id == input_id)?;
        Some(self.prompts.remove(index).1)
    }

    fn acknowledge_prompts(&mut self) {
        self.finish_prompts(None);
    }

    fn finish_prompts(&mut self, error: Option<&Error>) {
        for (_, id) in self.prompts.drain(..) {
            let result = match error {
                Some(error) => Err(Error::Config(error.to_string())),
                None => Ok(json!({"disposition":"queued"})),
            };
            control_response("prompt", id, result);
        }
    }
}

struct IdleQueue<'a> {
    queued: &'a mut mpsc::Receiver<AgentInput>,
    resume_inputs: &'a mut ResumeInputs,
    pending_trigger: &'a mut Option<Uuid>,
}

async fn clear_idle_queue(
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
    active: &Mutex<ControlState>,
    queue: IdleQueue<'_>,
    ready: oneshot::Receiver<oneshot::Sender<()>>,
    stop: &CancellationToken,
) -> Result<serde_json::Value> {
    let IdleQueue { queued, resume_inputs, pending_trigger } = queue;
    let applied = drain_queue_through_clear(
        args,
        snapshot,
        active,
        IdleQueue {
            queued,
            resume_inputs: &mut *resume_inputs,
            pending_trigger,
        },
        ready,
        stop,
    )
    .await?;
    resume_inputs.acknowledge_prompts();
    let (reply, mut receiver) = oneshot::channel();
    apply_idle_queue(args, snapshot, AgentInput::ClearQueue { reply }, Some(stop))?;
    let result = receiver.try_recv().map_err(|_| queue::channel_closed())?;
    let _ = applied.send(());
    result.map(queue::clear_payload)
}

async fn drain_queue_through_clear<T>(
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
    active: &Mutex<ControlState>,
    IdleQueue { queued, resume_inputs, pending_trigger }: IdleQueue<'_>,
    mut ready: oneshot::Receiver<T>,
    stop: &CancellationToken,
) -> Result<T> {
    let mut apply = |first: Option<AgentInput>, queued: &mut mpsc::Receiver<AgentInput>| {
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let capacity = queued.max_capacity();
        let pending = std::iter::from_fn(|| queued.try_recv().ok()).take(capacity);
        apply_idle_inputs(
            args,
            snapshot,
            active,
            first.into_iter().chain(pending),
            resume_inputs,
            Some(stop),
        )
        .map(|(_, trigger)| *pending_trigger = trigger)
    };
    // Earlier input hooks can need the journal owner while preparing enqueues.
    // Apply their inputs while waiting for the dispatcher to reach the clear.
    let delivered = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(Error::Cancelled),
            result = &mut ready => break result.map_err(|_| queue::channel_closed())?,
            Some(input) = queued.recv() => apply(Some(input), queued)?,
        }
    };
    if !queued.is_empty() {
        apply(None, queued)?;
    }
    Ok(delivered)
}

fn apply_idle_inputs(
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
    active: &Mutex<ControlState>,
    inputs: impl IntoIterator<Item = AgentInput>,
    resume_inputs: &mut ResumeInputs,
    before_clear: Option<&CancellationToken>,
) -> Result<(bool, Option<Uuid>)> {
    let mut replies = Vec::new();
    let result = args.open_session().and_then(|mut session| {
        if session.host_binding().is_some() {
            return Err(Error::Session("managed session queue controls require its host".into()));
        }
        // Validate pending hook usage against this locked journal before applying
        // input. The terminal can have checked out a branch since the last refresh.
        refresh_snapshot(snapshot, &session);
        let mut observer = |event: pi_rs::Notification<'_>| observe_snapshot(event, args.trace, snapshot);
        let mut immediate_inputs = HashSet::new();
        for input in inputs {
            if before_clear.is_some_and(CancellationToken::is_cancelled) {
                return Err(Error::Cancelled);
            }
            match input {
                AgentInput::EnqueueAndContinue { message, reply } => {
                    let id = message.input.id;
                    let input = AgentInput::EnqueueAndContinue { message, reply };
                    if input.apply(&mut session, &mut observer).is_ok() {
                        immediate_inputs.insert(id);
                    }
                }
                AgentInput::Enqueue { message, reply } => {
                    let id = message.input.id;
                    let result = AgentInput::from(message).apply(&mut session, &mut observer);
                    if result.is_ok() {
                        let mut state = active.lock().expect("worker control");
                        if let Some(prompt) = state.rpc_queued_prompts.get(&id) {
                            let origin = &prompt.preflight;
                            let completed_run = origin.completed_run.load(Ordering::Acquire);
                            if completed_run || origin.handled.load(Ordering::Acquire) {
                                resume_inputs.ids.insert(id);
                            }
                            if completed_run && prompt.idle_when_prepared {
                                // A prompt prepared while idle gets its response from
                                // the continuation that actually starts.
                                let prompt = state
                                    .rpc_queued_prompts
                                    .remove(&id)
                                    .expect("queued prompt");
                                resume_inputs.prompts.push((id, prompt.id));
                            }
                        }
                    }
                    replies.push((reply, result));
                }
                input => {
                    if matches!(
                        &input,
                        AgentInput::ClearQueue { .. } | AgentInput::ClearQueueWithRead { .. }
                    ) {
                        resume_inputs.acknowledge_prompts();
                    }
                    let has_reply =
                        !matches!(&input, AgentInput::Message(_) | AgentInput::CacheWarm { .. });
                    if let AgentInput::Message(message) = &input {
                        immediate_inputs.insert(message.input.id);
                    }
                    if let Err(error) = input.apply(&mut session, &mut observer) {
                        if before_clear.is_none() {
                            return Err(error);
                        }
                        // Acknowledged controls report their own errors.
                        // Keep draining earlier inputs before applying the clear.
                        if !has_reply {
                            output(json!({"type":"error","message":error.to_string()}));
                        }
                    }
                }
            }
        }
        let starts_run = !immediate_inputs.is_empty()
            && session.queued_inputs().iter().any(|message| immediate_inputs.contains(&message.input.id));
        resume_inputs.ids.extend(immediate_inputs);
        Ok((starts_run, pending_worker_run(&session)))
    });
    for (reply, result) in replies {
        let _ = reply.send(result);
    }
    result
}

fn pending_worker_run(session: &Session) -> Option<Uuid> {
    if session.host_binding().is_some() {
        return None;
    }
    session
        .pending_extension_boundary_run()
        .or_else(|| session.pending_before_agent_start_run())
        .or_else(|| session.pending_custom_trigger())
}

async fn notify_worker_start(
    args: &Cli,
    runtime: &runtime::Runtime,
    snapshot: &Mutex<SessionSnapshot>,
    reason: SessionStartReason,
    previous_session_file: Option<PathBuf>,
    expected_session_id: Option<Uuid>,
) -> Result<()> {
    if !runtime.registry.has_session_lifecycle_hooks() {
        return Ok(());
    }
    let read = || {
        if args.resume_requires_existing() {
            super::program_resume::snapshot_bound_session(args)
        } else {
            Session::snapshot(&args.session)
        }
    };
    let mut initial = read()?;
    check_startup_session(&initial, expected_session_id)?;
    if initial.host_binding().is_some() {
        return Ok(());
    }
    let id = initial.session_id();
    pi_rs::notify_worker_session_start(
        &runtime.registry,
        &mut initial,
        LifecycleEvent::SessionStart {
            reason,
            previous_session_file,
        },
        args.tool_timeout(),
        &mut |event| observe_snapshot(event, args.trace, snapshot),
        args.terminal_managed_worker,
        |write| {
            if !write {
                return read();
            }
            let session = open_existing_startup_session(args, id)?;
            if session.host_binding().is_none() {
                refresh_snapshot(snapshot, &session);
            }
            Ok(session)
        },
    )
    .await
}

async fn notify_session_lifecycle(
    args: &Cli,
    runtime: &runtime::Runtime,
    snapshot: &Mutex<SessionSnapshot>,
    event: LifecycleEvent,
) {
    let selection = matches!(
        event,
        LifecycleEvent::ModelSelect { .. } | LifecycleEvent::ThinkingLevelSelect { .. }
    );
    let has_hooks = if selection {
        runtime.registry.has_model_selection_hooks()
    } else {
        runtime.registry.has_session_lifecycle_hooks()
    };
    if !has_hooks {
        return;
    }
    let with_ui = args.terminal_managed_worker
        && !matches!(event, LifecycleEvent::SessionShutdown { .. });
    let session = match Session::snapshot(&args.session) {
        Ok(session) => session,
        Err(error) => {
            output(json!({"type":"error","message":error.to_string()}));
            return;
        }
    };
    if session.host_binding().is_some() {
        return;
    }
    let session_id = session.session_id();
    pi_rs::notify_extension_lifecycle_with_usage(
        &runtime.registry,
        event,
        &session.extension_states(),
        args.tool_timeout(),
        &mut |event| observe(event, args.trace),
        with_ui,
        |usage, _| std::future::ready((|| {
            let mut journal = args.open_session().map_err(|error| error.to_string())?;
            if journal.session_id() != session_id || journal.host_binding().is_some() {
                return Err("session changed during the lifecycle callback".into());
            }
            if snapshot.lock().expect("session snapshot").records.len() != journal.records().len() {
                refresh_snapshot(snapshot, &journal);
            }
            let record = journal.append_usage(usage).map_err(|error| error.to_string())?.clone();
            drop(journal);
            observe_snapshot(pi_rs::Notification::Committed(&record), args.trace, snapshot);
            Ok(())
        })()),
    ).await;
}

fn cancel_active(active: &Mutex<ControlState>) {
    let state = active.lock().expect("worker control");
    for token in state.token.iter().chain(&state.shell) {
        token.cancel();
    }
}

fn save_shell(
    mut shell: ShellCompletion,
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
    active: &Mutex<ControlState>,
) {
    if let Ok(execution) = &shell.result
        && let Err(error) = args
            .open_session()
            .and_then(|mut session| record_shell(&mut session, execution, args, snapshot))
    {
        shell.result = Err(error);
    }
    finish_shell(&shell, active);
}

fn record_shell(
    session: &mut Session,
    execution: &UserShellExecution,
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
) -> Result<()> {
    if session.working_directory().is_none() {
        session.set_working_directory(&args.workspace)?;
        refresh_snapshot(snapshot, session);
    }
    session.append_local_bash_result_with_output_error(
        execution.execution.clone(),
        execution.full_output_error.as_deref(),
    )?;
    let record = session.records().last().expect("saved shell execution");
    observe_snapshot_with_metadata(
        pi_rs::Notification::Committed(record),
        args.trace,
        snapshot,
        session.record_metadata(record.id).cloned(),
    );
    Ok(())
}

fn finish_shell(shell: &ShellCompletion, active: &Mutex<ControlState>) {
    let mut state = active.lock().expect("worker control");
    state.shell = None;
    report_shell_end(shell.id, shell.request_id.as_ref(), &shell.result);
}

fn report_shell_end(
    id: Uuid,
    request_id: Option<&serde_json::Value>,
    result: &Result<UserShellExecution>,
) {
    match result {
        Ok(execution) => output(
            json!({"type":"bash_execution_end","executionId":id,"data":execution,"id":request_id}),
        ),
        Err(error) => output(
            json!({"type":"bash_execution_end","executionId":id,"error":error.to_string(),"id":request_id}),
        ),
    }
}
fn apply_idle_queue(
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
    input: AgentInput,
    stop: Option<&CancellationToken>,
) -> Result<()> {
    if stop.is_some_and(CancellationToken::is_cancelled) {
        return Err(Error::Cancelled);
    }
    let mut session = args.open_session()?;
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "managed session queue controls require its host".into(),
        ));
    }
    refresh_snapshot(snapshot, &session);
    if stop.is_some_and(CancellationToken::is_cancelled) {
        return Err(Error::Cancelled);
    }
    input.apply(&mut session, &mut |event| {
        observe_snapshot(event, args.trace, snapshot)
    })
}

fn observe_snapshot(
    event: pi_rs::Notification<'_>,
    trace: bool,
    snapshot: &Mutex<SessionSnapshot>,
) {
    observe_snapshot_with_metadata(event, trace, snapshot, None);
}

fn observe_snapshot_with_metadata(
    event: pi_rs::Notification<'_>,
    trace: bool,
    snapshot: &Mutex<SessionSnapshot>,
    metadata: Option<serde_json::Value>,
) {
    if let pi_rs::Notification::Committed(record) = &event
        && let pi_rs::Event::ToolFinished { operation_id, .. } = &record.event
    {
        let structured_content = pi_rs::tool_result_event_metadata(*operation_id);
        let duration_ms =
            super::rpc_events::tool_duration_ms(pi_rs::record_event_metadata(record.id).as_ref());
        if structured_content.is_some() || duration_ms.is_some() {
            let mut metadata = json!({
                "type": "internal_tool_result_metadata",
                "operationId": operation_id
            });
            if let Some(content) = structured_content {
                metadata["structuredContent"] = content;
            }
            if let Some(duration_ms) = duration_ms {
                metadata["durationMs"] = json!(duration_ms);
            }
            output(metadata);
        }
    }
    let name = match &event {
        pi_rs::Notification::Committed(record) => match &record.event {
            pi_rs::Event::SessionInfo {
                name: Some(name), ..
            } => Some(name.clone()),
            _ => None,
        },
        _ => None,
    };
    let (entries, projection_error) = if let pi_rs::Notification::Committed(record) = &event {
        let mut snapshot = snapshot.lock().expect("session snapshot");
        let entries = snapshot.record_with_metadata(
            record,
            metadata.or_else(|| pi_rs::record_event_metadata(record.id)),
        );
        (entries, snapshot.projection_error.take())
    } else {
        (Vec::new(), None)
    };
    if trace
        && let pi_rs::Notification::Committed(record) = &event
        && let Some(event) = super::rpc_events::boundary_draft_event(record)
    {
        output(event);
    } else {
        observe(event, trace);
    }
    if let Some(error) = projection_error {
        output(json!({"type":"session_projection_error","error":error}));
    }
    for entry in entries {
        output(json!({"type":"entry_appended","entry":entry}));
    }
    if let Some(name) = name {
        output(json!({"type":"session_info_changed","name":name}));
    }
}

async fn render_tool_response(
    id: Uuid,
    renderers: pi_rs::ToolRendererRegistry,
    context: Option<pi_rs::ToolRenderContext>,
    slot: tokio::sync::OwnedSemaphorePermit,
) {
    let (available, rendered) = match context {
        Some(context) => match renderers.resolve(&context.tool_name, &|| None) {
            Some(renderers) => (
                Some(true),
                Some(
                    renderers
                        .render(&context, std::time::Duration::from_millis(500))
                        .await,
                ),
            ),
            None => (Some(false), None),
        },
        None => (None, None),
    };
    drop(slot);
    output(json!({"type":"tool_rendered","id":id,"available":available,"rendered":rendered}));
}

enum TranscriptRenderRecord {
    Message {
        message: pi_rs::CustomMessage,
        timestamp: Option<String>,
    },
    Entry(pi_rs::CustomEntryRecord),
}

impl TranscriptRenderRecord {
    async fn render(
        self,
        messages: &pi_rs::CustomMessageRenderers,
        entries: &pi_rs::CustomEntryRenderers,
        options: &pi_rs::CustomMessageRenderOptions,
    ) -> Option<pi_rs::RenderedExtensionContent> {
        let deadline = std::time::Duration::from_secs(1);
        match self {
            Self::Message { message, timestamp } => {
                let context = pi_rs::CustomMessageRenderContext {
                    options,
                    timestamp: timestamp.as_deref(),
                };
                messages
                    .render_with_context(&message, &context, deadline)
                    .await
            }
            Self::Entry(entry) => {
                let entry_options = pi_rs::CustomEntryRenderOptions {
                    expanded: options.expanded,
                    expand_key: options.expand_key.clone(),
                };
                entries
                    .render(&entry, &entry_options, deadline)
                    .await
                    .unwrap_or_else(|error| {
                        let error: String = error.chars().take(512).collect();
                        let label =
                            format!("[{}] renderer failed: {error}", entry.entry.custom_type);
                        Some(pi_rs::RenderedExtensionContent {
                            padding: options.output_pad,
                            background: Some("customMessageBg".into()),
                            lines: vec![
                                vec![],
                                vec![pi_rs::UiComponentSpan {
                                    text: label,
                                    color: Some("error".into()),
                                    ..Default::default()
                                }],
                                vec![],
                            ],
                        })
                    })
            }
        }
    }
}

type AutocompleteFallback = (
    Uuid,
    oneshot::Sender<Option<(pi_rs::AutocompleteReply, Option<AutocompleteSuggestionFiles>)>>,
);

struct AutocompleteTask {
    id: Uuid,
    task: tokio::task::JoinHandle<()>,
    pending: Arc<Mutex<Option<AutocompleteFallback>>>,
}

impl AutocompleteTask {
    fn cancel(current: &mut Option<Self>, id: Uuid) {
        if current.as_ref().is_some_and(|request| request.id == id) {
            drop(current.take());
        }
    }
}

async fn resolve_terminal_autocomplete<F, Fut, P>(
    registry: &pi_rs::Registry,
    providers: &[pi_rs::AutocompleteCallback],
    call: &pi_rs::AutocompleteCall,
    fallback: F,
) -> Option<(pi_rs::AutocompleteResolution, pi_rs::AutocompleteProvenance<P>)>
where
    F: Fn(pi_rs::AutocompleteCall) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Option<pi_rs::AutocompleteFallback<P>>> + Send,
    P: Send,
{
    use std::time::Duration;

    // PTY tests coordinate real child processes. Their watchdogs diagnose
    // hangs independently of the production callback and chain deadlines.
    #[cfg(all(test, unix))]
    if let Some(mode) = super::extension_ui::terminal_fixture_deadline_mode() {
        let callback_timeout = match (mode.as_str(), call) {
            ("apply-timeout", pi_rs::AutocompleteCall::ApplyCompletion { .. }) => {
                Duration::from_secs(2)
            }
            _ => Duration::from_secs(60),
        };
        return tokio::time::timeout(
            Duration::from_secs(60),
            registry.autocomplete_resolution_with_provenance(
                providers,
                call,
                fallback,
                callback_timeout,
            ),
        )
        .await
        .ok()
        .flatten();
    }

    tokio::time::timeout(
        Duration::from_secs(1),
        registry.autocomplete_resolution_with_provenance(
            providers,
            call,
            fallback,
            Duration::from_millis(300),
        ),
    )
    .await
    .ok()
    .flatten()
}

fn native_file_suggestions(
    reply: &pi_rs::AutocompleteReply,
    sources: &[pi_rs::AutocompleteSource<Option<pi_rs::AutocompleteReply>>],
) -> Option<pi_rs::AutocompleteReply> {
    use pi_rs::AutocompleteReply::Suggestions;

    let Suggestions { prefix, items } = reply else {
        return None;
    };
    let mut native = Vec::new();
    for source in sources
        .iter()
        .filter(|source| source.from_original_draft)
        .filter_map(|source| source.metadata.as_ref())
    {
        if let Suggestions { prefix: searched, items: rows } = source
            && searched == prefix
        {
            for row in rows {
                if items.iter().any(|item| item.value == row.value) && !native.contains(row) {
                    native.push(row.clone());
                }
            }
        }
    }
    (!native.is_empty()).then(|| Suggestions { prefix: prefix.clone(), items: native })
}

#[cfg(test)]
#[test]
fn rpc_cancellation_does_not_cross_operation_boundaries() {
    let token = CancellationToken::new();
    let mut state = ControlState {
        token: Some(token.clone()),
        rpc_operation: Some(2),
        ..Default::default()
    };
    state.queued_rpc_operations.insert(1);
    state.cancel_rpc(1, Some(2));
    assert!(!token.is_cancelled());
    assert!(state.pending_rpc_cancels.remove(&1));
    state.cancel_rpc(2, Some(2));
    assert!(token.is_cancelled());

    let mut queued = ControlState {
        queued: 1,
        ..Default::default()
    };
    queued.cancel_rpc(1, Some(2));
    assert!(queued.pending_rpc_cancels.is_empty());
    queued.cancel_rpc(2, Some(2));
    assert!(queued.pending_rpc_cancels.contains(&2));
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn autocomplete_cancel_aborts_only_the_matching_worker_task() {
    let (started, running) = oneshot::channel();
    let (mut release, until_released) = oneshot::channel::<()>();
    let id = Uuid::new_v4();
    let mut current = Some(AutocompleteTask {
        id,
        pending: Arc::new(Mutex::new(None)),
        task: tokio::spawn(async move {
            started.send(()).unwrap();
            let _ = until_released.await;
        }),
    });
    running.await.unwrap();
    let now = tokio::time::Instant::now();

    AutocompleteTask::cancel(&mut current, Uuid::new_v4());
    assert_eq!(current.as_ref().map(|task| task.id), Some(id));
    assert!(!release.is_closed());
    AutocompleteTask::cancel(&mut current, id);
    assert!(current.is_none());
    tokio::time::timeout(std::time::Duration::from_secs(1), release.closed())
        .await
        .expect("the worker callback was not aborted");
    assert_eq!(tokio::time::Instant::now(), now);
}

impl Drop for AutocompleteTask {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn read_requests(
    commands: mpsc::Sender<Request>,
    inputs: mpsc::Sender<AgentInput>,
    active: Arc<Mutex<ControlState>>,
    stopping: Arc<AtomicBool>,
    ui: Arc<super::extension_ui::Broker>,
    controls: ReaderControls,
) {
    let ReaderControls {
        rpc_commands,
        stop,
        shutdown_prompt,
        auto_compaction,
        retry,
        command_catalog,
        resources,
        resources_ready,
        share_ready,
        registry,
        render_registry,
        lifecycle_timeout,
        rpc_selection_hooks,
        rpc_phase,
        trace,
        terminal_managed,
        edit_preview,
        snapshot,
        render_transcript,
        shell,
    } = controls;
    let runtime = tokio::runtime::Handle::current();
    let message_renderers = registry.custom_message_renderers();
    let entry_renderers = registry.custom_entry_renderers();
    let tool_cwd = shell.cwd.clone();
    let markdown_transformers = registry.markdown_transformers();
    let prepare_in_background = registry.has_input_hooks()
        || registry.has_resource_discovery_hooks()
        || registry.has_active_input_commands();
    let processor = Arc::new(queue::Processor {
        inputs,
        active: active.clone(),
        snapshot: snapshot.clone(),
        resources,
        resources_ready: resources_ready.clone(),
        command_catalog: command_catalog.clone(),
        command_slots: Arc::new(tokio::sync::Semaphore::new(32)),
        rpc_commands,
        mode_coordinator: Default::default(),
        registry,
        lifecycle_timeout,
        rpc_selection_hooks,
        trace,
    });
    let share_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let render_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let tool_render_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let markdown_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let (queue_requests, queue) = queue::Dispatcher::start(&processor, &runtime);
    // Discovery can wait on the router. Keep selection in FIFO order without
    // stopping the input reader from receiving interrupts or queued messages.
    let (live_selections, mut selections) = mpsc::channel::<(Uuid, LiveModelRequest)>(32);
    let selection_task = {
        let active = active.clone();
        let hooks = processor.rpc_selection_hooks.clone();
        runtime.spawn(async move {
            while let Some((run_id, request)) = selections.recv().await {
                let id = request.id;
                match select_live_model(&active, run_id, request, hooks.as_ref()).await {
                    Ok(true) => {}
                    Ok(false) => live_model_unavailable(id),
                    Err(error) => {
                        control_response("select_live_model", Some(json!(id)), Err(error))
                    }
                }
            }
        })
    };
    std::thread::spawn(move || {
        let mut autocomplete: Option<AutocompleteTask> = None;
        // Worker requests arrive in submission order. Keep the most recently
        // submitted prompt available for controls still in transit at settlement.
        let mut last_prompt_preflight: Option<Arc<RpcPromptPreflight>> = None;
        for line in std::io::stdin().lock().lines() {
            if stopping.load(Ordering::SeqCst) {
                break;
            }
            let Ok(line) = line else {
                break;
            };
            let request = match serde_json::from_str::<Request>(&line) {
                Ok(request) => request,
                Err(_) => {
                    output(json!({"type":"input_rejected","reason":"invalid worker request"}));
                    continue;
                }
            };
            match &request {
                Request::Prompt { remote: true, .. } => super::acp::permission::phone_spoke(None),
                // The rest of the turn may follow what the phone said.
                Request::Steer {
                    remote: true,
                    content,
                    ..
                } => super::acp::permission::phone_spoke(Some(content)),
                Request::Prompt { .. } | Request::Extension { .. } | Request::Review { .. } => {
                    super::acp::permission::typed_locally();
                }
                _ => {}
            }
            match request {
                Request::ActivePrompt {
                    run,
                    content,
                    kind,
                    id,
                } => {
                    if let Err(error) =
                        processor.start_command(&runtime, run, &content, kind, id.clone())
                    {
                        let mut request = json!({"type":"prompt"});
                        if let Some(id) = id {
                            request["id"] = id;
                        }
                        output(super::rpc::response_value(&request, Err(error)));
                    }
                }
                Request::RenderChrome {
                    id,
                    renderer,
                    context,
                } => {
                    if !terminal_managed {
                        continue;
                    }
                    let section = context.section();
                    if let Some(render) = ui.admit_chrome_render(renderer, context) {
                        runtime.spawn(async move {
                            let rendered = render.await;
                            output(json!({"type":"chrome_rendered","section":section,"id":id,"rendered":rendered}));
                        });
                    } else {
                        output(
                            json!({"type":"chrome_rendered","section":section,"id":id,"rendered":null}),
                        );
                    }
                }
                Request::RenderTool {
                    id,
                    operation,
                    records,
                    options,
                    partial,
                } => {
                    if !terminal_managed {
                        continue;
                    }
                    if let Ok(slot) = tool_render_slots.clone().try_acquire_owned() {
                        let source = snapshot
                            .lock()
                            .expect("session snapshot")
                            .tool_render_records(records);
                        let cwd = tool_cwd.clone();
                        let renderers = render_registry
                            .lock()
                            .expect("tool renderer registry")
                            .tool_renderers();
                        let preview = edit_preview.as_ref().filter(|_| records.authorized_edit);
                        let authorized_edit =
                            preview.and_then(|preview| preview.arguments(operation));
                        let edit_shell = preview.and_then(|preview| preview.shell());
                        runtime.spawn(async move {
                            let authorized_edit = authorized_edit.as_deref()
                                .and_then(|args| serde_json::from_slice(args).ok());
                            if records.authorized_edit && authorized_edit.is_none() {
                                // The shell needs no arguments. Skip callbacks that would
                                // otherwise see the original, pre-authorization edit.
                                let rendered = SessionSnapshot::authorized_edit_render_shell(
                                    operation, source[0].as_deref(), edit_shell,
                                );
                                drop(slot);
                                let available = source[0].is_some().then_some(rendered.is_some());
                                output(json!({"type":"tool_rendered","id":id,"available":available,"rendered":rendered}));
                                return;
                            }
                            let missing = records.started.is_some() && source[1].is_none()
                                || records.result.is_some() && source[2].is_none();
                            let mut context = if missing {
                                None
                            } else {
                                SessionSnapshot::tool_render_context(
                                    operation,
                                    source,
                                    options,
                                    &cwd,
                                    authorized_edit,
                                )
                            };
                            if let Some(context) = &mut context
                                && context.execution_started
                                && context.result.is_none()
                                && records.result.is_none()
                            {
                                context.result = partial;
                            }
                            render_tool_response(id, renderers, context, slot).await;
                        });
                    } else {
                        output(json!({"type":"tool_rendered","id":id,"rendered":null}));
                    }
                }
                Request::RenderToolPreview {
                    id,
                    tool_name,
                    tool_call_id,
                    args,
                    options,
                } => {
                    if !terminal_managed {
                        continue;
                    }
                    if let Ok(slot) = tool_render_slots.clone().try_acquire_owned() {
                        let mut context =
                            pi_rs::ToolRenderContext::new(tool_name, tool_call_id, args, &tool_cwd);
                        options.apply(&mut context);
                        runtime.spawn(render_tool_response(
                            id,
                            render_registry
                                .lock()
                                .expect("tool renderer registry")
                                .tool_renderers(),
                            Some(context),
                            slot,
                        ));
                    } else {
                        output(json!({"type":"tool_rendered","id":id,"rendered":null}));
                    }
                }
                Request::RenderTranscriptExtension {
                    id,
                    record_id,
                    options,
                } => {
                    if !render_transcript {
                        output(
                            json!({"type":"input_rejected","reason":"terminal presentation unavailable"}),
                        );
                        continue;
                    }
                    let record = snapshot
                        .lock()
                        .expect("session snapshot")
                        .transcript_render_record(record_id, &message_renderers, &entry_renderers);
                    match (record, render_slots.clone().try_acquire_owned()) {
                        (Some(record), Ok(slot)) => {
                            let messages = message_renderers.clone();
                            let entries = entry_renderers.clone();
                            runtime.spawn(async move {
                                let rendered = record.render(&messages, &entries, &options).await;
                                drop(slot);
                                output(json!({"type":"transcript_extension_rendered","id":id,"rendered":rendered}));
                            });
                        }
                        _ => output(
                            json!({"type":"transcript_extension_rendered","id":id,"rendered":null}),
                        ),
                    }
                }
                Request::Autocomplete {
                    id,
                    providers,
                    call,
                    fallback,
                    fallback_files,
                } => {
                    drop(autocomplete.take());
                    if !terminal_managed || providers.len() > 32 || !call.valid_input() {
                        output(json!({"type":"autocomplete_result","id":id,"reply":null}));
                        continue;
                    }
                    let processor = processor.clone();
                    let pending = Arc::new(Mutex::new(None));
                    let replies = pending.clone();
                    let task = runtime.spawn(async move {
                        let fallback_for = |delegated: pi_rs::AutocompleteCall| {
                            let same = delegated == call;
                            let fallback = same
                                .then(|| fallback.clone().map(|reply| (reply, fallback_files)))
                                .flatten();
                            let replies = &replies;
                            async move {
                                let response = if same {
                                    fallback
                                } else {
                                    let query = Uuid::new_v4();
                                    let (send, receive) = oneshot::channel();
                                    *replies.lock().expect("autocomplete fallback") = Some((query, send));
                                    output(json!({"type":"autocomplete_fallback","id":id,"query":query,"call":delegated}));
                                    receive.await.ok().flatten()
                                };
                                response.map(|(reply, files)| pi_rs::AutocompleteFallback {
                                    metadata: (files == Some(AutocompleteSuggestionFiles::Attachment))
                                        .then(|| reply.clone()),
                                    path_suggestions: files == Some(AutocompleteSuggestionFiles::Path),
                                    reply,
                                })
                            }
                        };
                        let reply = resolve_terminal_autocomplete(
                            &processor.registry, &providers, &call, fallback_for,
                        ).await;
                        output(json!({
                            "type":"autocomplete_result", "id":id,
                            "reply":reply.as_ref().map(|(result, _)| &result.reply),
                            "native_fallback":reply.as_ref().is_none_or(|(result, _)| result.used_original_fallback),
                            "native_file_suggestions":reply.as_ref().and_then(|(result, provenance)| native_file_suggestions(&result.reply, &provenance.sources)),
                            "path_rows":reply.as_ref().map(|(_, provenance)| &provenance.path_rows),
                        }));
                    });
                    autocomplete = Some(AutocompleteTask { id, task, pending });
                }
                Request::AutocompleteFallback {
                    id,
                    query,
                    reply,
                    files,
                } => {
                    if let Some(task) = &autocomplete
                        && task.id == id
                    {
                        let mut pending = task.pending.lock().expect("autocomplete fallback");
                        if pending
                            .as_ref()
                            .is_some_and(|(current, _)| *current == query)
                            && let Some((_, send)) = pending.take()
                        {
                            let _ = send.send(reply.map(|reply| (reply, files)));
                        }
                    }
                }
                Request::CancelAutocomplete { id } => {
                    AutocompleteTask::cancel(&mut autocomplete, id);
                }
                Request::TransformTranscriptMarkdown {
                    id,
                    markdown,
                    context,
                } => {
                    let normal_kind = context.message_type.normal();
                    let enabled = render_transcript
                        && if normal_kind.is_some() {
                            !markdown_transformers.is_empty()
                        } else {
                            markdown_transformers.has_custom()
                        };
                    if enabled && let Ok(slot) = markdown_slots.clone().try_acquire_owned() {
                        let transformers = markdown_transformers.clone();
                        runtime.spawn(async move {
                            let timeout = std::time::Duration::from_secs(1);
                            let transformed = if let Some(message_type) = normal_kind {
                                let context = pi_rs::MarkdownTransformContext {
                                    message_type,
                                    is_streaming: context.is_streaming,
                                    available_width: context.available_width,
                                    message_id: context.message_id,
                                    timestamp: context.timestamp,
                                };
                                transformers.transform(&markdown, &context, timeout).await
                            } else {
                                let context = pi_rs::CustomMarkdownTransformContext {
                                    available_width: context.available_width,
                                    message_id: context.message_id,
                                    timestamp: context.timestamp,
                                };
                                transformers.transform_custom(&markdown, &context, timeout).await
                            };
                            drop(slot);
                            output(json!({"type":"transcript_markdown_transformed","id":id,"transformed":transformed}));
                        });
                    } else {
                        output(
                            json!({"type":"transcript_markdown_transformed","id":id,"retry":enabled}),
                        );
                    }
                }
                Request::ReadSession {
                    request,
                    path,
                    context_window,
                    state,
                } => {
                    let (records, metadata) = {
                        let snapshot = snapshot.lock().expect("session snapshot");
                        (snapshot.records.clone(), snapshot.record_metadata.clone())
                    };
                    let result = Session::from_records_with_metadata(records, metadata).and_then(
                        |session| {
                            super::rpc::snapshot_response(
                                &request,
                                &session,
                                &path,
                                context_window,
                                state,
                            )
                        },
                    );
                    respond_to_read(&request, result);
                }
                Request::GetShareContext { id, session } => {
                    let mut ready = share_ready.clone();
                    let snapshot = snapshot.clone();
                    let active = active.clone();
                    let slots = share_slots.clone();
                    runtime.spawn(async move {
                        while !*ready.borrow_and_update() {
                            if ready.changed().await.is_err() {
                                return;
                            }
                        }
                        let result =
                            share_snapshot_background(active, snapshot, slots, move || {
                                Session::snapshot(session).ok()
                            })
                            .await
                            .and_then(|snapshot| {
                                serde_json::to_value(snapshot).map_err(Into::into)
                            });
                        control_response("get_share_context", id, result);
                    });
                }
                Request::GetCommands { id } => {
                    let mut ready = resources_ready.clone();
                    let catalog = command_catalog.clone();
                    runtime.spawn(async move {
                        while !*ready.borrow_and_update() {
                            if ready.changed().await.is_err() {
                                return;
                            }
                        }
                        control_response(
                            "get_commands",
                            id,
                            Ok(catalog.lock().expect("command catalog").clone()),
                        );
                    });
                }
                Request::Bash {
                    command,
                    exclude_from_context,
                    request_id,
                } => {
                    let id = Uuid::new_v4();
                    let cancel = CancellationToken::new();
                    {
                        let mut state = active.lock().expect("worker control");
                        if stopping.load(Ordering::SeqCst) {
                            break;
                        }
                        if state.shell.is_some() {
                            report_shell_end(
                                id,
                                request_id.as_ref(),
                                &Err(Error::Config("a shell command is already running".into())),
                            );
                            continue;
                        }
                        state.shell = Some(cancel.clone());
                    }
                    let allowed = {
                        let records = snapshot.lock().expect("session snapshot");
                        !records
                            .records
                            .iter()
                            .any(|record| matches!(record.event, pi_rs::Event::HostBound { .. }))
                    };
                    let tools = shell.tools.clone();
                    let cwd = shell.cwd.clone();
                    let timeout = shell.timeout;
                    let completed = shell.completed.clone();
                    let registry = processor.registry.clone();
                    let host_inputs = processor.inputs.clone();
                    let snapshot = snapshot.clone();
                    let mut ready = resources_ready.clone();
                    runtime.spawn(async move {
                        output(json!({"type":"bash_execution_start","executionId":id,"command":command,"excludeFromContext":exclude_from_context,"id":request_id}));
                        let result = async {
                            if !allowed {
                                return Err(Error::Session("a managed session must execute shell commands through its host".into()));
                            }
                            if registry.has_user_bash_hooks() {
                                while !*ready.borrow_and_update() {
                                    tokio::select! {
                                        _ = cancel.cancelled() => return Err(Error::Cancelled),
                                        changed = ready.changed() => if changed.is_err() {
                                            return Err(Error::Session("extension resources are unavailable".into()));
                                        },
                                    }
                                }
                                let records = snapshot.lock().expect("session snapshot").records.clone();
                                let states = pi_rs::Session::from_records(records)?.extension_states();
                                let event = pi_rs::UserBashEvent { command: command.clone(), exclude_from_context, cwd };
                                let host = Arc::new(QueueMessageHost { inputs: host_inputs, cancellation: cancel.clone() });
                                match registry.prepare_user_bash_with_output_error(&event, &states, &cancel, host.clone()).await? {
                                    Some((pi_rs::UserBashReplacement::Result(result), full_output_error)) => {
                                        if !result.output.is_empty() {
                                            output(json!({"type":"bash_execution_update","executionId":id,"output":result.output,"id":request_id}));
                                        }
                                        return Ok(UserShellExecution::new(pi_rs::BashExecution {
                                            command: command.clone(), output: result.output, exit_code: result.exit_code,
                                            cancelled: result.cancelled, truncated: result.truncated,
                                            full_output_path: result.full_output_path, exclude_from_context,
                                        }, full_output_error.as_deref()));
                                    }
                                    Some((pi_rs::UserBashReplacement::Operations { extension, state }, _)) => {
                                        return tools.execute_shell_operations_with_output_error(&event, extension.as_ref(), state.as_ref(), timeout, &cancel, &mut |chunk| {
                                            output(json!({"type":"bash_execution_update","executionId":id,"output":chunk,"id":request_id}));
                                        }, host).await;
                                    }
                                    None => {}
                                }
                            }
                            let mut execution = tools.execute_shell_with_output_error(&command, timeout, &cancel, &mut |chunk| {
                                output(json!({"type":"bash_execution_update","executionId":id,"output":chunk,"id":request_id}));
                            }).await?;
                            execution.execution.exclude_from_context = exclude_from_context;
                            Ok(execution)
                        }.await;
                        let _ = completed.send(ShellCompletion { id, request_id, result }).await;
                    });
                }
                Request::AbortBash => {
                    if let Some(cancel) = active.lock().expect("worker control").shell.as_ref() {
                        cancel.cancel();
                    }
                }
                Request::SetAutoRetry { enabled, id } => {
                    retry.set_enabled(enabled);
                    control_response("set_auto_retry", id, Ok(serde_json::Value::Null));
                }
                Request::AbortRetry { id } => {
                    retry.abort();
                    control_response("abort_retry", id, Ok(serde_json::Value::Null));
                }
                Request::SetAutoCompaction { enabled, id } => {
                    auto_compaction.set_enabled(enabled);
                    control_response("set_auto_compaction", id, Ok(serde_json::Value::Null));
                }
                Request::SelectLiveModel(request) => {
                    let run_id = active
                        .lock()
                        .expect("worker control")
                        .live_model
                        .as_ref()
                        .map(|live| live.id);
                    if let Some(run_id) = run_id {
                        let id = request.id;
                        if live_selections.try_send((run_id, request)).is_err() {
                            control_response(
                                "select_live_model",
                                Some(json!(id)),
                                Err(Error::Config("Model selection is still pending".into())),
                            );
                        }
                    } else {
                        live_model_unavailable(request.id);
                    }
                }
                Request::ExtensionUiThemeClaim { id } => {
                    let theme = ui.claim_theme(id);
                    output(json!({"type":"extension_ui_theme_claim","id":id,"theme":theme}));
                }
                Request::ExtensionUiResponse { id, value } => ui.resolve(id, value),
                Request::ClearQueue(mut clear) => {
                    let state = active.lock().expect("worker control");
                    let idle = state.token.is_none() && state.queued == 0;
                    if idle || rpc_phase.is_some() {
                        clear.phase = rpc_phase.clone();
                        queue_requests.submit_clear(&commands, clear, idle);
                        continue;
                    }
                    drop(state);
                    if prepare_in_background || queue_requests.has_pending() {
                        queue_requests.submit(Request::ClearQueue(clear), None);
                    } else {
                        runtime.block_on(processor.handle(Request::ClearQueue(clear), None));
                    }
                }
                Request::EditPreviewReady { operation_id } => {
                    if let Some(frames) = &edit_preview {
                        frames.release(operation_id);
                    }
                }
                request @ (Request::Steer { .. }
                | Request::Followup { .. }
                | Request::QueueInput { .. }
                | Request::SetSessionName { .. }
                | Request::SetSessionLabel { .. }
                | Request::SetQueueMode { .. }) => {
                    let mut request = request;
                    if let Request::QueueInput {
                        command,
                        prompt_operation,
                        preflight,
                        ..
                    } = &mut request
                        && command.as_str() == "prompt"
                    {
                        *preflight = last_prompt_preflight
                            .as_ref()
                            .filter(|origin| origin.operation == *prompt_operation)
                            .cloned()
                            .or_else(|| {
                                active
                                    .lock()
                                    .expect("worker control")
                                    .rpc_prompt_preflight
                                    .as_ref()
                                    .filter(|origin| origin.operation == *prompt_operation)
                                    .cloned()
                            });
                    }
                    if prepare_in_background || queue_requests.has_pending() {
                        let active_input = processor.admit_interactive_command(&request);
                        queue_requests.submit(request, active_input);
                    } else {
                        runtime.block_on(processor.handle(request, None));
                    }
                }
                Request::Cancel => {
                    let mut state = active.lock().expect("worker control");
                    if let Some(cancel) = &state.token {
                        cancel.cancel();
                    } else if state.queued > 0 {
                        state.pending_cancel = true;
                    }
                }
                Request::CancelRpc { operation } => {
                    let mut state = active.lock().expect("worker control");
                    state.cancel_rpc(
                        operation,
                        rpc_phase.as_ref().map(|phase| phase.snapshot().0),
                    );
                }
                Request::StopPromptPreparation => {
                    let state = active.lock().expect("worker control");
                    shutdown_prompt.cancel();
                    if state.rpc_prompt_preparing
                        && let Some(cancel) = &state.token
                    {
                        cancel.cancel();
                    }
                }
                Request::Shutdown {
                    force,
                    reason,
                    target_session_file,
                } => {
                    let mut state = active.lock().expect("worker control");
                    state.force_shutdown = force;
                    state.shutdown = reason.map(|reason| (reason, target_session_file));
                    break;
                }
                mut request => {
                    let counted = !matches!(
                        request,
                        Request::Configure { .. }
                            | Request::CacheWarmingChanged
                            | Request::TransportChanged
                            | Request::HttpIdleTimeoutChanged
                            | Request::CheckSessionTransition { .. }
                            | Request::SessionInfoChanged { .. }
                            | Request::SelectionChanged { .. }
                    );
                    let rpc_operation = request.rpc_operation();
                    let admitted_preflight = match &mut request {
                        Request::Prompt {
                            rpc: true,
                            queued_only: false,
                            preflight,
                            ..
                        } => {
                            let origin = Arc::new(RpcPromptPreflight::new(rpc_operation));
                            *preflight = Some(origin.clone());
                            Some(origin)
                        }
                        _ => None,
                    };
                    if counted {
                        let mut state = active.lock().expect("worker control");
                        state.queued += 1;
                        if let Some(operation) = rpc_operation {
                            state.queued_rpc_operations.insert(operation);
                        }
                    }
                    if let Err(error) = commands.try_send(request) {
                        if counted {
                            let mut state = active.lock().expect("worker control");
                            state.queued = state.queued.saturating_sub(1);
                            if let Some(operation) = rpc_operation {
                                state.queued_rpc_operations.remove(&operation);
                                state.pending_rpc_cancels.remove(&operation);
                            }
                        }
                        let message = "operation queue is full or closed";
                        if let Request::Prompt { rpc: true, id, .. } = error.into_inner() {
                            control_response("prompt", id, Err(Error::Config(message.into())));
                        } else {
                            output(json!({"type":"input_rejected","reason":message}));
                        }
                    } else if admitted_preflight.is_some() {
                        last_prompt_preflight = admitted_preflight;
                    }
                }
            }
        }
        drop(autocomplete);
        processor.rpc_commands.stop_callbacks();
        selection_task.abort();
        stopping.store(true, Ordering::SeqCst);
        stop.cancel();
        queue.abort();
        cancel_active(&active);
    });
}

fn settle_live_model(
    live: LiveModelRun,
    args: &Cli,
    snapshot: &Mutex<SessionSnapshot>,
    session: Option<&mut Session>,
) -> Option<AdoptedModel> {
    if let Some(adopted) = live.rpc_adopted {
        let commit = |session: &mut Session| {
            live.control.commit_pending(session, &mut |event| {
                observe_snapshot(event, args.trace, snapshot);
            });
        };
        if let Some(session) = session {
            commit(session);
        } else {
            match args.open_session() {
                Ok(mut session) => commit(&mut session),
                Err(error) => live.control.reject_pending(error),
            }
        }
        return adopted.lock().expect("adopted RPC model").take();
    }
    let (_, adapter, reported_thinking) = live.latest?;
    let persist = |session: &mut Session| {
        if session.host_binding().is_some() {
            return Err(Error::Session(
                "managed session model changes require their host".into(),
            ));
        }
        live.control.apply_staged(session, &mut |event| {
            observe_snapshot(event, args.trace, snapshot)
        })
    };
    match session.map_or_else(
        || {
            args.open_session()
                .and_then(|mut session| persist(&mut session))
        },
        persist,
    ) {
        Ok(()) => Some((Arc::unwrap_or_clone(live.args), adapter, reported_thinking)),
        Err(error) => {
            output(json!({"type":"live_model_reverted","error":error.to_string()}));
            None
        }
    }
}

fn live_model_unavailable(id: Uuid) {
    output(json!({
        "type":"response", "command":"select_live_model", "id":id,
        "success":false, "retryWhenIdle":true,
        "error":"No active prompt can change models",
    }));
}

async fn select_live_model(
    active: &Mutex<ControlState>,
    run_id: Uuid,
    request: LiveModelRequest,
    hooks: Option<&RpcSelectionHooks>,
) -> Result<bool> {
    let LiveModelRequest {
        id: request_id,
        provider,
        model,
        thinking,
        reported_reasoning,
        reported_thinking,
        relay_model_override,
        openrouter_catalog,
    } = request;
    let (mut args, mcp_catalog, rpc_selection) = {
        let state = active.lock().expect("worker control");
        let Some(live) = state.live_model.as_ref().filter(|live| live.id == run_id) else {
            return Ok(false);
        };
        let mut args = live.args.as_ref().clone();
        if let Some(adopted) = &live.rpc_adopted
            && let Some((accepted, _, _)) = adopted.lock().expect("adopted RPC model").as_ref()
        {
            args.llama_chat_catalog
                .clone_from(&accepted.llama_chat_catalog);
        }
        (args, live.mcp_catalog.clone(), live.rpc_adopted.is_some())
    };
    // Use the normalized catalog from the terminal parent, just as at bootstrap.
    if args.terminal_managed_worker
        && args.worker_settings_stdin
        && let Some(catalog) = openrouter_catalog.as_ref()
    {
        let snapshot = (!catalog.is_null()).then_some(catalog);
        if snapshot != args.model_profiles.openrouter_snapshot() {
            args.model_profiles = args.model_profiles.with_openrouter_catalog(snapshot)?;
        }
    }
    let provider = args
        .model_profiles
        .provider(&provider)
        .ok_or_else(|| Error::Config("Unknown model provider".into()))?;
    if !rpc_selection {
        args.model_profiles.relay_model_override = None;
        if let Some(alias) = relay_model_override {
            let validated = (alias.provider == provider.id()
                && alias.advertised == model
                && alias.saved.eq_ignore_ascii_case(&model)
                && super::model_selection::is_qwen_token_plan(&provider))
            .then(|| args.relay_model_override(&provider, &alias.saved, &model))
            .flatten()
            .filter(|route| route.endpoint == alias.endpoint);
            args.model_profiles.relay_model_override = Some(
                validated.ok_or_else(|| Error::Config("Invalid live relay model route".into()))?,
            );
        }
    }
    args.activate_provider(provider, Some(&model))?;
    args.model = model;
    if args.uses_llama_chat_router() {
        // The originating run can settle during discovery. Keep the result
        // local until its run ID is checked and leave the shared file alone.
        args.refresh_llama_chat_catalog(LlamaCachePolicy::ReadOnly)
            .await;
    }
    args.thinking_profile = (reported_thinking || reported_reasoning.is_some())
        .then(|| (args.model.clone(), Vec::new(), reported_reasoning));
    args.thinking = thinking;
    if args.uses_llama_chat_router() {
        super::thinking::adjust(&mut args);
    }
    let mut adapter = runtime::model_client(&args, reported_thinking, true)?;
    adapter.mcp_catalog = mcp_catalog;
    let selection = Arc::new(pi_rs::LiveModelSelection {
        adapter: Arc::new(adapter.clone()),
        provider: args.recorded_provider().map(str::to_owned),
        request_provider: args.provider.id().into(),
        model: args.model.clone(),
        thinking: args.thinking.clone(),
        limits: pi_rs::Limits {
            compaction_tokens: Some(
                args.settings
                    .compaction_tokens(args.provider.id(), &args.model),
            ),
            ..runtime::effective_limits(&args)
        },
    });
    let mut state = active.lock().expect("worker control");
    let Some(live) = state.live_model.as_mut().filter(|live| live.id == run_id) else {
        return Ok(false);
    };
    if let Some(adopted) = &live.rpc_adopted {
        let previous_level = adopted
            .lock()
            .expect("adopted RPC model")
            .as_ref()
            .map_or(live.args.as_ref(), |(args, _, _)| args)
            .thinking
            .as_deref()
            .unwrap_or("off")
            .to_owned();
        let level = args.thinking.as_deref().unwrap_or("off").to_owned();
        let response = if args.uses_llama_chat_router() {
            json!({"thinking": level})
        } else {
            serde_json::Value::Null
        };
        let adopted = adopted.clone();
        let session_id = live.session_id;
        let hooks = hooks.cloned();
        let recorded_model = args.recorded_model().to_owned();
        live.control
            .submit_thinking_for_model(selection, recorded_model, move |result| {
                control_response(
                    "select_live_model",
                    Some(json!(request_id)),
                    result.and_then(|states| {
                        *adopted.lock().expect("adopted RPC model") =
                            Some((args, adapter, reported_thinking));
                        if let Some(hooks) = hooks {
                            drop(hooks.enqueue(
                                LifecycleEvent::ThinkingLevelSelect {
                                    level,
                                    previous_level,
                                },
                                states,
                                session_id,
                            )?);
                        }
                        Ok(response)
                    }),
                );
            })?;
        return Ok(true);
    }
    let response = if args.uses_llama_chat_router() {
        json!({
            "thinking": args.thinking,
            "reasoning": super::thinking::adopted_reasoning(&args),
        })
    } else {
        serde_json::Value::Null
    };
    live.stage_selection(args, selection, adapter, reported_thinking);
    // Keep the acknowledgement ordered before the run's settlement event.
    control_response("select_live_model", Some(json!(request_id)), Ok(response));
    Ok(true)
}

#[cfg(test)]
mod live_model_tests {
    use super::*;
    use clap::Parser;

    const OPENROUTER_TARGET: &str = "openai/gpt-6.2-sol";

    fn openrouter_live_fixture() -> (Cli, Cli) {
        let mut worker = Cli::parse_from([
            "pi",
            "--offline",
            "--terminal-managed-worker",
            "--worker-settings-stdin",
            "--api-key",
            "fixture-openrouter-key",
            "--max-output-tokens",
            "4096",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-skills",
            "--no-context-files",
            "--extension",
            "builtin:codemode",
            "--tools",
            "codemode",
        ]);
        let bundled = crate::model_profiles::Profiles::default();
        worker.provider = bundled.provider("openrouter").unwrap();
        worker.endpoint = bundled.endpoint(&worker.provider).into();
        worker.model = "~openai/gpt-sol-latest".into();
        worker.model_profiles = bundled
            .with_openrouter_catalog(Some(&json!({
                (OPENROUTER_TARGET): {"contextWindow": 32000, "maxTokens": 4096}
            })))
            .unwrap();
        let mut selected = worker.clone();
        selected.model = OPENROUTER_TARGET.into();
        selected.model_profiles = bundled
            .with_openrouter_catalog(Some(&json!({
                (OPENROUTER_TARGET): {"contextWindow": 12000, "maxTokens": 768}
            })))
            .unwrap();
        (worker, selected)
    }

    #[tokio::test]
    async fn terminal_live_switch_uses_parent_openrouter_limits_after_bootstrap() {
        let (worker, mut selected) = openrouter_live_fixture();
        let run = LiveModelRun::new(&worker, false, Uuid::new_v4(), None);
        let run_id = run.id;
        let active = Mutex::new(ControlState {
            live_model: Some(run),
            ..Default::default()
        });
        let bundled = worker.model_profiles.without_openrouter_catalog();
        assert_eq!(selected.effective_context_window(), Some(12000));
        assert_eq!(selected.effective_max_output_tokens(), 768);

        for catalog in [selected.model_profiles.clone(), bundled] {
            selected.model_profiles = catalog;
            let wire = terminal_live_model_request(Uuid::new_v4(), &selected).to_string();
            assert!(!wire.contains("fixture-openrouter-key"));
            let Request::SelectLiveModel(request) = serde_json::from_str(&wire).unwrap() else {
                panic!("expected a live model request");
            };
            assert!(
                select_live_model(&active, run_id, request, None)
                    .await
                    .unwrap()
            );

            let state = active.lock().unwrap();
            let live = state.live_model.as_ref().unwrap();
            let limits = &live.latest.as_ref().unwrap().0.limits;
            assert_eq!(live.args.model, OPENROUTER_TARGET);
            assert_eq!(
                live.args.model_profiles.revision(),
                selected.model_profiles.revision()
            );
            assert_eq!(limits.context_window, selected.effective_context_window());
            assert_eq!(
                limits.output_tokens_per_request,
                selected.effective_max_output_tokens()
            );
        }
    }

    #[tokio::test]
    async fn codemode_uses_openrouter_limits_at_the_live_request_boundary() {
        use pi_rs::{
            Event, Message, Model, ModelEvent, ModelRequest, ModelStream, Notification, ToolCall,
        };
        use std::sync::atomic::AtomicUsize;

        struct LookupModel(AtomicUsize);

        #[async_trait::async_trait]
        impl Model for LookupModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let lookup = |id: &str| {
                    assert!(request.tools.iter().any(|tool| tool.name == "codemode"));
                    let code = format!(
                        "const m = await models.getModelOfType('chat', 'openrouter', {}); \
                         text('limits=' + m.maxTokens + '/' + m.contextWindow);",
                        json!(OPENROUTER_TARGET),
                    );
                    vec![ToolCall {
                        id: id.into(),
                        name: "codemode".into(),
                        arguments: json!({"code": code}).to_string(),
                    }]
                };
                let assert_latest_lookup = |expected: &str| {
                    let result = request
                        .messages
                        .iter()
                        .rev()
                        .find_map(|message| match message {
                            Message::Tool { content, .. } => Some(content),
                            _ => None,
                        });
                    assert!(
                        result.is_some_and(|content| content.contains(expected)),
                        "expected {expected}, got {result:?}",
                    );
                };
                let mut events = Vec::new();
                let calls = match self.0.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        assert_eq!(request.model, "~openai/gpt-sol-latest");
                        lookup("before-apply")
                    }
                    1 => {
                        assert_eq!(request.model, OPENROUTER_TARGET);
                        assert_eq!(request.max_output_tokens, 768);
                        assert_latest_lookup("limits=4096/32000");
                        lookup("after-apply")
                    }
                    2 => {
                        assert_eq!(request.model, OPENROUTER_TARGET);
                        assert_latest_lookup("limits=768/12000");
                        events.push(Ok(ModelEvent::Text("done".into())));
                        Vec::new()
                    }
                    step => panic!("unexpected model request {step}"),
                };
                events.push(Ok(ModelEvent::Complete { calls, usage: None }));
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        let workspace = tempfile::tempdir().unwrap();
        let (mut worker, mut selected) = openrouter_live_fixture();
        worker.workspace = workspace.path().to_owned();
        selected.workspace.clone_from(&worker.workspace);
        let runtime = runtime::configure(&worker, false).await.unwrap();
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        worker
            .record_automatic_model_selection(&mut session)
            .unwrap();

        let model = Arc::new(LookupModel(AtomicUsize::new(0)));
        let selection = Arc::new(pi_rs::LiveModelSelection {
            adapter: model.clone(),
            provider: selected.recorded_provider().map(str::to_owned),
            request_provider: selected.provider.id().into(),
            model: selected.model.clone(),
            thinking: selected.thinking.clone(),
            limits: runtime::effective_limits(&selected),
        });
        let adapter = runtime::model_client(&selected, false, true).unwrap();
        let mut live = LiveModelRun::new(&worker, false, session.session_id(), Some(&runtime));
        session.set_live_model_control(live.control.clone());
        let mut staged = Some((selected, selection, adapter));
        let agent = pi_rs::Agent {
            model: model.as_ref(),
            ..runtime.agent(&worker, &session)
        };
        let (_tx, mut inputs) = mpsc::channel(1);
        let answer = agent
            .run(
                &mut session,
                Some("look up the catalog limits".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |event| {
                    if let Notification::Committed(record) = event
                        && matches!(record.event, Event::ModelRequested { .. })
                        && let Some((selected, selection, adapter)) = staged.take()
                    {
                        live.stage_selection(selected, selection, adapter, false);
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(answer, "done");
        assert_eq!(model.0.load(Ordering::SeqCst), 3);
    }
}

async fn wait_for_stopping(stopping: &AtomicBool) {
    while !stopping.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

const RPC_SELECTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

struct RpcSelectionNotification {
    event: LifecycleEvent,
    states: pi_rs::ExtensionStates,
    session_id: Uuid,
    done: oneshot::Sender<Result<()>>,
}

#[derive(Clone)]
struct RpcSelectionHooks {
    notifications: mpsc::UnboundedSender<Option<RpcSelectionNotification>>,
    catalog_usage: pi_rs::CatalogUsageRoute,
}

impl RpcSelectionHooks {
    fn start(
        registry: pi_rs::Registry,
        inputs: mpsc::Sender<AgentInput>,
        timeout: std::time::Duration,
        trace: bool,
    ) -> (Self, tokio::task::JoinHandle<()>) {
        let (notifications, mut receiver) = mpsc::unbounded_channel();
        let catalog_usage = pi_rs::CatalogUsageRoute::default();
        let task_catalog_usage = catalog_usage.clone();
        let task = tokio::spawn(async move {
            while let Some(Some(RpcSelectionNotification {
                event,
                states,
                session_id,
                done,
            })) = receiver.recv().await
            {
                let model = matches!(event, LifecycleEvent::ModelSelect { .. });
                let mut observer = |event: pi_rs::Notification<'_>| observe(event, trace);
                let inputs = &inputs;
                let catalog_usage = &task_catalog_usage;
                let notify = pi_rs::notify_extension_lifecycle_with_usage(
                    &registry,
                    event,
                    &states,
                    timeout,
                    &mut observer,
                    false,
                    |usage, scope| async move {
                        AgentInput::request_usage_with(
                            usage,
                            Some(session_id),
                            &scope,
                            None,
                            |input| async move {
                                if let Some(input) = catalog_usage.route(input) {
                                    inputs
                                        .send(input)
                                        .await
                                        .map_err(|_| "session is closed".to_owned())?;
                                }
                                Ok(())
                            },
                        )
                        .await
                    },
                );
                let result = if model {
                    if !matches!(
                        tokio::time::timeout(RPC_SELECTION_TIMEOUT, notify).await,
                        Ok(pi_rs::LifecycleNotificationOutcome::Completed)
                    ) {
                        Err(Error::Config(
                            "model selection notification timed out".into(),
                        ))
                    } else {
                        Ok(())
                    }
                } else {
                    notify.await;
                    Ok(())
                };
                let _ = done.send(result);
            }
        });
        (
            Self {
                notifications,
                catalog_usage,
            },
            task,
        )
    }

    fn enqueue(
        &self,
        event: LifecycleEvent,
        states: pi_rs::ExtensionStates,
        session_id: Uuid,
    ) -> Result<oneshot::Receiver<Result<()>>> {
        let (done, completion) = oneshot::channel();
        self.notifications
            .send(Some(RpcSelectionNotification {
                event,
                states,
                session_id,
                done,
            }))
            .map_err(|_| Error::Cancelled)?;
        Ok(completion)
    }

    async fn finish(
        self,
        mut task: tokio::task::JoinHandle<()>,
        forced: bool,
        interrupt: &CancellationToken,
    ) {
        let message = if forced {
            "forced shutdown".to_owned()
        } else {
            // All acknowledged notifications precede this marker.
            let _ = self.notifications.send(None);
            tokio::select! {
                result = tokio::time::timeout(RPC_SELECTION_TIMEOUT, &mut task) => {
                    match result {
                        Ok(Ok(())) => return,
                        Ok(Err(error)) => format!("shutdown drain failed: {error}"),
                        Err(_) => "shutdown drain timed out".to_owned(),
                    }
                }
                _ = interrupt.cancelled() => "shutdown drain interrupted".to_owned(),
            }
        };
        if !task.is_finished() {
            task.abort();
            let _ = task.await;
        }
        output(json!({"type":"selection_shutdown_warning","message":message}));
    }
}

fn respond_to_read(request: &serde_json::Value, result: Result<serde_json::Value>) {
    let command = request["type"].as_str().unwrap_or_default();
    if command == "get_entries" && matches!(&result, Err(Error::Config(_))) {
        output(super::rpc::response_value(request, result.map(Some)));
    } else {
        control_response(command, request.get("id").cloned(), result);
    }
}

fn control_response(
    command: &str,
    id: Option<serde_json::Value>,
    result: Result<serde_json::Value>,
) {
    control_response_with_operation(command, id, result, None);
}

fn control_response_with_operation(
    command: &str,
    id: Option<serde_json::Value>,
    result: Result<serde_json::Value>,
    operation: Option<u64>,
) {
    let mut response = json!({"type":"response","command":command,"success":result.is_ok()});
    if let Some(operation) = operation {
        response["_rpc_operation"] = json!(operation);
    }
    if let Some(id) = id {
        response["id"] = id;
    }
    match result {
        Ok(data) if !data.is_null() => response["data"] = data,
        Ok(_) => {}
        Err(Error::Cancelled) if command == "compact" => {
            response["error"] = json!("Compaction cancelled");
        }
        Err(Error::Config(message)) if command == "compact" => {
            response["error"] = json!(message);
        }
        Err(error) => response["error"] = json!(error.to_string()),
    }
    output(response);
}

pub(super) fn configured_queue_mode(args: &Cli, key: &str) -> Result<QueueMode> {
    Ok(serde_json::from_value(
        args.settings
            .value()
            .get(key)
            .cloned()
            .unwrap_or_else(|| json!("one-at-a-time")),
    )?)
}
pub(super) fn initialize_queue_modes(session: &mut Session, args: &mut Cli) -> Result<Vec<String>> {
    let fallback = args.settings.worker_fallback(&args.workspace, args.trusted);
    let settings = args.settings.reload_with_fallback(
        &args.workspace,
        args.trusted,
        fallback.as_ref().unwrap_or(&args.settings),
        args.project_workspace.as_ref(),
    )?;
    initialize_queue_modes_from_settings(session, &settings)?;
    let diagnostics = settings.diagnostics().to_vec();
    args.settings.apply_queue_reload(&settings);
    Ok(diagnostics)
}

fn initialize_queue_modes_from_settings(
    session: &mut Session,
    settings: &super::config::Settings,
) -> Result<()> {
    for (kind, key) in [
        (InputKind::Steer, "steeringMode"),
        (InputKind::FollowUp, "followUpMode"),
    ] {
        if !session.branch().iter().any(|record| matches!(record.event, pi_rs::Event::QueueModeSelected { kind: selected, .. } if selected == kind)) {
            let mode = settings.value().get(key).cloned().unwrap_or_else(|| json!("one-at-a-time"));
            session.set_queue_mode(kind, serde_json::from_value(mode)?)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod relay_live_model_tests {
    use super::*;
    use clap::Parser;

    #[tokio::test]
    async fn codemode_finds_the_retired_qwen_model_after_a_live_switch() {
        use pi_rs::{Message, Model, ModelEvent, ModelRequest, ModelStream, ToolCall};

        const PROVIDER: &str = "qwen-token-plan-individual";
        const RETIRED: &str = "qwen4-max-preview";

        struct LookupModel {
            first_request: AtomicBool,
            call_id: &'static str,
            expected: &'static str,
        }

        #[async_trait::async_trait]
        impl Model for LookupModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let mut events = Vec::new();
                let calls = if self.first_request.swap(false, Ordering::SeqCst) {
                    assert!(request.tools.iter().any(|tool| tool.name == "codemode"));
                    let provider = json!(PROVIDER);
                    let id = json!(RETIRED);
                    let code = format!(
                        "const m = await models.getModelOfType('chat', {provider}, {id}); \
                         text(m ? [m.id, m.input.join(','), m.maxTokens].join(':') : 'missing');"
                    );
                    vec![ToolCall {
                        id: self.call_id.into(),
                        name: "codemode".into(),
                        arguments: json!({"code": code}).to_string(),
                    }]
                } else {
                    assert!(
                        request
                            .messages
                            .iter()
                            .rev()
                            .find_map(|message| match message {
                                Message::Tool { content, .. } => Some(content),
                                _ => None,
                            })
                            .is_some_and(|content| content.contains(self.expected)),
                        "{:?}",
                        request.messages
                    );
                    events.push(Ok(ModelEvent::Text("done".into())));
                    vec![]
                };
                events.push(Ok(ModelEvent::Complete { calls, usage: None }));
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        async fn lookup(
            runtime: &runtime::Runtime,
            args: &Cli,
            session: &mut Session,
            call_id: &'static str,
            expected: &'static str,
        ) {
            let model = LookupModel {
                first_request: AtomicBool::new(true),
                call_id,
                expected,
            };
            let agent = pi_rs::Agent {
                model: &model,
                ..runtime.agent(args, session)
            };
            let (_tx, mut inputs) = mpsc::channel(1);
            let answer = agent
                .run(
                    session,
                    Some("look up the retired model".into()),
                    &mut inputs,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(answer, "done");
        }

        let workspace = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-skills",
            "--no-context-files",
            "--extension",
            "builtin:codemode",
            "--tools",
            "codemode",
        ]);
        args.workspace = workspace.path().to_owned();
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {(PROVIDER): {
                "baseUrl": "http://127.0.0.1:1/v1",
                "apiKey": "fixture-key"
            }}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider(PROVIDER).unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        args.model = "qwen4-max".into();
        args.remember_initial_selection();
        args.remember_advertised_models(super::super::CompleteCatalog {
            provider: args.provider.clone(),
            endpoint: args.endpoint.clone(),
            ollama_scope: None,
            qwen_configuration: Some(args.qwen_catalog_configuration()),
            models: Some(vec![args.model.clone(), RETIRED.into()]),
            generation: 0,
        });

        let mut runtime = runtime::configure(&args, false).await.unwrap();
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        args.record_automatic_model_selection(&mut session).unwrap();
        lookup(&runtime, &args, &mut session, "before-switch", "missing").await;

        let selected = args
            .prepare_model_change(
                args.provider.clone(),
                RETIRED.into(),
                Some("low".into()),
                pi_rs::ModelSelectSource::Cycle,
                super::super::ModelChangeMode::Live,
            )
            .unwrap();
        let live = LiveModelRun::new(&args, false, session.session_id(), None);
        let run_id = live.id;
        let state = Mutex::new(ControlState {
            live_model: Some(live),
            ..Default::default()
        });
        let request = terminal_live_model_request(Uuid::new_v4(), &selected);
        let Request::SelectLiveModel(request) = serde_json::from_value(request).unwrap() else {
            panic!("expected live model request");
        };
        assert!(
            select_live_model(&state, run_id, request, None)
                .await
                .unwrap()
        );
        let live = state.into_inner().unwrap().live_model.unwrap();
        let snapshot = Mutex::new(SessionSnapshot::from_session(&session, false));
        let (selected, adapter, _) =
            settle_live_model(live, &args, &snapshot, Some(&mut session)).unwrap();
        assert_eq!(selected.model, RETIRED);
        runtime.adopt_model(&selected, adapter);

        lookup(
            &runtime,
            &selected,
            &mut session,
            "after-switch",
            "qwen4-max-preview:text,image:393216",
        )
        .await;
    }

    #[tokio::test]
    async fn qwen_live_thinking_preserves_history_and_request_settings_in_both_modes() {
        let provider = "qwen-token-plan-individual";
        let saved = "qwen4-max-preview";
        let advertised = "QWEN4-MAX-PREVIEW";
        let mut args = Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers":{(provider):{
                "baseUrl":"http://127.0.0.1:1234/v1",
                "apiKey":"fixture-key",
                "modelOverrides":{(saved):{
                    "maxTokens":8192,
                    "inputLimits":{"images":{"resize":{"maxWidth":16}}}
                }}
            }}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider(provider).unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        args.model = "qwen4-max".into();
        args.remember_initial_selection();
        args.remember_advertised_models(super::super::CompleteCatalog {
            provider: args.provider.clone(),
            endpoint: args.endpoint.clone(),
            ollama_scope: None,
            qwen_configuration: Some(args.qwen_catalog_configuration()),
            models: Some(vec![advertised.into()]),
            generation: 0,
        });
        let assert_model = |selected: &Cli, level| {
            assert_eq!(selected.provider.id(), provider);
            assert_eq!(selected.endpoint, args.endpoint);
            assert_eq!(selected.model, advertised);
            assert_eq!(selected.recorded_model(), saved);
            assert_eq!(selected.thinking.as_deref(), Some(level));
            assert_eq!(
                selected.selected_model_metadata().unwrap().max_tokens,
                Some(8192)
            );
            assert_eq!(selected.model_image_resize().unwrap().max_width, Some(16));
        };
        for rpc in [false, true] {
            let mut selected = args.clone();
            let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            session
                .select_provider_model(Some(provider), saved, Some("xhigh"))
                .unwrap();
            session
                .append_user_with_images("pending reply".into(), vec![], None)
                .unwrap();
            selected.restore_session_model(&session).unwrap();
            selected
                .record_automatic_model_selection(&mut session)
                .unwrap();
            assert_model(&selected, "xhigh");

            let live = LiveModelRun::new(&selected, rpc, session.session_id(), None);
            let run_id = live.id;
            let control = live.control.clone();
            let state = Mutex::new(ControlState {
                live_model: Some(live),
                ..Default::default()
            });
            assert!(
                select_live_model(
                    &state,
                    run_id,
                    LiveModelRequest {
                        id: Uuid::new_v4(),
                        provider: provider.into(),
                        model: advertised.into(),
                        thinking: Some("low".into()),
                        reported_reasoning: Some(true),
                        reported_thinking: true,
                        relay_model_override: selected.model_profiles.relay_model_override.clone(),
                        openrouter_catalog: None,
                    },
                    None,
                )
                .await
                .unwrap()
            );

            let mut saw_thinking_change = false;
            let mut observe = |event: pi_rs::Notification<'_>| {
                if let pi_rs::Notification::Committed(record) = event
                    && let pi_rs::Event::ModelSelected { model, .. } = &record.event
                {
                    let target = pi_rs::observed_live_model().unwrap();
                    assert_eq!(model, saved);
                    assert_eq!(target.model, advertised);
                    assert_eq!(target.provider, provider);
                    assert_eq!(target.thinking.as_deref(), Some("low"));
                    assert_eq!(target.recorded_model.as_deref(), Some(saved));
                    saw_thinking_change = true;
                }
            };
            if rpc {
                control.commit_pending(&mut session, &mut observe);
            } else {
                control.apply_staged(&mut session, &mut observe).unwrap();
            }
            assert!(saw_thinking_change);
            let live = state.into_inner().unwrap().live_model.unwrap();
            let snapshot = Mutex::new(SessionSnapshot::from_session(&session, false));
            let (adopted, _, _) =
                settle_live_model(live, &selected, &snapshot, Some(&mut session)).unwrap();
            assert_model(&adopted, "low");

            // The run settled without recording any assistant output.
            assert_eq!(
                session.model_selection(),
                Some((saved.into(), Some("low".into())))
            );
            selected.restore_session_model(&session).unwrap();
            assert_model(&selected, "low");
        }

        // A live terminal cycle can introduce an alias the worker did not start with.
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        args.record_automatic_model_selection(&mut session).unwrap();
        let live = LiveModelRun::new(&args, false, session.session_id(), None);
        let run_id = live.id;
        let state = Mutex::new(ControlState {
            live_model: Some(live),
            ..Default::default()
        });
        let alias = args.qwen_relay_alias(&args.provider, saved).unwrap();
        let selected = args
            .prepare_model_change_with_relay_override(
                args.provider.clone(),
                advertised.into(),
                Some("low".into()),
                pi_rs::ModelSelectSource::Cycle,
                super::super::ModelChangeMode::Live,
                Some(alias),
            )
            .unwrap();
        let request = terminal_live_model_request(Uuid::new_v4(), &selected);
        let Request::SelectLiveModel(request) = serde_json::from_value(request).unwrap() else {
            panic!("expected live model request");
        };
        assert!(
            select_live_model(&state, run_id, request, None)
                .await
                .unwrap()
        );
        let live = state.into_inner().unwrap().live_model.unwrap();
        // At this boundary the worker still holds the initial arguments. The
        // image limits used by read and queued input must already have changed.
        let mut observed = false;
        live.control
            .apply_staged(&mut session, &mut |event| {
                if let pi_rs::Notification::Committed(record) = event
                    && matches!(record.event, pi_rs::Event::ModelSelected { .. })
                {
                    let target = pi_rs::observed_live_model().unwrap();
                    let profile = live_tool_profile(&args, &target).unwrap();
                    assert_eq!(target.recorded_model.as_deref(), Some(saved));
                    assert_eq!(
                        profile
                            .model_image_resize_for(&args.provider, &target.model)
                            .unwrap()
                            .max_width,
                        Some(16)
                    );
                    let explicit = pi_rs::ObservedLiveModel {
                        recorded_model: None,
                        ..target
                    };
                    let plain = live_tool_profile(&profile, &explicit).unwrap();
                    assert!(plain.model_profiles.relay_model_override.is_none());
                    observed = true;
                }
            })
            .unwrap();
        assert!(observed);
        let snapshot = Mutex::new(SessionSnapshot::from_session(&session, false));
        let (adopted, _, _) =
            settle_live_model(live, &args, &snapshot, Some(&mut session)).unwrap();
        assert_model(&adopted, "low");
        assert_eq!(
            session.model_selection(),
            Some((saved.into(), Some("low".into())))
        );
    }
}

#[cfg(test)]
mod share_context_tests {
    use super::*;
    use pi_rs::{Event, MemoryStore, Message, ModelRequest, Notification, Registry, Session};

    #[tokio::test]
    async fn custom_message_renderer_uses_displayed_record_timestamp_live_and_on_reopen() {
        struct TimestampRenderer;

        #[async_trait::async_trait]
        impl pi_rs::Extension for TimestampRenderer {
            fn id(&self) -> &str {
                "timestamp-renderer"
            }

            fn custom_message_renderer_types(&self) -> Vec<&str> {
                vec!["notice"]
            }

            async fn render_custom_message_with_context(
                &self,
                _message: &pi_rs::CustomMessage,
                context: &pi_rs::CustomMessageRenderContext<'_>,
            ) -> pi_rs::ExtensionResult<Option<pi_rs::RenderedCustomMessage>> {
                Ok(Some(pi_rs::RenderedCustomMessage {
                    lines: vec![vec![pi_rs::UiComponentSpan {
                        text: context.timestamp.unwrap_or("no timestamp").into(),
                        ..Default::default()
                    }]],
                    padding: context.options.output_pad,
                    ..Default::default()
                }))
            }
        }

        let mut registry = Registry::default();
        registry.register(Arc::new(TimestampRenderer)).unwrap();
        let messages = registry.custom_message_renderers();
        let entries = registry.custom_entry_renderers();
        let options = pi_rs::CustomMessageRenderOptions {
            output_pad: 2,
            ..Default::default()
        };
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut live = SessionSnapshot::from_session(&session, false);
        let version = session.records()[0].version;
        let message = pi_rs::CustomMessage {
            custom_type: "notice".into(),
            content: pi_rs::ContextContent::Text("same content".into()),
            display: true,
            details: None,
        };
        let delivery_id = Uuid::new_v4();
        let immediate = "2026-11-21T00:00:01Z";
        let delivered = "2026-11-21T00:00:03Z";
        for (id, timestamp, event) in [
            (
                2,
                Some(immediate),
                Event::CustomMessage {
                    message: message.clone(),
                },
            ),
            (
                3,
                Some("2026-11-21T00:00:02Z"),
                Event::CustomMessageQueued {
                    input: pi_rs::QueuedCustomMessage {
                        id: delivery_id,
                        delivery: pi_rs::CustomMessageDelivery::AfterTurn,
                        message: message.clone(),
                    },
                },
            ),
            (
                4,
                Some(delivered),
                Event::CustomMessageDelivered {
                    id: delivery_id,
                    message: message.clone(),
                },
            ),
            (5, None, Event::CustomMessage { message }),
        ] {
            let _ = live.record(&pi_rs::Record {
                id,
                timestamp: timestamp.map(str::to_owned),
                run_id: None,
                version,
                parent: Some(id - 1),
                event,
            });
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        Session::from_records(live.records.clone())
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        let reopened = SessionSnapshot::from_session(&Session::snapshot(path).unwrap(), false);

        for snapshot in [&live, &reopened] {
            assert!(
                snapshot
                    .transcript_render_record(3, &messages, &entries)
                    .is_none()
            );
            for (id, expected) in [(2, immediate), (4, delivered), (5, "no timestamp")] {
                let record = snapshot
                    .transcript_render_record(id, &messages, &entries)
                    .unwrap();
                let rendered = record.render(&messages, &entries, &options).await.unwrap();
                assert_eq!(rendered.lines[0][0].text, expected);
                assert_eq!(rendered.padding, 2);
            }
        }
    }

    #[test]
    fn tool_renderer_uses_committed_call_details_and_checks_operation_identity() {
        let operation = Uuid::new_v4();
        let record = |id, timestamp: &str, event| pi_rs::Record {
            timestamp: Some(timestamp.into()),
            id,
            version: 1,
            parent: id.checked_sub(1).filter(|parent| *parent != 0),
            run_id: None,
            event,
        };
        let snapshot = SessionSnapshot::new(
            vec![
                record(
                    1,
                    "2026-11-21T00:00:00Z",
                    Event::Assistant {
                        content: String::new(),
                        usage: None,
                        request_id: None,
                        invocations: vec![pi_rs::Invocation {
                            operation_id: operation,
                            call: pi_rs::ToolCall {
                                id: "native-id".into(),
                                name: "edit".into(),
                                arguments: r#"{"path":"example"}"#.into(),
                            },
                        }],
                    },
                ),
                record(
                    2,
                    "2026-11-21T00:00:01Z",
                    Event::ToolStarted {
                        operation_id: operation,
                        tool_execution: None,
                    },
                ),
                record(
                    3,
                    "2026-11-21T00:00:01.425Z",
                    Event::ToolFinished {
                        operation_id: operation,
                        outcome: pi_rs::Outcome::SucceededWithDetails {
                            output: "output".into(),
                            details: json!({"label":"from journal"}),
                        },
                        states: Default::default(),
                    },
                ),
            ],
            false,
        );
        let options = ToolRenderOptions {
            expanded: true,
            show_images: false,
            output_pad: 2,
            expand_key: Some("ctrl+o".into()),
            width: Some(72),
        };
        let records = ToolRenderRecords {
            invocation: 1,
            started: Some(2),
            result: Some(3),
            progress: 0,
            authorized_edit: false,
        };
        let context = SessionSnapshot::tool_render_context(
            operation,
            snapshot.tool_render_records(records),
            options.clone(),
            std::path::Path::new("."),
            None,
        )
        .unwrap();
        assert_eq!(context.tool_call_id, "native-id");
        assert_eq!(context.args["path"], "example");
        assert!(context.execution_started && context.args_complete && context.expanded);
        let result = context.result.unwrap();
        assert_eq!(result.content[0]["text"], "output");
        assert_eq!(result.details.unwrap()["label"], "from journal");
        assert_eq!(result.duration_ms, Some(425));

        let invocation = snapshot.tool_render_records(records);
        let shell = Some(pi_rs::ToolRenderShell::SelfFramed);
        let rendered = SessionSnapshot::authorized_edit_render_shell(
            operation,
            invocation[0].as_deref(),
            shell,
        )
        .unwrap();
        assert_eq!(rendered.shell, pi_rs::ToolRenderShell::SelfFramed);
        assert!(rendered.call.is_none() && rendered.result.is_none());
        assert!(
            SessionSnapshot::authorized_edit_render_shell(
                Uuid::new_v4(),
                invocation[0].as_deref(),
                shell,
            )
            .is_none()
        );

        let authorized = json!({
            "path":"rewritten",
            "edits":[{"oldText":"before","newText":"after"}],
        });
        for result in [None, Some(3)] {
            let context = SessionSnapshot::tool_render_context(
                operation,
                snapshot.tool_render_records(ToolRenderRecords {
                    started: result.map(|_| 2),
                    result,
                    ..records
                }),
                options.clone(),
                std::path::Path::new("."),
                Some(authorized.clone()),
            )
            .unwrap();
            assert_eq!(context.args, authorized);
            assert_eq!(context.execution_started, result.is_some());
            assert_eq!(context.result.is_some(), result.is_some());
        }

        assert!(
            SessionSnapshot::tool_render_context(
                Uuid::new_v4(),
                snapshot.tool_render_records(records),
                options,
                std::path::Path::new("."),
                None,
            )
            .is_none()
        );
    }

    #[test]
    fn rpc_preflight_abort_preserves_the_failure_and_the_settlement_signal() {
        let cancel = CancellationToken::new();
        let result = Err(Error::Budget);
        assert!(!worker_run_aborted(&result, true, false, &cancel));
        cancel.cancel();
        assert!(worker_run_aborted(&result, true, false, &cancel));
        assert!(matches!(result, Err(Error::Budget)));
        assert!(!worker_run_aborted(&result, false, false, &cancel));
        assert!(!worker_run_aborted(&Ok(()), true, false, &cancel));
        assert!(worker_run_aborted(
            &Err(Error::Cancelled),
            false,
            false,
            &cancel
        ));

        let migration_error = Err(Error::Extension {
            id: "fixture".into(),
            message: "migration failed".into(),
        });
        assert!(worker_run_aborted(&migration_error, true, true, &cancel));
        assert!(!worker_run_aborted(&migration_error, true, false, &cancel));
        assert!(worker_run_aborted(&migration_error, false, true, &cancel));
        assert!(!worker_run_aborted(
            &migration_error,
            false,
            true,
            &CancellationToken::new(),
        ));
    }

    #[test]
    fn worker_queue_modes_use_its_settings_snapshot() {
        let settings: super::super::config::Settings = serde_json::from_value(json!({
            "value":{"steeringMode":"all","followUpMode":"one-at-a-time"},
            "resource_layers":[], "diagnostics":["previous settings failed"],
            "live_auto_retry":null, "live_auto_compaction":null
        }))
        .unwrap();
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        super::initialize_queue_modes_from_settings(&mut session, &settings).unwrap();
        assert_eq!(session.queue_mode(InputKind::Steer), QueueMode::All);
        assert_eq!(
            session.queue_mode(InputKind::FollowUp),
            QueueMode::OneAtATime
        );
    }

    #[test]
    fn refresh_replaces_replay_state_before_later_pi_entry() {
        let first = Session::with_store(MemoryStore::default()).unwrap();
        let mut snapshot = SessionSnapshot::from_session(&first, true);
        let mut replacement = Session::with_store(MemoryStore::default()).unwrap();
        replacement
            .append_user_with_images("replacement".into(), vec![], None)
            .unwrap();
        assert!(snapshot.refresh(&replacement).is_empty());
        let mut source = replacement.records().last().unwrap().clone();
        source.id += 1;
        source.parent = Some(source.id - 1);
        source.timestamp = None;
        source.event = Event::SourceEntry {
            format: "pi".into(),
            entry: json!({"type":"message","id":"new","parentId":null,"message":{"role":"user","content":"later"}}),
        };
        let mut child = source.clone();
        child.id += 1;
        child.parent = Some(source.id);
        child.event = Event::User {
            content: "later".into(),
            input_id: None,
        };
        snapshot
            .record_metadata
            .insert(source.id, json!({"pi_rs_import_conversion_count_v1":1}));
        assert!(snapshot.record(&source).is_empty());
        let emitted = snapshot.record(&child);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["message"]["content"], "later");
    }

    #[test]
    fn live_legacy_model_source_waits_for_timestamp_distinct_native_child() {
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut snapshot = SessionSnapshot::new(session.records().to_vec(), true);
        let mut source = session.records()[0].clone();
        source.id = 2;
        source.parent = Some(1);
        source.timestamp = Some("2026-01-01T00:00:00.000Z".into());
        source.event = Event::SourceEntry {
            format: "pi".into(),
            entry: json!({"type":"model_change","id":"old","provider":"old","modelId":"shared"}),
        };
        let mut child = source.clone();
        child.id = 3;
        child.parent = Some(2);
        child.timestamp = Some("2026-01-01T00:00:00.000000Z".into());
        child.event = Event::ModelSelected {
            provider: Some("new".into()),
            model: "shared".into(),
            thinking: None,
        };
        assert!(snapshot.record(&source).is_empty());
        let emitted = snapshot.record(&child);
        let batch = Session::from_records(snapshot.records.clone()).unwrap();
        let batch = super::super::rpc_entries::Entries::new(&batch)
            .after(None)
            .unwrap();
        assert_eq!(emitted, *batch["entries"].as_array().unwrap());
        assert_eq!(emitted.len(), 3);
        assert_eq!(emitted[0]["provider"], "old");
        assert_eq!(emitted[1]["provider"], "new");
        assert_eq!(emitted[2]["type"], "thinking_level_change");
    }

    #[test]
    fn live_projection_emits_deferred_multirecord_source_once() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        writeln!(file, "{}", json!({"type":"message","id":"a","parentId":null,"message":{"role":"assistant","content":[{"type":"text","text":"answer"}],"stopReason":"stop"}})).unwrap();
        let session = super::super::session_import::read(file.path()).unwrap();
        let source = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "a")).unwrap().id;
        let mut snapshot =
            SessionSnapshot::new(session.records()[..source as usize - 1].to_vec(), true);
        snapshot
            .record_metadata
            .insert(source, session.record_metadata(source).unwrap().clone());
        assert!(
            snapshot
                .record(&session.records()[source as usize - 1])
                .is_empty()
        );
        assert!(
            snapshot
                .record(&session.records()[source as usize])
                .is_empty()
        );
        let partial = Session::from_records_with_metadata(
            snapshot.records.clone(),
            snapshot.record_metadata.clone(),
        )
        .unwrap();
        assert!(snapshot.refresh(&partial).is_empty());
        assert_eq!(snapshot.deferred_from, Some(source as usize - 1));
        let emitted = snapshot.record(&session.records()[source as usize + 1]);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["type"], "message");
        assert_eq!(emitted[0]["message"]["role"], "assistant");
        let projected = super::super::rpc_entries::Entries::new(&session)
            .after(None)
            .unwrap();
        assert_eq!(
            emitted[0],
            projected["entries"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()
                .clone()
        );
        let mut extra = session.records().last().unwrap().clone();
        extra.id += 1;
        extra.parent = Some(extra.id - 1);
        extra.event = Event::SessionInfo {
            name: None,
            cwd: None,
        };
        assert!(snapshot.record(&extra).is_empty());
    }

    #[test]
    fn live_projection_flushes_after_refresh_contains_final_conversion() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        writeln!(file, "{}", json!({"type":"message","id":"a","parentId":null,"message":{"role":"assistant","content":[{"type":"text","text":"answer"}],"stopReason":"stop"}})).unwrap();
        let session = super::super::session_import::read(file.path()).unwrap();
        let source = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "a")).unwrap().id;
        let mut snapshot =
            SessionSnapshot::new(session.records()[..source as usize - 1].to_vec(), true);
        snapshot
            .record_metadata
            .insert(source, session.record_metadata(source).unwrap().clone());
        assert!(
            snapshot
                .record(&session.records()[source as usize - 1])
                .is_empty()
        );
        assert!(
            snapshot
                .record(&session.records()[source as usize])
                .is_empty()
        );
        let emitted = snapshot.refresh(&session);
        assert!(snapshot.deferred_from.is_none());
        let last = &session.records()[source as usize + 1];
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["type"], "message");
        assert!(snapshot.record(last).is_empty());
        assert!(snapshot.record(last).is_empty());
    }

    #[test]
    fn deferred_refresh_revalidates_changed_ancestor_metadata() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"hello"}}),
            json!({"type":"message","id":"a","parentId":"u","message":{"role":"assistant","content":[{"type":"text","text":"answer"}]}}),
        ] {
            writeln!(file, "{entry}").unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let user = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "u")).unwrap().id;
        let assistant = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "a")).unwrap().id;
        let prefix = session.records()[..assistant as usize - 1].to_vec();
        let metadata = prefix
            .iter()
            .filter_map(|record| {
                session
                    .record_metadata(record.id)
                    .map(|value| (record.id, value.clone()))
            })
            .collect();
        let prefix = Session::from_records_with_metadata(prefix, metadata).unwrap();
        let mut snapshot = SessionSnapshot::from_session(&prefix, true);
        snapshot.record_metadata.insert(
            assistant,
            session.record_metadata(assistant).unwrap().clone(),
        );
        assert!(
            snapshot
                .record(&session.records()[assistant as usize - 1])
                .is_empty()
        );
        assert!(
            snapshot
                .record(&session.records()[assistant as usize])
                .is_empty()
        );
        let mut changed = snapshot.record_metadata.clone();
        changed.insert(user, json!({"pi_rs_import_conversion_count_v1":0}));
        let partial =
            Session::from_records_with_metadata(snapshot.records.clone(), changed).unwrap();
        assert!(snapshot.refresh(&partial).is_empty());
        assert!(snapshot.entries.as_ref().unwrap().is_invalid());
        assert!(
            snapshot
                .record(&session.records()[assistant as usize + 1])
                .is_empty()
        );
    }

    #[test]
    fn deferred_refresh_flushes_after_valid_ancestor_metadata_change() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"hello"}}),
            json!({"type":"message","id":"a","parentId":"u","message":{"role":"assistant","content":[{"type":"text","text":"answer"}]}}),
        ] {
            writeln!(file, "{entry}").unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let user = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "u")).unwrap().id;
        let assistant = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "a")).unwrap().id;
        let prefix = session.records()[..assistant as usize - 1].to_vec();
        let metadata = prefix
            .iter()
            .filter_map(|r| session.record_metadata(r.id).map(|m| (r.id, m.clone())))
            .collect();
        let prefix = Session::from_records_with_metadata(prefix, metadata).unwrap();
        let mut snapshot = SessionSnapshot::from_session(&prefix, true);
        snapshot.record_metadata.insert(
            assistant,
            session.record_metadata(assistant).unwrap().clone(),
        );
        assert!(
            snapshot
                .record(&session.records()[assistant as usize - 1])
                .is_empty()
        );
        assert!(
            snapshot
                .record(&session.records()[assistant as usize])
                .is_empty()
        );
        let mut metadata: std::collections::BTreeMap<_, _> = session
            .records()
            .iter()
            .filter_map(|r| session.record_metadata(r.id).map(|m| (r.id, m.clone())))
            .collect();
        metadata.insert(
            user,
            json!({"pi_rs_import_conversion_count_v1":1,"note":"updated"}),
        );
        let changed =
            Session::from_records_with_metadata(session.records().to_vec(), metadata).unwrap();
        let emitted = snapshot.refresh(&changed);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["message"]["role"], "assistant");
        assert!(
            snapshot
                .record(&session.records()[assistant as usize + 1])
                .is_empty()
        );
    }

    #[test]
    fn completing_refresh_does_not_emit_later_record_before_notification() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        writeln!(file, "{}", json!({"type":"message","id":"a","parentId":null,"message":{"role":"assistant","content":[{"type":"text","text":"answer"}],"stopReason":"stop"}})).unwrap();
        let mut session = super::super::session_import::read(file.path()).unwrap();
        let source = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "a")).unwrap().id;
        let final_conversion = session.records()[source as usize + 1].clone();
        session
            .append_user_with_images("later".into(), vec![], None)
            .unwrap();
        let later = session.records().last().unwrap().clone();
        let mut snapshot =
            SessionSnapshot::new(session.records()[..source as usize - 1].to_vec(), true);
        snapshot
            .record_metadata
            .insert(source, session.record_metadata(source).unwrap().clone());
        assert!(
            snapshot
                .record(&session.records()[source as usize - 1])
                .is_empty()
        );
        assert!(
            snapshot
                .record(&session.records()[source as usize])
                .is_empty()
        );
        let emitted = snapshot.refresh(&session);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["message"]["role"], "assistant");
        assert!(snapshot.record(&final_conversion).is_empty());
        let emitted = snapshot.record(&later);
        assert_eq!(emitted.len(), 1);
        assert_eq!(
            emitted[0]["message"]["content"],
            json!([{ "type":"text", "text":"later" }])
        );
        assert!(snapshot.record(&later).is_empty());
    }

    #[test]
    fn live_projection_validates_many_tool_records_only_at_completion() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        let calls: Vec<_> = (0..300).map(|index| json!({"type":"toolCall","id":format!("c{index}"),"name":"read","arguments":{}})).collect();
        writeln!(file, "{}", json!({"type":"message","id":"a","parentId":null,"message":{"role":"assistant","content":calls}})).unwrap();
        let session = super::super::session_import::read(file.path()).unwrap();
        let source = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "a")).unwrap().id;
        let mut snapshot =
            SessionSnapshot::new(session.records()[..source as usize - 1].to_vec(), true);
        snapshot
            .record_metadata
            .insert(source, session.record_metadata(source).unwrap().clone());
        let mut emitted = Vec::new();
        for record in &session.records()[source as usize - 1..] {
            emitted.extend(snapshot.record(record));
        }
        assert_eq!(snapshot.validation_attempts, 2);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["type"], "message");
    }

    #[test]
    fn live_projection_replays_each_of_many_sources_once() {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        let mut parent = serde_json::Value::Null;
        for index in 0..400 {
            let id = format!("m{index}");
            writeln!(file, "{}", json!({"type":"message","id":id,"parentId":parent,"message":{"role":"user","content":format!("message{index}")}})).unwrap();
            parent = json!(id);
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let first = session.records().iter().find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "m0")).unwrap().id;
        let mut snapshot =
            SessionSnapshot::new(session.records()[..first as usize - 1].to_vec(), true);
        let mut emitted = Vec::new();
        for record in &session.records()[first as usize - 1..] {
            if let Some(metadata) = session.record_metadata(record.id) {
                snapshot.record_metadata.insert(record.id, metadata.clone());
            }
            emitted.extend(snapshot.record(record));
        }
        assert_eq!(emitted.len(), 400);
        assert_eq!(snapshot.replay.checked_sources(), 400);
        assert_eq!(snapshot.replay.processed(), session.records().len());
    }

    #[test]
    fn replacing_source_provenance_rebuilds_live_projection() {
        for (initial, replacement) in [(0, 1), (1, 0)] {
            let base = Session::with_store(MemoryStore::default()).unwrap();
            let mut records = base.records().to_vec();
            let mut source = records[0].clone();
            source.id = 2;
            source.parent = Some(1);
            source.timestamp = None;
            source.event = Event::SourceEntry {
                format: "pi".into(),
                entry: json!({"type":"thinking_level_change","id":"s","thinkingLevel":"high"}),
            };
            records.push(source.clone());
            let mut child = source.clone();
            child.id = 3;
            child.parent = Some(2);
            child.event = Event::ModelSelected {
                model: "first".into(),
                provider: None,
                thinking: Some("high".into()),
            };
            records.push(child.clone());
            let session = Session::from_records_with_metadata(
                records,
                [(2, json!({"pi_rs_import_conversion_count_v1":initial}))]
                    .into_iter()
                    .collect(),
            )
            .unwrap();
            let mut snapshot = SessionSnapshot::from_session(&session, true);
            snapshot
                .record_metadata
                .insert(2, json!({"pi_rs_import_conversion_count_v1":replacement}));
            assert!(snapshot.record(&source).is_empty());
            let mut next = child;
            next.id = 4;
            next.parent = Some(3);
            next.event = Event::ModelSelected {
                model: "second".into(),
                provider: None,
                thinking: Some("high".into()),
            };
            let live = snapshot.record(&next);
            let restored = Session::from_records_with_metadata(
                snapshot.records.clone(),
                snapshot.record_metadata.clone(),
            )
            .unwrap();
            if replacement == 1 {
                assert!(live.is_empty());
                assert!(
                    super::super::rpc_entries::Entries::new(&restored)
                        .after(None)
                        .is_err()
                );
                continue;
            }
            let projection = super::super::rpc_entries::Entries::new(&restored)
                .after(None)
                .unwrap();
            let entries = projection["entries"].as_array().unwrap();
            assert_eq!(live, vec![entries.last().unwrap().clone()]);
            assert_eq!(
                live[0]["parentId"],
                if replacement == 0 { "3" } else { "2" }
            );
        }
    }

    #[test]
    fn initial_snapshot_releases_new_journal_lock_for_worker() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("new-session.jsonl");
        let mut args = <Cli as clap::Parser>::parse_from(["pi"]);
        args.session = path.clone();
        let (snapshot, session_id) = open_initial_snapshot(&args, true, None).unwrap();
        let worker_session = Session::open(&path).unwrap();
        assert_eq!(snapshot.records[0].id, worker_session.records()[0].id);
        assert_eq!(session_id, worker_session.session_id());
    }

    #[test]
    fn program_resume_worker_cannot_recreate_its_deleted_journal() {
        let root = tempfile::tempdir().unwrap();
        let mut args = <Cli as clap::Parser>::parse_from(["pi"]);
        args.session = root.path().join("restored.jsonl");
        args.bind_existing_session();
        drop(Session::open(&args.session).unwrap());
        std::fs::remove_file(&args.session).unwrap();

        assert!(open_initial_snapshot(&args, false, None).is_err());
        assert!(args.open_session().is_err());
        assert!(!args.session.exists());

        // An explicit new session can still create its own journal.
        args.session = root.path().join("ordinary.jsonl");
        open_initial_snapshot(&args, false, None).unwrap();
        assert!(args.session.is_file());
    }

    #[test]
    fn live_session_snapshot_preserves_compaction_metadata_for_rpc_reads() {
        let base = Session::with_store(MemoryStore::default()).unwrap();
        let mut records = base.records().to_vec();
        let id = records.len() as u64 + 1;
        records.push(pi_rs::Record {
            timestamp: None,
            run_id: None,
            version: records[0].version,
            id,
            parent: Some(id - 1),
            event: Event::Compacted {
                summary: "summary".into(),
                system_prompt: None,
                retain_from: None,
                tokens_before: None,
                states: Default::default(),
                usage: None,
                usage_metadata: None,
            },
        });
        let metadata = json!({"fromExtension":true,"details":{"origin":"hook"}});
        let session = Session::from_records_with_metadata(
            records,
            [(id, metadata.clone())].into_iter().collect(),
        )
        .unwrap();
        let mut snapshot = SessionSnapshot::from_session(&session, true);
        let restored = Session::from_records_with_metadata(
            snapshot.records.clone(),
            snapshot.record_metadata.clone(),
        )
        .unwrap();
        assert_eq!(restored.record_metadata(id), Some(&metadata));
        let _ = snapshot.refresh(&session);
        assert_eq!(snapshot.record_metadata.get(&id), Some(&metadata));
    }

    #[test]
    fn stalled_share_reader_does_not_delay_runtime_shutdown() {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let session = Session::with_store(MemoryStore::default()).unwrap();
                let snapshot = Arc::new(Mutex::new(SessionSnapshot::new(
                    session.records().to_vec(),
                    false,
                )));
                tokio::spawn(share_snapshot_background(
                    Arc::new(Mutex::new(ControlState::default())),
                    snapshot,
                    Arc::new(tokio::sync::Semaphore::new(1)),
                    move || {
                        started_tx.send(()).unwrap();
                        let _ = release_rx.recv_timeout(std::time::Duration::from_secs(10));
                        None
                    },
                ));
                tokio::task::yield_now().await;
                started_rx
                    .recv_timeout(std::time::Duration::from_secs(3))
                    .unwrap();
            });
            drop(runtime);
            done_tx.send(()).unwrap();
        });
        let completed = done_rx.recv_timeout(std::time::Duration::from_secs(3));
        let _ = release_tx.send(());
        worker.join().unwrap();
        completed.expect("runtime shutdown waited for a stalled reader");
    }

    #[test]
    fn share_preparation_does_not_hold_worker_locks_and_rejects_changes() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let mut initial = SessionSnapshot::new(session.records().to_vec(), true);
        initial.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "live".into(),
            tools: vec![],
        }));
        let snapshot = Arc::new(Mutex::new(initial));
        let active = Arc::new(Mutex::new(ControlState::default()));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn({
            let active = active.clone();
            let snapshot = snapshot.clone();
            move || {
                snapshot_for_share_with_hook(&active, &snapshot, None, || {
                    started_tx.send(()).unwrap();
                    release_rx
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap();
                })
            }
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(3))
            .unwrap();
        let mut state = active
            .try_lock()
            .expect("control lock held during preparation");
        let mut worker = snapshot
            .try_lock()
            .expect("snapshot lock held during preparation");
        state.token = Some(CancellationToken::new());
        session
            .append_user_with_images("foreground progress".into(), vec![], None)
            .unwrap();
        worker.record(session.records().last().unwrap());
        state.token = None;
        drop(worker);
        drop(state);
        release_tx.send(()).unwrap();
        assert!(
            reader
                .join()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("changed")
        );
        assert_eq!(
            snapshot.lock().unwrap().records.len(),
            session.records().len()
        );
    }

    #[test]
    fn transient_streaming_does_not_invalidate_large_shared_context() {
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let context = Arc::new(super::super::sessions::ShareContext {
            system_prompt: "x".repeat(2_000_000),
            tools: vec![],
        });
        let mut initial = SessionSnapshot::new(session.records().to_vec(), false);
        initial.share_base = Some(context.clone());
        let snapshot = Arc::new(Mutex::new(initial));
        let active = Arc::new(Mutex::new(ControlState {
            token: Some(CancellationToken::new()),
            ..Default::default()
        }));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn({
            let active = active.clone();
            let snapshot = snapshot.clone();
            move || {
                snapshot_for_share_with_hook(&active, &snapshot, None, || {
                    started_tx.send(()).unwrap();
                    release_rx
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap();
                })
            }
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(3))
            .unwrap();
        assert!(
            Arc::strong_count(&context) >= 3,
            "share capture must retain references, not clone the context"
        );
        let _state = active
            .try_lock()
            .expect("control lock held during preparation");
        let mut worker = snapshot
            .try_lock()
            .expect("snapshot lock held during preparation");
        let version = worker.revision;
        let mut summary = false;
        worker.track_share_event(&Notification::Text("streaming"), &mut summary);
        worker.track_share_event(&Notification::Reasoning("thinking"), &mut summary);
        assert_eq!(worker.revision, version);
        drop(worker);
        drop(_state);
        release_tx.send(()).unwrap();
        assert_eq!(
            reader.join().unwrap().unwrap().context.system_prompt,
            context.system_prompt
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn slow_share_disk_read_does_not_block_worker_progress() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let mut session = Session::open(&path).unwrap();
        let mut initial = SessionSnapshot::new(session.records().to_vec(), true);
        initial.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "live".into(),
            tools: vec![],
        }));
        let snapshot = Arc::new(Mutex::new(initial));
        let active = Arc::new(Mutex::new(ControlState::default()));
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let read = tokio::spawn(share_snapshot_background(
            active.clone(),
            snapshot.clone(),
            slots.clone(),
            move || {
                let stale = Session::snapshot(path).unwrap();
                let _ = started_tx.send(());
                release_rx
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .ok()?;
                Some(stale)
            },
        ));
        started_rx.await.unwrap();
        // This runs on the same single-thread runtime while the filesystem
        // reader is paused; a second read fails immediately without spawning.
        let rejected =
            share_snapshot_background(active.clone(), snapshot.clone(), slots.clone(), || {
                panic!("reader must not start")
            })
            .await;
        assert!(
            rejected
                .unwrap_err()
                .to_string()
                .contains("already being read")
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            {
                active.lock().unwrap().token = Some(CancellationToken::new());
            }
            tokio::task::yield_now().await;
            session
                .append_user_with_images("model progressed".into(), vec![], None)
                .unwrap();
            let mut state = active.lock().unwrap();
            let mut worker = snapshot.lock().unwrap();
            assert_eq!(worker.record(session.records().last().unwrap()).len(), 1);
            worker.settle_share_context();
            state.token = None;
        })
        .await
        .unwrap();
        let head = session.head();
        release_tx.send(()).unwrap();
        let result = read.await.unwrap().unwrap();
        assert_eq!(result.head, head);
        session
            .append_user_with_images("next event".into(), vec![], None)
            .unwrap();
        assert_eq!(
            snapshot
                .lock()
                .unwrap()
                .record(session.records().last().unwrap())
                .len(),
            1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn active_share_uses_memory_without_reading_disk() {
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut initial = SessionSnapshot::new(session.records().to_vec(), false);
        initial.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "live".into(),
            tools: vec![],
        }));
        let result = share_snapshot_background(
            Arc::new(Mutex::new(ControlState {
                token: Some(CancellationToken::new()),
                ..Default::default()
            })),
            Arc::new(Mutex::new(initial)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            || panic!("active share must not read the disk"),
        )
        .await
        .unwrap();
        assert_eq!(result.context.system_prompt, "live");
    }

    #[test]
    fn delayed_share_disk_read_cannot_rewind_settled_worker_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("session.jsonl");
        let mut session = Session::open(&path).unwrap();
        let mut initial = SessionSnapshot::new(session.records().to_vec(), true);
        initial.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "live".into(),
            tools: vec![],
        }));
        let snapshot = Arc::new(Mutex::new(initial));
        let active = Arc::new(Mutex::new(ControlState {
            token: Some(CancellationToken::new()),
            ..Default::default()
        }));
        let (read_tx, read_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn({
            let snapshot = snapshot.clone();
            let active = active.clone();
            let path = path.clone();
            move || {
                let stale = Session::snapshot(path).unwrap();
                read_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
                snapshot_for_share(&active, &snapshot, Some(stale)).unwrap()
            }
        });
        read_rx.recv().unwrap();
        session
            .append_user_with_images("committed while reading".into(), vec![], None)
            .unwrap();
        {
            let mut state = active.lock().unwrap();
            let mut worker = snapshot.lock().unwrap();
            assert_eq!(worker.record(session.records().last().unwrap()).len(), 1);
            worker.settle_share_context();
            state.token = None;
        }
        let committed_head = session.head();
        resume_tx.send(()).unwrap();
        let result = reader.join().unwrap();
        assert_eq!(result.head, committed_head);
        assert_eq!(result.context.system_prompt, "live");
        session
            .append_user_with_images("later event".into(), vec![], None)
            .unwrap();
        let mut worker = snapshot.lock().unwrap();
        let entries = worker.record(session.records().last().unwrap());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["id"], session.head().to_string());
        assert_eq!(
            entries[0]["message"]["content"],
            json!([{ "type":"text", "text":"later event" }])
        );
        assert_eq!(worker.share_snapshot().unwrap().head, session.head());
    }

    #[test]
    fn idle_share_rejects_divergent_journal_prefix() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append_user_with_images("original".into(), vec![], None)
            .unwrap();
        let mut snapshot = SessionSnapshot::new(session.records().to_vec(), false);
        let mut records = session.records().to_vec();
        if let Event::User { content, .. } = &mut records[1].event {
            *content = "changed".into();
        } else {
            panic!("expected user record");
        }
        let mut replacement = Session::from_records(records).unwrap();
        replacement
            .append_user_with_images("new".into(), vec![], None)
            .unwrap();
        snapshot.refresh_if_extends(&replacement);
        assert_eq!(snapshot.records.len(), session.records().len());
        assert!(
            matches!(&snapshot.records[1].event, Event::User { content, .. } if content == "original")
        );
    }

    #[test]
    fn selected_catalog_survives_settling_and_uses_runtime_prompt() {
        let root = tempfile::tempdir().unwrap();
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut snapshot = SessionSnapshot::new(session.records().to_vec(), false);
        snapshot.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "old prompt".into(),
            tools: vec![],
        }));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(CodingTools::local(root.path()).unwrap()))
            .unwrap();
        let mut summary = false;
        snapshot.track_share_event(
            &Notification::ModelContext {
                system_prompt: "refreshed prompt",
                registry: &registry,
            },
            &mut summary,
        );
        let request = ModelRequest {
            model: "fixture".into(),
            messages: vec![Message::System {
                content: "request-specific prompt".into(),
            }],
            tools: vec![],
            max_output_tokens: 1,
        };
        snapshot.track_share_event(&Notification::Request(&request), &mut summary);
        assert_eq!(
            snapshot.share_snapshot().unwrap().context.system_prompt,
            "refreshed prompt"
        );
        snapshot.settle_share_context();
        let context = snapshot.share_snapshot().unwrap().context;
        assert_eq!(context.system_prompt, "refreshed prompt");
        assert!(context.tools.iter().any(|tool| tool.name == "read"));
    }

    #[test]
    fn live_share_uses_current_tools_not_transcript_declarations() {
        let root = tempfile::tempdir().unwrap();
        let seed = Session::with_store(MemoryStore::default()).unwrap();
        let mut records = seed.records().to_vec();
        records.push(pi_rs::Record {
            timestamp: None,
            run_id: None,
            version: records[0].version,
            id: 2,
            parent: Some(1),
            event: Event::SystemCheckpoint {
                content: "session prompt".into(),
                sections: vec![],
                tools_added: vec![],
                tools_removed: vec![],
            },
        });
        let session = Session::from_records(records).unwrap();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(CodingTools::local(root.path()).unwrap()))
            .unwrap();
        let mut snapshot = SessionSnapshot::new(session.records().to_vec(), false);
        let mut summary = false;
        snapshot.track_share_event(
            &Notification::ModelContext {
                system_prompt: "fallback",
                registry: &registry,
            },
            &mut summary,
        );
        let request = ModelRequest {
            model: "fixture".into(),
            messages: vec![Message::System {
                content: "transformed request".into(),
            }],
            tools: vec![],
            max_output_tokens: 1,
        };
        snapshot.track_share_event(&Notification::Request(&request), &mut summary);
        let result = snapshot_for_share(
            &Mutex::new(ControlState {
                token: Some(CancellationToken::new()),
                ..Default::default()
            }),
            &Mutex::new(snapshot),
            None,
        )
        .unwrap();
        assert_eq!(result.context.system_prompt, "session prompt");
        assert!(result.context.tools.iter().any(|tool| tool.name == "read"));
    }

    #[tokio::test]
    async fn running_agent_keeps_refreshed_catalog_after_request() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct Refresh {
            fired: AtomicBool,
            workspace: PathBuf,
        }
        #[async_trait::async_trait]
        impl pi_rs::RegistryRefresher for Refresh {
            async fn refresh(&self, current: &Registry) -> Result<Option<pi_rs::RegistryUpdate>> {
                if self.fired.swap(true, Ordering::SeqCst) {
                    return Ok(None);
                }
                let mut registry = current.clone();
                registry.register(Arc::new(CodingTools::local(&self.workspace)?))?;
                Ok(Some(pi_rs::RegistryUpdate {
                    registry,
                    system_prompt: Some("refreshed runtime prompt".into()),
                }))
            }
        }
        struct Model;
        #[async_trait::async_trait]
        impl pi_rs::Model for Model {
            async fn stream(&self, _: ModelRequest) -> Result<pi_rs::ModelStream> {
                Ok(Box::pin(futures_util::stream::iter(vec![
                    Ok(pi_rs::ModelEvent::Text("done".into())),
                    Ok(pi_rs::ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }
        let root = tempfile::tempdir().unwrap();
        let mut registry = Registry::default();
        registry.set_refresher(Arc::new(Refresh {
            fired: AtomicBool::new(false),
            workspace: root.path().into(),
        }));
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let mut snapshot = SessionSnapshot::new(session.records().to_vec(), false);
        snapshot.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "old".into(),
            tools: vec![],
        }));
        let agent = pi_rs::Agent {
            model: &Model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "old",
            limits: Default::default(),
        };
        let (_tx, mut inputs) = tokio::sync::mpsc::channel(1);
        let mut summary = false;
        let mut saw_boundary = false;
        agent
            .run(
                &mut session,
                Some("hello".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |event| {
                    snapshot.track_share_event(&event, &mut summary);
                    if let Notification::Committed(record) = &event {
                        snapshot.record(record);
                        if matches!(record.event, Event::ModelRequested { .. }) {
                            saw_boundary = true;
                            assert!(snapshot.share_snapshot().is_err());
                        }
                    }
                },
            )
            .await
            .unwrap();
        assert!(saw_boundary);
        snapshot.settle_share_context();
        let context = snapshot.share_snapshot().unwrap().context;
        assert_eq!(context.system_prompt, "refreshed runtime prompt");
        assert!(context.tools.iter().any(|tool| tool.name == "read"));
    }

    #[test]
    fn request_commit_boundary_never_exposes_mismatched_context() {
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut snapshot = SessionSnapshot::new(session.records().to_vec(), false);
        snapshot.share_base = Some(Arc::new(super::super::sessions::ShareContext {
            system_prompt: "base".into(),
            tools: vec![],
        }));
        let record = pi_rs::Record {
            timestamp: None,
            run_id: None,
            version: session.records()[0].version,
            id: 2,
            parent: Some(1),
            event: Event::ModelRequested {
                model: "fixture".into(),
                messages: 1,
                tools: 0,
                max_output_tokens: 1,
                request_id: None,
                context_head: None,
                context_sha256: None,
                context_transformed: None,
                context_configuration_sha256: None,
                tool_decision: None,
            },
        };
        let mut summary = false;
        snapshot.track_share_event(&Notification::Committed(&record), &mut summary);
        snapshot.record(&record);
        assert!(
            snapshot
                .share_snapshot()
                .unwrap_err()
                .to_string()
                .contains("context is changing")
        );
        let request = ModelRequest {
            model: "fixture".into(),
            messages: vec![Message::System {
                content: "new".into(),
            }],
            tools: vec![],
            max_output_tokens: 1,
        };
        snapshot.track_share_event(&Notification::Request(&request), &mut summary);
        let result = snapshot.share_snapshot().unwrap();
        assert_eq!(result.head, 2);
        assert_eq!(result.context.system_prompt, "base");
    }
}

#[cfg(test)]
mod message_host_tests {
    use super::*;

    #[tokio::test]
    async fn queued_image_batch_uses_the_applied_model_during_a_live_switch() {
        check_queued_image_batch_model(QueuedImageBatch::InRun).await;
    }

    #[tokio::test]
    async fn queued_worker_start_uses_the_model_applied_before_the_batch() {
        check_queued_image_batch_model(QueuedImageBatch::WorkerFollowUp).await;
    }

    #[tokio::test]
    async fn queued_worker_start_uses_the_initial_model_and_allows_a_live_switch_on_retry() {
        check_queued_image_batch_model(QueuedImageBatch::WorkerRetry).await;
    }

    #[tokio::test]
    async fn queued_worker_start_allows_a_live_switch_on_preparation_retry() {
        check_queued_image_batch_model(QueuedImageBatch::WorkerPreparationRetry).await;
    }

    enum QueuedImageBatch {
        InRun,
        WorkerFollowUp,
        WorkerRetry,
        WorkerPreparationRetry,
    }

    async fn check_queued_image_batch_model(case: QueuedImageBatch) {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use clap::Parser;
        use pi_rs::{
            Event, Extension, ExtensionResult, ExtensionState, ImageContent, Message, Model,
            ModelEvent, ModelRequest, ModelStream,
        };
        use tokio::sync::Notify;

        let queued_only = !matches!(case, QueuedImageBatch::InRun);
        let retry_first_request = matches!(case, QueuedImageBatch::WorkerRetry);
        let retry_first_preparation = matches!(case, QueuedImageBatch::WorkerPreparationRetry);
        let has_second_request = queued_only && !retry_first_preparation;

        #[derive(Default)]
        struct Capture {
            requests: Mutex<Vec<ModelRequest>>,
            prepared_models: Mutex<Vec<String>>,
            first_request: Notify,
            release_first_request: Notify,
            retry_first_request: bool,
            retry_first_preparation: bool,
        }

        #[async_trait::async_trait]
        impl Model for Capture {
            async fn prepare_context<'a>(
                &'a self,
                request: &ModelRequest,
            ) -> Result<Option<Arc<dyn Model + 'a>>> {
                let mut models = self.prepared_models.lock().unwrap();
                models.push(request.model.clone());
                if self.retry_first_preparation && models.len() == 1 {
                    return Err(Error::RetryableModel("fixture preparation retry".into()));
                }
                Ok(None)
            }

            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let first = {
                    let mut requests = self.requests.lock().unwrap();
                    requests.push(request);
                    requests.len() == 1
                };
                if first {
                    self.first_request.notify_one();
                    self.release_first_request.notified().await;
                    if self.retry_first_request {
                        return Err(Error::RetryableModel("fixture retry".into()));
                    }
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

        #[derive(Default)]
        struct CaptureStarts(Mutex<Vec<(Uuid, String)>>);

        #[async_trait::async_trait]
        impl Extension for CaptureStarts {
            fn id(&self) -> &str {
                "capture-agent-start"
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle(
                &self,
                event: &LifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<()> {
                if let LifecycleEvent::AgentStart { run_id, model, .. } = event {
                    self.0.lock().unwrap().push((*run_id, model.clone()));
                }
                Ok(())
            }
        }

        let root = tempfile::tempdir().unwrap();
        let mut session = Session::open(root.path().join("session.jsonl")).unwrap();
        if retry_first_request || retry_first_preparation {
            session.retry_control().configure(pi_rs::RetrySettings {
                base_delay_ms: 0,
                max_retries: 1,
                ..pi_rs::RetrySettings::pi_defaults()
            });
        }
        session
            .set_queue_mode(InputKind::Steer, QueueMode::All)
            .unwrap();
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(40, 20)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let original = ImageContent {
            data: STANDARD.encode(png.into_inner()),
            mime_type: "image/png".into(),
        };
        let (sender, mut inputs) = mpsc::channel(2);
        let image_input = |text: &str, kind| {
            AgentInput::Message(QueuedMessage {
                input: pi_rs::QueuedInput {
                    id: Uuid::new_v4(),
                    kind,
                    content: text.into(),
                },
                images: vec![original.clone()],
            })
        };
        for text in ["first", "second"] {
            let input = image_input(text, InputKind::Steer);
            if queued_only {
                input.apply(&mut session, &mut |_| {}).unwrap();
            } else {
                sender
                    .try_send(input)
                    .unwrap_or_else(|_| panic!("fixture queue should have space"));
            }
        }

        let mut args = Cli::parse_from(["pi", "--offline", "--model", "initial"]);
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers": {"ollama": {"models": [
                {"id": "initial", "inputLimits": {"images": {"resize": {"maxWidth": 40}}}},
                {"id": "delivery", "inputLimits": {"images": {"resize": {"maxWidth": 24}}}},
                {"id": "next", "inputLimits": {"images": {"resize": {"maxWidth": 16}}}},
                {"id": "last", "inputLimits": {"images": {"resize": {"maxWidth": 12}}}}
            ]}}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("ollama").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        let adapter = runtime::model_client(&args, false, true).unwrap();
        let live = LiveModelRun::new(&args, false, session.session_id(), None);
        session.set_live_model_control(live.control.clone());
        let state = Arc::new(Mutex::new(ControlState {
            input_image_profile: args.model_image_resize(),
            live_model: Some(live),
            ..Default::default()
        }));
        let model = Arc::new(Capture {
            retry_first_request,
            retry_first_preparation,
            ..Capture::default()
        });
        let stage = |name: &str| {
            let mut selected = args.clone();
            selected.model = name.into();
            let selection = Arc::new(pi_rs::LiveModelSelection {
                adapter: model.clone(),
                provider: None,
                request_provider: "ollama".into(),
                model: selected.model.clone(),
                thinking: None,
                limits: Default::default(),
            });
            state
                .lock()
                .unwrap()
                .live_model
                .as_mut()
                .unwrap()
                .stage_selection(selected, selection, adapter.clone(), false);
        };
        if !retry_first_request {
            stage("delivery");
        }

        let first_prepared = Arc::new(Notify::new());
        let release_first = Arc::new(Notify::new());
        let prepare = {
            let state = state.clone();
            let first_prepared = first_prepared.clone();
            let release_first = release_first.clone();
            move |mut text, mut images| {
                let profile = state.lock().unwrap().queued_image_profile();
                let first_prepared = first_prepared.clone();
                let release_first = release_first.clone();
                async move {
                    resize_extension_images(&mut text, &mut images, profile, true).await?;
                    if text == "first" {
                        first_prepared.notify_one();
                        release_first.notified().await;
                    }
                    Ok((text, images))
                }
            }
        };
        let starts = Arc::new(CaptureStarts::default());
        let mut registry = pi_rs::Registry::default();
        if queued_only {
            registry.register(starts.clone()).unwrap();
        }
        let agent = pi_rs::Agent {
            model: model.as_ref(),
            model_name: "initial",
            registry: &registry,
            system_prompt: "",
            limits: Default::default(),
        };
        let cancel = CancellationToken::new();
        let run_id = Uuid::new_v4();
        let operation = Box::pin(async {
            let mut observe = |_: pi_rs::Notification<'_>| {};
            if queued_only {
                let (delivered, model) = agent
                    .apply_worker_queued_inputs(&mut session, &cancel, &mut observe)
                    .await?;
                assert!(delivered);
                agent
                    .run_correlated_for_worker_with_queue(
                        &mut session,
                        run_id,
                        None,
                        false,
                        model,
                        &mut inputs,
                        &cancel,
                        &mut |_| Ok(()),
                        &mut |_| {},
                    )
                    .await
            } else {
                agent
                    .run_correlated(
                        &mut session,
                        run_id,
                        Some("start".into()),
                        &mut inputs,
                        &cancel,
                        &mut observe,
                    )
                    .await
            }
        });
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(
                pi_rs::with_admitted_queue_image_preparer(prepare, operation),
                async {
                    first_prepared.notified().await;
                    stage("next");
                    release_first.notify_one();

                    model.first_request.notified().await;
                    if has_second_request {
                        stage("last");
                        if !retry_first_request {
                            sender
                                .try_send(image_input("follow-up", InputKind::FollowUp))
                                .unwrap_or_else(|_| panic!("fixture queue should have space"));
                        }
                    }
                    model.release_first_request.notify_one();
                },
            )
        })
        .await
        .expect("queued delivery and model switch should complete");
        assert_eq!(result.unwrap(), "done");

        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), if has_second_request { 2 } else { 1 });
        let (delivery_model, first_width) = if retry_first_request {
            ("initial", 40)
        } else {
            ("delivery", 24)
        };
        let first_request_model = if retry_first_preparation {
            assert_eq!(
                model.prepared_models.lock().unwrap().as_slice(),
                ["delivery", "next"],
            );
            "next"
        } else {
            delivery_model
        };
        assert_eq!(requests[0].model, first_request_model);
        if queued_only {
            assert_eq!(
                starts.0.lock().unwrap().as_slice(),
                [(run_id, delivery_model.to_owned())],
            );
        }
        assert!(
            session
                .records()
                .iter()
                .filter(|record| matches!(record.event, Event::ModelRequested { .. }))
                .map(|record| record.run_id)
                .eq(std::iter::repeat_n(Some(run_id), requests.len()))
        );
        let expected = [
            ("first", first_width),
            ("second", first_width),
            ("follow-up", 12),
        ];
        let assert_images = |request: &ModelRequest, expected: &[(&str, u32)]| {
            let images: Vec<_> = request
                .messages
                .iter()
                .filter_map(|message| match message {
                    Message::UserWithImages { content, images } => Some((content, images)),
                    _ => None,
                })
                .collect();
            assert_eq!(images.len(), expected.len());
            for ((content, images), (text, width)) in images.into_iter().zip(expected) {
                assert_eq!(content.as_str(), *text);
                let [image] = images.as_slice() else {
                    panic!("expected one attachment");
                };
                let bytes = STANDARD.decode(&image.data).unwrap();
                assert_eq!(image::load_from_memory(&bytes).unwrap().width(), *width);
            }
        };
        assert_images(&requests[0], &expected[..2]);
        if has_second_request {
            assert_eq!(requests[1].model, "last");
            let count = if retry_first_request { 2 } else { 3 };
            assert_images(&requests[1], &expected[..count]);
        }

        let sent = requests
            .last()
            .unwrap()
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::UserWithImages { content, images } => Some((content, images)),
                _ => None,
            });
        let recorded = session
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::UserWithImages {
                    content, images, ..
                } => Some((content, images)),
                _ => None,
            });
        assert!(recorded.eq(sent));
    }

    #[tokio::test]
    async fn extension_images_keep_original_data_when_auto_resize_is_disabled() {
        let original = pi_rs::ImageContent {
            data: "iVBORw0KGgo=".into(),
            mime_type: "image/png".into(),
        };
        for profile in [None, Some(ImageResizeProfile::default())] {
            let mut text = "caption".to_owned();
            let mut images = vec![original.clone()];
            resize_extension_images(&mut text, &mut images, profile, false)
                .await
                .unwrap();
            assert_eq!(text, "caption");
            assert_eq!(images.as_slice(), std::slice::from_ref(&original));
        }
    }

    #[tokio::test]
    async fn tool_user_images_are_prepared_at_queue_delivery() {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use pi_rs::{
            ContentBlock, ContextContent, Event, Extension, ExtensionState, ExtensionUserMessage,
            ImageContent, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool,
            ToolCall, ToolContext, ToolHost, ToolSpec, UserMessageDelivery, with_queue_image_preparer,
        };
        use std::sync::atomic::AtomicU32;
        use tokio::sync::Notify;

        #[derive(Default)]
        struct Capture(Mutex<Vec<ModelRequest>>);

        #[async_trait::async_trait]
        impl Model for Capture {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let events = if request.model == "initial" {
                    vec![Ok(ModelEvent::Complete {
                        calls: vec![ToolCall {
                            id: "image-input".into(),
                            name: "send_image".into(),
                            arguments: "{}".into(),
                        }],
                        usage: None,
                    })]
                } else {
                    vec![
                        Ok(ModelEvent::Text("done".into())),
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: None,
                        }),
                    ]
                };
                self.0.lock().unwrap().push(request);
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        struct SendImages {
            original: ImageContent,
            queued: Notify,
            release: Notify,
        }

        struct ImageExtension(Arc<SendImages>);

        impl Extension for ImageExtension {
            fn id(&self) -> &str {
                "image-input"
            }

            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                vec![self.0.clone()]
            }
        }

        #[async_trait::async_trait]
        impl Tool for SendImages {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "send_image".into(),
                    description: "queue a fixture image".into(),
                    parameters: json!({"type":"object"}),
                }
            }

            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                unreachable!("the fixture needs the tool host")
            }

            async fn invoke_with_host(
                &self,
                _: serde_json::Value,
                _: ToolContext,
                _: Option<&ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> Outcome {
                for (content, delivery) in [
                    ("tool steer", UserMessageDelivery::Steer),
                    ("tool follow-up", UserMessageDelivery::FollowUp),
                ] {
                    host.send_user_message(ExtensionUserMessage {
                        content: ContextContent::Blocks(vec![
                            ContentBlock::Text {
                                text: content.into(),
                                text_signature: None,
                            },
                            ContentBlock::Image {
                                data: self.original.data.clone(),
                                mime_type: self.original.mime_type.clone(),
                            },
                        ]),
                        deliver_as: Some(delivery),
                    })
                    .await
                    .unwrap();
                    self.queued.notify_one();
                    self.release.notified().await;
                }
                Outcome::Succeeded("queued".into())
            }
        }

        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(40, 20)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let original = ImageContent {
            data: STANDARD.encode(png.into_inner()),
            mime_type: "image/png".into(),
        };
        let assert_image = |images: &[ImageContent], auto_resize: bool| {
            let [image] = images else {
                panic!("expected one attachment");
            };
            let bytes = STANDARD.decode(&image.data).unwrap();
            assert_eq!(
                image::load_from_memory(&bytes).unwrap().width(),
                if auto_resize { 24 } else { 40 },
            );
            if !auto_resize {
                assert_eq!(image, &original);
            }
        };

        for (auto_resize, interrupt) in [(true, false), (false, false), (true, true)] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("session.jsonl");
            let mut session = Session::open(&path).unwrap();
            let control = pi_rs::LiveModelControl::default();
            session.set_live_model_control(control.clone());
            let model = Arc::new(Capture::default());
            let tool = Arc::new(SendImages {
                original: original.clone(),
                queued: Notify::new(),
                release: Notify::new(),
            });
            let mut registry = pi_rs::Registry::default();
            registry
                .register(Arc::new(ImageExtension(tool.clone())))
                .unwrap();
            let agent = pi_rs::Agent {
                model: model.as_ref(),
                model_name: "initial",
                registry: &registry,
                system_prompt: "",
                limits: Default::default(),
            };
            let (sender, mut inputs) = mpsc::channel(1);
            let cancel = CancellationToken::new();
            let width = Arc::new(AtomicU32::new(16));
            let image_width = width.clone();
            let abort = cancel.clone();
            let prepare = move |mut text, mut images| {
                let profile = ImageResizeProfile {
                    max_width: Some(image_width.load(Ordering::SeqCst)),
                    ..Default::default()
                };
                let abort = abort.clone();
                async move {
                    if interrupt {
                        abort.cancel();
                        return std::future::pending().await;
                    }
                    resize_extension_images(&mut text, &mut images, Some(profile), auto_resize)
                        .await?;
                    Ok((text, images))
                }
            };
            let submit_and_select_model = async {
                tool.queued.notified().await;
                let (reply, queued) = oneshot::channel();
                assert!(
                    sender
                        .send(AgentInput::Enqueue {
                            message: pi_rs::QueuedInput {
                                id: Uuid::new_v4(),
                                kind: InputKind::FollowUp,
                                content: "normal input".into(),
                            }
                            .into(),
                            reply,
                        })
                        .await
                        .is_ok()
                );
                queued.await.unwrap().unwrap();
                tool.release.notify_one();

                tool.queued.notified().await;
                control.select(Arc::new(pi_rs::LiveModelSelection {
                    adapter: model.clone(),
                    provider: None,
                    request_provider: "fixture".into(),
                    model: "delivery".into(),
                    thinking: None,
                    limits: Default::default(),
                }));
                width.store(24, Ordering::SeqCst);
                tool.release.notify_one();
            };
            let mut observer = |_: pi_rs::Notification<'_>| {};
            let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(
                    with_queue_image_preparer(
                        prepare,
                        Box::pin(agent.run_correlated(
                            &mut session,
                            Uuid::new_v4(),
                            Some("start".into()),
                            &mut inputs,
                            &cancel,
                            &mut observer,
                        )),
                    ),
                    submit_and_select_model,
                )
            })
            .await
            .expect("tool input and model switch should settle");

            let queued = session
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::InputQueued { input } => Some((input.content.as_str(), input.kind)),
                    Event::InputQueuedWithImages { input } => {
                        assert_eq!(input.images.as_slice(), std::slice::from_ref(&original));
                        Some((input.input.content.as_str(), input.input.kind))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                queued,
                [
                    ("tool steer", InputKind::Steer),
                    ("normal input", InputKind::FollowUp),
                    ("tool follow-up", InputKind::FollowUp),
                ]
            );

            if interrupt {
                assert!(matches!(result, Err(Error::Cancelled)));
                assert!(
                    session
                        .records()
                        .iter()
                        .all(|record| !matches!(record.event, Event::UserWithImages { .. }))
                );
                drop(session);
                session = Session::open(&path).unwrap();
                assert_eq!(session.queued_inputs().len(), 3);
                let resumed = CancellationToken::new();
                assert!(
                    with_queue_image_preparer(
                        |mut text, mut images| async move {
                            let profile = ImageResizeProfile {
                                max_width: Some(24),
                                ..Default::default()
                            };
                            resize_extension_images(&mut text, &mut images, Some(profile), true)
                                .await?;
                            Ok((text, images))
                        },
                        agent.apply_queued_inputs_with_lifecycle(
                            &mut session,
                            &resumed,
                            &mut observer,
                        ),
                    )
                    .await
                    .unwrap()
                );
            } else {
                assert_eq!(result.unwrap(), "done");
                let requests = model.0.lock().unwrap();
                assert_eq!(requests.len(), 3);
                assert_eq!(requests[0].model, "initial");
                let steering = requests[1].messages.iter().filter_map(|message| match message {
                    Message::UserWithImages { content, .. } => Some(content.as_str()),
                    _ => None,
                });
                assert!(steering.eq(["tool steer"]));
                assert!(
                    requests[1..]
                        .iter()
                        .all(|request| request.model == "delivery")
                );
                let deliveries = requests
                    .last()
                    .unwrap()
                    .messages
                    .iter()
                    .filter_map(|message| match message {
                        Message::UserWithImages { content, images } => {
                            assert_image(images, auto_resize);
                            Some(content.as_str())
                        }
                        Message::User { content } => Some(content.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    deliveries,
                    ["start", "tool steer", "normal input", "tool follow-up"]
                );
            }

            let delivered = session
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::UserWithImages {
                        content,
                        images,
                        input_id: Some(_),
                    } => {
                        assert_image(images, auto_resize);
                        Some(content.as_str())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(delivered, ["tool steer", "tool follow-up"]);
            assert!(session.queued_inputs().is_empty());
        }
    }

    #[test]
    fn active_extension_input_scope_expires_when_the_agent_settles() {
        let operation = CancellationToken::new();
        let mut state = ControlState {
            token: Some(operation.clone()),
            ..ControlState::default()
        };
        state.set_agent_input_active(true);
        let input = state.agent_input_scope.clone().unwrap();
        state.set_agent_input_active(true);
        assert!(!input.is_cancelled());
        state.set_agent_input_active(false);
        assert!(input.is_cancelled());
        assert!(!operation.is_cancelled());
        assert!(state.agent_input_scope.is_none());
    }

    struct BashHook;
    #[async_trait::async_trait]
    impl pi_rs::Extension for BashHook {
        fn id(&self) -> &str {
            "bash-message"
        }
        fn handles_user_bash(&self) -> bool {
            true
        }
        async fn user_bash_with_host(
            &self,
            _: &pi_rs::UserBashEvent,
            _: Option<&pi_rs::ExtensionState>,
            host: Arc<dyn pi_rs::ToolHost>,
        ) -> pi_rs::ExtensionResult<Option<pi_rs::UserBashResult>> {
            host.send_message(
                pi_rs::CustomMessage {
                    custom_type: "bash".into(),
                    content: pi_rs::ContextContent::Text("from shell".into()),
                    display: false,
                    details: None,
                },
                pi_rs::CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            Ok(None)
        }
    }

    #[tokio::test]
    async fn shell_callback_waits_until_idle_owner_journals_trigger() {
        let mut registry = pi_rs::Registry::default();
        registry.register(Arc::new(BashHook)).unwrap();
        let (sender, mut receiver) = mpsc::channel(4);
        let host = Arc::new(QueueMessageHost {
            inputs: sender,
            cancellation: CancellationToken::new(),
        });
        let event = pi_rs::UserBashEvent {
            command: "echo hi".into(),
            exclude_from_context: false,
            cwd: "/".into(),
        };
        let states = pi_rs::ExtensionStates::new();
        let cancel = CancellationToken::new();
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let operation = registry.prepare_user_bash_with_host(&event, &states, &cancel, host);
        let owner = async {
            receiver
                .recv()
                .await
                .unwrap()
                .apply(&mut session, &mut |_| {})
                .unwrap();
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(operation, owner)
        })
        .await
        .unwrap();
        assert!(result.unwrap().is_none());
        let restored = Session::from_records(session.records().to_vec()).unwrap();
        assert!(restored.pending_custom_trigger().is_some());
        assert_eq!(
            restored.queued_custom_messages()[0].1.message.content,
            pi_rs::ContextContent::Text("from shell".into())
        );
    }
}
