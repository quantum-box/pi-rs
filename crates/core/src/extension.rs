use crate::runtime::time as platform_time;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use serde_json::Value;
use uuid::Uuid;

use crate::{
    CancellationToken, Error, ExtensionState, ModelRequest, Outcome, Result, ToolReply, ToolSpec,
};

mod tool_registration;
pub(crate) use tool_registration::RegistrationScope;
use tool_registration::{RegisteredTools, ToolSelection};

pub type ExtensionResult<T> = std::result::Result<T, String>;

/// Distinguishes a command's reported failure from failures contacting its host.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum CommandCallbackFailure {
    Callback(String),
    Transport(String),
}

impl From<String> for CommandCallbackFailure {
    fn from(message: String) -> Self {
        Self::Transport(message)
    }
}

impl From<&str> for CommandCallbackFailure {
    fn from(message: &str) -> Self {
        Self::Transport(message.into())
    }
}
pub type ExtensionStates = BTreeMap<String, ExtensionState>;
type NamedBranchModels = BTreeMap<
    (Option<Uuid>, Option<String>, String),
    (Arc<dyn crate::Model>, Option<crate::Limits>),
>;

type CycledModels = BTreeMap<(Uuid, crate::journal::CycledModelSelection), Arc<dyn crate::Model>>;
// Registry snapshots and reloads carry both kinds of journal binding together.
#[derive(Default)]
struct BranchModels {
    named: NamedBranchModels,
    cycled: CycledModels,
}

type ReservedBranchModel = (Uuid, String, String);
pub(crate) struct BranchModelReservation {
    reserved: Arc<RwLock<BTreeMap<ReservedBranchModel, bool>>>,
    key: ReservedBranchModel,
}
impl Drop for BranchModelReservation {
    fn drop(&mut self) {
        self.reserved
            .write()
            .expect("branch reservations")
            .remove(&self.key);
    }
}

/// Partial update to a text result. Omitted fields retain their values.
#[derive(Clone, Debug, Default)]
pub struct ToolResultPatch {
    pub output: Option<String>,
    pub details: Option<Value>,
}

impl ToolResultPatch {
    pub fn apply(self, outcome: &Outcome) -> ExtensionResult<Outcome> {
        ToolResultPatchV2 {
            output: self.output,
            details: self.details,
            is_error: None,
        }
        .apply(outcome)
    }
}

/// Partial result update with an independently adjustable error status.
/// Metadata-only patches retain structured content and attachments.
#[derive(Clone, Debug, Default)]
pub struct ToolResultPatchV2 {
    pub output: Option<String>,
    pub details: Option<Value>,
    pub is_error: Option<bool>,
}

impl ToolResultPatchV2 {
    pub fn apply(self, outcome: &Outcome) -> ExtensionResult<Outcome> {
        if let Outcome::Structured { data, attachments }
        | Outcome::StructuredWithDetails {
            data, attachments, ..
        } = outcome
        {
            let existing_details = match outcome {
                Outcome::StructuredWithDetails { details, .. } => Some(details.clone()),
                _ => None,
            };
            let replaces_details = self
                .details
                .as_ref()
                .is_some_and(|details| Some(details) != existing_details.as_ref());
            let details = self.details.or(existing_details);
            let is_error = self.is_error.unwrap_or_else(|| outcome.is_error());
            if let Some(output) = self.output {
                return Ok(Outcome::TextResult {
                    output,
                    details,
                    is_error,
                });
            }
            let mut data = data.clone();
            if replaces_details {
                outcome.retain_mcp_projection_on_details_change(&mut data);
            }
            if is_error != outcome.is_error() {
                let object = data
                    .as_object_mut()
                    .ok_or("cannot change error status of non-object structured result")?;
                object.insert("isError".into(), Value::Bool(is_error));
            }
            return Ok(match details {
                Some(details) => Outcome::StructuredWithDetails {
                    data,
                    attachments: attachments.clone(),
                    details,
                },
                None => Outcome::Structured {
                    data,
                    attachments: attachments.clone(),
                },
            });
        }
        let (output, details, is_error) = match outcome {
            Outcome::Succeeded(output) => (output.clone(), None, false),
            Outcome::SucceededWithDetails { output, details } => {
                (output.clone(), Some(details.clone()), false)
            }
            Outcome::Failed(_) => (outcome.tool_content(), None, true),
            Outcome::TextResult {
                output,
                details,
                is_error,
            }
            | Outcome::TextResultWithStructuredContent {
                output,
                details,
                is_error,
                ..
            } => (output.clone(), details.clone(), *is_error),
            _ => return Err("text result patch requires a text outcome".into()),
        };
        if self.output.is_none() && self.details.is_none() && self.is_error.is_none() {
            return Ok(outcome.clone());
        }
        let preserve_structured = self.output.is_none();
        let output = self.output.unwrap_or(output);
        let details = self.details.or(details);
        let is_error = self.is_error.unwrap_or(is_error);
        if preserve_structured
            && let Outcome::TextResultWithStructuredContent {
                structured_content, ..
            } = outcome
        {
            return Ok(Outcome::TextResultWithStructuredContent {
                output,
                details,
                structured_content: structured_content.clone(),
                is_error,
            });
        }
        if matches!(
            outcome,
            Outcome::Succeeded(_) | Outcome::SucceededWithDetails { .. }
        ) && !is_error
        {
            return Ok(match details {
                Some(details) => Outcome::SucceededWithDetails { output, details },
                None => Outcome::Succeeded(output),
            });
        }
        Ok(Outcome::TextResult {
            output,
            details,
            is_error,
        })
    }
}

/// Branch-local extension data that is not sent to the model.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomEntry {
    pub custom_type: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_json"
    )]
    pub data: Option<Value>,
}

/// A custom entry and its native journal record ID on the active branch.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CustomEntryRecord {
    pub id: u64,
    pub entry: CustomEntry,
}

pub(crate) fn deserialize_present_json<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    serde::Deserialize::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ExtensionCommandOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<ExtensionState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<CustomEntry>,
}

/// Extension content included in model context, with independent display metadata.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMessage {
    pub custom_type: String,
    pub content: crate::ContextContent,
    pub display: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_json"
    )]
    pub details: Option<Value>,
}

/// Delivery boundary for an extension message sent during an active run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CustomMessageDelivery {
    #[default]
    Steer,
    FollowUp,
    NextTurn,
    /// Start a new turn when idle; while active, deliver as steering.
    TriggerTurn,
    /// Append after the current assistant turn without starting another turn.
    AfterTurn,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct QueuedCustomMessage {
    pub id: uuid::Uuid,
    pub delivery: CustomMessageDelivery,
    pub message: CustomMessage,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExtensionCommandAction {
    Usage {
        record: UsageRecord,
    },
    Entry {
        entry: CustomEntry,
    },
    Message {
        message: CustomMessage,
    },
    /// Add a message and ask the host to start a model turn.
    TriggerMessage {
        message: CustomMessage,
    },
    /// Submit an idle command's input as a user prompt.
    SendUserMessage {
        message: crate::ExtensionUserMessage,
    },
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ExtensionCommandEffects {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<ExtensionState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<ExtensionCommandAction>,
}

/// Why the host is asking an extension for temporary resource paths.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResourceDiscoveryReason {
    Startup,
    Reload,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceDiscoveryEvent {
    pub cwd: std::path::PathBuf,
    pub reason: ResourceDiscoveryReason,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredResources {
    #[serde(default)]
    pub skill_paths: Vec<std::path::PathBuf>,
    #[serde(default)]
    pub prompt_paths: Vec<std::path::PathBuf>,
    #[serde(default)]
    pub theme_paths: Vec<std::path::PathBuf>,
}

/// A handler's resources and its source, used to resolve relative paths.
#[derive(Clone, Debug)]
pub struct ExtensionResources {
    pub extension_id: String,
    pub source: Option<std::path::PathBuf>,
    pub resources: DiscoveredResources,
}

pub(crate) struct SessionEntryHost {
    pub(crate) usage_scope: Option<CancellationToken>,
    pub(crate) messages: Arc<dyn ToolHost>,
    pub(crate) entries: tokio::sync::mpsc::Sender<SessionEntryRequest>,
    /// Counts the dialogs waiting for a person, for a hook whose time limit
    /// leaves them out.
    pub(crate) asking: Option<Arc<AtomicUsize>>,
}

/// One dialog waiting for its answer.
struct Asking<'a>(&'a AtomicUsize);

impl<'a> Asking<'a> {
    fn begin(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Wait for a hook, taking from `budget` only the time no dialog was open.
async fn within_budget<F: std::future::Future>(
    future: F,
    budget: &mut std::time::Duration,
    asking: &AtomicUsize,
) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    loop {
        let started = platform_time::Instant::now();
        let slice = (*budget).min(std::time::Duration::from_millis(50));
        let waited = platform_time::timeout_at(started + slice, future.as_mut()).await;
        if asking.load(Ordering::SeqCst) == 0 {
            *budget = budget.saturating_sub(started.elapsed());
        }
        match waited {
            Ok(output) => return Some(output),
            Err(_) if budget.is_zero() => return None,
            Err(_) => {}
        }
    }
}

/// Model usage incurred outside the session's own messages.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UsageRecord {
    pub kind: String,
    pub provider: String,
    pub model: String,
    pub usage: RecordedUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Pi usage counters, with uncached input counted separately from cache traffic.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedUsage {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub total_tokens: u64,
    pub cost: RecordedUsageCost,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_output: Option<u64>,
}

impl RecordedUsage {
    pub fn input_with_cache(&self) -> u64 {
        self.input
            .saturating_add(self.cache_read)
            .saturating_add(self.cache_write)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedUsageCost {
    #[serde(flatten)]
    pub breakdown: crate::UsageCostBreakdown,
    pub total: serde_json::Number,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_from_provider: Option<bool>,
}

impl RecordedUsageCost {
    /// Cost used in session accounting. The original value remains in the wire record.
    pub fn reported_total(&self) -> Option<f64> {
        self.total
            .as_f64()
            .filter(|cost| cost.is_finite() && *cost >= 0.0)
    }
}

pub(crate) enum SessionAppend {
    Custom(CustomEntry),
    Usage(Box<UsageRecord>, Option<CancellationToken>),
}

impl SessionAppend {
    pub(crate) fn acknowledge(
        self,
        session: &mut crate::Session,
        reply: tokio::sync::oneshot::Sender<ExtensionResult<()>>,
        on_commit: impl FnOnce(&crate::Session, &crate::Record),
    ) -> Result<()> {
        if reply.is_closed() {
            return Ok(());
        }
        if matches!(self, Self::Custom(_))
            && let Err(error) = session.ensure_settled()
        {
            return acknowledge_write(Err(error), reply, true);
        }
        let usage = matches!(self, Self::Usage(..));
        let result = match self {
            Self::Custom(entry) => session.append_custom_entry(entry),
            Self::Usage(_, Some(scope)) if scope.is_cancelled() => Err(Error::Cancelled),
            Self::Usage(record, _) => session.append_usage(*record).map(|_| ()),
        };
        if result.is_ok() {
            on_commit(
                session,
                session.records().last().expect("appended session entry"),
            );
        }
        acknowledge_write(result, reply, usage && session.ensure_writable().is_ok())
    }
}

pub(crate) fn acknowledge_write(
    result: Result<()>,
    reply: tokio::sync::oneshot::Sender<ExtensionResult<()>>,
    recoverable: bool,
) -> Result<()> {
    let _ = reply.send(result.as_ref().map_err(ToString::to_string).copied());
    if recoverable { Ok(()) } else { result }
}

pub(crate) enum SessionEntryRequest {
    Append(
        SessionAppend,
        tokio::sync::oneshot::Sender<ExtensionResult<()>>,
    ),
    List(
        Option<String>,
        tokio::sync::oneshot::Sender<ExtensionResult<Vec<CustomEntryRecord>>>,
    ),
}

pub(crate) async fn branch_custom_entries(
    session: &mut crate::Session,
    custom_type: Option<&str>,
) -> ExtensionResult<Vec<CustomEntryRecord>> {
    let mut result = Vec::new();
    let mut bytes = 2_usize;
    let mut id = session.head();
    let mut scanned = 0_usize;
    while id != 0 {
        let record = &session.records()[id as usize - 1];
        id = record.parent.unwrap_or(0);
        if let crate::Event::CustomEntry { entry } = &record.event
            && custom_type.is_none_or(|kind| kind == entry.custom_type)
        {
            let item = CustomEntryRecord {
                id: record.id,
                entry: entry.clone(),
            };
            bytes = bytes.saturating_add(
                serde_json::to_vec(&item)
                    .map_err(|error| error.to_string())?
                    .len()
                    + usize::from(!result.is_empty()),
            );
            if bytes > 8 * 1024 * 1024 {
                return Err("custom entry response exceeds 8 MiB".into());
            }
            result.push(item);
        }
        scanned += 1;
        if scanned.is_multiple_of(128) {
            tokio::task::yield_now().await;
        }
    }
    result.reverse();
    Ok(result)
}

async fn drive_session_entry_callback<F, T>(
    session: &mut crate::Session,
    observer: &mut crate::Observer<'_>,
    mut incoming: tokio::sync::mpsc::Receiver<crate::agent::CallbackWriteRequest>,
    mut entries: tokio::sync::mpsc::Receiver<SessionEntryRequest>,
    future: F,
) -> Result<T>
where
    F: std::future::Future<Output = T>,
{
    enum Request {
        Entry(SessionEntryRequest),
        Message(
            crate::agent::CallbackWrite,
            tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
        ),
    }
    tokio::pin!(future);
    let live_model = session.live_model.clone();
    'callback: loop {
        tokio::select! {
            biased;
            control = crate::LiveModelControl::ready(live_model.as_ref()) => {
                control.commit_pending(session, observer);
            }
            result = &mut future => break Ok(result),
            request = async {
                tokio::select! {
                    Some(entry) = entries.recv() => Request::Entry(entry),
                    Some((message, reply)) = incoming.recv() => Request::Message(message, reply),
                    else => std::future::pending().await,
                }
            } => match request {
            Request::Entry(SessionEntryRequest::Append(entry, reply)) => {
                entry.acknowledge(session, reply, |_, record| observer(crate::Notification::Committed(record)))?;
            }
            Request::Entry(SessionEntryRequest::List(custom_type, mut reply)) => {
                if reply.is_closed() { continue; }
                tokio::select! {
                    biased;
                    result = &mut future => break 'callback Ok(result),
                    _ = reply.closed() => {},
                    records = branch_custom_entries(session, custom_type.as_deref()) => { let _ = reply.send(records); }
                }
            }
            Request::Message(input, reply) => {
                input.acknowledge(session, observer, true, reply)?;
            }}
        }
    }
}

#[async_trait::async_trait]
impl ToolHost for SessionEntryHost {
    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        self.messages.classify(request, cancellation).await
    }
    fn tools(&self) -> Vec<ToolSpec> {
        self.messages.tools()
    }
    fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
        self.messages.script_tool_namespaces()
    }
    fn script_tool_original_names(&self) -> BTreeMap<String, String> {
        self.messages.script_tool_original_names()
    }
    fn has_ui(&self) -> bool {
        self.messages.has_ui()
    }
    async fn ui(&self, request: crate::UiRequest) -> ExtensionResult<crate::UiResponse> {
        let _asking = self
            .asking
            .as_deref()
            .filter(|_| request.needs_response())
            .map(Asking::begin);
        self.messages.ui(request).await
    }
    async fn call(&self, name: &str, arguments: Value) -> Outcome {
        self.messages.call(name, arguments).await
    }
    fn supports_custom_messages(&self) -> bool {
        self.messages.supports_custom_messages()
    }
    async fn send_message(
        &self,
        message: CustomMessage,
        delivery: CustomMessageDelivery,
    ) -> ExtensionResult<()> {
        self.messages.send_message(message, delivery).await
    }
    fn supports_custom_entries(&self) -> bool {
        true
    }
    async fn append_entry(&self, entry: CustomEntry) -> ExtensionResult<()> {
        crate::journal::validate_custom_entry(&entry).map_err(|error| error.to_string())?;
        self.append(SessionAppend::Custom(entry)).await
    }
    fn with_callback_lifetime(&self, lifetime: CancellationToken) -> Option<Arc<dyn ToolHost>> {
        Some(Arc::new(Self {
            usage_scope: Some(lifetime),
            messages: self.messages.clone(),
            entries: self.entries.clone(),
            asking: self.asking.clone(),
        }))
    }

    fn supports_usage_records(&self) -> bool {
        !self.entries.is_closed()
            && !self
                .usage_scope
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
    async fn append_usage(&self, record: UsageRecord) -> ExtensionResult<()> {
        if !self.supports_usage_records() {
            return Err("extension callback has ended".into());
        }
        self.append(SessionAppend::Usage(
            Box::new(record),
            self.usage_scope.clone(),
        ))
        .await
    }
    fn supports_custom_entry_read(&self) -> bool {
        true
    }
    async fn custom_entries(
        &self,
        custom_type: Option<&str>,
    ) -> ExtensionResult<Vec<CustomEntryRecord>> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.entries
            .send(SessionEntryRequest::List(
                custom_type.map(str::to_owned),
                reply,
            ))
            .await
            .map_err(|_| "extension callback has finished".to_owned())?;
        response
            .await
            .map_err(|_| "custom entry response was lost".to_owned())?
    }
}

impl SessionEntryHost {
    async fn append(&self, entry: SessionAppend) -> ExtensionResult<()> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.entries
            .send(SessionEntryRequest::Append(entry, reply))
            .await
            .map_err(|_| "extension callback has finished".to_owned())?;
        response
            .await
            .map_err(|_| "custom entry acknowledgement was lost".to_owned())?
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheWarmingAction {
    Warm,
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheWarmingPhase {
    Streaming,
    Idle,
}

/// The default cache refresh decision and the inputs visible to native extensions.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheWarmingDecision {
    pub session_id: Uuid,
    pub model: crate::ResolvedModelIdentity,
    pub phase: CacheWarmingPhase,
    pub prompt_tokens: u64,
    pub warm_cost: f64,
    pub miss_cost: f64,
    pub continuation_probability: f64,
    pub action: CacheWarmingAction,
}

/// A native extension's command-line option and its default value.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExtensionFlag {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub default: ExtensionFlagValue,
}

/// Command-line flag types supported by native extensions.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum ExtensionFlagValue {
    Boolean(bool),
    String(String),
}

pub struct ToolContext {
    /// Persisted before execution. Pass this to external systems as an idempotency or lookup key.
    pub operation_id: Uuid,
    pub cancellation: CancellationToken,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecution {
    #[default]
    Sequential,
    /// The host attests this tool has no effects and is safe to overlap.
    ParallelRead,
    /// An external job may return a pending operation reference.
    ExternalJob,
}

/// A specific discovery attempt that can add tools during a script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingToolNamespace {
    pub name: String,
    pub aliases: Vec<String>,
    attempt: Uuid,
}

impl PendingToolNamespace {
    pub fn new(name: String, aliases: Vec<String>) -> Self {
        Self {
            name,
            aliases,
            attempt: Uuid::new_v4(),
        }
    }
}

/// The callable declarations published for one namespace.
#[derive(Clone, Debug, Default)]
pub struct ScriptToolCatalog {
    pub tools: Vec<ToolSpec>,
    pub output_schemas: BTreeMap<String, Arc<Value>>,
    /// Exact registered aliases whose shortened names omit the namespace prefix.
    pub detached_names: BTreeSet<String>,
    /// Registered names mapped to their original declarations when renamed at registration.
    /// Used for exact scoped matches and to detect unresolved flat-name collisions.
    pub pre_registration_names: BTreeMap<String, String>,
    /// Additional terms for ranked search. These are never callable aliases.
    pub search_names: BTreeMap<String, String>,
}

/// Resolve a member within an already selected script tool namespace.
#[doc(hidden)]
pub fn resolve_script_tool_member<'a, T>(
    owner: &str,
    member: &str,
    tools: impl Iterator<Item = (&'a str, Option<&'a str>, T)> + Clone,
) -> ExtensionResult<Option<T>> {
    let prefix = format!("{owner}__");
    let exact = tools
        .clone()
        .find(|(name, _, _)| name.strip_prefix(&prefix).unwrap_or(name) == member);
    if let Some((_, _, tool)) = exact {
        return Ok(Some(tool));
    }
    let ambiguous = || format!("ambiguous tool {prefix}{member}");
    let mut original = tools
        .clone()
        .filter(|(_, name, _)| name.and_then(|name| name.strip_prefix(&prefix)) == Some(member));
    if let Some((name, _, tool)) = original.next() {
        if original.any(|(other, _, _)| other != name) {
            return Err(ambiguous());
        }
        return Ok(Some(tool));
    }

    let comparable = |name: &str| {
        name.to_lowercase()
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>()
    };
    let mut selected = tools
        .filter_map(|(registered, _, tool)| {
            Some((registered.strip_prefix(&prefix)?, registered, tool))
        })
        .collect::<Vec<_>>();
    let mut rest = member;
    // A known child namespace takes precedence over a collapsed loose spelling.
    while let Some((part, tail)) = rest.split_once("__") {
        let wanted = comparable(part);
        let parents = selected
            .iter()
            .filter_map(|(name, _, _)| name.split_once("__").map(|(parent, _)| parent));
        let parent = if parents.clone().any(|parent| parent == part) {
            part
        } else {
            let mut matching = parents.filter(|parent| comparable(parent) == wanted);
            let Some(first) = matching.next() else { break };
            if matching.any(|parent| parent != first) {
                return Err(ambiguous());
            }
            first
        };
        selected.retain_mut(|(name, _, _)| {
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
        if let Some(index) = selected.iter().position(|(name, _, _)| *name == rest) {
            return Ok(Some(selected.swap_remove(index).2));
        }
    }
    let wanted = comparable(rest);
    let mut folded = selected
        .into_iter()
        .filter(|(name, _, _)| comparable(name) == wanted);
    let Some((_, registered, tool)) = folded.next() else {
        return Ok(None);
    };
    if folded.any(|(_, other, _)| other != registered) {
        return Err(ambiguous());
    }
    Ok(Some(tool))
}

#[doc(hidden)]
pub const MAX_NESTED_ARGUMENT_BYTES: usize = 1024 * 1024;
pub(crate) const NESTED_ARGUMENT_SIZE_ERROR: &str = "nested tool arguments exceed size limit";

pub(crate) fn nested_tool_arguments_exceed_limit(arguments: &Value) -> bool {
    serde_json::to_writer(JsonSizeLimit(MAX_NESTED_ARGUMENT_BYTES), arguments).is_err()
}

pub(crate) struct JsonSizeLimit(pub(crate) usize);
impl std::io::Write for JsonSizeLimit {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(std::io::ErrorKind::WriteZero)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[doc(hidden)]
pub type PendingToolResolution<'a> =
    futures_util::future::BoxFuture<'a, ExtensionResult<(&'a PendingToolNamespace, &'a str)>>;

/// Internal model tool invoked by the Code Mode model API.
#[doc(hidden)]
pub const CODE_MODE_MODEL_OPERATION: &str = "pi_model_operation";

/// Concurrent inference calls available to one Code Mode script.
#[doc(hidden)]
pub const CODE_MODE_INFERENCE_LIMIT: usize = 4;

/// Initial inputs to a Code Mode VM. A replay host returns the snapshot it
/// committed for the first invocation of this operation.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CodeModeStart {
    pub fingerprint: String,
    /// Discovery behavior selected at admission, independently of the VM fingerprint.
    #[serde(default)]
    pub registered_discovery: bool,
    /// Registered MCP names mapped to their search names. Older snapshots
    /// without this field keep their original search behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_search_names: Option<BTreeMap<String, String>>,
    /// Namespaces of the actual callable tools, including direct children.
    /// Older snapshots only recorded the namespace catalogs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script_tool_namespaces: Option<BTreeMap<String, String>>,
    pub started_at_millis: i64,
    pub random_seed: u32,
    pub timeout_millis: Option<u64>,
    pub max_output_tokens: usize,
    pub tools: Vec<ToolSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub namespaces: Vec<CodeModeNamespace>,
    pub output_schemas: BTreeMap<String, Value>,
    pub store: Value,
}

/// The authorized registry entries visible under one script namespace.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CodeModeNamespace {
    pub name: String,
    pub pending: bool,
    pub tools: Vec<ToolSpec>,
}

impl CodeModeStart {
    pub fn deadline_millis(&self) -> ExtensionResult<Option<i64>> {
        self.timeout_millis
            .map(|timeout| {
                i64::try_from(timeout)
                    .ok()
                    .and_then(|timeout| self.started_at_millis.checked_add(timeout))
                    .ok_or_else(|| "Invalid script deadline".into())
            })
            .transpose()
    }
}

/// A nested call issued by the Code Mode VM in the current drain.
#[doc(hidden)]
#[derive(Clone, Debug, serde::Serialize)]
pub struct CodeModeCall {
    pub name: String,
    pub arguments: Value,
}

/// Advance a VM that has drained all jobs after the given number of deliveries.
/// New calls are in issuance order. A poll after `Running` submits no calls.
#[doc(hidden)]
pub struct CodeModeRound {
    pub delivered: usize,
    pub calls: Vec<CodeModeCall>,
    pub finished: bool,
}

/// The object a nested call acted on, or a bounded diagnostic when the tool
/// supplied a subject that could not be retained.
pub type NestedToolSubject = std::result::Result<serde_json::Map<String, Value>, String>;

#[doc(hidden)]
pub struct NestedToolReply {
    pub outcome: Outcome,
    pub subject: Option<NestedToolSubject>,
}

impl From<Outcome> for NestedToolReply {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            subject: None,
        }
    }
}

/// The host has either committed one delivery or supplied the invocation's
/// next state. No other result may be handed to the VM between rounds.
#[doc(hidden)]
pub enum CodeModeNext {
    Deliver {
        id: u32,
        at_millis: i64,
        reply: Box<NestedToolReply>,
    },
    Running,
    Parked,
    Finished,
}

/// Mediates nested tool calls through the same journal and policies as model calls.
#[async_trait::async_trait]
pub trait ToolHost: Send + Sync {
    /// Opaque owner identity for callback-scoped session hosts.
    #[doc(hidden)]
    fn callback_scope_owner(&self) -> Option<uuid::Uuid> {
        None
    }
    /// Classify with the host's configured classifier service, when available.
    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        crate::classification::classify(None, request, cancellation, None).await
    }
    fn tools(&self) -> Vec<ToolSpec>;

    /// Whether the host can restore the initial inputs of a replayable Code Mode invocation.
    fn supports_code_mode_start(&self) -> bool {
        false
    }

    async fn code_mode_start(&self, _candidate: CodeModeStart) -> ExtensionResult<CodeModeStart> {
        Err("durable Code Mode startup is unavailable".into())
    }

    /// Restore a saved execution with either supported fingerprint. New
    /// executions still persist the candidate and its primary fingerprint.
    #[doc(hidden)]
    async fn code_mode_start_compatible(
        &self,
        candidate: CodeModeStart,
        _legacy_fingerprint: Option<String>,
    ) -> ExtensionResult<CodeModeStart> {
        self.code_mode_start(candidate).await
    }

    /// Whether this host accepts the journalled Code Mode VM protocol.
    #[doc(hidden)]
    fn supports_code_mode_rounds(&self) -> bool {
        false
    }

    /// Whether the configured model operation is an authorized durable child.
    #[doc(hidden)]
    fn supports_code_mode_model_operations(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn code_mode_namespaces(&self) -> &[CodeModeNamespace] {
        &[]
    }

    #[doc(hidden)]
    async fn advance_code_mode(&self, _round: CodeModeRound) -> ExtensionResult<CodeModeNext> {
        Err("durable Code Mode child dispatch is unavailable".into())
    }

    /// Whether this callback can publish tools for its owning extension.
    fn supports_tool_registration(&self) -> bool {
        false
    }
    /// Publish a tool immediately. Registering the same name replaces a tool
    /// owned by this extension. The session host controls tool selection.
    fn register_tool(&self, _tool: Arc<dyn Tool>) -> ExtensionResult<()> {
        Err("tool registration is unavailable in this callback".into())
    }

    /// Result schemas for callable tools that declare their programmatic output.
    fn script_output_schemas(&self) -> BTreeMap<String, Arc<Value>> {
        BTreeMap::new()
    }
    /// Registered script tool names mapped to their namespaces (e.g. `mcp__docs`).
    fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
    /// Discovery attempts available to this script, captured at its start.
    fn pending_tool_namespaces(&self) -> Vec<PendingToolNamespace> {
        Vec::new()
    }
    /// Published MCP names withdrawn from live scripts by the current selection.
    fn withdrawn_script_mcp_tools(&self) -> BTreeSet<String> {
        BTreeSet::new()
    }
    /// Read an attempt's published tools without waiting. An empty catalog is
    /// a settled namespace with no callable tools.
    fn ready_tool_namespace(
        &self,
        _namespace: &PendingToolNamespace,
    ) -> ExtensionResult<Option<ScriptToolCatalog>> {
        Ok(None)
    }
    /// Wait for the named attempt and return its published declarations.
    async fn wait_for_tool_namespace(
        &self,
        _namespace: &PendingToolNamespace,
        _cancellation: CancellationToken,
    ) -> ExtensionResult<ScriptToolCatalog> {
        Err("pending tool namespaces are unavailable".into())
    }
    /// Wait for the named attempt and dispatch a member through the normal
    /// nested tool path. Pass a member without the namespace separator, or an
    /// exact shortened alias returned in that attempt's catalog.
    async fn call_pending_tool(
        &self,
        _namespace: &PendingToolNamespace,
        _member: &str,
        _arguments: Value,
        _cancellation: CancellationToken,
    ) -> Outcome {
        Outcome::Skipped("pending tool namespaces are unavailable".into())
    }
    /// Dispatch a full published name from the given attempt's current catalog.
    /// The host must check exact spelling and ownership in the dispatch registry.
    #[doc(hidden)]
    async fn call_pending_tool_exact(
        &self,
        _namespace: &PendingToolNamespace,
        _name: &str,
        _arguments: Value,
        _cancellation: CancellationToken,
    ) -> Outcome {
        Outcome::Skipped("exact pending tool dispatch is unavailable".into())
    }
    /// Resolve a namespace and a full published name before exact dispatch.
    /// Hosts with a shared attempt budget must admit the call once before polling.
    #[doc(hidden)]
    async fn call_pending_tool_with_resolution<'a>(
        &self,
        arguments: Value,
        cancellation: CancellationToken,
        resolve: PendingToolResolution<'a>,
    ) -> Outcome {
        if nested_tool_arguments_exceed_limit(&arguments) {
            return Outcome::Skipped(NESTED_ARGUMENT_SIZE_ERROR.into());
        }
        match resolve.await {
            Ok((namespace, name)) => {
                self.call_pending_tool_exact(namespace, name, arguments, cancellation)
                    .await
            }
            Err(error) => Outcome::Skipped(error),
        }
    }
    /// Names before registration collision handling, keyed by the published names.
    #[doc(hidden)]
    fn script_tool_pre_registration_names(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
    /// Original tool names for search, keyed by the published names exposed to scripts.
    fn script_tool_original_names(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
    fn supports_progress(&self) -> bool {
        false
    }
    /// Publish an ephemeral partial result while this tool is executing.
    async fn report_progress(&self, _partial_result: Value) -> ExtensionResult<()> {
        Ok(())
    }
    /// Publish progress with a fallback to emit if the tool stops before
    /// reporting settlement. A later update replaces or clears the fallback.
    #[doc(hidden)]
    async fn report_progress_with_settlement(
        &self,
        partial_result: Value,
        _settlement: Option<Value>,
    ) -> ExtensionResult<()> {
        self.report_progress(partial_result).await
    }
    /// Refresh the omission count on a pending progress settlement without
    /// sending another snapshot. Hosts may ignore this optional metadata.
    #[doc(hidden)]
    fn update_progress_omitted_calls(&self, _count: u64) {}
    fn has_ui(&self) -> bool {
        false
    }
    async fn ui(&self, _request: crate::UiRequest) -> ExtensionResult<crate::UiResponse> {
        Err("interactive extension UI is unavailable".into())
    }
    /// Whether this host can journal custom-message delivery requests.
    fn supports_custom_messages(&self) -> bool {
        false
    }
    /// Queue custom context through the active session owner.
    async fn send_message(
        &self,
        _message: CustomMessage,
        _delivery: CustomMessageDelivery,
    ) -> ExtensionResult<()> {
        Err("custom message delivery is unavailable".into())
    }
    /// Whether this host can submit user input during the current run.
    fn supports_user_messages(&self) -> bool {
        false
    }
    /// Submit text and images as user input at the selected queue boundary.
    /// The delivery mode is required during a run.
    async fn send_user_message(
        &self,
        _message: crate::ExtensionUserMessage,
    ) -> ExtensionResult<()> {
        Err("user message delivery is unavailable".into())
    }
    /// Whether this callback can persist non-message custom entries.
    fn supports_custom_entries(&self) -> bool {
        false
    }
    /// Close a callback's custom-entry transport after its handler returns.
    #[doc(hidden)]
    fn close_custom_entry_scope(&self) {}
    /// Persist a branch-local entry that is excluded from model context.
    /// Dropping this future does not guarantee cancellation of an already
    /// dispatched request, especially across an executable extension boundary.
    /// An executable request is dispatched once it has acquired its transport
    /// lock and passed the callback-lifetime check; it can commit after the
    /// callback returns.
    async fn append_entry(&self, _entry: CustomEntry) -> ExtensionResult<()> {
        Err("custom entry persistence is unavailable".into())
    }
    /// Whether this callback can record external model usage.
    fn supports_usage_records(&self) -> bool {
        false
    }
    /// Persist usage on the active branch without adding model context.
    async fn append_usage(&self, _record: UsageRecord) -> ExtensionResult<()> {
        Err("usage recording is unavailable".into())
    }
    /// Whether the host can read branch-local custom entries.
    fn supports_custom_entry_read(&self) -> bool {
        false
    }
    /// Read custom entries on the active branch, optionally filtering by type.
    /// Hosts may reject responses that exceed their bounded transport size.
    async fn custom_entries(
        &self,
        _custom_type: Option<&str>,
    ) -> ExtensionResult<Vec<CustomEntryRecord>> {
        Err("custom entry reading is unavailable".into())
    }
    /// Whether stable, extension-supplied message keys are supported here.
    fn supports_keyed_messages(&self) -> bool {
        false
    }
    /// Send with a stable key unique to this extension and callback phase within a run.
    async fn send_message_with_key(
        &self,
        _message: CustomMessage,
        _delivery: CustomMessageDelivery,
        _key: &str,
    ) -> ExtensionResult<()> {
        Err("keyed custom messages are unavailable".into())
    }
    /// Scope a callback host to the extension being invoked.
    #[doc(hidden)]
    fn with_callback_lifetime(&self, _lifetime: CancellationToken) -> Option<Arc<dyn ToolHost>> {
        None
    }
    fn for_extension(&self, _extension_id: &str) -> Option<Arc<dyn ToolHost>> {
        None
    }
    async fn call(&self, name: &str, arguments: Value) -> Outcome;
    /// Call or reattach to a registered child under a key scoped to this tool
    /// invocation. A host that cannot persist this identity must skip the call.
    /// Pass a token derived from the invoking tool's `ToolContext`.
    async fn call_with_key(
        &self,
        _key: &str,
        _name: &str,
        _arguments: Value,
        _cancellation: CancellationToken,
    ) -> Outcome {
        Outcome::Skipped("keyed nested tool calls are unavailable".into())
    }
    /// Opt in only when dropping a pending `call` future prevents any work
    /// that has not already begun from starting later.
    fn cancellation_safe_calls(&self) -> bool {
        false
    }
    /// Call with a token derived from this invocation's `ToolContext` token.
    /// Hosts that queue work must override this method and propagate the token
    /// to queued requests. The default fails closed unless the host explicitly
    /// guarantees that dropping its call future retracts unstarted work.
    async fn call_with_cancellation(
        &self,
        name: &str,
        arguments: Value,
        cancellation: CancellationToken,
    ) -> Outcome {
        if !self.cancellation_safe_calls() {
            return Outcome::Skipped(
                "host does not support cancellation-aware nested calls".into(),
            );
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Outcome::Skipped("cancelled before nested dispatch".into()),
            outcome = self.call(name, arguments) => outcome,
        }
    }
    #[doc(hidden)]
    async fn call_with_subject(
        &self,
        name: &str,
        arguments: Value,
        cancellation: CancellationToken,
    ) -> NestedToolReply {
        self.call_with_cancellation(name, arguments, cancellation)
            .await
            .into()
    }

    /// Submit an ordered group together so compatible reads can overlap.
    async fn call_batch(&self, calls: Vec<(String, Value)>) -> Vec<Outcome> {
        futures_util::future::join_all(
            calls
                .into_iter()
                .map(|(name, arguments)| async move { self.call(&name, arguments).await }),
        )
        .await
    }
    /// Opt in only if `call_batch_prevalidated` charges every position to the
    /// same ordered attempt budget as `call_batch`, including rejected ones.
    #[doc(hidden)]
    fn supports_prevalidated_call_accounting(&self) -> bool {
        false
    }
    /// Submit calls whose arguments were size-checked before decoding. `None`
    /// marks an oversized argument and must never be dispatched. The default
    /// rejects the whole batch if any position was rejected; hosts that opt in
    /// to accounting must override it to charge and handle every position.
    #[doc(hidden)]
    async fn call_batch_prevalidated(&self, calls: Vec<(String, Option<Value>)>) -> Vec<Outcome> {
        if calls.iter().any(|(_, arguments)| arguments.is_none()) {
            return calls
                .into_iter()
                .map(|_| Outcome::Skipped("host cannot account for prevalidated calls".into()))
                .collect();
        }
        if calls.is_empty() {
            return Vec::new();
        }
        self.call_batch(
            calls
                .into_iter()
                .map(|(name, arguments)| (name, arguments.expect("checked above")))
                .collect(),
        )
        .await
    }
}

/// The native tool loadout at the time of a missing direct call.
pub struct ToolLoadout<'a> {
    /// Effective declarations from the committed tool selection and the request.
    /// This can include tools activated after the model request was sent.
    pub declared: &'a HashSet<String>,
    /// Tools available to the native nested tool host, before tool-specific restrictions.
    pub callable: &'a [ToolSpec],
}

#[async_trait::async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;

    /// An optional small JSON object describing what an admitted nested tool
    /// call acts on. This pure callback sees the final, validated arguments.
    fn nested_call_subject(
        &self,
        _arguments: &Value,
    ) -> ExtensionResult<Option<serde_json::Map<String, Value>>> {
        Ok(None)
    }
    /// JSON Schema for the value the tool returns to a Codemode script.
    fn script_output_schema(&self) -> Option<Arc<Value>> {
        None
    }
    /// The namespace assigned to this tool at registration, if any.
    fn script_tool_namespace(&self) -> Option<String> {
        None
    }
    /// The namespace-local declaration before a registered name was assigned.
    #[doc(hidden)]
    fn script_pre_registration_name(&self) -> Option<&str> {
        None
    }
    /// Original name to index when the public tool name had to be shortened.
    fn script_tool_original_name(&self) -> Option<String> {
        None
    }
    /// Optional owner-supplied presentation for this tool.
    fn tool_renderers(&self) -> Option<crate::ToolRenderers> {
        None
    }
    /// Whether this tool may be declared and dispatched directly by the model.
    /// Programmatic calls stay subject to the usual validation and authorization.
    fn is_model_declarable(&self) -> bool {
        true
    }
    /// Optionally explain a missing direct model call while this tool is in the effective declaration set.
    /// The first answer in tool-name order replaces the default diagnostic.
    /// This callback does not authorize or dispatch the missing call.
    fn direct_call_error(&self, _name: &str, _loadout: &ToolLoadout<'_>) -> Option<String> {
        None
    }
    /// Whether this tool's input schema comes from an MCP tool declaration.
    fn is_mcp_tool(&self) -> bool {
        false
    }
    /// Whether this tool resolves pending namespaces through its ToolHost.
    fn resolves_pending_tool_namespaces(&self) -> bool {
        false
    }

    /// Whether this registered implementation is the MCP resource-read adapter.
    #[doc(hidden)]
    fn is_mcp_resource_reader(&self) -> bool {
        false
    }
    /// Whether this tool can reach other registered tools.
    fn reaches_tools(&self) -> bool {
        false
    }
    /// Requested model-side sampling constraint, captured when the tool is registered.
    /// The provider's effective decision may differ when fallback is allowed.
    /// Required JSON Schema constraints use prepared dispatch so the agent can
    /// record the provider's effective decision before sending the request.
    fn constrained_sampling(&self) -> Option<crate::ToolConstraint> {
        None
    }
    /// Stable, non-secret identity of the implementation and backend used to
    /// recover a pending operation across restarts. Return `None` when that
    /// continuity cannot be established. Strictly sampled calls to pollable
    /// tools require this identity before execution.
    fn recovery_identity(&self) -> Option<String> {
        None
    }
    /// Whether the host default execution timeout applies when none was explicitly configured.
    fn use_default_timeout(&self) -> bool {
        true
    }
    /// Opt in to a bounded reply window after the host execution deadline.
    /// The tool must enforce the supplied budget in
    /// `invoke_transaction_with_timeout`. The scheduler still bounds settlement
    /// and handles caller cancellation. This applies to direct calls.
    fn settles_host_timeout(&self) -> bool {
        false
    }
    /// Opt in to a cumulative budget for progress hooks and stop those
    /// hooks when the tool returns. Accepted events still reach the observer.
    #[doc(hidden)]
    fn bounds_progress_hooks(&self) -> bool {
        false
    }
    fn execution(&self) -> ToolExecution {
        ToolExecution::Sequential
    }
    /// Ephemeral result metadata for event projection, separate from the SDK outcome.
    fn event_structured_content(&self, _outcome: &Outcome) -> Option<Value> {
        None
    }
    /// Maximum serialized result bytes, bounded by the agent's 8 MiB ceiling.
    fn output_limit(&self) -> usize {
        1024 * 1024
    }
    /// Report argument preparation and schema validation failures as Pi tool errors.
    fn pi_argument_diagnostics(&self) -> bool {
        false
    }

    /// Normalize model arguments before schema validation and policy checks.
    async fn prepare_arguments(&self, arguments: Value) -> ExtensionResult<Value> {
        Ok(arguments)
    }
    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome;
    /// Invoke with this tool's owning extension state from the active branch.
    async fn invoke_with_state(
        &self,
        arguments: Value,
        context: ToolContext,
        _state: Option<&ExtensionState>,
    ) -> Outcome {
        self.invoke(arguments, context).await
    }
    /// Override for tools that orchestrate other tools, such as codemode.
    async fn invoke_with_host(
        &self,
        arguments: Value,
        context: ToolContext,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> Outcome {
        self.invoke_with_state(arguments, context, state).await
    }
    /// Return output and a private owning-state update for one atomic journal commit.
    async fn invoke_transaction(
        &self,
        arguments: Value,
        context: ToolContext,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        self.invoke_with_host(arguments, context, state, host)
            .await
            .into()
    }
    /// Pass an explicit host deadline to tools that need synchronous interruption.
    async fn invoke_transaction_with_timeout(
        &self,
        arguments: Value,
        context: ToolContext,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
        _timeout: Option<std::time::Duration>,
    ) -> ToolReply {
        self.invoke_transaction(arguments, context, state, host)
            .await
    }
    /// Programmatic callers may request a structured form of a tool's output.
    async fn invoke_programmatic(
        &self,
        arguments: Value,
        context: ToolContext,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        self.invoke_transaction(arguments, context, state, host)
            .await
    }
    /// Explicitly opt into automatic pending-job polling.
    fn can_poll(&self) -> bool {
        false
    }
    /// Read an accepted job's state without dispatching the original operation again.
    /// None leaves reconciliation to the host. Cancellation must preserve the job reference.
    async fn poll(&self, _reference: &str, _context: ToolContext) -> Option<Outcome> {
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny(String),
}

pub struct Compaction {
    pub summary: String,
    /// Retain this many recent user turns, keeping complete assistant/tool groups.
    pub keep_turns: usize,
}

/// Detailed trigger for the new pre-summary compaction interface.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionTrigger {
    Manual,
    Threshold,
    Overflow,
}

impl CompactionTrigger {
    pub(crate) fn legacy_reason(self) -> crate::CompactionReason {
        match self {
            Self::Manual => crate::CompactionReason::Manual,
            Self::Threshold | Self::Overflow => crate::CompactionReason::Threshold,
        }
    }
}

/// Prepared model-summary compaction, before an extension or model supplies its summary.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionPreparation {
    pub branch_entries: Vec<crate::Record>,
    pub first_kept_entry: Option<u64>,
    pub tokens_before: u64,
    pub reason: CompactionTrigger,
    pub will_retry: bool,
    pub custom_instructions: Option<String>,
}

/// An extension-provided compaction replaces the model-generated summary.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionCompaction {
    pub summary: String,
    pub first_kept_entry: Option<u64>,
    pub tokens_before: u64,
    pub usage: Option<crate::Usage>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_value"
    )]
    pub details: Option<Value>,
}

fn deserialize_present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    <Value as serde::Deserialize>::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BeforeSummaryCompactionResult {
    #[serde(default)]
    pub cancel: bool,
    pub compaction: Option<ExtensionCompaction>,
}

/// A hook's reported change status. The host tracks mutable access separately;
/// this status never proves that assistant messages were left unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextChange {
    Unchanged,
    Changed,
}

/// An index-relative edit that can only insert or remove user messages.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContextUserEdit {
    Insert {
        index: usize,
        message: crate::Message,
    },
    Remove {
        index: usize,
    },
}

/// A host-owned record of mutable access, retained independently of the wrapper.
#[derive(Clone, Default)]
pub struct ContextAccess {
    state: Arc<ContextAccessState>,
    user_edits: Arc<std::sync::Mutex<Vec<ContextUserEdit>>>,
}

#[derive(Default)]
struct ContextAccessState {
    assistant_accessed: AtomicBool,
    touched: AtomicBool,
    system_appends: std::sync::Mutex<String>,
}

impl ContextAccess {
    pub fn assistant_accessed(&self) -> bool {
        self.state.assistant_accessed.load(Ordering::Relaxed)
    }
    pub fn touched(&self) -> bool {
        self.state.touched.load(Ordering::Relaxed)
    }
    pub(crate) fn system_content_append_only(
        &self,
        before: Option<&crate::Message>,
        after: Option<&crate::Message>,
    ) -> bool {
        if before == after {
            return true;
        }
        let (
            Some(crate::Message::System { content: before }),
            Some(crate::Message::System { content: after }),
        ) = (before, after)
        else {
            return false;
        };
        // General access can invalidate assistant replay without editing the system
        // text. Only the explicit append operations account for the changed suffix.
        after.strip_prefix(before.as_str()).is_some_and(|suffix| {
            suffix
                == self
                    .state
                    .system_appends
                    .lock()
                    .expect("system appends")
                    .as_str()
        })
    }
    fn append_system_content(&self, messages: &mut [crate::Message], text: &str) -> bool {
        let Some(crate::Message::System { content }) = messages.first_mut() else {
            return false;
        };
        self.mark_safe();
        self.state
            .system_appends
            .lock()
            .expect("system appends")
            .push_str(text);
        content.push_str(text);
        true
    }
    fn system_content_mut<'a>(&self, messages: &'a mut [crate::Message]) -> Option<&'a mut String> {
        self.mark_safe();
        match messages.first_mut() {
            Some(crate::Message::System { content }) => Some(content),
            _ => None,
        }
    }
    pub fn user_edits(&self) -> Vec<ContextUserEdit> {
        self.user_edits.lock().expect("context edits").clone()
    }
    fn record_user_edit(&self, edit: ContextUserEdit) -> ExtensionResult<()> {
        let mut edits = self
            .user_edits
            .lock()
            .map_err(|_| "context edit tracker failed".to_owned())?;
        if edits.len() >= 4096 {
            return Err("too many context user edits".into());
        }
        edits.push(edit);
        self.mark_safe();
        Ok(())
    }
    fn mark_safe(&self) {
        self.state.touched.store(true, Ordering::Relaxed);
    }
    fn mark_assistant(&self) {
        self.mark_safe();
        self.state.assistant_accessed.store(true, Ordering::Relaxed);
    }
}

// A tool-call assistant and its contiguous results are one provider turn.
// Do not insert while any of its calls are still awaiting results, or between
// contiguous results (including malformed/extra results already in history).
fn splits_tool_group(messages: &[crate::Message], index: usize) -> bool {
    if index > 0
        && matches!(messages.get(index), Some(crate::Message::Tool { .. }))
        && (matches!(messages.get(index - 1), Some(crate::Message::Tool { .. }))
            || matches!(messages.get(index - 1), Some(crate::Message::Assistant { calls, .. }) if !calls.is_empty()))
    {
        return true;
    }
    let mut start = index;
    while start > 0 && matches!(messages[start - 1], crate::Message::Tool { .. }) {
        start -= 1;
    }
    let Some(crate::Message::Assistant { calls, .. }) =
        start.checked_sub(1).and_then(|i| messages.get(i))
    else {
        return false;
    };
    let mut outstanding = BTreeMap::<&str, usize>::new();
    for call in calls {
        *outstanding.entry(&call.id).or_default() += 1;
    }
    for message in &messages[start..index] {
        if let crate::Message::Tool { call_id, .. } = message
            && let Some(count) = outstanding.get_mut(call_id.as_str())
        {
            *count = count.saturating_sub(1);
        }
    }
    outstanding.values().any(|count| *count != 0)
}

fn insert_context_user(
    messages: &mut Vec<crate::Message>,
    access: &ContextAccess,
    index: usize,
    message: crate::Message,
) -> ExtensionResult<()> {
    if index > messages.len()
        || !matches!(
            message,
            crate::Message::User { .. } | crate::Message::UserWithImages { .. }
        )
    {
        return Err("context insertion must be a user message at a valid index".into());
    }
    if splits_tool_group(messages, index) {
        return Err("context insertion cannot split an assistant tool-call/result group".into());
    }
    access.record_user_edit(ContextUserEdit::Insert {
        index,
        message: message.clone(),
    })?;
    messages.insert(index, message);
    Ok(())
}
fn remove_context_user(
    messages: &mut Vec<crate::Message>,
    access: &ContextAccess,
    index: usize,
) -> ExtensionResult<crate::Message> {
    if !matches!(
        messages.get(index),
        Some(crate::Message::User { .. } | crate::Message::UserWithImages { .. })
    ) {
        return Err("context removal must target a user message".into());
    }
    access.record_user_edit(ContextUserEdit::Remove { index })?;
    Ok(messages.remove(index))
}

/// A portable request with host-tracked mutable access. General mutable access
/// invalidates private assistant replay, even if the result compares equal.
pub struct ContextRequest<'a> {
    request: &'a mut ModelRequest,
    access: ContextAccess,
}
impl<'a> ContextRequest<'a> {
    pub fn new(request: &'a mut ModelRequest) -> Self {
        Self {
            request,
            access: ContextAccess::default(),
        }
    }
    pub fn access(&self) -> ContextAccess {
        self.access.clone()
    }
    pub fn insert_user(&mut self, index: usize, message: crate::Message) -> ExtensionResult<()> {
        insert_context_user(&mut self.request.messages, &self.access, index, message)
    }
    pub fn remove_user(&mut self, index: usize) -> ExtensionResult<crate::Message> {
        remove_context_user(&mut self.request.messages, &self.access, index)
    }
    pub fn tools_mut(&mut self) -> &mut Vec<crate::ToolSpec> {
        self.access.mark_safe();
        &mut self.request.tools
    }

    /// Append text to the leading system message, preserving append intent on an empty prompt.
    pub fn append_system_content(&mut self, text: &str) -> bool {
        self.access
            .append_system_content(&mut self.request.messages, text)
    }

    pub fn system_content_mut(&mut self) -> Option<&mut String> {
        self.access.system_content_mut(&mut self.request.messages)
    }
}
impl std::ops::Deref for ContextRequest<'_> {
    type Target = ModelRequest;
    fn deref(&self) -> &Self::Target {
        self.request
    }
}
impl std::ops::DerefMut for ContextRequest<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.access.mark_assistant();
        self.request
    }
}

/// A portable message list; general mutable access invalidates assistant replay.
pub struct ContextMessages<'a> {
    messages: &'a mut Vec<crate::Message>,
    access: ContextAccess,
}
impl<'a> ContextMessages<'a> {
    pub fn new(messages: &'a mut Vec<crate::Message>) -> Self {
        Self {
            messages,
            access: ContextAccess::default(),
        }
    }
    pub fn access(&self) -> ContextAccess {
        self.access.clone()
    }
    pub fn insert_user(&mut self, index: usize, message: crate::Message) -> ExtensionResult<()> {
        insert_context_user(self.messages, &self.access, index, message)
    }
    pub fn remove_user(&mut self, index: usize) -> ExtensionResult<crate::Message> {
        remove_context_user(self.messages, &self.access, index)
    }
    /// Append text to the leading system message, preserving append intent on an empty prompt.
    pub fn append_system_content(&mut self, text: &str) -> bool {
        self.access.append_system_content(self.messages, text)
    }

    pub fn system_content_mut(&mut self) -> Option<&mut String> {
        self.access.system_content_mut(self.messages)
    }
}
impl std::ops::Deref for ContextMessages<'_> {
    type Target = Vec<crate::Message>;
    fn deref(&self) -> &Self::Target {
        self.messages
    }
}
impl std::ops::DerefMut for ContextMessages<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.access.mark_assistant();
        self.messages
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestPurpose {
    Turn,
    Summary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputSource {
    Interactive,
    Rpc,
    Extension,
}

/// What an extension may ask of the session it runs beside. The counterparts of
/// upstream's `pi.sendUserMessage`, `ctx.abort`, `pi.setModel` and
/// `ctx.modelRegistry`, plus an answer to a question this extension asked.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionAction {
    /// Starts a turn, or steers the running one.
    SendUserMessage {
        id: Value,
        content: String,
    },
    Abort,
    ListModels {
        id: Value,
    },
    SetModel {
        id: Value,
        provider: String,
        model: String,
    },
    AnswerDialog {
        dialog: Value,
        value: crate::UiResponse,
    },
    SetStatus {
        text: Option<String>,
    },
}

/// Both directions of a session service. Events are the JSON objects of RPC
/// mode, preceded by `session_opened` and mixed with `action_result`.
pub struct SessionServiceHost {
    pub events: tokio::sync::mpsc::UnboundedReceiver<Value>,
    pub actions: tokio::sync::mpsc::UnboundedSender<SessionAction>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputEvent {
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<crate::ImageContent>,
    pub source: InputSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming_behavior: Option<crate::InputKind>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum InputAction {
    Continue,
    Transform {
        text: String,
        /// Omitting images retains the attachments from the previous hook.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        images: Option<Vec<crate::ImageContent>>,
    },
    Handled,
}

/// Input that starts an agent run, after input transformations and expansion.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "messageType", rename_all = "snake_case")]
pub enum AgentStartTrigger {
    User {
        prompt: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<crate::ImageContent>,
    },
    Custom {
        message: CustomMessage,
    },
}

/// Run preflight after a starting message is selected.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BeforeAgentStartEvent {
    #[serde(flatten)]
    pub trigger: AgentStartTrigger,
    /// The current prompt, including edits from earlier extensions.
    pub system_prompt: String,
}

/// The editable portion of the current structured prompt.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct BeforeAgentStartPromptOptions {
    /// Ordered sections with their outer tags removed. The preamble is reserved.
    pub sections: indexmap::IndexMap<String, String>,
}

/// Run-local changes to the structured prompt.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct BeforeAgentStartPromptChanges {
    /// A nonempty string sets the body, an empty string resets it to the base,
    /// and `None` removes the section.
    pub sections: indexmap::IndexMap<String, Option<String>>,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct BeforeAgentStartResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<CustomMessage>,
    /// An exact prompt replacement for this run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
}

/// Result of preflight with editable prompt sections.
#[derive(Clone, Debug, Default)]
pub struct BeforeAgentStartPromptResult {
    pub result: BeforeAgentStartResult,
    /// Run-local section edits. An exact replacement takes precedence.
    pub system_prompt_options: BeforeAgentStartPromptChanges,
}

impl From<BeforeAgentStartResult> for BeforeAgentStartPromptResult {
    fn from(result: BeforeAgentStartResult) -> Self {
        Self {
            result,
            system_prompt_options: BeforeAgentStartPromptChanges::default(),
        }
    }
}

/// A shell command entered by the user, before the host executes it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserBashEvent {
    pub command: String,
    pub exclude_from_context: bool,
    pub cwd: std::path::PathBuf,
}

/// A result supplied by an extension instead of executing the command locally.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserBashResult {
    #[serde(default)]
    pub output: String,
    #[serde(default)]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub cancelled: bool,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub full_output_path: Option<String>,
}

/// Additional presentation data for the native shell host. The legacy result
/// type remains usable by extensions that do not supply save failure detail.
#[doc(hidden)]
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserBashResultWithOutputError {
    #[serde(flatten)]
    pub result: UserBashResult,
    #[serde(default, deserialize_with = "deserialize_output_save_error")]
    pub full_output_error: Option<String>,
}

fn deserialize_output_save_error<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(value.as_str().map(str::to_owned))
}

/// The first extension that handles a user command can replace its result or execution.
pub enum UserBashReplacement {
    Result(UserBashResult),
    Operations {
        extension: Arc<dyn Extension>,
        state: Option<ExtensionState>,
    },
}

tokio::task_local! {
    pub(crate) static STRUCTURED_PATCH_PRESERVATION: std::cell::Cell<(Option<bool>, bool)>;
}

// Error status is metadata for structured outcomes. Compare all other data
// and attachment references without cloning potentially large image payloads.
fn same_tool_result_content(original: &Outcome, updated: &Outcome) -> bool {
    fn parts(value: &Outcome) -> Option<(&Value, &[crate::AttachmentRef])> {
        match value {
            Outcome::Structured { data, attachments }
            | Outcome::StructuredWithDetails {
                data, attachments, ..
            } => Some((data, attachments)),
            _ => None,
        }
    }
    if let (Some((a, aa)), Some((b, ba))) = (parts(original), parts(updated)) {
        if aa != ba {
            return false;
        }
        let projection = original
            .mcp_projection_field()
            .filter(|&field| updated.mcp_projection_field() == Some(field));
        return match (a.as_object(), b.as_object()) {
            (Some(a), Some(b)) => {
                let left = a.iter().filter(|(key, _)| *key != "isError");
                left.clone().count() == b.iter().filter(|(key, _)| *key != "isError").count()
                    && left.into_iter().all(|(key, value)| {
                        b.get(key).is_some_and(|after| {
                            value == after
                                || (projection == Some(key.as_str())
                                    && Outcome::mcp_projection_origin(value)
                                        == Outcome::mcp_projection_origin(after))
                        })
                    })
            }
            _ => a == b,
        };
    }
    if parts(original).is_some() || parts(updated).is_some() {
        return false;
    }
    original.tool_content() == updated.tool_content()
}

/// Run a result hook while retaining trustworthy output-field presence.
#[doc(hidden)]
pub async fn track_tool_result_presence(
    extension: &dyn Extension,
    call: &crate::ToolCall,
    outcome: &Outcome,
    context: &ToolContext,
    state: Option<&ExtensionState>,
    host: Option<Arc<dyn ToolHost>>,
) -> ExtensionResult<(Option<Outcome>, Option<bool>)> {
    let has_host = host.is_some();
    STRUCTURED_PATCH_PRESERVATION
        .scope(std::cell::Cell::new((None, false)), async {
            let (mut result, explicit) = extension
                .tool_result_update_with_presence(call, outcome, context, state, host)
                .await?;
            let tracking = STRUCTURED_PATCH_PRESERVATION.with(std::cell::Cell::get);
            if let Some(updated) = &mut result {
                outcome.reconcile_mcp_projection_after_hook(updated);
            }
            let same_content = result
                .as_ref()
                .is_none_or(|updated| same_tool_result_content(outcome, updated));
            let preserves = same_content
                && explicit.unwrap_or(tracking.0 == Some(true) && (!has_host || tracking.1));
            Ok((result, Some(preserves)))
        })
        .await
}

/// Hooks run in registration order. The first denial stops pre-tool hooks.
/// An error stops the run. A post-tool error commits the known result without state changes.
/// Post-hooks prepare state updates and must not perform external operations.
#[async_trait::async_trait]
pub trait Extension: Send + Sync {
    /// Create the instance mounted by this extension's `SetWidgetRenderer` request.
    fn widget_renderer(&self, _key: &str) -> Option<Arc<dyn crate::WidgetRenderer>> {
        None
    }

    /// Create the instance mounted by this extension's `SetHeaderRenderer` request.
    fn header_renderer(&self) -> Option<Arc<dyn crate::HeaderRenderer>> {
        None
    }

    /// Create the instance mounted by this extension's `SetFooterRenderer` request.
    fn footer_renderer(&self) -> Option<Arc<dyn crate::FooterRenderer>> {
        None
    }

    fn id(&self) -> &str;

    /// Declare selectable virtual models when this native extension is registered.
    fn virtual_models(&self) -> Vec<crate::VirtualModel> {
        Vec::new()
    }

    /// Declare custom model providers registered by this extension (upstream `pi.registerProvider()`).
    fn providers(&self) -> Vec<Arc<dyn crate::ExtensionProvider>> {
        Vec::new()
    }

    fn dependencies(&self) -> &[&str] {
        &[]
    }

    /// Dependency names owned by a runtime-loaded extension.
    fn dependency_ids(&self) -> Vec<&str> {
        self.dependencies().to_vec()
    }

    fn commands(&self) -> &[&str] {
        &[]
    }

    /// Flags exposed to the host by this extension.
    fn cli_flags(&self) -> Vec<ExtensionFlag> {
        Vec::new()
    }

    /// Command names owned by a runtime-loaded extension.
    fn command_names(&self) -> Vec<&str> {
        self.commands().to_vec()
    }

    /// Optional metadata for command discovery.
    fn command_description(&self, _name: &str) -> Option<&str> {
        None
    }
    fn command_source(&self) -> Option<&std::path::Path> {
        None
    }

    /// The settings declaration that selected this file-backed extension.
    fn command_package_origin(&self) -> Option<&ExtensionPackageOrigin> {
        None
    }

    /// Opt in to `session_service`.
    fn handles_session_service(&self) -> bool {
        false
    }

    /// Run beside an open terminal session until it closes or changes, as an
    /// upstream extension does between `session_start` and `session_shutdown`.
    /// Return once `events` ends.
    async fn session_service(&self, _: SessionServiceHost) -> ExtensionResult<()> {
        Ok(())
    }

    /// Whether this in-process extension is supplied as a host built-in.
    /// Extensions without a source path default to inline provenance.
    fn source_is_builtin(&self) -> bool {
        false
    }

    /// Host-only command. Returns a state change to commit on the active branch.
    fn command(
        &self,
        _name: &str,
        _arguments: &str,
        _previous: Option<&ExtensionState>,
    ) -> ExtensionResult<ExtensionState> {
        Err("extension command unavailable".into())
    }

    /// Opt in to returning branch-local custom entries from commands.
    fn supports_command_entries(&self) -> bool {
        false
    }

    /// The default preserves the existing state-only command contract.
    fn command_output(
        &self,
        name: &str,
        arguments: &str,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<ExtensionCommandOutput> {
        self.command(name, arguments, previous)
            .map(|state| ExtensionCommandOutput {
                state: Some(state),
                entries: Vec::new(),
            })
    }

    /// Opt in to returning ordered entries and messages from commands.
    fn supports_command_effects(&self) -> bool {
        false
    }

    /// Whether this command can be invoked while an agent run owns the session.
    /// While active it may only return user input effects with explicit delivery.
    fn command_accepts_active_input(&self, _name: &str) -> bool {
        false
    }

    /// The default maps state-only and custom-entry commands to ordered effects.
    fn command_effects(
        &self,
        name: &str,
        arguments: &str,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<ExtensionCommandEffects> {
        self.command_output(name, arguments, previous)
            .map(|output| ExtensionCommandEffects {
                state: output.state,
                actions: output
                    .entries
                    .into_iter()
                    .map(|entry| ExtensionCommandAction::Entry { entry })
                    .collect(),
            })
    }

    /// Invoke a command while retaining the source of a failure when available.
    fn command_effects_classified(
        &self,
        name: &str,
        arguments: &str,
        previous: Option<&ExtensionState>,
    ) -> std::result::Result<ExtensionCommandEffects, CommandCallbackFailure> {
        self.command_effects(name, arguments, previous)
            .map_err(CommandCallbackFailure::Callback)
    }

    /// Invoke an active RPC command with its run's cancellation signal.
    /// The default synchronous callback can finish after cancellation.
    #[doc(hidden)]
    fn command_effects_classified_with_cancellation(
        &self,
        name: &str,
        arguments: &str,
        previous: Option<&ExtensionState>,
        _cancellation: Option<&CancellationToken>,
    ) -> std::result::Result<ExtensionCommandEffects, CommandCallbackFailure> {
        self.command_effects_classified(name, arguments, previous)
    }

    /// Opt in to publishing tools from the session-start callback host.
    fn supports_tool_registration_on_start(&self) -> bool {
        false
    }

    /// Opt in to commands that can register tools using their callback host.
    fn supports_dynamic_tool_commands(&self) -> bool {
        false
    }

    /// Invoke an opted-in command with an extension-scoped tool registrar.
    fn command_effects_with_tool_registration(
        &self,
        name: &str,
        arguments: &str,
        previous: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> std::result::Result<ExtensionCommandEffects, CommandCallbackFailure> {
        self.command_effects_classified(name, arguments, previous)
    }

    /// Opt a command in to reading the conversation and taking its time, for
    /// example to ask a model. The host calls `conversation_command` for it.
    fn handles_conversation_command(&self, _name: &str) -> bool {
        false
    }

    /// An idle command over the current context messages. The host drops it on
    /// cancellation. `host` shows dialogs where the host has a UI.
    async fn conversation_command(
        &self,
        _name: &str,
        _arguments: &str,
        _conversation: &[crate::Message],
        _state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<ExtensionCommandEffects> {
        Err("extension command unavailable".into())
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }

    /// Resolve a tool by name for stateless executable-extension requests.
    /// Executable extensions can override this to reconstruct dynamic tools.
    fn resolve_tool(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools()
            .into_iter()
            .find(|tool| tool.spec().name == name)
    }

    /// Opt in to receiving input before template expansion and model processing.
    fn handles_input(&self) -> bool {
        false
    }

    async fn input(
        &self,
        _event: &InputEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<InputAction> {
        Ok(InputAction::Continue)
    }

    async fn input_with_host(
        &self,
        event: &InputEvent,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<InputAction> {
        self.input(event, state).await
    }

    /// Opt in to run preflight for user prompts and idle custom triggers.
    fn handles_before_agent_start(&self) -> bool {
        false
    }

    async fn before_agent_start(
        &self,
        _event: &BeforeAgentStartEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<BeforeAgentStartResult> {
        Ok(BeforeAgentStartResult::default())
    }

    /// Advertise prompt section support when served as an executable extension.
    /// Enable this alongside `handles_before_agent_start` for the richer callback.
    /// In-process registration only needs `handles_before_agent_start`.
    fn supports_before_agent_start_prompt_options(&self) -> bool {
        false
    }

    /// Run preflight with ordered prompt sections using the existing handler opt-in.
    /// By default, delegates to the original preflight callback.
    async fn before_agent_start_with_prompt_options(
        &self,
        event: &BeforeAgentStartEvent,
        _options: &BeforeAgentStartPromptOptions,
        state: Option<&ExtensionState>,
    ) -> ExtensionResult<BeforeAgentStartPromptResult> {
        self.before_agent_start(event, state).await.map(Into::into)
    }

    fn handles_user_bash(&self) -> bool {
        false
    }

    /// Return a result to replace execution, or None to pass to the next handler.
    async fn user_bash(
        &self,
        _event: &UserBashEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<UserBashResult>> {
        Ok(None)
    }

    async fn user_bash_with_host(
        &self,
        event: &UserBashEvent,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<UserBashResult>> {
        self.user_bash(event, state).await
    }

    #[doc(hidden)]
    async fn user_bash_with_output_error(
        &self,
        event: &UserBashEvent,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<UserBashResultWithOutputError>> {
        Ok(self
            .user_bash_with_host(event, state, host)
            .await?
            .map(|result| UserBashResultWithOutputError {
                result,
                full_output_error: None,
            }))
    }

    /// Opt in to selecting a custom streaming implementation of user shell execution.
    fn handles_user_bash_operations(&self) -> bool {
        false
    }

    /// Return true to execute this command using `execute_user_bash`.
    async fn user_bash_operations(
        &self,
        _event: &UserBashEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<bool> {
        Ok(false)
    }

    async fn user_bash_operations_with_host(
        &self,
        event: &UserBashEvent,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<bool> {
        self.user_bash_operations(event, state).await
    }

    /// Execute the command, sending combined output bytes as they become available.
    async fn execute_user_bash(
        &self,
        _event: &UserBashEvent,
        _state: Option<&ExtensionState>,
        _timeout: Option<std::time::Duration>,
        _cancel: CancellationToken,
        _output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> ExtensionResult<Option<i32>> {
        Err("user shell operations unavailable".into())
    }

    async fn execute_user_bash_with_host(
        &self,
        event: &UserBashEvent,
        state: Option<&ExtensionState>,
        timeout: Option<std::time::Duration>,
        cancel: CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<i32>> {
        self.execute_user_bash(event, state, timeout, cancel, output)
            .await
    }

    fn handles_lifecycle(&self) -> bool {
        false
    }

    /// Opt in to user, assistant and model-facing tool result boundaries and assistant streaming updates.
    fn handles_message_lifecycle(&self) -> bool {
        false
    }

    /// A completed message may be edited while retaining its role and associated data.
    async fn message_lifecycle(
        &self,
        _event: &crate::MessageLifecycleEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<crate::Message>> {
        Ok(None)
    }

    /// Opt in to observing custom messages delivered into a model turn.
    fn handles_custom_message_lifecycle(&self) -> bool {
        false
    }

    /// Edit a completed custom message while retaining its type and protected content.
    async fn custom_message_lifecycle(
        &self,
        _event: &crate::CustomMessageLifecycleEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<CustomMessage>> {
        Ok(None)
    }

    /// Opt in to observing tool execution start and end events.
    fn handles_tool_execution_lifecycle(&self) -> bool {
        false
    }

    /// Opt in separately to tool execution update events.
    fn handles_tool_execution_updates(&self) -> bool {
        false
    }

    /// Declarative cross-tool renderers, including for executable extensions.
    fn tool_renderer_overrides(&self) -> Vec<crate::ToolRendererOverride> {
        Vec::new()
    }

    /// Override or wrap the tool's presentation, including for a tool owned by
    /// another extension. Delegate to `next` for tool names left alone.
    fn resolve_tool_renderers(
        &self,
        tool_name: &str,
        next: &dyn Fn() -> Option<crate::ToolRenderers>,
    ) -> Option<crate::ToolRenderers> {
        crate::tool_render::resolve_tool_overrides(&self.tool_renderer_overrides(), tool_name, next)
    }

    /// Custom message types this extension can render in a native host.
    fn custom_message_renderer_types(&self) -> Vec<&str> {
        Vec::new()
    }

    /// Render a displayed message without a session host or model access.
    async fn render_custom_message(
        &self,
        _message: &CustomMessage,
        _options: &crate::CustomMessageRenderOptions,
    ) -> ExtensionResult<Option<crate::RenderedCustomMessage>> {
        Ok(None)
    }

    /// Render a displayed message with its journal timestamp when available.
    /// By default this calls the existing layout-only renderer.
    async fn render_custom_message_with_context(
        &self,
        message: &CustomMessage,
        context: &crate::CustomMessageRenderContext<'_>,
    ) -> ExtensionResult<Option<crate::RenderedCustomMessage>> {
        self.render_custom_message(message, context.options).await
    }

    /// Observe when an extension starts and stops waiting on a native UI prompt.
    fn handles_ui_prompt_lifecycle(&self) -> bool {
        false
    }

    /// Opt in to editing configured provider headers before transport authentication.
    fn handles_before_provider_headers(&self) -> bool {
        false
    }

    async fn before_provider_headers(
        &self,
        _headers: &mut crate::BeforeProviderHeaders,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        Ok(())
    }

    /// Branch-local entry types this extension can render for its host.
    fn custom_entry_renderer_types(&self) -> Vec<&str> {
        Vec::new()
    }

    /// Render a branch-local entry without session or model access.
    async fn render_custom_entry(
        &self,
        _entry: &CustomEntryRecord,
        _options: &crate::CustomEntryRenderOptions,
    ) -> ExtensionResult<Option<crate::RenderedExtensionContent>> {
        Ok(None)
    }

    /// Advertise dynamic main-editor autocomplete callbacks.
    fn handles_autocomplete(&self) -> bool {
        false
    }

    /// Return a suggestion list or an editor edit. Return `None` to delegate.
    async fn autocomplete(
        &self,
        _key: &str,
        _call: &crate::AutocompleteCall,
    ) -> ExtensionResult<Option<crate::AutocompleteReply>> {
        Ok(None)
    }

    /// Opt in to display-only Markdown transformations.
    fn handles_markdown_transform(&self) -> bool {
        false
    }

    /// Transform normal user, assistant, or thinking Markdown for display.
    async fn transform_markdown(
        &self,
        _markdown: &str,
        _context: &crate::MarkdownTransformContext,
    ) -> ExtensionResult<Option<String>> {
        Ok(None)
    }

    /// Opt in to display-only transformations of fallback custom-message Markdown.
    fn handles_custom_markdown_transform(&self) -> bool {
        false
    }

    /// Transform the fallback body of a visible custom message for display.
    async fn transform_custom_markdown(
        &self,
        _markdown: &str,
        _context: &crate::CustomMarkdownTransformContext,
    ) -> ExtensionResult<Option<String>> {
        Ok(None)
    }

    /// Opt in to observing HTTP metadata before consuming a provider response body.
    fn handles_after_provider_response(&self) -> bool {
        false
    }

    async fn after_provider_response(
        &self,
        _event: &crate::ProviderResponseEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        Ok(())
    }

    /// Opt in to observing parsed transport events before model normalization.
    fn handles_provider_stream_event(&self) -> bool {
        false
    }

    async fn provider_stream_event(
        &self,
        _event: &crate::ProviderStreamEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        Ok(())
    }

    /// Opt in to model and thinking-level selection events.
    fn handles_model_selection(&self) -> bool {
        false
    }

    /// Opt in to supplying temporary skills, prompt templates and themes.
    fn handles_resource_discovery(&self) -> bool {
        false
    }

    async fn discover_resources(
        &self,
        _event: &ResourceDiscoveryEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<DiscoveredResources> {
        Ok(DiscoveredResources::default())
    }

    async fn discover_resources_with_host(
        &self,
        event: &ResourceDiscoveryEvent,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<DiscoveredResources> {
        self.discover_resources(event, state).await
    }

    /// MCP servers declared at extension load. The host controls transport and credentials.
    fn mcp_server_declarations(&self) -> Vec<crate::McpServerDeclaration> {
        Vec::new()
    }

    /// Opt in to changes to the registered MCP server list.
    fn handles_mcp_servers_change(&self) -> bool {
        false
    }

    /// Opt in to scoped runtime MCP registration during lifecycle callbacks.
    fn handles_mcp_registry(&self) -> bool {
        false
    }

    /// A lifecycle callback with a scoped MCP registry for the current extension.
    async fn lifecycle_with_mcp_registry(
        &self,
        event: &crate::LifecycleEvent,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
        _mcp: Arc<dyn crate::McpRegistryHost>,
    ) -> ExtensionResult<()> {
        self.lifecycle_with_host(event, state, host).await
    }

    /// Opt in to session start and shutdown events in addition to run and turn events.
    fn handles_session_lifecycle(&self) -> bool {
        false
    }

    /// Observe a run or turn boundary after the preceding journal records are committed.
    async fn lifecycle(
        &self,
        _event: &crate::LifecycleEvent,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        Ok(())
    }

    /// Whether a classifier alone warrants a hosted lifecycle callback.
    /// Executable adapters can preserve their existing transport selection.
    fn supports_lifecycle_classification(&self) -> bool {
        true
    }

    /// Observe an active-run lifecycle event with access to its message host.
    /// Existing extensions continue to use `lifecycle` by default.
    async fn lifecycle_with_host(
        &self,
        event: &crate::LifecycleEvent,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<()> {
        self.lifecycle(event, state).await
    }

    /// Observe compaction with its detailed trigger and committed metadata.
    /// Older extensions receive the existing lifecycle event unchanged.
    async fn compaction_lifecycle_with_host(
        &self,
        event: &crate::LifecycleEvent,
        _trigger: CompactionTrigger,
        _metadata: Option<&Value>,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<()> {
        self.lifecycle_with_host(event, state, host).await
    }

    fn handles_cache_warming(&self) -> bool {
        false
    }

    fn handles_turn_end_boundary(&self) -> bool {
        false
    }

    async fn turn_end_boundary(
        &self,
        _event: &crate::TurnEndBoundary,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<crate::BoundaryDecision> {
        Ok(crate::BoundaryDecision::default())
    }

    fn handles_agent_before_settle(&self) -> bool {
        false
    }

    async fn agent_before_settle(
        &self,
        _event: &crate::AgentBeforeSettle,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<crate::BoundaryDecision> {
        Ok(crate::BoundaryDecision::default())
    }

    fn handles_tree_navigation(&self) -> bool {
        false
    }

    fn handles_session_transitions(&self) -> bool {
        false
    }

    /// Return true to cancel a session switch or fork before it writes anything.
    async fn before_session_transition(
        &self,
        _event: &crate::BeforeSessionTransition,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<bool> {
        Ok(false)
    }

    async fn before_session_transition_with_host(
        &self,
        event: &crate::BeforeSessionTransition,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<bool> {
        self.before_session_transition(event, state).await
    }

    async fn before_tree(
        &self,
        _preparation: &crate::TreePreparation,
        _state: Option<&ExtensionState>,
        _cancel: &crate::CancellationToken,
    ) -> ExtensionResult<Option<crate::TreeDecision>> {
        Ok(None)
    }

    async fn before_tree_with_host(
        &self,
        preparation: &crate::TreePreparation,
        state: Option<&ExtensionState>,
        cancel: &crate::CancellationToken,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<crate::TreeDecision>> {
        self.before_tree(preparation, state, cancel).await
    }

    async fn cache_warming_decision(
        &self,
        _event: &CacheWarmingDecision,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<CacheWarmingAction>> {
        Ok(None)
    }

    /// Release long-lived clients and subprocesses owned by this extension.
    async fn shutdown(&self) -> ExtensionResult<()> {
        Ok(())
    }

    /// Return the new value only when a state migration is needed.
    fn migrate(
        &self,
        _previous: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        Ok(None)
    }

    #[doc(hidden)]
    fn migrate_with_cancellation(
        &self,
        previous: Option<&ExtensionState>,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<Option<ExtensionState>> {
        self.migrate(previous)
    }

    fn context(
        &self,
        _request: &mut ContextRequest<'_>,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<ContextChange> {
        Ok(ContextChange::Unchanged)
    }

    async fn before_request(
        &self,
        request: &mut ContextRequest<'_>,
        _purpose: RequestPurpose,
        state: Option<&ExtensionState>,
    ) -> ExtensionResult<ContextChange> {
        self.context(request, state)
    }

    async fn before_request_with_host(
        &self,
        request: &mut ContextRequest<'_>,
        purpose: RequestPurpose,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<ContextChange> {
        self.before_request(request, purpose, state).await
    }

    /// Names whose presence before this extension's request hook can affect its
    /// declaration projection, including names added by earlier request hooks.
    fn tool_declaration_inputs(&self) -> &[&str] {
        &[]
    }

    /// Apply a pure change to the effective tool declarations using committed state.
    /// Missing-call diagnostics run these projections in registration order, without
    /// running request hooks. Share this projection with the request hook when the
    /// declaration change also applies to requests.
    fn update_tool_declarations(
        &self,
        _tools: &mut Vec<ToolSpec>,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        Ok(())
    }

    /// Apply the projection for diagnostics. The request inputs contain the opted-in
    /// names seen before this extension's original request hook ran. An empty
    /// set means none were present. A missing entry means no inputs were recorded.
    /// If a projection fails, the call receives the standard unavailable result.
    /// A panic also emits an extension error.
    fn update_tool_declarations_with_request_inputs(
        &self,
        tools: &mut Vec<ToolSpec>,
        state: Option<&ExtensionState>,
        _request_inputs: Option<&BTreeSet<String>>,
    ) -> ExtensionResult<()> {
        self.update_tool_declarations(tools, state)
    }

    /// Project declarations for diagnostics when tools can arrive after the request.
    /// The default runs the same projection as a diagnostic without arrivals.
    fn update_tool_declarations_with_publications(
        &self,
        tools: &mut Vec<ToolSpec>,
        state: Option<&ExtensionState>,
        request_inputs: Option<&BTreeSet<String>>,
        _published: &PublishedScriptLoadout,
    ) -> ExtensionResult<()> {
        self.update_tool_declarations_with_request_inputs(tools, state, request_inputs)
    }

    /// Opt in to transforming the complete message list after context hooks.
    fn handles_context_with_system(&self) -> bool {
        false
    }

    /// Transform the provider-visible messages, including system messages.
    async fn context_with_system(
        &self,
        _messages: &mut ContextMessages<'_>,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<ContextChange> {
        Ok(ContextChange::Unchanged)
    }

    async fn context_with_system_with_host(
        &self,
        messages: &mut ContextMessages<'_>,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<ContextChange> {
        self.context_with_system(messages, state).await
    }

    async fn before_tool(
        &self,
        _name: &str,
        _args: &Value,
        _context: &ToolContext,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        Ok(Decision::Allow)
    }

    /// Opt in to host-aware legacy policy dispatch instead of `tool_call`.
    fn handles_before_tool_host(&self) -> bool {
        false
    }

    async fn before_tool_with_host(
        &self,
        name: &str,
        args: &Value,
        context: &ToolContext,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Decision> {
        self.before_tool(name, args, context, state).await
    }

    /// Opt in to modifying validated tool arguments before execution.
    fn handles_tool_call(&self) -> bool {
        false
    }

    /// Later hooks observe changes to `args`. The default preserves the policy hook.
    async fn tool_call(
        &self,
        name: &str,
        args: &mut Value,
        context: &ToolContext,
        state: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        self.before_tool(name, args, context, state).await
    }

    async fn tool_call_with_host(
        &self,
        name: &str,
        args: &mut Value,
        context: &ToolContext,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Decision> {
        if self.handles_before_tool_host() {
            self.before_tool_with_host(name, args, context, state, host)
                .await
        } else {
            self.tool_call(name, args, context, state).await
        }
    }

    /// Opt in to transforming completed tool results before they enter the journal.
    fn handles_tool_result(&self) -> bool {
        false
    }

    /// Return a replacement outcome. Later extensions receive the latest result.
    async fn tool_result(
        &self,
        _call: &crate::ToolCall,
        _outcome: &Outcome,
        _context: &ToolContext,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<Outcome>> {
        Ok(None)
    }

    /// Patch result fields while preserving fields omitted by the handler.
    async fn tool_result_patch(
        &self,
        _call: &crate::ToolCall,
        _outcome: &Outcome,
        _context: &ToolContext,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ToolResultPatch>> {
        Ok(None)
    }

    /// Patch output, metadata and error status independently. The default delegates
    /// to the original partial-patch hook for source compatibility.
    async fn tool_result_patch_v2(
        &self,
        call: &crate::ToolCall,
        outcome: &Outcome,
        context: &ToolContext,
        state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ToolResultPatchV2>> {
        Ok(self
            .tool_result_patch(call, outcome, context, state)
            .await?
            .map(|patch| ToolResultPatchV2 {
                output: patch.output,
                details: patch.details,
                is_error: None,
            }))
    }

    /// Dispatch legacy replacement and partial result hooks in order.
    async fn tool_result_update(
        &self,
        call: &crate::ToolCall,
        outcome: &Outcome,
        context: &ToolContext,
        state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<Outcome>> {
        let replacement = self.tool_result(call, outcome, context, state).await?;
        if replacement.is_some() {
            let _ = STRUCTURED_PATCH_PRESERVATION
                .try_with(|state| state.set((Some(false), state.get().1)));
        }
        let current = replacement.as_ref().unwrap_or(outcome);
        match self
            .tool_result_patch_v2(call, current, context, state)
            .await?
        {
            Some(patch) => {
                let preserves = patch.output.is_none() && replacement.is_none();
                let _ = STRUCTURED_PATCH_PRESERVATION
                    .try_with(|state| state.set((Some(preserves), state.get().1)));
                patch.apply(current).map(Some)
            }
            None => Ok(replacement),
        }
    }

    async fn tool_result_update_with_host(
        &self,
        call: &crate::ToolCall,
        outcome: &Outcome,
        context: &ToolContext,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<Outcome>> {
        let result = self.tool_result_update(call, outcome, context, state).await;
        let _ = STRUCTURED_PATCH_PRESERVATION
            .try_with(|tracking| tracking.set((tracking.get().0, true)));
        result
    }

    /// Override to report whether a result update leaves the output field
    /// untouched. `None` means field presence is unknown; `Some(true)` means
    /// output was not replaced, even with identical text. Existing hooks need
    /// not implement this method.
    async fn tool_result_update_with_presence(
        &self,
        call: &crate::ToolCall,
        outcome: &Outcome,
        context: &ToolContext,
        state: Option<&ExtensionState>,
        host: Option<Arc<dyn ToolHost>>,
    ) -> ExtensionResult<(Option<Outcome>, Option<bool>)> {
        let result = match host {
            Some(host) => {
                self.tool_result_update_with_host(call, outcome, context, state, host)
                    .await?
            }
            None => {
                self.tool_result_update(call, outcome, context, state)
                    .await?
            }
        };
        Ok((result, None))
    }

    fn after_tool(
        &self,
        _name: &str,
        _outcome: &Outcome,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        Ok(None)
    }

    /// Whether this extension participates in pre-summary compaction.
    fn handles_before_summary_compaction(&self) -> bool {
        false
    }

    /// Called before requesting a model-generated summary.
    async fn before_summary_compaction(
        &self,
        _preparation: &CompactionPreparation,
        _state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<BeforeSummaryCompactionResult>> {
        Ok(None)
    }

    fn before_compaction(
        &self,
        _compaction: &mut Compaction,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        Ok(Decision::Allow)
    }

    async fn before_compaction_with_host(
        &self,
        compaction: &mut Compaction,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Decision> {
        self.before_compaction(compaction, state)
    }

    fn after_compaction(
        &self,
        _compaction: &Compaction,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        Ok(None)
    }

    async fn after_compaction_with_host(
        &self,
        compaction: &Compaction,
        state: Option<&ExtensionState>,
        _host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        self.after_compaction(compaction, state)
    }
}

/// Origin known to the host for an extension-provided command.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionCommandSourceKind {
    Builtin,
    Inline,
    File,
}

/// Settings scope of a package declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionPackageScope {
    User,
    Project,
}

/// Display metadata from the package declaration that selected an executable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionPackageOrigin {
    pub source: String,
    pub scope: ExtensionPackageScope,
}

/// Host-known provenance for a command's owning extension.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "origin", rename_all = "kebab-case")]
#[non_exhaustive]
pub enum ExtensionCommandSourceInfo {
    Package {
        /// The execution path rendered as display text.
        path: String,
        source: String,
        scope: ExtensionPackageScope,
    },
}

#[derive(Clone, Debug)]
pub struct RegisteredCommand {
    pub extension_id: String,
    pub name: String,
    pub invocation_name: String,
    pub description: Option<String>,
    pub source_path: Option<std::path::PathBuf>,
    pub source_kind: ExtensionCommandSourceKind,
}

/// Metadata available for a registered native tool.
///
/// `active` records model advertisement, not authorization: inactive tools
/// remain registered for nested calls, subject to the host's policies.
#[derive(Clone, Debug, PartialEq)]
pub struct RegisteredToolInfo {
    pub spec: ToolSpec,
    pub extension_id: String,
    /// The owning extension's declared source path, when available. This is
    /// the value returned by `Extension::command_source`, not a package origin.
    pub extension_source_path: Option<std::path::PathBuf>,
    pub active: bool,
}

pub(crate) struct RegisteredTool {
    pub owner: String,
    pub tool: Arc<dyn Tool>,
    pub spec: ToolSpec,
    pub constrained_sampling: Option<crate::ToolConstraint>,
    pub dynamic: bool,
    static_registration: Option<Arc<RegisteredTool>>,
    pub validator: jsonschema::Validator,
}

pub struct RegistryUpdate {
    pub registry: Registry,
    pub system_prompt: Option<String>,
}

/// A published namespace projected onto the caller's registry.
pub struct ResolvedToolNamespace {
    pub registry: Registry,
    pub extension_id: String,
}

/// An MCP tool published to scripts after the direct dispatch snapshot.
pub struct PublishedScriptTool {
    pub spec: ToolSpec,
    pub model_declarable: bool,
    /// Selected for direct declaration before applying the request projections.
    pub model_selected: bool,
}

/// Published tools and the subset eligible for the tool-search declaration projection.
#[derive(Default)]
pub struct PublishedScriptLoadout {
    /// Published tools keyed by their registered name.
    pub tools: BTreeMap<String, PublishedScriptTool>,
    /// Published names in tool-search catalog order.
    pub searchable: Vec<String>,
}

/// Refresh runtime tool definitions at model-request boundaries.
#[async_trait::async_trait]
pub trait RegistryRefresher: Send + Sync {
    async fn refresh(&self, current: &Registry) -> Result<Option<RegistryUpdate>>;

    fn pending_tool_namespaces(
        &self,
        _current: &Registry,
        _caller: &str,
    ) -> Vec<PendingToolNamespace> {
        Vec::new()
    }

    /// Read tools already published to scripts for missing direct call diagnostics.
    /// This must not wait for a connection, publish pending tools, or change the registry.
    fn published_script_tools(&self, _current: &Registry) -> Vec<PublishedScriptTool> {
        Vec::new()
    }

    /// Read the diagnostic loadout from one publication snapshot without refreshing.
    fn published_script_loadout(&self, current: &Registry) -> PublishedScriptLoadout {
        PublishedScriptLoadout {
            tools: self
                .published_script_tools(current)
                .into_iter()
                .map(|tool| (tool.spec.name.clone(), tool))
                .collect(),
            searchable: Vec::new(),
        }
    }

    /// Published names removed by live MCP selection, including from older request snapshots.
    fn withdrawn_script_mcp_tools(&self, _current: &Registry) -> BTreeSet<String> {
        BTreeSet::new()
    }

    fn ready_tool_namespace(
        &self,
        _current: &Registry,
        _namespace: &PendingToolNamespace,
    ) -> ExtensionResult<Option<ResolvedToolNamespace>> {
        Ok(None)
    }

    async fn wait_for_tool_namespace(
        &self,
        _current: &Registry,
        _namespace: &PendingToolNamespace,
    ) -> ExtensionResult<ResolvedToolNamespace> {
        Err("pending tool namespaces are unavailable".into())
    }

    /// Refresh before executing calls from a model reply.
    /// A host can retire obsolete tools while preserving the request's tool identities.
    async fn refresh_for_dispatch(&self, current: &Registry) -> Result<Option<RegistryUpdate>> {
        self.refresh(current).await
    }

    /// Prepare or wait for optional discovery before the model catalog refresh.
    async fn wait_for_model(&self, _budget: Duration) {}

    /// Whether this call needs a new catalog at its position in the tool turn.
    fn refreshes_before_call(&self, _current: &Registry, _name: &str) -> bool {
        false
    }

    /// Refresh using the arguments that will actually reach the tool.
    async fn refresh_before_call(
        &self,
        _current: &Registry,
        _name: &str,
        _arguments: &Value,
        _budget: Duration,
    ) -> Result<Option<RegistryUpdate>> {
        Ok(None)
    }
}

/// Host presentation invoked only after a tool has passed authorization.
#[async_trait::async_trait]
pub trait AuthorizedToolPreview: Send + Sync {
    async fn preview(&self, owner: &str, name: &str, args: &Value, context: &ToolContext);

    /// Hosts can use a lighter presentation for calls within a parent's execution deadline.
    async fn preview_nested(&self, owner: &str, name: &str, args: &Value, context: &ToolContext) {
        self.preview(owner, name, args, context).await;
    }
}

/// Notifications for live MCP declaration changes.
#[doc(hidden)]
pub struct McpRegistrationChanges(tokio::sync::watch::Receiver<()>);

impl McpRegistrationChanges {
    /// Wait for a change, returning false if the registry runtime closed.
    /// Cancelling this wait leaves any unseen change available to the next wait.
    pub async fn changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }
}

#[derive(Clone, Default)]
pub struct Registry {
    pub(crate) extensions: Vec<Arc<dyn Extension>>,
    tools: Arc<RegisteredTools>,
    dynamic_tool_selection: Option<Arc<ToolSelection>>,
    dynamic_tool_advertisement: bool,
    disable_dynamic_tools: bool,
    filtered_tool_names: Arc<BTreeSet<String>>,
    prompt_tool_revision: u64,
    active: Option<BTreeSet<String>>,
    pub(crate) ui: Option<Arc<dyn crate::ExtensionUi>>,
    refresher: Option<Arc<dyn RegistryRefresher>>,
    pub(crate) omit_default_tool_timeout: bool,
    pub(crate) mcp_servers: Arc<crate::mcp_registration::McpRuntime>,
    omit_mcp_declarations: bool,
    pub(crate) publish_tool_attempts: bool,
    pub(crate) authorized_tool_preview: Option<Arc<dyn AuthorizedToolPreview>>,
    branch_models: Arc<RwLock<BranchModels>>,
    pub(crate) virtual_models: crate::virtual_model::VirtualModels,
    pub(crate) extension_providers: crate::extension_provider::ExtensionProviders,
    branch_reservations: Arc<RwLock<BTreeMap<ReservedBranchModel, bool>>>,
    pub(crate) classifier: Option<Arc<dyn crate::Classifier>>,
    pub(crate) host_system_prompt: Option<Arc<crate::journal::HostSystemPrompt>>,
}

impl Registry {
    /// Install optional host presentation after tool authorization.
    pub fn set_authorized_tool_preview(&mut self, preview: Arc<dyn AuthorizedToolPreview>) {
        self.authorized_tool_preview = Some(preview);
    }

    /// Install the host-authorized classifier service for SDK calls and native extensions.
    pub fn set_classifier(&mut self, classifier: Arc<dyn crate::Classifier>) {
        self.classifier = Some(classifier);
    }

    /// Classify directly without starting an agent turn or dispatching a tool.
    pub async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> crate::ClassifierResult {
        crate::classification::classify(self.classifier.as_ref(), request, cancellation, None).await
    }

    pub(crate) fn prepare_session_reload(&mut self, current: &Self) {
        self.isolate_tool_runtime();
        self.branch_models = current.branch_models.clone();
        self.branch_reservations = current.branch_reservations.clone();
        self.virtual_models.catalog = current.virtual_models.catalog.clone();
        self.virtual_models.thinking = current.virtual_models.thinking.clone();
        self.ui = current.ui.clone();
        self.omit_default_tool_timeout = current.omit_default_tool_timeout;
        self.publish_tool_attempts = current.publish_tool_attempts;
        self.authorized_tool_preview = current.authorized_tool_preview.clone();
        self.omit_mcp_declarations |= current.omit_mcp_declarations;
        if self.omit_mcp_declarations {
            self.mcp_servers = Default::default();
        } else {
            self.isolate_mcp_runtime();
        }
        if self.active.is_none() {
            self.active = current.active.as_ref().map(|active| {
                let tools = self.tool_snapshot();
                active
                    .iter()
                    .filter(|name| tools.contains_key(*name))
                    .cloned()
                    .collect()
            });
        }
    }

    /// Render the host prompt and retain its section boundaries for preflight.
    /// Use the returned string as this registry's agent prompt.
    pub fn compose_system_prompt(
        &mut self,
        preamble: String,
        sections: Vec<(String, String)>,
    ) -> String {
        let prompt = crate::journal::HostSystemPrompt::new(preamble, sections);
        let rendered = prompt.rendered.clone();
        self.host_system_prompt = Some(Arc::new(prompt));
        self.prompt_tool_revision = self.tools.revision();
        rendered
    }

    /// Snapshot resolution order and registered tool ownership for presentation.
    pub fn tool_renderers(&self) -> crate::ToolRendererRegistry {
        crate::ToolRendererRegistry {
            extensions: self.extensions.clone(),
            tools: self.tool_snapshot(),
        }
    }

    /// MCP server declarations in registration order.
    pub fn registered_mcp_servers(&self) -> Vec<crate::RegisteredMcpServer> {
        self.mcp_servers.snapshot()
    }

    /// Watch changes to the live MCP server declarations on this registry.
    ///
    /// ```compile_fail
    /// let registry = pi_rs_core::Registry::default();
    /// let changes = registry.subscribe_mcp_registration_changes();
    /// let _guard = changes.borrow();
    /// ```
    #[doc(hidden)]
    pub fn subscribe_mcp_registration_changes(&self) -> McpRegistrationChanges {
        McpRegistrationChanges(self.mcp_servers.subscribe_registration_changes())
    }

    pub(crate) fn isolate_mcp_runtime(&mut self) {
        self.mcp_servers = Arc::new(self.mcp_servers.copy_registrations());
    }

    pub(crate) fn mcp_callback_scope(
        &self,
        extension: &dyn Extension,
    ) -> Option<crate::mcp_registration::McpCallbackScope> {
        (!self.omit_mcp_declarations && extension.handles_mcp_registry()).then(|| {
            crate::mcp_registration::McpCallbackScope::new(
                self.mcp_servers.clone(),
                extension,
                self.extensions
                    .iter()
                    .any(|extension| extension.handles_mcp_servers_change()),
            )
        })
    }

    fn insert_mcp_declarations(
        registrations: &mut crate::mcp_registration::McpServerRegistrations,
        extension: &dyn Extension,
        servers: Vec<crate::McpServerDeclaration>,
    ) -> Result<()> {
        for server in servers {
            registrations.put(crate::RegisteredMcpServer {
                server,
                extension_id: extension.id().into(),
                extension_path: extension.command_source().map(std::path::Path::to_path_buf),
            })?;
        }
        Ok(())
    }

    fn owned_mcp_registration(
        &self,
        extension_id: &str,
        server: crate::McpServerDeclaration,
    ) -> Result<crate::RegisteredMcpServer> {
        if self.omit_mcp_declarations {
            return Err(Error::Config(
                "MCP declarations are disabled for this registry".into(),
            ));
        }
        let extension = self
            .extensions
            .iter()
            .find(|extension| extension.id() == extension_id)
            .ok_or_else(|| Error::Config(format!("unknown extension {extension_id:?}")))?;
        Ok(crate::RegisteredMcpServer {
            server,
            extension_id: extension_id.into(),
            extension_path: extension.command_source().map(std::path::Path::to_path_buf),
        })
    }

    fn has_mcp_change_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.handles_mcp_servers_change())
    }

    pub(crate) fn register_live_mcp_server(
        &self,
        extension_id: &str,
        server: crate::McpServerDeclaration,
    ) -> Result<()> {
        self.mcp_servers.register(
            self.owned_mcp_registration(extension_id, server)?,
            self.has_mcp_change_hooks(),
        )
    }

    pub(crate) fn unregister_live_mcp_server(
        &self,
        extension_id: &str,
        name: &str,
    ) -> Result<bool> {
        self.mcp_servers
            .unregister(extension_id, name, self.has_mcp_change_hooks())
    }

    /// Register or update a declaration as a registered extension.
    pub fn register_mcp_server(
        &mut self,
        extension_id: &str,
        server: crate::McpServerDeclaration,
    ) -> Result<()> {
        let registration = self.owned_mcp_registration(extension_id, server)?;
        let mut runtime = self.mcp_servers.copy_registrations();
        runtime.registrations_mut().put(registration)?;
        self.mcp_servers = Arc::new(runtime);
        Ok(())
    }

    /// Remove a declaration owned by the named extension.
    pub fn unregister_mcp_server(&mut self, extension_id: &str, name: &str) -> bool {
        let mut runtime = self.mcp_servers.copy_registrations();
        let removed = runtime.registrations_mut().remove(extension_id, name);
        if removed {
            self.mcp_servers = Arc::new(runtime);
        }
        removed
    }

    /// Snapshot the first renderer registered for each custom message type.
    pub fn custom_message_renderers(&self) -> crate::CustomMessageRenderers {
        let mut renderers = crate::CustomMessageRenderers::default();
        for extension in &self.extensions {
            for custom_type in extension.custom_message_renderer_types() {
                renderers
                    .renderers
                    .entry(custom_type.to_owned())
                    .or_insert_with(|| extension.clone());
            }
        }
        renderers
    }

    /// Snapshot the first renderer registered for each custom entry type.
    pub fn custom_entry_renderers(&self) -> crate::CustomEntryRenderers {
        let mut renderers = crate::CustomEntryRenderers::default();
        for extension in &self.extensions {
            for custom_type in extension.custom_entry_renderer_types() {
                renderers
                    .renderers
                    .entry(custom_type.to_owned())
                    .or_insert_with(|| extension.clone());
            }
        }
        renderers
    }

    /// Snapshot Markdown transformers in extension load order.
    pub fn markdown_transformers(&self) -> crate::MarkdownTransformers {
        let mut transformers = crate::MarkdownTransformers::default();
        for extension in &self.extensions {
            if extension.handles_markdown_transform() {
                transformers.extensions.push(extension.clone());
            }
            if extension.handles_custom_markdown_transform() {
                transformers.custom_extensions.push(extension.clone());
            }
        }
        transformers
    }

    /// Whether a registered extension without a source path is a host built-in.
    pub fn extension_source_is_builtin(&self, id: &str) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.id() == id && extension.source_is_builtin())
    }

    /// Register a model instance for recovery on a branch that selected it.
    pub fn register_branch_model(
        &self,
        name: impl Into<String>,
        model: Arc<dyn crate::Model>,
    ) -> Result<()> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(Error::Config("model name is empty".into()));
        }
        let reservations = self
            .branch_reservations
            .read()
            .expect("branch reservations");
        if reservations.keys().any(|(_, provider, reserved)| {
            provider.is_empty() && (reserved == &name || reserved.is_empty())
        }) {
            return Err(Error::Config("model client is being resolved".into()));
        }
        self.branch_models
            .write()
            .expect("branch models")
            .named
            .insert((None, None, name), (model, None));
        Ok(())
    }

    pub(crate) fn register_session_branch_model(
        &self,
        session_id: Uuid,
        name: String,
        model: Arc<dyn crate::Model>,
    ) -> Result<()> {
        if name.trim().is_empty() {
            return Err(Error::Config("model name is empty".into()));
        }
        let reservations = self
            .branch_reservations
            .read()
            .expect("branch reservations");
        if reservations.contains_key(&(session_id, String::new(), String::new()))
            || reservations.contains_key(&(session_id, String::new(), name.clone()))
        {
            return Err(Error::Config("session models are being resolved".into()));
        }
        self.branch_models
            .write()
            .expect("branch models")
            .named
            .insert((Some(session_id), None, name), (model, None));
        Ok(())
    }
    /// Register an exact provider/model identity for a single journal.
    pub fn register_session_provider_model(
        &self,
        session_id: Uuid,
        provider: &str,
        name: &str,
        model: Arc<dyn crate::Model>,
    ) -> Result<()> {
        self.register_session_provider_model_with_limits(session_id, provider, name, model, None)
    }
    /// Commit a branch transition and install its resolved client without
    /// replacing a concurrently registered client for the same identity.
    pub(crate) fn commit_resolved_session_model<T>(
        &self,
        session_id: Uuid,
        provider: &str,
        name: &str,
        model: Arc<dyn crate::Model>,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<(T, bool)> {
        self.commit_session_model(session_id, provider, name, model, false, commit)
    }

    /// Reserve an already authorized binding; never recreate one after removal.
    pub(crate) fn commit_existing_session_model<T>(
        &self,
        session_id: Uuid,
        provider: &str,
        name: &str,
        model: Arc<dyn crate::Model>,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<(T, bool)> {
        self.commit_session_model(session_id, provider, name, model, true, commit)
    }

    /// Reserve the effective provider-less binding without installing a new one.
    pub(crate) fn commit_existing_legacy_model<T>(
        &self,
        session_id: Uuid,
        name: &str,
        model: Arc<dyn crate::Model>,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<(T, bool)> {
        let key = (session_id, String::new(), name.to_owned());
        {
            let mut reservations = self
                .branch_reservations
                .write()
                .expect("branch reservations");
            let models = self.branch_models.read().expect("branch models");
            let existing = models
                .named
                .get(&(Some(session_id), None, name.to_owned()))
                .or_else(|| models.named.get(&(None, None, name.to_owned())));
            if reservations.contains_key(&key)
                || reservations.contains_key(&(session_id, String::new(), String::new()))
                || !existing.is_some_and(|(existing, _)| Arc::ptr_eq(existing, &model))
            {
                return Err(Error::Config(format!(
                    "model client changed while resolving {name}"
                )));
            }
            reservations.insert(key.clone(), false);
        }
        let reservation = BranchModelReservation {
            reserved: self.branch_reservations.clone(),
            key,
        };
        let result = commit()?;
        let revoked = self
            .branch_reservations
            .read()
            .expect("branch reservations")
            .get(&reservation.key)
            == Some(&true);
        Ok((result, revoked))
    }

    fn commit_session_model<T>(
        &self,
        session_id: Uuid,
        provider: &str,
        name: &str,
        model: Arc<dyn crate::Model>,
        require_existing: bool,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<(T, bool)> {
        if provider.trim().is_empty() || name.trim().is_empty() {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        let virtual_client = self
            .virtual_models
            .get(provider, name)
            .cloned()
            .map(|client| client as Arc<dyn crate::Model>);
        let key = (Some(session_id), Some(provider.to_owned()), name.to_owned());
        let reservation_key = (session_id, provider.to_owned(), name.to_owned());
        {
            let mut reservations = self
                .branch_reservations
                .write()
                .expect("branch reservations");
            let models = self.branch_models.read().expect("branch models");
            let existing = virtual_client
                .as_ref()
                .or_else(|| models.named.get(&key).map(|(client, _)| client));
            if reservations.contains_key(&reservation_key)
                || reservations.contains_key(&(session_id, String::new(), String::new()))
                || existing.is_some_and(|existing| !Arc::ptr_eq(existing, &model))
                || (require_existing && existing.is_none())
            {
                return Err(Error::Config(format!(
                    "model client changed while resolving {provider}/{name}"
                )));
            }
            reservations.insert(reservation_key.clone(), false);
        }
        let _reservation = BranchModelReservation {
            reserved: self.branch_reservations.clone(),
            key: reservation_key,
        };
        let result = commit()?;
        let reservations = self
            .branch_reservations
            .read()
            .expect("branch reservations");
        let revoked = reservations.get(&_reservation.key) == Some(&true);
        if !revoked && virtual_client.is_none() {
            self.branch_models
                .write()
                .expect("branch models")
                .named
                .entry(key)
                .or_insert((model, None));
        }
        Ok((result, revoked))
    }
    pub(crate) fn cycled_model(
        &self,
        session: Uuid,
        selection: &crate::journal::CycledModelSelection,
    ) -> Option<Arc<dyn crate::Model>> {
        self.branch_models
            .read()
            .expect("branch models")
            .cycled
            .get(&(session, selection.clone()))
            .cloned()
    }

    pub(crate) fn commit_cycled_model<T>(
        &self,
        session: Uuid,
        selection: &crate::journal::CycledModelSelection,
        client: Arc<dyn crate::Model>,
        require_existing: bool,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<(T, bool)> {
        let key = (session, selection.clone());
        self.commit_reserved_session_models(
            session,
            || {
                let models = self.branch_models.read().expect("branch models");
                let models = &models.cycled;
                match models.get(&key) {
                    Some(existing) if Arc::ptr_eq(existing, &client) => Ok(()),
                    None if !require_existing => Ok(()),
                    _ => Err(Error::Config(
                        "cycled model client changed while resolving".into(),
                    )),
                }
            },
            commit,
            || {
                self.branch_models
                    .write()
                    .expect("branch models")
                    .cycled
                    .entry(key.clone())
                    .or_insert_with(|| client.clone());
            },
        )
    }

    /// Reserve startup bindings before calling host resolvers. The reservation
    /// remains active across authorization without holding the registry locks.
    pub(crate) fn reserve_startup_model_bindings(
        &self,
        session: Uuid,
    ) -> Result<BranchModelReservation> {
        self.reserve_session_models(session, || Ok(()))
    }

    /// Publish the staged startup bindings together. A supplied cycle list
    /// replaces this session's cache, including when empty.
    pub(crate) fn commit_session_model_bindings<T>(
        &self,
        reservation: &BranchModelReservation,
        bindings: Vec<(Option<String>, String, Arc<dyn crate::Model>)>,
        guarded: Option<(&str, &str, &Arc<dyn crate::Model>)>,
        refreshed_cycles: Option<&[(crate::journal::CycledModelSelection, Arc<dyn crate::Model>)]>,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if bindings.iter().any(|(provider, name, _)| {
            name.trim().is_empty() || provider.as_ref().is_some_and(|p| p.trim().is_empty())
        }) {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        for (provider, name, _) in &bindings {
            if let Some(provider) = provider {
                self.ensure_physical_identity(provider, name)?;
            }
        }
        let session_id = reservation.key.0;
        if let Some((provider, name, client)) = guarded
            && self
                .branch_models
                .read()
                .expect("branch models")
                .named
                .get(&(Some(session_id), Some(provider.to_owned()), name.to_owned()))
                .is_some_and(|(existing, _)| !Arc::ptr_eq(existing, client))
        {
            return Err(Error::Config(format!(
                "model client changed while resolving {provider}/{name}"
            )));
        }
        let revoked_error =
            || Error::Config("session model bindings were revoked during open".into());
        if self
            .branch_reservations
            .read()
            .expect("branch reservations")
            .get(&reservation.key)
            == Some(&true)
        {
            return Err(revoked_error());
        }
        // The store may call back into the registry during append. Release the
        // read lock before writing, then check revocation again at publication.
        let (result, revoked) = self.commit_model_reservation(reservation, commit, || {
            let mut models = self.branch_models.write().expect("branch models");
            if let Some(refreshed) = refreshed_cycles {
                models.cycled.retain(|(owner, _), _| *owner != session_id);
                models.cycled.extend(
                    refreshed.iter().map(|(selection, client)| {
                        ((session_id, selection.clone()), client.clone())
                    }),
                );
            }
            for (provider, name, client) in bindings {
                let guarded_binding =
                    guarded.is_some_and(|(p, n, _)| provider.as_deref() == Some(p) && name == n);
                let key = (Some(session_id), provider, name);
                if guarded_binding {
                    models.named.entry(key).or_insert((client, None));
                } else {
                    models.named.insert(key, (client, None));
                }
            }
        })?;
        if revoked {
            return Err(revoked_error());
        }
        Ok(result)
    }

    fn commit_reserved_session_models<T>(
        &self,
        session: Uuid,
        validate: impl FnOnce() -> Result<()>,
        commit: impl FnOnce() -> Result<T>,
        install: impl FnOnce(),
    ) -> Result<(T, bool)> {
        let reservation = self.reserve_session_models(session, validate)?;
        self.commit_model_reservation(&reservation, commit, install)
    }

    fn reserve_session_models(
        &self,
        session: Uuid,
        validate: impl FnOnce() -> Result<()>,
    ) -> Result<BranchModelReservation> {
        let key = (session, String::new(), String::new());
        let mut reservations = self
            .branch_reservations
            .write()
            .expect("branch reservations");
        if reservations.keys().any(|(owner, _, _)| *owner == session) {
            return Err(Error::Config("session models are being resolved".into()));
        }
        validate()?;
        reservations.insert(key.clone(), false);
        Ok(BranchModelReservation {
            reserved: self.branch_reservations.clone(),
            key,
        })
    }

    fn commit_model_reservation<T>(
        &self,
        reservation: &BranchModelReservation,
        commit: impl FnOnce() -> Result<T>,
        install: impl FnOnce(),
    ) -> Result<(T, bool)> {
        let result = commit()?;
        let reservations = self
            .branch_reservations
            .read()
            .expect("branch reservations");
        let revoked = reservations.get(&reservation.key) == Some(&true);
        if !revoked {
            install();
        }
        Ok((result, revoked))
    }

    fn ensure_physical_identity(&self, provider: &str, name: &str) -> Result<()> {
        if self.virtual_models.get(provider, name).is_some() {
            return Err(Error::Config(format!("duplicate model {provider}/{name}")));
        }
        Ok(())
    }

    /// Register a session-specific provider client and its effective run limits.
    pub fn register_session_provider_model_with_limits(
        &self,
        session_id: Uuid,
        provider: &str,
        name: &str,
        model: Arc<dyn crate::Model>,
        limits: Option<crate::Limits>,
    ) -> Result<()> {
        if provider.trim().is_empty() || name.trim().is_empty() {
            return Err(Error::Config("provider or model name is empty".into()));
        }
        self.ensure_physical_identity(provider, name)?;
        let reservations = self
            .branch_reservations
            .read()
            .expect("branch reservations");
        if reservations.contains_key(&(session_id, provider.to_owned(), name.to_owned()))
            || reservations.contains_key(&(session_id, String::new(), String::new()))
        {
            return Err(Error::Config("model client is being resolved".into()));
        }
        self.branch_models
            .write()
            .expect("branch models")
            .named
            .insert(
                (Some(session_id), Some(provider.to_owned()), name.to_owned()),
                (model, limits),
            );
        Ok(())
    }
    pub(crate) fn provider_branch_config(
        &self,
        session_id: Uuid,
        provider: &str,
        name: &str,
    ) -> Option<(Arc<dyn crate::Model>, Option<crate::Limits>)> {
        // Older registry snapshots can still update the shared physical map.
        // A virtual declaration is authoritative in the current snapshot.
        if let Some(model) = self.virtual_models.get(provider, name) {
            return Some((model.clone(), None));
        }
        self.branch_models
            .read()
            .expect("branch models")
            .named
            .get(&(Some(session_id), Some(provider.to_owned()), name.to_owned()))
            .cloned()
    }
    pub(crate) fn branch_model(
        &self,
        session_id: Uuid,
        name: &str,
    ) -> Option<Arc<dyn crate::Model>> {
        let models = self.branch_models.read().expect("branch models");
        models
            .named
            .get(&(Some(session_id), None, name.to_owned()))
            .or_else(|| models.named.get(&(None, None, name.to_owned())))
            .map(|(model, _)| model.clone())
    }
    pub(crate) fn copy_session_branch_models(&self, source: Uuid, destination: Uuid) {
        let reservations = self
            .branch_reservations
            .read()
            .expect("branch reservations");
        if reservations.contains_key(&(destination, String::new(), String::new())) {
            return;
        }
        let mut models = self.branch_models.write().expect("branch models");
        let named: Vec<_> = models
            .named
            .iter()
            .filter(|((owner, _, _), _)| *owner == Some(source))
            .map(|((_, provider, name), model)| (provider.clone(), name.clone(), model.clone()))
            .collect();
        for (provider, name, model) in named {
            if reservations.contains_key(&(
                destination,
                provider.clone().unwrap_or_default(),
                name.clone(),
            )) {
                continue;
            }
            models
                .named
                .insert((Some(destination), provider, name), model);
        }
        if reservations.get(&(source, String::new(), String::new())) != Some(&true) {
            let cycled: Vec<_> = models
                .cycled
                .iter()
                .filter(|((owner, _), _)| *owner == source)
                .map(|((_, selection), client)| ((destination, selection.clone()), client.clone()))
                .collect();
            models.cycled.extend(cycled);
        }
    }

    /// Remove recovery clients for a session before rebuilding its host configuration.
    pub fn remove_session_branch_models(&self, session_id: Uuid) {
        let mut reservations = self
            .branch_reservations
            .write()
            .expect("branch reservations");
        for ((owner, _, _), revoked) in reservations.iter_mut() {
            if *owner == session_id {
                *revoked = true;
            }
        }
        let mut models = self.branch_models.write().expect("branch models");
        models.cycled.retain(|(owner, _), _| *owner != session_id);
        models
            .named
            .retain(|(owner, _, _), _| *owner != Some(session_id));
    }
    /// Allow tools that opt out to run without the host's default timeout.
    /// Explicitly configured host timeouts should leave this disabled.
    pub fn omit_default_tool_timeout(&mut self, omit: bool) {
        self.omit_default_tool_timeout = omit;
    }

    /// Publish transient tool starts before argument preparation. Enabled by
    /// hosts that expose Pi's tool execution event stream.
    pub fn publish_tool_attempts(&mut self, publish: bool) {
        self.publish_tool_attempts = publish;
    }
    pub fn has_resource_discovery_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|item| item.handles_resource_discovery())
    }

    /// Discover resources in extension order. A failed handler does not stop
    /// later extensions; the host decides how to report errors.
    pub async fn discover_resources(
        &self,
        event: &ResourceDiscoveryEvent,
        states: &ExtensionStates,
        timeout: std::time::Duration,
        mut on_error: impl FnMut(&str, &str),
    ) -> Vec<ExtensionResources> {
        let mut result = Vec::new();
        for extension in self
            .extensions
            .iter()
            .filter(|item| item.handles_resource_discovery())
        {
            match platform_time::timeout(
                timeout,
                extension.discover_resources(event, states.get(extension.id())),
            )
            .await
            {
                Ok(Ok(resources)) => result.push(ExtensionResources {
                    extension_id: extension.id().into(),
                    source: extension.command_source().map(std::path::Path::to_path_buf),
                    resources,
                }),
                Ok(Err(error)) => on_error(extension.id(), &error),
                Err(_) => on_error(extension.id(), "resource discovery timed out"),
            }
        }
        result
    }
    /// Discover resources while journaling custom messages sent by callbacks.
    pub async fn discover_resources_in_session(
        &self,
        event: &ResourceDiscoveryEvent,
        session: &mut crate::Session,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
        on_error: impl FnMut(&str, &str),
    ) -> Result<Vec<ExtensionResources>> {
        self.discover_resources_in_session_scoped(event, session, timeout, observer, on_error, None)
            .await
    }

    pub(crate) async fn discover_resources_in_session_scoped(
        &self,
        event: &ResourceDiscoveryEvent,
        session: &mut crate::Session,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
        mut on_error: impl FnMut(&str, &str),
        control: Option<(&crate::sdk::SessionControl, &crate::CancellationToken)>,
    ) -> Result<Vec<ExtensionResources>> {
        let states = session.extension_states();
        let mut result = Vec::new();
        for extension in self
            .extensions
            .iter()
            .filter(|item| item.handles_resource_discovery())
        {
            let discover = |host| {
                platform_time::timeout(
                    timeout,
                    extension.discover_resources_with_host(event, states.get(extension.id()), host),
                )
            };
            let outcome = if let Some((control, cancellation)) = control {
                control
                    .run_scoped_idle_callback(
                        session,
                        &states,
                        self.classifier.clone(),
                        cancellation,
                        observer,
                        discover,
                    )
                    .await?
            } else {
                let (sender, incoming) = tokio::sync::mpsc::channel(32);
                let (entry_sender, entries) = tokio::sync::mpsc::channel(32);
                let host = Arc::new(SessionEntryHost {
                    usage_scope: None,
                    messages: Arc::new(crate::agent::LifecycleMessageHost {
                        usage_scope: None,
                        sender,
                        idle: true,
                        classifier: self.classifier.clone(),
                        ui: None,
                    }),
                    entries: entry_sender,
                    asking: None,
                });
                drive_session_entry_callback(session, observer, incoming, entries, discover(host))
                    .await?
            };
            match outcome {
                Ok(Ok(resources)) => result.push(ExtensionResources {
                    extension_id: extension.id().into(),
                    source: extension.command_source().map(std::path::Path::to_path_buf),
                    resources,
                }),
                Ok(Err(error)) => on_error(extension.id(), &error),
                Err(_) => on_error(extension.id(), "resource discovery timed out"),
            }
        }
        Ok(result)
    }
    pub fn has_session_transition_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.handles_session_transitions())
    }

    pub async fn session_transition_cancelled(
        &self,
        event: &crate::BeforeSessionTransition,
        states: &ExtensionStates,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
    ) -> bool {
        self.session_transition_cancelled_inner(event, states, timeout, observer, None)
            .await
    }

    async fn session_transition_cancelled_inner(
        &self,
        event: &crate::BeforeSessionTransition,
        states: &ExtensionStates,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
        host: Option<Arc<dyn ToolHost>>,
    ) -> bool {
        let deadline =
            platform_time::Instant::now() + timeout.min(std::time::Duration::from_secs(10));
        for extension in self
            .extensions
            .iter()
            .filter(|extension| extension.handles_session_transitions())
        {
            let error = match platform_time::timeout_at(deadline, async {
                match &host {
                    Some(host) => {
                        extension
                            .before_session_transition_with_host(
                                event,
                                states.get(extension.id()),
                                host.clone(),
                            )
                            .await
                    }
                    None => {
                        extension
                            .before_session_transition(event, states.get(extension.id()))
                            .await
                    }
                }
            })
            .await
            {
                Ok(Ok(true)) => return true,
                Ok(Ok(false)) => continue,
                Ok(Err(error)) => error,
                Err(_) => "session transition hook timed out".into(),
            };
            observer(crate::Notification::ExtensionLifecycleError {
                extension: extension.id(),
                event: event.kind(),
                message: &error,
            });
        }
        false
    }
    /// Check a transition while the session owner journals callback messages.
    pub async fn session_transition_cancelled_in_session(
        &self,
        event: &crate::BeforeSessionTransition,
        session: &mut crate::Session,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
    ) -> Result<bool> {
        self.session_transition_check(event, session, None, timeout, observer)
            .await
    }

    /// The same check for a host that can show dialogs while it waits.
    /// Hooks get the registry's UI, and the time they wait for a person's
    /// answer does not count against their limit. The caller must keep serving
    /// UI requests until this returns.
    pub async fn session_transition_cancelled_with_dialogs(
        &self,
        event: &crate::BeforeSessionTransition,
        session: &mut crate::Session,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
    ) -> Result<bool> {
        self.session_transition_check(event, session, self.ui.clone(), timeout, observer)
            .await
    }

    async fn session_transition_check(
        &self,
        event: &crate::BeforeSessionTransition,
        session: &mut crate::Session,
        ui: Option<Arc<dyn crate::ExtensionUi>>,
        timeout: std::time::Duration,
        observer: &mut crate::Observer<'_>,
    ) -> Result<bool> {
        let states = session.extension_states();
        let mut budget = timeout.min(std::time::Duration::from_secs(10));
        let asking = Arc::new(AtomicUsize::new(0));
        let mut errors = Vec::new();
        let mut cancelled = false;
        for extension in self
            .extensions
            .iter()
            .filter(|item| item.handles_session_transitions())
        {
            let (sender, incoming) = tokio::sync::mpsc::channel(32);
            let (entry_sender, entries) = tokio::sync::mpsc::channel(32);
            let host = Arc::new(SessionEntryHost {
                usage_scope: None,
                messages: Arc::new(crate::agent::LifecycleMessageHost {
                    usage_scope: None,
                    sender,
                    idle: true,
                    classifier: self.classifier.clone(),
                    ui: ui.clone(),
                }),
                entries: entry_sender,
                asking: Some(asking.clone()),
            });
            let future = within_budget(
                extension.before_session_transition_with_host(
                    event,
                    states.get(extension.id()),
                    host,
                ),
                &mut budget,
                &asking,
            );
            match drive_session_entry_callback(session, observer, incoming, entries, future).await?
            {
                Some(Ok(true)) => {
                    cancelled = true;
                    break;
                }
                Some(Ok(false)) => {}
                Some(Err(error)) => errors.push((extension.id().to_owned(), error)),
                None => errors.push((
                    extension.id().to_owned(),
                    "session transition hook timed out".into(),
                )),
            }
        }
        for (extension, message) in &errors {
            observer(crate::Notification::ExtensionLifecycleError {
                extension,
                event: event.kind(),
                message,
            });
        }
        Ok(cancelled)
    }

    /// Does an extension opt into this exact Pi event name?
    ///
    /// This checks declared capabilities without delivering the event. Unknown
    /// names and legacy methods without an opt-in flag (such as `context`
    /// and `before_request`) are not advertised. A false result must not be
    /// used to skip policy or context hooks.
    pub fn has_extension_handlers(&self, event_type: &str) -> bool {
        self.extensions.iter().any(|item| {
            let extension = item.as_ref();
            match event_type {
                "input" => extension.handles_input(),
                "before_agent_start" => extension.handles_before_agent_start(),
                "user_bash" => {
                    extension.handles_user_bash() || extension.handles_user_bash_operations()
                }
                "resources_discover" => extension.handles_resource_discovery(),
                "session_before_switch" | "session_before_fork" => {
                    extension.handles_session_transitions()
                }
                "session_before_tree" => extension.handles_tree_navigation(),
                "session_before_compact" => extension.handles_before_summary_compaction(),
                "context_with_system" => extension.handles_context_with_system(),
                "cache_warming_decision" => extension.handles_cache_warming(),
                "before_provider_headers" => extension.handles_before_provider_headers(),
                "after_provider_response" => extension.handles_after_provider_response(),
                "provider_stream_event" => extension.handles_provider_stream_event(),
                "agent_before_settle" => extension.handles_agent_before_settle(),
                "turn_end" if extension.handles_turn_end_boundary() => true,
                "message_start" | "message_end" => {
                    extension.handles_message_lifecycle()
                        || extension.handles_custom_message_lifecycle()
                }
                "message_update" => extension.handles_message_lifecycle(),
                "tool_call" => extension.handles_tool_call(),
                "tool_result" => extension.handles_tool_result(),
                _ => crate::lifecycle::handles_event(extension, event_type),
            }
        })
    }

    pub fn has_session_lifecycle_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.handles_lifecycle() && extension.handles_session_lifecycle())
    }

    pub fn has_model_selection_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.handles_lifecycle() && extension.handles_model_selection())
    }

    pub fn has_cache_warming_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.handles_cache_warming())
    }

    /// Each handler sees the original decision. The last override takes effect.
    pub async fn cache_warming_decision(
        &self,
        event: &CacheWarmingDecision,
        states: &ExtensionStates,
        mut on_error: impl FnMut(&str, &str),
    ) -> CacheWarmingAction {
        let mut action = event.action;
        for extension in self
            .extensions
            .iter()
            .filter(|extension| extension.handles_cache_warming())
        {
            match extension
                .cache_warming_decision(event, states.get(extension.id()))
                .await
            {
                Ok(Some(override_action)) => action = override_action,
                Ok(None) => {}
                Err(message) => on_error(extension.id(), &message),
            }
        }
        action
    }

    pub fn has_input_hooks(&self) -> bool {
        self.extensions
            .iter()
            .any(|extension| extension.handles_input())
    }

    pub fn has_user_bash_hooks(&self) -> bool {
        self.extensions.iter().any(|extension| {
            extension.handles_user_bash() || extension.handles_user_bash_operations()
        })
    }

    /// Select the first extension that supplies a result or custom operations.
    pub async fn prepare_user_bash(
        &self,
        event: &UserBashEvent,
        states: &ExtensionStates,
        cancel: &CancellationToken,
    ) -> Result<Option<UserBashReplacement>> {
        Ok(self
            .prepare_user_bash_inner(event, states, cancel, None)
            .await?
            .map(|(replacement, _)| replacement))
    }

    pub async fn prepare_user_bash_with_host(
        &self,
        event: &UserBashEvent,
        states: &ExtensionStates,
        cancel: &CancellationToken,
        host: Arc<dyn ToolHost>,
    ) -> Result<Option<UserBashReplacement>> {
        Ok(self
            .prepare_user_bash_with_output_error(event, states, cancel, host)
            .await?
            .map(|(replacement, _)| replacement))
    }

    #[doc(hidden)]
    pub async fn prepare_user_bash_with_output_error(
        &self,
        event: &UserBashEvent,
        states: &ExtensionStates,
        cancel: &CancellationToken,
        host: Arc<dyn ToolHost>,
    ) -> Result<Option<(UserBashReplacement, Option<String>)>> {
        self.prepare_user_bash_inner(event, states, cancel, Some(host))
            .await
    }

    async fn prepare_user_bash_inner(
        &self,
        event: &UserBashEvent,
        states: &ExtensionStates,
        cancel: &CancellationToken,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Result<Option<(UserBashReplacement, Option<String>)>> {
        for extension in &self.extensions {
            let state = states.get(extension.id());
            if extension.handles_user_bash() {
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(Error::Cancelled),
                    result = async {
                        match &host {
                            Some(host) => extension.user_bash_with_output_error(event, state, host.clone()).await,
                            None => Ok(extension.user_bash(event, state).await?.map(|result| {
                                UserBashResultWithOutputError { result, full_output_error: None }
                            })),
                        }
                    } => result,
                };
                if let Some(result) = hook(extension.as_ref(), result)? {
                    return Ok(Some((
                        UserBashReplacement::Result(result.result),
                        result.full_output_error,
                    )));
                }
            }
            if extension.handles_user_bash_operations() {
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(Error::Cancelled),
                    result = async { match &host { Some(host) => extension.user_bash_operations_with_host(event, state, host.clone()).await, None => extension.user_bash_operations(event, state).await } } => result,
                };
                if hook(extension.as_ref(), result)? {
                    return Ok(Some((
                        UserBashReplacement::Operations {
                            extension: extension.clone(),
                            state: state.cloned(),
                        },
                        None,
                    )));
                }
            }
        }
        Ok(None)
    }

    /// The first handler returning a result replaces the shell execution.
    pub async fn user_bash(
        &self,
        event: &UserBashEvent,
        states: &ExtensionStates,
        cancel: &CancellationToken,
    ) -> Result<Option<UserBashResult>> {
        for extension in self
            .extensions
            .iter()
            .filter(|extension| extension.handles_user_bash())
        {
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(Error::Cancelled),
                result = extension.user_bash(event, states.get(extension.id())) => result,
            };
            if let Some(result) = hook(extension.as_ref(), result)? {
                return Ok(Some(result));
            }
        }
        Ok(None)
    }

    /// Run opted-in extensions in registration order. A handled input is not submitted.
    /// Handler errors are reported and do not prevent later handlers from running.
    pub async fn prepare_input(
        &self,
        event: InputEvent,
        states: &ExtensionStates,
    ) -> Result<Option<InputEvent>> {
        prepare_input(&self.extensions, event, states).await
    }

    /// Run input hooks while the caller services writes to the session.
    pub async fn prepare_input_in_session(
        &self,
        event: InputEvent,
        session: &mut crate::Session,
        observer: &mut crate::Observer<'_>,
    ) -> Result<Option<InputEvent>> {
        let states = session.extension_states();
        let (sender, incoming) = tokio::sync::mpsc::channel(32);
        let (entries, entry_requests) = tokio::sync::mpsc::channel(32);
        let host = Arc::new(SessionEntryHost {
            usage_scope: None,
            messages: Arc::new(crate::agent::LifecycleMessageHost {
                usage_scope: None,
                classifier: self.classifier.clone(),
                idle: true,
                sender,
                ui: None,
            }),
            entries,
            asking: None,
        });
        drive_session_entry_callback(
            session,
            observer,
            incoming,
            entry_requests,
            self.prepare_input_with_host(event, &states, host),
        )
        .await?
    }

    /// Run queued input hooks while the owner of the session services usage writes.
    #[doc(hidden)]
    pub async fn prepare_queued_input(
        &self,
        event: InputEvent,
        states: &ExtensionStates,
        inputs: tokio::sync::mpsc::Sender<crate::AgentInput>,
        session_id: uuid::Uuid,
        run: CancellationToken,
    ) -> Result<Option<InputEvent>> {
        let host = Arc::new(crate::sdk::InputMessageHost {
            classifier: self.classifier.clone(),
            input: inputs,
            session_id: Some(session_id),
            custom_messages: false,
            branch_input: None,
            run: run.clone(),
            callback: None,
        });
        self.prepare_input_with_host_scoped(event, states, host, &run)
            .await
    }

    pub(crate) async fn prepare_input_with_host(
        &self,
        event: InputEvent,
        states: &ExtensionStates,
        host: Arc<dyn ToolHost>,
    ) -> Result<Option<InputEvent>> {
        prepare_input_with_host(&self.extensions, event, states, host).await
    }

    pub(crate) async fn prepare_input_with_host_scoped(
        &self,
        event: InputEvent,
        states: &ExtensionStates,
        host: Arc<dyn ToolHost>,
        parent: &CancellationToken,
    ) -> Result<Option<InputEvent>> {
        prepare_input_with_host_scoped(&self.extensions, event, states, host, parent).await
    }

    pub fn set_refresher(&mut self, refresher: Arc<dyn RegistryRefresher>) {
        self.refresher = Some(refresher);
    }
    pub async fn refreshed(&self) -> Result<Option<RegistryUpdate>> {
        match &self.refresher {
            Some(refresher) => refresher.refresh(self).await,
            None => Ok(None),
        }
    }

    pub(crate) fn refresher(&self) -> Option<&Arc<dyn RegistryRefresher>> {
        self.refresher.as_ref()
    }

    pub(crate) async fn wait_for_model(&self, budget: Duration) {
        if let Some(refresher) = &self.refresher {
            refresher.wait_for_model(budget).await;
        }
    }

    pub(crate) async fn refreshed_for_dispatch(&self) -> Result<Option<RegistryUpdate>> {
        match &self.refresher {
            Some(refresher) => refresher.refresh_for_dispatch(self).await,
            None => Ok(None),
        }
    }

    pub(crate) fn refreshes_before_call(&self, name: &str) -> bool {
        self.refresher
            .as_ref()
            .is_some_and(|refresher| refresher.refreshes_before_call(self, name))
    }

    pub(crate) async fn refreshed_before_call(
        &self,
        name: &str,
        arguments: &Value,
        budget: Duration,
    ) -> Result<Option<RegistryUpdate>> {
        match &self.refresher {
            Some(refresher) => {
                refresher
                    .refresh_before_call(self, name, arguments, budget)
                    .await
            }
            None => Ok(None),
        }
    }

    #[doc(hidden)]
    pub fn resolve_extension_command<'a>(
        &self,
        input: &'a str,
    ) -> Option<(RegisteredCommand, &'a str)> {
        let (name, arguments) = crate::split_extension_command(input)?;
        let command = self
            .registered_commands()
            .into_iter()
            .find(|command| command.invocation_name == name)?;
        Some((command, arguments))
    }

    /// Whether the host needs to process active user input commands off its input reader.
    pub fn has_active_input_commands(&self) -> bool {
        self.extensions.iter().any(|extension| {
            extension
                .command_names()
                .into_iter()
                .any(|name| extension.command_accepts_active_input(name))
        })
    }

    /// Dispatch an opted-in user input command against a snapshot of branch state.
    /// The caller submits the resulting inputs through the session owner.
    pub fn active_input_command(
        &self,
        input: &str,
        states: &ExtensionStates,
    ) -> crate::Result<Option<Vec<InputEvent>>> {
        let Some((command, arguments)) = self.resolve_extension_command(input) else {
            return Ok(None);
        };
        self.dispatch_active_input_command(&command, arguments, states, false, None)
            .map_err(crate::CommandDispatchError::into_error)
    }

    fn active_input_extension(&self, command: &RegisteredCommand) -> Option<&dyn Extension> {
        self.extensions
            .iter()
            .find(|extension| {
                extension.id() == command.extension_id
                    && extension.command_accepts_active_input(&command.name)
            })
            .map(AsRef::as_ref)
    }

    /// Whether `command` reads the conversation, so it runs only between turns.
    #[doc(hidden)]
    pub fn is_conversation_command(&self, command: &crate::RegisteredCommand) -> bool {
        self.extensions.iter().any(|extension| {
            extension.id() == command.extension_id
                && extension.handles_conversation_command(&command.name)
        })
    }

    #[doc(hidden)]
    pub fn command_accepts_active_input(&self, command: &RegisteredCommand) -> bool {
        self.active_input_extension(command).is_some()
    }

    #[doc(hidden)]
    pub fn dispatch_active_input_command(
        &self,
        command: &RegisteredCommand,
        arguments: &str,
        states: &ExtensionStates,
        rpc: bool,
        cancellation: Option<&CancellationToken>,
    ) -> std::result::Result<Option<Vec<InputEvent>>, crate::CommandDispatchError> {
        let Some(extension) = self.active_input_extension(command) else {
            return Ok(None);
        };
        let effects = crate::agent::command_effects_for_host(
            extension,
            &command.name,
            arguments,
            states.get(&command.extension_id),
            rpc,
            None,
            cancellation,
        )?;
        if effects.state.is_some() {
            return Err(Error::Config(
                "active input commands cannot update extension state".into(),
            )
            .into());
        }
        effects
            .actions
            .into_iter()
            .map(|action| match action {
                ExtensionCommandAction::SendUserMessage { message } => message.into_input(true),
                _ => Err(Error::Config(
                    "active input commands can only submit user messages".into(),
                )),
            })
            .collect::<crate::Result<_>>()
            .map(Some)
            .map_err(Into::into)
    }

    /// Resolve command collisions in extension registration order, as Pi does.
    pub fn registered_commands(&self) -> Vec<RegisteredCommand> {
        let mut commands = Vec::new();
        let mut counts = BTreeMap::new();
        for extension in &self.extensions {
            for name in extension.command_names() {
                *counts.entry(name.to_owned()).or_insert(0_usize) += 1;
                commands.push(RegisteredCommand {
                    extension_id: extension.id().into(),
                    name: name.into(),
                    invocation_name: String::new(),
                    description: extension.command_description(name).map(str::to_owned),
                    source_path: extension.command_source().map(std::path::Path::to_path_buf),
                    source_kind: if extension.command_source().is_some() {
                        ExtensionCommandSourceKind::File
                    } else if extension.source_is_builtin() {
                        ExtensionCommandSourceKind::Builtin
                    } else {
                        ExtensionCommandSourceKind::Inline
                    },
                });
            }
        }
        let mut seen = BTreeMap::new();
        let mut taken = BTreeSet::new();
        for command in &mut commands {
            let occurrence = seen.entry(command.name.clone()).or_insert(0_usize);
            *occurrence += 1;
            command.invocation_name = if counts[&command.name] > 1 {
                format!("{}:{}", command.name, occurrence)
            } else {
                command.name.clone()
            };
            let mut suffix = *occurrence;
            while taken.contains(&command.invocation_name) {
                suffix += 1;
                command.invocation_name = format!("{}:{suffix}", command.name);
            }
            taken.insert(command.invocation_name.clone());
        }
        commands
    }

    /// Return the package source information for an extension in this registry.
    pub fn command_source_info(&self, extension_id: &str) -> Option<ExtensionCommandSourceInfo> {
        let extension = self
            .extensions
            .iter()
            .find(|extension| extension.id() == extension_id)?;
        let origin = extension.command_package_origin()?;
        let path = extension.command_source()?.to_string_lossy().into_owned();
        Some(ExtensionCommandSourceInfo::Package {
            path,
            source: origin.source.clone(),
            scope: origin.scope,
        })
    }

    /// Attach the embedding application's optional interaction surface.
    pub fn set_ui(&mut self, ui: Arc<dyn crate::ExtensionUi>) {
        self.ui = Some(ui);
    }
    /// Compose enabled extensions in dependency order, preserving input order
    /// among extensions whose dependencies are already satisfied.
    pub fn compose(
        extensions: Vec<Arc<dyn Extension>>,
        disabled: &BTreeSet<String>,
    ) -> Result<Self> {
        Self::compose_with_mcp_declarations(extensions, disabled, true)
    }

    /// Compose extensions, with MCP declarations optional for hosts that disable transport.
    pub fn compose_with_mcp_declarations(
        extensions: Vec<Arc<dyn Extension>>,
        disabled: &BTreeSet<String>,
        mcp_enabled: bool,
    ) -> Result<Self> {
        let ids: BTreeSet<_> = extensions.iter().map(|extension| extension.id()).collect();
        if ids.len() != extensions.len() || ids.contains("") {
            return Err(Error::Config("invalid or duplicate extension ID".into()));
        }
        if disabled.iter().any(|id| !ids.contains(id.as_str())) {
            return Err(Error::Config("unknown disabled extension ID".into()));
        }
        let mut pending: Vec<_> = extensions
            .into_iter()
            .filter(|extension| !disabled.contains(extension.id()))
            .collect();
        let mut registry = Self {
            omit_mcp_declarations: !mcp_enabled,
            ..Self::default()
        };
        while !pending.is_empty() {
            let index = pending
                .iter()
                .position(|extension| {
                    extension.dependency_ids().iter().all(|dependency| {
                        registry
                            .extensions
                            .iter()
                            .any(|item| item.id() == *dependency)
                    })
                })
                .ok_or_else(|| {
                    Error::Config("extension dependencies are missing, disabled, or cyclic".into())
                })?;
            registry.register(pending.remove(index))?;
        }
        Ok(registry)
    }

    /// Restrict the advertised and executable tools while retaining extension hooks.
    pub fn retain_tools(&mut self, mut keep: impl FnMut(&ToolSpec) -> bool) {
        let snapshot = self.tool_snapshot();
        let removed = snapshot
            .values()
            .filter(|tool| !keep(&tool.spec))
            .map(|tool| tool.spec.name.clone())
            .collect::<Vec<_>>();
        if !removed.is_empty() {
            Arc::make_mut(&mut self.filtered_tool_names).extend(removed.iter().cloned());
            Arc::make_mut(&mut self.tools).edit(|tools| {
                for name in removed {
                    tools.remove(&name);
                }
            });
        }
    }

    /// Select model-facing tools while retaining callable tools for orchestration.
    pub fn set_active_tools(&mut self, names: impl IntoIterator<Item = String>) -> Result<()> {
        let names: BTreeSet<_> = names.into_iter().collect();
        if names.iter().any(|name| !self.has_tool(name)) {
            return Err(Error::Config("active tool is not registered".into()));
        }
        self.active = Some(names);
        self.dynamic_tool_advertisement = false;
        Ok(())
    }
    pub fn active_tool_specs(&self) -> Vec<ToolSpec> {
        self.tool_snapshot()
            .iter()
            .filter(|(name, tool)| self.tool_is_active(name, tool))
            .map(|(_, tool)| tool.spec.clone())
            .collect()
    }
    /// Registered declarations selected for model advertisement. These are
    /// requests to the provider, not evidence of the provider's decision.
    pub fn active_tool_declarations(&self) -> Vec<crate::ToolDeclaration> {
        self.tool_snapshot()
            .iter()
            .filter(|(name, tool)| self.tool_is_active(name, tool))
            .map(|(_, tool)| crate::ToolDeclaration {
                spec: tool.spec.clone(),
                constrained_sampling: tool.constrained_sampling.clone(),
            })
            .collect()
    }
    pub(crate) fn declarations_for_request(
        &self,
        request: &crate::ModelRequest,
    ) -> Vec<crate::ToolDeclaration> {
        request
            .tools
            .iter()
            .map(|spec| crate::ToolDeclaration {
                spec: spec.clone(),
                constrained_sampling: self
                    .tool(&spec.name)
                    .and_then(|tool| tool.constrained_sampling.clone()),
            })
            .collect()
    }
    pub fn tool_specs(&self) -> Vec<ToolSpec> {
        self.tool_snapshot()
            .values()
            .map(|tool| tool.spec.clone())
            .collect()
    }

    /// Names offered to nested tool calls, ordered by name. Inactive tools
    /// remain registered for orchestration. Host policies still apply at dispatch.
    pub fn callable_tool_names(&self) -> Vec<String> {
        self.tool_snapshot().keys().cloned().collect()
    }

    /// Output schemas declared for programmatic calls, keyed by registered name.
    /// Queries each tool just as the scheduler does when preparing a turn.
    pub fn script_output_schemas(&self) -> BTreeMap<String, Arc<Value>> {
        self.tool_snapshot()
            .iter()
            .filter_map(|(name, registered)| {
                registered
                    .tool
                    .script_output_schema()
                    .map(|schema| (name.clone(), schema))
            })
            .collect()
    }

    pub(crate) fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
        self.tool_snapshot()
            .iter()
            .filter_map(|(name, registered)| {
                registered
                    .tool
                    .script_tool_namespace()
                    .map(|namespace| (name.clone(), namespace))
            })
            .collect()
    }
    pub(crate) fn script_tool_original_names(&self) -> BTreeMap<String, String> {
        self.tool_snapshot()
            .iter()
            .filter_map(|(name, registered)| {
                registered
                    .tool
                    .script_tool_original_name()
                    .map(|original| (name.clone(), original))
            })
            .collect()
    }

    pub(crate) fn script_tool_pre_registration_names(&self) -> BTreeMap<String, String> {
        self.tool_snapshot()
            .iter()
            .filter_map(|(name, registered)| {
                registered
                    .tool
                    .script_pre_registration_name()
                    .map(|original| (name.clone(), original.to_owned()))
            })
            .collect()
    }

    /// Return each registered tool's owner and model-advertisement status.
    /// The result is ordered by tool name and includes inactive tools.
    pub fn registered_tool_info(&self) -> Vec<RegisteredToolInfo> {
        self.tool_snapshot()
            .iter()
            .map(|(name, tool)| self.tool_info(name, tool))
            .collect()
    }

    /// Look up a configured tool by its exact registered name, including inactive tools.
    pub fn registered_tool(&self, name: &str) -> Option<RegisteredToolInfo> {
        self.tool(name).map(|tool| self.tool_info(name, &tool))
    }

    fn tool_is_active(&self, name: &str, tool: &RegisteredTool) -> bool {
        tool.tool.is_model_declarable()
            && if let Some(select) = self
                .dynamic_tool_selection
                .as_ref()
                .filter(|_| tool.dynamic && self.dynamic_tool_advertisement)
            {
                select(&tool.spec) == Some(true)
            } else {
                self.active
                    .as_ref()
                    .is_none_or(|active| active.contains(name))
            }
    }

    /// Whether the registered implementation can reach other tools.
    pub fn tool_reaches_tools(&self, name: &str) -> bool {
        self.tool(name)
            .is_some_and(|tool| tool.tool.reaches_tools())
    }

    /// Whether the registered tool opts into namespace-by-namespace discovery.
    pub fn tool_resolves_pending_namespaces(&self, name: &str) -> bool {
        self.tool(name)
            .is_some_and(|tool| tool.tool.resolves_pending_tool_namespaces())
    }

    pub(crate) fn tool_is_model_declarable(&self, name: &str) -> bool {
        self.tool(name)
            .is_some_and(|tool| tool.tool.is_model_declarable())
    }

    fn withdrawn_script_mcp_tools(&self) -> BTreeSet<String> {
        self.refresher().map_or_else(BTreeSet::new, |refresher| {
            refresher.withdrawn_script_mcp_tools(self)
        })
    }

    pub(crate) fn script_mcp_tool_is_withdrawn(&self, name: &str) -> bool {
        name.starts_with("mcp__") && self.withdrawn_script_mcp_tools().contains(name)
    }

    pub(crate) fn missing_tool_error(
        &self,
        name: &str,
        advertised: &HashSet<String>,
        callable: &[ToolSpec],
        states: &ExtensionStates,
        request_tool_inputs: &BTreeMap<String, BTreeSet<String>>,
        observer: &mut crate::Observer<'_>,
    ) -> Option<String> {
        // Codemode can publish a catalog while the turn still holds its earlier snapshots.
        let withdrawn = self.withdrawn_script_mcp_tools();
        if withdrawn.contains(name) {
            return None;
        }

        let tools = self.tool_snapshot();
        let mut published = self
            .refresher()
            .map_or_else(PublishedScriptLoadout::default, |refresher| {
                refresher.published_script_loadout(self)
            });
        published
            .tools
            .retain(|name, _| !tools.contains_key(name) && !withdrawn.contains(name));
        published
            .searchable
            .retain(|name| published.tools.contains_key(name));
        let mut projected: Vec<_> = tools
            .iter()
            .filter(|(name, tool)| !withdrawn.contains(*name) && self.tool_is_active(name, tool))
            .map(|(_, tool)| tool.spec.clone())
            .chain(
                published
                    .tools
                    .values()
                    .filter(|tool| tool.model_selected)
                    .map(|tool| tool.spec.clone()),
            )
            .collect();
        if !published.tools.is_empty() {
            projected.sort_by(|left, right| left.name.cmp(&right.name));
        }
        for extension in &self.extensions {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                extension.update_tool_declarations_with_publications(
                    &mut projected,
                    states.get(extension.id()),
                    request_tool_inputs.get(extension.id()),
                    &published,
                )
            }));
            match result {
                Ok(result) => result.ok()?,
                Err(payload) => {
                    let message = payload
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| payload.downcast_ref::<&str>().copied())
                        .unwrap_or("tool declaration projection panicked");
                    observer(crate::Notification::ExtensionLifecycleError {
                        extension: extension.id(),
                        event: "update_tool_declarations_with_request_inputs",
                        message,
                    });
                    return None;
                }
            }
        }
        // Keep declarations added to the actual request by SDK request hooks.
        // Request-level removals do not change the committed tool selection.
        let declared = projected
            .into_iter()
            .map(|spec| spec.name)
            .chain(advertised.iter().cloned())
            .filter(|name| !withdrawn.contains(name))
            .filter(|name| {
                tools
                    .get(name)
                    .is_some_and(|tool| tool.tool.is_model_declarable())
                    || published
                        .tools
                        .get(name)
                        .is_some_and(|tool| tool.model_declarable)
            })
            .collect();
        let live_callable;
        let callable = if withdrawn.is_empty() && published.tools.is_empty() {
            callable
        } else {
            live_callable = callable
                .iter()
                .filter(|tool| !withdrawn.contains(&tool.name))
                .chain(published.tools.values().map(|tool| &tool.spec))
                .cloned()
                .collect::<Vec<_>>();
            live_callable.as_slice()
        };
        let loadout = ToolLoadout {
            declared: &declared,
            callable,
        };
        tools
            .iter()
            .filter(|(name, _)| declared.contains(*name))
            .find_map(|(_, tool)| {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    tool.tool.direct_call_error(name, &loadout)
                })) {
                    Ok(advice) => advice,
                    Err(payload) => {
                        let message = payload
                            .downcast_ref::<String>()
                            .map(String::as_str)
                            .or_else(|| payload.downcast_ref::<&str>().copied())
                            .unwrap_or("tool diagnostic callback panicked");
                        observer(crate::Notification::ExtensionLifecycleError {
                            extension: &tool.owner,
                            event: "direct_call_error",
                            message,
                        });
                        None
                    }
                }
            })
    }

    fn tool_info(&self, name: &str, tool: &RegisteredTool) -> RegisteredToolInfo {
        let source = self
            .extensions
            .iter()
            .find(|extension| extension.id() == tool.owner)
            .and_then(|extension| extension.command_source())
            .map(std::path::Path::to_path_buf);
        RegisteredToolInfo {
            spec: tool.spec.clone(),
            extension_id: tool.owner.clone(),
            extension_source_path: source,
            active: self.tool_is_active(name, tool),
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        let mut failure = None;
        for extension in self.extensions.iter().rev() {
            if let Err(error) = hook(extension.as_ref(), extension.shutdown().await) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub fn has_tool(&self, name: &str) -> bool {
        self.tool_snapshot().contains_key(name)
    }

    pub fn is_read_only(&self) -> bool {
        self.tool_snapshot()
            .values()
            .all(|tool| tool.tool.execution() == ToolExecution::ParallelRead)
    }

    /// Build a child tool profile with the same policy hooks and only
    /// explicitly allowed tools attested to be read-only by the host.
    pub fn read_only_subset(&self, names: &BTreeSet<String>) -> Result<Self> {
        let mut tools = BTreeMap::new();
        for name in names {
            let tool = self
                .tool(name)
                .filter(|tool| tool.tool.execution() == ToolExecution::ParallelRead)
                .ok_or_else(|| {
                    Error::Config("review requested a tool outside the read-only profile".into())
                })?;
            tools.insert(name.clone(), tool);
        }
        Ok(Self {
            extensions: self.extensions.clone(),
            tools: Arc::new(RegisteredTools::from(tools)),
            dynamic_tool_selection: None,
            dynamic_tool_advertisement: false,
            disable_dynamic_tools: true,
            filtered_tool_names: self.filtered_tool_names.clone(),
            prompt_tool_revision: 0,
            active: None,
            ui: self.ui.clone(),
            refresher: None,
            omit_default_tool_timeout: self.omit_default_tool_timeout,
            mcp_servers: Arc::new(self.mcp_servers.copy_registrations()),
            omit_mcp_declarations: self.omit_mcp_declarations,
            publish_tool_attempts: self.publish_tool_attempts,
            authorized_tool_preview: self.authorized_tool_preview.clone(),
            branch_models: self.branch_models.clone(),
            virtual_models: self.virtual_models.clone(),
            extension_providers: self.extension_providers.clone(),
            branch_reservations: self.branch_reservations.clone(),
            classifier: None,
            host_system_prompt: None,
        })
    }

    /// Whether this snapshot contains the same registered extension instance.
    pub fn contains_extension_instance(&self, extension: &Arc<dyn Extension>) -> bool {
        self.extensions
            .iter()
            .any(|registered| Arc::ptr_eq(registered, extension))
    }

    /// Remove an extension and its tools after checking dependent extensions.
    /// The caller owns shutdown of the removed extension's resources.
    pub fn try_unregister(&mut self, id: &str) -> Result<bool> {
        let Some(index) = self
            .extensions
            .iter()
            .position(|extension| extension.id() == id)
        else {
            return Ok(false);
        };
        if let Some(dependent) = self
            .extensions
            .iter()
            .find(|extension| extension.dependency_ids().contains(&id))
        {
            return Err(Error::Config(format!(
                "extension {id:?} is required by {:?}",
                dependent.id()
            )));
        }
        self.extensions.remove(index);
        self.virtual_models.remove(id);
        self.extension_providers.remove(id);
        self.remove_owned_tools(id);
        self.prune_active_tools();
        if self
            .registered_mcp_servers()
            .iter()
            .any(|server| server.extension_id == id)
        {
            let mut runtime = self.mcp_servers.copy_registrations();
            runtime.registrations_mut().remove_owner(id);
            self.mcp_servers = Arc::new(runtime);
        }
        Ok(true)
    }

    /// Replace one registered extension atomically, retaining its hook order and UI.
    /// Returns false when the extension is not enabled in this registry.
    pub fn replace(&mut self, extension: Arc<dyn Extension>) -> Result<bool> {
        let Some(index) = self
            .extensions
            .iter()
            .position(|item| item.id() == extension.id())
        else {
            return Ok(false);
        };
        let mut candidate = self.clone();
        candidate.extensions.remove(index);
        candidate.virtual_models.remove(extension.id());
        candidate.extension_providers.remove(extension.id());
        if candidate
            .registered_mcp_servers()
            .iter()
            .any(|server| server.extension_id == extension.id())
        {
            let mut runtime = candidate.mcp_servers.copy_registrations();
            runtime.registrations_mut().remove_owner(extension.id());
            candidate.mcp_servers = Arc::new(runtime);
        }
        candidate.remove_owned_tools(extension.id());
        candidate.register(extension)?;
        let replacement = candidate.extensions.pop().expect("registered extension");
        candidate.extensions.insert(index, replacement);
        candidate.prune_active_tools();
        *self = candidate;
        Ok(true)
    }

    /// Remove an extension and its declarations. The caller owns its shutdown.
    pub fn unregister(&mut self, id: &str) {
        self.extensions.retain(|extension| extension.id() != id);
        self.virtual_models.remove(id);
        self.extension_providers.remove(id);
        self.remove_owned_tools(id);
        self.prune_active_tools();
    }

    pub fn register(&mut self, extension: Arc<dyn Extension>) -> Result<()> {
        self.register_inner(extension, false)
    }

    // The session owns the journal guard, and registration only appends an
    // extension, so the existing callback cursor still indexes the same hooks.
    pub(crate) fn register_session_extension(
        &mut self,
        extension: Arc<dyn Extension>,
    ) -> Result<()> {
        self.register_inner(extension, true)
    }

    fn register_inner(
        &mut self,
        extension: Arc<dyn Extension>,
        preserve_mcp_delivery: bool,
    ) -> Result<()> {
        let id = extension.id();
        if id.is_empty() || self.extensions.iter().any(|item| item.id() == id) {
            return Err(Error::Config(format!(
                "invalid or duplicate extension ID {id:?}"
            )));
        }
        if extension
            .dependency_ids()
            .iter()
            .any(|dependency| !self.extensions.iter().any(|item| item.id() == *dependency))
        {
            return Err(Error::Config(format!(
                "extension {id:?} has an unavailable dependency"
            )));
        }
        let command_names = extension.command_names();
        let commands: BTreeSet<_> = command_names.iter().copied().collect();
        if commands.contains("") || commands.len() != command_names.len() {
            return Err(Error::Config(format!(
                "extension {id:?} has invalid or duplicate commands"
            )));
        }
        let current = self.tool_snapshot();
        let mut tools = BTreeMap::new();
        for tool in extension.tools() {
            let registered = RegisteredTool::new(id, tool, false)?;
            let name = &registered.spec.name;
            if current.contains_key(name) || tools.contains_key(name) {
                return Err(Error::Config(format!(
                    "invalid or duplicate tool name {name:?}"
                )));
            }
            tools.insert(name.clone(), Arc::new(registered));
        }
        let mut virtual_models = self.virtual_models.clone();
        for model in extension.virtual_models() {
            virtual_models.register(id, model)?;
        }
        let mut extension_providers = self.extension_providers.clone();
        for provider in extension.providers() {
            extension_providers.register(id, provider)?;
        }
        if !self.omit_mcp_declarations {
            let servers = extension.mcp_server_declarations();
            if !servers.is_empty() {
                let mut runtime = self
                    .mcp_servers
                    .copy_registrations_with_delivery(preserve_mcp_delivery);
                Self::insert_mcp_declarations(
                    runtime.registrations_mut(),
                    extension.as_ref(),
                    servers,
                )?;
                self.mcp_servers = Arc::new(runtime);
            }
        }
        if !tools.is_empty() {
            Arc::make_mut(&mut self.tools).edit(|current| current.extend(tools));
        }
        self.virtual_models = virtual_models;
        self.extension_providers = extension_providers;
        self.extensions.push(extension);
        Ok(())
    }

    /// Custom model providers registered by extensions in this registry.
    pub fn extension_providers(&self) -> impl Iterator<Item = &Arc<dyn crate::ExtensionProvider>> {
        self.extension_providers.list()
    }

    /// Look up a custom model provider registered by an extension.
    pub fn extension_provider(&self, id: &str) -> Option<&Arc<dyn crate::ExtensionProvider>> {
        self.extension_providers.get(id)
    }
}

pub(crate) async fn prepare_input(
    extensions: &[Arc<dyn Extension>],
    event: InputEvent,
    states: &ExtensionStates,
) -> Result<Option<InputEvent>> {
    prepare_input_inner(extensions, event, states, None, None).await
}

pub(crate) async fn prepare_input_with_host(
    extensions: &[Arc<dyn Extension>],
    event: InputEvent,
    states: &ExtensionStates,
    host: Arc<dyn ToolHost>,
) -> Result<Option<InputEvent>> {
    prepare_input_inner(extensions, event, states, Some(host), None).await
}

pub(crate) async fn prepare_input_with_host_scoped(
    extensions: &[Arc<dyn Extension>],
    event: InputEvent,
    states: &ExtensionStates,
    host: Arc<dyn ToolHost>,
    parent: &CancellationToken,
) -> Result<Option<InputEvent>> {
    prepare_input_inner(extensions, event, states, Some(host), Some(parent)).await
}

async fn prepare_input_inner(
    extensions: &[Arc<dyn Extension>],
    mut event: InputEvent,
    states: &ExtensionStates,
    host: Option<Arc<dyn ToolHost>>,
    parent: Option<&CancellationToken>,
) -> Result<Option<InputEvent>> {
    for extension in extensions
        .iter()
        .filter(|extension| extension.handles_input())
    {
        let owner = host.as_ref().and_then(|host| host.callback_scope_owner());
        let response = crate::sdk::scope_extension_callback(owner, async {
            match &host {
                Some(host) => {
                    let lifetime =
                        parent.map_or_else(CancellationToken::new, CancellationToken::child_token);
                    let _revoke = lifetime.clone().drop_guard();
                    let scoped = host
                        .with_callback_lifetime(lifetime)
                        .unwrap_or_else(|| host.clone());
                    extension
                        .input_with_host(
                            &event,
                            states.get(extension.id()),
                            crate::sdk::scope_callback_host(scoped),
                        )
                        .await
                }
                None => extension.input(&event, states.get(extension.id())).await,
            }
        })
        .await;
        let action = match response {
            Ok(action) => action,
            Err(error) => {
                eprintln!("Extension {} (input): {error}", extension.id());
                continue;
            }
        };
        match action {
            InputAction::Continue => {}
            InputAction::Handled => return Ok(None),
            InputAction::Transform { text, images } => {
                event.text = text;
                if let Some(images) = images {
                    for image in &images {
                        image.validate()?;
                    }
                    event.images = images;
                }
            }
        }
    }
    Ok(Some(event))
}

pub(crate) fn hook<T>(extension: &dyn Extension, result: ExtensionResult<T>) -> Result<T> {
    result.map_err(|message| Error::Extension {
        id: extension.id().into(),
        message,
    })
}

#[cfg(test)]
mod replacement_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compaction_details_preserve_missing_and_explicit_null() {
        for details in [None, Some(Value::Null), Some(json!({"origin":"extension"}))] {
            let mut wire =
                json!({"summary":"summary","firstKeptEntry":1,"tokensBefore":2,"usage":null});
            if let Some(value) = &details {
                wire["details"] = value.clone();
            }
            let decoded: ExtensionCompaction = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(decoded.details, details);
            let encoded = serde_json::to_value(decoded).unwrap();
            assert_eq!(encoded.get("details"), wire.get("details"));
        }
    }

    struct InputHook(&'static str);

    #[async_trait::async_trait]
    impl Extension for InputHook {
        fn id(&self) -> &str {
            self.0
        }
        fn handles_input(&self) -> bool {
            true
        }
        async fn input(
            &self,
            event: &InputEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<InputAction> {
            match self.0 {
                "first" => Ok(InputAction::Transform {
                    text: format!("{} first", event.text),
                    images: None,
                }),
                "failure" => Err("input hook failed".into()),
                "last" => Ok(InputAction::Transform {
                    text: format!("{} last", event.text),
                    images: None,
                }),
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn input_hook_failure_preserves_prior_transform_and_runs_later_hooks() {
        let mut registry = Registry::default();
        for id in ["first", "failure", "last"] {
            registry.register(Arc::new(InputHook(id))).unwrap();
        }
        let event = InputEvent {
            text: "hello".into(),
            images: vec![],
            source: InputSource::Rpc,
            streaming_behavior: None,
        };
        let result = registry
            .prepare_input(event, &ExtensionStates::new())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.text, "hello first last");
        assert_eq!(result.source, InputSource::Rpc);
    }

    #[test]
    fn custom_entry_distinguishes_missing_data_from_json_null() {
        let missing: CustomEntry = serde_json::from_value(json!({"customType":"x"})).unwrap();
        let null: CustomEntry =
            serde_json::from_value(json!({"customType":"x", "data":null})).unwrap();
        assert!(missing.data.is_none());
        assert_eq!(null.data, Some(Value::Null));
        assert!(serde_json::to_value(missing).unwrap().get("data").is_none());
        assert_eq!(serde_json::to_value(&null).unwrap()["data"], Value::Null);
        let event = crate::Event::CustomEntry { entry: null };
        let decoded: crate::Event =
            serde_json::from_slice(&serde_json::to_vec(&event).unwrap()).unwrap();
        assert!(
            matches!(decoded, crate::Event::CustomEntry { entry } if entry.data == Some(Value::Null))
        );
    }

    struct BashHook(&'static str, Option<&'static str>);

    struct BashOperationsHook;
    #[async_trait::async_trait]
    impl Extension for BashOperationsHook {
        fn id(&self) -> &str {
            "operations"
        }
        fn handles_user_bash_operations(&self) -> bool {
            true
        }
        async fn user_bash_operations(
            &self,
            event: &UserBashEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<bool> {
            Ok(event.command == "echo hello")
        }
    }

    #[tokio::test]
    async fn user_bash_operations_and_results_follow_registration_order() {
        let mut registry = Registry::default();
        registry.register(Arc::new(BashHook("pass", None))).unwrap();
        registry.register(Arc::new(BashOperationsHook)).unwrap();
        registry
            .register(Arc::new(BashHook("later", Some("wrong"))))
            .unwrap();
        let event = UserBashEvent {
            command: "echo hello".into(),
            exclude_from_context: true,
            cwd: ".".into(),
        };
        let choice = registry
            .prepare_user_bash(&event, &ExtensionStates::new(), &CancellationToken::new())
            .await
            .unwrap();
        assert!(
            matches!(choice, Some(UserBashReplacement::Operations { extension, .. }) if extension.id() == "operations")
        );
    }
    #[async_trait::async_trait]
    impl Extension for BashHook {
        fn id(&self) -> &str {
            self.0
        }
        fn handles_user_bash(&self) -> bool {
            true
        }
        async fn user_bash(
            &self,
            event: &UserBashEvent,
            state: Option<&ExtensionState>,
        ) -> ExtensionResult<Option<UserBashResult>> {
            assert_eq!(event.command, "echo hello");
            assert!(event.exclude_from_context);
            if self.0 == "winner" {
                assert_eq!(state.unwrap().data["value"], 42);
            }
            Ok(self.1.map(|output| UserBashResult {
                output: output.into(),
                exit_code: Some(7),
                ..Default::default()
            }))
        }
    }

    #[tokio::test]
    async fn user_bash_hooks_use_first_result_and_receive_state_and_cancellation() {
        let mut registry = Registry::default();
        registry.register(Arc::new(BashHook("pass", None))).unwrap();
        registry
            .register(Arc::new(BashHook("winner", Some("replaced"))))
            .unwrap();
        registry
            .register(Arc::new(BashHook("later", Some("wrong"))))
            .unwrap();
        let event = UserBashEvent {
            command: "echo hello".into(),
            exclude_from_context: true,
            cwd: ".".into(),
        };
        let states = ExtensionStates::from([(
            "winner".into(),
            ExtensionState {
                version: 1,
                data: json!({"value":42}),
            },
        )]);
        let cancel = CancellationToken::new();
        let result = registry
            .user_bash(&event, &states, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.output, "replaced");
        assert_eq!(result.exit_code, Some(7));
        cancel.cancel();
        assert!(matches!(
            registry.user_bash(&event, &states, &cancel).await,
            Err(Error::Cancelled)
        ));
    }

    struct ResourceHook(&'static str, bool);
    #[async_trait::async_trait]
    impl Extension for ResourceHook {
        fn id(&self) -> &str {
            self.0
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources(
            &self,
            event: &ResourceDiscoveryEvent,
            state: Option<&ExtensionState>,
        ) -> ExtensionResult<DiscoveredResources> {
            assert_eq!(event.reason, ResourceDiscoveryReason::Reload);
            if self.1 {
                return Err("fixture failure".into());
            }
            assert_eq!(state.unwrap().data["enabled"], true);
            Ok(DiscoveredResources {
                prompt_paths: vec!["relative.md".into()],
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn resource_discovery_passes_state_and_continues_after_handler_failure() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ResourceHook("broken", true)))
            .unwrap();
        registry
            .register(Arc::new(ResourceHook("working", false)))
            .unwrap();
        let states = [(
            "working".into(),
            ExtensionState {
                version: 1,
                data: json!({"enabled": true}),
            },
        )]
        .into();
        let mut failures = Vec::new();
        let result = registry
            .discover_resources(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Reload,
                },
                &states,
                std::time::Duration::from_secs(1),
                |id, error| failures.push((id.to_owned(), error.to_owned())),
            )
            .await;
        assert_eq!(failures, [("broken".into(), "fixture failure".into())]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].extension_id, "working");
        assert_eq!(
            result[0].resources.prompt_paths,
            [std::path::PathBuf::from("relative.md")]
        );
    }

    struct ResourceMessageHook;
    #[async_trait::async_trait]
    impl Extension for ResourceMessageHook {
        fn id(&self) -> &str {
            "resource-message"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            host.send_message(
                CustomMessage {
                    custom_type: "resource".into(),
                    content: crate::ContextContent::Text("discovery".into()),
                    display: false,
                    details: Some(json!({"id":1})),
                },
                CustomMessageDelivery::TriggerTurn,
            )
            .await?;
            Ok(DiscoveredResources {
                prompt_paths: vec!["fixture.md".into()],
                ..Default::default()
            })
        }
    }

    struct ResourceEntryHook;
    #[async_trait::async_trait]
    impl Extension for ResourceEntryHook {
        fn id(&self) -> &str {
            "resource-entry"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            assert!(host.supports_custom_entries());
            host.append_entry(CustomEntry {
                custom_type: "index".into(),
                data: Some(json!({"count": 2})),
            })
            .await?;
            host.append_entry(CustomEntry {
                custom_type: "x".repeat(8 * 1024 * 1024),
                data: None,
            })
            .await
            .unwrap_err();
            host.send_message(
                CustomMessage {
                    custom_type: "context".into(),
                    content: crate::ContextContent::Text("hello".into()),
                    display: false,
                    details: None,
                },
                CustomMessageDelivery::AfterTurn,
            )
            .await?;
            Ok(DiscoveredResources::default())
        }
    }

    struct ResourceReadEntryHook;
    #[async_trait::async_trait]
    impl Extension for ResourceReadEntryHook {
        fn id(&self) -> &str {
            "resource-read"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            assert!(host.supports_custom_entry_read());
            let previous = host.custom_entries(Some("index")).await?;
            assert_eq!(previous.len(), 1);
            assert_eq!(previous[0].entry.data, Some(json!({"value":"keep"})));
            host.append_entry(CustomEntry {
                custom_type: "index".into(),
                data: Some(Value::Null),
            })
            .await?;
            let updated = host.custom_entries(Some("index")).await?;
            assert_eq!(updated.len(), 2);
            assert!(updated[0].id < updated[1].id);
            assert_eq!(updated[1].entry.data, Some(Value::Null));
            Ok(DiscoveredResources::default())
        }
    }

    struct TransitionEntryHook;
    #[async_trait::async_trait]
    impl Extension for TransitionEntryHook {
        fn id(&self) -> &str {
            "transition-entry"
        }
        fn handles_session_transitions(&self) -> bool {
            true
        }
        async fn before_session_transition_with_host(
            &self,
            _: &crate::BeforeSessionTransition,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<bool> {
            let before = host.custom_entries(Some("transition")).await?;
            assert_eq!(before.len(), 1);
            host.append_entry(CustomEntry {
                custom_type: "transition".into(),
                data: Some(Value::Null),
            })
            .await?;
            let after = host.custom_entries(Some("transition")).await?;
            assert_eq!(after.len(), 2);
            assert_eq!(after[1].entry.data, Some(Value::Null));
            Ok(true)
        }
    }

    #[tokio::test]
    async fn session_transition_callback_reads_and_appends_before_veto() {
        let mut registry = Registry::default();
        registry.register(Arc::new(TransitionEntryHook)).unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        session
            .append_custom_entry(CustomEntry {
                custom_type: "transition".into(),
                data: None,
            })
            .unwrap();
        let mut committed = 0;
        let cancelled = registry
            .session_transition_cancelled_in_session(
                &crate::BeforeSessionTransition::Fork {
                    entry_id: session.head(),
                    position: crate::ForkPosition::At,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |event| {
                    if matches!(event, crate::Notification::Committed(_)) {
                        committed += 1;
                    }
                },
            )
            .await
            .unwrap();
        assert!(cancelled);
        assert_eq!(committed, 1);
        let entries = branch_custom_entries(&mut session, Some("transition"))
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].entry.data, Some(Value::Null));
    }

    struct TransitionLateProducer {
        release: Arc<tokio::sync::Notify>,
        done: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
    }
    #[async_trait::async_trait]
    impl Extension for TransitionLateProducer {
        fn id(&self) -> &str {
            "transition-late-producer"
        }
        fn handles_session_transitions(&self) -> bool {
            true
        }
        async fn before_session_transition_with_host(
            &self,
            _: &crate::BeforeSessionTransition,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<bool> {
            let release = self.release.clone();
            let done = self.done.lock().unwrap().take().unwrap();
            tokio::spawn(async move {
                release.notified().await;
                let result = host
                    .append_entry(CustomEntry {
                        custom_type: "late".into(),
                        data: None,
                    })
                    .await;
                let _ = done.send(result.is_err());
            });
            Ok(false)
        }
    }
    struct TransitionRelease {
        release: Arc<tokio::sync::Notify>,
        done: tokio::sync::Mutex<Option<tokio::sync::oneshot::Receiver<bool>>>,
    }
    #[async_trait::async_trait]
    impl Extension for TransitionRelease {
        fn id(&self) -> &str {
            "transition-release"
        }
        fn handles_session_transitions(&self) -> bool {
            true
        }
        async fn before_session_transition_with_host(
            &self,
            _: &crate::BeforeSessionTransition,
            _: Option<&ExtensionState>,
            _: Arc<dyn ToolHost>,
        ) -> ExtensionResult<bool> {
            self.release.notify_one();
            let done = self.done.lock().await.take().unwrap();
            assert!(done.await.unwrap());
            Ok(true)
        }
    }

    #[tokio::test]
    async fn transition_callback_closes_entry_scope_before_next_extension() {
        let release = Arc::new(tokio::sync::Notify::new());
        let (done, received) = tokio::sync::oneshot::channel();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(TransitionLateProducer {
                release: release.clone(),
                done: std::sync::Mutex::new(Some(done)),
            }))
            .unwrap();
        registry
            .register(Arc::new(TransitionRelease {
                release,
                done: tokio::sync::Mutex::new(Some(received)),
            }))
            .unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        let event = crate::BeforeSessionTransition::Fork {
            entry_id: session.head(),
            position: crate::ForkPosition::At,
        };
        assert!(
            registry
                .session_transition_cancelled_in_session(
                    &event,
                    &mut session,
                    std::time::Duration::from_secs(2),
                    &mut |_| {}
                )
                .await
                .unwrap()
        );
        assert!(
            branch_custom_entries(&mut session, Some("late"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn resource_discovery_reads_active_branch_custom_entries() {
        let mut registry = Registry::default();
        registry.register(Arc::new(ResourceReadEntryHook)).unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        session
            .append_custom_entry(CustomEntry {
                custom_type: "index".into(),
                data: Some(json!({"value":"keep"})),
            })
            .unwrap();
        session
            .append_custom_entry(CustomEntry {
                custom_type: "other".into(),
                data: None,
            })
            .unwrap();
        let branch_head = session.head();
        session
            .append_custom_entry(CustomEntry {
                custom_type: "index".into(),
                data: Some(json!({"value":"abandoned"})),
            })
            .unwrap();
        session.checkout(branch_head).unwrap();
        registry
            .discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |_| {},
                |id, error| panic!("{id}: {error}"),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn custom_entry_scan_yields_while_skipping_nonmatching_records() {
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        for _ in 0..300 {
            session
                .append(crate::Event::CustomEntry {
                    entry: CustomEntry {
                        custom_type: "other".into(),
                        data: None,
                    },
                })
                .unwrap();
        }
        let mut scan = Box::pin(branch_custom_entries(&mut session, Some("missing")));
        std::future::poll_fn(|cx| {
            assert!(
                scan.as_mut().poll(cx).is_pending(),
                "a long scan must yield"
            );
            std::task::Poll::Ready(())
        })
        .await;
        let past = platform_time::Instant::now() - std::time::Duration::from_secs(1);
        assert!(platform_time::timeout_at(past, scan).await.is_err());
        assert!(
            branch_custom_entries(&mut session, Some("missing"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn custom_entry_scan_future_is_send() {
        fn assert_send<T: Send>(_: T) {}
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        assert_send(branch_custom_entries(&mut session, None));
    }

    #[tokio::test]
    async fn custom_entry_scan_enforces_response_limit_without_truncating() {
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        for _ in 0..2 {
            session
                .append_custom_entry(CustomEntry {
                    custom_type: "large".into(),
                    data: Some(Value::String("x".repeat(4 * 1024 * 1024))),
                })
                .unwrap();
        }
        assert!(
            branch_custom_entries(&mut session, Some("large"))
                .await
                .unwrap_err()
                .contains("8 MiB")
        );
        assert!(
            branch_custom_entries(&mut session, Some("other"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn custom_entry_scan_accepts_exact_response_limit() {
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        let id = session.head() + 1;
        let empty = CustomEntryRecord {
            id,
            entry: CustomEntry {
                custom_type: "boundary".into(),
                data: Some(Value::String(String::new())),
            },
        };
        let overhead = serde_json::to_vec(&vec![empty]).unwrap().len();
        session
            .append_custom_entry(CustomEntry {
                custom_type: "boundary".into(),
                data: Some(Value::String("x".repeat(8 * 1024 * 1024 - overhead))),
            })
            .unwrap();
        let entries = branch_custom_entries(&mut session, Some("boundary"))
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&entries).unwrap().len(), 8 * 1024 * 1024);
    }

    #[tokio::test]
    async fn resource_discovery_persists_custom_entries_before_acknowledgement() {
        let mut registry = Registry::default();
        registry.register(Arc::new(ResourceEntryHook)).unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        let mut committed = Vec::new();
        registry
            .discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |event| {
                    if let crate::Notification::Committed(record) = event {
                        committed.push(record.event.clone());
                    }
                },
                |id, error| panic!("{id}: {error}"),
            )
            .await
            .unwrap();
        assert!(
            matches!(&committed[..], [crate::Event::CustomEntry { entry }, crate::Event::CustomMessage { .. }] if entry.custom_type == "index")
        );
        let restored = crate::Session::from_records(session.records().to_vec()).unwrap();
        assert!(restored.branch().iter().any(|record| matches!(&record.event, crate::Event::CustomEntry { entry } if entry.data == Some(json!({"count":2})))));
        let context =
            crate::journal::conversation_entries(&restored.branch(), restored.operations());
        assert!(
            matches!(&context[..], [(_, crate::Message::User { content })] if content == "hello")
        );
    }

    struct ResourceRejectHook;
    #[async_trait::async_trait]
    impl Extension for ResourceRejectHook {
        fn id(&self) -> &str {
            "resource-reject"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            let error = host
                .append_entry(CustomEntry {
                    custom_type: "index".into(),
                    data: None,
                })
                .await
                .unwrap_err();
            assert!(!error.is_empty());
            Ok(DiscoveredResources {
                prompt_paths: vec!["still-available.md".into()],
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn resource_discovery_can_handle_entry_rejection_while_operation_is_unsettled() {
        let mut registry = Registry::default();
        registry.register(Arc::new(ResourceRejectHook)).unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        let operation_id = uuid::Uuid::new_v4();
        session
            .append(crate::Event::Assistant {
                content: String::new(),
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: crate::ToolCall {
                        id: "call".into(),
                        name: "tool".into(),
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
        let before = session.records().len();
        let resources = registry
            .discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |_| {},
                |id, error| panic!("{id}: {error}"),
            )
            .await
            .unwrap();
        assert_eq!(
            resources[0].resources.prompt_paths,
            [std::path::PathBuf::from("still-available.md")]
        );
        assert_eq!(session.records().len(), before);
    }

    #[tokio::test]
    async fn resource_discovery_propagates_custom_entry_store_failure() {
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
        let mut session =
            crate::Session::with_store(FailingStore(crate::MemoryStore::default())).unwrap();
        let mut registry = Registry::default();
        registry.register(Arc::new(ResourceEntryHook)).unwrap();
        let result = registry
            .discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |_| {},
                |_, _| {},
            )
            .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("fixture write failed")
        );
        assert!(
            session
                .append_custom_entry(CustomEntry {
                    custom_type: "later".into(),
                    data: None
                })
                .is_err()
        );
    }

    struct ResourceBackgroundEntryHook(std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>);
    #[async_trait::async_trait]
    impl Extension for ResourceBackgroundEntryHook {
        fn id(&self) -> &str {
            "resource-background"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            let done = self.0.lock().unwrap().take().unwrap();
            let (started, ready) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let _ = started.send(());
                while host
                    .append_entry(CustomEntry {
                        custom_type: "background".into(),
                        data: None,
                    })
                    .await
                    .is_ok()
                {}
                let _ = done.send(());
            });
            ready.await.map_err(|error| error.to_string())?;
            Ok(DiscoveredResources::default())
        }
    }

    #[tokio::test]
    async fn resource_discovery_closes_background_entry_requests_after_callback() {
        let (done, stopped) = tokio::sync::oneshot::channel();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ResourceBackgroundEntryHook(
                std::sync::Mutex::new(Some(done)),
            )))
            .unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        platform_time::timeout(
            std::time::Duration::from_secs(2),
            registry.discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(1),
                &mut |_| {},
                |id, error| panic!("{id}: {error}"),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        platform_time::timeout(std::time::Duration::from_secs(1), stopped)
            .await
            .unwrap()
            .unwrap();
    }

    struct ResourceCancelledEntryHook;
    #[async_trait::async_trait]
    impl Extension for ResourceCancelledEntryHook {
        fn id(&self) -> &str {
            "resource-cancelled"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            let mut entry = Box::pin(host.append_entry(CustomEntry {
                custom_type: "cancelled".into(),
                data: None,
            }));
            std::future::poll_fn(|cx| {
                assert!(entry.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            drop(entry);
            host.send_message(
                CustomMessage {
                    custom_type: "continued".into(),
                    content: crate::ContextContent::Text("ok".into()),
                    display: false,
                    details: None,
                },
                CustomMessageDelivery::AfterTurn,
            )
            .await?;
            Ok(DiscoveredResources::default())
        }
    }

    #[tokio::test]
    async fn resource_discovery_discards_cancelled_queued_entries() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ResourceCancelledEntryHook))
            .unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        registry
            .discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |_| {},
                |id, error| panic!("{id}: {error}"),
            )
            .await
            .unwrap();
        assert!(!session.records().iter().any(|record| matches!(&record.event, crate::Event::CustomEntry { entry } if entry.custom_type == "cancelled")));
        assert!(session.records().iter().any(|record| matches!(&record.event, crate::Event::CustomMessage { message } if message.custom_type == "continued")));
    }

    struct ResourceFairnessHook;
    #[async_trait::async_trait]
    impl Extension for ResourceFairnessHook {
        fn id(&self) -> &str {
            "resource-fair"
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn discover_resources_with_host(
            &self,
            _: &ResourceDiscoveryEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> ExtensionResult<DiscoveredResources> {
            for _ in 0..48 {
                let host = host.clone();
                tokio::spawn(async move {
                    while host
                        .append_entry(CustomEntry {
                            custom_type: "producer".into(),
                            data: None,
                        })
                        .await
                        .is_ok()
                    {}
                });
            }
            tokio::task::yield_now().await;
            host.send_message(
                CustomMessage {
                    custom_type: "fair".into(),
                    content: crate::ContextContent::Text("ok".into()),
                    display: false,
                    details: None,
                },
                CustomMessageDelivery::AfterTurn,
            )
            .await?;
            Ok(DiscoveredResources::default())
        }
    }

    #[tokio::test]
    async fn resource_discovery_services_messages_amid_entry_producers() {
        let mut registry = Registry::default();
        registry.register(Arc::new(ResourceFairnessHook)).unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        registry
            .discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(2),
                &mut |_| {},
                |id, error| panic!("{id}: {error}"),
            )
            .await
            .unwrap();
        assert!(session.records().iter().any(|record| matches!(&record.event, crate::Event::CustomMessage { message } if message.custom_type == "fair")));
    }
    #[tokio::test]
    async fn resource_discovery_journals_trigger_before_acknowledging_callback() {
        let mut registry = Registry::default();
        registry.register(Arc::new(ResourceMessageHook)).unwrap();
        let mut session = crate::Session::with_store(crate::MemoryStore::default()).unwrap();
        let result = platform_time::timeout(
            std::time::Duration::from_secs(2),
            registry.discover_resources_in_session(
                &ResourceDiscoveryEvent {
                    cwd: "/workspace".into(),
                    reason: ResourceDiscoveryReason::Startup,
                },
                &mut session,
                std::time::Duration::from_secs(1),
                &mut |_| {},
                |_, _| {},
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            result[0].resources.prompt_paths,
            [std::path::PathBuf::from("fixture.md")]
        );
        let restored = crate::Session::from_records(session.records().to_vec()).unwrap();
        assert_eq!(
            restored.queued_custom_messages()[0].1.message.details,
            Some(json!({"id":1}))
        );
        assert!(restored.pending_custom_trigger().is_some());
    }

    struct TestExtension(&'static str, &'static str);
    impl Extension for TestExtension {
        fn id(&self) -> &str {
            self.0
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(TestTool(self.1))]
        }
    }
    struct TestTool(&'static str);
    #[async_trait::async_trait]
    impl Tool for TestTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.0.into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded(String::new())
        }
    }

    #[test]
    fn script_namespaces_follow_runtime_registration_and_reset() {
        struct Namespaced;
        #[async_trait::async_trait]
        impl Tool for Namespaced {
            fn spec(&self) -> ToolSpec {
                TestTool("bridge__read").spec()
            }

            fn script_tool_namespace(&self) -> Option<String> {
                Some("bridge".into())
            }

            async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
                Outcome::Succeeded(String::new())
            }
        }

        let mut registry = Registry::default();
        registry
            .register(Arc::new(TestExtension("bridge", "plain")))
            .unwrap();
        let scope = super::RegistrationScope::new(&registry, "bridge").unwrap();
        let before = registry.script_tool_namespaces();
        scope
            .host(None)
            .register_tool(Arc::new(Namespaced))
            .unwrap();
        drop(scope);
        assert!(before.is_empty());
        assert_eq!(
            registry.script_tool_namespaces(),
            std::collections::BTreeMap::from([("bridge__read".into(), "bridge".into())])
        );
        registry.clear_dynamic_tools();
        assert!(registry.script_tool_namespaces().is_empty());
    }

    #[test]
    fn active_declarations_capture_constraints_at_registration() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ConstrainedTool(Arc<AtomicBool>);
        #[async_trait::async_trait]
        impl Tool for ConstrainedTool {
            fn spec(&self) -> ToolSpec {
                TestTool("constrained").spec()
            }
            fn constrained_sampling(&self) -> Option<crate::ToolConstraint> {
                self.0
                    .load(Ordering::Relaxed)
                    .then_some(crate::ToolConstraint::JsonSchema {
                        strict: crate::StrictToolPolicy::Prefer,
                    })
            }
            async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
                Outcome::Succeeded(String::new())
            }
        }
        struct ConstrainedExtension(Arc<AtomicBool>);
        impl Extension for ConstrainedExtension {
            fn id(&self) -> &str {
                "constrained-extension"
            }
            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                vec![Arc::new(ConstrainedTool(self.0.clone()))]
            }
        }

        let enabled = Arc::new(AtomicBool::new(true));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ConstrainedExtension(enabled.clone())))
            .unwrap();
        registry
            .register(Arc::new(TestExtension("plain", "plain")))
            .unwrap();
        enabled.store(false, Ordering::Relaxed);
        let declarations = registry.active_tool_declarations();
        assert_eq!(declarations.len(), 2);
        assert_eq!(declarations[0].spec, registry.active_tool_specs()[0]);
        assert_eq!(
            declarations[0].constrained_sampling,
            Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Prefer,
            })
        );
        assert_eq!(declarations[1].constrained_sampling, None);
        registry.set_active_tools(["plain".into()]).unwrap();
        assert_eq!(registry.active_tool_declarations(), declarations[1..]);
    }

    #[test]
    fn replacing_tools_is_atomic_and_keeps_extension_order() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(TestExtension("first", "old")))
            .unwrap();
        registry
            .register(Arc::new(TestExtension("second", "other")))
            .unwrap();
        registry
            .set_active_tools(["old".into(), "other".into()])
            .unwrap();
        assert!(
            registry
                .replace(Arc::new(TestExtension("first", "new")))
                .unwrap()
        );
        assert!(!registry.has_tool("old"));
        assert!(registry.has_tool("new"));
        assert_eq!(
            registry
                .active_tool_specs()
                .iter()
                .map(|spec| spec.name.as_str())
                .collect::<Vec<_>>(),
            ["other"]
        );
        assert_eq!(
            registry
                .extensions
                .iter()
                .map(|extension| extension.id())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        let before = registry.tool_specs();
        assert!(
            registry
                .replace(Arc::new(TestExtension("first", "other")))
                .is_err()
        );
        assert_eq!(registry.tool_specs(), before);
        assert!(
            !registry
                .replace(Arc::new(TestExtension("disabled", "extra")))
                .unwrap()
        );
        assert!(!registry.has_tool("extra"));
    }
}
