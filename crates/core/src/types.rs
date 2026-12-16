use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("session: {0}")]
    Session(String),
    #[error("model: {0}")]
    Model(String),
    #[error("model temporarily unavailable: {0}")]
    RetryableModel(String),
    #[error("extension {id}: {message}")]
    Extension { id: String, message: String },
    #[error("configuration: {0}")]
    Config(String),
    #[error("authorization required: {message}")]
    AuthorizationRequired {
        message: String,
        challenge: Option<String>,
    },
    #[error("execution cancelled")]
    Cancelled,
    #[error("execution budget exhausted")]
    Budget,
    #[error("tool operation {0} requires reconciliation")]
    Reconciliation(Uuid),
    #[error("tool operation {0} is still pending at its execution service")]
    PendingOperation(Uuid),
    #[error("run {0} is already recorded; use explicit resume to continue it")]
    DuplicateRun(Uuid),
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InputKind {
    Steer,
    FollowUp,
}

/// Controls whether a safe boundary consumes one pending message or every message.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum QueueMode {
    #[default]
    All,
    OneAtATime,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueuedInput {
    pub id: Uuid,
    pub kind: InputKind,
    pub content: String,
}

impl From<String> for QueuedInput {
    fn from(content: String) -> Self {
        Self {
            id: Uuid::new_v4(),
            kind: InputKind::Steer,
            content,
        }
    }
}

/// Messages and acknowledged queue controls accepted during an agent run.
pub enum AgentInput {
    Message(QueuedMessage),
    /// Accounting for a cache refresh sent by the local embedding runtime.
    CacheWarm {
        session_id: Uuid,
        request_id: Uuid,
        metadata: Box<ModelMetadata>,
        usage: Usage,
        note: Option<String>,
    },
    Enqueue {
        message: QueuedMessage,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Persist external model usage through the session owner.
    AppendUsage {
        record: Box<crate::UsageRecord>,
        session_id: Option<Uuid>,
        run: crate::CancellationToken,
        callback: Option<crate::CancellationToken>,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Start a queued continuation if the active run has just settled.
    /// Its attachments use the Workbench image preparer at delivery.
    #[doc(hidden)]
    EnqueueAndContinue {
        message: QueuedMessage,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Queue extension input through the owner of the run that admitted its command.
    #[doc(hidden)]
    EnqueueExtensionInput {
        admission: crate::ActiveExtensionCommandAdmission,
        message: QueuedMessage,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    EnqueueCustom {
        message: crate::QueuedCustomMessage,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    #[doc(hidden)]
    ApplyExtensionCommand {
        command: crate::ActiveExtensionCommand,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    ClearQueue {
        reply: tokio::sync::oneshot::Sender<Result<Vec<QueuedMessage>>>,
    },
    /// Capture state at the journal owner's clear boundary.
    #[doc(hidden)]
    ClearQueueWithRead {
        read: Box<dyn FnOnce(&crate::Session) + Send + Sync>,
        reply: tokio::sync::oneshot::Sender<Result<Vec<QueuedMessage>>>,
    },
    SetQueueMode {
        kind: InputKind,
        mode: QueueMode,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Persist a display name through the session owner during an active run.
    SetSessionName {
        name: String,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Persist a bookmark through the session owner during an active run.
    SetSessionLabel {
        target: u64,
        label: Option<String>,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
}
impl<T: Into<QueuedMessage>> From<T> for AgentInput {
    fn from(message: T) -> Self {
        Self::Message(message.into())
    }
}

/// The committed steering and follow-up queue of the selected session branch.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SessionQueueSnapshot {
    pub inputs: Vec<QueuedMessage>,
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
}

/// A queued message extends the existing text input without changing its shape.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct QueuedMessage {
    #[serde(flatten)]
    pub input: QueuedInput,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ImageContent>,
}
impl QueuedMessage {
    pub fn validate(&self) -> Result<()> {
        if self.input.content.trim().is_empty() && self.images.is_empty() {
            return Err(Error::Config("queued input is empty".into()));
        }
        for image in &self.images {
            image.validate()?;
        }
        if serde_json::to_vec(self)?.len() > 8 * 1024 * 1024 {
            return Err(Error::Config("queued input exceeds size limit".into()));
        }
        Ok(())
    }
}
impl<T: Into<QueuedInput>> From<T> for QueuedMessage {
    fn from(input: T) -> Self {
        Self {
            input: input.into(),
            images: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// Retain raw arguments so malformed model output can be handled as a tool error.
    pub arguments: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ImageContent {
    pub data: String,
    #[serde(rename = "mimeType")]
    pub mime_type: String,
}

impl ImageContent {
    pub fn validate(&self) -> Result<()> {
        use base64::Engine;
        if !matches!(
            self.mime_type.as_str(),
            "image/png" | "image/jpeg" | "image/gif" | "image/webp"
        ) || self.data.is_empty()
            || self.data.len() > 8 * 1024 * 1024
            || base64::engine::general_purpose::STANDARD
                .decode(&self.data)
                .is_err()
        {
            return Err(Error::Config("invalid or oversized image content".into()));
        }
        Ok(())
    }
}

/// Read the suffix after a complete tool output. A note starts with LF or CRLF.
pub fn tool_output_note(suffix: &str) -> Option<&str> {
    if suffix.is_empty() {
        return Some(suffix);
    }

    let mut note = suffix;
    while let Some(rest) = note
        .strip_prefix("\r\n")
        .or_else(|| note.strip_prefix('\n'))
    {
        note = rest;
    }
    (note.len() < suffix.len()).then_some(note)
}

/// Parse the envelope written by `Outcome::tool_content` and any following line note.
pub fn tool_output_envelope(content: &str) -> Option<(Value, &str)> {
    let content = content.trim_start();
    if !content.starts_with('{') {
        return None;
    }
    let mut stream = serde_json::Deserializer::from_str(content).into_iter::<Value>();
    let outcome = stream.next()?.ok()?;
    if outcome.as_object()?.len() != 2
        || outcome.get("data").is_none()
        || !outcome["attachments"].is_array()
    {
        return None;
    }
    let suffix = &content[stream.byte_offset()..];
    let note = if suffix.trim().is_empty() {
        ""
    } else {
        tool_output_note(suffix)?
    };
    Some((outcome, note))
}

/// A validated projection of an inline tool envelope. The residual text of a
/// rich envelope carries its attachment references and other structured data.
pub struct ToolOutputImages {
    pub blocks: Vec<Value>,
    pub retained_envelope: bool,
}

/// Project legacy or explicitly structured tool text once. An unusable
/// inline image leaves the complete original text available to the caller.
pub fn project_tool_output_images(
    content: &str,
    is_structured: Option<bool>,
) -> Option<ToolOutputImages> {
    if is_structured == Some(false) {
        return None;
    }
    let (mut outcome, note) = match tool_output_envelope(content) {
        Some(envelope) => envelope,
        None if is_structured == Some(true) => (serde_json::from_str(content).ok()?, ""),
        None => return None,
    };
    let blocks = outcome.pointer("/data/content")?.as_array()?;
    let mut images = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        if block["type"] == "image" && block.get("data").is_some() {
            let image: ImageContent = serde_json::from_value(block.clone()).ok()?;
            image.validate().ok()?;
            images.push((index, image));
        }
    }
    if images.is_empty() {
        return None;
    }

    let content_only = outcome.as_object()?.len() == 2
        && outcome["attachments"].as_array().is_some_and(Vec::is_empty)
        && outcome["data"].as_object()?.len() == 1
        && blocks.iter().all(|block| {
            block
                .as_object()
                .is_some_and(|object| match block["type"].as_str() {
                    Some("text") => object.len() == 2 && block["text"].is_string(),
                    Some("image") => object.len() == 3 && block.get("data").is_some(),
                    _ => false,
                })
        });
    let mut projected = if content_only {
        std::mem::take(outcome["data"]["content"].as_array_mut()?)
    } else {
        // Retain references, unknown fields and any non-image data. Only
        // relocate validated inline bytes into native image blocks.
        for (index, _) in &images {
            outcome["data"]["content"][*index]["data"] = serde_json::json!("[image attached]");
        }
        let mut blocks = vec![serde_json::json!({"type":"text", "text":outcome.to_string()})];
        blocks.extend(images.into_iter().map(|(_, image)| {
            serde_json::json!({"type":"image", "data":image.data, "mimeType":image.mime_type})
        }));
        blocks
    };
    if !note.is_empty() {
        projected.push(serde_json::json!({"type":"text", "text":note}));
    }
    Some(ToolOutputImages {
        blocks: projected,
        retained_envelope: !content_only,
    })
}

/// Recognize a leading legacy envelope in a saved binding. Bindings that
/// already carry native images are authoritative, including their text blocks.
pub fn project_bound_tool_output_images(
    blocks: &[Value],
    is_structured: Option<bool>,
) -> Option<ToolOutputImages> {
    if blocks.iter().any(|block| block["type"] == "image") {
        return None;
    }
    let first = blocks.first()?;
    if first.as_object()?.len() != 2 || first["type"] != "text" {
        return None;
    }
    project_tool_output_images(first["text"].as_str()?, is_structured)
}

/// Resolve provenance for tool messages written before the structured flag existed.
/// Unknown legacy messages retain the historical structured-envelope detection.
pub fn tool_content_is_structured(content: &str, is_structured: Option<bool>) -> bool {
    is_structured.unwrap_or_else(|| {
        serde_json::from_str::<Value>(content)
            .ok()
            .is_some_and(|value| value["data"]["content"].is_array())
    })
}

/// Separate supported images from native structured tool output for provider encoding.
pub fn extract_tool_images(mut content: String) -> (String, Vec<ImageContent>) {
    let mut images = Vec::new();
    if let Ok(mut result) = serde_json::from_str::<Value>(&content)
        && let Some(blocks) = result
            .get_mut("data")
            .and_then(|data| data.get_mut("content"))
            .and_then(Value::as_array_mut)
    {
        for block in blocks {
            if block["type"] != "image" {
                continue;
            }
            let Some(data) = block["data"].as_str() else {
                continue;
            };
            let Some(mime) = block["mimeType"].as_str() else {
                continue;
            };
            if !matches!(
                mime,
                "image/png" | "image/jpeg" | "image/gif" | "image/webp"
            ) || data.len() > 8 * 1024 * 1024
            {
                continue;
            }
            let image = ImageContent {
                data: data.to_owned(),
                mime_type: mime.to_owned(),
            };
            if image.validate().is_err() {
                return (content, Vec::new());
            }
            images.push(image);
            block["data"] = serde_json::json!("[image attached]");
        }
        content = result.to_string();
    }
    (content, images)
}

/// Content-only edits preserve raw history and never dispatch tools.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum ContextContent {
    Text(String),
    Blocks(Vec<ContentBlock>),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ContentBlock {
    Text {
        text: String,
        #[serde(
            default,
            rename = "textSignature",
            skip_serializing_if = "Option::is_none"
        )]
        text_signature: Option<String>,
    },
    Image {
        data: String,
        #[serde(rename = "mimeType")]
        mime_type: String,
    },
    Thinking {
        thinking: String,
        #[serde(
            default,
            rename = "thinkingSignature",
            skip_serializing_if = "Option::is_none"
        )]
        thinking_signature: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        redacted: bool,
    },
    ToolCall {
        id: String,
        name: String,
        arguments: Value,
        #[serde(
            default,
            rename = "thoughtSignature",
            skip_serializing_if = "Option::is_none"
        )]
        thought_signature: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum Message {
    System {
        content: String,
    },
    User {
        content: String,
    },
    UserWithImages {
        content: String,
        images: Vec<ImageContent>,
    },
    Assistant {
        content: String,
        calls: Vec<ToolCall>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replay: Option<Box<ProviderReplay>>,
    },
    Tool {
        call_id: String,
        content: String,
        /// Whether the tool result represents an error; absent in older messages.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_error: bool,
        /// None denotes an older message whose provenance was not recorded.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        is_structured: Option<bool>,
    },
}

/// Headers required by Copilot for the initiator and capabilities of a turn.
pub fn copilot_request_headers(
    messages: &[Message],
) -> impl Iterator<Item = (&'static str, &'static str)> {
    let initiator = match messages.last() {
        None | Some(Message::User { .. } | Message::UserWithImages { .. }) => "user",
        Some(_) => "agent",
    };
    let images = messages.iter().any(|message| match message {
        Message::UserWithImages { images, .. } => !images.is_empty(),
        Message::Tool {
            content,
            is_structured,
            ..
        } if *is_structured != Some(false) => serde_json::from_str::<Value>(content)
            .ok()
            .is_some_and(|body| {
                body.pointer("/data/content")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| parts.iter().any(|part| part["type"] == "image"))
            }),
        _ => false,
    });
    [
        ("x-initiator", initiator),
        ("openai-intent", "conversation-edits"),
    ]
    .into_iter()
    .chain(images.then_some(("copilot-vision-request", "true")))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// Usage accounting supplied by a compatible provider. BYOK charges can
/// include separate gateway and upstream costs.
#[derive(Default, Deserialize)]
pub struct ReportedUsageCost {
    #[serde(default)]
    cost: Value,
    #[serde(default)]
    is_byok: Value,
    #[serde(default)]
    cost_details: Value,
}

impl ReportedUsageCost {
    pub fn total(&self) -> Option<serde_json::Number> {
        fn amount(value: &Value) -> Option<f64> {
            value
                .as_f64()
                .filter(|value| value.is_finite() && *value >= 0.0)
        }

        let gateway = amount(&self.cost)?;
        let total = match self.is_byok {
            Value::Bool(true) => {
                let upstream = match self.cost_details.get("upstream_inference_cost")? {
                    Value::Null => {
                        amount(&self.cost_details["upstream_inference_prompt_cost"])?
                            + amount(&self.cost_details["upstream_inference_completions_cost"])?
                    }
                    total => amount(total)?,
                };
                gateway + upstream
            }
            Value::Bool(false) | Value::Null => gateway,
            _ => return None,
        };
        serde_json::Number::from_f64(total)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ModelRequest {
    pub model: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolSpec>,
    pub max_output_tokens: u32,
}

/// The priced portions of a measured usage record, in USD.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
pub struct UsageCostBreakdown {
    pub input: serde_json::Number,
    pub output: serde_json::Number,
    pub cache_read: serde_json::Number,
    pub cache_write: serde_json::Number,
}

impl Default for UsageCostBreakdown {
    fn default() -> Self {
        Self {
            input: 0.into(),
            output: 0.into(),
            cache_read: 0.into(),
            cache_write: 0.into(),
        }
    }
}

impl UsageCostBreakdown {
    pub fn new(input: f64, output: f64, cache_read: f64, cache_write: f64) -> Option<Self> {
        let number = serde_json::Number::from_f64;
        Some(Self {
            input: number(input)?,
            output: number(output)?,
            cache_read: number(cache_read)?,
            cache_write: number(cache_write)?,
        })
    }

    fn parts(&self) -> [f64; 4] {
        [
            &self.input,
            &self.output,
            &self.cache_read,
            &self.cache_write,
        ]
        .map(|part| part.as_f64().unwrap_or_default())
    }

    pub fn total(&self) -> Option<serde_json::Number> {
        serde_json::Number::from_f64(self.parts().into_iter().sum())
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        value.as_object()?;
        let cost = Self::deserialize(value).ok()?;
        cost.parts()
            .into_iter()
            .all(|value| value.is_finite() && value >= 0.0)
            .then_some(cost)
    }
}

/// Retention for an explicit provider prompt-cache breakpoint.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum CacheRetention {
    #[default]
    None,
    Short,
    Long,
}

impl CacheRetention {
    pub fn anthropic_control(self) -> Option<Value> {
        match self {
            Self::None => None,
            Self::Short => Some(serde_json::json!({"type":"ephemeral"})),
            Self::Long => Some(serde_json::json!({"type":"ephemeral","ttl":"1h"})),
        }
    }
}

/// Native chat transports recorded in a session.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ModelApi {
    OpenaiCompletions,
    MistralConversations,
    OpenaiResponses,
    OpenaiCodexResponses,
    AnthropicMessages,
    GoogleGenerativeAi,
    GoogleVertex,
    GoogleInteractions,
    BedrockConverseStream,
    PiMessages,
}

impl ModelApi {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "openai-completions" => Some(Self::OpenaiCompletions),
            "mistral-conversations" => Some(Self::MistralConversations),
            "openai-responses" => Some(Self::OpenaiResponses),
            "openai-codex-responses" => Some(Self::OpenaiCodexResponses),
            "anthropic-messages" => Some(Self::AnthropicMessages),
            "google-generative-ai" => Some(Self::GoogleGenerativeAi),
            "google-vertex" => Some(Self::GoogleVertex),
            "google-interactions" => Some(Self::GoogleInteractions),
            "bedrock-converse-stream" => Some(Self::BedrockConverseStream),
            "pi-messages" => Some(Self::PiMessages),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenaiCompletions => "openai-completions",
            Self::MistralConversations => "mistral-conversations",
            Self::OpenaiResponses => "openai-responses",
            Self::OpenaiCodexResponses => "openai-codex-responses",
            Self::AnthropicMessages => "anthropic-messages",
            Self::GoogleGenerativeAi => "google-generative-ai",
            Self::GoogleVertex => "google-vertex",
            Self::GoogleInteractions => "google-interactions",
            Self::BedrockConverseStream => "bedrock-converse-stream",
            Self::PiMessages => "pi-messages",
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelMetadata {
    /// Whether an extension replaced finalized assistant text after streaming.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub assistant_text_edited: bool,

    /// Provider, importer, or catalog estimate in USD, absent when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<serde_json::Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_breakdown: Option<UsageCostBreakdown>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_from_provider: Option<bool>,
    /// Service tier multiplier applied to catalog estimates for this reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_cost_multiplier: Option<serde_json::Number>,
    pub provider_request_id: Option<String>,
    pub cached_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_creation_input_tokens: Option<u64>,
    /// One-hour cache writes included in cache_creation_input_tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h_tokens: Option<u64>,
    /// Provider-native prompt count when the host reports a normalized total.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_prompt_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_model: Option<ResolvedModelIdentity>,
    /// Provider adapter scope used to replay edited context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_identity: Option<ResolvedModelIdentity>,
    /// API actually used for this request, independent of the provider's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_api: Option<ModelApi>,
    pub finish_reason: Option<String>,
    /// Provider-supplied visible reasoning, retained for session presentation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    /// Provider-reported reasoning tokens already included in total output tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<AssistantDiagnostic>,
    /// Complete ordered assistant content required for provider-specific continuations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay: Option<Box<ProviderReplay>>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AssistantDiagnostic {
    AnthropicInputTransformations {
        timestamp: i64,
        details: AnthropicInputTransformations,
    },
    AnthropicThreadFallback {
        timestamp: i64,
        details: AnthropicThreadFallbackDetails,
    },
    #[serde(rename = "openai_input_transformations")]
    OpenAiInputTransformations {
        timestamp: i64,
        details: OpenAiInputTransformations,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnthropicThreadFallbackDetails {
    pub reason: String,
}

impl AssistantDiagnostic {
    pub fn from_pi_diagnostics(value: &Value) -> Vec<Self> {
        value
            .as_array()
            .into_iter()
            .flatten()
            .take(16)
            .filter_map(|diagnostic| {
                let timestamp = diagnostic["timestamp"].as_i64()?;
                match diagnostic["type"].as_str()? {
                    "anthropic_input_transformations" => {
                        Some(Self::AnthropicInputTransformations {
                            timestamp,
                            details: AnthropicInputTransformations::from_value(
                                &diagnostic["details"]["transformations"],
                            )?,
                        })
                    }
                    "openai_input_transformations" => Some(Self::OpenAiInputTransformations {
                        timestamp,
                        details: OpenAiInputTransformations::from_value(
                            &diagnostic["details"]["transformations"],
                        )?,
                    }),
                    "anthropic_thread_fallback" => {
                        let reason = diagnostic["details"]["reason"].as_str()?;
                        if reason.len() > 64
                            || reason.is_empty()
                            || !reason
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                        {
                            return None;
                        }
                        Some(Self::AnthropicThreadFallback {
                            timestamp,
                            details: AnthropicThreadFallbackDetails {
                                reason: reason.into(),
                            },
                        })
                    }
                    _ => None,
                }
            })
            .collect()
    }

    pub fn dropped_thinking_blocks(&self) -> usize {
        match self {
            Self::AnthropicInputTransformations { details, .. } => details
                .transformations
                .iter()
                .filter(|transformation| transformation.kind == "thinking_dropped")
                .count(),
            Self::AnthropicThreadFallback { .. } | Self::OpenAiInputTransformations { .. } => 0,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnthropicInputTransformations {
    transformations: Vec<AnthropicInputTransformation>,
}

impl AnthropicInputTransformations {
    pub fn thinking_drop_reasons(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.transformations.iter().filter_map(|transformation| {
            match (
                transformation.kind.as_str(),
                transformation.reason.as_deref(),
            ) {
                ("thinking_dropped", Some("prefix_binding_mismatch")) => {
                    Some("prefix_binding_mismatch")
                }
                _ => None,
            }
        })
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        let transformations: Vec<_> = value
            .as_array()?
            .iter()
            .take(256)
            .filter_map(|transformation| {
                let field = |key: &str| {
                    transformation[key]
                        .as_str()
                        .filter(|text| text.len() <= 1024)
                        .map(str::to_owned)
                };
                Some(AnthropicInputTransformation {
                    kind: field("type")?,
                    path: field("path"),
                    reason: field("reason"),
                })
            })
            .collect();
        (!transformations.is_empty()).then_some(Self { transformations })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct AnthropicInputTransformation {
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

/// Bounded metadata about replayed reasoning items withheld by OpenAI Responses.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct OpenAiInputTransformations {
    transformations: Vec<OpenAiReasoningRemoval>,
}

impl OpenAiInputTransformations {
    /// Accepts the Responses API array and the identical array in Pi diagnostics.
    pub fn from_value(value: &Value) -> Option<Self> {
        let details = Self::parse(value);
        (!details.transformations.is_empty()).then_some(details)
    }

    pub fn removed_reasoning_items(&self) -> usize {
        self.transformations.len()
    }

    pub fn reasons(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.transformations.iter().filter_map(|removal| {
            Some(match removal.reason? {
                OpenAiRemovalReason::Organization => "organization_mismatch",
                OpenAiRemovalReason::EndUser => "end_user_mismatch",
                OpenAiRemovalReason::Model => "model_mismatch",
                OpenAiRemovalReason::Prefix => "prefix_mismatch",
            })
        })
    }

    fn parse(value: &Value) -> Self {
        let transformations = value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                if entry["type"] != "reasoning"
                    || entry["action"] != "removed"
                    || entry["reason"] == "turn_boundary"
                {
                    return None;
                }
                let id = entry["id"].as_str().filter(|id| {
                    id.len() <= 128
                        && id.strip_prefix("rs_").is_some_and(|suffix| {
                            !suffix.is_empty()
                                && suffix.bytes().all(|byte| {
                                    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
                                })
                        })
                });
                let reason = match entry["reason"].as_str() {
                    Some("organization_mismatch") => Some(OpenAiRemovalReason::Organization),
                    Some("end_user_mismatch") => Some(OpenAiRemovalReason::EndUser),
                    Some("model_mismatch") => Some(OpenAiRemovalReason::Model),
                    Some("prefix_mismatch") => Some(OpenAiRemovalReason::Prefix),
                    _ => None,
                };
                Some(OpenAiReasoningRemoval {
                    kind: OpenAiTransformationKind::Reasoning,
                    action: OpenAiTransformationAction::Removed,
                    id: id.map(str::to_owned),
                    reason,
                })
            })
            .take(256)
            .collect();
        Self { transformations }
    }
}

impl<'de> Deserialize<'de> for OpenAiInputTransformations {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Ok(Self::parse(&value["transformations"]))
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
struct OpenAiReasoningRemoval {
    #[serde(rename = "type")]
    kind: OpenAiTransformationKind,
    action: OpenAiTransformationAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<OpenAiRemovalReason>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum OpenAiTransformationKind {
    Reasoning,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum OpenAiTransformationAction {
    Removed,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
enum OpenAiRemovalReason {
    #[serde(rename = "organization_mismatch")]
    Organization,
    #[serde(rename = "end_user_mismatch")]
    EndUser,
    #[serde(rename = "model_mismatch")]
    Model,
    #[serde(rename = "prefix_mismatch")]
    Prefix,
}

/// Display metadata for the model ID supplied in a request.
#[derive(Clone, Debug)]
pub struct SystemPromptIdentity {
    pub name: String,
    pub provider: String,
}

/// Canonical provider and model names reported by the host adapter.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResolvedModelIdentity {
    pub provider: String,
    pub model: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProviderReplay {
    pub identity: ResolvedModelIdentity,
    pub blocks: Vec<Value>,
}

impl ProviderReplay {
    /// Keep the request effort as private metadata beside the response blocks.
    pub fn record_openai_effort(&mut self, effort: &str) {
        if !effort.is_empty() {
            self.blocks
                .retain(|block| block.get("_pi_openai_effort").is_none());
            self.blocks
                .push(serde_json::json!({"_pi_openai_effort":effort}));
        }
    }

    pub fn openai_effort(&self) -> Option<&str> {
        self.blocks.iter().find_map(|block| {
            block
                .get("_pi_openai_effort")?
                .as_str()
                .filter(|effort| !effort.is_empty())
        })
    }

    /// Preserve the recorded Anthropic effort without placing private data on the wire.
    pub fn record_anthropic_effort(&mut self, effort: &str) {
        if let Some(effort) = Self::valid_anthropic_effort(effort) {
            self.blocks
                .retain(|block| block.get("_pi_anthropic_effort").is_none());
            self.blocks
                .push(serde_json::json!({"_pi_anthropic_effort":effort}));
        }
    }

    pub fn anthropic_effort(&self) -> Option<&'static str> {
        self.blocks.iter().find_map(|block| {
            Self::valid_anthropic_effort(block.get("_pi_anthropic_effort")?.as_str()?)
        })
    }

    pub fn valid_anthropic_effort(effort: &str) -> Option<&'static str> {
        match effort {
            "low" => Some("low"),
            "medium" => Some("medium"),
            "high" => Some("high"),
            "xhigh" => Some("xhigh"),
            "max" => Some("max"),
            _ => None,
        }
    }

    pub fn is_context_edit(&self) -> bool {
        self.blocks
            .iter()
            .any(|b| b.get("_pi_context_edit_api").is_some())
    }

    /// Replay with a known wire format must use the originating API family.
    pub fn supports_api(&self, api: ModelApi) -> bool {
        if let Some(name) = self
            .blocks
            .iter()
            .find_map(|block| block.get("_pi_context_edit_api").and_then(Value::as_str))
        {
            return name == api.as_str();
        }
        // Pi Messages uses Anthropic-shaped content with its own marker.
        if self
            .blocks
            .first()
            .is_some_and(|block| block["type"] == "pi-rs:pi-messages-origin")
        {
            return api == ModelApi::PiMessages;
        }
        if self
            .blocks
            .first()
            .is_some_and(|block| block["type"] == "pi-rs:google-interactions-origin")
        {
            return api == ModelApi::GoogleInteractions;
        }
        // Mistral may record a compatibility reasoning block alongside its
        // native content envelope. The envelope defines the route for both.
        if self
            .blocks
            .iter()
            .any(|block| block.get("mistral_content").is_some())
        {
            return api == ModelApi::MistralConversations;
        }
        self.blocks.iter().all(|block| {
            if block.get("_pi_anthropic_effort").is_some() {
                return api == ModelApi::AnthropicMessages;
            }
            if block.get("_pi_openai_effort").is_some() {
                return matches!(
                    api,
                    ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses
                );
            }
            match block["type"].as_str() {
                Some("thinking" | "redacted_thinking") => api == ModelApi::AnthropicMessages,
                // Older Bedrock and Anthropic journals share these block types.
                Some("text" | "tool_use") => {
                    matches!(
                        api,
                        ModelApi::AnthropicMessages | ModelApi::BedrockConverseStream
                    )
                }
                Some("reasoning")
                    if block.get("text").is_some()
                        || block.get("redacted").is_some()
                        || block.get("signature").is_some() =>
                {
                    api == ModelApi::BedrockConverseStream
                }
                Some("message" | "reasoning" | "function_call" | "custom_tool_call") => {
                    matches!(
                        api,
                        ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses
                    )
                }
                Some(kind) if kind == "reasoning_content" || kind.starts_with("reasoning.") => {
                    api == ModelApi::OpenaiCompletions
                }
                None if [
                    "text",
                    "thought",
                    "thoughtSignature",
                    "functionCall",
                    "functionResponse",
                    "inlineData",
                    "fileData",
                    "executableCode",
                    "codeExecutionResult",
                ]
                .iter()
                .any(|key| block.get(key).is_some()) =>
                {
                    matches!(api, ModelApi::GoogleGenerativeAi | ModelApi::GoogleVertex)
                }
                // An older or host-defined block may have no recognizable API marker.
                _ => true,
            }
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UsageReport {
    Measured { usage: Usage },
    Estimated { output_tokens: u64 },
    Unconfirmed,
}

#[derive(Clone, Debug)]
// Keep the SDK event shape stable as optional provider metadata grows.
#[allow(clippy::large_enum_variant)]
pub enum ModelEvent {
    Text(String),
    Reasoning(String),
    ToolCallDelta(ToolCallDelta),
    Metadata(ModelMetadata),
    Complete {
        calls: Vec<ToolCall>,
        usage: Option<Usage>,
    },
}

/// Provider fragments for display while a tool call is being generated.
/// Only a completed model response can authorize execution.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCallDelta {
    pub index: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub arguments: String,
}

pub type ModelStream = futures_util::stream::BoxStream<'static, Result<ModelEvent>>;

/// Model events with optional provider reasoning item boundaries and identity.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum EnrichedModelEvent {
    Legacy(ModelEvent),
    TextStart { index: u64 },
    TextDelta { index: u64, delta: String },
    TextEnd { index: u64, content: String },
    ReasoningStart { index: u64 },
    ReasoningDelta { index: u64, delta: String },
    ReasoningEnd { index: u64, content: String },
}

pub type EnrichedModelStream = futures_util::stream::BoxStream<'static, Result<EnrichedModelEvent>>;

/// An enriched event with optional detailed metadata.
///
/// Detailed consumers that opt in to tool-call boundaries should check
/// [Self::tool_call_end_ref] and [Self::assistant_content_start_index] before
/// reading [Self::event].
#[derive(Clone)]
pub struct DetailedModelEvent {
    pub event: EnrichedModelEvent,
    redacted: bool,
    assistant_content_index: Option<u64>,
    assistant_content_start: bool,
    tool_call_end: Option<(u64, ToolCall)>,
}
impl DetailedModelEvent {
    pub fn redacted_start(index: u64) -> Self {
        Self {
            event: EnrichedModelEvent::ReasoningStart { index },
            redacted: true,
            assistant_content_index: None,
            assistant_content_start: false,
            tool_call_end: None,
        }
    }
    /// A provider finalized a tool block before the response completed.
    pub fn tool_call_end(index: u64, call: ToolCall) -> Self {
        Self {
            event: EnrichedModelEvent::Legacy(ModelEvent::Text(String::new())),
            redacted: false,
            assistant_content_index: None,
            assistant_content_start: false,
            tool_call_end: Some((index, call)),
        }
    }

    /// Supply a block position in the assistant content array. Legacy text
    /// and reasoning fragments from the same block may reuse that position.
    pub fn with_assistant_content_index(mut self, index: u64) -> Self {
        self.assistant_content_index = Some(index);
        self
    }

    /// Mark a non-tool block that has opened without a visible fragment.
    pub fn assistant_content_start(index: u64) -> Self {
        Self {
            event: EnrichedModelEvent::Legacy(ModelEvent::Text(String::new())),
            redacted: false,
            assistant_content_index: Some(index),
            assistant_content_start: true,
            tool_call_end: None,
        }
    }

    /// The position carried by a detailed-only non-tool start marker.
    pub fn assistant_content_start_index(&self) -> Option<u64> {
        self.assistant_content_index
            .filter(|_| self.assistant_content_start)
    }

    /// The provider-supplied assistant content position, if present.
    pub fn assistant_content_index(&self) -> Option<u64> {
        self.assistant_content_index
    }

    /// The detailed-only tool boundary carried by this event, if any.
    pub fn tool_call_end_ref(&self) -> Option<(u64, &ToolCall)> {
        self.tool_call_end
            .as_ref()
            .map(|(index, call)| (*index, call))
    }

    /// Project to the established event stream, skipping detailed-only boundaries.
    pub fn into_enriched(self) -> Option<EnrichedModelEvent> {
        (self.tool_call_end.is_none() && !self.assistant_content_start).then_some(self.event)
    }

    pub fn is_redacted_start(&self) -> bool {
        self.redacted
    }
}
impl From<EnrichedModelEvent> for DetailedModelEvent {
    fn from(event: EnrichedModelEvent) -> Self {
        Self {
            event,
            redacted: false,
            assistant_content_index: None,
            assistant_content_start: false,
            tool_call_end: None,
        }
    }
}

impl From<ModelEvent> for DetailedModelEvent {
    fn from(event: ModelEvent) -> Self {
        EnrichedModelEvent::Legacy(event).into()
    }
}

pub type DetailedModelStream = futures_util::stream::BoxStream<'static, Result<DetailedModelEvent>>;

tokio::task_local! {
    static MODEL_TOOL_CALL_BOUNDARIES: bool;
}

/// Opt in while opening a detailed model stream that supports tool boundaries.
pub async fn with_model_tool_call_boundaries<F: std::future::Future>(open: F) -> F::Output {
    scope_model_tool_call_boundaries(true, open).await
}

pub(crate) async fn scope_model_tool_call_boundaries<F: std::future::Future>(
    enabled: bool,
    open: F,
) -> F::Output {
    MODEL_TOOL_CALL_BOUNDARIES.scope(enabled, open).await
}

/// Check whether the opener opted in to receiving detailed tool boundaries.
pub fn model_tool_call_boundaries_requested() -> bool {
    MODEL_TOOL_CALL_BOUNDARIES
        .try_with(|enabled| *enabled)
        .unwrap_or(false)
}

/// Recorded reader provenance available during a model operation.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelResourceReaderOrigin {
    Adapter(String),
    Application,
}

/// Opaque MCP reader provenance for a model request and its replays.
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct ModelResourceReaderOrigins(std::sync::Arc<[RecordedResourceReaderOrigin]>);

struct RecordedResourceReaderOrigin {
    call_id: String,
    occurrence: usize,
    content_hash: [u8; 32],
    origin: ModelResourceReaderOrigin,
}

tokio::task_local! {
    static MODEL_RESOURCE_READER_ORIGINS: ModelResourceReaderOrigins;
}

impl ModelResourceReaderOrigins {
    /// Capture the provenance of the request being observed for later replay.
    #[doc(hidden)]
    pub fn capture() -> Self {
        MODEL_RESOURCE_READER_ORIGINS
            .try_with(Clone::clone)
            .unwrap_or_default()
    }

    /// Apply the captured provenance while preparing or sending a replay.
    #[doc(hidden)]
    pub async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        MODEL_RESOURCE_READER_ORIGINS
            .scope(self.clone(), future)
            .await
    }

    pub(crate) fn sync_scope<T>(&self, f: impl FnOnce() -> T) -> T {
        MODEL_RESOURCE_READER_ORIGINS.sync_scope(self.clone(), f)
    }

    pub(crate) fn from_entries(session: &crate::Session, entries: &[(u64, Message)]) -> Self {
        let mut occurrences = std::collections::BTreeMap::new();
        Self(
            entries
                .iter()
                .filter_map(|(source, message)| {
                    let Message::Tool {
                        call_id,
                        content,
                        is_structured,
                        ..
                    } = message
                    else {
                        return None;
                    };
                    // Some providers can reuse a call ID on a later turn.
                    let next = occurrences.entry(call_id).or_insert(0);
                    let occurrence = *next;
                    *next += 1;
                    if *is_structured != Some(true) {
                        return None;
                    }
                    let origin = match session.resource_reader_origin(*source) {
                        Some(Value::Bool(false)) => ModelResourceReaderOrigin::Application,
                        Some(Value::String(name)) if is_mcp_reader_name(name) => {
                            ModelResourceReaderOrigin::Adapter(name.clone())
                        }
                        // A marker inside a historical outcome can also be
                        // application data. Only record metadata proves the origin.
                        _ => return None,
                    };
                    Some(RecordedResourceReaderOrigin {
                        call_id: call_id.clone(),
                        occurrence,
                        content_hash: Sha256::digest(content.as_bytes()).into(),
                        origin,
                    })
                })
                .collect(),
        )
    }

    fn entry(&self, call_id: &str, occurrence: usize) -> Option<&RecordedResourceReaderOrigin> {
        self.0
            .iter()
            .find(|entry| entry.call_id == call_id && entry.occurrence == occurrence)
    }

    pub(crate) fn after_context_hooks(self, before: &[Message], after: &[Message]) -> Self {
        if self.0.is_empty() {
            return self;
        }

        let mut origins = std::collections::BTreeMap::new();
        let mut tracked_calls = std::collections::BTreeSet::new();
        for (result, occurrence) in reader_results(before) {
            let origin = self
                .entry(result.call.0, occurrence)
                .map(|entry| &entry.origin);
            if origin.is_some() {
                tracked_calls.insert((result.call.0, result.call.1));
            }
            // Two identical call/result pairs may have different owners. A
            // hook can remove either one, so preserve the remaining payload.
            origins
                .entry(result)
                .and_modify(|saved| {
                    if *saved != origin {
                        *saved = Some(&ModelResourceReaderOrigin::Application);
                    }
                })
                .or_insert(origin);
        }

        Self(
            reader_results(after)
                .filter_map(|(result, occurrence)| {
                    let origin = match origins.get(&result) {
                        Some(origin) => (*origin)?,
                        // A hook replaced the result. Do not infer a reader
                        // from application fields in the replacement.
                        None if tracked_calls.contains(&(result.call.0, result.call.1)) => {
                            &ModelResourceReaderOrigin::Application
                        }
                        None => return None,
                    };
                    Some(RecordedResourceReaderOrigin {
                        call_id: result.call.0.to_owned(),
                        occurrence,
                        content_hash: Sha256::digest(result.content.as_bytes()).into(),
                        origin: origin.clone(),
                    })
                })
                .collect(),
        )
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ReaderResult<'a> {
    // Call ID, published name and canonical arguments.
    call: (&'a str, &'a str, String),
    content: &'a str,
    is_error: bool,
    is_structured: Option<bool>,
}

fn reader_results(messages: &[Message]) -> impl Iterator<Item = (ReaderResult<'_>, usize)> {
    let mut calls = std::collections::BTreeMap::new();
    let mut occurrences = std::collections::BTreeMap::new();
    messages.iter().filter_map(move |message| match message {
        Message::Assistant { calls: items, .. } => {
            calls.clear();
            calls.extend(items.iter().map(|call| (call.id.as_str(), call)));
            None
        }
        Message::Tool {
            call_id,
            content,
            is_error,
            is_structured,
        } => {
            let call_id = call_id.as_str();
            let next = occurrences.entry(call_id).or_insert(0);
            let occurrence = *next;
            *next += 1;
            let call = calls.remove(call_id)?;
            (*is_structured != Some(false) && call.name.starts_with("mcp__")).then(|| {
                (
                    ReaderResult {
                        call: (
                            call_id,
                            &call.name,
                            canonical_tool_arguments(&call.arguments),
                        ),
                        content,
                        is_error: *is_error,
                        is_structured: *is_structured,
                    },
                    occurrence,
                )
            })
        }
        _ => None,
    })
}

fn canonical_tool_arguments(arguments: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(arguments) else {
        return arguments.to_owned();
    };
    value.sort_all_objects();
    value.to_string()
}

/// Opt in to journal provenance when projecting a model's tool result.
/// Match both the call's occurrence in the request and the unchanged result content.
#[doc(hidden)]
pub fn model_resource_reader_origin(
    call_id: &str,
    occurrence: usize,
    content: &str,
) -> Option<ModelResourceReaderOrigin> {
    MODEL_RESOURCE_READER_ORIGINS
        .try_with(|origins| {
            let entry = origins.entry(call_id, occurrence)?;
            let hash: [u8; 32] = Sha256::digest(content.as_bytes()).into();
            (entry.content_hash == hash).then(|| entry.origin.clone())
        })
        .ok()
        .flatten()
}

/// Project a detailed stream to its public enriched events.
pub fn enriched_model_events(stream: DetailedModelStream) -> EnrichedModelStream {
    use futures_util::StreamExt;
    Box::pin(stream.filter_map(|event| async {
        match event {
            Ok(event) => event.into_enriched().map(Ok),
            Err(error) => Some(Err(error)),
        }
    }))
}

/// Preserve the legacy model stream view, including text and reasoning fragments.
pub fn legacy_model_events(stream: DetailedModelStream) -> ModelStream {
    use futures_util::StreamExt;
    Box::pin(enriched_model_events(stream).filter_map(|event| async {
        match event {
            Ok(EnrichedModelEvent::Legacy(event)) => Some(Ok(event)),
            Ok(EnrichedModelEvent::TextDelta { delta, .. }) => Some(Ok(ModelEvent::Text(delta))),
            Ok(EnrichedModelEvent::ReasoningDelta { delta, .. }) => {
                Some(Ok(ModelEvent::Reasoning(delta)))
            }
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        }
    }))
}

/// Native tool declarations that became effective before a message in a request.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolTranscriptChange {
    /// A value equal to the message count denotes the end of the request.
    pub message_index: usize,
    pub added: Vec<crate::ToolDeclaration>,
    pub removed: Vec<String>,
}

/// Identity and cache purpose fixed when preparing a model dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDispatchContext {
    pub request_id: Uuid,
    pub session_id: Uuid,
    pub external_id: String,
    pub summary: bool,
}

/// An immutable prepared model dispatch and its actual tool-sampling decisions.
#[async_trait::async_trait]
pub trait PreparedToolDispatch: Send {
    fn effective_tools(&self) -> &[crate::EffectiveToolDeclaration];
    /// Snapshot bound to the final request, decisions and dispatch context.
    fn decision_snapshot(&self) -> &crate::ToolDecisionSnapshot;
    /// Request after host filtering and before tool-schema transformation.
    fn dispatch_request(&self) -> &ModelRequest;
    /// Request with the tool schemas actually sent, for budget estimation.
    fn reservation_request(&self) -> &ModelRequest;

    /// Whether every reservation message still corresponds to the message at the
    /// same index in the request passed to prepare_tool_dispatch.
    #[doc(hidden)]
    fn reservation_preserves_message_positions(&self) -> bool {
        false
    }

    /// Estimate the complete reservation, or only the given reservation message indices.
    #[doc(hidden)]
    fn estimate_reservation_tokens(&self, model: &dyn Model, indices: Option<&[usize]>) -> u64 {
        let request = self.reservation_request();
        match indices {
            Some(indices) => model.estimate_selected_message_tokens(request, indices),
            None => model.estimate_request_tokens(request),
        }
    }

    async fn dispatch(self: Box<Self>) -> Result<DetailedModelStream>;
}

/// Verify a prepared adapter's snapshot and exposed decisions against the
/// caller's final declarations before recording or dispatching it.
pub fn validate_prepared_tool_dispatch<'a>(
    prepared: &'a dyn PreparedToolDispatch,
    context: &ToolDispatchContext,
    request: &ModelRequest,
    declarations: &[crate::ToolDeclaration],
) -> Result<crate::ValidatedToolDecisionSnapshot<'a>> {
    let validated = prepared
        .decision_snapshot()
        .validate(context, request, prepared.dispatch_request(), declarations)
        .map_err(|error| Error::Config(error.to_string()))?;
    if validated.effective_tools() != prepared.effective_tools() {
        return Err(Error::Config(
            "prepared tool decisions do not match snapshot".into(),
        ));
    }
    Ok(validated)
}

#[async_trait::async_trait]
pub trait Model: Send + Sync {
    /// Name this model ID in a structured prompt built with Registry::compose_system_prompt.
    /// Return only display metadata, without credentials or routing details.
    fn system_prompt_identity(&self, _model: &str) -> Option<SystemPromptIdentity> {
        None
    }

    /// Whether the effective route can represent system instructions in conversation order.
    fn supports_mid_conversation_system_messages(&self, _model: &str) -> bool {
        false
    }

    /// Resolve a request-specific adapter once for estimation and dispatch.
    async fn prepare_context<'a>(
        &'a self,
        _request: &ModelRequest,
    ) -> Result<Option<std::sync::Arc<dyn Model + 'a>>> {
        Ok(None)
    }

    /// Whether this adapter consumes ordered tool changes from native sessions.
    fn uses_tool_transcript(&self, _model: &str) -> bool {
        false
    }

    /// Resolve the adapter together with a branch-local transcript of tool changes.
    async fn prepare_context_with_tool_transcript<'a>(
        &'a self,
        request: &ModelRequest,
        _tool_transcript: &[ToolTranscriptChange],
    ) -> Result<Option<std::sync::Arc<dyn Model + 'a>>> {
        self.prepare_context(request).await
    }

    /// Prepare the actual tool decisions and dispatch together. A legacy
    /// adapter may return `None` only after rejecting required constraints;
    /// in that case every tool is treated as unconstrained.
    async fn prepare_tool_dispatch<'a>(
        &'a self,
        request: &ModelRequest,
        declarations: &[crate::ToolDeclaration],
        _context: &ToolDispatchContext,
    ) -> Result<Option<Box<dyn PreparedToolDispatch + 'a>>> {
        validate_legacy_tool_declarations(request, declarations)?;
        Ok(None)
    }

    /// Stable identity of all configuration affecting the effective request.
    /// Return None when the adapter cannot prove that identity across requests.
    /// Implementations must not return credentials or other secrets in plaintext.
    fn context_identity(&self) -> Option<String> {
        None
    }

    /// Whether the previous measured input and output can anchor this request's budget.
    fn can_reuse_measured_context(&self, _request: &ModelRequest) -> bool {
        true
    }

    /// Estimate a message in the form this adapter sends to its provider.
    fn estimate_message_tokens(&self, _request: &ModelRequest, message: &Message) -> u64 {
        crate::estimate_message_tokens(message)
    }

    /// Estimate selected messages by their indices in the complete request.
    /// Adapters can project messages with their surrounding history before counting them.
    #[doc(hidden)]
    fn estimate_selected_message_tokens(&self, request: &ModelRequest, indices: &[usize]) -> u64 {
        indices
            .iter()
            .map(|&index| self.estimate_message_tokens(request, &request.messages[index]))
            .fold(0_u64, u64::saturating_add)
    }

    /// Estimate the complete request, including provider-specific message serialization.
    fn estimate_request_tokens(&self, request: &ModelRequest) -> u64 {
        let mut base = request.clone();
        base.messages.clear();
        let messages = request
            .messages
            .iter()
            .map(|message| self.estimate_message_tokens(request, message))
            .fold(0_u64, u64::saturating_add);
        crate::estimate_request_tokens(&base).saturating_add(messages)
    }

    /// Effective context capacity, when the provider can discover it.
    async fn context_window(&self, _model: &str) -> Option<u32> {
        None
    }

    /// Whether to reduce the output allowance to the unused context capacity.
    fn fit_output_to_context(&self, _model: &str) -> bool {
        false
    }

    /// Smallest positive output budget accepted by this adapter.
    fn minimum_output_tokens(&self) -> u32 {
        1
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream>;

    /// Host adapters can reserve budget using this ID before calling a provider.
    async fn stream_with_id(
        &self,
        _request_id: Uuid,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        self.stream(request).await
    }

    /// Provide the active session identity while preserving request-ID handling.
    async fn stream_in_session(
        &self,
        request_id: Uuid,
        _session_id: Uuid,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        self.stream_with_id(request_id, request).await
    }

    /// Provide a Pi-compatible external identity without breaking existing models.
    async fn stream_in_session_with_identity(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        _external_id: &str,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        self.stream_in_session(request_id, session_id, request)
            .await
    }

    /// Summaries use their own prompt and should bypass reusable conversation caches.
    async fn stream_for_summary(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        self.stream_in_session(request_id, session_id, request)
            .await
    }

    /// Stream with item-level reasoning events, defaulting to the legacy session stream.
    async fn stream_enriched_in_session_with_identity(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        external_id: &str,
        request: ModelRequest,
    ) -> Result<EnrichedModelStream> {
        use futures_util::StreamExt;
        Ok(self
            .stream_in_session_with_identity(request_id, session_id, external_id, request)
            .await?
            .map(|event| event.map(EnrichedModelEvent::Legacy))
            .boxed())
    }

    /// Stream a summary with item-level reasoning events, defaulting to the legacy summary stream.
    async fn stream_enriched_for_summary(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        request: ModelRequest,
    ) -> Result<EnrichedModelStream> {
        use futures_util::StreamExt;
        Ok(self
            .stream_for_summary(request_id, session_id, request)
            .await?
            .map(|event| event.map(EnrichedModelEvent::Legacy))
            .boxed())
    }

    /// Enriched stream with optional redacted-thinking start marker.
    async fn stream_detailed_in_session_with_identity(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        external_id: &str,
        request: ModelRequest,
    ) -> Result<DetailedModelStream> {
        use futures_util::StreamExt;
        Ok(self
            .stream_enriched_in_session_with_identity(request_id, session_id, external_id, request)
            .await?
            .map(|event| event.map(Into::into))
            .boxed())
    }

    /// Summary counterpart of the detailed stream.
    async fn stream_detailed_for_summary(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        request: ModelRequest,
    ) -> Result<DetailedModelStream> {
        use futures_util::StreamExt;
        Ok(self
            .stream_enriched_for_summary(request_id, session_id, request)
            .await?
            .map(|event| event.map(Into::into))
            .boxed())
    }

    /// Stream with a snapshot of per-tool constraints. Legacy models may fall
    /// back for preferred constraints, but must fail closed for required ones.
    async fn stream_detailed_with_tool_declarations(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        external_id: &str,
        request: ModelRequest,
        declarations: &[crate::ToolDeclaration],
    ) -> Result<DetailedModelStream> {
        validate_legacy_tool_declarations(&request, declarations)?;
        self.stream_detailed_in_session_with_identity(request_id, session_id, external_id, request)
            .await
    }

    /// Summary counterpart of the constrained detailed stream.
    async fn stream_detailed_summary_with_tool_declarations(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        request: ModelRequest,
        declarations: &[crate::ToolDeclaration],
    ) -> Result<DetailedModelStream> {
        validate_legacy_tool_declarations(&request, declarations)?;
        self.stream_detailed_for_summary(request_id, session_id, request)
            .await
    }

    /// Called after the usage record is durable and before tools or another request.
    async fn record_usage(&self, _request_id: Uuid, _usage: &UsageReport) -> Result<()> {
        Ok(())
    }

    /// Settle usage with the metadata already committed in the journal.
    /// Hosted implementations must be idempotent for a request ID.
    async fn record_usage_with_metadata(
        &self,
        request_id: Uuid,
        usage: &UsageReport,
        _metadata: &ModelMetadata,
    ) -> Result<()> {
        self.record_usage(request_id, usage).await
    }
}

/// Check declarations before falling back to a legacy model adapter.
pub fn validate_legacy_tool_declarations(
    request: &ModelRequest,
    declarations: &[crate::ToolDeclaration],
) -> Result<()> {
    let mut names = std::collections::BTreeSet::new();
    if request.tools.len() != declarations.len()
        || request
            .tools
            .iter()
            .zip(declarations)
            .any(|(spec, declaration)| spec != &declaration.spec || !names.insert(&spec.name))
    {
        return Err(Error::Config(
            "tool declarations do not match the effective request".into(),
        ));
    }
    if let Some(declaration) = declarations.iter().find(|declaration| {
        matches!(
            declaration.constrained_sampling,
            Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Require
            })
        )
    }) {
        return Err(Error::Config(format!(
            "Tool \"{}\" requires JSON-schema constrained sampling, but strict tools are unsupported.",
            declaration.spec.name
        )));
    }
    Ok(())
}

#[cfg(test)]
mod declaration_dispatch_tests {
    use super::*;

    struct LegacyModel;
    struct InconsistentDispatch {
        snapshot: crate::ToolDecisionSnapshot,
        request: ModelRequest,
        effective: Vec<crate::EffectiveToolDeclaration>,
    }
    #[async_trait::async_trait]
    impl PreparedToolDispatch for InconsistentDispatch {
        fn effective_tools(&self) -> &[crate::EffectiveToolDeclaration] {
            &self.effective
        }
        fn decision_snapshot(&self) -> &crate::ToolDecisionSnapshot {
            &self.snapshot
        }
        fn dispatch_request(&self) -> &ModelRequest {
            &self.request
        }
        fn reservation_request(&self) -> &ModelRequest {
            &self.request
        }
        async fn dispatch(self: Box<Self>) -> Result<DetailedModelStream> {
            panic!("must not dispatch")
        }
    }
    #[async_trait::async_trait]
    impl Model for LegacyModel {
        async fn stream(&self, _request: ModelRequest) -> Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::empty()))
        }
    }

    #[test]
    fn prepared_dispatch_rejects_decisions_that_disagree_with_snapshot() {
        let spec = ToolSpec {
            name: "read".into(),
            description: String::new(),
            parameters: serde_json::json!({"type":"object"}),
        };
        let request = ModelRequest {
            model: "m".into(),
            messages: vec![],
            tools: vec![spec.clone()],
            max_output_tokens: 1,
        };
        let declaration = crate::ToolDeclaration {
            spec: spec.clone(),
            constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Prefer,
            }),
        };
        let strict = crate::EffectiveToolDeclaration {
            spec: spec.clone(),
            sampling: crate::EffectiveToolSampling::StrictJsonSchema {
                original_schema: spec.parameters.clone(),
                normalization_version: crate::STRICT_TOOL_NORMALIZATION_VERSION,
            },
        };
        let context = ToolDispatchContext {
            request_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            external_id: "s".into(),
            summary: false,
        };
        let snapshot = crate::ToolDecisionSnapshot::capture(
            &context,
            &request,
            std::slice::from_ref(&declaration),
            &[strict],
        )
        .unwrap();
        let dispatch = InconsistentDispatch {
            snapshot,
            request: request.clone(),
            effective: vec![crate::EffectiveToolDeclaration {
                spec,
                sampling: crate::EffectiveToolSampling::Unconstrained,
            }],
        };
        assert!(
            validate_prepared_tool_dispatch(&dispatch, &context, &request, &[declaration]).is_err()
        );
    }

    #[tokio::test]
    async fn legacy_models_fail_closed_for_required_tool_constraints() {
        let spec = ToolSpec {
            name: "read".into(),
            description: String::new(),
            parameters: serde_json::json!({"type":"object"}),
        };
        let request = ModelRequest {
            model: "test".into(),
            messages: vec![],
            tools: vec![spec.clone()],
            max_output_tokens: 1,
        };
        let mut declaration = crate::ToolDeclaration {
            spec,
            constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Prefer,
            }),
        };
        let model = LegacyModel;
        let context = ToolDispatchContext {
            request_id: Uuid::nil(),
            session_id: Uuid::nil(),
            external_id: "id".into(),
            summary: false,
        };
        assert!(
            model
                .prepare_tool_dispatch(&request, std::slice::from_ref(&declaration), &context)
                .await
                .unwrap()
                .is_none()
        );
        let duplicate = ModelRequest {
            tools: vec![request.tools[0].clone(), request.tools[0].clone()],
            ..request.clone()
        };
        assert!(
            validate_legacy_tool_declarations(
                &duplicate,
                &[declaration.clone(), declaration.clone()]
            )
            .is_err()
        );
        assert!(
            model
                .stream_detailed_with_tool_declarations(
                    Uuid::nil(),
                    Uuid::nil(),
                    "id",
                    request.clone(),
                    std::slice::from_ref(&declaration)
                )
                .await
                .is_ok()
        );
        declaration.constrained_sampling = Some(crate::ToolConstraint::JsonSchema {
            strict: crate::StrictToolPolicy::Require,
        });
        assert!(
            model
                .prepare_tool_dispatch(&request, std::slice::from_ref(&declaration), &context)
                .await
                .is_err()
        );
        assert!(
            model
                .stream_detailed_with_tool_declarations(
                    Uuid::nil(),
                    Uuid::nil(),
                    "id",
                    request.clone(),
                    std::slice::from_ref(&declaration)
                )
                .await
                .is_err()
        );
        assert!(
            model
                .stream_detailed_summary_with_tool_declarations(
                    Uuid::nil(),
                    Uuid::nil(),
                    request.clone(),
                    std::slice::from_ref(&declaration)
                )
                .await
                .is_err()
        );
        declaration.spec.name = "changed".into();
        assert!(
            model
                .stream_detailed_with_tool_declarations(
                    Uuid::nil(),
                    Uuid::nil(),
                    "id",
                    request,
                    &[declaration]
                )
                .await
                .is_err()
        );
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "status", content = "detail", rename_all = "snake_case")]
pub enum Outcome {
    Succeeded(String),
    /// Successful text output with journaled details excluded from model context.
    SucceededWithDetails {
        output: String,
        details: Value,
    },
    Failed(String),
    /// A patched text result with independent model content, metadata and error status.
    TextResult {
        output: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        is_error: bool,
    },
    /// Text sent to the model with a separate structured result for event consumers.
    TextResultWithStructuredContent {
        output: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        structured_content: Value,
        is_error: bool,
    },
    Skipped(String),
    /// An effect may have occurred. Only an authoritative reconciliation can clear this state.
    Unknown(String),
    /// A remote job was accepted and needs an authoritative terminal result.
    Pending {
        reference: String,
    },
    Truncated {
        original_bytes: usize,
    },
    Structured {
        data: Value,
        attachments: Vec<AttachmentRef>,
    },
    /// Structured output with metadata retained outside model-facing content.
    StructuredWithDetails {
        data: Value,
        attachments: Vec<AttachmentRef>,
        details: Value,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttachmentRef {
    /// A host-owned reference, never an access token or a signed download URL.
    pub id: String,
    pub media_type: String,
}

const MCP_PROJECTION_MARKER: &str = "piRsMcpProjection";
const MCP_PROJECTION_ORIGIN: &str = "piRsMcpProjectionOrigin";
const MCP_LINK_SOURCE: &str = "piRsLinkSource";
pub(crate) const MCP_RESOURCE_READER: &str = "piRsResourceReader";

fn marked_mcp_projection_origin(value: &Value) -> Option<&Value> {
    let fields = value.as_object()?;
    if fields.len() == 1 {
        fields.get(MCP_PROJECTION_ORIGIN)
    } else {
        None
    }
}

fn resource_links(data: &Value) -> impl Iterator<Item = &Value> {
    data.get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "resource_link" && block["uri"].is_string())
}

fn is_mcp_reader_name(name: &str) -> bool {
    fn reader_member(name: &str) -> bool {
        name.strip_prefix("mcp__")
            .and_then(|name| name.rsplit_once("__"))
            .and_then(|(_, member)| member.strip_prefix("read_resource"))
            .is_some_and(|suffix| suffix.trim_start_matches("_resource").is_empty())
    }

    // A hash alone is ambiguous. Only truncation to the public 64-byte
    // limit can remove the logical reader member from a generated alias.
    name.starts_with("mcp__")
        && name.len() <= 64
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && (reader_member(name)
            || name.rsplit_once('_').is_some_and(|(stem, hash)| {
                (name.len() == 64 || reader_member(stem))
                    && hash.len() == 8
                    && hash
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }))
}

impl Outcome {
    /// Find the MCP adapter's resource-link field in either journal representation.
    #[doc(hidden)]
    pub fn mcp_projection_field(&self) -> Option<&'static str> {
        let (data, details) = match self {
            Self::Structured { data, .. } => (data, None),
            Self::StructuredWithDetails { data, details, .. } => (data, Some(details)),
            _ => return None,
        };
        let (field, _) = Self::mcp_projection_origin_in(data)?;
        let marked = marked_mcp_projection_origin(&data[field]).is_some()
            || details
                .and_then(Value::as_object)
                .filter(|fields| fields.len() == 1)
                .and_then(|fields| fields.get(MCP_PROJECTION_MARKER))
                .and_then(Value::as_str)
                == Some(field);
        marked.then_some(field)
    }

    /// Validate a recorded origin against its MCP response shape.
    #[doc(hidden)]
    pub fn mcp_projection_origin_in(data: &Value) -> Option<(&'static str, &Value)> {
        resource_links(data).next()?;
        let origin = Self::mcp_projection_origin(data.get(MCP_LINK_SOURCE)?);
        origin
            .as_array()
            .filter(|parts| parts.len() == 2 && parts.iter().all(Value::is_string))?;
        Some((MCP_LINK_SOURCE, origin))
    }

    /// Read the origin in either journal representation.
    #[doc(hidden)]
    pub fn mcp_projection_origin(value: &Value) -> &Value {
        marked_mcp_projection_origin(value).unwrap_or(value)
    }

    pub(crate) fn retain_mcp_projection_on_details_change(&self, data: &mut Value) {
        // Store the marker with the reserved field before replacing its details.
        if let Some(origin) = self
            .mcp_projection_field()
            .and_then(|field| data.get_mut(field))
            && marked_mcp_projection_origin(origin).is_none()
        {
            *origin = serde_json::json!({(MCP_PROJECTION_ORIGIN): origin.take()});
        }
    }

    pub(crate) fn reconcile_mcp_projection_after_hook(&self, updated: &mut Self) {
        let (original, original_details) = match self {
            Self::Structured { data, .. } => (data, None),
            Self::StructuredWithDetails { data, details, .. } => (data, Some(details)),
            _ => return,
        };
        let Some(field) = self.mcp_projection_field() else {
            return;
        };
        let origin = &original[field];
        let (data, details) = match updated {
            Self::Structured { data, .. } => (data, None),
            Self::StructuredWithDetails { data, details, .. } => (data, Some(details)),
            _ => return,
        };
        let same_origin = data.get(field).is_some_and(|value| {
            Self::mcp_projection_origin(value) == Self::mcp_projection_origin(origin)
        });
        let same_payload = resource_links(original).eq(resource_links(data));
        // mcp_projection_field already validated the exact marker. A
        // wrapped origin leaves the hook's details entirely application-owned.
        let carries_original_details_marker = marked_mcp_projection_origin(origin).is_none();

        let retains_details = original_details == details.as_deref();
        if same_origin && same_payload {
            if !retains_details || !carries_original_details_marker {
                self.retain_mcp_projection_on_details_change(data);
            }
            return;
        }

        // Remove the inherited origin, leaving a replacement value intact.
        if same_origin && let Some(fields) = data.as_object_mut() {
            fields.shift_remove(field);
        }
        if retains_details
            && carries_original_details_marker
            && let Some(details) = details.and_then(Value::as_object_mut)
        {
            details.shift_remove(MCP_PROJECTION_MARKER);
        }
    }

    pub(crate) fn drop_embedded_mcp_projection(&mut self) -> bool {
        let Some(field) = self.mcp_projection_field() else {
            return false;
        };
        let data = match self {
            Self::Structured { data, .. } | Self::StructuredWithDetails { data, .. } => data,
            _ => return false,
        };
        let Some(fields) = data.as_object_mut() else {
            return false;
        };
        if fields
            .get(field)
            .and_then(marked_mcp_projection_origin)
            .is_none()
        {
            return false;
        }
        fields.shift_remove(field);
        true
    }

    pub fn is_error(&self) -> bool {
        match self {
            Self::Failed(_) | Self::Skipped(_) | Self::Unknown(_) => true,
            Self::TextResult { is_error, .. }
            | Self::TextResultWithStructuredContent { is_error, .. } => *is_error,
            Self::Structured { data, .. } | Self::StructuredWithDetails { data, .. } => {
                data["isError"] == true
            }
            _ => false,
        }
    }

    /// Whether this outcome contains structured tool data.
    pub fn is_structured(&self) -> bool {
        matches!(
            self,
            Self::Structured { .. } | Self::StructuredWithDetails { .. }
        )
    }

    /// Lossy projection for older native executable protocols.
    pub fn legacy_text_result(&self) -> Self {
        match self {
            Self::TextResult {
                output,
                details,
                is_error: false,
            } => match details {
                Some(details) => Self::SucceededWithDetails {
                    output: output.clone(),
                    details: details.clone(),
                },
                None => Self::Succeeded(output.clone()),
            },
            Self::TextResult {
                output,
                is_error: true,
                ..
            } => Self::Failed(output.clone()),
            Self::TextResultWithStructuredContent {
                output,
                details,
                is_error,
                ..
            } => Self::TextResult {
                output: output.clone(),
                details: details.clone(),
                is_error: *is_error,
            }
            .legacy_text_result(),
            _ => self.clone(),
        }
    }

    /// Project the structured-result extension to the existing text-result protocol.
    pub fn protocol_text_result(&self) -> Self {
        match self {
            Self::TextResultWithStructuredContent {
                output,
                details,
                is_error,
                ..
            } => Self::TextResult {
                output: output.clone(),
                details: details.clone(),
                is_error: *is_error,
            },
            _ => self.clone(),
        }
    }

    pub fn tool_content(&self) -> String {
        match self {
            Self::Succeeded(output) | Self::SucceededWithDetails { output, .. } => output.clone(),
            Self::Failed(reason) => format!("Tool failed: {reason}"),
            Self::TextResult { output, .. }
            | Self::TextResultWithStructuredContent { output, .. } => output.clone(),
            Self::Skipped(reason) => format!("Tool did not start: {reason}"),
            Self::Unknown(reason) => format!("Tool outcome unknown: {reason}"),
            Self::Pending { .. } => "Tool operation is still pending".into(),
            Self::Truncated { original_bytes } => format!(
                "Tool succeeded. Output omitted ({original_bytes} bytes exceeded the limit)."
            ),
            Self::Structured { data, attachments }
            | Self::StructuredWithDetails {
                data, attachments, ..
            } => serde_json::json!({ "data": data, "attachments": attachments }).to_string(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Invocation {
    pub operation_id: Uuid,
    pub call: ToolCall,
}

/// A tool result and an optional replacement for its owning extension state.
/// Both are committed together; the state is excluded from model-facing output.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolReply {
    pub outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<ExtensionState>,
}
impl From<Outcome> for ToolReply {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            state: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ExtensionState {
    pub version: u32,
    pub data: Value,
}

/// User-initiated shell output, retained even when excluded from model context.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BashExecution {
    pub command: String,
    #[serde(default)]
    pub output: String,
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub cancelled: bool,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub full_output_path: Option<String>,
    #[serde(default)]
    pub exclude_from_context: bool,
}
impl BashExecution {
    /// Human-readable truncation status for a shell result, including the
    /// retained output path when one is available.
    pub fn truncation_note(&self) -> Option<String> {
        self.truncated.then(|| {
            self.full_output_path
                .as_deref()
                .filter(|path| !path.is_empty())
                .map_or_else(
                    || "Output truncated".into(),
                    |path| format!("Output truncated. Full output: {path}"),
                )
        })
    }

    /// Keep save failure detail only when output is missing and no complete file exists.
    #[doc(hidden)]
    pub fn output_save_error<'a>(&self, error: Option<&'a str>) -> Option<&'a str> {
        if !self.truncated || self.full_output_path.is_some() {
            return None;
        }
        let error = error.filter(|error| !error.is_empty())?;
        let mut end = error.len().min(4096);
        while !error.is_char_boundary(end) {
            end -= 1;
        }
        Some(&error[..end])
    }

    pub fn context_text(&self) -> String {
        let mut text = format!("Ran `{}`\n", self.command);
        if self.output.is_empty() {
            text.push_str("(no output)");
        } else {
            text.push_str(&format!("```\n{}\n```", self.output));
        }
        if self.cancelled {
            text.push_str("\n\n(command cancelled)");
        } else if let Some(code) = self.exit_code.filter(|code| *code != 0) {
            text.push_str(&format!("\n\nCommand exited with code {code}"));
        }
        if let Some(note) = self.truncation_note() {
            text.push_str(&format!("\n\n[{note}]"));
        }
        text
    }
}
