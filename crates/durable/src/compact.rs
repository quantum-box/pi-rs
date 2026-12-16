//! Pure compaction preparation and application, plus an optional model invocation.
//!
//! The host owns request identity, durable intent/result commits, concurrency
//! control, recovery and usage settlement. Persist a preparation before invoking
//! the model and atomically compare the current context when committing apply.

use std::collections::HashSet;

use pi_rs_core::{CancellationToken, Error, Message, Model, ModelRequest, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::model::{CompletedGeneration, collect_generation};

const SUMMARIZATION_SYSTEM_PROMPT: &str = r#"You are a context summarization assistant. Your task is to read a conversation between a user and an AI assistant, then produce a structured summary following the exact format specified.

Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output the structured summary."#;
const SUMMARIZATION_PROMPT: &str = r#"The messages above are a conversation to summarize. Create a structured context checkpoint summary that another LLM will use to continue the work. If the conversation starts with an earlier summary, preserve its information and fold the newer messages into it.

Use this EXACT format:

## Goal
[What is the user trying to accomplish? Can be multiple items if the session covers different tasks.]

## Constraints & Preferences
- [Any constraints, preferences, or requirements mentioned by user]
- [Or "(none)" if none were mentioned]

## Progress
### Done
- [x] [Completed tasks/changes]

### In Progress
- [ ] [Current work]

### Blocked
- [Issues preventing progress, if any]

## Key Decisions
- **[Decision]**: [Brief rationale]

## Next Steps
1. [Ordered list of what should happen next]

## Critical Context
- [Any data, examples, or references needed to continue]
- [Or "(none)" if not applicable]

Keep each section concise. Preserve exact file paths, function names, and error messages."#;

fn summary_prompt(transcript: &str, instructions: Option<&str>) -> String {
    let focus = instructions
        .map(|text| format!("\n\nAdditional focus: {text}"))
        .unwrap_or_default();
    format!("<conversation>\n{transcript}\n</conversation>\n\n{SUMMARIZATION_PROMPT}{focus}")
}

/// A pinned input snapshot. Treat this value as opaque; persist it for recovery.
#[derive(Clone, Debug, PartialEq)]
pub struct Preparation {
    source: Vec<Message>,
    retry_provider_errors: bool,
    system_end: usize,
    first_kept: usize,
    request: ModelRequest,
    instructions: Option<String>,
    // None is reserved for standalone and legacy preparations. Runtime-owned
    // preparations bind to the context generation before being committed.
    context_generation: Option<Uuid>,
    retained_target: Option<RetainedTarget>,
    source_blocks:
        Option<std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>>,
}

// Remote derive keeps the legacy object shape without cloning its transcript.
// The retry bit is represented solely by the outer, versioned discriminator.
#[derive(Serialize, Deserialize)]
#[serde(remote = "Preparation")]
struct PreparationFields {
    source: Vec<Message>,
    #[serde(skip)]
    retry_provider_errors: bool,
    system_end: usize,
    first_kept: usize,
    request: ModelRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context_generation: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retained_target: Option<RetainedTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_blocks:
        Option<std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>>,
}

impl Serialize for Preparation {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        if self.retry_provider_errors {
            if !serializer.is_human_readable() {
                return Err(serde::ser::Error::custom(
                    "retryable compaction requires a human-readable format",
                ));
            }
            #[derive(Serialize)]
            struct Retryable<'a> {
                #[serde(with = "PreparationFields")]
                retryable_v1: &'a Preparation,
            }
            Retryable { retryable_v1: self }.serialize(serializer)
        } else {
            PreparationFields::serialize(self, serializer)
        }
    }
}

impl<'de> Deserialize<'de> for Preparation {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        if !deserializer.is_human_readable() {
            return PreparationFields::deserialize(deserializer);
        }
        deserializer.deserialize_struct(
            "Preparation",
            &[
                "source",
                "system_end",
                "first_kept",
                "request",
                "instructions",
                "context_generation",
                "retained_target",
                "source_blocks",
            ],
            PreparationVisitor {
                allow_wrapper: true,
            },
        )
    }
}

struct PreparationVisitor {
    allow_wrapper: bool,
}

impl<'de> serde::de::Visitor<'de> for PreparationVisitor {
    type Value = Preparation;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a compaction preparation")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        sequence: A,
    ) -> std::result::Result<Preparation, A::Error> {
        if !self.allow_wrapper {
            return Err(serde::de::Error::custom(
                "retryable preparation must be a map",
            ));
        }
        PreparationFields::deserialize(serde::de::value::SeqAccessDeserializer::new(sequence))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Preparation, A::Error> {
        use serde::de::{DeserializeSeed, Error, IgnoredAny};
        struct Payload;
        impl<'de> DeserializeSeed<'de> for Payload {
            type Value = Preparation;
            fn deserialize<D: serde::Deserializer<'de>>(
                self,
                d: D,
            ) -> std::result::Result<Preparation, D::Error> {
                d.deserialize_map(PreparationVisitor {
                    allow_wrapper: false,
                })
            }
        }
        let mut source = None;
        let mut system_end = None;
        let mut first_kept = None;
        let mut request = None;
        let mut instructions = None;
        let mut context_generation = None;
        let mut retained_target = None;
        let mut source_blocks = None;
        let mut wrapper = None;
        let mut fields = 0usize;
        macro_rules! field {
            ($slot:ident, $name:literal) => {{
                if $slot.is_some() {
                    return Err(A::Error::duplicate_field($name));
                }
                $slot = Some(map.next_value()?);
            }};
        }
        while let Some(key) = map.next_key::<String>()? {
            fields += 1;
            match key.as_str() {
                "source" => field!(source, "source"),
                "system_end" => field!(system_end, "system_end"),
                "first_kept" => field!(first_kept, "first_kept"),
                "request" => field!(request, "request"),
                "instructions" => field!(instructions, "instructions"),
                "context_generation" => field!(context_generation, "context_generation"),
                "retained_target" => field!(retained_target, "retained_target"),
                "source_blocks" => field!(source_blocks, "source_blocks"),
                "retry_provider_errors" => {
                    return Err(A::Error::custom("invalid compaction retry representation"));
                }
                "retryable_v1" if self.allow_wrapper => {
                    if wrapper.is_some() {
                        return Err(A::Error::duplicate_field("retryable_v1"));
                    }
                    wrapper = Some(map.next_value_seed(Payload)?);
                }
                "retryable_v1" => return Err(A::Error::custom("nested compaction retry wrapper")),
                _ if key.starts_with("retryable_") => {
                    return Err(A::Error::custom("unsupported compaction retry version"));
                }
                _ if !self.allow_wrapper => {
                    return Err(A::Error::custom("unknown retryable preparation field"));
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        if let Some(mut preparation) = wrapper {
            if fields != 1 {
                return Err(A::Error::custom("ambiguous compaction retry wrapper"));
            }
            preparation.retry_provider_errors = true;
            return Ok(preparation);
        }
        Ok(Preparation {
            source: source.ok_or_else(|| A::Error::missing_field("source"))?,
            retry_provider_errors: false,
            system_end: system_end.ok_or_else(|| A::Error::missing_field("system_end"))?,
            first_kept: first_kept.ok_or_else(|| A::Error::missing_field("first_kept"))?,
            request: request.ok_or_else(|| A::Error::missing_field("request"))?,
            instructions: instructions.unwrap_or(None),
            context_generation: context_generation.unwrap_or(None),
            retained_target: retained_target.unwrap_or(None),
            source_blocks: source_blocks.unwrap_or(None),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct RetainedTarget {
    pub source: crate::transcript::Cursor,
    pub id: Uuid,
    #[serde(default)]
    pub reset_id: Option<Uuid>,
}

/// Result retains the exact preparation and usage/metadata for the host to commit.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct CompactionResult {
    preparation: Preparation,
    pub generation: CompletedGeneration,
}

fn invalid(message: &str) -> Error {
    Error::Session(message.into())
}

/// Reject orphan/duplicate results and calls spanning an intervening message.
/// An unfinished final tool batch is allowed and remains verbatim in the tail.
fn validate(messages: &[Message]) -> Result<()> {
    let mut pending = HashSet::new();
    let mut seen = HashSet::new();
    let mut non_system = false;
    for message in messages {
        match message {
            Message::System { .. } if !non_system => continue,
            Message::System { .. } => {
                return Err(invalid("system message after conversation start"));
            }
            Message::Tool { call_id, .. } => {
                if !pending.remove(call_id) {
                    return Err(invalid("orphan or duplicate tool result"));
                }
            }
            Message::Assistant { calls, .. } => {
                if !pending.is_empty() {
                    return Err(invalid("missing tool results"));
                }
                for call in calls {
                    if call.id.is_empty() || !seen.insert(call.id.clone()) {
                        return Err(invalid("empty or duplicate tool call id"));
                    }
                    pending.insert(call.id.clone());
                }
            }
            Message::User { .. } | Message::UserWithImages { .. } => {
                if !pending.is_empty() {
                    return Err(invalid("user message before tool results"));
                }
            }
        }
        non_system = true;
    }
    Ok(())
}

fn is_user(message: &Message) -> bool {
    matches!(
        message,
        Message::User { .. } | Message::UserWithImages { .. }
    )
}

/// Select a prefix ending at a user-turn boundary. The latest user request,
/// images, tool calls and their results are retained verbatim. `keep_recent_tokens`
/// is an approximate byte/4 budget, not a model tokenizer or a hard maximum.
/// Returns `None` when no older complete turn can be removed.
pub fn prepare(
    messages: &[Message],
    model: impl Into<String>,
    max_output_tokens: u32,
    keep_recent_tokens: usize,
    instructions: Option<&str>,
) -> Result<Option<Preparation>> {
    prepare_inner(
        messages,
        model.into(),
        max_output_tokens,
        keep_recent_tokens,
        instructions,
        None,
    )
}

pub(crate) fn prepare_with_blocks(
    messages: &[Message],
    model: String,
    max_output_tokens: u32,
    keep_recent_tokens: usize,
    instructions: Option<&str>,
    blocks: &std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>,
) -> Result<Option<Preparation>> {
    prepare_inner(
        messages,
        model,
        max_output_tokens,
        keep_recent_tokens,
        instructions,
        Some(blocks),
    )
}

pub(crate) fn estimate_block_tokens(binding: &crate::transcript::MessageContentBlocks) -> u64 {
    let chars = binding.blocks.iter().fold(0u64, |n, block| {
        let count = match block.get("type").and_then(|v| v.as_str()) {
            Some("text") => block
                .get("text")
                .and_then(|v| v.as_str())
                .map_or(0, |s| s.encode_utf16().count() as u64),
            Some("image") => 4800,
            _ => 0,
        };
        n.saturating_add(count)
    });
    chars.div_ceil(4)
}

fn prepare_inner(
    messages: &[Message],
    model: String,
    max_output_tokens: u32,
    keep_recent_tokens: usize,
    instructions: Option<&str>,
    blocks: Option<&std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>>,
) -> Result<Option<Preparation>> {
    validate(messages)?;
    let system_end = messages
        .iter()
        .take_while(|m| matches!(m, Message::System { .. }))
        .count();
    let Some(latest_user) = messages.iter().rposition(is_user) else {
        return Ok(None);
    };
    let mut bytes = 0usize;
    let mut budget_start = messages.len();
    for (index, message) in messages
        .iter()
        .enumerate()
        .rev()
        .take(messages.len() - system_end)
    {
        if bytes >= keep_recent_tokens.saturating_mul(4) {
            break;
        }
        let message_bytes = if let Some(binding) = blocks.and_then(|blocks| blocks.get(&index)) {
            usize::try_from(estimate_block_tokens(binding).saturating_mul(4)).unwrap_or(usize::MAX)
        } else {
            serde_json::to_vec(message)?.len()
        };
        if budget_start != messages.len()
            && bytes.saturating_add(message_bytes) > keep_recent_tokens.saturating_mul(4)
        {
            break;
        }
        bytes = bytes.saturating_add(message_bytes);
        budget_start = index;
    }
    let desired = latest_user.min(budget_start);
    // Start at the first complete user turn at or after the budget boundary;
    // keeping an older assistant without its user would split a turn.
    let first_kept = (desired..=latest_user).find(|&i| is_user(&messages[i]));
    let Some(first_kept) = first_kept.filter(|&i| i > system_end) else {
        return Ok(None);
    };
    // Match upstream's text projection: image and reasoning blocks are not
    // included in the summary, while visible text and tool activity are.
    let transcript = serialize_summary_source(&messages[system_end..first_kept], None)?;
    let prompt = summary_prompt(&transcript, instructions);
    Ok(Some(Preparation {
        retry_provider_errors: false,
        source: messages.to_vec(),
        system_end,
        first_kept,
        instructions: instructions.map(str::to_owned),
        context_generation: None,
        retained_target: None,
        source_blocks: None,
        request: ModelRequest {
            model,
            max_output_tokens,
            tools: vec![],
            messages: vec![
                Message::System {
                    content: SUMMARIZATION_SYSTEM_PROMPT.into(),
                },
                Message::User { content: prompt },
            ],
        },
    }))
}

/// Serialize visible conversation content in upstream's role-marked form.
/// Block indices, when present, are relative to `messages`.
fn serialize_summary_source(
    messages: &[Message],
    blocks: Option<&std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>>,
) -> Result<String> {
    if blocks.is_some_and(|map| map.iter().any(|(index, binding)| {
        binding.message_id.is_nil()
            || !matches!(messages.get(*index), Some(Message::User { content } | Message::Tool { content, .. }) if content.is_empty())
            || crate::content::UserContent::from_yield(serde_json::Value::Array(binding.blocks.clone()), false).is_none()
    })) {
        return Err(invalid("invalid summary block binding"));
    }
    let mut parts = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        match message {
            Message::User { content } | Message::UserWithImages { content, .. } => {
                let text = if let Some(binding) = blocks.and_then(|map| map.get(&index)) {
                    if !matches!(message, Message::User { content } if content.is_empty())
                        || crate::content::UserContent::from_yield(
                            serde_json::Value::Array(binding.blocks.clone()),
                            false,
                        )
                        .is_none()
                    {
                        return Err(invalid("invalid summary block binding"));
                    }
                    binding
                        .blocks
                        .iter()
                        .filter_map(|block| {
                            (block.get("type").and_then(|v| v.as_str()) == Some("text"))
                                .then(|| block.get("text").and_then(|v| v.as_str()))
                                .flatten()
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                } else {
                    content.clone()
                };
                if !text.is_empty() {
                    parts.push(format!("[User]: {text}"));
                }
            }
            Message::Assistant { content, calls, .. } => {
                if !content.is_empty() {
                    parts.push(format!("[Assistant]: {content}"));
                }
                if !calls.is_empty() {
                    let calls = calls
                        .iter()
                        .map(|call| -> Result<String> {
                            let value =
                                serde_json::from_str::<serde_json::Value>(&call.arguments).ok();
                            let args =
                                if let Some(object) = value.as_ref().and_then(|v| v.as_object()) {
                                    object
                                        .iter()
                                        .map(|(key, value)| {
                                            Ok(format!("{key}={}", serde_json::to_string(value)?))
                                        })
                                        .collect::<Result<Vec<_>>>()?
                                        .join(", ")
                                } else {
                                    // Core permits opaque tool arguments that upstream's
                                    // typed object cannot express; retain those verbatim.
                                    call.arguments.clone()
                                };
                            Ok(format!("{}({args})", call.name))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    parts.push(format!("[Assistant tool calls]: {}", calls.join("; ")));
                }
            }
            Message::Tool { content, .. } => {
                let text = if let Some(binding) = blocks.and_then(|map| map.get(&index)) {
                    binding
                        .blocks
                        .iter()
                        .filter_map(|block| {
                            (block.get("type").and_then(|v| v.as_str()) == Some("text"))
                                .then(|| block.get("text").and_then(|v| v.as_str()))
                                .flatten()
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                } else {
                    content.clone()
                };
                if !text.is_empty() {
                    // JavaScript counts UTF-16 code units for its truncation limit.
                    let units = text.encode_utf16().count();
                    let text = if units > 2000 {
                        let mut prefix = String::new();
                        let mut used = 0;
                        for ch in text.chars() {
                            if used + ch.len_utf16() > 2000 {
                                break;
                            }
                            used += ch.len_utf16();
                            prefix.push(ch);
                        }
                        format!(
                            "{prefix}\n\n[... {} more characters truncated]",
                            units - used
                        )
                    } else {
                        text
                    };
                    parts.push(format!("[Tool result]: {text}"));
                }
            }
            Message::System { .. } => {}
        }
    }
    Ok(parts.join("\n\n"))
}

impl Preparation {
    pub(crate) fn with_provider_retry(mut self) -> Self {
        self.retry_provider_errors = true;
        self
    }
    pub(crate) fn retries_provider_errors(&self) -> bool {
        self.retry_provider_errors
    }
    pub(crate) fn has_blocks(&self) -> bool {
        self.source_blocks.is_some()
    }
    pub(crate) fn has_tool_blocks(&self) -> bool {
        self.source_blocks.as_ref().is_some_and(|blocks| {
            blocks
                .keys()
                .any(|index| matches!(self.source.get(*index), Some(Message::Tool { .. })))
        })
    }
    pub(crate) fn source_matches(&self, messages: &[Message]) -> bool {
        self.source == messages
    }
    pub(crate) fn bind_blocks(
        mut self,
        blocks: &std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>,
    ) -> Result<Self> {
        let source: std::collections::BTreeMap<_, _> = blocks
            .range(self.system_end..self.first_kept)
            .map(|(i, b)| (i - self.system_end, b.clone()))
            .collect();
        let transcript = serialize_summary_source(
            &self.source[self.system_end..self.first_kept],
            Some(&source),
        )?;
        let prompt = summary_prompt(&transcript, self.instructions.as_deref());
        self.request.messages[1] = Message::User { content: prompt };
        self.source_blocks = Some(blocks.clone());
        Ok(self)
    }
    pub(crate) fn matches_blocks(
        &self,
        messages: &[Message],
        blocks: &std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>,
        generation: Option<Uuid>,
    ) -> bool {
        self.source_blocks.as_ref().is_some_and(|source| {
            self.context_generation == generation && messages == self.source && blocks == source
        })
    }
    pub(crate) fn first_kept(&self) -> usize {
        self.first_kept
    }
    pub(crate) fn bind_target(
        mut self,
        source: crate::transcript::Cursor,
        id: Uuid,
        reset_id: Option<Uuid>,
    ) -> Self {
        self.retained_target = Some(RetainedTarget {
            source,
            id,
            reset_id,
        });
        self
    }
    pub(crate) fn bind_context(mut self, generation: Uuid) -> Self {
        self.context_generation = Some(generation);
        self
    }
    pub(crate) fn summarized_range(&self) -> std::ops::Range<usize> {
        self.system_end..self.first_kept
    }

    pub(crate) fn hook_input(
        &self,
        reason: crate::extension::CompactionReason,
    ) -> crate::extension::CompactionInput {
        crate::extension::CompactionInput {
            reason,
            messages: self.source[self.summarized_range()].to_vec(),
            input_entries: Default::default(),
            content_blocks: self
                .source_blocks
                .as_ref()
                .map(|blocks| {
                    blocks
                        .range(self.system_end..self.first_kept)
                        .map(|(index, binding)| (index - self.system_end, binding.clone()))
                        .collect()
                })
                .unwrap_or_default(),
            first_kept: self.first_kept,
            instructions: self.instructions.clone(),
        }
    }

    /// Exact, tool-free request to persist alongside caller-provided identities.
    pub fn request(&self) -> &ModelRequest {
        &self.request
    }

    /// Validate a completed generation before treating it as a compaction result.
    pub fn finish(self, generation: CompletedGeneration) -> Result<CompactionResult> {
        if generation.content.trim().is_empty()
            || !generation.calls.is_empty()
            || matches!(
                generation.metadata.finish_reason.as_deref(),
                Some("length" | "error" | "cancelled" | "canceled")
            )
        {
            return Err(Error::Model(
                "invalid or incomplete compaction summary".into(),
            ));
        }
        Ok(CompactionResult {
            preparation: self,
            generation,
        })
    }

    /// Invoke the summary-specific Model entry point; partial output is discarded.
    pub async fn summarize<M: Model + ?Sized>(
        self,
        model: &M,
        request_id: Uuid,
        session_id: Uuid,
        cancel: &CancellationToken,
    ) -> Result<CompactionResult> {
        let generation = self
            .collect_summary(model, request_id, session_id, cancel)
            .await?;
        self.finish(generation)
    }

    pub(crate) async fn collect_summary<M: Model + ?Sized>(
        &self,
        model: &M,
        request_id: Uuid,
        session_id: Uuid,
        cancel: &CancellationToken,
    ) -> Result<CompletedGeneration> {
        collect_generation(
            model.stream_for_summary(request_id, session_id, self.request.clone()),
            cancel,
            |_| {},
        )
        .await
    }
}

impl CompactionResult {
    pub(crate) fn retries_provider_errors(&self) -> bool {
        self.preparation.retries_provider_errors()
    }
    pub(crate) fn has_blocks(&self) -> bool {
        self.preparation.source_blocks.is_some()
    }
    pub(crate) fn matches_blocks(
        &self,
        messages: &[Message],
        blocks: &std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>,
        generation: Option<Uuid>,
    ) -> bool {
        self.preparation
            .matches_blocks(messages, blocks, generation)
    }
    pub(crate) fn matches_blocks_prefix(
        &self,
        messages: &[Message],
        blocks: &std::collections::BTreeMap<usize, crate::transcript::MessageContentBlocks>,
        generation: Option<Uuid>,
    ) -> bool {
        let p = &self.preparation;
        p.source_blocks.as_ref().is_some_and(|source| {
            p.context_generation == generation
                && messages.starts_with(&p.source)
                && blocks == source
        })
    }
    pub(crate) fn retained_target(&self) -> Option<&RetainedTarget> {
        self.preparation.retained_target.as_ref()
    }
    pub(crate) fn source_matches(&self, messages: &[Message]) -> bool {
        self.preparation.source == messages
    }
    pub(crate) fn retained_range(&self) -> (usize, usize) {
        (self.preparation.system_end, self.preparation.first_kept)
    }
    /// Apply at a host-proven retained occurrence in the current context.
    /// The host must validate the occurrence and atomically commit the result.
    pub(crate) fn apply_at_target(
        &self,
        current: &[Message],
        first_kept: usize,
    ) -> Result<(Vec<Message>, (usize, usize))> {
        let p = &self.preparation;
        if p.system_end > p.first_kept
            || p.first_kept >= p.source.len()
            || p.first_kept == p.system_end
            || !is_user(&p.source[p.first_kept])
            || p.source[..p.system_end]
                .iter()
                .any(|m| !matches!(m, Message::System { .. }))
        {
            return Err(invalid("invalid compaction preparation"));
        }
        validate(&p.source)?;
        validate(current)?;
        let system_end = current
            .iter()
            .take_while(|m| matches!(m, Message::System { .. }))
            .count();
        if first_kept < system_end || first_kept >= current.len() || !is_user(&current[first_kept])
        {
            return Err(invalid("invalid retained compaction target"));
        }
        if self.generation.content.trim().is_empty()
            || !self.generation.calls.is_empty()
            || matches!(
                self.generation.metadata.finish_reason.as_deref(),
                Some("length" | "error" | "cancelled" | "canceled")
            )
        {
            return Err(Error::Model(
                "invalid or incomplete compaction summary".into(),
            ));
        }
        let mut result = current[..system_end].to_vec();
        result.push(Message::User {
            content: format!(
                "{SUMMARY_PREFIX}{}{SUMMARY_SUFFIX}",
                self.generation.content
            ),
        });
        result.extend_from_slice(&current[first_kept..]);
        validate(&result)?;
        Ok((result, (system_end, first_kept)))
    }
    /// A conservative check for a displaced selection. The host must compare
    /// and commit the settlement in the same transaction as any context edit.
    pub(crate) fn is_stale(&self, current: &[Message], generation: Option<Uuid>) -> bool {
        self.preparation.context_generation != generation
            || !current.starts_with(&self.preparation.source)
    }
    /// Check the durable context identity as well as the message snapshot.
    /// A legacy preparation is valid only while the context is also legacy.
    pub(crate) fn apply_in_context(
        &self,
        current: &[Message],
        generation: Option<Uuid>,
    ) -> Result<Vec<Message>> {
        if self.preparation.context_generation != generation {
            return Err(invalid("stale compaction context generation"));
        }
        self.apply(current)
    }
    /// Apply to the same snapshot or an append-only extension. The host must make
    /// this check and its durable commit atomic against concurrent mutations.
    pub fn apply(&self, current: &[Message]) -> Result<Vec<Message>> {
        let p = &self.preparation;
        // Persisted data is untrusted: avoid invalid indices and forged requests.
        if p.system_end > p.first_kept
            || p.first_kept >= p.source.len()
            || p.first_kept == p.system_end
            || !is_user(&p.source[p.first_kept])
            || p.source[..p.system_end]
                .iter()
                .any(|m| !matches!(m, Message::System { .. }))
            || !current.starts_with(&p.source)
        {
            return Err(invalid("stale or invalid compaction preparation"));
        }
        validate(current)?;
        if self.generation.content.trim().is_empty()
            || !self.generation.calls.is_empty()
            || matches!(
                self.generation.metadata.finish_reason.as_deref(),
                Some("length" | "error" | "cancelled" | "canceled")
            )
        {
            return Err(Error::Model(
                "invalid or incomplete compaction summary".into(),
            ));
        }
        let mut result = current[..p.system_end].to_vec();
        result.push(Message::User {
            content: format!(
                "{SUMMARY_PREFIX}{}{SUMMARY_SUFFIX}",
                self.generation.content
            ),
        });
        result.extend_from_slice(&current[p.first_kept..]);
        validate(&result)?;
        Ok(result)
    }
}

const SUMMARY_PREFIX: &str = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
const SUMMARY_SUFFIX: &str = "\n</summary>";

pub(crate) fn summary_text(content: &str) -> Option<&str> {
    content
        .strip_prefix(SUMMARY_PREFIX)?
        .strip_suffix(SUMMARY_SUFFIX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{StreamExt, stream};
    use pi_rs_core::{ModelEvent, ModelMetadata, ModelStream, ToolCall, Usage};
    use std::sync::Mutex;

    fn user(s: &str) -> Message {
        Message::User { content: s.into() }
    }
    fn assistant(calls: Vec<ToolCall>) -> Message {
        Message::Assistant {
            content: String::new(),
            calls,
            replay: None,
        }
    }
    fn call(id: &str) -> ToolCall {
        ToolCall {
            id: id.into(),
            name: "read".into(),
            arguments: "{}".into(),
        }
    }
    fn history() -> Vec<Message> {
        vec![
            Message::System {
                content: "system".into(),
            },
            user("old"),
            assistant(vec![call("a"), call("b")]),
            Message::Tool {
                is_error: false,
                is_structured: None,
                call_id: "b".into(),
                content: "B".into(),
            },
            Message::Tool {
                is_error: false,
                is_structured: None,
                call_id: "a".into(),
                content: "A".into(),
            },
            user("latest"),
            assistant(vec![call("c")]),
        ]
    }
    fn completed(text: &str) -> CompletedGeneration {
        CompletedGeneration {
            content: text.into(),
            calls: vec![],
            usage: None,
            metadata: ModelMetadata::default(),
        }
    }
    fn prep(h: &[Message]) -> Preparation {
        prepare(h, "test", 100, 0, None).unwrap().unwrap()
    }

    #[test]
    fn preserves_latest_and_pending_tools_and_allows_append() {
        let h = history();
        let p = prep(&h);
        assert!(p.request.tools.is_empty());
        let r = p.finish(completed("checkpoint")).unwrap();
        let mut current = h.clone();
        current.push(Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "c".into(),
            content: "C".into(),
        });
        let output = r.apply(&current).unwrap();
        assert_eq!(output[0], h[0]);
        assert_eq!(&output[2..], &current[5..]);
        assert!(matches!(&output[1], Message::User { content } if content.contains("checkpoint")));
        assert_eq!(
            serde_json::from_str::<CompactionResult>(&serde_json::to_string(&r).unwrap()).unwrap(),
            r
        );
    }

    #[test]
    fn ordered_block_budget_counts_text_and_fixed_image_cost() {
        let messages = vec![user(&"x".repeat(9000)), user(""), user("latest")];
        let binding = crate::transcript::MessageContentBlocks {
            message_id: Uuid::new_v4(),
            blocks: vec![
                serde_json::json!({"type":"text","text":"🦀🦀"}),
                serde_json::json!({"type":"image","data":"x".repeat(100000),"mimeType":"image/png"}),
            ],
        };
        assert_eq!(estimate_block_tokens(&binding), 1201);
        let blocks = std::collections::BTreeMap::from([(1, binding)]);
        assert_eq!(
            prepare_with_blocks(&messages, "test".into(), 100, 1000, None, &blocks)
                .unwrap()
                .unwrap()
                .first_kept(),
            2
        );
        assert_eq!(
            prepare_with_blocks(&messages, "test".into(), 100, 1500, None, &blocks)
                .unwrap()
                .unwrap()
                .first_kept(),
            1
        );
    }

    #[test]
    fn summary_prompts_match_upstream_and_preserve_optional_focus() {
        assert_eq!(
            SUMMARIZATION_SYSTEM_PROMPT,
            include_str!("../tests/fixtures/upstream-compaction-system.txt")
        );
        assert_eq!(
            SUMMARIZATION_PROMPT,
            include_str!("../tests/fixtures/upstream-compaction-instructions.txt")
        );
        for instructions in [None, Some(""), Some("keep paths")] {
            let p = prepare(&history(), "test", 100, 0, instructions)
                .unwrap()
                .unwrap();
            assert_eq!(
                p.request().messages[0],
                Message::System {
                    content: SUMMARIZATION_SYSTEM_PROMPT.into()
                }
            );
            let expected = summary_prompt(
                &serialize_summary_source(&history()[1..5], None).unwrap(),
                instructions,
            );
            assert_eq!(
                p.request().messages[1],
                Message::User {
                    content: expected.clone()
                }
            );
            assert_eq!(
                expected.contains("\n\nAdditional focus: "),
                instructions.is_some()
            );
        }
    }

    #[test]
    fn summary_projection_matches_upstream_content_roles() {
        let image = pi_rs_core::ImageContent {
            data: "aGk=".into(),
            mime_type: "image/png".into(),
        };
        let messages = vec![
            user(""),
            Message::UserWithImages {
                content: "caption".into(),
                images: vec![image],
            },
            Message::Assistant {
                content: "answer".into(),
                calls: vec![ToolCall {
                    id: "x".into(),
                    name: "read".into(),
                    arguments: r#"{"path":"a"}"#.into(),
                }],
                replay: None,
            },
            Message::Tool {
                is_error: false,
                is_structured: None,
                call_id: "x".into(),
                content: "result".into(),
            },
        ];
        let bindings = std::collections::BTreeMap::from([(
            0,
            crate::transcript::MessageContentBlocks {
                message_id: Uuid::new_v4(),
                blocks: vec![
                    serde_json::json!({"type":"text","text":"first"}),
                    serde_json::json!({"type":"image","data":"aGk=","mimeType":"image/png"}),
                    serde_json::json!({"type":"text","text":"second"}),
                ],
            },
        )]);
        assert_eq!(
            serialize_summary_source(&messages, Some(&bindings)).unwrap(),
            "[User]: first\nsecond\n\n[User]: caption\n\n[Assistant]: answer\n\n[Assistant tool calls]: read(path=\"a\")\n\n[Tool result]: result"
        );
        let text = serialize_summary_source(
            &[Message::Tool {
                is_error: false,
                is_structured: None,
                call_id: "x".into(),
                content: "a".repeat(2003),
            }],
            None,
        )
        .unwrap();
        assert!(text.ends_with("\n\n[... 3 more characters truncated]"));
        let opaque = Message::Assistant {
            content: String::new(),
            calls: vec![ToolCall {
                id: "opaque".into(),
                name: "legacy".into(),
                arguments: "not-json".into(),
            }],
            replay: None,
        };
        assert_eq!(
            serialize_summary_source(&[opaque], None).unwrap(),
            "[Assistant tool calls]: legacy(not-json)"
        );
    }

    #[test]
    fn tool_block_summary_keeps_text_and_omits_images() {
        let messages = vec![Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "call".into(),
            content: String::new(),
        }];
        let mut binding = crate::transcript::MessageContentBlocks {
            message_id: Uuid::new_v4(),
            blocks: vec![
                serde_json::json!({"type":"text", "text":"before"}),
                serde_json::json!({"type":"image", "data":"secret-base64", "mimeType":"image/png"}),
                serde_json::json!({"type":"text", "text":"after"}),
            ],
        };
        let mut map = std::collections::BTreeMap::from([(0, binding.clone())]);
        assert_eq!(
            serialize_summary_source(&messages, Some(&map)).unwrap(),
            "[Tool result]: before\nafter"
        );
        assert_eq!(
            estimate_block_tokens(&binding),
            ("before".len() as u64 + 4800 + "after".len() as u64).div_ceil(4)
        );
        binding.blocks = vec![serde_json::json!({"type":"text", "text":"x".repeat(2003)})];
        map.insert(0, binding.clone());
        assert!(
            serialize_summary_source(&messages, Some(&map))
                .unwrap()
                .ends_with("\n\n[... 3 more characters truncated]")
        );
        binding.blocks =
            vec![serde_json::json!({"type":"image", "data":"aGk=", "mimeType":"image/png"})];
        map.insert(0, binding);
        assert_eq!(serialize_summary_source(&messages, Some(&map)).unwrap(), "");
        let conflicting = vec![Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "call".into(),
            content: "hidden".into(),
        }];
        assert!(serialize_summary_source(&conflicting, Some(&map)).is_err());
    }

    #[test]
    fn preparation_uses_upstream_visible_text_projection() {
        let messages = vec![
            Message::UserWithImages {
                content: "old caption".into(),
                images: vec![pi_rs_core::ImageContent {
                    data: "aGk=".into(),
                    mime_type: "image/png".into(),
                }],
            },
            assistant(vec![]),
            user("latest"),
        ];
        let prep = prep(&messages);
        let Message::User { content } = &prep.request().messages[1] else {
            panic!("summary prompt")
        };
        assert!(content.contains("[User]: old caption"));
        assert!(!content.contains("aGk="));
        assert!(!content.contains("[images omitted]"));
    }

    #[test]
    fn rejects_stale_and_inconsistent_tool_history() {
        let h = history();
        let result = prep(&h).finish(completed("ok")).unwrap();
        let mut changed = h.clone();
        changed[1] = user("changed");
        assert!(result.apply(&changed).is_err());
        let mut bad = h.clone();
        bad.push(Message::Tool {
            is_error: false,
            is_structured: None,
            call_id: "other".into(),
            content: "".into(),
        });
        assert!(result.apply(&bad).is_err());
        let mut bad = h.clone();
        bad.remove(4);
        assert!(prepare(&bad, "m", 1, 0, None).is_err());
        let mut bad = h;
        bad[2] = assistant(vec![call("a"), call("a")]);
        assert!(prepare(&bad, "m", 1, 0, None).is_err());
    }

    #[test]
    fn respects_budget_and_rejects_bad_completion() {
        let h = history();
        assert!(prepare(&h, "m", 1, usize::MAX, None).unwrap().is_none());
        assert!(prepare(&[user("only")], "m", 1, 0, None).unwrap().is_none());
        assert!(prep(&h).finish(completed("  ")).is_err());
        let mut truncated = completed("partial");
        truncated.metadata.finish_reason = Some("length".into());
        assert!(prep(&h).finish(truncated).is_err());
        let mut tools = completed("bad");
        tools.calls.push(call("x"));
        assert!(prep(&h).finish(tools).is_err());
    }

    #[test]
    fn runtime_context_guard_survives_serialization_and_accepts_legacy_preparations() {
        let history = history();
        let generation = Uuid::new_v4();
        let result = prep(&history)
            .bind_context(generation)
            .finish(completed("summary"))
            .unwrap();
        let mut value = serde_json::to_value(&result).unwrap();
        let restored: CompactionResult = serde_json::from_value(value.clone()).unwrap();
        assert!(
            restored
                .apply_in_context(&history, Some(generation))
                .is_ok()
        );
        assert!(
            restored
                .apply_in_context(&history, Some(Uuid::new_v4()))
                .is_err()
        );
        assert!(restored.apply_in_context(&history, None).is_err());
        value["preparation"]
            .as_object_mut()
            .unwrap()
            .remove("context_generation");
        let legacy: CompactionResult = serde_json::from_value(value).unwrap();
        assert!(legacy.apply_in_context(&history, None).is_ok());
        assert!(legacy.apply_in_context(&history, Some(generation)).is_err());
    }

    #[test]
    fn instructions_survive_serialization_and_old_preparations_load() {
        let p = prepare(&history(), "m", 100, 0, Some("keep test names"))
            .unwrap()
            .unwrap();
        let restored: Preparation =
            serde_json::from_value(serde_json::to_value(&p).unwrap()).unwrap();
        assert_eq!(
            restored
                .hook_input(crate::extension::CompactionReason::Manual)
                .instructions
                .as_deref(),
            Some("keep test names")
        );
        assert!(
            matches!(&restored.request().messages[1], Message::User { content } if content.contains("keep test names"))
        );
        let mut old = serde_json::to_value(&p).unwrap();
        old.as_object_mut().unwrap().remove("instructions");
        let old: Preparation = serde_json::from_value(old).unwrap();
        assert_eq!(
            old.hook_input(crate::extension::CompactionReason::Manual)
                .instructions,
            None
        );
    }

    #[test]
    fn retry_preparation_has_one_versioned_representation_and_survives_result() {
        let plain = prep(&history());
        let legacy = serde_json::to_value(&plain).unwrap();
        assert!(legacy.get("source").is_some());
        assert!(legacy.get("retryable_v1").is_none());
        assert_eq!(
            serde_json::from_value::<Preparation>(legacy.clone()).unwrap(),
            plain
        );

        let retry = plain.clone().with_provider_retry();
        let value = serde_json::to_value(&retry).unwrap();
        assert_eq!(value.as_object().unwrap().len(), 1);
        assert!(value["retryable_v1"].get("source").is_some());
        assert!(value["retryable_v1"].get("retry_provider_errors").is_none());
        assert_eq!(
            serde_json::from_value::<Preparation>(value.clone()).unwrap(),
            retry
        );
        let result = retry.finish(completed("summary")).unwrap();
        let saved = serde_json::to_value(&result).unwrap();
        assert_eq!(saved["preparation"], value);
        assert_eq!(
            serde_json::from_value::<CompactionResult>(saved).unwrap(),
            result
        );

        let mut dual = legacy;
        dual["retryable_v1"] = value["retryable_v1"].clone();
        assert!(serde_json::from_value::<Preparation>(dual.clone()).is_err());
        dual.as_object_mut().unwrap().remove("retryable_v1");
        dual["retryable_v2"] = value["retryable_v1"].clone();
        assert!(serde_json::from_value::<Preparation>(dual).is_err());
        let mut unknown = value.clone();
        unknown["retryable_v1"]["future"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Preparation>(unknown).is_err());
        let mut flat = value["retryable_v1"].clone();
        flat["retry_provider_errors"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Preparation>(flat.clone()).is_err());
        assert!(
            serde_json::from_value::<Preparation>(serde_json::json!({"retryable_v1": flat}))
                .is_err()
        );
        assert!(
            serde_json::from_value::<Preparation>(
                serde_json::json!({"retryable_v2": value["retryable_v1"]})
            )
            .is_err()
        );
    }

    #[test]
    fn preparation_rejects_duplicate_fields_and_uses_legacy_nonhuman_deserializer() {
        use serde::de::{Error as _, IntoDeserializer};

        let plain = prep(&history());
        let value = serde_json::to_value(&plain).unwrap();
        let json = serde_json::to_string(&value).unwrap();
        let duplicated = format!("{{\"source\":[],{}", &json[1..]);
        assert!(
            serde_json::from_str::<Preparation>(&duplicated)
                .unwrap_err()
                .to_string()
                .contains("duplicate field")
        );
        let duplicated_optional = format!(
            "{{\"instructions\":null,\"instructions\":null,{}",
            &json[1..]
        );
        assert!(
            serde_json::from_str::<Preparation>(&duplicated_optional)
                .unwrap_err()
                .to_string()
                .contains("duplicate field")
        );
        let wrapped = serde_json::to_value(plain.clone().with_provider_retry()).unwrap();
        let repeated_wrapper = format!(
            "{{\"retryable_v1\":{},\"retryable_v1\":{}}}",
            wrapped["retryable_v1"], wrapped["retryable_v1"]
        );
        assert!(
            serde_json::from_str::<Preparation>(&repeated_wrapper)
                .unwrap_err()
                .to_string()
                .contains("duplicate field")
        );

        // A non-self-describing deserializer may implement deserialize_struct
        // but not deserialize_any; do not route legacy values through Value.
        struct NonHuman(serde_json::Value);
        impl<'de> serde::Deserializer<'de> for NonHuman {
            type Error = serde_json::Error;
            fn is_human_readable(&self) -> bool {
                false
            }
            fn deserialize_any<V: serde::de::Visitor<'de>>(
                self,
                _: V,
            ) -> std::result::Result<V::Value, Self::Error> {
                Err(Self::Error::custom("deserialize_any unsupported"))
            }
            fn deserialize_struct<V: serde::de::Visitor<'de>>(
                self,
                name: &'static str,
                fields: &'static [&'static str],
                visitor: V,
            ) -> std::result::Result<V::Value, Self::Error> {
                self.0
                    .into_deserializer()
                    .deserialize_struct(name, fields, visitor)
            }
            serde::forward_to_deserialize_any! {
                bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map enum identifier ignored_any
            }
        }
        assert_eq!(Preparation::deserialize(NonHuman(value)).unwrap(), plain);
    }

    #[test]
    fn legacy_positional_preparation_is_accepted_but_retry_payload_is_map_only() {
        let plain = prep(&history());
        let value = serde_json::to_value(&plain).unwrap();
        let positional = serde_json::json!([
            value["source"],
            value["system_end"],
            value["first_kept"],
            value["request"],
            value["instructions"],
            value["context_generation"],
            value["retained_target"],
            value["source_blocks"]
        ]);
        assert_eq!(
            serde_json::from_value::<Preparation>(positional.clone()).unwrap(),
            plain
        );
        assert!(
            serde_json::from_value::<Preparation>(serde_json::json!({"retryable_v1": positional}))
                .is_err()
        );
    }

    #[test]
    fn empty_and_absent_instructions_remain_distinct_across_recovery() {
        for instructions in [None, Some(""), Some("  ")] {
            let preparation = prepare(&history(), "m", 100, 0, instructions)
                .unwrap()
                .unwrap();
            let restored: Preparation =
                serde_json::from_slice(&serde_json::to_vec(&preparation).unwrap()).unwrap();
            assert_eq!(
                restored
                    .hook_input(crate::extension::CompactionReason::Manual)
                    .instructions
                    .as_deref(),
                instructions
            );
            assert_eq!(restored.request(), preparation.request());
        }
        assert!(
            prepare(&[], "m", 100, 0, Some("anything"))
                .unwrap()
                .is_none()
        );
        assert!(
            prepare(&[user("only")], "m", 100, 0, Some("anything"))
                .unwrap()
                .is_none()
        );
    }

    struct Stub(Mutex<Option<(Uuid, Uuid, ModelRequest)>>);
    #[async_trait::async_trait]
    impl Model for Stub {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            panic!("summary route required")
        }
        async fn stream_for_summary(
            &self,
            id: Uuid,
            session: Uuid,
            request: ModelRequest,
        ) -> Result<ModelStream> {
            *self.0.lock().unwrap() = Some((id, session, request));
            Ok(stream::iter(vec![
                Ok(ModelEvent::Text("summary".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: Some(Usage {
                        input_tokens: 2,
                        output_tokens: 3,
                    }),
                }),
            ])
            .boxed())
        }
    }
    #[tokio::test]
    async fn uses_summary_route_and_keeps_usage() {
        let stub = Stub(Mutex::new(None));
        let p = prep(&history());
        let (id, session) = (Uuid::new_v4(), Uuid::new_v4());
        let expected = p.request().clone();
        let result = p
            .summarize(&stub, id, session, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(*stub.0.lock().unwrap(), Some((id, session, expected)));
        assert_eq!(result.generation.usage.unwrap().output_tokens, 3);
    }
}
