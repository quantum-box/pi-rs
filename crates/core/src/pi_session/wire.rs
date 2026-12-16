//! Serialization shared by Pi session transcripts and native RPC.
use crate::{ModelMetadata, Outcome, ProviderReplay, ToolCall, Usage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const REPLAY_ORIGIN: &str = "pi-rs:pi-messages-origin";

pub fn tool_duration_ms(metadata: Option<&Value>) -> Option<u64> {
    metadata.and_then(|metadata| metadata["durationMs"].as_u64())
}

pub fn user_content(content: &str, images: &[crate::ImageContent]) -> Value {
    let mut blocks = vec![json!({"type":"text", "text":content})];
    blocks.extend(image_blocks(images));
    json!(blocks)
}

pub fn custom_message_value(message: &crate::CustomMessage, timestamp: i64) -> Value {
    let mut value = json!({
        "role":"custom", "customType":message.custom_type,
        "content":message.content, "display":message.display, "timestamp":timestamp,
    });
    if let Some(details) = &message.details {
        value["details"] = details.clone();
    }
    value
}

pub(super) fn append_user_images(content: &mut Value, images: &[crate::ImageContent]) {
    if let Some(blocks) = content.as_array_mut() {
        blocks.extend(image_blocks(images));
    } else {
        *content = user_content(content.as_str().unwrap_or_default(), images);
    }
}

fn image_blocks(images: &[crate::ImageContent]) -> impl Iterator<Item = Value> + '_ {
    images
        .iter()
        .map(|image| json!({"type":"image", "data":image.data, "mimeType":image.mime_type}))
}

pub fn tool_failed(outcome: &Outcome) -> bool {
    outcome.is_error()
}

pub fn tool_result_value(
    text: &str,
    outcome: Option<&Outcome>,
    is_structured: Option<bool>,
) -> Value {
    let mut result = json!({"content":tool_result_content(text, is_structured)});
    if matches!(outcome, Some(Outcome::Failed(_) | Outcome::Skipped(_))) {
        result["details"] = json!({});
    }
    if let Some(
        Outcome::SucceededWithDetails { details, .. }
        | Outcome::StructuredWithDetails { details, .. },
    ) = outcome
    {
        result["details"] = details.clone();
    }
    if let Some(
        Outcome::TextResult {
            details: Some(details),
            ..
        }
        | Outcome::TextResultWithStructuredContent {
            details: Some(details),
            ..
        },
    ) = outcome
    {
        result["details"] = details.clone();
    }
    if let Some(Outcome::TextResultWithStructuredContent {
        structured_content, ..
    }) = outcome
    {
        result["structuredContent"] = structured_content.clone();
    }
    result
}

pub fn add_codemode_usage(result: &mut Value, name: &str, outcome: Option<&Outcome>) {
    if name == "codemode"
        && let Some(usage) = outcome.and_then(ModelUsage::from_outcome)
    {
        result["usage"] = json!(usage);
    }
}

/// Project native content-block results as Pi events without changing the
/// separate model-facing native tool envelope.
pub fn tool_event_result_value(
    text: &str,
    outcome: Option<&Outcome>,
    is_structured: Option<bool>,
) -> Value {
    let mut result = tool_result_value(text, outcome, is_structured);
    if !crate::tool_content_is_structured(text, is_structured) {
        return result;
    }
    let Ok(envelope) = serde_json::from_str::<Value>(text) else {
        return result;
    };
    let Some(data) = envelope.get("data").and_then(Value::as_object) else {
        return result;
    };
    let mut content = Vec::new();
    let mut rejected = Vec::new();
    let blocks = data.get("content").and_then(Value::as_array);
    for (index, block) in blocks.into_iter().flatten().enumerate() {
        let valid = match block["type"].as_str() {
            Some("text") => block["text"].is_string(),
            Some("image") => {
                block["data"]
                    .as_str()
                    .is_some_and(|data| data.len() <= 8 * 1024 * 1024)
                    && block["mimeType"].is_string()
            }
            _ => false,
        };
        if valid {
            content.push(block.clone());
        } else {
            rejected.push(json!({"index":index,"block":block}));
        }
    }
    if let Some(blocks) = blocks
        && (!content.is_empty() || blocks.is_empty())
    {
        result["content"] = json!(content);
    }
    if let Some(structured_content) = data.get("structuredContent") {
        result["structuredContent"] = structured_content.clone();
    }
    if !rejected.is_empty() {
        result["nativeRejectedBlocks"] = json!(rejected);
    }
    // Preserve native fields that used to be present in the text envelope.
    let mut native = data.clone();
    native.remove("content");
    if let Some(attachments) = envelope
        .get("attachments")
        .filter(|value| value.as_array().is_some_and(|values| !values.is_empty()))
    {
        result["nativeAttachments"] = attachments.clone();
    }
    if !native.is_empty() {
        result["nativeData"] = Value::Object(native);
    }
    if let Some(fields) = envelope.as_object() {
        let mut extra = fields.clone();
        extra.remove("data");
        extra.remove("attachments");
        if !extra.is_empty() {
            result["nativeEnvelope"] = Value::Object(extra);
        }
    }
    result
}

pub fn is_pi_messages_replay(replay: &ProviderReplay) -> bool {
    replay
        .blocks
        .first()
        .is_some_and(|marker| marker["type"] == REPLAY_ORIGIN)
}

pub fn tool_call_value(call: &ToolCall) -> Value {
    let arguments = crate::parse_tool_arguments(&call.arguments);
    let mut value = json!({"type":"toolCall","id":call.id,"name":call.name,"arguments":arguments.as_ref().cloned().unwrap_or_else(|_| json!({}))});
    if let Err(error) = arguments {
        value["argumentsError"] = json!(error);
    }
    value
}

pub fn tool_result_content(text: &str, is_structured: Option<bool>) -> Vec<Value> {
    let (text, images) = if crate::tool_content_is_structured(text, is_structured) {
        crate::extract_tool_images(text.to_owned())
    } else {
        (text.to_owned(), Vec::new())
    };
    let mut content = vec![json!({"type":"text","text":text})];
    content.extend(
        images
            .into_iter()
            .map(|image| json!({"type":"image","data":image.data,"mimeType":image.mime_type})),
    );
    content
}

pub fn usage_value(usage: Usage, metadata: &ModelMetadata) -> Value {
    let read = metadata.cached_input_tokens.unwrap_or_default();
    let write = metadata.cache_creation_input_tokens.unwrap_or_default();
    let breakdown = metadata.cost_breakdown.clone().unwrap_or_default();
    let mut value = json!({
        "input":usage.input_tokens.saturating_sub(read).saturating_sub(write),
        "output":usage.output_tokens,"cacheRead":read,"cacheWrite":write,
        "totalTokens":usage.input_tokens.saturating_add(usage.output_tokens),
        "cost":{
            "input":breakdown.input,"output":breakdown.output,
            "cacheRead":breakdown.cache_read,"cacheWrite":breakdown.cache_write,
            "total":metadata.cost_usd.as_ref().and_then(serde_json::Number::as_f64).unwrap_or_default()
        },
    });
    if let Some(reasoning) = metadata.reasoning_output_tokens {
        value["reasoning"] = json!(reasoning);
    }
    if let Some(long) = metadata.cache_write_1h_tokens {
        value["cacheWrite1h"] = json!(long);
    }
    if let Some(from_provider) = metadata.cost_from_provider {
        value["cost"]["totalFromProvider"] = json!(from_provider);
    }
    value
}

/// Usage reported by provider operations invoked from a native script.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUsage {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_output: Option<u64>,
    pub total_tokens: u64,
    pub cost: ModelCost,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCost {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub total: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_from_provider: Option<bool>,
}

impl ModelUsage {
    pub fn from_outcome(outcome: &Outcome) -> Option<Self> {
        let data = match outcome {
            Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. } => data,
            _ => return None,
        };
        serde_json::from_value(data.get("usage")?.clone()).ok()
    }

    pub fn accumulate(total: &mut Option<Self>, usage: Self) {
        let Some(total) = total else {
            *total = Some(usage);
            return;
        };
        total.add(&usage);
    }

    pub fn add(&mut self, usage: &Self) {
        let sum_optional = |first: Option<u64>, second: Option<u64>| {
            first.or(second).map(|_| {
                first
                    .unwrap_or_default()
                    .saturating_add(second.unwrap_or_default())
            })
        };
        self.cache_write_1h = sum_optional(self.cache_write_1h, usage.cache_write_1h);
        self.reasoning = sum_optional(self.reasoning, usage.reasoning);
        self.image_output = sum_optional(self.image_output, usage.image_output);
        self.input = self.input.saturating_add(usage.input);
        self.output = self.output.saturating_add(usage.output);
        self.cache_read = self.cache_read.saturating_add(usage.cache_read);
        self.cache_write = self.cache_write.saturating_add(usage.cache_write);
        self.total_tokens = self.total_tokens.saturating_add(usage.total_tokens);
        self.cost.input += usage.cost.input;
        self.cost.output += usage.cost.output;
        self.cost.cache_read += usage.cost.cache_read;
        self.cost.cache_write += usage.cost.cache_write;
        self.cost.total += usage.cost.total;
        self.cost.total_from_provider = Some(
            self.cost.total_from_provider == Some(true)
                && usage.cost.total_from_provider == Some(true),
        );
    }
    pub fn measured(&self) -> bool {
        self.total_tokens != 0 || self.cost.total != 0.0
    }
}
