//! Provider-facing projection helpers for durable tool results.
use crate::model::DurableToolRequest;
use pi_rs_core::{Error, ImageContent, Message, Result};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Host-supplied model input descriptors; unknown models retain image support.
#[derive(Clone, Default)]
pub struct ModelInputs(BTreeMap<String, crate::images::ModelImageProfile>);
impl ModelInputs {
    pub fn insert(&mut self, model: impl Into<String>, descriptor: &Value) -> Result<()> {
        let model = model.into();
        let inputs = descriptor
            .get("input")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::Config("model descriptor requires input array".into()))?;
        if model.is_empty()
            || inputs
                .iter()
                .any(|v| !matches!(v.as_str(), Some("text" | "image")))
        {
            return Err(Error::Config("invalid model input descriptor".into()));
        }
        let mut limits = crate::images::ImageLimitsCatalog::default();
        limits
            .insert(model.clone(), descriptor)
            .map_err(Error::Config)?;
        let profile = crate::images::ModelImageProfile {
            supports_images: inputs.iter().any(|v| v == "image"),
            limits: limits.limits(&model),
        };
        self.0.insert(model, profile);
        Ok(())
    }
    pub fn profile(
        &self,
        adapter_id: &str,
        model: &str,
    ) -> Option<crate::images::ModelImageProfile> {
        self.0
            .get(model)
            .copied()
            .or_else(|| crate::images::builtin_model_image_profile(adapter_id, model))
    }
}
/// Wrap an existing request without assuming any legacy tool status.
pub fn wrap_durable(request: &crate::model::DurableRequest) -> crate::model::ProviderResultRequest {
    crate::model::ProviderResultRequest {
        request: crate::model::DurableToolRequest {
            request: request.clone(),
            tool_blocks: Default::default(),
        },
        tool_errors: Default::default(),
    }
}
pub fn wrap_plain(request: &pi_rs_core::ModelRequest) -> crate::model::ProviderResultRequest {
    wrap_durable(&crate::model::DurableRequest {
        request: request.clone(),
        blocks: Default::default(),
    })
}
/// Apply the same non-vision projection as the runtime to an isolated request.
/// This is idempotent when the runtime has already projected the request.
pub fn project_request(
    request: &crate::model::ProviderResultRequest,
    profile: Option<crate::images::ModelImageProfile>,
) -> crate::model::ProviderResultRequest {
    let mut request = request.clone();
    if profile.is_some_and(|p| !p.supports_images) {
        let durable = &mut request.request;
        crate::images::project_nonvision_request(
            &mut durable.request.request,
            &mut durable.request.blocks,
            &mut durable.tool_blocks,
        );
    }
    request
}
#[derive(Clone, Debug)]
pub enum Block {
    Text(String),
    Image {
        image: ImageContent,
        detail: Option<String>,
    },
}
// Native read stores its text and image inside the Outcome envelope. Only
// unwrap when the blocks carry the entire payload, including any line note.
fn ordered_image_payload(outcome: &Value) -> Option<&[Value]> {
    if !outcome["attachments"].as_array()?.is_empty() || outcome["data"].as_object()?.len() != 1 {
        return None;
    }
    let blocks = outcome["data"]["content"].as_array()?;
    if !blocks.iter().any(|block| block["type"] == "image")
        || !blocks.iter().all(|block| {
            let Some(object) = block.as_object() else {
                return false;
            };
            match block["type"].as_str() {
                Some("text") => object.len() == 2 && block["text"].is_string(),
                Some("image") => {
                    object.len() == 3
                        && block["data"]
                            .as_str()
                            .is_some_and(|data| data.len() <= 8 * 1024 * 1024)
                        && matches!(
                            block["mimeType"].as_str(),
                            Some("image/png" | "image/jpeg" | "image/gif" | "image/webp")
                        )
                }
                _ => false,
            }
        })
    {
        return None;
    }
    Some(blocks)
}

pub(crate) fn ordered_image_blocks(outcome: &Value, note: &str) -> Option<Vec<Value>> {
    let blocks = ordered_image_payload(outcome)?;
    // A historical envelope that cannot be decoded can still be kept as text.
    validate_inline_tool_images(&outcome["data"]).ok()?;
    let mut blocks = blocks.to_vec();
    if !note.is_empty() {
        blocks.push(json!({"type":"text", "text":note}));
    }
    Some(blocks)
}

fn leading_plain_text(blocks: &[Value]) -> Option<&str> {
    let first = blocks.first()?;
    if first.as_object()?.len() != 2 || first["type"] != "text" {
        return None;
    }
    first["text"].as_str()
}

pub(crate) fn validate_structured_replacement_images(
    output: &[Value],
    data: &Value,
    attachments: &[Value],
) -> Result<()> {
    if data["content"].is_array() {
        let projection = json!({"data": data, "attachments": attachments}).to_string();
        if crate::runtime::leading_tool_projection_matches(output, &projection) {
            validate_inline_tool_images(data)?;
        }
    }
    Ok(())
}

pub(crate) fn validate_inline_tool_images(data: &Value) -> Result<()> {
    if let Some(blocks) = data["content"].as_array() {
        // A reference has no inline data. Its metadata stays in the envelope.
        for block in blocks {
            if block["type"] == "image" && block.get("data").is_some() {
                decode_image(block)?;
            }
        }
    }
    Ok(())
}

fn leading_structured_image_blocks(
    blocks: &[Value],
    is_structured: Option<bool>,
) -> Option<Vec<Value>> {
    if is_structured != Some(true) {
        return None;
    }
    let (outcome, note) = pi_rs_core::tool_output_envelope(leading_plain_text(blocks)?)?;
    ordered_image_blocks(&outcome, note)
}

pub(crate) fn expand_bound_tool_images(blocks: &mut Vec<Value>, is_structured: Option<bool>) {
    if let Some(leading) = leading_structured_image_blocks(blocks, is_structured) {
        blocks.splice(..1, leading);
    }
}

/// Read exact blocks or the legacy string representation. Unknown metadata is
/// rejected; no provider request is allowed to discard it silently.
pub fn blocks(
    request: &DurableToolRequest,
    index: usize,
    allow_detail: bool,
) -> Result<Vec<Block>> {
    let Message::Tool {
        content,
        is_structured,
        ..
    } = request
        .request
        .request
        .messages
        .get(index)
        .ok_or_else(|| Error::Config("invalid tool result index".into()))?
    else {
        return Err(Error::Config("invalid tool result".into()));
    };
    if let Some(binding) = request.tool_blocks.get(&index) {
        if let Some(leading) = leading_structured_image_blocks(&binding.blocks, *is_structured) {
            return decode_blocks(leading.iter().chain(&binding.blocks[1..]), allow_detail);
        }
        return decode_blocks(&binding.blocks, allow_detail);
    }
    if *is_structured == Some(false) {
        return Ok(vec![Block::Text(content.clone())]);
    }
    if let Some((outcome, note)) = pi_rs_core::tool_output_envelope(content) {
        if let Some(blocks) = ordered_image_blocks(&outcome, note) {
            return decode_blocks(&blocks, allow_detail);
        }
        if validate_inline_tool_images(&outcome["data"]).is_err() {
            return Ok(vec![Block::Text(content.clone())]);
        }
    } else if is_structured.is_none() {
        // An old plain read can contain arbitrary JSON, including data.content.
        return Ok(vec![Block::Text(content.clone())]);
    }
    let (text, images) = pi_rs_core::extract_tool_images(content.clone());
    if images.iter().any(|image| image.validate().is_err()) {
        return Ok(vec![Block::Text(content.clone())]);
    }
    let mut result = vec![Block::Text(text)];
    for image in images {
        result.push(Block::Image {
            image,
            detail: None,
        });
    }
    Ok(result)
}

fn decode_image(value: &Value) -> Result<ImageContent> {
    let image = ImageContent {
        data: value["data"]
            .as_str()
            .ok_or_else(|| Error::Config("invalid image".into()))?
            .into(),
        mime_type: value["mimeType"]
            .as_str()
            .ok_or_else(|| Error::Config("invalid image".into()))?
            .into(),
    };
    image.validate()?;
    Ok(image)
}

fn decode_blocks<'a>(
    values: impl IntoIterator<Item = &'a Value>,
    allow_detail: bool,
) -> Result<Vec<Block>> {
    let mut result = Vec::new();
    for value in values {
        let obj = value
            .as_object()
            .ok_or_else(|| Error::Config("invalid tool block".into()))?;
        match value["type"].as_str() {
            Some("text") if obj.len() == 2 => result.push(Block::Text(
                value["text"]
                    .as_str()
                    .ok_or_else(|| Error::Config("invalid tool text".into()))?
                    .to_owned(),
            )),
            Some("image")
                if obj.keys().all(|k| {
                    ["type", "data", "mimeType"].contains(&k.as_str())
                        || (allow_detail && k == "detail")
                }) =>
            {
                let image = decode_image(value)?;
                let detail = match obj.get("detail") {
                    None => None,
                    Some(d) if matches!(d.as_str(), Some("low" | "high" | "auto")) => {
                        Some(d.as_str().unwrap().into())
                    }
                    _ => return Err(Error::Config("invalid image detail".into())),
                };
                result.push(Block::Image { image, detail });
            }
            _ => return Err(Error::Config("unsupported tool block metadata".into())),
        }
    }
    Ok(result)
}
/// Match upstream's replacement of each contiguous run of images.
pub fn omit_images(blocks: Vec<Block>, placeholder: &str) -> Vec<Block> {
    let mut result = Vec::new();
    let mut previous_placeholder = false;
    for block in blocks {
        match block {
            Block::Image { .. } => {
                if !previous_placeholder {
                    result.push(Block::Text(placeholder.into()));
                }
                previous_placeholder = true;
            }
            Block::Text(text) => {
                previous_placeholder = text == placeholder;
                result.push(Block::Text(text));
            }
        }
    }
    result
}
pub fn has_text(text: &str) -> bool {
    !text
        .trim_matches(|c: char| (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}')
        .is_empty()
}
