//! OpenRouter's dedicated image generation endpoint.
use pi_rs::{Error, Result};
use serde_json::{Value, json};

use super::{
    Entry,
    wire::{image_url, parse_image},
};

pub(super) fn payload(entry: &Entry, context: &Value, options: &Value) -> Result<Value> {
    let input = context["input"]
        .as_array()
        .filter(|items| !items.is_empty() && items.len() <= 64)
        .ok_or_else(|| Error::Config("image generation requires 1–64 input blocks".into()))?;
    let mut prompt_parts = Vec::new();
    let mut references = Vec::new();
    for block in input {
        match block["type"].as_str() {
            Some("text") if block["text"].is_string() => {
                prompt_parts.push(block["text"].as_str().unwrap_or_default());
            }
            Some("image") if entry.accepts_images() => references.push(
                json!({"type":"image_url","image_url":{"url":image_url(&parse_image(block)?)}}),
            ),
            Some("image") => {
                return Err(Error::Config(
                    "image model does not support image input".into(),
                ));
            }
            _ => return Err(Error::Config("invalid image generation input block".into())),
        }
    }
    let prompt = prompt_parts.join("\n\n");
    let prompt = prompt.trim();
    if prompt.is_empty() {
        return Err(Error::Config(
            "image generation requires a text prompt".into(),
        ));
    }
    let mut payload = json!({"model":entry.model.id,"prompt":prompt,"response_format":"b64_json"});
    for (option, field) in [("aspectRatio", "aspect_ratio"), ("size", "resolution")] {
        if let Some(value) = options[option].as_str() {
            payload[field] = json!(value);
        }
    }
    if !references.is_empty() {
        payload["input_references"] = json!(references);
    }
    Ok(payload)
}

pub(super) fn response(body: &Value) -> Result<Vec<Value>> {
    if body["error"].is_object() {
        if let Some(message) = body["error"]["message"]
            .as_str()
            .map(str::trim)
            .filter(|message| !message.is_empty())
        {
            return Err(Error::Model(message.into()));
        }
        if let Some(code) = body["error"]["code"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| body["error"]["code"].as_number().map(ToString::to_string))
        {
            return Err(Error::Model(format!("Provider error ({code})")));
        }
    }
    let images = body["data"]
        .as_array()
        .filter(|images| !images.is_empty())
        .ok_or_else(|| Error::Model("image provider returned no images".into()))?;
    let mut output = Vec::new();
    for image in images {
        let Some(data) = image["b64_json"].as_str().filter(|data| !data.is_empty()) else {
            continue;
        };
        let (mime_type, data) = data
            .strip_prefix("data:")
            .and_then(|data| data.split_once(";base64,"))
            .or_else(|| {
                image["media_type"]
                    .as_str()
                    .map(str::trim)
                    .filter(|mime_type| !mime_type.is_empty())
                    .map(|mime_type| (mime_type, data))
            })
            .ok_or_else(|| {
                Error::Model("image provider returned an image without a media type".into())
            })?;
        let block = json!({"type":"image","mimeType":mime_type,"data":data});
        parse_image(&block)?;
        output.push(block);
    }
    if output.is_empty() {
        return Err(Error::Model(
            "image provider returned no inline image data".into(),
        ));
    }
    Ok(output)
}
