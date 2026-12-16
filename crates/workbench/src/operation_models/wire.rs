//! System One classification and OpenRouter image request/response conversion.
use base64::Engine;
use pi_rs::{Error, Result};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{Api, Entry, ImageInput};

pub(super) const MAX_LOCAL_INPUT_IMAGES: u64 = 32;

fn classifier_envelope(entry: &Entry, mut body: Value) -> Value {
    if matches!(entry.api, Api::WorkersAiSystemOne) {
        body.as_object_mut()
            .expect("classifier request")
            .remove("model");
        json!({"model":entry.model.id,"input":body})
    } else {
        body
    }
}

pub(super) fn classifier_response(body: &Value) -> Result<&Value> {
    if body["success"] == false {
        return Err(Error::Model("Cloudflare Workers AI request failed".into()));
    }
    let result = body["result"]
        .as_object()
        .ok_or_else(|| Error::Model("invalid Cloudflare Workers AI response".into()))?;
    if result.contains_key("answers") {
        return Ok(&body["result"]);
    }
    if result.get("state").and_then(Value::as_str) != Some("Completed") {
        return Err(Error::Model(
            "Cloudflare Workers AI run did not complete".into(),
        ));
    }
    body["result"]["result"]
        .as_object()
        .map(|_| &body["result"]["result"])
        .ok_or_else(|| Error::Model("invalid Cloudflare Workers AI response".into()))
}

pub(super) fn image_parts(
    values: &Value,
    state_image_urls: bool,
) -> Result<Vec<pi_rs::ImageContent>> {
    if values.is_null() {
        return Ok(vec![]);
    }
    let values = values
        .as_array()
        .ok_or_else(|| Error::Config("images must be an array".into()))?;
    if values.len() as u64 > MAX_LOCAL_INPUT_IMAGES {
        return Err(Error::Config("too many model input images".into()));
    }
    values
        .iter()
        .map(|value| parse_image_with_mime_policy(value, state_image_urls))
        .collect()
}

pub(super) fn parse_image(value: &Value) -> Result<pi_rs::ImageContent> {
    parse_image_with_mime_policy(value, false)
}

fn parse_image_with_mime_policy(
    value: &Value,
    state_image_urls: bool,
) -> Result<pi_rs::ImageContent> {
    let image: pi_rs::ImageContent = serde_json::from_value(value.clone())
        .map_err(|_| Error::Config("invalid model image block".into()))?;
    let supported = if state_image_urls {
        // Preserve the MIME type and let the classifier validate the image format.
        image
            .mime_type
            .split_once('/')
            .is_some_and(|(kind, subtype)| {
                kind.eq_ignore_ascii_case("image")
                    && subtype.len() <= 127
                    && subtype
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && subtype
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"!#$&-^_.+".contains(&byte))
            })
    } else {
        matches!(
            image.mime_type.as_str(),
            "image/png" | "image/jpeg" | "image/webp" | "image/gif"
        )
    };
    if !supported
        || image.data.is_empty()
        || base64::engine::general_purpose::STANDARD
            .decode(&image.data)
            .is_err()
    {
        return Err(Error::Config(
            if state_image_urls {
                "model image must have a valid image MIME type and base64 data"
            } else {
                "model image must be a base64 PNG, JPEG, WebP or GIF"
            }
            .into(),
        ));
    }
    Ok(image)
}

pub(super) fn image_url(image: &pi_rs::ImageContent) -> String {
    format!("data:{};base64,{}", image.mime_type, image.data)
}

pub(super) fn classifier_context(context: &Value) -> Result<(&Value, &Map<String, Value>)> {
    let state = context
        .get("state")
        .filter(|state| state.is_object())
        .ok_or_else(|| Error::Config("classifier context.state must be an object".into()))?;
    let questions = context["questions"]
        .as_object()
        .filter(|questions| !questions.is_empty() && questions.len() <= 256)
        .ok_or_else(|| Error::Config("classifier context requires 1–256 questions".into()))?;
    for (id, question) in questions {
        let criteria = &question["criteria"];
        let valid = match question["type"].as_str() {
            Some("choice") => criteria.as_object().is_some_and(|criteria| {
                !criteria.is_empty() && criteria.values().all(Value::is_string)
            }),
            Some("score") => criteria.as_array().is_some_and(|criteria| {
                !criteria.is_empty() && criteria.iter().all(Value::is_string)
            }),
            Some("bool") => criteria["true"].is_string() && criteria["false"].is_string(),
            _ => false,
        };
        if !valid || !question["instructions"].is_string() {
            return Err(Error::Config(format!("invalid classifier question {id}")));
        }
    }
    Ok((state, questions))
}

pub(super) fn classifier_payload(entry: &Entry, context: &Value) -> Result<(Value, bool)> {
    let (state, questions) = classifier_context(context)?;
    if let Some(images) = context["images"].as_array()
        && let Some(max_images) = entry
            .model
            .input_limits
            .as_ref()
            .and_then(|limits| limits["images"]["maxPerRequest"].as_u64())
        && images.len() as u64 > max_images
    {
        return Err(Error::Config(format!(
            "classifier model {} accepts at most {max_images} images, got {}",
            entry.model.id,
            images.len()
        )));
    }
    let mut wire = questions.clone();
    for question in wire.values_mut() {
        if question["type"] == "bool" {
            question["type"] = json!("noul");
        }
    }
    let mut body = json!({"model":entry.model.id,"state":state,"questions":wire});
    let mode = entry.image_input();
    let images = image_parts(
        &context["images"],
        matches!(mode, ImageInput::StateImageUrls),
    )?;
    if images.is_empty() {
        return Ok((classifier_envelope(entry, body), false));
    }
    if !entry.accepts_images() {
        return Err(Error::Config(
            "classifier model does not support image input".into(),
        ));
    }
    match mode {
        ImageInput::Assets => {
            let mut assets = Map::new();
            let mut values = Vec::new();
            for (index, image) in images.iter().enumerate() {
                let format = match image.mime_type.as_str() {
                    "image/png" => "png",
                    "image/jpeg" => "jpeg",
                    _ => {
                        return Err(Error::Config(
                            "classifier assets require PNG or JPEG".into(),
                        ));
                    }
                };
                let name = format!("<image-{}>", index + 1);
                assets.insert(
                    name.clone(),
                    json!({"type":"image","format":format,"data_base64":image.data}),
                );
                values.push(json!(name));
            }
            values.push(state.clone());
            body["assets"] = json!(assets);
            body["state"] = json!(values);
        }
        ImageInput::StateImageUrls => {
            let mut values: Vec<_> = images
                .iter()
                .map(|image| json!({"type":"image_url","image_url":{"url":image_url(image)}}))
                .collect();
            values.push(state.clone());
            body["state"] = json!(values);
        }
        ImageInput::Images => {
            if images.iter().any(|image| image.mime_type == "image/gif") {
                return Err(Error::Config(
                    "classifier images require PNG, JPEG or WebP".into(),
                ));
            }
            body["images"] = json!(images.iter().map(image_url).collect::<Vec<_>>());
        }
    }
    let opt_in = entry
        .model
        .compat
        .send_image_opt_in_header
        .unwrap_or(!matches!(entry.api, Api::WorkersAiSystemOne) && !entry.openrouter_compat());
    Ok((classifier_envelope(entry, body), opt_in))
}

pub(super) fn classifier_answers(questions: &Value, answers: &Value) -> Result<Value> {
    let mut result = Map::new();
    for (id, question) in questions.as_object().into_iter().flatten() {
        let answer = &answers[id];
        let invalid = || Error::Model(format!("classifier returned an invalid answer for {id}"));
        let number = |field: &str| answer[field].as_f64().ok_or_else(invalid);
        let item = match (question["type"].as_str(), answer["type"].as_str()) {
            (Some("bool"), Some("noul")) => json!({"type":"bool","probability":number("noul")?}),
            (Some("score"), Some("score")) => {
                json!({"type":"score","score":number("score")?,"confidence":number("confidence")?})
            }
            (Some("choice"), Some("choice")) => {
                let choice = answer["choice"].as_str().ok_or_else(invalid)?;
                let probabilities = answer["probabilities"]
                    .as_object()
                    .filter(|values| values.values().all(Value::is_number))
                    .ok_or_else(invalid)?;
                json!({"type":"choice","choice":choice,"probabilities":probabilities,"confidence":number("confidence")?})
            }
            _ => return Err(invalid()),
        };
        result.insert(id.clone(), item);
    }
    Ok(json!(result))
}

pub(super) fn image_payload(entry: &Entry, context: &Value, options: &Value) -> Result<Value> {
    let input = context["input"]
        .as_array()
        .filter(|items| !items.is_empty() && items.len() <= 64)
        .ok_or_else(|| Error::Config("image generation requires 1–64 input blocks".into()))?;
    let mut content = Vec::new();
    for block in input {
        match block["type"].as_str() {
            Some("text") if block["text"].is_string() => {
                content.push(json!({"type":"text","text":block["text"]}))
            }
            Some("image") if entry.accepts_images() => content.push(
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
    let outputs_text = entry
        .model
        .output
        .as_ref()
        .is_some_and(|types| types.iter().any(|kind| kind == "text"));
    let mut payload = json!({
        "model":entry.model.id,"messages":[{"role":"user","content":content}],"stream":false,
        "modalities":if outputs_text { vec!["image","text"] } else { vec!["image"] }
    });
    let image_config: Map<_, _> = [("aspectRatio", "aspect_ratio"), ("size", "image_size")]
        .into_iter()
        .filter_map(|(option, field)| {
            options[option]
                .as_str()
                .map(|value| (field.into(), json!(value)))
        })
        .collect();
    if !image_config.is_empty() {
        payload["image_config"] = Value::Object(image_config);
    }
    Ok(payload)
}

pub(super) fn pi_image_payload(entry: &Entry, context: &Value, options: &Value) -> Result<Value> {
    let input = context["input"]
        .as_array()
        .filter(|blocks| !blocks.is_empty() && blocks.len() <= 64)
        .ok_or_else(|| Error::Config("image generation requires 1–64 input blocks".into()))?;
    let blocks = input
        .iter()
        .map(|block| match block["type"].as_str() {
            Some("text") if block["text"].is_string() => {
                Ok(json!({"type":"text","text":block["text"]}))
            }
            Some("image") if entry.accepts_images() => {
                let image = parse_image(block)?;
                Ok(json!({"type":"image","mimeType":image.mime_type,"data":image.data}))
            }
            Some("image") => Err(Error::Config(
                "image model does not support image input".into(),
            )),
            _ => Err(Error::Config("invalid image generation input block".into())),
        })
        .collect::<Result<Vec<_>>>()?;
    let mut payload = json!({"model":entry.model.id,"context":{"input":blocks}});
    let selected: Map<_, _> = ["aspectRatio", "size", "sessionId", "metadata"]
        .into_iter()
        .filter_map(|key| {
            options
                .get(key)
                .map(|value| (key.to_owned(), value.clone()))
        })
        .collect();
    if !selected.is_empty() {
        payload["options"] = Value::Object(selected);
    }
    Ok(payload)
}

pub(super) fn pi_image_output(output: &Value) -> Result<Value> {
    let blocks = output
        .as_array()
        .ok_or_else(|| Error::Model("Pi Image response is missing its output".into()))?;
    let blocks = blocks
        .iter()
        .map(|block| match block["type"].as_str() {
            Some("text") if block["text"].is_string() => {
                Ok(json!({"type":"text","text":block["text"]}))
            }
            Some("image") => {
                let image = parse_image(block)
                    .map_err(|_| Error::Model("Pi Image returned an invalid image block".into()))?;
                Ok(json!({"type":"image","mimeType":image.mime_type,"data":image.data}))
            }
            _ => Err(Error::Model(
                "Pi Image returned an invalid output block".into(),
            )),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Value::Array(blocks))
}

pub(super) fn image_output(body: &Value, blocks: &mut Vec<Value>) -> Result<()> {
    let choices = body["choices"]
        .as_array()
        .ok_or_else(|| Error::Model("image provider response is missing its choices".into()))?;
    let Some(choice) = choices.first() else {
        return Ok(());
    };
    let Some(message) = choice.get("message").filter(|message| message.is_object()) else {
        return Err(Error::Model(
            "image provider response is missing its message".into(),
        ));
    };
    if let Some(content) = message["content"].as_str().filter(|text| !text.is_empty()) {
        blocks.push(json!({"type":"text","text":content}));
    }
    // Pi treats a missing or null images field as empty. Strings are iterable
    // in JavaScript, but their characters have no image_url and are ignored.
    let images = match message.get("images") {
        None | Some(Value::Null | Value::String(_)) => &[][..],
        Some(Value::Array(images)) => images.as_slice(),
        Some(_) => {
            return Err(Error::Model(
                "image provider returned invalid images".into(),
            ));
        }
    };
    for image in images {
        if image.is_null() {
            return Err(Error::Model("image provider returned a null image".into()));
        }
        let Some((mime_type, data)) = image["image_url"]
            .as_str()
            .or_else(|| image["image_url"]["url"].as_str())
            .and_then(|url| url.strip_prefix("data:"))
            .and_then(|url| url.split_once(";base64,"))
        else {
            continue;
        };
        // Upstream ignores data URLs that do not have a nonempty MIME type and payload.
        if mime_type.is_empty()
            || mime_type.contains(';')
            || data.is_empty()
            || data.contains(['\n', '\r'])
        {
            continue;
        }
        let value = json!({"type":"image","mimeType":mime_type,"data":data});
        parse_image(&value)?;
        blocks.push(value);
    }
    Ok(())
}

pub(super) fn usage(entry: &Entry, raw: &Value) -> Option<Value> {
    let value = raw.as_object()?;
    let count = |name: &str| {
        value
            .get(name)
            .and_then(Value::as_u64)
            .unwrap_or_default()
            .min(u64::from(u32::MAX))
    };
    let (input, output, cache_read, cache_write) = match entry.api {
        Api::LlamaCppClassifier => return None,
        Api::PiClassifier | Api::PiDecision | Api::PiImage => {
            return super::pi_classifier::usage(&entry.model.cost, raw);
        }
        Api::SystemOne | Api::WorkersAiSystemOne | Api::OpenAiDecisions => {
            if !value.contains_key("input_tokens") && !value.contains_key("output_tokens") {
                return None;
            }
            let total_input = count("input_tokens");
            let details = value.get("input_tokens_details");
            let cache_read = details
                .and_then(|details| details["cached_tokens"].as_u64())
                .unwrap_or_default()
                .min(total_input);
            let cache_write = details
                .and_then(|details| details["cache_write_tokens"].as_u64())
                .unwrap_or_default()
                .min(total_input - cache_read);
            (
                total_input - cache_read - cache_write,
                count("output_tokens"),
                cache_read,
                cache_write,
            )
        }
        Api::OpenRouterImages | Api::OpenRouterImageGeneration => {
            let prompt = count("prompt_tokens");
            let detail = value.get("prompt_tokens_details");
            let cached = detail
                .and_then(|value| value["cached_tokens"].as_u64())
                .unwrap_or_default()
                .min(u64::from(u32::MAX));
            let written = detail
                .and_then(|value| value["cache_write_tokens"].as_u64())
                .unwrap_or_default()
                .min(u64::from(u32::MAX));
            let read = cached.saturating_sub(written);
            (
                prompt.saturating_sub(read + written),
                count("completion_tokens"),
                read,
                written,
            )
        }
    };
    let openrouter_image = matches!(
        entry.api,
        Api::OpenRouterImages | Api::OpenRouterImageGeneration
    );
    let details = &raw["completion_tokens_details"];
    let image_output = details["image_tokens"].as_u64();
    let priced_image_tokens = if openrouter_image && entry.model.cost.image_output.is_some() {
        image_output.unwrap_or(output).min(output)
    } else {
        0
    };
    let measured_total = input + output + cache_read + cache_write;
    let total_tokens = if openrouter_image {
        measured_total.max(count("total_tokens"))
    } else {
        measured_total
    };
    let mut usage = json!({
        "input":input,"output":output,"cacheRead":cache_read,"cacheWrite":cache_write,
        "totalTokens":total_tokens,
        "cost": token_cost(&entry.model.cost, [input, output, cache_read, cache_write].map(|count| count as f64), priced_image_tokens as f64),
    });
    if openrouter_image {
        usage["reasoning"] = json!(details["reasoning_tokens"].as_u64().unwrap_or_default());
        if let Some(tokens) = image_output {
            usage["imageOutput"] = json!(tokens);
        }
        let reported_total = if raw["is_byok"].is_boolean() {
            pi_rs::ReportedUsageCost::deserialize(raw)
                .ok()
                .and_then(|reported| reported.total())
        } else if matches!(entry.api, Api::OpenRouterImageGeneration) {
            raw["cost"]
                .as_number()
                .filter(|cost| {
                    cost.as_f64()
                        .is_some_and(|value| value.is_finite() && value >= 0.0)
                })
                .cloned()
        } else {
            None
        };
        if let Some(total) = reported_total {
            usage["cost"]["total"] = json!(total);
            usage["cost"]["totalFromProvider"] = json!(true);
        }
    }
    Some(usage)
}

pub(super) fn token_cost(cost: &super::Cost, counts: [f64; 4], image_tokens: f64) -> Value {
    let [input, output, cache_read, cache_write] = counts;
    let tier = cost
        .tiers
        .iter()
        .rev() // max_by_key keeps the last match; Pi keeps the first configured tier.
        .filter(|tier| input + cache_read + cache_write > tier.input_tokens_above as f64)
        .max_by_key(|tier| tier.input_tokens_above);
    let input_cost = (tier.map_or(cost.input, |tier| tier.input) / 1_000_000.0) * input;
    let output_rate = tier.map_or(cost.output, |tier| tier.output);
    let output_cost = (output_rate * (output - image_tokens)
        + cost.image_output.unwrap_or_default() * image_tokens)
        / 1_000_000.0;
    let read_cost =
        (tier.map_or(cost.cache_read, |tier| tier.cache_read) / 1_000_000.0) * cache_read;
    let write_cost =
        tier.map_or(cost.cache_write, |tier| tier.cache_write) * cache_write / 1_000_000.0;
    json!({
        "input":input_cost,"output":output_cost,"cacheRead":read_cost,"cacheWrite":write_cost,
        "total":input_cost+output_cost+read_cost+write_cost,"totalFromProvider":false,
    })
}
