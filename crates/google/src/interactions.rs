use super::{
    AI_ULTRA_MAX_TOKENS, AI_ULTRA_PROVIDER_ID, Google, MAX_RESPONSE_BYTES, Progress,
    ai_ultra_models, check_status, identity,
    interactions_errors::{UltraResponse, classify_stream_error},
    model_id, report_progress, valid_model_id,
};
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use pi_rs_core::{
    DetailedModelEvent, DetailedModelStream, Error, ImageContent, Message, ModelApi, ModelEvent,
    ModelMetadata, ModelRequest, ProviderReplay, ResolvedModelIdentity, Result, ToolCall,
    ToolCallDelta, Usage,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const API: ModelApi = ModelApi::GoogleInteractions;
const REPLAY_ORIGIN: &str = "pi-rs:google-interactions-origin";
const SKIP_THOUGHT_SIGNATURE: &str = "skip_thought_signature_validator";

impl Google {
    pub(super) fn interactions_model_id<'a>(&self, model: &'a str) -> &'a str {
        let model = if self.ai_ultra {
            model
                .strip_prefix(AI_ULTRA_PROVIDER_ID)
                .and_then(|rest| rest.strip_prefix('/'))
                .unwrap_or(model)
        } else {
            model
        };
        model_id(model)
    }

    pub(super) fn interactions_url(&self) -> reqwest::Url {
        let resource = if self.bearer.is_some() {
            "interactions:createPerUserQuota"
        } else {
            "interactions"
        };
        let mut url = self.endpoint.clone();
        let path = format!("{}/{}", url.path().trim_end_matches('/'), resource);
        url.set_path(&path);
        url
    }

    fn interactions_identity(&self, model: &str, url: &reqwest::Url) -> ResolvedModelIdentity {
        let scope = pi_rs_core::endpoint_replay_scope(
            // Earlier draft identities could hash a different path from the one sent.
            &format!("google-interactions-v2:{}", self.replay_scope),
            url.as_str(),
        );
        identity(&scope, model)
    }

    pub(super) fn estimate_interactions_message_tokens(
        &self,
        request: &ModelRequest,
        message: &Message,
    ) -> u64 {
        let visible = pi_rs_core::estimate_message_tokens(message);
        match message {
            Message::Assistant {
                replay: Some(replay),
                ..
            } if replay.identity
                == self.interactions_identity(
                    self.interactions_model_id(&request.model),
                    &self.interactions_url(),
                )
                && replay.supports_api(API) =>
            {
                visible.max(pi_rs_core::estimate_replay_tokens(&replay.blocks))
            }
            _ => visible,
        }
    }

    pub(super) async fn stream_interactions(
        &self,
        mut request: ModelRequest,
    ) -> Result<DetailedModelStream> {
        let boundaries = pi_rs_core::model_tool_call_boundaries_requested();
        let model = self.interactions_model_id(&request.model);
        if !valid_model_id(model) {
            return Err(Error::Config("invalid Google Gemini model ID".into()));
        }
        if self.ai_ultra {
            if self.cached_model(model).is_none() {
                return Err(Error::Config(
                    "model is outside the Google AI Ultra catalog".into(),
                ));
            }
            request.max_output_tokens = request.max_output_tokens.min(AI_ULTRA_MAX_TOKENS);
        }
        let url = self.interactions_url();
        let replay_identity = self.interactions_identity(model, &url);
        let thinking = (self.reasoning_supported != Some(false))
            .then(|| {
                resolve_thinking_level(
                    model,
                    self.thinking
                        .as_deref()
                        .or(self.disabled_thinking_fallback.as_deref()),
                )
            })
            .flatten();
        let body = request_body(&request, &replay_identity, thinking)?;
        let mut last_progress = None;
        report_progress(
            &self.progress,
            &mut last_progress,
            Progress::WaitingForModel,
        );
        let request_builder = self
            .authenticate(self.client.post(url))
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .json(&body);
        let send = || async {
            request_builder
                .try_clone()
                .ok_or_else(|| {
                    Error::Config("Google Interactions request cannot be replayed".into())
                })?
                .send()
                .await
                .map_err(|error| {
                    Error::RetryableModel(
                        if error.is_timeout() && !error.is_connect() {
                            "HTTP idle timeout"
                        } else {
                            "Google Interactions request failed"
                        }
                        .into(),
                    )
                })
        };
        let secrets = self.error_secrets();
        let ai_ultra = self.ai_ultra;
        let response = if ai_ultra {
            self.provider_retry
                .send_inspecting(
                    send,
                    |response| UltraResponse::inspect(response, model, &secrets, &self.headers),
                    UltraResponse::retry_info,
                )
                .await?
                .into_streaming_response()?
        } else {
            let response = self
                .provider_retry
                .send_status_only(send, |response| response.status().as_u16())
                .await?;
            pi_rs_core::observe_provider_response(
                response.status(),
                response.headers(),
                &secrets,
                &self.headers,
            )
            .await;
            check_status(response, &secrets).await?
        };
        let model = model.to_owned();
        let progress = self.progress.clone();
        let observe_reasoning = self.reasoning.clone();
        let provider = self.provider.clone();
        let observation_headers =
            pi_rs_core::observes_provider_stream().then(|| self.headers.clone());
        Ok(Box::pin(async_stream::try_stream! {
            let mut stream = response.bytes_stream().eventsource();
            let mut state = StreamState::default();
            let mut bytes = 0usize;
            while let Some(event) = stream.next().await {
                let event = event.map_err(|error| match error {
                    eventsource_stream::EventStreamError::Transport(error) if error.is_timeout() =>
                        Error::RetryableModel("HTTP idle timeout".into()),
                    _ => interrupted(),
                })?;
                if event.data == "[DONE]" {
                    break;
                }
                bytes = bytes.saturating_add(event.data.len());
                if bytes > MAX_RESPONSE_BYTES {
                    Err(Error::Model("Google Interactions response exceeds size limit".into()))?;
                }
                let value: Value = serde_json::from_str(&event.data)
                    .map_err(|_| Error::Model("invalid Google Interactions stream event".into()))?;
                if let Some(headers) = &observation_headers {
                    pi_rs_core::observe_provider_stream(
                        &provider, API, &request.model, &value, &secrets, headers,
                    ).await;
                }
                let event = match value["event_type"].as_str().unwrap_or(event.event.as_str()) {
                    "interaction.created" => {
                        state.response_id = response_id(&value["interaction"], &secrets);
                        None
                    }
                    "step.start" => state.start(step_index(&value)?, &value["step"], boundaries)?,
                    "step.delta" => state.delta(step_index(&value)?, &value["delta"])?,
                    "step.stop" => state.stop(step_index(&value)?, boundaries)?,
                    "interaction.completed" => {
                        let (metadata, complete) = state.finish(&value["interaction"], replay_identity, &provider, &secrets)?;
                        yield ModelEvent::Metadata(metadata).into();
                        yield complete.into();
                        return;
                    }
                    "error" => {
                        let error = &value["error"];
                        let classified = ai_ultra.then(|| classify_stream_error(error, &model, &secrets)).flatten();
                        Err(classified.unwrap_or_else(|| stream_error(error, &secrets)))?
                    }
                    _ => None,
                };
                if let Some(event) = event {
                    use pi_rs_core::EnrichedModelEvent::Legacy;
                    let stage = match &event.event {
                        Legacy(ModelEvent::Reasoning(text)) => {
                            if let Some(observer) = &observe_reasoning {
                                observer(text);
                            }
                            Some(Progress::Thinking)
                        }
                        Legacy(ModelEvent::Text(text)) if !text.is_empty() => Some(Progress::Generating),
                        Legacy(ModelEvent::ToolCallDelta(_)) => Some(Progress::PreparingTool),
                        _ => None,
                    };
                    if let Some(stage) = stage {
                        report_progress(&progress, &mut last_progress, stage);
                    }
                    yield event;
                }
            }
            Err(interrupted())?;
        }))
    }
}

fn text(value: &str) -> Value {
    json!({"type":"text","text":value})
}

fn image(value: &ImageContent) -> Result<Value> {
    value.validate()?;
    Ok(json!({"type":"image","mime_type":value.mime_type,"data":value.data}))
}

fn model_output(value: &str) -> Value {
    json!({"type":"model_output","content":[text(value)]})
}

fn thought(summary: &str, signature: &str) -> Value {
    let mut step = json!({"type":"thought"});
    if !summary.trim().is_empty() {
        step["summary"] = json!([text(summary)]);
    }
    if !signature.is_empty() {
        step["signature"] = json!(signature);
    }
    step
}

fn function_call(call: &ToolCall, arguments: Value) -> Value {
    json!({"type":"function_call","id":call.id,"name":call.name,"arguments":arguments})
}

// Pi's Google AI Ultra models share these wire limits with the public route.
pub fn interactions_thinking_levels(model: &str) -> Option<&'static [&'static str]> {
    let id = model_id(model);
    ai_ultra_models()
        .iter()
        .find(|model| model.id == id)
        .map(|model| model.thinking_levels)
}

fn resolve_thinking_level(model: &str, requested: Option<&str>) -> Option<&'static str> {
    const LEVELS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];
    let requested = requested.unwrap_or("off");
    let index = LEVELS
        .iter()
        .position(|level| level.eq_ignore_ascii_case(requested));
    if let Some(supported) = interactions_thinking_levels(model) {
        let index = index.unwrap_or_default();
        LEVELS[index..]
            .iter()
            .chain(LEVELS[..index].iter().rev())
            .copied()
            .find(|level| supported.contains(level))
    } else {
        index
            .filter(|index| (1..LEVELS.len() - 1).contains(index))
            .map(|index| LEVELS[index])
    }
}

fn append_assistant_steps(
    steps: &mut Vec<Value>,
    assistant_steps: impl IntoIterator<Item = Value>,
) {
    let mut signed = false;
    for step in assistant_steps {
        match step["type"].as_str() {
            Some("thought") => {
                signed |= step["signature"]
                    .as_str()
                    .is_some_and(|signature| !signature.is_empty());
            }
            Some("function_call") if !signed => {
                steps.push(thought("", SKIP_THOUGHT_SIGNATURE));
                signed = true;
            }
            _ => {}
        }
        steps.push(step);
    }
}

fn request_body(
    request: &ModelRequest,
    target: &ResolvedModelIdentity,
    thinking: Option<&str>,
) -> Result<Value> {
    let mut steps = Vec::new();
    let mut system = Vec::new();
    let mut names = BTreeMap::new();
    for message in &request.messages {
        match message {
            Message::System { content } => {
                if !content.is_empty() {
                    system.push(content.as_str());
                }
            }
            Message::User { content } => {
                steps.push(json!({"type":"user_input","content":[text(content)]}));
            }
            Message::UserWithImages { content, images } => {
                let mut parts: Vec<_> = (!content.is_empty())
                    .then(|| text(content))
                    .into_iter()
                    .collect();
                for item in images {
                    parts.push(image(item)?);
                }
                if !parts.is_empty() {
                    steps.push(json!({"type":"user_input","content":parts}));
                }
            }
            Message::Assistant {
                content,
                calls,
                replay,
            } => {
                names.clear();
                names.extend(
                    calls
                        .iter()
                        .map(|call| (call.id.as_str(), call.name.as_str())),
                );
                if let Some(replay) = replay.as_ref().filter(|replay| {
                    replay.identity == *target
                        && replay.supports_api(API)
                        && !replay.is_context_edit()
                }) {
                    append_assistant_steps(&mut steps, replay.blocks.iter().skip(1).cloned());
                } else {
                    let output = (!content.is_empty()).then(|| model_output(content));
                    let invocations = calls.iter().map(|call| {
                        let args = serde_json::from_str::<Value>(&call.arguments)
                            .ok()
                            .filter(Value::is_object)
                            .unwrap_or_else(|| json!({}));
                        function_call(call, args)
                    });
                    append_assistant_steps(&mut steps, output.into_iter().chain(invocations));
                }
            }
            Message::Tool {
                call_id,
                content,
                is_error,
                is_structured,
            } => {
                let name = names.remove(call_id.as_str()).ok_or_else(|| {
                    Error::Config("Google Interactions function result has no matching call".into())
                })?;
                let (content, images) = if *is_structured == Some(false) {
                    (content.clone(), Vec::new())
                } else {
                    pi_rs_core::extract_tool_images(content.clone())
                };
                let result = if images.is_empty() {
                    json!(content)
                } else {
                    let mut parts: Vec<_> = (!content.is_empty())
                        .then(|| text(&content))
                        .into_iter()
                        .collect();
                    for item in &images {
                        parts.push(image(item)?);
                    }
                    json!(parts)
                };
                let mut step =
                    json!({"type":"function_result","call_id":call_id,"name":name,"result":result});
                if *is_error {
                    step["is_error"] = json!(true);
                }
                steps.push(step);
            }
        }
    }
    let mut body = json!({
        "model":target.model,
        "stream":true,
        "store":false,
        "input":steps,
        "generation_config":{"max_output_tokens":request.max_output_tokens}
    });
    if let Some(level) = thinking {
        body["generation_config"]["thinking_level"] = json!(level);
        body["generation_config"]["thinking_summaries"] = json!("auto");
    }
    if !system.is_empty() {
        body["system_instruction"] = json!(system.join("\n\n"));
    }
    if !request.tools.is_empty() {
        body["tools"] = json!(request.tools.iter().map(|tool| json!({
            "type":"function","name":tool.name,"description":tool.description,"parameters":tool.parameters
        })).collect::<Vec<_>>());
    }
    Ok(body)
}

#[derive(Default)]
struct StreamState {
    open: BTreeMap<u64, Option<usize>>,
    seen: BTreeSet<u64>,
    steps: Vec<Step>,
    call_ids: BTreeSet<String>,
    response_id: Option<String>,
    reasoning: String,
}

enum Step {
    Thought {
        summary: String,
        signature: String,
    },
    Output(String),
    Call {
        index: u64,
        call: ToolCall,
        initial: Value,
    },
}

impl StreamState {
    fn start(
        &mut self,
        wire: u64,
        step: &Value,
        boundaries: bool,
    ) -> Result<Option<DetailedModelEvent>> {
        if !self.seen.insert(wire) {
            return Err(protocol_error());
        }
        let position = self.steps.len();
        let (step, event) = match step["type"].as_str() {
            Some("thought") => {
                let summary = initial_text(&step["summary"]);
                self.reasoning.push_str(&summary);
                let event = initial_event(position, &summary, ModelEvent::Reasoning, boundaries);
                (
                    Step::Thought {
                        summary,
                        signature: step["signature"].as_str().unwrap_or_default().into(),
                    },
                    event,
                )
            }
            Some("model_output") => {
                if step["content"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| unsupported_output(part["type"].as_str()))
                }) {
                    return Err(unsupported_output_error());
                }
                let output = initial_text(&step["content"]);
                let event = initial_event(position, &output, ModelEvent::Text, boundaries);
                (Step::Output(output), event)
            }
            Some("function_call") => {
                let id = step["id"]
                    .as_str()
                    .filter(|id| !id.is_empty() && id.len() <= 160)
                    .ok_or_else(protocol_error)?;
                let name = step["name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .ok_or_else(protocol_error)?;
                let index = self.call_ids.len() as u64;
                if index >= 64 || !self.call_ids.insert(id.to_owned()) {
                    return Err(protocol_error());
                }
                let call = ToolCall {
                    id: id.into(),
                    name: name.into(),
                    arguments: String::new(),
                };
                let event = DetailedModelEvent::from(ModelEvent::ToolCallDelta(ToolCallDelta {
                    index,
                    id: id.into(),
                    name: name.into(),
                    arguments: String::new(),
                }))
                .with_assistant_content_index(position as u64);
                (
                    Step::Call {
                        index,
                        call,
                        initial: step["arguments"].clone(),
                    },
                    Some(event),
                )
            }
            // Provider-side tool steps are opaque to the local tool executor.
            _ => {
                self.open.insert(wire, None);
                return Ok(None);
            }
        };
        self.steps.push(step);
        self.open.insert(wire, Some(position));
        Ok(event)
    }

    fn delta(&mut self, wire: u64, delta: &Value) -> Result<Option<DetailedModelEvent>> {
        let Some(position) = *self.open.get(&wire).ok_or_else(protocol_error)? else {
            return Ok(None);
        };
        let event = match (&mut self.steps[position], delta["type"].as_str()) {
            (Step::Output(output), Some("text")) => {
                let text = delta["text"].as_str().ok_or_else(protocol_error)?;
                output.push_str(text);
                ModelEvent::Text(text.into())
            }
            (Step::Output(_), kind) if unsupported_output(kind) => {
                return Err(unsupported_output_error());
            }
            (Step::Thought { summary, .. }, Some("thought_summary"))
                if delta["content"]["type"] == "text" =>
            {
                let text = delta["content"]["text"]
                    .as_str()
                    .ok_or_else(protocol_error)?;
                summary.push_str(text);
                self.reasoning.push_str(text);
                ModelEvent::Reasoning(text.into())
            }
            (Step::Thought { signature, .. }, Some("thought_signature")) => {
                signature.push_str(delta["signature"].as_str().ok_or_else(protocol_error)?);
                return Ok(None);
            }
            (Step::Call { index, call, .. }, Some("arguments_delta")) => {
                let fragment = delta["arguments"].as_str().ok_or_else(protocol_error)?;
                call.arguments.push_str(fragment);
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: *index,
                    id: String::new(),
                    name: String::new(),
                    arguments: fragment.into(),
                })
            }
            _ => return Ok(None),
        };
        Ok(Some(
            DetailedModelEvent::from(event).with_assistant_content_index(position as u64),
        ))
    }

    fn stop(&mut self, wire: u64, boundaries: bool) -> Result<Option<DetailedModelEvent>> {
        let Some(position) = self.open.remove(&wire).ok_or_else(protocol_error)? else {
            return Ok(None);
        };
        let Step::Call {
            index,
            call,
            initial,
        } = &mut self.steps[position]
        else {
            return Ok(None);
        };
        if call.arguments.is_empty() {
            if !initial.is_null() && !initial.is_object() {
                return Err(protocol_error());
            }
            call.arguments = if initial.is_null() {
                "{}".into()
            } else {
                initial.to_string()
            };
        }
        parse_arguments(call)?;
        Ok(boundaries.then(|| DetailedModelEvent::tool_call_end(*index, call.clone())))
    }

    fn finish(
        self,
        interaction: &Value,
        replay_identity: ResolvedModelIdentity,
        provider: &str,
        secrets: &[String],
    ) -> Result<(ModelMetadata, ModelEvent)> {
        let reason = match interaction["status"].as_str() {
            Some("completed") if self.call_ids.is_empty() => "stop",
            Some("requires_action") if !self.call_ids.is_empty() => "tool_calls",
            Some("incomplete") => "length",
            _ => {
                return Err(Error::Model(
                    "Google Interactions did not complete the response".into(),
                ));
            }
        };
        if !self.open.is_empty() {
            return Err(interrupted());
        }
        let mut blocks = vec![json!({"type":REPLAY_ORIGIN})];
        let mut calls = Vec::new();
        for step in self.steps {
            match step {
                Step::Thought { summary, signature }
                    if !summary.is_empty() || !signature.is_empty() =>
                {
                    blocks.push(thought(&summary, &signature));
                }
                Step::Output(output) if !output.is_empty() => blocks.push(model_output(&output)),
                Step::Call { call, .. } if reason == "tool_calls" => {
                    blocks.push(function_call(&call, parse_arguments(&call)?));
                    calls.push(call);
                }
                _ => {}
            }
        }
        let stats = interaction.get("usage").filter(|stats| stats.is_object());
        let cached = stats.and_then(|stats| stats["total_cached_tokens"].as_u64());
        let thoughts = stats.and_then(|stats| stats["total_thought_tokens"].as_u64());
        let usage = stats.map(|stats| Usage {
            // Core Usage includes the cache-read portion in the prompt total.
            input_tokens: stats["total_input_tokens"].as_u64().unwrap_or_default(),
            output_tokens: stats["total_output_tokens"]
                .as_u64()
                .unwrap_or_default()
                .saturating_add(thoughts.unwrap_or_default()),
        });
        let metadata = ModelMetadata {
            provider_api: Some(API),
            provider_request_id: self
                .response_id
                .or_else(|| response_id(interaction, secrets)),
            resolved_model: interaction["model"]
                .as_str()
                .filter(|id| valid_model_id(id))
                .map(|id| identity(provider, id)),
            cached_input_tokens: cached,
            reasoning_output_tokens: thoughts,
            finish_reason: Some(reason.into()),
            reasoning: (!self.reasoning.is_empty()).then_some(self.reasoning),
            replay: (blocks.len() > 1).then(|| {
                Box::new(ProviderReplay {
                    identity: replay_identity,
                    blocks,
                })
            }),
            ..ModelMetadata::default()
        };
        Ok((metadata, ModelEvent::Complete { calls, usage }))
    }
}

fn initial_text(parts: &Value) -> String {
    parts
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect()
}

fn initial_event(
    position: usize,
    text: &str,
    event: fn(String) -> ModelEvent,
    boundaries: bool,
) -> Option<DetailedModelEvent> {
    if text.is_empty() {
        boundaries.then(|| DetailedModelEvent::assistant_content_start(position as u64))
    } else {
        Some(
            DetailedModelEvent::from(event(text.into()))
                .with_assistant_content_index(position as u64),
        )
    }
}

fn unsupported_output(kind: Option<&str>) -> bool {
    matches!(kind, Some("image" | "audio" | "video"))
}

fn unsupported_output_error() -> Error {
    Error::Model("unsupported Google Interactions output modality".into())
}

fn parse_arguments(call: &ToolCall) -> Result<Value> {
    serde_json::from_str::<Value>(&call.arguments)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| Error::Model("invalid Google Interactions function arguments".into()))
}

fn step_index(value: &Value) -> Result<u64> {
    value["index"].as_u64().ok_or_else(protocol_error)
}

fn response_id(interaction: &Value, secrets: &[String]) -> Option<String> {
    interaction["id"]
        .as_str()
        .filter(|id| {
            !id.is_empty() && id.len() <= 160 && !secrets.iter().any(|secret| id.contains(secret))
        })
        .map(str::to_owned)
}

fn interrupted() -> Error {
    Error::RetryableModel("Google Interactions stream ended before completion".into())
}

fn protocol_error() -> Error {
    Error::Model("invalid Google Interactions step sequence".into())
}

fn stream_error(error: &Value, secrets: &[String]) -> Error {
    if pi_rs_core::permanent_provider_error(error, secrets) {
        Error::Model("Google account quota or billing limit reached".into())
    } else if pi_rs_core::provider_context_overflow(error, secrets) {
        Error::Model("context window exceeded".into())
    } else if matches!(
        error["code"].as_str(),
        Some("gateway_timeout" | "service_unavailable")
    ) || pi_rs_core::retryable_provider_error(error, secrets)
    {
        Error::RetryableModel("Google Interactions returned a transient stream error".into())
    } else {
        Error::Model("Google Interactions returned a stream error".into())
    }
}
