//! Configured classifier and image models used by the native codemode host.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use pi_rs::{Error, Extension, Outcome, Result, Tool, ToolContext, ToolExecution, ToolSpec};
use reqwest::Url;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{
    Cli,
    model_auth::{Credential, Keys},
    model_profiles::{InputLimits, validate_headers},
    pi_messages::{PiMessages, RadiusCatalogCache},
    providers::{Client, Provider},
    radius_catalog,
};

mod decisions;
#[cfg(test)]
mod image_acceptance;
mod llama_cpp;
mod llama_discovery;
pub(super) mod llama_hub;
mod openrouter_image_generation;
mod pi_classifier;
mod wire;
use wire::{
    classifier_answers, classifier_payload, classifier_response, image_output, image_payload, usage,
};

pub(super) const TOOL: &str = "pi_model_operation";
const RESPONSE_LIMIT: usize = 7 * 1024 * 1024;
const CLASSIFIER_MAX_RETRIES: usize = 2;
const MAX_SERVER_RETRY_DELAY: Duration = Duration::from_secs(60);
const CLOUDFLARE_ACCOUNT_PLACEHOLDER: &str = "{CLOUDFLARE_ACCOUNT_ID}";
const CLOUDFLARE_TEMPLATE: &str =
    "https://api.cloudflare.com/client/v4/accounts/piaccountplaceholder/ai";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Chat,
    Classifier,
    Image,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
enum Api {
    #[serde(rename = "openai-decisions")]
    OpenAiDecisions,
    #[serde(rename = "pi-classifier")]
    PiClassifier,
    #[serde(rename = "pi-decision")]
    PiDecision,
    #[serde(rename = "typesafe-system-one")]
    SystemOne,
    #[serde(rename = "cloudflare-workers-ai-system-one")]
    WorkersAiSystemOne,
    #[serde(rename = "openrouter-images", alias = "openrouter-chat-images")]
    OpenRouterImages,
    #[serde(rename = "pi-image")]
    PiImage,
    #[serde(rename = "openrouter-image-generation")]
    OpenRouterImageGeneration,
    #[serde(rename = "llama-cpp-classify")]
    LlamaCppClassifier,
}

impl Api {
    fn for_operation(
        name: &str,
        kind: Kind,
        model_api: Option<Self>,
        provider: &Value,
    ) -> Option<Self> {
        model_api
            .or_else(|| serde_json::from_value(provider["api"].clone()).ok())
            .or(match (name, kind) {
                ("typesafe" | "openrouter" | "github-copilot", Kind::Classifier) => {
                    Some(Self::SystemOne)
                }
                ("openai", Kind::Classifier) => Some(Self::OpenAiDecisions),
                ("openrouter", Kind::Image) => Some(Self::OpenRouterImages),
                _ => None,
            })
            .filter(|api| api.kind() == kind)
    }

    fn kind(self) -> Kind {
        match self {
            Self::SystemOne
            | Self::WorkersAiSystemOne
            | Self::OpenAiDecisions
            | Self::PiClassifier
            | Self::PiDecision
            | Self::LlamaCppClassifier => Kind::Classifier,
            Self::OpenRouterImages | Self::PiImage | Self::OpenRouterImageGeneration => Kind::Image,
        }
    }

    fn route(self) -> &'static str {
        match self {
            Self::OpenAiDecisions => "decisions",
            Self::PiClassifier => "classify",
            Self::PiDecision => "decision",
            Self::SystemOne => "systemone",
            Self::WorkersAiSystemOne => "run",
            Self::OpenRouterImages => "chat/completions",
            Self::PiImage => "image",
            Self::OpenRouterImageGeneration => "images",
            Self::LlamaCppClassifier => "completion",
        }
    }
}

fn retryable_classifier_response(response: &reqwest::Response) -> bool {
    let mut hints = response.headers().get_all("x-should-retry").iter();
    // Fetch combines repeated fields with commas, so only a single field can
    // equal "true" or "false" in Pi's retry policy.
    if let (Some(hint), None) = (hints.next(), hints.next()) {
        match hint.to_str().ok() {
            Some("true") => return true,
            Some("false") => return false,
            _ => {}
        }
    }
    matches!(response.status().as_u16(), 408 | 409 | 429 | 500..)
}

// JavaScript's parseFloat consumes the longest valid numeric prefix, including
// an incomplete exponent only up to the preceding mantissa.
fn retry_number(value: &str) -> Option<f64> {
    let value = value.trim_start();
    let bytes = value.as_bytes();
    let mut i = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let mut digits = 0;
    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
        i += 1;
        digits += 1;
    }
    if bytes.get(i) == Some(&b'.') {
        i += 1;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return None;
    }
    let mantissa_end = i;
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(bytes.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        let exponent_start = i;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        if i == exponent_start {
            i = mantissa_end;
        }
    }
    value[..i].parse::<f64>().ok().filter(|n| n.is_finite())
}

fn classifier_retry_date(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    if let Ok(date) = chrono::DateTime::parse_from_rfc2822(value) {
        return Some(date.to_utc());
    }
    let value = value.trim();
    let Some((weekday, rest)) = value.split_once(',') else {
        return classifier_retry_asctime(value);
    };
    // Date.parse also accepts the obsolete RFC 850 HTTP-date form. Use
    // JavaScript's 1950/2049 pivot for its two-digit year.
    if ![
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ]
    .iter()
    .any(|day| weekday.eq_ignore_ascii_case(day))
    {
        return None;
    }
    let mut parts = rest.split_ascii_whitespace();
    let date = parts.next()?;
    let time = parts.next()?;
    if !parts.next()?.eq_ignore_ascii_case("GMT") || parts.next().is_some() {
        return None;
    }
    let mut date = date.split('-');
    let day = date.next()?;
    let month = date.next()?;
    let year = date.next()?;
    if year.len() != 2 || !year.bytes().all(|b| b.is_ascii_digit()) || date.next().is_some() {
        return None;
    }
    let year: u32 = year.parse().ok()?;
    let year = if year < 50 { year + 2000 } else { year + 1900 };
    chrono::NaiveDateTime::parse_from_str(
        &format!("{day} {month} {year} {time}"),
        "%d %b %Y %H:%M:%S",
    )
    .ok()
    .map(|date| date.and_utc())
}

fn classifier_retry_asctime(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::{Local, LocalResult, TimeZone};

    let explicit_zone = value
        .rsplit_once(char::is_whitespace)
        .filter(|(_, zone)| zone.eq_ignore_ascii_case("GMT") || zone.eq_ignore_ascii_case("UTC"));
    let date = explicit_zone.map_or(value, |(date, _)| date);
    let (weekday, date) = date.split_once(char::is_whitespace)?;
    // Date.parse recognizes the weekday but does not use it to check the date.
    weekday.parse::<chrono::Weekday>().ok()?;
    let date =
        chrono::NaiveDateTime::parse_from_str(date.trim_start(), "%b %d %H:%M:%S %Y").ok()?;
    if explicit_zone.is_some() {
        Some(date.and_utc())
    } else {
        // Pi's Date.parse treats an asctime value with no zone as local time.
        let offset = match Local.offset_from_local_datetime(&date) {
            LocalResult::Single(offset) => offset,
            LocalResult::Ambiguous(first, second) => {
                // The larger offset maps the repeated wall time to its first instant.
                std::cmp::max_by_key(first, second, |offset| offset.local_minus_utc())
            }
            LocalResult::None => {
                // JavaScript moves through forward clock changes using the
                // offset from before the gap. Look up that offset the day before.
                let previous = date.checked_sub_days(chrono::Days::new(1))?;
                Local.offset_from_local_datetime(&previous).earliest()?
            }
        };
        offset
            .from_local_datetime(&date)
            .single()
            .map(|date| date.to_utc())
    }
}

fn classifier_retry_delay(
    headers: &HeaderMap,
    retry_index: usize,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Duration> {
    let numeric = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(retry_number)
    };
    let delay_ms = numeric("retry-after-ms")
        .or_else(|| {
            numeric("retry-after")
                .map(|seconds| seconds * 1000.0)
                .or_else(|| {
                    headers
                        .get("retry-after")
                        .and_then(|value| value.to_str().ok())
                        .and_then(classifier_retry_date)
                        .map(|date| date.signed_duration_since(now).num_milliseconds() as f64)
                })
        })
        .filter(|delay| delay.is_finite());
    if let Some(delay_ms) = delay_ms {
        if delay_ms > MAX_SERVER_RETRY_DELAY.as_millis() as f64 {
            return Err(Error::Model(
                "model operation requested a retry delay over 60 seconds".into(),
            ));
        }
        return Ok(Duration::from_secs_f64(delay_ms.max(0.0) / 1000.0));
    }
    let base_ms = 500 * (1u64 << retry_index.min(4));
    let jitter = (uuid::Uuid::new_v4().as_u128() % u128::from(base_ms / 4 + 1)) as u64;
    Ok(Duration::from_millis(base_ms - jitter))
}

async fn send_model_request(
    client: &reqwest::Client,
    request: reqwest::Request,
    api: Api,
    allow_retry: bool,
) -> Result<Vec<u8>> {
    let retries = if allow_retry && api.kind() == Kind::Classifier {
        CLASSIFIER_MAX_RETRIES
    } else {
        0
    };
    'attempt: for attempt in 0..=retries {
        let attempt_request = request
            .try_clone()
            .ok_or_else(|| Error::Config("model operation request cannot be retried".into()))?;
        let mut response = match client.execute(attempt_request).await {
            Ok(response) => response,
            Err(error) if error.is_timeout() && attempt < retries => {
                tokio::time::sleep(classifier_retry_delay(
                    &HeaderMap::new(),
                    attempt,
                    chrono::Utc::now(),
                )?)
                .await;
                continue;
            }
            Err(error) => {
                return Err(Error::Model(
                    if error.is_timeout() {
                        "model operation timed out"
                    } else {
                        "model operation could not connect"
                    }
                    .into(),
                ));
            }
        };
        if response.status().is_success() {
            if response
                .content_length()
                .is_some_and(|length| length > RESPONSE_LIMIT as u64)
            {
                return Err(Error::Model(
                    "model operation response exceeds the size limit".into(),
                ));
            }
            let mut body = Vec::new();
            loop {
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        if body.len() + chunk.len() > RESPONSE_LIMIT {
                            return Err(Error::Model(
                                "model operation response exceeds the size limit".into(),
                            ));
                        }
                        body.extend_from_slice(&chunk);
                    }
                    Ok(None) => return Ok(body),
                    Err(error) if error.is_timeout() && attempt < retries => {
                        drop(response);
                        tokio::time::sleep(classifier_retry_delay(
                            &HeaderMap::new(),
                            attempt,
                            chrono::Utc::now(),
                        )?)
                        .await;
                        continue 'attempt;
                    }
                    Err(error) => {
                        return Err(Error::Model(
                            if error.is_timeout() {
                                "model operation timed out"
                            } else {
                                "could not read model operation response"
                            }
                            .into(),
                        ));
                    }
                }
            }
        }
        if matches!(api, Api::OpenAiDecisions) && response.status().as_u16() == 504 {
            return Err(Error::Model("OpenAI Decisions error (504): the request timed out at the gateway. Very large inputs (above roughly 600K tokens) currently exceed its time limit.".into()));
        }
        if attempt == retries || !retryable_classifier_response(&response) {
            let label = match api {
                Api::PiDecision => Some("Pi Decision"),
                Api::PiImage => Some("Pi Image"),
                _ => None,
            };
            if let Some(label) = label {
                return Err(Error::Model(
                    pi_classifier::http_error_message(response, request.headers(), label).await,
                ));
            }
            return Err(Error::Model(format!(
                "model operation returned HTTP {}",
                response.status().as_u16()
            )));
        }
        let delay = match classifier_retry_delay(response.headers(), attempt, chrono::Utc::now()) {
            Ok(delay) => delay,
            Err(Error::Model(reason)) if matches!(api, Api::PiDecision) => {
                let message =
                    pi_classifier::http_error_message(response, request.headers(), "Pi Decision")
                        .await;
                return Err(Error::Model(format!("{message}. {reason}")));
            }
            Err(error) => return Err(error),
        };
        drop(response);
        // Dropping this future on operation cancellation also drops the sleep.
        tokio::time::sleep(delay).await;
    }
    unreachable!("retry loop returns on its last attempt")
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ImageInput {
    Assets,
    StateImageUrls,
    Images,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Compat {
    #[serde(skip_serializing_if = "Option::is_none")]
    image_input: Option<ImageInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    send_image_opt_in_header: Option<bool>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Cost {
    input: f64,
    output: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    image_output: Option<f64>,
    cache_read: f64,
    cache_write: f64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tiers: Vec<CostTier>,
}

impl Cost {
    pub(super) fn valid(&self) -> bool {
        let valid_rates = |rates: [f64; 4]| {
            rates
                .iter()
                .all(|rate| rate.is_finite() && (0.0..=1_000_000.0).contains(rate))
        };
        valid_rates([self.input, self.output, self.cache_read, self.cache_write])
            && self
                .image_output
                .is_none_or(|rate| valid_rates([rate, 0.0, 0.0, 0.0]))
            && self.tiers.iter().all(|tier| {
                valid_rates([tier.input, tier.output, tier.cache_read, tier.cache_write])
            })
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
struct CostTier {
    input_tokens_above: u64,
    input: f64,
    output: f64,
    cache_read: f64,
    cache_write: f64,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Configured {
    id: String,
    name: Option<String>,
    // Router discovery attaches presentation metadata at runtime.
    #[serde(skip_deserializing)]
    rank: Option<f64>,
    #[serde(skip_deserializing)]
    label: Option<String>,
    api: Option<Api>,
    base_url: Option<String>,
    input: Option<Vec<String>>,
    output: Option<Vec<String>>,
    input_limits: Option<Value>,
    context_window: Option<u32>,
    #[serde(default)]
    cost: Cost,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    compat: Compat,
}

impl Configured {
    fn accepts_images(&self) -> bool {
        self.input
            .as_ref()
            .is_some_and(|input| input.iter().any(|kind| kind == "image"))
    }

    fn normalize_image_request_limit(&mut self) {
        if let Some(limit) = self
            .input_limits
            .as_mut()
            .and_then(|limits| limits.get_mut("images"))
            .and_then(|images| images.get_mut("maxPerRequest"))
        {
            normalize_integer(limit);
        }
    }

    fn apply_image_request_cap(&mut self, cap: u64) {
        let mut limits = match self.input_limits.take() {
            Some(Value::Object(limits)) => limits,
            _ => Map::new(),
        };
        let mut images = match limits.remove("images") {
            Some(Value::Object(images)) => images,
            _ => Map::new(),
        };
        let max_images = images
            .get("maxPerRequest")
            .and_then(Value::as_u64)
            .map_or(cap, |configured| configured.min(cap));
        images.insert("maxPerRequest".into(), json!(max_images));
        limits.insert("images".into(), Value::Object(images));
        self.input_limits = Some(Value::Object(limits));
    }
}

fn normalize_integer(value: &mut Value) {
    if let Value::Number(number) = value
        && number.is_f64()
        && let Some(integer) = number.as_f64()
        && integer.fract() == 0.0
        && (0.0..u64::MAX as f64).contains(&integer)
    {
        *number = (integer as u64).into();
    }
}

// JSON Schema treats numbers such as 2.0 as integers.
fn normalize_limit_numbers(limits: &mut Map<String, Value>) {
    for value in limits.values_mut() {
        if let Value::Object(nested) = value {
            normalize_limit_numbers(nested);
        } else {
            normalize_integer(value);
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CostOverride {
    input: Option<f64>,
    output: Option<f64>,
    image_output: Option<f64>,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
    tiers: Option<Vec<CostTier>>,
}

impl CostOverride {
    fn apply(&self, cost: &mut Cost) {
        cost.input = self.input.unwrap_or(cost.input);
        cost.output = self.output.unwrap_or(cost.output);
        cost.image_output = self.image_output.or(cost.image_output);
        cost.cache_read = self.cache_read.unwrap_or(cost.cache_read);
        cost.cache_write = self.cache_write.unwrap_or(cost.cache_write);
        if let Some(tiers) = &self.tiers {
            cost.tiers.clone_from(tiers);
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OperationOverride {
    name: Option<String>,
    input: Option<Vec<String>>,
    input_limits: Option<Map<String, Value>>,
    cost: Option<CostOverride>,
    output: Option<Vec<String>>,
    context_window: Option<u32>,
    #[serde(default)]
    compat: Compat,
    #[serde(default)]
    headers: BTreeMap<String, String>,
}

impl OperationOverride {
    fn parse(provider: &str, kind: Kind, id: &str, raw: &Value) -> Result<Self> {
        let invalid = || {
            Error::Config(format!(
                "invalid {kind:?} model override for {provider}/{id}"
            ))
        };
        let mut fields = raw.as_object().ok_or_else(invalid)?.clone();
        // Each map accepts only the fields owned by its model type.
        if kind == Kind::Image {
            fields.remove("contextWindow");
            fields.remove("compat");
        } else {
            fields.remove("output");
        }
        if let Some(Value::Object(limits)) = fields.get_mut("inputLimits") {
            normalize_limit_numbers(limits);
        }
        if let Some(window) = fields.get_mut("contextWindow") {
            normalize_integer(window);
        }
        let mut patch: Self =
            serde_json::from_value(Value::Object(fields)).map_err(|_| invalid())?;
        let mut cost = Cost::default();
        if let Some(prices) = &patch.cost {
            prices.apply(&mut cost);
        }
        let valid_limits = patch.input_limits.as_ref().is_none_or(|limits| {
            serde_json::from_value::<InputLimits>(Value::Object(limits.clone()))
                .is_ok_and(InputLimits::valid)
        });
        let valid_modalities = |values: &[String]| {
            values
                .iter()
                .all(|value| matches!(value.as_str(), "text" | "image"))
        };
        if !cost.valid()
            || !valid_limits
            || patch.name.as_ref().is_some_and(String::is_empty)
            || patch.context_window == Some(0)
            || patch
                .input
                .as_deref()
                .is_some_and(|input| !valid_modalities(input))
            || patch.output.as_deref().is_some_and(|output| {
                !valid_modalities(output) || !output.iter().any(|value| value == "image")
            })
        {
            return Err(invalid());
        }
        patch.headers = validate_headers(patch.headers).map_err(|_| invalid())?;
        Ok(patch)
    }

    fn apply_metadata(&self, model: &mut Configured) {
        if let Some(name) = &self.name {
            model.name = Some(name.clone());
        }
        if let Some(input) = &self.input {
            model.input = Some(input.clone());
        }
        if let Some(limits) = &self.input_limits {
            merge_input_limits(
                model.input_limits.get_or_insert(Value::Null),
                limits,
                &["images", "resize"],
            );
        }
        if let Some(cost) = &self.cost {
            cost.apply(&mut model.cost);
        }
        if let Some(output) = &self.output {
            model.output = Some(output.clone());
        }
        model.context_window = self.context_window.or(model.context_window);
        model.compat.image_input = self.compat.image_input.or(model.compat.image_input);
        model.compat.send_image_opt_in_header = self
            .compat
            .send_image_opt_in_header
            .or(model.compat.send_image_opt_in_header);
    }
}

// Pi merges input limits at the top level, in images, and in images.resize.
fn merge_input_limits(base: &mut Value, patch: &Map<String, Value>, nested: &[&str]) {
    if !base.is_object() {
        *base = Value::Object(Map::new());
    }
    let base = base.as_object_mut().expect("input limits object");
    for (field, value) in patch {
        if let Some((child, rest)) = nested.split_first()
            && field.as_str() == *child
        {
            if let Some(value) = value.as_object() {
                merge_input_limits(
                    base.entry(field.clone()).or_insert(Value::Null),
                    value,
                    rest,
                );
            }
        } else {
            base.insert(field.clone(), value.clone());
        }
    }
}

#[derive(Clone)]
struct Entry {
    provider: String,
    model: Configured,
    api: Api,
    base: Url,
    endpoint: Url,
    api_key: Option<String>,
    bundled_headers: BTreeMap<String, String>,
    cloudflare_default: bool,
    llama_root: Option<Url>,
}

type OperationOverrides = BTreeMap<String, BTreeMap<(Kind, String), OperationOverride>>;

#[derive(Clone, Default)]
pub(super) struct Catalogue(Vec<Entry>, Arc<OperationOverrides>);

/// Whether the provider defaults describe operations rather than chat routes.
pub(super) fn pi_operation_defaults(provider: &Value) -> bool {
    if !provider["api"].is_null() {
        return matches!(provider["api"].as_str(), Some("pi-decision" | "pi-image"));
    }
    provider["models"].as_array().is_some_and(|models| {
        models
            .iter()
            .all(|model| matches!(model["type"].as_str(), Some("classifier" | "image")))
            && models.iter().any(|model| {
                matches!(
                    (model["type"].as_str(), model["api"].as_str()),
                    (Some("classifier"), Some("pi-decision")) | (Some("image"), Some("pi-image"))
                )
            })
    })
}

struct OperationDefinition {
    model: Value,
    declared: bool,
    separate_bundled_route: bool,
}

struct OperationRoute<'a> {
    definition: &'a Value,
    api: Option<Api>,
}

// A declaration replaces an entry in place, or appends to the provider's list.
fn model_definitions<'a>(
    name: &str,
    bundled: &Value,
    profile: &'a Value,
    isolated: bool,
) -> (Vec<OperationDefinition>, Vec<OperationRoute<'a>>) {
    let mut models: Vec<_> = bundled["models"]
        .as_array()
        .into_iter()
        .flatten()
        .cloned()
        .map(|model| OperationDefinition {
            model,
            declared: false,
            separate_bundled_route: isolated,
        })
        .collect();
    let mut declared_routes = Vec::new();
    for definition in profile["models"].as_array().into_iter().flatten() {
        let kind = match definition["type"].as_str() {
            Some("classifier") => Kind::Classifier,
            Some("image") => Kind::Image,
            _ => continue,
        };
        let mut model = definition.clone();
        let previous = models.iter_mut().find(|entry| {
            entry.model["type"] == definition["type"] && entry.model["id"] == definition["id"]
        });
        let mut keep_bundled = false;
        if let Some(previous) = &previous {
            // Model headers can use the provider's configured route without changing the API.
            let headers_use_provider_url = profile["baseUrl"].as_str().is_some()
                && model["headers"]
                    .as_object()
                    .is_some_and(|headers| !headers.is_empty());
            keep_bundled = previous.separate_bundled_route
                && model["api"].is_null()
                && model["baseUrl"].is_null()
                && !headers_use_provider_url;
            // An explicit model API wins. Otherwise inherit the API of the
            // entry of the same type and ID before using provider defaults.
            if model["api"].is_null() {
                model["api"] = previous.model["api"].clone();
            }
            let inherit_base =
                keep_bundled || (!previous.separate_bundled_route && profile["baseUrl"].is_null());
            if model["baseUrl"].is_null() && inherit_base {
                model["baseUrl"] = previous.model["baseUrl"].clone();
            }
        }
        if isolated && !keep_bundled {
            // Keep each declaration's API so superseded routes still constrain credential binding.
            let api = serde_json::from_value(model["api"].clone())
                .ok()
                .and_then(|model_api| Api::for_operation(name, kind, model_api, profile));
            declared_routes.push(OperationRoute { definition, api });
        }
        let entry = OperationDefinition {
            model,
            declared: true,
            separate_bundled_route: keep_bundled,
        };
        if let Some(previous) = previous {
            *previous = entry;
        } else {
            models.push(entry);
        }
    }
    (models, declared_routes)
}

impl Catalogue {
    fn apply_discovered_overrides(&self, entry: &mut Entry) {
        if let Some(patch) = self
            .1
            .get(&entry.provider)
            .and_then(|patches| patches.get(&(entry.api.kind(), entry.model.id.clone())))
        {
            // Discovered endpoints keep their existing credential and header policy.
            patch.apply_metadata(&mut entry.model);
            if matches!(entry.api, Api::SystemOne) && entry.model.accepts_images() {
                entry.model.normalize_image_request_limit();
                entry
                    .model
                    .apply_image_request_cap(wire::MAX_LOCAL_INPUT_IMAGES);
            }
        }
    }

    fn radius_entries(&self, catalog: &radius_catalog::Catalog, kind: Kind) -> Vec<Entry> {
        let mut entries = radius_entries(catalog, kind);
        for entry in &mut entries {
            self.apply_discovered_overrides(entry);
        }
        entries
    }

    pub fn parse(providers: &Map<String, Value>) -> Result<Self> {
        let bundled: Map<String, Value> =
            serde_json::from_str(include_str!("../assets/operation-models-v1.6.0.json"))
                .expect("pinned Pi model operation catalogue");
        // Save the service limits before configured models replace bundled entries.
        let workers_ai_image_caps: BTreeMap<_, _> = bundled
            .get("cloudflare-workers-ai")
            .and_then(|provider| provider["models"].as_array())
            .into_iter()
            .flatten()
            .filter(|model| model["api"] == "cloudflare-workers-ai-system-one")
            .filter_map(|model| {
                let cap = model["inputLimits"]["images"]["maxPerRequest"].as_u64()?;
                Some((model["id"].as_str()?.to_owned(), cap))
            })
            .collect();
        let profiles: BTreeMap<_, _> = providers
            .iter()
            .filter(|(_, profile)| profile.is_object())
            .map(|(name, profile)| (name.to_ascii_lowercase(), profile))
            .collect();
        let names: BTreeSet<_> = bundled.keys().chain(profiles.keys()).collect();
        let mut overrides = OperationOverrides::new();
        let mut result = Vec::new();
        let mut seen = BTreeSet::new();
        for name in names {
            let bundled = bundled.get(name).unwrap_or(&Value::Null);
            let user_profile = profiles.get(name).copied().unwrap_or(&Value::Null);
            let profile = profiles.get(name).copied().unwrap_or(bundled);
            let isolated = pi_operation_defaults(profile);
            let mut patches = BTreeMap::new();
            for (kind, field) in [
                (Kind::Image, "imageModelOverrides"),
                (Kind::Classifier, "classifierModelOverrides"),
            ] {
                if let Some(raw) = profile.get(field) {
                    let raw = raw
                        .as_object()
                        .ok_or_else(|| Error::Config(format!("invalid {field} for {name}")))?;
                    for (id, raw) in raw {
                        patches.insert(
                            (kind, id.clone()),
                            OperationOverride::parse(name, kind, id, raw)?,
                        );
                    }
                }
            }

            // Include superseded routes when binding credentials. A typed
            // replacement may inherit a route from an earlier declaration.
            let configured_binding = configured_model_binding(name, profile);
            let (definitions, declared_routes) =
                model_definitions(name, bundled, user_profile, isolated);
            let route_definitions = || declared_routes.iter().map(|route| route.definition);
            let inferred_base = if profile["baseUrl"].as_str().is_some() {
                None
            } else if isolated {
                unambiguous_model_base(route_definitions())
            } else if official_base(name).is_none() {
                profile["models"]
                    .as_array()
                    .and_then(unambiguous_model_base)
            } else {
                None
            };

            for OperationDefinition {
                model,
                declared,
                separate_bundled_route,
            } in definitions
            {
                let provider = if separate_bundled_route {
                    bundled
                } else {
                    profile
                };
                let kind = match model["type"].as_str() {
                    Some("classifier") => Kind::Classifier,
                    Some("image") => Kind::Image,
                    _ => continue,
                };
                if model["api"].as_str().is_some()
                    && serde_json::from_value::<Api>(model["api"].clone()).is_err()
                {
                    continue;
                }
                let mut configured: Configured = serde_json::from_value(model.clone())
                    .map_err(|_| Error::Config(format!("invalid model operation for {name}")))?;
                let Some(api) = Api::for_operation(name, kind, configured.api, provider) else {
                    continue;
                };
                if name.is_empty()
                    || !name.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
                    || configured.id.trim().is_empty()
                    || configured.id.len() > 256
                    || !seen.insert((name.clone(), kind, configured.id.clone()))
                {
                    return Err(Error::Config(format!(
                        "invalid or duplicate operation model {name}/{}",
                        configured.id
                    )));
                }
                if !configured.cost.valid() {
                    return Err(Error::Config(format!(
                        "invalid operation model cost for {name}/{}",
                        configured.id
                    )));
                }
                let patch = patches.get(&(kind, configured.id.clone()));
                if let Some(patch) = patch {
                    patch.apply_metadata(&mut configured);
                }
                // Pi Decision is an explicitly configured route. A known
                // provider name does not establish an official decision endpoint.
                let default_base = match api {
                    Api::PiDecision | Api::PiImage => None,
                    _ => official_base(name),
                };
                let configured_base = configured
                    .base_url
                    .as_deref()
                    .or_else(|| provider["baseUrl"].as_str());
                let has_configured_base = configured_base.is_some();
                let allow_user_model_headers =
                    !isolated || (!separate_bundled_route && has_configured_base);
                let base = configured_base.or(default_base).ok_or_else(|| {
                    Error::Config(format!("operation provider {name} requires baseUrl"))
                })?;
                let cloudflare =
                    name == "cloudflare-workers-ai" && matches!(api, Api::WorkersAiSystemOne);
                let cloudflare_default = cloudflare
                    && (base.contains(CLOUDFLARE_ACCOUNT_PLACEHOLDER)
                        || (configured.base_url.is_none() && provider["baseUrl"].is_null()));
                let endpoint_for = |base: &str| {
                    let (base, endpoint) = operation_endpoints(base, api, cloudflare)?;
                    if name == "github-copilot"
                        && matches!(api, Api::SystemOne)
                        && !base.path().ends_with("/v1")
                        && base != endpoint
                    {
                        let versioned = format!("{}/v1", base.as_str().trim_end_matches('/'));
                        operation_endpoints(&versioned, api, cloudflare)
                    } else {
                        Ok((base, endpoint))
                    }
                };
                let (base, endpoint) = endpoint_for(base)?;
                if matches!(api, Api::SystemOne | Api::WorkersAiSystemOne) {
                    configured.normalize_image_request_limit();
                    let bundled_cap = if matches!(api, Api::WorkersAiSystemOne)
                        && (cloudflare || official_cloudflare_endpoint(&endpoint))
                    {
                        workers_ai_image_caps.get(&configured.id).copied()
                    } else {
                        None
                    };
                    if configured.accepts_images() || bundled_cap.is_some() {
                        configured.apply_image_request_cap(
                            bundled_cap.map_or(wire::MAX_LOCAL_INPUT_IMAGES, |cap| {
                                cap.min(wire::MAX_LOCAL_INPUT_IMAGES)
                            }),
                        );
                    }
                }
                let use_configured_auth = if isolated
                    && !separate_bundled_route
                    && provider["baseUrl"].as_str().is_none()
                {
                    has_configured_base
                        && !declared_routes.is_empty()
                        && declared_routes
                            .iter()
                            .zip(model_binding_bases(route_definitions()))
                            .filter(|(route, _)| {
                                // Distinct models can share a base across APIs. Replacements
                                // still have to agree with that model's earlier routes.
                                inferred_base.is_none()
                                    || (route.definition["type"] == model["type"]
                                        && route.definition["id"] == model["id"])
                            })
                            .all(|(route, base)| {
                                route.api == Some(api)
                                    && base
                                        .filter(|base| {
                                            !cloudflare
                                                || base.contains(CLOUDFLARE_ACCOUNT_PLACEHOLDER)
                                                    == cloudflare_default
                                        })
                                        .and_then(|base| endpoint_for(base).ok())
                                        .is_some_and(|(_, candidate)| candidate == endpoint)
                            })
                } else {
                    let key_base = match &configured_binding {
                        Some(binding) => binding.as_deref(),
                        None => provider["baseUrl"]
                            .as_str()
                            .or(default_base)
                            .or(inferred_base.as_deref().filter(|_| !separate_bundled_route)),
                    };
                    key_base
                        .map(endpoint_for)
                        .transpose()?
                        .is_some_and(|(_, candidate)| candidate == endpoint)
                };
                let inherited: BTreeMap<String, String> = if provider["headers"].is_null() {
                    BTreeMap::new()
                } else {
                    serde_json::from_value(provider["headers"].clone()).map_err(|_| {
                        Error::Config(format!("invalid operation provider headers for {name}"))
                    })?
                };
                let mut headers = BTreeMap::new();
                let mut bundled_headers = BTreeMap::new();
                // Provider headers can carry credentials under arbitrary names. Bind
                // all of them to the provider's resolved endpoint, just like its key.
                for (inherited, header, value) in inherited
                    .into_iter()
                    .map(|(header, value)| (true, header, value))
                    .chain(
                        std::mem::take(&mut configured.headers)
                            .into_iter()
                            .map(|(header, value)| (false, header, value)),
                    )
                {
                    let header = HeaderName::from_bytes(header.as_bytes()).map_err(|_| {
                        Error::Config(format!("invalid operation provider header name for {name}"))
                    })?;
                    if !inherited && !declared {
                        bundled_headers.insert(header.as_str().to_owned(), value.clone());
                    }
                    let send = if inherited {
                        use_configured_auth
                    } else {
                        !declared || allow_user_model_headers
                    };
                    if send {
                        headers.insert(header.as_str().to_owned(), value);
                    }
                }
                if let Some(patch) = patch.filter(|_| allow_user_model_headers) {
                    headers.extend(patch.headers.clone());
                }
                configured.headers = headers;
                let inherited: Compat = if provider["compat"].is_null() {
                    Compat::default()
                } else {
                    serde_json::from_value(provider["compat"].clone()).map_err(|_| {
                        Error::Config(format!("invalid operation compatibility for {name}"))
                    })?
                };
                configured.compat.image_input =
                    configured.compat.image_input.or(inherited.image_input);
                configured.compat.send_image_opt_in_header = configured
                    .compat
                    .send_image_opt_in_header
                    .or(inherited.send_image_opt_in_header);
                let api_key = use_configured_auth
                    .then(|| provider["apiKey"].as_str().map(str::to_owned))
                    .flatten();
                result.push(Entry {
                    provider: name.clone(),
                    model: configured,
                    api,
                    base,
                    endpoint,
                    api_key,
                    bundled_headers,
                    cloudflare_default,
                    llama_root: None,
                });
            }
            if !patches.is_empty() {
                overrides.insert(name.clone(), patches);
            }
        }
        Ok(Self(result, Arc::new(overrides)))
    }
    async fn list(
        &self,
        kind: Kind,
        provider: Option<&str>,
        id: Option<&str>,
        available: bool,
        keys: &Keys,
    ) -> Vec<Value> {
        let mut entries = Vec::new();
        let mut resolved = BTreeMap::new();
        for model in &self.0 {
            if model.api.kind() != kind
                || provider.is_some_and(|provider| model.provider != provider)
                || id.is_some_and(|id| model.model.id != id)
            {
                continue;
            }
            if available {
                let allows_keyless = model.allows_keyless(keys);
                let key = (
                    model.provider.as_str(),
                    model.endpoint.as_str(),
                    // Models at the same endpoint can differ in provider key inheritance.
                    model.api_key.is_some(),
                    allows_keyless,
                    model.llama_root.is_some(),
                );
                let usable = match resolved.get(&key) {
                    Some(usable) => *usable,
                    None => {
                        let usable = match model
                            .resolved_cloudflare(keys)
                            .ok()
                            .and_then(|model| model.credential(keys))
                        {
                            // Pi considers a saved Copilot subscription authenticated
                            // for discovery without refreshing it or applying its chat-only model filter.
                            Some(Credential::Copilot) => true,
                            Some(credential) => credential.resolve().await.is_ok(),
                            None => allows_keyless,
                        };
                        resolved.insert(key, usable);
                        usable
                    }
                };
                if !usable {
                    continue;
                }
            }
            entries.push(model.descriptor());
        }
        entries
    }
}

// None means no model-level endpoint was configured. Some(None) means that
// endpoints were configured but cannot be bound unambiguously.
pub(super) fn cloudflare_model_binding(models: &[Value]) -> Option<Option<String>> {
    if !models
        .iter()
        .any(|model| model["baseUrl"].as_str().is_some())
    {
        return None;
    }
    let binding = (|| {
        let mut bases = model_binding_bases(models);
        let first = bases.next()??;
        let expected = operation_endpoints(first, Api::WorkersAiSystemOne, true)
            .ok()?
            .1;
        for base in bases {
            let base = base?;
            if operation_endpoints(base, Api::WorkersAiSystemOne, true)
                .ok()?
                .1
                != expected
            {
                return None;
            }
        }
        Some(first.to_owned())
    })();
    Some(binding)
}

fn model_level_binding(provider: &Value) -> Option<Option<String>> {
    provider["models"]
        .as_array()
        .filter(|models| {
            models
                .iter()
                .any(|model| model["baseUrl"].as_str().is_some())
        })
        .map(unambiguous_model_base)
}

pub(super) fn configured_model_binding(name: &str, provider: &Value) -> Option<Option<String>> {
    if provider["baseUrl"].as_str().is_some() || pi_operation_defaults(provider) {
        return None;
    }
    match name {
        "cloudflare-workers-ai" => provider["models"]
            .as_array()
            .and_then(|models| cloudflare_model_binding(models)),
        "baseten" => model_level_binding(provider).map(|binding| {
            binding.map(|base| {
                let official = official_base("baseten").expect("Baseten official base");
                if ["systemone", "chat/completions"]
                    .into_iter()
                    .any(|route| base == format!("{official}/{route}"))
                {
                    official.to_owned()
                } else {
                    base
                }
            })
        }),
        "vercel-ai-gateway" | "github-copilot" | "opencode-go" => model_level_binding(provider),
        _ if official_base(name).is_none() => model_level_binding(provider),
        _ => None,
    }
}

// Keep each declared route in the binding check, even if a later definition
// replaces it. Only a typed replacement can inherit a missing base URL.
fn model_binding_bases<'a>(
    models: impl IntoIterator<Item = &'a Value>,
) -> impl Iterator<Item = Option<&'a str>> {
    let mut previous_bases = BTreeMap::new();
    models.into_iter().map(move |model| {
        let base = &model["baseUrl"];
        let (Some(kind @ ("image" | "classifier")), Some(id)) =
            (model["type"].as_str(), model["id"].as_str())
        else {
            return base.as_str();
        };
        let key = (kind, id);
        if let Some(base) = base.as_str() {
            previous_bases.insert(key, base);
            Some(base)
        } else if base.is_null() {
            previous_bases.get(&key).copied()
        } else {
            None
        }
    })
}

fn unambiguous_model_base<'a>(models: impl IntoIterator<Item = &'a Value>) -> Option<String> {
    let mut bases = BTreeSet::new();
    for base in model_binding_bases(models) {
        let mut base = Url::parse(base?).ok()?;
        let path = base.path().trim_end_matches('/').to_owned();
        base.set_path(&path);
        bases.insert(base.to_string());
    }
    (bases.len() == 1)
        .then(|| bases.into_iter().next())
        .flatten()
}

pub(super) fn official_base(provider: &str) -> Option<&'static str> {
    match provider {
        "openai" => Some("https://api.openai.com/v1"),
        "baseten" => Some("https://inference.baseten.co/v1"),
        "typesafe" => Some("https://api.typesafe.ai/v1"),
        "openrouter" => Some("https://openrouter.ai/api/v1"),
        "vercel-ai-gateway" => Some("https://ai-gateway.vercel.sh/typesafe/v1"),
        "cloudflare-workers-ai" => Some(CLOUDFLARE_TEMPLATE),
        "opencode" => Some("https://opencode.ai/inference/systemone/v1"),
        "opencode-go" => Some("https://opencode.ai/inference/go/systemone/v1"),
        "github-copilot" => Some("https://api.individual.githubcopilot.com/v1"),
        _ => None,
    }
}

pub(super) fn plain_http_loopback(url: &Url) -> bool {
    url.scheme() == "http" && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
}

fn endpoints(value: &str, route: &str) -> Result<(Url, Url)> {
    let mut base =
        Url::parse(value).map_err(|_| Error::Config("invalid operation model baseUrl".into()))?;
    if !(base.scheme() == "https" || plain_http_loopback(&base))
        || base.host_str().is_none()
        || !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return Err(Error::Config("invalid operation model baseUrl".into()));
    }
    let path = base.path().trim_end_matches('/').to_owned();
    base.set_path(&path);
    let endpoint = if base
        .path()
        .trim_end_matches('/')
        .ends_with(&format!("/{route}"))
    {
        base.clone()
    } else {
        Url::parse(&format!("{}/{route}", base.as_str().trim_end_matches('/')))
            .map_err(|_| Error::Config("invalid operation model endpoint".into()))?
    };
    Ok((base, endpoint))
}

fn official_cloudflare_endpoint(endpoint: &Url) -> bool {
    if endpoint.scheme() != "https"
        || endpoint.host_str() != Some("api.cloudflare.com")
        || endpoint.port().is_some()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return false;
    }
    let parts: Vec<_> = endpoint.path().split('/').collect();
    matches!(parts.as_slice(), ["", "client", "v4", "accounts", account, "ai", "run"]
        if valid_cloudflare_account(account))
}

pub(super) fn valid_cloudflare_account(account: &str) -> bool {
    !account.is_empty()
        && account.len() <= 128
        && account.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

fn operation_endpoints(value: &str, api: Api, cloudflare: bool) -> Result<(Url, Url)> {
    let route = api.route();
    if matches!(api, Api::LlamaCppClassifier) {
        let value = value.trim_end_matches('/');
        let root = value.strip_suffix("/v1").unwrap_or(value);
        let (base, _) = endpoints(root, route)?;
        let endpoint = llama_cpp::endpoint(&base, route);
        return Ok((base, endpoint));
    }
    if value.contains(CLOUDFLARE_ACCOUNT_PLACEHOLDER) {
        if !cloudflare || value.matches(CLOUDFLARE_ACCOUNT_PLACEHOLDER).count() != 1 {
            return Err(Error::Config(
                "invalid Cloudflare account placeholder".into(),
            ));
        }
        let replaced = value.replace(CLOUDFLARE_ACCOUNT_PLACEHOLDER, "piaccountplaceholder");
        let (base, endpoint) = endpoints(&replaced, route)?;
        if endpoint != endpoints(CLOUDFLARE_TEMPLATE, route)?.1 {
            return Err(Error::Config(
                "invalid Cloudflare account placeholder endpoint".into(),
            ));
        }
        return Ok((base, endpoint));
    }
    endpoints(value, route)
}

async fn resolve_header(value: &str, env: Option<&Map<String, Value>>) -> Option<String> {
    if value.starts_with('!') {
        pi_rs_coding_agent::mcp::resolve_value(value).await.ok()
    } else {
        super::model_profiles::expand_value_with_env(value, env)
    }
}

impl Entry {
    fn configured_headers(&self, endpoint: &Url) -> &BTreeMap<String, String> {
        if endpoint == &self.endpoint {
            &self.model.headers
        } else {
            // Copilot can route to an account-specific host. Its bundled client
            // headers can follow that route, while user headers are endpoint-bound.
            &self.bundled_headers
        }
    }

    fn allows_keyless(&self, keys: &Keys) -> bool {
        self.llama_root.is_some()
            || matches!(self.api, Api::LlamaCppClassifier)
            || matches!(
                self.router_credential(keys, |name| std::env::var(name).ok()),
                Some(None)
            )
    }

    fn router_credential(
        &self,
        keys: &Keys,
        env: impl Fn(&str) -> Option<String>,
    ) -> Option<Option<Credential>> {
        if self.provider != "llama.cpp" {
            return None;
        }
        let (root, key) = llama_discovery::configured_server(keys, env)?;
        let (_, endpoint) = llama_discovery::classifier_endpoints(&root, self.api)?;
        (endpoint == self.endpoint).then_some(key)
    }

    fn is_official(&self) -> bool {
        if matches!(self.api, Api::PiDecision | Api::PiImage) {
            return false;
        }
        if self.provider == "github-copilot" {
            return matches!(self.api, Api::SystemOne)
                && self.endpoint.as_str() == super::copilot_auth::CLASSIFIER_ENDPOINT;
        }
        self.cloudflare_default
            || (self.provider == "cloudflare-workers-ai"
                && matches!(self.api, Api::WorkersAiSystemOne)
                && official_cloudflare_endpoint(&self.endpoint))
            || official_base(&self.provider)
                .and_then(|base| endpoints(base, self.api.route()).ok())
                .is_some_and(|(_, endpoint)| endpoint == self.endpoint)
    }

    fn resolved_cloudflare(&self, keys: &Keys) -> Result<Self> {
        self.resolved_cloudflare_with_env(keys, |name| std::env::var(name).ok())
    }

    fn resolved_cloudflare_with_env(
        &self,
        keys: &Keys,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let mut entry = self.clone();
        if self.cloudflare_default {
            let stored = keys.cloudflare_operation_account().map(str::to_owned);
            let account = stored
                .or_else(|| env("CLOUDFLARE_ACCOUNT_ID"))
                .filter(|account| valid_cloudflare_account(account))
                .ok_or_else(|| Error::Config("missing or invalid Cloudflare account ID".into()))?;
            let base = format!("https://api.cloudflare.com/client/v4/accounts/{account}/ai");
            (entry.base, entry.endpoint) = endpoints(&base, self.api.route())?;
        }
        Ok(entry)
    }

    fn descriptor(&self) -> Value {
        let mut value = json!({
            "type": self.api.kind(),
            "provider": self.provider,
            "id": self.model.id,
            "name": self.model.name.as_deref().unwrap_or(&self.model.id),
            "api": self.api,
            "input": self.model.input.clone().unwrap_or_else(|| vec!["text".into()]),
            "cost": self.model.cost,
        });
        if let Some(rank) = self.model.rank {
            value["rank"] = json!(rank);
        }
        if let Some(label) = &self.model.label {
            value["label"] = json!(label);
        }
        if let Some(window) = self.model.context_window {
            value["contextWindow"] = json!(window);
        }
        if let Some(limits) = &self.model.input_limits {
            value["inputLimits"] = limits.clone();
        }
        if self.model.compat.image_input.is_some()
            || self.model.compat.send_image_opt_in_header.is_some()
        {
            value["compat"] = json!(self.model.compat);
        }
        if self.api.kind() == Kind::Image {
            value["output"] = json!(
                self.model
                    .output
                    .clone()
                    .unwrap_or_else(|| vec!["image".into()])
            );
        }
        value
    }

    fn credential(&self, keys: &Keys) -> Option<Credential> {
        self.credential_with_env(keys, |name| std::env::var(name).ok())
    }

    fn credential_with_env(
        &self,
        keys: &Keys,
        env: impl Fn(&str) -> Option<String>,
    ) -> Option<Credential> {
        if let Some(root) = &self.llama_root {
            return match llama_discovery::configured_server(keys, env) {
                Some((configured, key)) if configured == *root => key,
                _ => Some(Credential::Invalid),
            };
        }
        let official = self.is_official();
        if let Some(key) =
            keys.operation_credential(&self.provider, self.endpoint.as_str(), official)
        {
            return Some(key.clone());
        }
        if let Some(key) = self.api_key.as_deref() {
            return Some(match Credential::configured(key) {
                Some(Credential::Literal(value)) if super::model_auth::valid_key(&value) => {
                    Credential::Literal(value)
                }
                Some(credential @ Credential::Command(_)) => credential,
                _ => Credential::Invalid,
            });
        }
        if let Some(key) = self.router_credential(keys, &env) {
            return key;
        }
        {
            let key = match (self.provider.as_str(), official) {
                ("baseten", true) => "BASETEN_API_KEY",
                ("typesafe", true) => "TYPESAFE_API_KEY",
                ("openai", true) => "OPENAI_API_KEY",
                ("openrouter", true) => "OPENROUTER_API_KEY",
                ("vercel-ai-gateway", true) => "AI_GATEWAY_API_KEY",
                ("cloudflare-workers-ai", true) => "CLOUDFLARE_API_KEY",
                ("opencode" | "opencode-go", true) => "OPENCODE_API_KEY",
                ("github-copilot", true) => "COPILOT_GITHUB_TOKEN",
                _ => return None,
            };
            env(key)
                .filter(|key| super::model_auth::valid_key(key))
                .map(Credential::Literal)
        }
    }

    fn accepts_images(&self) -> bool {
        self.model.accepts_images()
    }

    fn openrouter_compat(&self) -> bool {
        self.provider == "openrouter"
            || self
                .base
                .host_str()
                .is_some_and(|host| host == "openrouter.ai" || host.ends_with(".openrouter.ai"))
    }

    fn image_input(&self) -> ImageInput {
        self.model.compat.image_input.unwrap_or_else(|| {
            if matches!(self.api, Api::WorkersAiSystemOne) {
                if self.model.id.starts_with("@cf/cloudflare/clef") {
                    ImageInput::Images
                } else {
                    ImageInput::Assets
                }
            } else if self.openrouter_compat() {
                ImageInput::StateImageUrls
            } else {
                ImageInput::Assets
            }
        })
    }
}

#[derive(Clone)]
pub(super) struct Operations {
    args: Cli,
    // The registered Code Mode tool and the runtime share the active chat route.
    chat_args: Arc<RwLock<Option<Arc<Cli>>>>,
    http: Arc<RwLock<HttpOptions>>,
}

#[derive(Clone)]
struct HttpOptions {
    client: reqwest::Client,
    radius_decision_client: reqwest::Client,
    settings: super::config::Settings,
    radius: RadiusCatalogCache,
}

impl Operations {
    pub fn new(args: &Cli) -> Result<Self> {
        let http = Self::http_options(args, Self::http_client(args, true)?)?;
        Ok(Self {
            args: args.clone(),
            chat_args: Default::default(),
            http: Arc::new(RwLock::new(http)),
        })
    }

    #[cfg(test)]
    fn with_client(args: Cli, client: reqwest::Client) -> Self {
        let http = Self::http_options(&args, client).unwrap();
        Self {
            args,
            chat_args: Default::default(),
            http: Arc::new(RwLock::new(http)),
        }
    }

    fn http_options(args: &Cli, client: reqwest::Client) -> Result<HttpOptions> {
        Ok(HttpOptions {
            client,
            radius_decision_client: Self::http_client(args, false)?,
            settings: args.settings.clone(),
            radius: RadiusCatalogCache::default(),
        })
    }

    pub(super) fn update_http_client(&self, args: &Cli) -> Result<()> {
        let http = Self::http_options(args, Self::http_client(args, true)?)?;
        *self.http.write().expect("model operation HTTP options") = http;
        Ok(())
    }

    pub(super) fn update_chat_model(&self, args: &Cli, provider: &Provider, model: &str) {
        let mut selected = args.clone();
        selected.endpoint = args.endpoint_for(provider).to_owned();
        selected.provider = provider.clone();
        selected.model = model.to_owned();
        *self.chat_args.write().expect("model operation chat route") = Some(Arc::new(selected));
    }

    fn current_http(&self) -> HttpOptions {
        self.http
            .read()
            .expect("model operation HTTP options")
            .clone()
    }

    async fn cached_radius_catalog(
        &self,
        kind: Kind,
        available_only: bool,
    ) -> Result<Option<Arc<radius_catalog::Catalog>>> {
        let http = self.current_http();
        let mut args = self.args.clone();
        args.settings = http.settings;
        args.model_keys = Keys::load_async().await?;
        let gateway = super::radius_auth::Gateway::configured_with_settings(&args.settings)?;
        let endpoint = args.model_endpoint_for(&Provider::Radius, None);
        if endpoint != gateway.model_endpoint().as_str() {
            return Ok(None);
        }
        let origin = gateway.url("/");
        let public_baseline = || {
            if kind == Kind::Image && !available_only {
                radius_catalog::baseline(&origin)
            } else {
                None
            }
        };
        // An unresolved credential has no account identity. It must not be
        // executed or used to select a cached catalogue for a general listing.
        let token = match args.model_credential_for(&Provider::Radius, endpoint) {
            Some(credential) => match credential.literal() {
                Some(token) => Some(token.to_owned()),
                None => return Ok(public_baseline()),
            },
            None => None,
        };
        let client = PiMessages::radius(endpoint, token, gateway)?
            .with_context_probe(false)
            .with_radius_catalog_cache(http.radius);
        Ok(client.catalog().await?.or_else(public_baseline))
    }

    async fn radius_client(&self) -> Result<Option<PiMessages>> {
        let http = self.current_http();
        let mut args = self.args.clone();
        args.settings = http.settings;
        args.model_keys = Keys::load_async().await?;
        let client = args
            .connect_provider(&Provider::Radius, None)?
            .with_context_probes(!args.offline);
        Ok(match client.resolve_affinity_headers().await?.0 {
            Client::PiMessages(client) => Some(client.with_radius_catalog_cache(http.radius)),
            _ => None,
        })
    }

    async fn radius_operations(
        &self,
        kind: Kind,
        cancel: &pi_rs::CancellationToken,
        available_only: bool,
    ) -> Result<Vec<Entry>> {
        let discover = async {
            let catalog = if self.args.offline || !available_only {
                self.cached_radius_catalog(kind, available_only).await
            } else {
                let Ok(Some(radius)) = self.radius_client().await else {
                    return Vec::new();
                };
                radius.catalog().await
            };
            let Ok(Some(catalog)) = catalog else {
                return Vec::new();
            };
            self.args
                .model_profiles
                .operations()
                .radius_entries(&catalog, kind)
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            entries = discover => Ok(entries),
        }
    }

    async fn radius_operation(
        &self,
        kind: Kind,
        model_id: Option<&str>,
    ) -> Result<Option<(Entry, String, HeaderMap)>> {
        let Some(radius) = self.radius_client().await? else {
            return Ok(None);
        };
        let Some((catalog, token)) = radius.operation_catalog_with_token().await? else {
            return Ok(None);
        };
        Ok(self
            .args
            .model_profiles
            .operations()
            .radius_entries(&catalog, kind)
            .into_iter()
            .find(|entry| Some(entry.model.id.as_str()) == model_id)
            .map(|entry| (entry, token, radius.context_headers())))
    }

    fn http_client(args: &Cli, allow_retry: bool) -> Result<reqwest::Client> {
        Self::route_http_client(&args.settings, args.model_timeout_secs, allow_retry, false)
    }

    fn route_http_client(
        settings: &super::config::Settings,
        timeout_secs: u64,
        allow_retry: bool,
        direct: bool,
    ) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(timeout_secs));
        if !allow_retry {
            builder = builder.retry(reqwest::retry::never());
        }
        if !direct {
            for proxy in super::http_proxy::configured(settings)? {
                builder = builder.proxy(proxy);
            }
        }
        if let Some(timeout) = settings.http_idle_timeout() {
            builder = builder.read_timeout(timeout);
        }
        builder
            .build()
            .map_err(|_| Error::Config("could not initialize model operation HTTP client".into()))
    }

    pub async fn discover_llama(&mut self) {
        let keys = Keys::load_async().await.unwrap_or_default();
        let Some((root, key)) =
            llama_discovery::configured_server(&keys, |name| std::env::var(name).ok())
        else {
            return;
        };
        let key = match key {
            Some(key) if self.args.offline => match key.literal() {
                Some(secret) => Some(secret.to_owned()),
                None => return,
            },
            Some(key) => match tokio::time::timeout(Duration::from_secs(2), key.resolve()).await {
                Ok(Ok(secret)) => Some(secret),
                _ => return,
            },
            None => None,
        };
        let cache = super::config::agent_dir().join("llama-classifier-models.json");
        let client = if self.args.offline {
            None
        } else {
            let http = self.current_http();
            if plain_http_loopback(&root) {
                Self::route_http_client(&http.settings, self.args.model_timeout_secs, true, true)
                    .ok()
            } else {
                Some(http.client)
            }
        };
        let discovered =
            llama_discovery::catalogue(client.as_ref(), &root, key.as_deref(), cache).await;
        let catalogue = self.args.model_profiles.operations_mut();
        for mut entry in discovered {
            if !catalogue.0.iter().any(|model| {
                model.provider == entry.provider
                    && model.api.kind() == entry.api.kind()
                    && model.model.id == entry.model.id
            }) {
                catalogue.apply_discovered_overrides(&mut entry);
                catalogue.0.push(entry);
            }
        }
    }
}

pub(super) fn configured_llama_chat_router(
    keys: &Keys,
    env: impl Fn(&str) -> Option<String>,
) -> Option<(Url, Option<Credential>)> {
    llama_discovery::configured_server(keys, env)
}

pub(super) fn llama_chat_base(root: &Url) -> Url {
    llama_cpp::endpoint(root, "v1")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LlamaRouterAction {
    Load,
    Unload,
}

impl LlamaRouterAction {
    pub fn verb(self) -> &'static str {
        match self {
            Self::Load => "Load",
            Self::Unload => "Unload",
        }
    }
}

pub(super) struct LlamaRouterModelStatus {
    pub id: String,
    pub status: String,
    pub source: Option<Arc<str>>,
    pub action: Option<LlamaRouterAction>,
}

pub(super) struct LlamaRouterCatalog {
    pub rows: Vec<LlamaRouterModelStatus>,
    pub feedback: Option<Result<String>>,
}

#[derive(Clone)]
pub(super) struct LlamaRouter {
    root: Url,
    credential: Option<Credential>,
}

impl LlamaRouter {
    pub fn configured(args: &Cli) -> Result<Self> {
        let (root, credential) =
            configured_llama_chat_router(&args.model_keys, |name| std::env::var(name).ok())
                .ok_or_else(|| {
                    Error::Config(
                        "Configure a llama.cpp router with LLAMA_BASE_URL or llama.cpp credentials"
                            .into(),
                    )
                })?;
        Ok(Self { root, credential })
    }

    async fn transport(&self, args: &Cli) -> Result<(reqwest::Client, Option<String>)> {
        let client = Operations::route_http_client(
            &args.settings,
            args.model_timeout_secs,
            false,
            plain_http_loopback(&self.root),
        )?;
        let key = match &self.credential {
            Some(credential) => Some(
                tokio::time::timeout(Duration::from_secs(2), credential.resolve())
                    .await
                    .map_err(|_| {
                        Error::Config("llama.cpp credential resolution timed out".into())
                    })??,
            ),
            None => None,
        };
        Ok((client, key))
    }

    pub async fn catalog(
        &self,
        args: &Cli,
        change: Option<(LlamaRouterAction, &str)>,
    ) -> Result<LlamaRouterCatalog> {
        let (client, key) = self.transport(args).await?;
        let router = llama_discovery::RouterModels::new(&client, &self.root, key.as_deref());
        let Some((action, id)) = change else {
            return Ok(LlamaRouterCatalog {
                rows: router.status(false).await?,
                feedback: None,
            });
        };

        let timeout = Duration::from_secs(args.model_timeout_secs);
        let result = router.change_and_wait(action, id, timeout).await;
        let rows = router.status(false).await.map_err(|refresh| {
            let outcome = match &result {
                Ok(()) => format!("{} completed for {id}", action.verb()),
                Err(error) => format!("{} {id} · {error}", action.verb()),
            };
            Error::Model(format!(
                "{outcome} · Could not refresh router status. {refresh}"
            ))
        })?;
        let feedback = result
            .map(|()| match action {
                LlamaRouterAction::Load
                    if rows
                        .iter()
                        .any(|row| row.id == id && row.status == "loaded") =>
                {
                    format!("Loaded {id}")
                }
                LlamaRouterAction::Load => format!("Load started for {id}"),
                LlamaRouterAction::Unload => format!("Unloaded {id}"),
            })
            .map_err(|error| Error::Model(format!("{} {id} · {error}", action.verb())));
        Ok(LlamaRouterCatalog {
            rows,
            feedback: Some(feedback),
        })
    }

    pub async fn download(
        &self,
        args: &Cli,
        id: &str,
        stop: tokio::sync::oneshot::Receiver<()>,
        progress: &tokio::sync::watch::Sender<String>,
    ) -> Result<LlamaRouterCatalog> {
        use llama_discovery::DownloadOutcome;

        let (client, key) = self.transport(args).await?;
        let router = llama_discovery::RouterModels::new(&client, &self.root, key.as_deref());
        let timeout = Duration::from_secs(args.model_timeout_secs);
        let result = tokio::time::timeout(
            timeout,
            router.download_and_wait(id, timeout.min(Duration::from_secs(15)), stop, progress),
        )
        .await
        .unwrap_or_else(|_| {
            Err(Error::Model(
                "Timed out waiting for the llama.cpp download".into(),
            ))
        });
        let reload = matches!(&result, Ok(DownloadOutcome::Downloaded));
        let feedback = result
            .map(|outcome| match outcome {
                DownloadOutcome::Downloaded => format!("Downloaded {id}"),
                DownloadOutcome::Stopped => format!("Paused download of {id}"),
                DownloadOutcome::Incomplete => format!("Download incomplete for {id}"),
            })
            .map_err(|error| Error::Model(format!("Download {id} · {error}")));
        let rows = router.status(reload).await.map_err(|error| {
            let outcome = match &feedback {
                Ok(message) => message.clone(),
                Err(error) => error.to_string(),
            };
            Error::Model(format!(
                "{outcome} · Could not refresh router status. {error}"
            ))
        })?;
        Ok(LlamaRouterCatalog {
            rows,
            feedback: Some(feedback),
        })
    }
}

#[derive(Clone, Default, Deserialize, PartialEq, Serialize)]
struct LlamaTemplateThinking {
    // Keep the existing cache field so older snapshots retain their binary observation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template_reasoning: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template_efforts: Option<LlamaThinkingEfforts>,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub(super) struct LlamaThinkingEfforts {
    levels: Vec<String>,
    off_none: bool,
}

impl LlamaThinkingEfforts {
    pub(super) fn active_effort<'a>(&self, level: Option<&'a str>) -> Option<&'a str> {
        level.filter(|level| self.levels.iter().any(|active| active == level))
    }

    pub(super) fn off_effort(&self) -> Option<&'static str> {
        self.off_none.then_some("none")
    }
}

#[derive(Clone)]
pub(super) struct LlamaChatModel {
    pub context_window: u32,
    pub images: bool,
    thinking: LlamaTemplateThinking,
    pub rank: Option<u8>,
    pub label: Option<String>,
}

impl LlamaChatModel {
    pub(super) fn reasoning(&self) -> bool {
        self.thinking.template_reasoning.unwrap_or(false)
    }

    pub(super) fn thinking_efforts(&self) -> Option<&LlamaThinkingEfforts> {
        self.thinking.template_efforts.as_ref()
    }

    pub(super) fn thinking_levels(&self) -> Vec<String> {
        let mut levels = vec!["off".into()];
        if let Some(efforts) = self.thinking_efforts() {
            levels.extend(efforts.levels.iter().cloned());
        } else if self.reasoning() {
            levels.push("medium".into());
        }
        levels
    }
}

pub(super) struct LlamaChatCatalog {
    endpoint: String,
    credential: Option<Credential>,
    scope: Option<String>,
    cache_revision: Option<llama_discovery::CacheRevision>,
    pub models: indexmap::IndexMap<String, LlamaChatModel>,
}

impl LlamaChatCatalog {
    pub(super) fn matches(&self, args: &Cli, provider: &super::Provider, endpoint: &str) -> bool {
        provider.id() == "llama.cpp"
            && endpoint == self.endpoint
            && args.model_profiles.llama_router(endpoint).is_some()
            && args.model_credential_for(provider, endpoint) == self.credential
    }
}

#[derive(Clone, Copy)]
pub(super) enum LlamaCachePolicy {
    ReadWrite,
    ReadOnly,
}

pub(super) async fn llama_chat_models(
    args: &Cli,
    provider: &super::Provider,
    endpoint: &str,
    probe: bool,
    cache_policy: LlamaCachePolicy,
) -> Option<Arc<LlamaChatCatalog>> {
    if provider.id() != "llama.cpp" {
        return None;
    }
    let root = args.model_profiles.llama_router(endpoint)?;
    let live = probe && !args.offline;
    let credential = args.model_credential_for(provider, endpoint);
    let token = match &credential {
        Some(credential) if live => {
            match tokio::time::timeout(Duration::from_secs(2), credential.resolve()).await {
                Ok(Ok(token)) => Some(Some(token)),
                _ => None,
            }
        }
        Some(credential) => credential.literal().map(|token| Some(token.to_owned())),
        None => Some(None),
    };
    let (scope, cache_revision, models) = if let Some(token) = token {
        let client = live
            .then(|| {
                Operations::route_http_client(
                    &args.settings,
                    args.model_timeout_secs,
                    false,
                    plain_http_loopback(root),
                )
                .ok()
            })
            .flatten();
        let cache = super::config::agent_dir().join("llama-classifier-models.json");
        let previous = args
            .llama_chat_catalog
            .as_ref()
            .filter(|catalog| catalog.matches(args, provider, endpoint))
            .cloned();
        llama_discovery::chat_catalogue(
            client.as_ref(),
            root,
            token.as_deref(),
            cache,
            cache_policy,
            previous,
        )
        .await
    } else {
        Default::default()
    };
    Some(Arc::new(LlamaChatCatalog {
        endpoint: endpoint.to_owned(),
        credential,
        scope,
        cache_revision,
        models,
    }))
}

fn radius_entries(catalog: &radius_catalog::Catalog, kind: Kind) -> Vec<Entry> {
    let api = match kind {
        Kind::Classifier => Api::PiDecision,
        Kind::Image => Api::PiImage,
        Kind::Chat => return Vec::new(),
    };
    let base = &catalog.base;
    let mut endpoint = base.clone();
    endpoint.set_path(&format!(
        "{}/{}",
        base.path().trim_end_matches('/'),
        api.route()
    ));
    let entry =
        |id: &str, name: &str, input: &[String], output, context_window, cost: &Cost| Entry {
            provider: "radius".into(),
            model: Configured {
                id: id.into(),
                name: Some(name.into()),
                rank: None,
                label: None,
                api: Some(api),
                base_url: None,
                input: Some(input.to_vec()),
                output,
                input_limits: None,
                context_window,
                cost: cost.clone(),
                headers: BTreeMap::new(),
                compat: Compat::default(),
            },
            api,
            base: base.clone(),
            endpoint: endpoint.clone(),
            api_key: None,
            bundled_headers: BTreeMap::new(),
            cloudflare_default: false,
            llama_root: None,
        };
    match kind {
        Kind::Classifier => catalog
            .classifiers
            .iter()
            .map(|model| {
                entry(
                    &model.id,
                    &model.name,
                    &model.input,
                    None,
                    Some(model.context_window),
                    &model.cost,
                )
            })
            .collect(),
        Kind::Image => catalog
            .images
            .iter()
            .map(|model| {
                entry(
                    &model.id,
                    &model.name,
                    &model.input,
                    Some(model.output.clone()),
                    None,
                    &model.cost,
                )
            })
            .collect(),
        Kind::Chat => Vec::new(),
    }
}

impl Extension for Operations {
    fn id(&self) -> &str {
        "native-model-operations"
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(self.clone())]
    }
}

#[async_trait::async_trait]
impl Tool for Operations {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: TOOL.into(),
            description:
                "Private native model catalogue and classifier or image invocation for codemode"
                    .into(),
            parameters: json!({"type":"object","properties":{
                "action":{"enum":["list","resolve","classify","generateImages"]},
                "type":{"enum":["chat","classifier","image"]},
                "provider":{"type":"string"},"id":{"type":"string"},
                "available":{"type":"boolean"},"context":{"type":"object"},
                "options":{"type":"object","properties":{
                    "aspectRatio":{"type":"string","minLength":1},
                    "size":{"type":"string","minLength":1},
                    "sessionId":{"type":"string"},
                    "metadata":{"type":"object"}
                },"additionalProperties":false}
            },"required":["action"],"additionalProperties":false}),
        }
    }

    fn execution(&self) -> ToolExecution {
        ToolExecution::ParallelRead
    }

    async fn invoke(&self, args: Value, context: ToolContext) -> Outcome {
        self.invoke_operation(args, &context.cancellation).await
    }
}

#[async_trait::async_trait]
impl pi_rs::Classifier for Operations {
    async fn classify(
        &self,
        request: &pi_rs::ClassifierRequest,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<pi_rs::ClassifierResult> {
        let args = json!({
            "action": "classify",
            "provider": request.provider,
            "id": request.model,
            "context": request.context,
            "options": request.options,
        });
        match self.invoke_operation(args, cancellation).await {
            Outcome::Structured { data, .. } => serde_json::from_value(data)
                .map_err(|_| Error::Model("invalid native classifier result".into())),
            Outcome::Failed(_) if cancellation.is_cancelled() => Err(Error::Cancelled),
            Outcome::Failed(message) => Err(Error::Model(message)),
            _ => Err(Error::Model("invalid native classifier outcome".into())),
        }
    }
}

impl Operations {
    async fn invoke_operation(
        &self,
        args: Value,
        cancellation: &pi_rs::CancellationToken,
    ) -> Outcome {
        let catalogue = self.args.model_profiles.operations();
        let provider = args["provider"].as_str();
        if args["action"] == "resolve" {
            let kind = serde_json::from_value::<Kind>(args["type"].clone()).ok();
            let found = catalogue.0.iter().any(|model| {
                Some(model.api.kind()) == kind
                    && Some(model.provider.as_str()) == provider
                    && Some(model.model.id.as_str()) == args["id"].as_str()
            });
            let found = if !found
                && provider == Some("radius")
                && let Some(kind @ (Kind::Classifier | Kind::Image)) = kind
            {
                match self.radius_operations(kind, cancellation, true).await {
                    Ok(entries) => entries
                        .iter()
                        .any(|entry| Some(entry.model.id.as_str()) == args["id"].as_str()),
                    Err(error) => return Outcome::Failed(error.to_string()),
                }
            } else {
                found
            };
            return if found {
                Outcome::Structured {
                    data: json!(true),
                    attachments: vec![],
                }
            } else {
                let requested = match kind {
                    Some(Kind::Classifier) => "classifier",
                    Some(Kind::Image) => "image",
                    _ => return Outcome::Failed("invalid model operation type".into()),
                };
                let id = args["id"].as_str().unwrap_or_default();
                let provider = provider.unwrap_or_default();
                let actual = if !self.chat_models(Some(provider), Some(id), false).is_empty() {
                    Some("chat")
                } else {
                    [Kind::Image, Kind::Classifier]
                        .into_iter()
                        .find_map(|other| {
                            (Some(other) != kind
                                && catalogue.0.iter().any(|model| {
                                    model.api.kind() == other
                                        && model.provider == provider
                                        && model.model.id == id
                                }))
                            .then_some(if other == Kind::Image {
                                "image"
                            } else {
                                "classifier"
                            })
                        })
                };
                let article = |value| {
                    if value == "image" {
                        "an image"
                    } else if value == "chat" {
                        "a chat"
                    } else {
                        "a classifier"
                    }
                };
                let hint = format!(
                    "List the {requested} models you can use with models.getAvailableOfType(\"{requested}\")."
                );
                let message = if let Some(actual) = actual {
                    format!(
                        "\"{provider}/{id}\" is {} model, not {} model. {hint}",
                        article(actual),
                        article(requested)
                    )
                } else {
                    format!("Unknown {requested} model \"{provider}/{id}\". {hint}")
                };
                Outcome::Failed(message)
            };
        }
        if args["action"] == "list" {
            // Unfiltered catalogue lookups do not consult credentials in Pi.
            let keys = if args["available"] == true {
                match load_operation_keys(cancellation).await {
                    Ok(keys) => keys,
                    Err(error) => return Outcome::Failed(error.to_string()),
                }
            } else {
                Keys::default()
            };
            let kind = serde_json::from_value::<Kind>(args["type"].clone()).unwrap_or(Kind::Chat);
            let entries = if kind == Kind::Chat {
                self.chat_models(provider, args["id"].as_str(), args["available"] == true)
            } else {
                let id = args["id"].as_str();
                let mut entries = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        return Outcome::Failed(Error::Cancelled.to_string());
                    }
                    entries = catalogue.list(kind, provider, id, args["available"] == true, &keys) => entries,
                };
                if provider.is_none_or(|provider| provider == "radius") {
                    let discovered = match self
                        .radius_operations(kind, cancellation, args["available"] == true)
                        .await
                    {
                        Ok(entries) => entries,
                        Err(error) => return Outcome::Failed(error.to_string()),
                    };
                    for entry in discovered.into_iter().filter(|entry| {
                        id.is_none_or(|id| entry.model.id == id)
                            && !catalogue.0.iter().any(|model| {
                                model.provider == "radius"
                                    && model.api.kind() == kind
                                    && model.model.id == entry.model.id
                            })
                    }) {
                        entries.push(entry.descriptor());
                    }
                }
                entries
            };
            return Outcome::Structured {
                data: json!(entries),
                attachments: vec![],
            };
        }
        let kind = if args["action"] == "classify" {
            Kind::Classifier
        } else {
            Kind::Image
        };
        let configured = catalogue.0.iter().find(|model| {
            model.api.kind() == kind
                && Some(model.provider.as_str()) == provider
                && Some(model.model.id.as_str()) == args["id"].as_str()
        });
        let unavailable = |error| {
            if matches!(error, Error::Cancelled) {
                if let Some(entry) = configured {
                    return finish_operation(operation_result(entry), Err(error));
                }
                if kind == Kind::Image
                    && provider == Some("radius")
                    && let Some(id) = args["id"].as_str().filter(|id| !id.is_empty())
                {
                    let mut data = json!({"provider":"radius","model":id,"output":[]});
                    initialize_result(Api::PiImage, &mut data);
                    return finish_operation(data, Err(error));
                }
            }
            Outcome::Failed(error.to_string())
        };
        let keys = match load_operation_keys(cancellation).await {
            Ok(keys) => keys,
            Err(error) => return unavailable(error),
        };
        let radius = if configured.is_none() && provider == Some("radius") {
            let binding = tokio::select! {
                biased;
                _ = cancellation.cancelled() => Err(Error::Cancelled),
                result = self.radius_operation(kind, args["id"].as_str()) => result,
            };
            match binding {
                Ok(binding) => binding,
                Err(error) => return unavailable(error),
            }
        } else {
            None
        };
        let Some(model) = configured.or(radius.as_ref().map(|(model, _, _)| model)) else {
            return Outcome::Failed("unknown model for this operation".into());
        };
        let mut data = operation_result(model);
        let inputs = &args["context"];
        let has_images = if kind == Kind::Classifier {
            inputs["images"]
                .as_array()
                .is_some_and(|images| !images.is_empty())
        } else {
            inputs["input"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "image"))
        };
        let result = if cancellation.is_cancelled() {
            Err(Error::Cancelled)
        } else if has_images && self.args.settings.block_model_images() {
            Err(Error::Config(super::image_policy::BLOCKED_IMAGE.into()))
        } else {
            let operation = self.perform_authenticated(
                model,
                inputs,
                &args["options"],
                &keys,
                radius
                    .as_ref()
                    .map(|(_, token, headers)| (token.as_str(), headers)),
                &mut data,
            );
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => Err(Error::Cancelled),
                result = operation => result,
            }
        };
        finish_operation(data, result)
    }
}

async fn load_operation_keys(cancellation: &pi_rs::CancellationToken) -> Result<Keys> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        keys = Keys::load_async() => keys,
    }
}

fn operation_result(entry: &Entry) -> Value {
    let mut data = json!({"provider":entry.provider,"model":entry.model.id,"stopReason":"stop"});
    if entry.api.kind() == Kind::Classifier {
        data["answers"] = json!({});
    } else {
        data["output"] = json!([]);
    }
    initialize_result(entry.api, &mut data);
    data
}

fn finish_operation(mut data: Value, result: Result<()>) -> Outcome {
    if let Err(error) = result {
        data["stopReason"] = json!(if matches!(error, Error::Cancelled) {
            "aborted"
        } else {
            "error"
        });
        data["errorMessage"] = json!(error.to_string());
    }
    Outcome::Structured {
        data,
        attachments: vec![],
    }
}

fn initialize_result(api: Api, data: &mut Value) {
    if data.get("timestamp").is_none() {
        data["api"] = json!(api);
        data["timestamp"] = json!(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64
        );
    }
}

impl Operations {
    fn chat_models(
        &self,
        provider: Option<&str>,
        selected: Option<&str>,
        available: bool,
    ) -> Vec<Value> {
        let chat_args = self
            .chat_args
            .read()
            .expect("model operation chat route")
            .clone();
        let args = chat_args.as_deref().unwrap_or(&self.args);
        let profiles = &args.model_profiles;
        let mut entries = Vec::new();
        for candidate in profiles
            .providers()
            .filter(|candidate| provider.is_none_or(|name| name == candidate.id()))
        {
            let mut ids = profiles.model_ids(&candidate);
            if candidate == args.provider && !args.model.is_empty() && !ids.contains(&args.model) {
                ids.push(args.model.clone());
            }
            for id in ids
                .into_iter()
                .filter(|id| selected.is_none_or(|selected| selected == id))
            {
                if available && args.connect_provider(&candidate, Some(&id)).is_err() {
                    continue;
                }
                let adapter = profiles.model_adapter(&candidate, &id);
                let metadata = args.model_metadata(&candidate, &id);
                let mut detail = pi_rs::ollama::ModelDetails::default();
                if let Some(metadata) = &metadata {
                    metadata.apply(adapter, &mut detail);
                }
                let mut model = json!({
                    "type":"chat",
                    "provider":candidate.id(),
                    "id":id,
                    "name":metadata.as_ref().and_then(|metadata| metadata.name.as_deref()).unwrap_or(&id),
                    "api":adapter.api(),
                    "input":metadata.as_ref().and_then(|model| model.input_modalities())
                        .unwrap_or_else(|| if detail.images == Some(true) { vec!["text", "image"] } else { vec!["text"] }),
                });
                if let Some(metadata) = metadata {
                    if let Some(reasoning) = metadata.reasoning {
                        model["reasoning"] = json!(reasoning);
                    }
                    if let Some(max_tokens) = metadata.max_tokens {
                        model["maxTokens"] = json!(max_tokens);
                    }
                    metadata.apply_catalog_metadata(&mut model);
                }
                if let Some(window) = detail.context_window {
                    model["contextWindow"] = json!(window);
                }
                entries.push(model);
            }
        }
        entries
    }

    #[cfg(test)]
    async fn perform(
        &self,
        entry: &Entry,
        context: &Value,
        keys: &Keys,
        data: &mut Value,
    ) -> Result<()> {
        self.perform_authenticated(entry, context, &Value::Null, keys, None, data)
            .await
    }

    async fn perform_authenticated(
        &self,
        entry: &Entry,
        context: &Value,
        options: &Value,
        keys: &Keys,
        radius_auth: Option<(&str, &HeaderMap)>,
        data: &mut Value,
    ) -> Result<()> {
        let resolved = entry.resolved_cloudflare(keys)?;
        let entry = &resolved;
        initialize_result(entry.api, data);
        let HttpOptions {
            client,
            radius_decision_client,
            settings,
            ..
        } = self.current_http();
        let client = if plain_http_loopback(&entry.endpoint)
            && entry
                .router_credential(keys, |name| std::env::var(name).ok())
                .is_some()
        {
            Self::route_http_client(&settings, self.args.model_timeout_secs, true, true)?
        } else {
            client
        };
        let (payload, image_opt_in) = match entry.api {
            Api::LlamaCppClassifier => {
                let questions = llama_cpp::prepare(context)?;
                let (_, headers) = self.request_target(entry, keys, &settings).await?;
                data["answers"] = llama_cpp::classify(&client, entry, &headers, questions).await?;
                return Ok(());
            }
            Api::SystemOne | Api::WorkersAiSystemOne => classifier_payload(entry, context)?,
            Api::OpenAiDecisions => (decisions::payload(entry, context)?, false),
            Api::PiClassifier | Api::PiDecision => {
                (pi_classifier::payload(entry, context, options)?, false)
            }
            Api::OpenRouterImages => (image_payload(entry, context, options)?, false),
            Api::PiImage => (wire::pi_image_payload(entry, context, options)?, false),
            Api::OpenRouterImageGeneration => (
                openrouter_image_generation::payload(entry, context, options)?,
                false,
            ),
        };
        let (endpoint, mut headers) = if let Some((token, configured)) = radius_auth {
            let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::Config("invalid Radius classifier credential".into()))?;
            authorization.set_sensitive(true);
            let mut headers = configured.clone();
            headers.insert(reqwest::header::AUTHORIZATION, authorization);
            (entry.endpoint.clone(), headers)
        } else {
            self.request_target(entry, keys, &settings).await?
        };
        // Pi adds the automatic classifier image opt-in as request options,
        // after provider and model headers have been combined.
        if image_opt_in {
            headers.insert(
                "typesafe-danger-zone-images",
                HeaderValue::from_static("true"),
            );
        }
        // The account-bound catalog selects one paid route. Even a transient
        // failure cannot establish that the gateway did not process the POST.
        let discovered = radius_auth.is_some();
        let client = if discovered {
            &radius_decision_client
        } else {
            &client
        };
        let body =
            send_model_json(client, endpoint, &headers, &payload, entry.api, !discovered).await?;
        let result_body = if matches!(entry.api, Api::WorkersAiSystemOne) {
            classifier_response(&body)?
        } else {
            &body
        };
        if let Some(usage) = usage(entry, &result_body["usage"]) {
            data["usage"] = usage;
        }
        match entry.api {
            Api::SystemOne | Api::WorkersAiSystemOne => {
                data["answers"] =
                    classifier_answers(&context["questions"], &result_body["answers"])?
            }
            Api::OpenAiDecisions => {
                data["answers"] =
                    decisions::answers(&context["questions"], &result_body["answers"])?;
            }
            Api::PiClassifier | Api::PiDecision => {
                if matches!(entry.api, Api::PiDecision)
                    && let Some(id) = body["responseId"].as_str().filter(|id| !id.is_empty())
                {
                    data["responseId"] = json!(id);
                }
                data["answers"] = pi_classifier::answers(
                    entry.api,
                    &context["questions"],
                    &result_body["answers"],
                )?;
            }
            Api::OpenRouterImages => {
                if let Some(id) = body["id"].as_str() {
                    data["responseId"] = json!(id);
                }
                // Keep accepted blocks if a later image fails native validation.
                let output = data["output"]
                    .as_array_mut()
                    .expect("image operation output is initialized as an array");
                image_output(&body, output)?;
            }
            Api::PiImage => {
                if let Some(id) = body["responseId"].as_str() {
                    data["responseId"] = json!(id);
                }
                data["output"] = wire::pi_image_output(&body["output"])?;
            }
            Api::OpenRouterImageGeneration => {
                data["output"] = Value::Array(openrouter_image_generation::response(&body)?);
            }
            Api::LlamaCppClassifier => unreachable!("handled before the single request"),
        }
        Ok(())
    }

    async fn request_target(
        &self,
        entry: &Entry,
        keys: &Keys,
        settings: &super::config::Settings,
    ) -> Result<(Url, HeaderMap)> {
        let credential_env = keys.operation_environment(
            &entry.provider,
            entry.endpoint.as_str(),
            entry.is_official(),
        );
        let mut endpoint = entry.endpoint.clone();
        let mut headers = HeaderMap::new();
        if let Some(credential) = entry.credential(keys) {
            let key = if matches!(credential, Credential::Copilot) {
                let credential = super::copilot_auth::credential(settings, None, false).await?;
                endpoint = super::copilot_auth::routed_classifier_endpoint(&endpoint, &credential)?;
                credential.access
            } else {
                credential.resolve().await?
            };
            let mut authorization = HeaderValue::from_str(&format!("Bearer {key}"))
                .map_err(|_| Error::Config("invalid model operation credential".into()))?;
            authorization.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, authorization);
        } else if !entry.allows_keyless(keys) {
            return Err(Error::Config(format!(
                "No API key for provider: {}",
                entry.provider
            )));
        }
        for (name, value) in entry.configured_headers(&endpoint) {
            let value = resolve_header(value, credential_env).await.ok_or_else(|| {
                Error::Config(format!("could not resolve operation model header {name}"))
            })?;
            let mut value = HeaderValue::from_str(&value)
                .map_err(|_| Error::Config(format!("invalid operation model header {name}")))?;
            value.set_sensitive(true);
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).expect("validated header name"),
                value,
            );
        }
        Ok((endpoint, headers))
    }
}

async fn send_model_json(
    client: &reqwest::Client,
    endpoint: Url,
    headers: &HeaderMap,
    payload: &Value,
    api: Api,
    allow_retry: bool,
) -> Result<Value> {
    let request = client
        .post(endpoint)
        .headers(headers.clone())
        .header("content-type", "application/json")
        .body(serde_json::to_vec(payload)?)
        .build()
        .map_err(|_| Error::Config("invalid model operation request".into()))?;
    let body = send_model_request(client, request, api, allow_retry).await?;
    serde_json::from_slice(&body)
        .map_err(|_| Error::Model("model operation response is not valid JSON".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn http_idle_timeout_is_updated_for_registered_model_operations() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let settings = root.path().join("settings.json");
        let load = |timeout| {
            std::fs::write(&settings, json!({"httpIdleTimeoutMs":timeout}).to_string()).unwrap();
            super::super::config::Settings::load_from_paths(root.path(), false, &settings).unwrap()
        };
        let mut args = Cli::parse_from(["pi"]);
        args.settings = load(0);
        let operations = Operations::new(&args).unwrap();
        let registered = operations.clone();
        let previous_http = registered.current_http();
        args.settings = load(100);
        operations.update_http_client(&args).unwrap();
        let updated_http = registered.current_http();
        assert_eq!(previous_http.settings.http_idle_timeout(), None);
        assert_eq!(
            updated_http.settings.http_idle_timeout(),
            Some(Duration::from_millis(100))
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let _ = socket.read(&mut [0; 1024]).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });

        assert!(
            updated_http
                .client
                .get(&endpoint)
                .send()
                .await
                .unwrap_err()
                .is_timeout()
        );
        assert_eq!(
            previous_http
                .client
                .get(&endpoint)
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        server.await.unwrap();
    }

    #[test]
    fn explicit_llama_classifiers_inherit_keys_only_for_the_matching_router() {
        let providers = json!({
            "llama.cpp": {
                "models": [
                    {"id":"chat","type":"classifier","api":"llama-cpp-classify",
                     "baseUrl":"https://router.example/prefix/v1/v1",
                     "rank":"legacy extra", "label":{"en":"old metadata"}},
                    {"id":"decisions","type":"classifier","api":"typesafe-system-one",
                     "baseUrl":"https://router.example/prefix/v1/v1"},
                    {"id":"other-path","type":"classifier","api":"llama-cpp-classify",
                     "baseUrl":"https://router.example/prefix/v1"},
                    {"id":"other-host","type":"classifier","api":"llama-cpp-classify",
                     "baseUrl":"https://other.example/prefix/v1/v1"}
                ]
            }
        });
        let catalogue = Catalogue::parse(providers.as_object().unwrap()).unwrap();
        let keys = Keys::default();
        let env = |name: &str| match name {
            "LLAMA_BASE_URL" => Some("https://router.example/prefix/v1/v1/".into()),
            "LLAMA_API_KEY" => Some("router-key".into()),
            _ => None,
        };
        for entry in catalogue
            .0
            .iter()
            .filter(|entry| entry.provider == "llama.cpp")
        {
            let descriptor = entry.descriptor();
            assert!(descriptor.get("rank").is_none());
            assert!(descriptor.get("label").is_none());
            let credential = entry.credential_with_env(&keys, env);
            match entry.model.id.as_str() {
                "chat" | "decisions" => {
                    assert_eq!(credential.unwrap().literal(), Some("router-key"));
                }
                "other-path" | "other-host" => assert!(credential.is_none()),
                id => panic!("unexpected fixture model {id}"),
            }
        }
        assert_eq!(
            catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == "llama.cpp")
                .count(),
            4
        );
    }

    #[tokio::test]
    async fn explicit_system_one_classifier_can_use_only_the_matching_keyless_router() {
        use clap::Parser;

        let providers = json!({"llama.cpp":{"models":[
            {"id":"decision","type":"classifier","api":"typesafe-system-one",
             "baseUrl":"https://router.example/prefix/v1"},
            {"id":"other-path","type":"classifier","api":"typesafe-system-one",
             "baseUrl":"https://router.example/other/v1"},
            {"id":"other-host","type":"classifier","api":"typesafe-system-one",
             "baseUrl":"https://other.example/prefix/v1"}
        ]}});
        let catalogue = Catalogue::parse(providers.as_object().unwrap()).unwrap();
        let keys = Keys::parse(&json!({"llama.cpp":{
            "type":"api_key","env":{"LLAMA_BASE_URL":"https://router.example/prefix"}
        }}));
        let available = catalogue
            .list(Kind::Classifier, Some("llama.cpp"), None, true, &keys)
            .await;
        assert_eq!(available.len(), 1);
        assert_eq!(available[0]["id"], "decision");
        let operations = Operations::new(&Cli::parse_from(["pi"])).unwrap();
        for entry in catalogue
            .0
            .iter()
            .filter(|entry| entry.provider == "llama.cpp")
        {
            let target = operations
                .request_target(entry, &keys, &operations.args.settings)
                .await;
            if entry.model.id == "decision" {
                let (endpoint, headers) = target.unwrap();
                assert_eq!(endpoint, entry.endpoint);
                assert!(!headers.contains_key(reqwest::header::AUTHORIZATION));
            } else {
                assert!(target.is_err());
            }
        }
    }

    #[tokio::test]
    async fn unfiltered_catalogue_does_not_read_auth_file() {
        use clap::Parser;
        const CHILD: &str = "PI_RS_CATALOG_AUTH_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            std::fs::write(home.path().join("auth.json"), "{").unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "operation_models::tests::unfiltered_catalogue_does_not_read_auth_file",
                ])
                .env(CHILD, "1")
                .env("PI_RS_HOME", home.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":{}})).unwrap();
        let operation =
            Operations::with_client(args, reqwest::Client::builder().no_proxy().build().unwrap());
        let context = || ToolContext {
            operation_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
            cancellation: Default::default(),
        };
        let args =
            json!({"action":"list","type":"classifier","provider":"typesafe","available":false});
        let Outcome::Structured { data, .. } = operation.invoke(args, context()).await else {
            panic!("unfiltered discovery should succeed")
        };
        assert!(
            data.as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["id"] == "jev-latest")
        );
        let chat = json!({"action":"list","type":"chat","provider":"openai","available":false});
        let Outcome::Structured { data, .. } = operation.invoke(chat, context()).await else {
            panic!("unfiltered chat discovery should succeed")
        };
        assert!(!data.as_array().unwrap().is_empty());
        let args =
            json!({"action":"list","type":"classifier","provider":"typesafe","available":true});
        assert!(matches!(
            operation.invoke(args, context()).await,
            Outcome::Failed(_)
        ));
    }

    #[tokio::test]
    async fn radius_image_listing_uses_baseline_only_before_default_catalog_exists() {
        use clap::Parser;
        use sha2::{Digest, Sha256};

        const CHILD: &str = "PI_RS_RADIUS_IMAGE_BASELINE_FIXTURE";
        const KEY: &str = "image-baseline-fixture";
        if let Ok(mode) = std::env::var(CHILD) {
            let mut args = Cli::parse_from(["pi", "--offline"]);
            args.model_profiles =
                super::super::model_profiles::Profiles::load(&Keys::default()).unwrap();
            if mode == "command" {
                let endpoint = args.model_endpoint_for(&Provider::Radius, None);
                assert!(
                    args.model_credential_for(&Provider::Radius, endpoint)
                        .is_some_and(|credential| credential.is_command())
                );
            }
            let operations = Operations::new(&args).unwrap();
            let list = json!({"action":"list","type":"image","provider":"radius"});
            let context = || ToolContext {
                operation_id: uuid::Uuid::nil(),
                cancellation: Default::default(),
            };
            let Outcome::Structured { data, .. } = operations.invoke(list.clone(), context()).await
            else {
                panic!("expected image catalogue");
            };
            if matches!(mode.as_str(), "default" | "command") {
                assert!(
                    data.as_array().unwrap().iter().any(|model| {
                        model["id"] == "gemini-nano-banana-2.1" && model["api"] == "pi-image"
                    }),
                    "{data}"
                );
            } else {
                assert_eq!(data, json!([]));
            }
            let mut available = list;
            available["available"] = json!(true);
            assert!(matches!(
                operations.invoke(available, context()).await,
                Outcome::Structured { data, .. } if data == json!([])
            ));
            return;
        }

        for (mode, gateway) in [
            ("default", "https://radius.pi.dev/"),
            ("cached-empty", "https://radius.pi.dev/"),
            ("command", "https://radius.pi.dev/"),
            ("custom", "https://custom.example/"),
        ] {
            let profile = tempfile::tempdir().unwrap();
            let marker = profile.path().join("command-ran");
            if mode == "command" {
                let command = format!(
                    "!touch {} && printf %s {KEY}",
                    shell_words::quote(&marker.to_string_lossy())
                );
                std::fs::write(
                    profile.path().join("models.json"),
                    json!({"providers": {"radius": {"apiKey": command}}}).to_string(),
                )
                .unwrap();
            }
            if matches!(mode, "cached-empty" | "command") {
                std::fs::write(
                    profile.path().join("radius-models.json"),
                    json!({
                        "origin": gateway, "account": format!("key:{:x}", Sha256::digest(KEY)),
                        "baseUrl": "https://radius.pi.dev/v1", "models": [], "images": []
                    })
                    .to_string(),
                )
                .unwrap();
            }
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "operation_models::tests::radius_image_listing_uses_baseline_only_before_default_catalog_exists"])
                .env(CHILD, mode)
                .env("PI_RS_HOME", profile.path())
                .env("PI_RADIUS_GATEWAY", gateway)
                .env("RADIUS_API_KEY", if mode == "cached-empty" { KEY } else { "" })
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{mode}: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert!(
                !marker.exists(),
                "discovery executed the credential command"
            );
        }
    }

    #[tokio::test]
    async fn radius_catalog_discovers_and_invokes_account_classifiers() {
        use clap::Parser;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        async fn assert_cancelled(request: &mut (impl tokio::io::AsyncRead + Unpin)) {
            // Dropping a response with unread bytes can close the connection
            // with either a FIN or a reset, depending on the TCP stack.
            let mut byte = [0; 1];
            match tokio::time::timeout(Duration::from_secs(8), request.read(&mut byte))
                .await
                .expect("cancellation should close the socket")
            {
                Ok(0) => {}
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
                other => panic!("expected the cancelled connection to close, got {other:?}"),
            }
        }

        const CHILD: &str = "PI_RS_RADIUS_CLASSIFIER_FIXTURE_MODE";
        if let Ok(mode) = std::env::var(CHILD) {
            let mut args = Cli::parse_from(["pi"]);
            args.model_profiles =
                super::super::model_profiles::Profiles::load(&Keys::default()).unwrap();
            args.offline = matches!(mode.as_str(), "offline" | "wrong-account");
            let operation = Operations::new(&args).unwrap();
            let context = || ToolContext {
                operation_id: uuid::Uuid::nil(),
                cancellation: Default::default(),
            };
            let available =
                json!({"action":"list","type":"classifier","provider":"radius","available":true});
            let resolve = json!({"action":"resolve","type":"classifier","provider":"radius","id":"radius-judge"});
            let classify = json!({"action":"classify","provider":"radius","id":"radius-judge",
                "context":{"state":{"fixture":true},"questions":{
                    "q":{"type":"bool","instructions":"match?","criteria":{"true":"yes","false":"no"}}
                }}
            });
            let image_list = json!({"action":"list","type":"image","provider":"radius"});
            let image_id = if args.offline {
                "rotated-paint"
            } else {
                "radius-paint"
            };
            if mode == "cancel-discovery" {
                let cancel = context();
                let token = cancel.cancellation.clone();
                let pending = super::super::config::agent_dir().join("image-catalogue-started");
                let invoke = json!({"action":"generateImages","provider":"radius","id":image_id,
                    "context":{"input":[{"type":"text","text":"draw"}]}});
                let (reply, ()) = tokio::time::timeout(Duration::from_secs(8), async {
                    tokio::join!(operation.invoke(invoke, cancel), async {
                        while !pending.is_file() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        token.cancel();
                    })
                })
                .await
                .expect("cancel pending image discovery");
                assert!(matches!(reply, Outcome::Structured { data, .. }
                    if data["stopReason"] == "aborted" && data["output"] == json!([])
                        && data["api"] == "pi-image" && data["model"] == image_id));
                return;
            }
            if mode == "wrong-account" {
                assert!(matches!(
                    operation.invoke(image_list, context()).await,
                    Outcome::Structured { data, .. } if data == json!([])
                ));
                assert!(matches!(
                    operation.invoke(available, context()).await,
                    Outcome::Structured { data, .. } if data == json!([])
                ));
                return;
            }
            if mode == "foreign" {
                assert!(matches!(
                    operation.invoke(available, context()).await,
                    Outcome::Structured { data, .. } if data == json!([])
                ));
                assert!(matches!(
                    operation.invoke(resolve, context()).await,
                    Outcome::Failed(message) if message.contains("Unknown classifier")
                ));
                assert!(matches!(
                    operation.invoke(classify, context()).await,
                    Outcome::Failed(message) if message.contains("authenticated gateway origin")
                ));
                return;
            }
            if !args.offline {
                let list = json!({"action":"list","type":"classifier","provider":"radius"});
                let Outcome::Structured { data, .. } = operation.invoke(list, context()).await
                else {
                    panic!("unfiltered Radius catalogue lookup failed");
                };
                assert_eq!(data, json!([]));
            }
            let list = json!({"action":"list","type":"classifier","provider":"radius","available":!args.offline});
            let cancelled = context();
            cancelled.cancellation.cancel();
            assert!(matches!(
                operation.invoke(list.clone(), cancelled).await,
                Outcome::Failed(error) if error == Error::Cancelled.to_string()
            ));
            let Outcome::Structured { data, .. } = operation.invoke(list, context()).await else {
                panic!("Radius classifier discovery failed");
            };
            assert_eq!(data.as_array().unwrap().len(), 1, "{data}");
            assert_eq!(data[0]["api"], "pi-decision");
            assert_eq!(data[0]["contextWindow"], 8192);
            let Outcome::Structured { data: images, .. } =
                operation.invoke(image_list, context()).await
            else {
                panic!("Radius image catalogue should be available from the account cache");
            };
            assert_eq!(images.as_array().unwrap().len(), 1, "{images}");
            assert_eq!(images[0]["id"], image_id);
            assert_eq!(images[0]["api"], "pi-image");
            assert_eq!(images[0]["output"], json!(["text", "image"]));
            if !args.offline {
                assert_eq!(data[0]["id"], "radius-judge");
                let operation = Operations::new(&args).unwrap();
                let Outcome::Structured { data, .. } = operation.invoke(available, context()).await
                else {
                    panic!("cached account catalog should cover transient failure");
                };
                assert_eq!(data[0]["id"], "radius-judge");
                assert!(matches!(
                    operation.invoke(resolve.clone(), context()).await,
                    Outcome::Structured { data, .. } if data == true
                ));
                let Outcome::Structured { data, .. } =
                    operation.invoke(classify.clone(), context()).await
                else {
                    panic!("Radius classifier invocation failed");
                };
                assert_eq!(data["answers"]["q"]["probability"], 0.8, "{data}");
                assert_eq!(data["stopReason"], "stop", "{data}");
                assert_eq!(data["api"], "pi-decision");
                assert_eq!(data["responseId"], "fixture-decision");
                assert_eq!(data["usage"]["totalTokens"], 4.0);
                let image_request = json!({"action":"generateImages","provider":"radius","id":image_id,
                    "context":{"input":[{"type":"text","text":"draw"}]},"options":{"size":"1K"}});
                let mut unsupported = image_request.clone();
                unsupported["context"]["input"][0] =
                    json!({"type":"image","data":"YQ==","mimeType":"image/png"});
                assert!(matches!(operation.invoke(unsupported, context()).await,
                    Outcome::Structured { data, .. } if data["stopReason"] == "error" &&
                        data["errorMessage"].as_str().unwrap().contains("does not support image input")));
                let reply = image_acceptance::run_radius_image_options(operation.clone()).await;
                assert!(!reply.outcome.is_error(), "{:?}", reply.outcome);
                assert!(
                    reply
                        .outcome
                        .tool_content()
                        .contains("Radius image options reached the gateway")
                );
                for diagnostic in [
                    "Pi Image returned an invalid image block",
                    "Pi Image returned HTTP 503 (service_unavailable)",
                ] {
                    let Outcome::Structured { data, .. } =
                        operation.invoke(image_request.clone(), context()).await
                    else {
                        panic!("Radius image failure should return a structured result");
                    };
                    assert_eq!(data["stopReason"], "error", "{data}");
                    assert_eq!(data["output"], json!([]));
                    assert!(
                        data["errorMessage"].as_str().unwrap().contains(diagnostic),
                        "{data}"
                    );
                }
                let cancelled = context();
                let token = cancelled.cancellation.clone();
                let pending = super::super::config::agent_dir().join("image-response-started");
                let (reply, ()) = tokio::time::timeout(Duration::from_secs(8), async {
                    tokio::join!(operation.invoke(image_request, cancelled), async {
                        while !pending.is_file() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        token.cancel();
                    })
                })
                .await
                .expect("in-flight image request should cancel");
                assert!(matches!(reply, Outcome::Structured { data, .. }
                    if data["stopReason"] == "aborted" && data["output"] == json!([])));
                for status in [503, 404, 307] {
                    let Outcome::Structured { data, .. } =
                        operation.invoke(classify.clone(), context()).await
                    else {
                        panic!("expected a structured decision failure");
                    };
                    assert_eq!(data["stopReason"], "error", "{data}");
                    assert_eq!(data["answers"], json!({}));
                    let error = data["errorMessage"].as_str().unwrap();
                    let code = if status == 503 {
                        " (service_unavailable)"
                    } else {
                        ""
                    };
                    assert_eq!(
                        error,
                        format!("model: Pi Decision returned HTTP {status}{code}")
                    );
                }
                let gateway = super::super::radius_auth::Gateway::configured().unwrap();
                let auth_path = super::super::config::agent_dir().join("auth.json");
                std::fs::write(
                    &auth_path,
                    json!({"radius":{"type":"api_key","key":"legacy-fixture-key",
                        "endpoint":gateway.url("/legacy/v1/classify").as_str()}})
                    .to_string(),
                )
                .unwrap();
                let mut legacy_args = args.clone();
                legacy_args.model_profiles =
                    super::super::model_profiles::Profiles::parse(&json!({"providers":{"radius":{
                        "baseUrl":gateway.model_endpoint().as_str(),
                        "models":[{
                            "id":"radius-judge","type":"classifier","api":"pi-classifier",
                            "baseUrl":gateway.url("/legacy/v1").as_str()
                        }]
                    }}}))
                    .unwrap();
                let legacy = Operations::new(&legacy_args).unwrap();
                assert!(
                    legacy
                        .radius_operations(Kind::Classifier, &context().cancellation, false)
                        .await
                        .unwrap()
                        .iter()
                        .any(|entry| entry.model.id == "radius-judge")
                );
                let Outcome::Structured { data, .. } = legacy.invoke(
                    json!({"action":"list","type":"classifier","provider":"radius","id":"radius-judge"}),
                    context(),
                ).await else {
                    panic!("explicit legacy classifier was not listed");
                };
                assert_eq!(data.as_array().unwrap().len(), 1, "{data}");
                assert_eq!(data[0]["api"], "pi-classifier");
                assert!(matches!(
                    legacy.invoke(resolve, context()).await,
                    Outcome::Structured { data, .. } if data == true
                ));
                let Outcome::Structured { data, .. } = legacy.invoke(classify, context()).await
                else {
                    panic!("explicit legacy classifier was not selected");
                };
                assert_eq!(data["api"], "pi-classifier");
                assert_eq!(data["stopReason"], "stop", "{data}");
                std::fs::write(
                    auth_path,
                    json!({
                        "radius":{"type":"api_key","key":"rotated-fixture-key",
                        "endpoint":gateway.model_endpoint().as_str()}
                    })
                    .to_string(),
                )
                .unwrap();
                let Outcome::Structured { data, .. } = operation
                    .invoke(
                        json!({"action":"list","type":"classifier","provider":"radius","available":true}),
                        context(),
                    )
                    .await
                else {
                    panic!("rotated Radius catalogue discovery failed");
                };
                assert_eq!(data[0]["id"], "rotated-judge", "{data}");
            } else {
                assert_eq!(data[0]["id"], "rotated-judge", "{data}");
            }
            return;
        }

        let home = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let foreign = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let foreign_base = format!("http://{}/relay/v1", foreign.local_addr().unwrap());
        let gateway = format!("http://{}", listener.local_addr().unwrap());
        let base = format!("{gateway}/relay/v1/");
        std::fs::write(
            home.path().join("models.json"),
            json!({"providers":{"radius":{"headers":{"x-fixture-tenant":"test"}}}}).to_string(),
        )
        .unwrap();
        let pending = home.path().join("image-response-started");
        let catalogue_pending = home.path().join("image-catalogue-started");
        let server = tokio::spawn(async move {
            const CONFIG: &str = "GET /v1/config HTTP/1.1";
            const DECIDE: &str = "POST /relay/v1/decision HTTP/1.1";
            const CLASSIFY: &str = "POST /legacy/v1/classify HTTP/1.1";
            const IMAGE: &str = "POST /relay/v1/image HTTP/1.1";
            const KEY: &str = "radius-fixture-key";
            for (method, key, status, config_base) in [
                (CONFIG, KEY, 206, &base),
                (CONFIG, KEY, 200, &foreign_base),
                (CONFIG, KEY, 200, &foreign_base),
                (CONFIG, KEY, 200, &foreign_base),
                (CONFIG, KEY, 200, &base),
                (CONFIG, KEY, 503, &base),
                (CONFIG, KEY, 200, &base),
                (DECIDE, KEY, 200, &base),
                (IMAGE, KEY, 200, &base),
                (IMAGE, KEY, 201, &base),
                (IMAGE, KEY, 503, &base),
                (IMAGE, KEY, 206, &base),
                (DECIDE, KEY, 503, &base),
                (DECIDE, KEY, 404, &base),
                (DECIDE, KEY, 307, &base),
                (CLASSIFY, "legacy-fixture-key", 200, &base),
                (CONFIG, "rotated-fixture-key", 200, &base),
            ] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut request = BufReader::new(socket);
                let mut line = String::new();
                request.read_line(&mut line).await.unwrap();
                assert_eq!(line.trim_end(), method);
                let mut length = 0;
                let mut authorized = false;
                let mut tenant = false;
                loop {
                    line.clear();
                    assert!(request.read_line(&mut line).await.unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    let (name, value) = line.split_once(':').unwrap();
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                    if name.eq_ignore_ascii_case("authorization") {
                        authorized = value.trim() == format!("Bearer {key}");
                    }
                    if name.eq_ignore_ascii_case("x-fixture-tenant") {
                        tenant = value.trim() == "test";
                    }
                }
                assert!(authorized, "{method}");
                if method == CONFIG {
                    if status == 206 {
                        request.get_mut().write_all(b"HTTP/1.1 200 Fixture\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{").await.unwrap();
                        std::fs::write(&catalogue_pending, []).unwrap();
                        assert_cancelled(&mut request).await;
                        continue;
                    }
                    let result = json!({"baseUrl":config_base,"models":[],"classifiers":[
                        {"id":if key == "rotated-fixture-key" {"rotated-judge"} else {"radius-judge"},
                        "name":"Judge","contextWindow":8192,"input":["text"],"cost":{"input":1.2}},
                        {"id":"bad","name":"Bad","contextWindow":0,"input":["text"],"cost":{"input":1.2}},
                    ],"images":[
                        {"id":if key == "rotated-fixture-key" {"rotated-paint"} else {"radius-paint"},
                         "name":"Paint","input":["text"],"output":["text","image"],"cost":{"imageOutput":2}},
                        {"id":"bad","name":"Bad","input":["text"],"output":["audio"],"cost":{}}
                    ]});
                    let body = if status == 200 {
                        result.to_string()
                    } else {
                        String::new()
                    };
                    request.get_mut().write_all(format!(
                        "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len(),
                    ).as_bytes()).await.unwrap();
                } else if method == IMAGE {
                    assert!(tenant);
                    let mut body = vec![0; length];
                    request.read_exact(&mut body).await.unwrap();
                    let mut options = json!({"size":"1K"});
                    if status == 200 {
                        options["sessionId"] = json!("fixture-session");
                        options["metadata"] =
                            json!({"nested":{"enabled":true},"labels":["fixture"]});
                    }
                    assert_eq!(
                        serde_json::from_slice::<Value>(&body).unwrap(),
                        json!({
                            "model":"radius-paint","context":{"input":[{"type":"text","text":"draw"}]},
                            "options":options
                        })
                    );
                    if status == 206 {
                        request.get_mut().write_all(b"HTTP/1.1 200 Fixture\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{").await.unwrap();
                        std::fs::write(&pending, []).unwrap();
                        assert_cancelled(&mut request).await;
                        continue;
                    }
                    let body = match status {
                        200 => json!({"responseId":"fixture-image",
                            "usage":{"cost":{"total":0.25,"totalFromProvider":true}},
                            "output":[{"type":"text","text":"caption"},
                                {"type":"image","mimeType":"image/png","data":"YQ=="}]}),
                        201 => json!({"output":[{"type":"text","text":"caption"},
                            {"type":"image","mimeType":"image/png","data":""}]}),
                        _ => json!({"error":{"code":"service_unavailable","message":format!("rejected token {key}")}}),
                    }.to_string();
                    request.get_mut().write_all(format!(
                        "HTTP/1.1 {status} Fixture\r\nRetry-After: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len(),
                    ).as_bytes()).await.unwrap();
                } else {
                    assert_eq!(tenant, method == DECIDE);
                    let mut body = vec![0; length];
                    request.read_exact(&mut body).await.unwrap();
                    let body: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(
                        body,
                        json!({"model":"radius-judge","context":{
                            "state":{"fixture":true},"questions":{
                                "q":{"type":"bool","instructions":"match?","criteria":{"true":"yes","false":"no"}}
                            }
                        }})
                    );
                    let result = match status {
                        200 => json!({"answers":{"q":{"type":"bool","probability":0.8}},
                            "responseId":"fixture-decision","usage":{"input":3,"output":1}})
                        .to_string(),
                        503 => json!({"error":{
                            "code":"service_unavailable","message":format!("rejected token {key}")
                        }})
                        .to_string(),
                        404 => json!({"error":{
                            "code":"gateway_unavailable","message":"unrecognized diagnostic"
                        }})
                        .to_string(),
                        _ => String::new(),
                    };
                    let location = if status == 307 {
                        format!("Location: {foreign_base}/decision\r\n")
                    } else {
                        String::new()
                    };
                    request.get_mut().write_all(format!(
                        "HTTP/1.1 {status} Fixture\r\n{location}Retry-After: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{result}", result.len(),
                    ).as_bytes()).await.unwrap();
                }
            }
            listener
        });
        for mode in [
            "cancel-discovery",
            "foreign",
            "online",
            "offline",
            "wrong-account",
        ] {
            if mode == "offline" {
                std::fs::write(
                    home.path().join("models.json"),
                    json!({
                        "providers":{"radius":{"headers":{"x-fixture-tenant":"!exit 9"}}}
                    })
                    .to_string(),
                )
                .unwrap();
            }
            if mode == "wrong-account" {
                std::fs::remove_file(home.path().join("auth.json")).unwrap();
            }
            let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
            child.args(["--exact","operation_models::tests::radius_catalog_discovers_and_invokes_account_classifiers"])
                .env("PI_RS_HOME", home.path())
                .env("PI_RADIUS_GATEWAY", &gateway)
                .env("RADIUS_API_KEY", "radius-fixture-key")
                .env(CHILD, mode)
                .kill_on_drop(true);
            let output = tokio::time::timeout(Duration::from_secs(15), child.output())
                .await
                .unwrap()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
        }
        for listener in [server.await.unwrap(), foreign] {
            assert_eq!(
                listener.into_std().unwrap().accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
    }

    #[test]
    fn radius_decision_appends_to_the_catalogue_base_path() {
        for (base, path) in [
            ("https://radius.example/relay/v1", "/relay/v1/decision"),
            ("https://radius.example/relay/v1///", "/relay/v1/decision"),
            (
                "https://radius.example/relay/v1/messages",
                "/relay/v1/messages/decision",
            ),
        ] {
            let base = Url::parse(base).unwrap();
            let catalog = radius_catalog::Catalog {
                endpoint: base.clone(),
                base,
                models: vec![],
                images: vec![],
                classifiers: vec![radius_catalog::Classifier {
                    id: "judge".into(),
                    name: "Judge".into(),
                    input: vec!["text".into()],
                    context_window: 8192,
                    cost: Cost::default(),
                }],
            };
            let entries = radius_entries(&catalog, Kind::Classifier);
            assert_eq!(entries[0].descriptor()["api"], "pi-decision");
            assert_eq!(entries[0].endpoint.path(), path);
            assert_eq!(entries[0].endpoint.origin(), catalog.base.origin());
        }
    }

    #[test]
    fn opencode_classifier_catalogue_uses_endpoint_bound_credentials() {
        let catalog = Catalogue::parse(&Map::new()).unwrap();
        let common = [
            ("jev-1.14", 64000, 0.042),
            ("gemini-decision-1", 262144, 0.1),
            ("gpt-6-luna-decision", 922000, 0.1),
        ];
        let zen_only = [("jev-1.13", 64000, 0.042), ("jev-1.13-free", 64000, 0.0)];
        let empty = Keys::parse(&json!({}));
        let env = |name: &str| (name == "OPENCODE_API_KEY").then(|| "fixture-key".to_owned());

        let context = json!({
            "state": {"text": "fixture"},
            "questions": {"ok": {"type": "bool", "instructions": "decide",
                                 "criteria": {"true": "yes", "false": "no"}}},
            "images": [{"type": "image", "mimeType": "image/png", "data": "aGVsbG8="}]
        });

        for (provider, route, extra) in [
            ("opencode", "", zen_only.as_slice()),
            ("opencode-go", "/go", &[]),
        ] {
            let models: Vec<_> = catalog
                .0
                .iter()
                .filter(|entry| entry.provider == provider)
                .collect();
            assert_eq!(models.len(), common.len() + extra.len());

            let saved = Keys::parse(&json!({provider:{"type":"api_key","key":"saved-key"}}));
            let config = json!({provider:{"baseUrl":"http://127.0.0.1:1"}});
            let custom = Catalogue::parse(config.as_object().unwrap()).unwrap();
            for &(id, context_window, price) in common.iter().chain(extra) {
                let entry = models.iter().find(|entry| entry.model.id == id).unwrap();
                let descriptor = entry.descriptor();
                assert_eq!(descriptor["type"], "classifier");
                assert_eq!(descriptor["api"], "typesafe-system-one");
                assert_eq!(descriptor["contextWindow"], context_window);
                assert_eq!(descriptor["input"], json!(["text", "image"]));
                assert_eq!(descriptor["cost"]["input"].as_f64(), Some(price));
                assert_eq!(
                    descriptor["compat"],
                    json!({"imageInput":"state-image-urls","sendImageOptInHeader":false})
                );
                assert_eq!(
                    entry.endpoint.as_str(),
                    format!("https://opencode.ai/inference{route}/systemone/v1/systemone")
                );
                assert_eq!(
                    entry.credential_with_env(&empty, env).unwrap().literal(),
                    Some("fixture-key")
                );
                assert_eq!(
                    entry
                        .credential_with_env(&saved, |_| None)
                        .unwrap()
                        .literal(),
                    Some("saved-key")
                );
                let (payload, image_opt_in) = classifier_payload(entry, &context).unwrap();
                assert!(!image_opt_in);
                assert_eq!(payload["model"], id);
                assert_eq!(payload["questions"]["ok"]["type"], "noul");
                assert_eq!(
                    payload["state"],
                    json!([
                        {"type": "image_url", "image_url": {"url": "data:image/png;base64,aGVsbG8="}},
                        context["state"]
                    ])
                );

                let overridden = custom
                    .0
                    .iter()
                    .find(|entry| entry.provider == provider && entry.model.id == id)
                    .unwrap();
                assert!(overridden.credential_with_env(&saved, env).is_none());
            }
        }
    }

    #[tokio::test]
    async fn baseten_classifiers_keep_catalogue_credentials_and_system_one_image_format() {
        use clap::Parser;

        let catalog = Catalogue::parse(&Map::new()).unwrap();
        let models: Vec<_> = catalog
            .0
            .iter()
            .filter(|entry| entry.provider == "baseten")
            .collect();
        let expected = [
            ("bison", "bison-1", 135168, 0.1),
            ("elephant-9b", "elephant-1", 16384, 0.035),
            ("groundhog", "groundhog-1", 16384, 0.035),
            ("joey-2b", "joey-1", 16384, 0.01),
            ("mammoth-27b", "mammoth-1", 16384, 0.1),
        ];
        assert_eq!(models.len(), expected.len());

        let no_keys = Keys::parse(&json!({}));
        let saved_chat_key = Keys::parse(&json!({"baseten":{
            "type":"api_key","key":"saved-key",
            "endpoint":"https://inference.baseten.co/v1/chat/completions",
        }}));
        assert_eq!(
            catalog
                .list(
                    Kind::Classifier,
                    Some("baseten"),
                    None,
                    true,
                    &saved_chat_key
                )
                .await
                .len(),
            expected.len(),
        );
        let env = |name: &str| (name == "BASETEN_API_KEY").then(|| "environment-key".into());
        for (id, name, context, price) in expected {
            let id = format!("decision-models/baseten-{id}-latest");
            let entry = models.iter().find(|entry| entry.model.id == id).unwrap();
            assert_eq!(
                entry.endpoint.as_str(),
                "https://inference.baseten.co/v1/systemone"
            );
            let descriptor = entry.descriptor();
            assert_eq!(descriptor["type"], "classifier");
            assert_eq!(descriptor["api"], "typesafe-system-one");
            assert_eq!(descriptor["name"], name);
            assert_eq!(descriptor["contextWindow"], context);
            assert_eq!(descriptor["cost"]["input"].as_f64(), Some(price));
            assert_eq!(descriptor["input"], json!(["text", "image"]));
            assert_eq!(
                entry.credential_with_env(&no_keys, env).unwrap().literal(),
                Some("environment-key"),
            );
            assert_eq!(
                entry
                    .credential_with_env(&saved_chat_key, |_| None)
                    .unwrap()
                    .literal(),
                Some("saved-key"),
            );
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let id = "decision-models/baseten-elephant-9b-latest";
        let config = json!({"baseten":{"baseUrl":base}});
        let overridden = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = overridden
            .0
            .iter()
            .find(|entry| entry.model.id == id)
            .unwrap();
        assert!(entry.credential_with_env(&saved_chat_key, env).is_none());

        let config = json!({"baseten":{"baseUrl":base,"apiKey":"fixture-key"}});
        let overridden = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = overridden
            .0
            .iter()
            .find(|entry| entry.model.id == id)
            .unwrap();
        let server = tokio::spawn(capture_system_one_request(listener));
        let operations = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let context = json!({
            "state":{"text":"fixture"},
            "questions":{"ok":{"type":"bool","instructions":"classify","criteria":{"true":"yes","false":"no"}}},
            "images":[{"type":"image","mimeType":"image/webp","data":"aGVsbG8="}],
        });
        let mut result = json!({});
        tokio::time::timeout(
            Duration::from_secs(10),
            operations.perform(entry, &context, &no_keys, &mut result),
        )
        .await
        .unwrap()
        .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        let end = request
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
            .unwrap()
            + 4;
        let headers = std::str::from_utf8(&request[..end])
            .unwrap()
            .to_ascii_lowercase();
        assert!(headers.starts_with("post /v1/systemone "));
        assert!(headers.contains("authorization: bearer fixture-key"));
        assert!(!headers.contains("typesafe-danger-zone-images:"));
        let body: Value = serde_json::from_slice(&request[end..]).unwrap();
        assert_eq!(body["model"], id);
        assert_eq!(
            body["state"],
            json!([
                {"type":"image_url","image_url":{"url":"data:image/webp;base64,aGVsbG8="}},
                context["state"]
            ]),
        );
        assert!(body.get("assets").is_none());
        assert_eq!(result["answers"]["ok"]["probability"], 0.8);
    }

    #[tokio::test]
    async fn copilot_classifier_availability_and_credentials_are_scoped() {
        let provider = "github-copilot";
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let model = catalogue
            .0
            .iter()
            .find(|model| model.provider == provider)
            .unwrap();
        let id = "microsoft-decision-1";
        assert_eq!(model.model.id, id);
        assert_eq!(
            model.endpoint.as_str(),
            super::super::copilot_auth::CLASSIFIER_ENDPOINT
        );
        assert_eq!(model.descriptor()["input"], json!(["text"]));
        assert!(model.descriptor().get("headers").is_none());
        // A stale access token and an empty chat catalogue do not prevent discovery.
        let oauth = Keys::parse(&json!({provider:{
            "type":"oauth","access":"fixture","refresh":"fixture","expires":1,
            "availableModelIds":[]
        }}));
        assert!(matches!(
            model.credential_with_env(&oauth, |_| None),
            Some(Credential::Copilot)
        ));
        let available = catalogue
            .list(Kind::Classifier, Some(provider), Some(id), true, &oauth)
            .await;
        assert_eq!(available.len(), 1);
        assert_eq!(available[0]["id"], id);
        let api_key = |name: &str| (name == "COPILOT_GITHUB_TOKEN").then(|| "fixture-env".into());
        assert!(
            matches!(model.credential_with_env(&Keys::default(), api_key),
            Some(Credential::Literal(token)) if token == "fixture-env")
        );
        for base in [
            "http://127.0.0.1:1/proxy/",
            "http://127.0.0.1:1/proxy/v1",
            "http://127.0.0.1:1/proxy/v1/systemone",
        ] {
            let custom = json!({provider:{"baseUrl":base}});
            let custom = Catalogue::parse(custom.as_object().unwrap()).unwrap();
            let custom = custom
                .0
                .iter()
                .find(|model| model.provider == provider)
                .unwrap();
            assert_eq!(custom.endpoint.path(), "/proxy/v1/systemone");
            assert!(!custom.is_official());
            assert!(custom.credential_with_env(&oauth, api_key).is_none());
        }
        let canonical = json!({provider:{"baseUrl":"https://api.individual.githubcopilot.com/"}});
        let canonical = Catalogue::parse(canonical.as_object().unwrap()).unwrap();
        assert!(
            canonical
                .0
                .iter()
                .find(|model| model.provider == provider)
                .unwrap()
                .is_official()
        );
    }

    #[tokio::test]
    async fn copilot_classifier_sends_system_one_request_with_model_headers() {
        use clap::Parser;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/proxy", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert_eq!(line, "POST /proxy/v1/systemone HTTP/1.1\r\n");
            let mut headers = BTreeMap::new();
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
            }
            assert_eq!(headers["authorization"], "Bearer loopback-key");
            assert_eq!(headers["user-agent"], "GitHubCopilotChat/0.35.0");
            assert_eq!(headers["copilot-integration-id"], "vscode-chat");
            let mut body = vec![0; headers["content-length"].parse().unwrap()];
            stream.read_exact(&mut body).await.unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(request["model"], "microsoft-decision-1");
            assert_eq!(request["questions"]["ok"]["type"], "noul");
            let body = r#"{"answers":{"ok":{"type":"noul","noul":0.75}}}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let config = json!({"github-copilot":{"baseUrl":base,"apiKey":"loopback-key"}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let model = catalogue
            .0
            .iter()
            .find(|model| model.provider == "github-copilot")
            .unwrap();
        let operations = Operations::new(&Cli::parse_from(["pi"])).unwrap();
        let context = json!({
            "state":{},"questions":{"ok":{"type":"bool","instructions":"Decide",
            "criteria":{"true":"yes","false":"no"}}},
        });
        let mut data = json!({});
        tokio::time::timeout(
            Duration::from_secs(5),
            operations.perform(model, &context, &Keys::default(), &mut data),
        )
        .await
        .unwrap()
        .unwrap();
        server.await.unwrap();
        assert_eq!(
            data["answers"]["ok"],
            json!({"type":"bool","probability":0.75})
        );
    }

    #[test]
    fn vercel_builtin_classifier_catalogue_is_endpoint_bound() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let models: Vec<_> = catalogue
            .0
            .iter()
            .filter(|entry| entry.provider == "vercel-ai-gateway")
            .collect();
        assert_eq!(models.len(), 28);
        let ids: BTreeSet<_> = models.iter().map(|entry| entry.model.id.as_str()).collect();
        assert_eq!(
            ids,
            BTreeSet::from([
                "baseten/elephant-1",
                "baseten/joey-1",
                "baseten/mammoth-1",
                "convaiinnovations/laya",
                "google/gemini-decision-1",
                "heygen/heygen-decision-1",
                "heygen/heygen-decision-1-turbo",
                "liquid/d1",
                "liquid/d1-ultra",
                "liquid/d1.2",
                "liquid/d1.2-ultra",
                "liquid/d1.3-ultra",
                "microsoft/decision-1.1",
                "microsoft/microsoft-decision-1",
                "modaic/mo",
                "nace-ai/drex-max-v1.2",
                "nace-ai/drex-v2.0",
                "openai/gpt-6-luna-decisions",
                "parallel/parallel-decisions-fast",
                "perplexity/pplx-decider-flash-v1.2",
                "perplexity/pplx-decider-flash-v1.3",
                "perplexity/pplx-decider-v1.2",
                "perplexity/pplx-decider-v1.3",
                "scaledown/scaledown-classify-1",
                "subquadratic/subq-snap-1.2",
                "typesafe-ai/jev",
                "typesafe-ai/jev-1.13.0",
                "typesafe-ai/jev-1.14.0",
            ])
        );
        let entry = models
            .iter()
            .find(|entry| entry.model.id == "typesafe-ai/jev")
            .unwrap();
        assert_eq!(
            entry.endpoint.as_str(),
            "https://ai-gateway.vercel.sh/typesafe/v1/systemone"
        );
        assert_eq!(entry.descriptor()["type"], "classifier");
        assert!(models.iter().all(|entry| {
            entry
                .model
                .input
                .as_ref()
                .is_some_and(|input| input == &["text"])
        }));
        let empty = Keys::parse(&json!({}));
        let ambient = |name: &str| (name == "AI_GATEWAY_API_KEY").then(|| "ambient-key".to_owned());
        assert_eq!(
            entry
                .credential_with_env(&empty, ambient)
                .unwrap()
                .literal(),
            Some("ambient-key")
        );
        let saved =
            Keys::parse(&json!({"vercel-ai-gateway":{"type":"api_key","key":"stored-key"}}));
        assert_eq!(
            entry
                .credential_with_env(&saved, ambient)
                .unwrap()
                .literal(),
            Some("stored-key")
        );
        let scoped = Keys::parse(
            &json!({"vercel-ai-gateway":{"type":"api_key","key":"other-key","endpoint":"https://example.org/v1"}}),
        );
        assert_eq!(
            entry
                .credential_with_env(&scoped, ambient)
                .unwrap()
                .literal(),
            Some("ambient-key")
        );
        let mut custom = (*entry).clone();
        custom.endpoint = Url::parse("https://example.org/v1/systemone").unwrap();
        assert!(custom.credential_with_env(&saved, ambient).is_none());
    }

    #[tokio::test]
    async fn vercel_saved_key_enables_all_classifiers_without_network() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let keys = Keys::parse(
            &json!({"vercel-ai-gateway":{"type":"api_key","key":"stored-key","endpoint":"https://ai-gateway.vercel.sh/v1/messages","literal":true}}),
        );
        let available = catalogue
            .list(
                Kind::Classifier,
                Some("vercel-ai-gateway"),
                None,
                true,
                &keys,
            )
            .await;
        assert_eq!(available.len(), 28);
        assert!(available.iter().all(|entry| entry["type"] == "classifier"));
    }

    #[test]
    fn model_only_endpoint_keeps_custom_binding_without_leaking_to_builtins() {
        for (provider, builtin_id) in [
            ("vercel-ai-gateway", "typesafe-ai/jev"),
            ("github-copilot", "microsoft-decision-1"),
        ] {
            let config = json!({provider:{"apiKey":"custom-key", "headers":{"x-secret":"value"}, "models":[
                {"type":"classifier","id":"custom","api":"typesafe-system-one","baseUrl":"http://127.0.0.1:1234/v1"}
            ]}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let custom = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == "custom")
                .unwrap();
            let builtin = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == builtin_id)
                .unwrap();
            assert_eq!(custom.api_key.as_deref(), Some("custom-key"));
            assert_eq!(
                custom.model.headers.get("x-secret").map(String::as_str),
                Some("value")
            );
            assert!(builtin.api_key.is_none());
            assert!(!builtin.model.headers.contains_key("x-secret"));
            let mut ambiguous = config;
            ambiguous[provider]["models"].as_array_mut().unwrap().push(json!({"type":"classifier","id":"other","api":"typesafe-system-one","baseUrl":"http://127.0.0.1:1235/v1"}));
            let catalogue = Catalogue::parse(ambiguous.as_object().unwrap()).unwrap();
            assert!(
                catalogue
                    .0
                    .iter()
                    .filter(|entry| entry.provider == provider)
                    .all(|entry| entry.api_key.is_none()
                        && !entry.model.headers.contains_key("x-secret"))
            );
        }
    }

    async fn capture_system_one_request(listener: tokio::net::TcpListener) -> Vec<u8> {
        capture_operation_request(
            &listener,
            r#"{"answers":{"ok":{"type":"noul","noul":0.8}}}"#,
        )
        .await
    }

    async fn capture_operation_request(listener: &tokio::net::TcpListener, body: &str) -> Vec<u8> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let (end, length) = loop {
            let mut bytes = [0; 2048];
            let count = stream.read(&mut bytes).await.unwrap();
            assert_ne!(count, 0);
            request.extend_from_slice(&bytes[..count]);
            if let Some(pos) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                let end = pos + 4;
                let headers = std::str::from_utf8(&request[..end]).unwrap();
                let length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                break (end, length);
            }
        };
        while request.len() < end + length {
            let mut bytes = [0; 2048];
            let count = stream.read(&mut bytes).await.unwrap();
            assert_ne!(count, 0);
            request.extend_from_slice(&bytes[..count]);
        }
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        request
    }

    #[tokio::test]
    async fn vercel_classifier_uses_system_one_on_configured_endpoint() {
        use clap::Parser;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/typesafe/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(capture_system_one_request(listener));
        let config = json!({"vercel-ai-gateway":{"baseUrl":base,"apiKey":"fixture-key"}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| {
                entry.provider == "vercel-ai-gateway"
                    && entry.model.id == "subquadratic/subq-snap-1.2"
            })
            .unwrap();
        let keys = Keys::parse(&json!({}));
        assert_eq!(
            catalogue
                .list(
                    Kind::Classifier,
                    Some("vercel-ai-gateway"),
                    Some("subquadratic/subq-snap-1.2"),
                    true,
                    &keys
                )
                .await
                .len(),
            1
        );
        let operation = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let context = json!({"state":{"text":"fixture"},"questions":{"ok":{"type":"bool","instructions":"classify","criteria":{"true":"yes","false":"no"}}}});
        let mut result = json!({});
        tokio::time::timeout(
            Duration::from_secs(10),
            operation.perform(entry, &context, &keys, &mut result),
        )
        .await
        .unwrap()
        .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        let end = request
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .unwrap()
            + 4;
        let headers = std::str::from_utf8(&request[..end])
            .unwrap()
            .to_ascii_lowercase();
        assert!(headers.starts_with("post /typesafe/v1/systemone "));
        assert!(headers.contains("authorization: bearer fixture-key"));
        let body: Value = serde_json::from_slice(&request[end..]).unwrap();
        assert_eq!(body["model"], "subquadratic/subq-snap-1.2");
        assert_eq!(body["questions"]["ok"]["type"], "noul");
        assert_eq!(result["answers"]["ok"]["probability"], 0.8);
    }

    #[tokio::test]
    async fn opencode_go_custom_model_keeps_provider_credentials_on_its_endpoint() {
        custom_model_keeps_provider_credentials_on_its_endpoint(
            "opencode-go",
            "OPENCODE_API_KEY",
            3,
        )
        .await;
    }

    #[tokio::test]
    async fn baseten_custom_model_keeps_provider_credentials_on_its_endpoint() {
        custom_model_keeps_provider_credentials_on_its_endpoint("baseten", "BASETEN_API_KEY", 5)
            .await;
    }

    #[tokio::test]
    async fn mixed_baseten_operations_keep_credentials_off_official_routes() {
        use super::super::model_profiles::Profiles;
        use clap::Parser;

        const CHILD: &str = "PI_RS_BASETEN_MIXED_CREDENTIALS_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "operation_models::tests::mixed_baseten_operations_keep_credentials_off_official_routes"])
                .env(CHILD, "1")
                .env("BASETEN_API_KEY", "official-env-key")
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr),
            );
            return;
        }

        let mut args = Cli::parse_from(["pi"]);
        let keys = Keys::parse(&json!({}));
        args.model_keys = keys.clone();
        let operation = Operations::with_client(
            args.clone(),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        for name in ["baseten", "BaSeTeN", "baseten-relay"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}/custom/v1", listener.local_addr().unwrap());
            let profile = json!({
                "apiKey":"custom-key","headers":{"X-Fixture-Secret":"custom-header"},
                "models":[
                    {"id":"custom-decision","type":"classifier","api":"typesafe-system-one","baseUrl":base},
                    {"id":"custom-image","type":"image","api":"openrouter-images","baseUrl":base}
                ],
            });
            let profiles = Profiles::parse(&json!({"providers":{name:profile}})).unwrap();
            let official_chat = profiles.provider("baseten").unwrap();
            let chat_endpoint = profiles.endpoint(&official_chat);
            assert_eq!(
                chat_endpoint,
                "https://inference.baseten.co/v1/chat/completions"
            );
            assert!(
                !profiles
                    .header_settings(&official_chat, chat_endpoint, None)
                    .static_headers(&official_chat, None)
                    .unwrap()
                    .contains_key("x-fixture-secret"),
                "{name}"
            );
            assert_eq!(
                args.configured_model_credential_for_profiles(
                    &profiles,
                    &official_chat,
                    chat_endpoint
                )
                .unwrap()
                .literal(),
                Some("official-env-key"),
                "{name}",
            );

            let catalogue = profiles.operations();
            let official: Vec<_> = catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == "baseten" && entry.is_official())
                .collect();
            assert_eq!(official.len(), 5);
            for entry in official {
                assert_eq!(
                    entry.credential(&keys).unwrap().literal(),
                    Some("official-env-key")
                );
                assert!(!entry.model.headers.contains_key("x-fixture-secret"));
            }

            let provider = name.to_ascii_lowercase();
            let without_key = Catalogue::parse(
                json!({name:{"models":profile["models"]}})
                    .as_object()
                    .unwrap(),
            )
            .unwrap();
            let cases = [
                (
                    "custom-decision",
                    "/custom/v1/systemone",
                    json!({"state":{"text":"fixture"},"questions":{"ok":{"type":"bool","instructions":"decide","criteria":{"true":"yes","false":"no"}}}}),
                    r#"{"answers":{"ok":{"type":"noul","noul":0.8}}}"#,
                ),
                (
                    "custom-image",
                    "/custom/v1/chat/completions",
                    json!({"input":[{"type":"text","text":"fixture"}]}),
                    r#"{"choices":[{"message":{"images":[{"image_url":{"url":"data:image/png;base64,aW1hZ2U="}}]}}]}"#,
                ),
            ];
            for (id, path, context, body) in cases {
                let entry = catalogue
                    .0
                    .iter()
                    .find(|entry| entry.provider == provider && entry.model.id == id)
                    .unwrap();
                let unauthenticated = without_key
                    .0
                    .iter()
                    .find(|entry| entry.provider == provider && entry.model.id == id)
                    .unwrap();
                assert!(unauthenticated.credential(&keys).is_none());

                let mut result = operation_result(entry);
                let (response, request) = tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::join!(
                        operation.perform(entry, &context, &keys, &mut result),
                        capture_operation_request(&listener, body),
                    )
                })
                .await
                .unwrap();
                response.unwrap();
                let headers = std::str::from_utf8(&request)
                    .unwrap()
                    .split("\r\n\r\n")
                    .next()
                    .unwrap()
                    .to_ascii_lowercase();
                assert!(headers.starts_with(&format!("post {path} ")));
                assert!(headers.contains("\r\nauthorization: bearer custom-key"));
                assert!(headers.contains("\r\nx-fixture-secret: custom-header"));
            }
        }
        check_baseten_shared_credentials_across_model_routes(&args, &keys);
    }

    #[test]
    fn explicit_baseten_official_classifier_endpoint_binds_official_chat() {
        use super::super::model_profiles::Profiles;

        let profiles = Profiles::parse(&json!({"providers":{"BaSeTeN":{
            "apiKey":"explicit-official-key","headers":{"x-fixture-secret":"explicit-official"},
            "models":[{"id":"official-classifier","type":"classifier","api":"typesafe-system-one",
                "baseUrl":"https://inference.baseten.co/v1/systemone/"}],
        }}}))
        .unwrap();
        let provider = profiles.provider("baseten").unwrap();
        let endpoint = profiles.endpoint(&provider);
        assert_eq!(
            profiles.credential(&provider, endpoint).unwrap().literal(),
            Some("explicit-official-key")
        );
        assert_eq!(
            profiles
                .header_settings(&provider, endpoint, None)
                .static_headers(&provider, None)
                .unwrap()["x-fixture-secret"],
            "explicit-official"
        );
        let entry = profiles
            .operations()
            .0
            .iter()
            .find(|entry| entry.model.id == "official-classifier")
            .unwrap();
        assert!(entry.is_official());
        assert_eq!(entry.api_key.as_deref(), Some("explicit-official-key"));
        assert_eq!(entry.model.headers["x-fixture-secret"], "explicit-official");
    }

    fn check_baseten_shared_credentials_across_model_routes(args: &Cli, keys: &Keys) {
        use super::super::model_profiles::Profiles;

        const OFFICIAL: &str = "https://inference.baseten.co/v1";
        const CUSTOM: &str = "http://127.0.0.1:1/relay/v1";
        const OTHER: &str = "http://127.0.0.1:1/other/v1";
        let model_specs = [
            ("chat", "openai-completions", "chat/completions"),
            ("classifier", "typesafe-system-one", "systemone"),
            ("image", "openrouter-images", "chat/completions"),
        ];
        let mut saved = args.clone();
        saved.model_keys = Keys::parse(&json!({"baseten":{
            "type":"api_key","key":"saved-official-key","env":{"BASE_FIXTURE":"official"},
        }}));
        for name in ["baseten", "BaSeTeN", "baseten-relay"] {
            let provider_id = name.to_ascii_lowercase();
            let built_in = provider_id == "baseten";
            for mask in [7_u8, 1, 2, 3, 4, 5, 6] {
                for (scope, bases, provider_base) in [
                    (Some(CUSTOM), [CUSTOM; 3], None),
                    (Some(OFFICIAL), [OFFICIAL; 3], None),
                    (None, [CUSTOM, OTHER, CUSTOM], None),
                    (None, [CUSTOM, OFFICIAL, OFFICIAL], None),
                    (Some(OFFICIAL), [CUSTOM; 3], Some(OFFICIAL)),
                    (Some(CUSTOM), [CUSTOM, OTHER, CUSTOM], Some(CUSTOM)),
                ] {
                    if !built_in && provider_base.is_some() {
                        continue;
                    }
                    let models: Vec<_> = model_specs
                        .iter()
                        .zip(bases)
                        .enumerate()
                        .filter(|(index, _)| mask & (1 << index) != 0)
                        .map(|(_, ((kind, api, _), base))| {
                            json!({
                                "id": format!("fixture-{kind}"),
                                "type": kind, "api": api, "baseUrl": base,
                                "headers": {"x-model-fixture": kind},
                            })
                        })
                        .collect();
                    let binding = provider_base.or_else(|| {
                        let first = models[0]["baseUrl"].as_str()?;
                        models
                            .iter()
                            .all(|model| model["baseUrl"] == first)
                            .then_some(first)
                    });
                    if let Some(scope) = scope {
                        assert_eq!(binding, Some(scope));
                    }
                    let mut config = json!({"apiKey":"custom-key","authHeader":true,
                        "headers":{"x-fixture-secret":"custom-header"},"models":models});
                    if let Some(base) = provider_base {
                        config["baseUrl"] = json!(base);
                    }
                    let profiles = Profiles::parse(&json!({"providers":{name:config}}))
                        .unwrap_or_else(|error| panic!("{name} {mask} {bases:?}: {error}"));
                    let official = profiles.provider("baseten").unwrap();
                    let official_endpoint = profiles
                        .model_endpoint(&official, "zai-org/GLM-5.2")
                        .unwrap_or_else(|| profiles.endpoint(&official));
                    let expected_official_base = if built_in {
                        provider_base.unwrap_or(OFFICIAL)
                    } else {
                        OFFICIAL
                    };
                    assert_eq!(
                        official_endpoint,
                        format!("{expected_official_base}/chat/completions")
                    );
                    let shares_official = built_in && binding == Some(expected_official_base);
                    let headers = profiles
                        .header_settings(&official, official_endpoint, Some("zai-org/GLM-5.2"))
                        .static_headers(&official, Some("test-token"))
                        .unwrap();
                    assert_eq!(
                        headers.contains_key("x-fixture-secret"),
                        shares_official,
                        "{name} {mask} {bases:?}"
                    );
                    assert_eq!(headers.contains_key("authorization"), shares_official);
                    assert_eq!(
                        args.configured_model_credential_for_profiles(
                            &profiles,
                            &official,
                            official_endpoint
                        )
                        .unwrap()
                        .literal(),
                        Some(if shares_official {
                            "custom-key"
                        } else {
                            "official-env-key"
                        }),
                        "{name} {mask} {bases:?}",
                    );
                    for (index, ((kind, _, route), base)) in
                        model_specs.iter().zip(bases).enumerate()
                    {
                        if mask & (1 << index) == 0 {
                            continue;
                        }
                        let id = format!("fixture-{kind}");
                        let shares = binding == Some(base);
                        let expected_key = if shares {
                            Some("custom-key")
                        } else if built_in && base == OFFICIAL {
                            Some("official-env-key")
                        } else {
                            None
                        };
                        let expected_endpoint = format!("{base}/{route}");
                        if *kind == "chat" {
                            let provider = profiles.provider(&provider_id).unwrap();
                            let endpoint = profiles.model_endpoint(&provider, &id).unwrap();
                            assert_eq!(endpoint, expected_endpoint);
                            let headers = profiles
                                .header_settings(&provider, endpoint, Some(&id))
                                .static_headers(&provider, Some("test-token"))
                                .unwrap();
                            assert_eq!(
                                headers.contains_key("x-fixture-secret"),
                                shares,
                                "{name} {mask} {bases:?}"
                            );
                            assert_eq!(headers["x-model-fixture"], *kind);
                            if built_in && provider_base.is_none() && base != OFFICIAL {
                                assert!(
                                    saved
                                        .model_keys
                                        .environment(&provider, endpoint, &profiles)
                                        .is_none()
                                );
                                assert_eq!(
                                    saved
                                        .configured_model_credential_for_profiles(
                                            &profiles, &provider, endpoint
                                        )
                                        .as_ref()
                                        .and_then(Credential::literal),
                                    expected_key,
                                );
                            }
                            assert_eq!(headers.contains_key("authorization"), shares);
                            let endpoint_headers = profiles
                                .header_settings(&provider, endpoint, None)
                                .static_headers(&provider, Some("test-token"))
                                .unwrap();
                            assert_eq!(endpoint_headers.contains_key("x-fixture-secret"), shares);
                            assert!(!endpoint_headers.contains_key("x-model-fixture"));
                            assert_eq!(
                                args.configured_model_credential_for_profiles(
                                    &profiles, &provider, endpoint
                                )
                                .as_ref()
                                .and_then(Credential::literal),
                                expected_key,
                                "{name} {mask} {bases:?}",
                            );
                        } else {
                            let entry = profiles
                                .operations()
                                .0
                                .iter()
                                .find(|entry| entry.provider == provider_id && entry.model.id == id)
                                .unwrap();
                            assert_eq!(entry.endpoint.as_str(), expected_endpoint);
                            assert_eq!(
                                entry.model.headers.contains_key("x-fixture-secret"),
                                shares,
                                "{name} {mask} {bases:?}"
                            );
                            assert_eq!(entry.model.headers["x-model-fixture"], *kind);
                            assert_eq!(
                                entry
                                    .credential(keys)
                                    .as_ref()
                                    .and_then(Credential::literal),
                                expected_key,
                                "{name} {mask} {bases:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    async fn custom_model_keeps_provider_credentials_on_its_endpoint(
        provider: &str,
        env_key: &str,
        expected_official_count: usize,
    ) {
        use clap::Parser;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/custom/v1", listener.local_addr().unwrap());
        let config = json!({provider:{
            "apiKey": "custom-key",
            "headers": {"X-Fixture-Secret": "custom-header"},
            "models": [{"id":"custom-decision", "type":"classifier",
                        "api":"typesafe-system-one", "baseUrl":base}]
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let keys = Keys::parse(&json!({}));
        let env = |name: &str| (name == env_key).then(|| "official-env-key".into());
        let mut official_count = 0;
        for entry in catalogue
            .0
            .iter()
            .filter(|entry| entry.provider == provider && entry.is_official())
        {
            official_count += 1;
            assert!(entry.api_key.is_none());
            assert!(!entry.model.headers.contains_key("x-fixture-secret"));
            assert!(entry.credential_with_env(&keys, |_| None).is_none());
            assert_eq!(
                entry.credential_with_env(&keys, env).unwrap().literal(),
                Some("official-env-key")
            );
        }
        assert_eq!(official_count, expected_official_count);

        let custom = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == provider && entry.model.id == "custom-decision")
            .unwrap();
        let config_without_key = json!({provider:{"models": config[provider]["models"]}});
        let without_key = Catalogue::parse(config_without_key.as_object().unwrap()).unwrap();
        let custom_without_key = without_key
            .0
            .iter()
            .find(|entry| entry.provider == provider && entry.model.id == "custom-decision")
            .unwrap();
        assert!(custom_without_key.credential_with_env(&keys, env).is_none());

        let context = json!({"state":{"text":"fixture"},"questions":{"ok":{"type":"bool","instructions":"classify","criteria":{"true":"yes","false":"no"}}}});
        let operation = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let server = tokio::spawn(capture_system_one_request(listener));
        let mut result = json!({});
        tokio::time::timeout(
            Duration::from_secs(10),
            operation.perform(custom, &context, &keys, &mut result),
        )
        .await
        .unwrap()
        .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        let headers = std::str::from_utf8(&request)
            .unwrap()
            .split("\r\n\r\n")
            .next()
            .unwrap()
            .to_ascii_lowercase();
        assert!(headers.starts_with("post /custom/v1/systemone "));
        assert!(headers.contains("\r\nauthorization: bearer custom-key"));
        assert!(headers.contains("\r\nx-fixture-secret: custom-header"));
        assert_eq!(result["answers"]["ok"]["probability"], 0.8);
    }

    #[tokio::test]
    async fn opencode_gemini_preserves_advertised_image_formats_in_state() {
        use base64::Engine;
        use clap::Parser;

        let operation = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let fixtures = [
            (
                "image/bmp",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.bmp")[..],
            ),
            (
                "image/png",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.png")[..],
            ),
            (
                "image/tiff",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.tiff")[..],
            ),
            (
                "image/heic",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.heic")[..],
            ),
            (
                "image/heif",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.heif")[..],
            ),
            (
                "image/jpeg",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.jpeg")[..],
            ),
            (
                "image/webp",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.webp")[..],
            ),
            (
                "image/gif",
                &include_bytes!("../tests/fixtures/gemini-decision-images/sample.gif")[..],
            ),
        ];
        let images: Vec<_> = fixtures
            .iter()
            .map(|(mime, bytes)| {
                let data = base64::engine::general_purpose::STANDARD.encode(bytes);
                json!({"type":"image","mimeType":mime,"data":data})
            })
            .collect();
        let context = json!({
            "state": {"text":"fixture", "nested":{"count":2}},
            "questions": {"ok":{"type":"bool","instructions":"classify","criteria":{"true":"yes","false":"no"}}},
            "images": images
        });
        let mut expected_state: Vec<_> = images
            .iter()
            .map(|image| {
                let mime = image["mimeType"].as_str().unwrap();
                let data = image["data"].as_str().unwrap();
                json!({"type":"image_url","image_url":{"url":format!("data:{mime};base64,{data}")}})
            })
            .collect();
        expected_state.push(context["state"].clone());
        let keys = Keys::parse(&json!({}));
        for provider in ["opencode", "opencode-go"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}/v1", listener.local_addr().unwrap());
            let config = json!({provider: {"baseUrl":base, "apiKey":"fixture-key"}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == "gemini-decision-1")
                .unwrap();
            let server = tokio::spawn(capture_system_one_request(listener));
            let mut result = json!({});
            tokio::time::timeout(
                Duration::from_secs(10),
                operation.perform(entry, &context, &keys, &mut result),
            )
            .await
            .unwrap()
            .unwrap();
            let request = tokio::time::timeout(Duration::from_secs(10), server)
                .await
                .unwrap()
                .unwrap();
            let (headers, body) = std::str::from_utf8(&request)
                .unwrap()
                .split_once("\r\n\r\n")
                .unwrap();
            assert!(headers.starts_with("POST /v1/systemone "));
            assert!(
                !headers
                    .to_ascii_lowercase()
                    .contains("typesafe-danger-zone-images:")
            );
            let body: Value = serde_json::from_str(body).unwrap();
            assert_eq!(body["model"], "gemini-decision-1");
            assert_eq!(body["state"], json!(expected_state));
            assert!(body.get("images").is_none());
            assert!(body.get("assets").is_none());
            assert_eq!(result["answers"]["ok"]["probability"], 0.8);

            for mode in ["assets", "images"] {
                let config = json!({provider: {"models":[{
                    "id":"gemini-decision-1", "type":"classifier", "api":"typesafe-system-one",
                    "input":["text","image"], "compat":{"imageInput":mode}
                }]}});
                let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
                let entry = catalogue
                    .0
                    .iter()
                    .find(|entry| {
                        entry.provider == provider && entry.model.id == "gemini-decision-1"
                    })
                    .unwrap();
                for index in [0, 2, 3, 4] {
                    let mut single_image = context.clone();
                    single_image["images"] = json!([images[index]]);
                    assert!(classifier_payload(entry, &single_image).is_err());
                }
            }
        }
    }

    #[test]
    fn builtin_cloudflare_catalogue_resolves_only_safe_official_accounts() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let entries: Vec<_> = catalogue
            .0
            .iter()
            .filter(|entry| entry.provider == "cloudflare-workers-ai")
            .collect();
        assert_eq!(entries.len(), 6);
        let entry = entries
            .iter()
            .find(|entry| entry.model.id == "typesafe/jev")
            .unwrap();
        let keys = Keys::parse(
            &json!({"cloudflare-workers-ai":{"type":"api_key","key":"saved-key","env":{"CLOUDFLARE_ACCOUNT_ID":"account123"}}}),
        );
        let resolved = entry
            .resolved_cloudflare_with_env(&keys, |_| Some("fallback".into()))
            .unwrap();
        assert_eq!(
            resolved.endpoint.as_str(),
            "https://api.cloudflare.com/client/v4/accounts/account123/ai/run"
        );
        assert!(resolved.credential_with_env(&keys, |_| None).is_some());
        let empty = Keys::parse(&json!({}));
        assert!(
            entry
                .resolved_cloudflare_with_env(&empty, |_| None)
                .is_err()
        );
        for invalid in ["../escape", "account/other", "account?token=x", ""] {
            assert!(
                entry
                    .resolved_cloudflare_with_env(&empty, |_| Some(invalid.into()))
                    .is_err()
            );
        }
        let ambient = entry
            .resolved_cloudflare_with_env(&empty, |_| Some("ambient123".into()))
            .unwrap();
        assert!(
            ambient
                .credential_with_env(&empty, |name| (name == "CLOUDFLARE_API_KEY")
                    .then(|| "ambient-key".into()))
                .is_some()
        );
        let scoped = Keys::parse(
            &json!({"cloudflare-workers-ai":{"type":"api_key","key":"secret", "endpoint":"https://example.com/v1", "env":{"CLOUDFLARE_ACCOUNT_ID":"wrong"}}}),
        );
        let resolved = entry
            .resolved_cloudflare_with_env(&scoped, |_| Some("ambient123".into()))
            .unwrap();
        assert!(resolved.endpoint.as_str().contains("ambient123"));
        assert!(resolved.credential_with_env(&scoped, |_| None).is_none());
    }

    #[test]
    fn scoped_cloudflare_account_must_reconstruct_the_bound_official_endpoint() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| {
                entry.provider == "cloudflare-workers-ai" && entry.model.id == "typesafe/jev"
            })
            .unwrap();
        let make_keys = |endpoint: &str, account: &str| {
            Keys::parse(&json!({"cloudflare-workers-ai":{
                "type":"api_key", "key":"scoped-secret", "endpoint":endpoint,
                "env":{"CLOUDFLARE_ACCOUNT_ID":account}
            }}))
        };
        let matching = make_keys(
            "https://api.cloudflare.com/client/v4/accounts/account123/ai/run",
            "account123",
        );
        let resolved = entry
            .resolved_cloudflare_with_env(&matching, |_| None)
            .unwrap();
        assert_eq!(
            resolved.endpoint.as_str(),
            "https://api.cloudflare.com/client/v4/accounts/account123/ai/run"
        );
        assert_eq!(
            resolved
                .credential_with_env(&matching, |_| None)
                .unwrap()
                .literal(),
            Some("scoped-secret")
        );
        for endpoint in [
            "https://api.cloudflare.com/client/v4/accounts/other/ai/run",
            "https://example.org/client/v4/accounts/account123/ai/run",
            "https://api.cloudflare.com:444/client/v4/accounts/account123/ai/run",
            "https://api.cloudflare.com/client/v4/accounts/account123/ai/run?secret=1",
        ] {
            let keys = make_keys(endpoint, "account123");
            assert!(
                entry.resolved_cloudflare_with_env(&keys, |_| None).is_err(),
                "{endpoint}"
            );
            let fallback = entry
                .resolved_cloudflare_with_env(&keys, |_| Some("fallback123".into()))
                .unwrap();
            assert!(
                fallback.credential_with_env(&keys, |_| None).is_none(),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn configured_cloudflare_official_endpoints_validate_account_and_scope() {
        let keys = Keys::parse(
            &json!({"cloudflare-workers-ai":{"type":"api_key","key":"saved-key","env":{"CLOUDFLARE_ACCOUNT_ID":"stored123"}}}),
        );
        let empty = Keys::parse(&json!({}));
        for base in [
            "https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai",
            "https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai/run/",
        ] {
            let config = json!({"cloudflare-workers-ai":{"baseUrl":base}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| {
                    entry.provider == "cloudflare-workers-ai" && entry.model.id == "typesafe/jev"
                })
                .unwrap();
            let resolved = entry.resolved_cloudflare_with_env(&keys, |_| None).unwrap();
            assert_eq!(
                resolved.endpoint.as_str(),
                "https://api.cloudflare.com/client/v4/accounts/stored123/ai/run"
            );
            assert!(resolved.credential_with_env(&keys, |_| None).is_some());
        }
        let config = json!({"cloudflare-workers-ai":{"baseUrl":"https://api.cloudflare.com/client/v4/accounts/explicit123/ai"}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| {
                entry.provider == "cloudflare-workers-ai" && entry.model.id == "typesafe/jev"
            })
            .unwrap();
        assert!(entry.is_official());
        assert!(!entry.cloudflare_default);
        assert!(entry.credential_with_env(&keys, |_| None).is_some());
        assert!(
            entry
                .credential_with_env(&empty, |name| (name == "CLOUDFLARE_API_KEY")
                    .then(|| "ambient-key".into()))
                .is_some()
        );
        for url in [
            "https://evil.example/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai",
            "https://api.cloudflare.com.evil.example/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai",
            "https://api.cloudflare.com:8443/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai",
            "https://api.cloudflare.com/client/v4/accounts/x{CLOUDFLARE_ACCOUNT_ID}/ai",
            "https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/other",
        ] {
            assert!(
                operation_endpoints(url, Api::WorkersAiSystemOne, true).is_err(),
                "{url}"
            );
        }
        for url in [
            "https://evil.example/client/v4/accounts/explicit123/ai",
            "https://api.cloudflare.com:8443/client/v4/accounts/explicit123/ai",
            "https://api.cloudflare.com/client/v4/accounts/explicit123/other",
        ] {
            let config = json!({"cloudflare-workers-ai":{"baseUrl":url}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| {
                    entry.provider == "cloudflare-workers-ai" && entry.model.id == "typesafe/jev"
                })
                .unwrap();
            assert!(!entry.is_official(), "{url}");
            assert!(
                entry.credential_with_env(&keys, |_| None).is_none(),
                "{url}"
            );
            assert!(
                entry
                    .credential_with_env(&empty, |_| Some("ambient-key".into()))
                    .is_none(),
                "{url}"
            );
        }
    }

    #[tokio::test]
    async fn builtin_cloudflare_catalogue_is_available_with_stored_account() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let keys = Keys::parse(
            &json!({"cloudflare-workers-ai":{"type":"api_key","key":"fixture-key","env":{"CLOUDFLARE_ACCOUNT_ID":"account123"}}}),
        );
        let entries = catalogue
            .list(
                Kind::Classifier,
                Some("cloudflare-workers-ai"),
                None,
                true,
                &keys,
            )
            .await;
        assert_eq!(entries.len(), 6);
        let scoped = Keys::parse(
            &json!({"cloudflare-workers-ai":{"type":"api_key","key":"fixture-key","endpoint":"https://api.cloudflare.com/client/v4/accounts/account123/ai/run","env":{"CLOUDFLARE_ACCOUNT_ID":"account123"}}}),
        );
        assert_eq!(
            catalogue
                .list(
                    Kind::Classifier,
                    Some("cloudflare-workers-ai"),
                    None,
                    true,
                    &scoped
                )
                .await
                .len(),
            6
        );
        assert!(
            entries
                .iter()
                .any(|entry| entry["id"] == "typesafe/jev" && entry["contextWindow"] == 32000)
        );
        assert!(entries.iter().any(|entry| entry["id"] == "@cf/cloudflare/clef" && entry["cost"]["input"] == 0.24));
        let clef_2 = entries
            .iter()
            .find(|entry| entry["id"] == "@cf/cloudflare/clef-2")
            .unwrap();
        assert_eq!(clef_2["cost"]["input"], 0.24);
        assert_eq!(clef_2["contextWindow"], 65_536);
    }

    #[test]
    fn builtin_workers_ai_clef_enforces_per_model_image_limits() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        let image = json!({"type":"image","mimeType":"image/png","data":"cG5n"});
        let mut context = json!({
            "state": {"text":"fixture"},
            "questions": {"ok":{"type":"bool","instructions":"decide",
                "criteria":{"true":"yes","false":"no"}}},
        });
        for (id, limit) in [
            ("@cf/cloudflare/clef-2", 32_usize),
            ("@cf/cloudflare/clef", 4),
            ("@cf/cloudflare/clef-flash", 4),
            ("@cf/cloudflare/clef-omni", 4),
        ] {
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == "cloudflare-workers-ai" && entry.model.id == id)
                .unwrap();
            assert_eq!(
                entry.descriptor()["inputLimits"]["images"]["maxPerRequest"],
                json!(limit)
            );
            context["images"] = json!(vec![image.clone(); limit]);
            let (body, opt_in) = classifier_payload(entry, &context).unwrap();
            assert_eq!(body["model"], id);
            assert_eq!(body["input"]["state"], context["state"]);
            assert_eq!(
                body["input"]["images"],
                json!(vec!["data:image/png;base64,cG5n"; limit])
            );
            assert!(body["input"].get("assets").is_none());
            assert!(!opt_in);

            context["images"] = json!(vec![image.clone(); limit + 1]);
            let error = classifier_payload(entry, &context).unwrap_err().to_string();
            assert!(
                error.contains(&format!(
                    "{id} accepts at most {limit} images, got {}",
                    limit + 1
                )),
                "{error}"
            );
        }
    }

    #[test]
    fn configured_workers_ai_clef_uses_its_effective_image_limit() {
        let image = json!({"type":"image","mimeType":"image/png","data":"cG5n"});
        let mut context = json!({
            "state": {"text":"fixture"},
            "questions": {"ok":{"type":"bool","instructions":"decide",
                "criteria":{"true":"yes","false":"no"}}},
        });
        for (id, configured_limits, expected) in [
            ("@cf/cloudflare/clef", None, 4_usize),
            ("@cf/cloudflare/clef-2", None, 32),
            (
                "@cf/cloudflare/clef-flash",
                Some(r#"{"resize":{"maxWidth":640}}"#),
                4,
            ),
            ("@cf/cloudflare/clef-omni", Some(r#"{"maxPerRequest":2}"#), 2),
            ("@cf/cloudflare/clef-omni", Some(r#"{"maxPerRequest":2.0}"#), 2),
            ("@cf/cloudflare/clef-omni", Some(r#"{"maxPerRequest":2e0}"#), 2),
            ("@cf/cloudflare/clef", Some(r#"{"maxPerRequest":10}"#), 4),
            ("@cf/cloudflare/clef", Some(r#"{"maxPerRequest":1e1}"#), 4),
            ("@cf/cloudflare/clef", Some(r#"{"maxPerRequest":0}"#), 0),
            ("@cf/cloudflare/clef", Some(r#"{"maxPerRequest":0e0}"#), 0),
            ("@cf/cloudflare/clef", Some(r#"{"maxPerRequest":2.5}"#), 4),
            ("@cf/cloudflare/clef", Some(r#"{"maxPerRequest":-1.0}"#), 4),
            (
                "@cf/cloudflare/clef",
                Some(r#"{"maxPerRequest":18446744073709551616.0}"#),
                4,
            ),
        ] {
            let mut model = json!({"type":"classifier","id":id,"input":["text","image"],
                "api":"cloudflare-workers-ai-system-one","name":"Configured Clef"});
            let mut expected_limits = json!({"images":{"maxPerRequest":expected}});
            if let Some(images) = configured_limits {
                let images: Value = serde_json::from_str(images).unwrap();
                model["inputLimits"] = json!({"maxRequestBytes":4096,"images":images});
                expected_limits = model["inputLimits"].clone();
                expected_limits["images"]["maxPerRequest"] = json!(expected);
            }
            let config = json!({"cloudflare-workers-ai":{"models":[model]}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let mut matches = catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == "cloudflare-workers-ai" && entry.model.id == id);
            let entry = matches.next().unwrap();
            assert!(matches.next().is_none(), "{id}");
            let descriptor = entry.descriptor();
            assert_eq!(descriptor["name"], "Configured Clef");
            assert_eq!(
                descriptor["inputLimits"], expected_limits,
                "{id}, {configured_limits:?}"
            );

            context["images"] = json!(vec![image.clone(); expected]);
            let (body, _) = classifier_payload(entry, &context).unwrap();
            if expected == 0 {
                assert!(body["input"].get("images").is_none());
            } else {
                assert_eq!(body["input"]["images"].as_array().unwrap().len(), expected);
            }

            context["images"] = json!(vec![image.clone(); expected + 1]);
            let error = classifier_payload(entry, &context).unwrap_err().to_string();
            assert!(
                error.contains(&format!(
                    "accepts at most {expected} images, got {}",
                    expected + 1
                )),
                "{id}: {error}"
            );
        }
    }

    #[test]
    fn configured_image_request_limit_normalization_is_scoped_to_system_one() {
        let config: Value = serde_json::from_str(
            r#"{"relay":{"baseUrl":"http://127.0.0.1:1234/v1","models":[
                {"type":"classifier","id":"@cf/cloudflare/clef","api":"cloudflare-workers-ai-system-one",
                    "input":["text","image"],"inputLimits":{"images":{"maxPerRequest":2e0}}},
                {"type":"classifier","id":"jev","api":"typesafe-system-one",
                    "input":["text","image"],"inputLimits":{"images":{"maxPerRequest":2.0}}},
                {"type":"classifier","id":"above-local-limit","api":"typesafe-system-one",
                    "input":["text","image"],"inputLimits":{"images":{"maxPerRequest":40.0}}},
                {"type":"classifier","id":"implicit-local-limit","api":"typesafe-system-one",
                    "input":["text","image"]},
                {"type":"image","id":"paint","api":"openrouter-images",
                    "inputLimits":{"images":{"maxPerRequest":2.0}}}
            ]}}"#,
        )
        .unwrap();
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let image = json!({"type":"image","mimeType":"image/png","data":"cG5n"});
        let mut context = json!({
            "state": {"text":"fixture"},
            "questions": {"ok":{"type":"bool","instructions":"decide",
                "criteria":{"true":"yes","false":"no"}}},
        });
        for (id, limit) in [
            ("@cf/cloudflare/clef", 2),
            ("jev", 2),
            ("above-local-limit", 32),
            ("implicit-local-limit", 32),
        ] {
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == "relay" && entry.model.id == id)
                .unwrap();
            assert_eq!(
                entry.descriptor()["inputLimits"]["images"]["maxPerRequest"].as_u64(),
                Some(limit),
                "{id}"
            );
            context["images"] = json!(vec![image.clone(); limit as usize]);
            classifier_payload(entry, &context).unwrap();

            context["images"] = json!(vec![image.clone(); (limit + 1) as usize]);
            let error = classifier_payload(entry, &context).unwrap_err().to_string();
            assert!(
                error.contains(&format!("accepts at most {limit} images, got {}", limit + 1)),
                "{error}"
            );
        }
        let image_entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay" && entry.model.id == "paint")
            .unwrap();
        assert_eq!(
            image_entry.descriptor()["inputLimits"]["images"]["maxPerRequest"],
            json!(2.0)
        );
    }

    #[test]
    fn workers_ai_clef_image_caps_are_scoped_to_the_classifier_route() {
        let clef = "@cf/cloudflare/clef";
        let custom = "@cf/cloudflare/clef-custom";
        let workers_api = "cloudflare-workers-ai-system-one";
        let relay = "http://127.0.0.1:1234/ai";
        let config = json!({
            "cloudflare-workers-ai":{"models":[
                {"type":"classifier","id":custom,"api":workers_api,
                    "input":["text","image"],"baseUrl":relay},
                {"type":"classifier","id":clef,"api":"typesafe-system-one",
                    "input":["text","image"],"baseUrl":relay}
            ]},
            "other":{"baseUrl":relay,"models":[
                {"type":"classifier","id":clef,"api":workers_api,"input":["text","image"]}
            ]},
            "account":{"baseUrl":"https://api.cloudflare.com/client/v4/accounts/fixture/ai/run","models":[
                {"type":"classifier","id":clef,"api":workers_api,"input":["text","image"]}
            ]}
        });
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let image = json!({"type":"image","mimeType":"image/png","data":"cG5n"});
        let context = json!({
            "state": {"text":"fixture"},
            "questions": {"ok":{"type":"bool","instructions":"decide",
                "criteria":{"true":"yes","false":"no"}}},
            "images": vec![image; 5],
        });
        for (provider, id) in [
            ("cloudflare-workers-ai", custom),
            ("cloudflare-workers-ai", clef),
            ("other", clef),
            ("account", clef),
        ] {
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == id)
                .unwrap();
            if provider == "account" {
                assert_eq!(
                    entry.descriptor()["inputLimits"]["images"]["maxPerRequest"],
                    4
                );
                let error = classifier_payload(entry, &context).unwrap_err().to_string();
                assert!(error.contains("accepts at most 4 images, got 5"), "{error}");
            } else {
                assert_eq!(
                    entry.descriptor()["inputLimits"]["images"]["maxPerRequest"],
                    wire::MAX_LOCAL_INPUT_IMAGES,
                    "{provider}/{id}"
                );
                classifier_payload(entry, &context).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn cloudflare_model_only_base_binds_provider_credentials_without_leaking_to_builtins() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/ai", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut buf = [0; 4096];
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                request.extend_from_slice(&buf[..n]);
                if request.windows(4).any(|part| part == b"\r\n\r\n") {
                    break;
                }
            }
            let body = r#"{"success":true,"result":{"answers":{"ok":{"type":"noul","noul":0.8}}}}"#;
            stream.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            String::from_utf8(request).unwrap().to_ascii_lowercase()
        });
        let config = json!({"cloudflare-workers-ai":{"apiKey":"provider-key", "headers":{"x-provider-secret":"provider-value"}, "models":[
            {"type":"classifier","id":"custom-a","api":"cloudflare-workers-ai-system-one","baseUrl":base},
            {"type":"classifier","id":"custom-b","api":"cloudflare-workers-ai-system-one","baseUrl":format!("{base}/")}
        ]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let custom = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "cloudflare-workers-ai" && entry.model.id == "custom-a")
            .unwrap();
        let builtin = catalogue
            .0
            .iter()
            .find(|entry| {
                entry.provider == "cloudflare-workers-ai" && entry.model.id == "typesafe/jev"
            })
            .unwrap();
        assert_eq!(custom.api_key.as_deref(), Some("provider-key"));
        assert!(!builtin.model.headers.contains_key("x-provider-secret"));
        assert!(builtin.api_key.is_none());
        let keys = Keys::parse(&json!({}));
        let available = catalogue
            .list(
                Kind::Classifier,
                Some("cloudflare-workers-ai"),
                Some("custom-a"),
                true,
                &keys,
            )
            .await;
        assert_eq!(available.len(), 1);
        let operation = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let context = json!({"state":{}, "questions":{"ok":{"type":"bool", "instructions":"decide", "criteria":{"true":"yes", "false":"no"}}}});
        tokio::time::timeout(
            Duration::from_secs(10),
            operation.perform(custom, &context, &keys, &mut json!({})),
        )
        .await
        .unwrap()
        .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        assert!(request.contains("authorization: bearer provider-key"));
        assert!(request.contains("x-provider-secret: provider-value"));

        for other in [
            json!({"type":"classifier","id":"other","api":"cloudflare-workers-ai-system-one","baseUrl":"http://127.0.0.1:2/ai"}),
            json!({"type":"classifier","id":"other","api":"cloudflare-workers-ai-system-one"}),
        ] {
            let mut ambiguous = config.clone();
            ambiguous["cloudflare-workers-ai"]["models"]
                .as_array_mut()
                .unwrap()
                .push(other);
            let catalogue = Catalogue::parse(ambiguous.as_object().unwrap()).unwrap();
            for entry in catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == "cloudflare-workers-ai")
            {
                assert!(entry.api_key.is_none(), "{}", entry.model.id);
                assert!(
                    !entry.model.headers.contains_key("x-provider-secret"),
                    "{}",
                    entry.model.id
                );
            }
        }
    }

    #[tokio::test]
    async fn resolve_uses_catalogue_without_provider_request() {
        use clap::Parser;
        let config = json!({"relay":{"baseUrl":"http://127.0.0.1:1/v1", "models":[
            {"type":"image", "id":"fixture", "api":"openrouter-images", "input":["text"], "output":["image"]}
        ]}});
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":config})).unwrap();
        let operation = Operations::with_client(args, reqwest::Client::new());
        let context = || ToolContext {
            operation_id: uuid::Uuid::new_v4(),
            cancellation: Default::default(),
        };
        let resolve =
            |kind, id| json!({"action":"resolve", "type":kind, "provider":"relay", "id":id});
        assert!(matches!(
            operation
                .invoke(resolve("image", "fixture"), context())
                .await,
            Outcome::Structured { .. }
        ));
        let Outcome::Failed(wrong_type) = operation
            .invoke(resolve("classifier", "fixture"), context())
            .await
        else {
            panic!("wrong type accepted")
        };
        assert_eq!(
            wrong_type,
            "\"relay/fixture\" is an image model, not a classifier model. List the classifier models you can use with models.getAvailableOfType(\"classifier\")."
        );
        let Outcome::Failed(unknown) = operation
            .invoke(resolve("image", "missing"), context())
            .await
        else {
            panic!("unknown accepted")
        };
        assert_eq!(
            unknown,
            "Unknown image model \"relay/missing\". List the image models you can use with models.getAvailableOfType(\"image\")."
        );
        let chat = operation
            .chat_models(None, None, false)
            .into_iter()
            .next()
            .unwrap();
        let request = json!({"action":"resolve", "type":"image", "provider":chat["provider"], "id":chat["id"]});
        let Outcome::Failed(wrong_type) = operation.invoke(request, context()).await else {
            panic!("chat model accepted")
        };
        assert!(wrong_type.contains("is a chat model, not an image model"));
    }

    #[test]
    fn chat_catalogue_preserves_declared_capabilities() {
        use clap::Parser;
        let config = json!({"providers":{"relay":{"baseUrl":"http://127.0.0.1:1/v1", "api":"openai-completions", "models":[
            {"id":"fixture", "name":"Fixture", "reasoning":true, "input":["image"], "contextWindow":4096, "maxTokens":1024, "thinkingLevelMap":{"low":"lite","high":"deep","xhigh":null}},
            {"id":"plain", "reasoning":false, "input":["text"], "contextWindow":2048, "maxTokens":512}
        ]}}});
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&config).unwrap();
        let operation =
            Operations::with_client(args, reqwest::Client::builder().no_proxy().build().unwrap());
        let fixture = operation
            .chat_models(Some("relay"), Some("fixture"), false)
            .pop()
            .unwrap();
        assert_eq!(fixture["input"], json!(["image"]));
        assert_eq!(fixture["reasoning"], true);
        assert_eq!(fixture["maxTokens"], 1024);
        assert_eq!(fixture["contextWindow"], 4096);
        assert_eq!(
            fixture["thinkingLevelMap"],
            json!({"low":"lite","high":"deep","xhigh":null})
        );
        let plain = operation
            .chat_models(Some("relay"), Some("plain"), false)
            .pop()
            .unwrap();
        assert_eq!(plain["input"], json!(["text"]));
        assert_eq!(plain["reasoning"], false);
        assert_eq!(plain["maxTokens"], 512);
        let built_in = operation
            .chat_models(Some("openai"), Some("chat-latest"), false)
            .pop()
            .unwrap();
        assert_eq!(built_in["input"], json!(["text", "image"]));
        assert_eq!(built_in["reasoning"], true);
        assert_eq!(built_in["maxTokens"], 128000);
        let mapped = operation
            .chat_models(Some("openai"), Some("gpt-5"), false)
            .pop()
            .unwrap();
        assert_eq!(mapped["thinkingLevelMap"]["high"], "high");
        assert!(mapped["thinkingLevelMap"]["xhigh"].is_null());
    }

    #[tokio::test]
    async fn chat_catalogue_reports_the_active_retired_qwen_relay_model() {
        use clap::Parser;

        const PROVIDER: &str = "qwen-token-plan-individual";
        const MODEL: &str = "qwen4-max-preview";
        const RELAY: &str = "https://relay.example/v1";

        for relay in [true, false] {
            let mut args = Cli::parse_from(["pi", "--offline"]);
            if relay {
                args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
                    "providers": {(PROVIDER): {"baseUrl": RELAY}}
                }))
                .unwrap();
            }
            args.provider = args.model_profiles.provider(PROVIDER).unwrap();
            args.endpoint = args.model_profiles.endpoint(&args.provider).into();
            args.model = MODEL.into();
            let operation = Operations::new(&args).unwrap();
            let Outcome::Structured { data, .. } = operation
                .invoke_operation(
                    json!({"action":"list","type":"chat","provider":PROVIDER,"id":MODEL}),
                    &pi_rs::CancellationToken::new(),
                )
                .await
            else {
                panic!("expected a chat catalogue row");
            };
            let row = &data[0];
            assert_eq!(row["id"], MODEL);
            if relay {
                assert_eq!(row["input"], json!(["text", "image"]));
                assert_eq!(row["reasoning"], true);
                assert_eq!(row["maxTokens"], 393_216);
                assert_eq!(row["contextWindow"], 1_000_000);
                assert_eq!(row["thinkingLevelMap"]["xhigh"], "xhigh");
            } else {
                assert_eq!(row["input"], json!(["text"]));
                assert!(row.get("reasoning").is_none());
                assert!(row.get("maxTokens").is_none());
            }
        }
    }

    #[tokio::test]
    async fn openrouter_image_empty_choice_preserves_result_and_usage() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let (end, length) = loop {
                let mut chunk = [0; 2048];
                let read = stream.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&chunk[..read]);
                if let Some(pos) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                    let end = pos + 4;
                    let headers = std::str::from_utf8(&request[..end]).unwrap();
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end, length);
                }
            };
            while request.len() < end + length {
                let mut chunk = [0; 2048];
                let read = stream.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&chunk[..read]);
            }
            let body = json!({"id":"fixture-response", "choices":[], "usage":{
                "prompt_tokens":100, "completion_tokens":10,
                "prompt_tokens_details":{"cached_tokens":120,"cache_write_tokens":20},
                "completion_tokens_details":{"reasoning_tokens":2,"image_tokens":7}
            }})
            .to_string();
            stream.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            request
        });
        let config = json!({"relay":{"baseUrl":format!("http://{address}/v1"),"apiKey":"fixture-key", "models":[{
            "type":"image", "id":"fixture", "api":"openrouter-images", "input":["text"], "output":["image"],
            "cost":{"input":1.0,"output":2.0,"cacheRead":3.0,"cacheWrite":4.0}
        }]}});
        let profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":config})).unwrap();
        let entry = profiles
            .operations()
            .0
            .iter()
            .find(|entry| entry.provider == "relay" && entry.model.id == "fixture")
            .unwrap();
        let operation = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let mut data = json!({"stopReason":"stop", "output":[]});
        let context = json!({"input":[{"type":"text","text":"draw"}]});
        tokio::time::timeout(
            Duration::from_secs(10),
            operation.perform(entry, &context, &Keys::parse(&json!({})), &mut data),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(data["stopReason"], "stop");
        assert_eq!(data["responseId"], "fixture-response");
        assert_eq!(data["output"], json!([]));
        assert_eq!(data["usage"]["input"], 0);
        assert_eq!(data["usage"]["output"], 10);
        assert_eq!(data["usage"]["cacheRead"], 100);
        assert_eq!(data["usage"]["cacheWrite"], 20);
        assert_eq!(data["usage"]["reasoning"], 2);
        assert_eq!(data["usage"]["imageOutput"], 7);
        assert_eq!(data["usage"]["totalTokens"], 130);
        assert!((data["usage"]["cost"]["total"].as_f64().unwrap() - 0.0004).abs() < 1e-12);
        let request = server.await.unwrap();
        assert!(request.starts_with(b"POST /v1/chat/completions "));
    }

    #[tokio::test]
    async fn openrouter_image_partial_results_keep_response_metadata() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const CHILD: &str = "PI_RS_IMAGE_RESULT_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "operation_models::tests::openrouter_image_partial_results_keep_response_metadata"])
                .env(CHILD, "1")
                .env("PI_RS_HOME", home.path())
                .output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let valid_image = json!({"type":"image","mimeType":"image/png","data":"aW1hZ2U="});
        let cases = [
            (json!({"choices":[{}]}), vec![], true),
            (
                json!({"choices":[{"message":{"content":"caption","images":{"image_url":"data:image/png;base64,YQ=="}}}]}),
                vec![json!({"type":"text","text":"caption"})],
                true,
            ),
            (
                json!({"choices":[{"message":{"content":"caption","images":[{"image_url":"data:image/png;base64,aW1hZ2U="},null]}}]}),
                vec![json!({"type":"text","text":"caption"}), valid_image.clone()],
                true,
            ),
            (
                json!({"choices":[{"message":{"content":"caption","images":null}}]}),
                vec![json!({"type":"text","text":"caption"})],
                false,
            ),
            (
                json!({"choices":[{"message":{"content":"caption","images":"invalid"}}]}),
                vec![json!({"type":"text","text":"caption"})],
                false,
            ),
            (
                json!({"choices":[{"message":{"content":"caption","images":[
                    {"image_url":{"url":"data:image/png;base64,aW1hZ2U="}},
                    {"image_url":"data:image/png;base64,%%%"}
                ]}}]}),
                vec![json!({"type":"text","text":"caption"}), valid_image.clone()],
                true,
            ),
            (
                json!({"choices":[{"message":{"content":"caption","images":[
                    {"image_url":"https://example.org/image.png"},
                    {"image_url":"data:;base64,YQ=="},
                    {"image_url":"data:image/png;base64,"},
                    {"image_url":"data:image/png;base64,aW1hZ2U="},
                    {"image_url":{"url":"data:image/png;base64,aW1hZ2U="}}
                ]}}]}),
                vec![
                    json!({"type":"text","text":"caption"}),
                    valid_image.clone(),
                    valid_image,
                ],
                false,
            ),
        ];
        for (mut body, expected_output, fails) in cases {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            body["id"] = json!("image-response");
            body["usage"] = json!({"prompt_tokens":12, "completion_tokens":34});
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = [0; 4096];
                assert_ne!(stream.read(&mut bytes).await.unwrap(), 0);
                let body = body.to_string();
                stream.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            });
            let config = json!({"relay":{"baseUrl":format!("http://{address}/v1"),"apiKey":"fixture-key", "models":[{
                "type":"image", "id":"fixture", "api":"openrouter-images", "input":["text"], "output":["image"]
            }]}});
            let profiles =
                super::super::model_profiles::Profiles::parse(&json!({"providers":config}))
                    .unwrap();
            let mut args = Cli::parse_from(["pi"]);
            args.model_profiles = profiles;
            let operation = Operations::with_client(
                args,
                reqwest::Client::builder().no_proxy().build().unwrap(),
            );
            let outcome = tokio::time::timeout(
                Duration::from_secs(10),
                operation.invoke(json!({"action":"generateImages", "provider":"relay", "id":"fixture", "context":{"input":[{"type":"text","text":"draw"}]}}), ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: pi_rs::CancellationToken::new(),
                }),
            ).await.unwrap();
            let Outcome::Structured { data, .. } = outcome else {
                panic!("expected structured result")
            };
            assert_eq!(data["stopReason"], if fails { "error" } else { "stop" });
            assert_eq!(data.get("errorMessage").is_some(), fails);
            assert_eq!(data["api"], "openrouter-images");
            assert!(data["timestamp"].as_u64().unwrap() > 0);
            assert_eq!(data["responseId"], "image-response");
            assert_eq!(data["usage"]["totalTokens"], 46);
            assert_eq!(data["usage"]["cost"]["totalFromProvider"], false);
            assert_eq!(data["output"], json!(expected_output));
            server.await.unwrap();
        }
        let config = json!({"relay":{"baseUrl":"http://127.0.0.1:1/v1","apiKey":"fixture", "models":[{
            "type":"image", "id":"fixture", "api":"openrouter-images", "input":["text"], "output":["image"]
        }]}});
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":config})).unwrap();
        let operation =
            Operations::with_client(args, reqwest::Client::builder().no_proxy().build().unwrap());
        let cancellation = pi_rs::CancellationToken::new();
        cancellation.cancel();
        let outcome = operation.invoke(json!({"action":"generateImages", "provider":"relay", "id":"fixture", "context":{"input":[{"type":"text","text":"draw"}]}}), ToolContext {
            operation_id: uuid::Uuid::new_v4(), cancellation,
        }).await;
        let Outcome::Structured { data, .. } = outcome else {
            panic!("expected structured result")
        };
        assert_eq!(data["stopReason"], "aborted");
        assert_eq!(data["api"], "openrouter-images");
        assert!(data["timestamp"].as_u64().unwrap() > 0);
        assert_eq!(data["output"], json!([]));
    }

    #[tokio::test]
    async fn openrouter_image_early_error_retains_result_identity() {
        use clap::Parser;
        let config = json!({"relay":{"baseUrl":"http://127.0.0.1:1/v1", "models":[{
            "type":"image", "id":"fixture", "api":"openrouter-images", "input":["text"], "output":["image"]
        }]}});
        let profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":config})).unwrap();
        let entry = profiles
            .operations()
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        let operation = Operations::with_client(
            Cli::parse_from(["pi"]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let mut data = json!({"stopReason":"stop", "output":[]});
        assert!(
            operation
                .perform(
                    entry,
                    &json!({"input":[]}),
                    &Keys::parse(&json!({})),
                    &mut data
                )
                .await
                .is_err()
        );
        assert_eq!(data["api"], "openrouter-images");
        assert!(data["timestamp"].as_u64().unwrap() > 0);
        assert_eq!(data["output"], json!([]));
    }

    #[tokio::test]
    async fn classifier_early_failure_and_cancellation_keep_result_identity() {
        use clap::Parser;
        let config = json!({"relay":{"baseUrl":"http://127.0.0.1:1/v1", "models":[{
            "type":"classifier", "id":"fixture", "api":"typesafe-system-one", "input":["text"]
        }]}});
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":config})).unwrap();
        let operation =
            Operations::with_client(args, reqwest::Client::builder().no_proxy().build().unwrap());
        let entry = operation
            .args
            .model_profiles
            .operations()
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        let mut data = json!({"answers":{}});
        assert!(operation.perform(entry, &json!({"state":{},"questions":{"q":{"type":"bool","instructions":"test","criteria":{"true":"yes","false":"no"}}}}), &Keys::parse(&json!({})), &mut data).await.is_err());
        assert_eq!(data["api"], "typesafe-system-one");
        assert!(data["timestamp"].as_u64().unwrap() > 0);
        assert_eq!(data["answers"], json!({}));
        let cancellation = pi_rs::CancellationToken::new();
        cancellation.cancel();
        let outcome = operation
            .invoke(
                json!({"action":"classify","provider":"relay","id":"fixture","context":{}}),
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation,
                },
            )
            .await;
        let Outcome::Structured { data, .. } = outcome else {
            panic!("expected structured result")
        };
        assert_eq!(data["stopReason"], "aborted");
        assert_eq!(data["api"], "typesafe-system-one");
        assert!(data["timestamp"].as_u64().unwrap() > 0);
        assert_eq!(data["answers"], json!({}));
    }

    #[test]
    fn pi_image_configuration_does_not_override_radius_chat_defaults() {
        for provider_level in [false, true] {
            let mut provider = json!({
                "baseUrl":"https://images.invalid/relay/v1",
                "apiKey":"fixture-key",
                "models":[{"type":"image","id":"paint"}]
            });
            if provider_level {
                provider["api"] = json!("pi-image");
            } else {
                provider["models"][0]["api"] = json!("pi-image");
            }
            let profiles = super::super::model_profiles::Profiles::parse(&json!({
                "providers":{"radius":provider}
            }))
            .unwrap();
            let chat = profiles.provider("radius").unwrap();
            assert_eq!(profiles.endpoint(&chat), chat.default_endpoint());
            assert!(
                profiles
                    .credential(&chat, profiles.endpoint(&chat))
                    .is_none()
            );
            let operations = profiles.operations();
            let image = operations
                .0
                .iter()
                .find(|entry| entry.model.id == "paint")
                .unwrap();
            assert!(matches!(image.api, Api::PiImage));
            assert_eq!(
                image.endpoint.as_str(),
                "https://images.invalid/relay/v1/image"
            );
            assert_eq!(image.api_key.as_deref(), Some("fixture-key"));
        }
    }

    #[test]
    fn pi_image_wire_preserves_blocks_and_optional_options() {
        let provider = json!({"fixture":{"baseUrl":"http://127.0.0.1:9/v1/",
            "models":[{"id":"paint","type":"image","api":"pi-image","input":["text","image"]}]}});
        let catalogue = Catalogue::parse(provider.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "fixture" && entry.model.id == "paint")
            .unwrap();
        assert_eq!(entry.endpoint.path(), "/v1/image");
        let input = json!([{"type":"text","text":"draw"},
            {"type":"image","mimeType":"image/png","data":"YQ=="}]);
        let context = json!({"input":input});
        assert_eq!(
            wire::pi_image_payload(entry, &context, &Value::Null).unwrap(),
            json!({"model":"paint","context":{"input":input}})
        );
        let options =
            json!({"aspectRatio":"1:1","size":"1K","sessionId":"fixture","metadata":{"key":1}});
        assert_eq!(
            wire::pi_image_payload(entry, &context, &options).unwrap()["options"],
            options
        );
        assert_eq!(wire::pi_image_output(&input).unwrap(), input);
        assert!(
            wire::pi_image_output(&json!([{"type":"image","data":"","mimeType":"image/png"}]))
                .is_err()
        );
        assert!(wire::pi_image_output(&json!([{"type":"unknown"}])).is_err());
    }

    #[test]
    fn openrouter_image_choices_validate_nonempty_responses() {
        let mut output = Vec::new();
        image_output(&json!({"choices":[]}), &mut output).unwrap();
        assert!(output.is_empty());
        assert!(image_output(&json!({}), &mut output).is_err());
        assert!(image_output(&json!({"choices":[{}]}), &mut output).is_err());
        image_output(
            &json!({"choices":[{"message":{"content":"description"}}]}),
            &mut output,
        )
        .unwrap();
        assert_eq!(output, vec![json!({"type":"text","text":"description"})]);
    }
    #[test]
    fn openrouter_image_usage_exposes_output_breakdown_and_complete_billing() {
        let config = json!({"relay":{"baseUrl":"https://relay.example/v1", "models":[{
            "type":"image", "id":"fixture", "api":"openrouter-images", "cost":{"output":2,"imageOutput":8}
        }]}});
        let catalog = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalog
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        let mut raw = json!({
            "prompt_tokens": 5, "completion_tokens": 20,
            "completion_tokens_details": {"reasoning_tokens": 3, "image_tokens": 0},
            "cost": 0.25, "is_byok": false
        });
        let billed = usage(entry, &raw).unwrap();
        assert_eq!(billed["imageOutput"], 0);
        assert_eq!(billed["reasoning"], 3);
        assert_eq!(billed["totalTokens"], 25);
        assert_eq!(billed["cost"]["total"], 0.25);
        assert_eq!(billed["cost"]["output"], 0.00004);
        assert_eq!(billed["cost"]["totalFromProvider"], true);

        raw["is_byok"] = json!(true);
        raw["cost_details"] = json!({"upstream_inference_cost": 0.5});
        raw["completion_tokens_details"]["image_tokens"] = json!(14);
        let byok = usage(entry, &raw).unwrap();
        assert_eq!(byok["imageOutput"], 14);
        assert_eq!(byok["totalTokens"], 25);
        assert_eq!(byok["cost"]["total"], 0.75);
        assert_eq!(byok["cost"]["output"], 0.000124);
        assert_eq!(byok["cost"]["totalFromProvider"], true);

        raw.as_object_mut()
            .unwrap()
            .remove("completion_tokens_details");
        raw.as_object_mut().unwrap().remove("cost_details");
        let estimated = usage(entry, &raw).unwrap();
        assert!(estimated.get("imageOutput").is_none());
        assert_eq!(estimated["reasoning"], 0);
        assert_eq!(estimated["cost"]["totalFromProvider"], false);
        assert_eq!(estimated["cost"]["total"], 0.00016);
    }

    #[test]
    fn openrouter_image_usage_keeps_reported_cache_counts() {
        let config = json!({"relay":{"baseUrl":"https://relay.example/v1", "models":[{
            "type":"image", "id":"fixture", "api":"openrouter-images"
        }]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        for (
            prompt,
            cached,
            written,
            expected_input,
            expected_read,
            expected_write,
            expected_total,
        ) in [
            (100, 30, 10, 70, 20, 10, 110),
            (100, 120, 0, 0, 120, 0, 130),
            (100, 30, 120, 0, 0, 120, 130),
        ] {
            let result = usage(
                entry,
                &json!({"prompt_tokens":prompt, "completion_tokens":10,
                "prompt_tokens_details":{"cached_tokens":cached, "cache_write_tokens":written}}),
            )
            .unwrap();
            assert_eq!(result["input"], expected_input);
            assert_eq!(result["cacheRead"], expected_read);
            assert_eq!(result["cacheWrite"], expected_write);
            assert_eq!(result["totalTokens"], expected_total);
        }
    }

    #[tokio::test]
    async fn configured_workers_ai_classifiers_use_cloudflare_protocol() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let direct = json!({"success":true,"result":{"answers":{"ok":{"type":"noul","noul":0.8}},"usage":{"input_tokens":8,"output_tokens":3}}});
        let nested = json!({"success":true,"result":{"state":"Completed","result":{"answers":{"ok":{"type":"noul","noul":0.7}},"usage":{"input_tokens":4,"output_tokens":2}}}});
        for (id, body, opt_in, expected_probability, expected_error) in [
            ("@cf/cloudflare/clef-1", direct, false, Some(0.8), None),
            ("@cf/typesafe/jev", nested.clone(), false, Some(0.7), None),
            ("@cf/typesafe/jev", nested, true, Some(0.7), None),
            (
                "@cf/typesafe/jev",
                json!({"success":true,"result":{"state":"Running"}}),
                false,
                None,
                Some("did not complete"),
            ),
            (
                "@cf/typesafe/jev",
                json!({"success":false,"errors":[{"message":"private provider detail"}]}),
                false,
                None,
                Some("request failed"),
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let (end, length) = loop {
                    let mut chunk = [0; 2048];
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(pos) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let end = pos + 4;
                        let headers = std::str::from_utf8(&request[..end]).unwrap();
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap();
                        break (end, length);
                    }
                };
                while request.len() < end + length {
                    let mut chunk = [0; 2048];
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    request.extend_from_slice(&chunk[..read]);
                }
                let body = body.to_string();
                stream.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                request
            });
            let compat = if opt_in {
                json!({"sendImageOptInHeader":true})
            } else {
                json!({})
            };
            let config = json!({"cloudflare-workers-ai":{"baseUrl":format!("http://{address}/ai"),"apiKey":"test-key","models":[{
                "type":"classifier","id":id,"api":"cloudflare-workers-ai-system-one", "input":["text","image"],
                "compat":compat, "cost":{"input":1.0,"output":2.0}
            }]}});
            let profiles =
                super::super::model_profiles::Profiles::parse(&json!({"providers":config}))
                    .unwrap();
            let entry = profiles
                .operations()
                .0
                .iter()
                .find(|entry| entry.provider == "cloudflare-workers-ai" && entry.model.id == id)
                .unwrap();
            assert_eq!(entry.endpoint.path(), "/ai/run");
            assert_eq!(
                entry.descriptor()["api"],
                "cloudflare-workers-ai-system-one"
            );
            let context = json!({"state":{"text":"test"}, "questions":{"ok":{"type":"bool", "instructions":"decide", "criteria":{"true":"yes", "false":"no"}}},
                "images":[{"type":"image", "mimeType":"image/png", "data":"aGVsbG8="}]});
            let operation = Operations::with_client(
                Cli::parse_from(["pi"]),
                reqwest::Client::builder().no_proxy().build().unwrap(),
            );
            let mut data = json!({});
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                operation.perform(entry, &context, &Keys::parse(&json!({})), &mut data),
            )
            .await
            .unwrap();
            if let Some(message) = expected_error {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(message), "{error}");
                assert!(!error.contains("private provider detail"));
            } else {
                result.unwrap();
                assert_eq!(
                    data["answers"]["ok"]["probability"],
                    expected_probability.unwrap()
                );
                assert!(data["usage"]["totalTokens"].as_u64().unwrap() > 0);
            }
            let request = server.await.unwrap();
            let end = request
                .windows(4)
                .position(|part| part == b"\r\n\r\n")
                .unwrap()
                + 4;
            let headers = std::str::from_utf8(&request[..end])
                .unwrap()
                .to_ascii_lowercase();
            assert!(headers.starts_with("post /ai/run "));
            assert!(headers.contains("authorization: bearer test-key"));
            assert_eq!(
                headers.contains("typesafe-danger-zone-images: true"),
                opt_in
            );
            let request: Value = serde_json::from_slice(&request[end..]).unwrap();
            assert_eq!(request["model"], id);
            assert_eq!(request["input"]["questions"]["ok"]["type"], "noul");
            if id.starts_with("@cf/cloudflare/clef") {
                assert!(
                    request["input"]["images"][0]
                        .as_str()
                        .unwrap()
                        .starts_with("data:image/png;base64,")
                );
            } else {
                assert!(request["input"]["assets"]["<image-1>"].is_object());
                assert_eq!(request["input"]["state"][0], "<image-1>");
            }
        }
    }

    #[test]
    fn workers_ai_classifier_credentials_remain_endpoint_bound() {
        let config = json!({"cloudflare-workers-ai":{
            "baseUrl":"http://127.0.0.1:1111/ai", "apiKey":"provider-secret", "models":[{
                "type":"classifier", "id":"fixture", "api":"cloudflare-workers-ai-system-one", "baseUrl":"http://127.0.0.1:2222/ai"
            }]
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "cloudflare-workers-ai" && entry.model.id == "fixture")
            .unwrap();
        assert!(entry.api_key.is_none());
        let keys = Keys::parse(
            &json!({"cloudflare-workers-ai":{"type":"api_key", "key":"saved-secret", "endpoint":"http://127.0.0.1:1111/ai"}}),
        );
        assert!(
            entry
                .credential_with_env(&keys, |_| Some("ambient-secret".into()))
                .is_none()
        );
    }

    #[tokio::test]
    async fn workers_ai_model_endpoint_override_does_not_receive_provider_headers() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for overridden in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let (end, length) = loop {
                    let mut chunk = [0; 2048];
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(pos) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let end = pos + 4;
                        let headers = std::str::from_utf8(&request[..end]).unwrap();
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap();
                        break (end, length);
                    }
                };
                while request.len() < end + length {
                    let mut chunk = [0; 2048];
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    request.extend_from_slice(&chunk[..read]);
                }
                let body =
                    r#"{"success":true,"result":{"answers":{"ok":{"type":"noul","noul":0.8}}}}"#;
                stream.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                request
            });
            let provider_base = format!("http://{address}/provider");
            let model_base = if overridden {
                format!("http://{address}/model")
            } else {
                format!("{provider_base}/")
            };
            let config = json!({"cloudflare-workers-ai":{
                "baseUrl":provider_base, "apiKey":"provider-key",
                "headers":{"X-Provider-Secret":"provider-value", "Authorization":"Bearer provider-secret", "x-shared":"provider"},
                "models":[{"type":"classifier", "id":"fixture", "api":"cloudflare-workers-ai-system-one", "baseUrl":model_base,
                    "headers":{"X-Model-Secret":"model-value", "X-Shared":"model"}}]
            }});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| {
                    entry.provider == "cloudflare-workers-ai" && entry.model.id == "fixture"
                })
                .unwrap();
            let keys = Keys::parse(
                &json!({"cloudflare-workers-ai":{"type":"api_key", "key":"destination-key", "endpoint":entry.endpoint.as_str()}}),
            );
            let context = json!({"state":{"text":"test"}, "questions":{"ok":{"type":"bool", "instructions":"decide", "criteria":{"true":"yes", "false":"no"}}}});
            let operation = Operations::with_client(
                Cli::parse_from(["pi"]),
                reqwest::Client::builder().no_proxy().build().unwrap(),
            );
            tokio::time::timeout(
                Duration::from_secs(10),
                operation.perform(entry, &context, &keys, &mut json!({})),
            )
            .await
            .unwrap()
            .unwrap();
            let request = tokio::time::timeout(Duration::from_secs(10), server)
                .await
                .unwrap()
                .unwrap();
            let end = request
                .windows(4)
                .position(|part| part == b"\r\n\r\n")
                .unwrap()
                + 4;
            let headers = std::str::from_utf8(&request[..end])
                .unwrap()
                .to_ascii_lowercase();
            assert!(headers.contains("x-model-secret: model-value"));
            assert!(headers.contains("x-shared: model"));
            assert!(!headers.contains("x-shared: provider"));
            assert_eq!(
                headers.contains("x-provider-secret: provider-value"),
                !overridden
            );
            if overridden {
                assert!(headers.contains("authorization: bearer destination-key"));
                assert!(!headers.contains("provider-secret"));
                assert!(!headers.contains("provider-key"));
            } else {
                assert!(headers.contains("authorization: bearer provider-secret"));
            }
        }
    }

    #[tokio::test]
    async fn operation_provider_headers_never_cross_model_endpoints() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn fixture(listener: tokio::net::TcpListener, response: &'static str) -> String {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let (end, length) = loop {
                let mut chunk = [0; 2048];
                let count = stream.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                request.extend_from_slice(&chunk[..count]);
                if let Some(pos) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                    let end = pos + 4;
                    let headers = std::str::from_utf8(&request[..end]).unwrap();
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end, length);
                }
            };
            while request.len() < end + length {
                let mut chunk = [0; 2048];
                let count = stream.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                request.extend_from_slice(&chunk[..count]);
            }
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).as_bytes()).await.unwrap();
            std::str::from_utf8(&request[..end])
                .unwrap()
                .to_ascii_lowercase()
        }

        for (kind, api, route, response, context) in [
            (
                "image",
                "openrouter-images",
                "chat/completions",
                r#"{"choices":[]}"#,
                json!({"input":[{"type":"text","text":"draw"}]}),
            ),
            (
                "classifier",
                "typesafe-system-one",
                "systemone",
                r#"{"answers":{"ok":{"type":"noul","noul":0.8}}}"#,
                json!({"state":{"text":"test"},"questions":{"ok":{"type":"bool","instructions":"decide","criteria":{"true":"yes","false":"no"}}}}),
            ),
        ] {
            let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let alternate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let primary_base = format!("http://{}/v1", primary.local_addr().unwrap());
            let alternate_base = format!("http://{}/v1", alternate.local_addr().unwrap());
            let primary_server = tokio::spawn(fixture(primary, response));
            let alternate_server = tokio::spawn(fixture(alternate, response));
            let config = json!({"relay":{"baseUrl":primary_base, "apiKey":"provider-key", "headers":{"Authorization":"Bearer provider-secret", "X-Provider-Secret":"secret-value", "X-Shared":"provider-value"}, "models":[
                {"type":kind,"id":"primary","api":api,"baseUrl":format!("{primary_base}/"),"input":["text"]},
                {"type":kind,"id":"alternate","api":api,"baseUrl":alternate_base,"input":["text"],"headers":{"X-Model-Secret":"model-value","X-Shared":"model-value"}}
            ]}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let operation = Operations::with_client(
                Cli::parse_from(["pi"]),
                reqwest::Client::builder().no_proxy().build().unwrap(),
            );
            for id in ["primary", "alternate"] {
                let entry = catalogue
                    .0
                    .iter()
                    .find(|entry| entry.provider == "relay" && entry.model.id == id)
                    .unwrap();
                assert!(entry.endpoint.path().ends_with(route));
                let keys = if id == "alternate" {
                    Keys::parse(
                        &json!({"relay":{"type":"api_key","key":"destination-key","endpoint":entry.endpoint.as_str()}}),
                    )
                } else {
                    Keys::parse(&json!({}))
                };
                let mut data = json!({"output":[]});
                tokio::time::timeout(
                    Duration::from_secs(10),
                    operation.perform(entry, &context, &keys, &mut data),
                )
                .await
                .unwrap()
                .unwrap();
            }
            let primary = tokio::time::timeout(Duration::from_secs(5), primary_server)
                .await
                .unwrap()
                .unwrap();
            let alternate = tokio::time::timeout(Duration::from_secs(5), alternate_server)
                .await
                .unwrap()
                .unwrap();
            assert!(primary.contains("authorization: bearer provider-secret"));
            assert!(primary.contains("x-provider-secret: secret-value"));
            assert!(primary.contains("x-shared: provider-value"));
            assert!(alternate.contains("authorization: bearer destination-key"));
            assert!(alternate.contains("x-model-secret: model-value"));
            assert!(alternate.contains("x-shared: model-value"));
            assert!(!alternate.contains("provider-secret"));
            assert!(!alternate.contains("secret-value"));
            assert!(!alternate.contains("provider-value"));
            assert!(!alternate.contains("provider-key"));
        }
    }

    #[test]
    fn operation_provider_headers_are_scoped_for_every_api() {
        let config = json!({"relay":{"baseUrl":"https://provider.example/ai", "headers":{"X-Provider":"value"}, "models":[
            {"type":"classifier", "id":"workers", "api":"cloudflare-workers-ai-system-one", "baseUrl":"https://other.example/ai", "headers":{"X-Model":"kept"}},
            {"type":"classifier", "id":"system", "api":"typesafe-system-one", "baseUrl":"https://other.example/ai"}
        ]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let workers = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay" && entry.model.id == "workers")
            .unwrap();
        assert!(!workers.model.headers.contains_key("x-provider"));
        assert_eq!(workers.model.headers["x-model"], "kept");
        let system = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay" && entry.model.id == "system")
            .unwrap();
        assert!(!system.model.headers.contains_key("x-provider"));
    }
    #[test]
    fn workers_ai_classifier_honors_image_format_override() {
        let config = json!({"relay": {"baseUrl":"http://127.0.0.1:1234/ai", "models":[{
            "type":"classifier", "id":"@cf/typesafe/jev", "api":"cloudflare-workers-ai-system-one", "input":["text","image"],
            "compat":{"imageInput":"state-image-urls"}
        }]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        let context = json!({"state":{"text":"test"}, "questions":{"ok":{"type":"bool", "instructions":"test", "criteria":{"true":"yes", "false":"no"}}},
            "images":[{"type":"image","mimeType":"image/png","data":"aGVsbG8="}]});
        let (body, opt_in) = classifier_payload(entry, &context).unwrap();
        assert_eq!(body["input"]["state"][0]["type"], "image_url");
        assert!(!opt_in);
        let mut without_image = context;
        without_image["images"] = json!([]);
        let (body, opt_in) = classifier_payload(entry, &without_image).unwrap();
        assert_eq!(body["input"]["state"], json!({"text":"test"}));
        assert!(!opt_in);
    }

    #[tokio::test]
    async fn nix_openrouter_classifier_is_available_to_the_native_sdk() {
        use clap::Parser;
        use pi_rs::{Classifier, ClassifierAnswer, ClassifierRequest, ClassifierStopReason};

        let id = "~perplexity/pplx-decider-latest:free";
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        for alias in [id, "~perplexity/pplx-decider-flash-latest:free"] {
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == "openrouter" && entry.model.id == alias)
                .unwrap();
            assert!(entry.is_official());
            assert_eq!(
                entry.endpoint.as_str(),
                "https://openrouter.ai/api/v1/systemone"
            );
            assert_eq!(entry.descriptor()["contextWindow"], 262_144);
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(capture_system_one_request(listener));
        let config = json!({"providers":{"openrouter":{"baseUrl":base,"apiKey":"fixture-key"}}});
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&config).unwrap();
        let operation =
            Operations::with_client(args, reqwest::Client::builder().no_proxy().build().unwrap());
        let request = ClassifierRequest {
            provider: "openrouter".into(),
            model: id.into(),
            context: serde_json::from_value(json!({
                "state":{"text":"fixture"},
                "questions":{"ok":{"type":"bool","instructions":"decide","criteria":{"true":"yes","false":"no"}}},
                "images":[{"mimeType":"image/png","data":"aGVsbG8="}]
            })).unwrap(),
            options: Default::default(),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            operation.classify(&request, &Default::default()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.model, id);
        assert_eq!(result.api.as_deref(), Some("typesafe-system-one"));
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_eq!(
            result.answers["ok"],
            ClassifierAnswer::Bool { probability: 0.8 }
        );

        let request = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        let (headers, body) = std::str::from_utf8(&request)
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap();
        assert!(headers.starts_with("POST /v1/systemone "));
        assert!(
            !headers
                .to_ascii_lowercase()
                .contains("typesafe-danger-zone-images:")
        );
        let body: Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["model"], id);
        assert_eq!(
            body["state"][0]["image_url"]["url"],
            "data:image/png;base64,aGVsbG8="
        );
        assert!(body.get("assets").is_none());
    }

    #[test]
    fn pinned_openrouter_catalogue_routes_images_and_includes_image_rates() {
        let catalogue = Catalogue::parse(&Map::new()).unwrap();
        for (provider, kind, expected) in [
            ("openrouter", Kind::Classifier, 46),
            ("openrouter", Kind::Image, 73),
        ] {
            let entries = catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == provider && entry.api.kind() == kind);
            assert_eq!(entries.count(), expected);
        }
        for (provider, id, api) in [
            (
                "openrouter",
                "google/gemini-decision-1",
                "typesafe-system-one",
            ),
            (
                "openrouter",
                "openai/gpt-image-2.6-sunburst",
                "openrouter-image-generation",
            ),
            (
                "openrouter",
                "google/gemini-2.5-flash-image",
                "openrouter-images",
            ),
            (
                "vercel-ai-gateway",
                "liquid/d1.2-ultra",
                "typesafe-system-one",
            ),
        ] {
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == id)
                .expect("model from Pi's catalog");
            assert_eq!(entry.descriptor()["api"], api);
            assert!(entry.is_official());
        }
        let image = catalogue
            .0
            .iter()
            .find(|entry| {
                entry.provider == "openrouter" && entry.model.id == "google/gemini-2.5-flash-image"
            })
            .unwrap();
        assert_eq!(image.model.cost.image_output, Some(30.0));
        assert!(
            !catalogue
                .0
                .iter()
                .any(|entry| entry.provider == "openrouter"
                    && matches!(
                        entry.model.id.as_str(),
                        "inception/mercury-decide"
                            | "x-ai/grok-imagine-image-quality"
                            | "openai/gpt-image-1"
                    ))
        );
    }

    #[test]
    fn operation_overrides_follow_model_type_after_definitions() {
        let config = json!({"providers":{"fixture":{
            "api":"openai-completions",
            "baseUrl":"https://fixture.example/v1",
            "apiKey":"provider-key",
            "headers":{"X-Provider":"provider-secret","X-Shared":"provider"},
            "models":[
                {"id":"shared","name":"Chat definition"},
                {"type":"image","id":"shared","api":"openrouter-images",
                 "headers":{"x-shared":"model","x-image":"image-secret"},
                 "cost":{"input":1,"output":2,"tiers":[{"inputTokensAbove":100,"input":3}]}},
                {"type":"classifier","id":"shared","api":"typesafe-system-one",
                 "baseUrl":"https://classifier.example/v2",
                 "compat":{"imageInput":"assets","sendImageOptInHeader":true},
                 "headers":{"x-shared":"model","x-classifier":"classifier-secret"}}
            ],
            "modelOverrides":{"shared":{"name":"Chat override","headers":{"X-Chat":"chat-secret"}}},
            "imageModelOverrides":{
                "shared":{"name":"Image override","input":["image"],"output":["image","text"],
                          "headers":{"X-Shared":"image-override"}, "contextWindow":5,
                          "cost":{"input":0,"tiers":[]}},
                "missing":{"name":"Does not create a model"}
            },
            "classifierModelOverrides":{"shared":{
                "name":"Classifier override","input":["text","image"],"contextWindow":2048,
                "compat":{"sendImageOptInHeader":false},"output":["image"],
                "headers":{"X-Shared":"classifier-override"},
                "api":"pi-decision","baseUrl":"https://ignored.example"
            }}
        }}});
        let profiles = super::super::model_profiles::Profiles::parse(&config).unwrap();
        let provider = profiles.provider("fixture").unwrap();
        assert_eq!(
            profiles.model(&provider, "shared").unwrap().name.as_deref(),
            Some("Chat override")
        );
        let chat_headers = profiles
            .header_settings(&provider, profiles.endpoint(&provider), Some("shared"))
            .static_headers(&provider, None)
            .unwrap();
        assert_eq!(chat_headers["x-chat"], "chat-secret");
        for header in ["x-image", "x-classifier"] {
            assert!(!chat_headers.contains_key(header));
        }

        let entries: Vec<_> = profiles
            .operations()
            .0
            .iter()
            .filter(|entry| entry.provider == "fixture")
            .collect();
        assert_eq!(entries.len(), 2);
        let image = entries
            .iter()
            .find(|entry| entry.api.kind() == Kind::Image)
            .unwrap();
        let classifier = entries
            .iter()
            .find(|entry| entry.api.kind() == Kind::Classifier)
            .unwrap();
        let image_meta = image.descriptor();
        assert_eq!(image_meta["name"], "Image override");
        assert_eq!(image_meta["input"], json!(["image"]));
        assert_eq!(image_meta["output"], json!(["image", "text"]));
        assert!(image_meta.get("contextWindow").is_none());
        assert_eq!(image.model.cost.input, 0.0);
        assert_eq!(image.model.cost.output, 2.0);
        assert!(image.model.cost.tiers.is_empty());
        assert_eq!(
            image.endpoint.as_str(),
            "https://fixture.example/v1/chat/completions"
        );
        assert_eq!(image.api_key.as_deref(), Some("provider-key"));

        let classifier_meta = classifier.descriptor();
        assert_eq!(classifier_meta["name"], "Classifier override");
        assert_eq!(classifier_meta["input"], json!(["text", "image"]));
        assert_eq!(classifier_meta["contextWindow"], 2048);
        assert_eq!(
            classifier_meta["compat"],
            json!({
                "imageInput":"assets","sendImageOptInHeader":false
            })
        );
        assert!(classifier_meta.get("output").is_none());
        assert_eq!(
            classifier.endpoint.as_str(),
            "https://classifier.example/v2/systemone"
        );
        assert!(classifier.api_key.is_none());

        let image_headers = image.configured_headers(&image.endpoint);
        assert_eq!(image_headers["x-shared"], "image-override");
        assert_eq!(image_headers["x-image"], "image-secret");
        assert_eq!(image_headers["x-provider"], "provider-secret");
        let classifier_headers = classifier.configured_headers(&classifier.endpoint);
        assert_eq!(classifier_headers["x-shared"], "classifier-override");
        assert_eq!(classifier_headers["x-classifier"], "classifier-secret");
        for name in ["x-image", "x-provider", "x-chat"] {
            assert!(!classifier_headers.contains_key(name));
        }
        for name in ["x-classifier", "x-chat"] {
            assert!(!image_headers.contains_key(name));
        }
        assert!(image_meta.get("headers").is_none());
        assert!(classifier_meta.get("headers").is_none());
    }

    #[test]
    fn operation_overrides_merge_bundled_prices_and_nested_limits() {
        let config = json!({
            "openai":{"classifierModelOverrides":{"gpt-6-luna":{"cost":{"input":0,"output":0.5}}}},
            "openrouter":{"imageModelOverrides":{"black-forest-labs/flux-3-image":{
                "cost":{"imageOutput":2},
                "inputLimits":{"maxRequestBytes":12345,"images":{"resize":{"maxWidth":1000.0}}}
            }}},
            "cloudflare-workers-ai":{"classifierModelOverrides":{"@cf/cloudflare/clef":{
                "inputLimits":{"images":{"maxPerRequest":10000}},
                "compat":{"sendImageOptInHeader":false}
            }}}
        });
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let model = |provider: &str, id: &str| {
            catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == id)
                .unwrap()
        };
        let decision = model("openai", "gpt-6-luna");
        let cost = &decision.model.cost;
        assert_eq!(cost.input, 0.0);
        assert_eq!(cost.output, 0.5);
        assert_eq!(cost.cache_read, 0.1);
        assert_eq!(cost.cache_write, 0.1);
        assert_eq!(cost.tiers[0].input_tokens_above, 272_000);
        assert!(matches!(decision.api, Api::OpenAiDecisions));

        let image = model("openrouter", "black-forest-labs/flux-3-image").descriptor();
        assert_eq!(image["cost"]["imageOutput"], 2.0);
        assert_eq!(
            image["inputLimits"],
            json!({
                "maxRequestBytes":12345,
                "images":{"resize":{"maxWidth":1000,"maxHeight":2000,"maxBytes":4718592,"jpegQuality":80}}
            })
        );
        let worker = model("cloudflare-workers-ai", "@cf/cloudflare/clef").descriptor();
        assert_eq!(worker["inputLimits"]["images"]["maxPerRequest"], 4);
        assert_eq!(
            worker["compat"],
            json!({"imageInput":"images","sendImageOptInHeader":false})
        );
    }

    #[test]
    fn operation_definitions_replace_only_the_same_type_and_id() {
        let config = json!({"openrouter":{
            "apiKey":"ambiguous-key",
            "headers":{"X-Provider":"ambiguous-header"},
            "models":[
                {"type":"image","id":"black-forest-labs/flux-3-image","name":"Replacement"},
                {"type":"classifier","id":"black-forest-labs/flux-3-image",
                 "api":"pi-decision","baseUrl":"https://first.example/v1",
                 "headers":{"X-First":"discarded"}},
                {"type":"classifier","id":"black-forest-labs/flux-3-image",
                 "baseUrl":"https://last.example/v1"},
                {"type":"classifier","id":"black-forest-labs/flux-3-image",
                 "headers":{"X-Last":"retained"}}
            ],
            "classifierModelOverrides":{"black-forest-labs/flux-3-image":{"name":"Last classifier"}}
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entries: Vec<_> = catalogue
            .0
            .iter()
            .filter(|entry| {
                entry.provider == "openrouter" && entry.model.id == "black-forest-labs/flux-3-image"
            })
            .collect();
        assert_eq!(entries.len(), 2);
        let image = entries
            .iter()
            .find(|entry| entry.api.kind() == Kind::Image)
            .unwrap();
        assert!(matches!(image.api, Api::OpenRouterImageGeneration));
        assert_eq!(
            image.endpoint.as_str(),
            "https://openrouter.ai/api/v1/images"
        );
        assert_eq!(image.descriptor()["name"], "Replacement");
        assert!(image.api_key.is_none());
        assert!(!image.configured_headers(&image.endpoint).contains_key("x-provider"));
        let classifier = entries
            .iter()
            .find(|entry| entry.api.kind() == Kind::Classifier)
            .unwrap();
        assert!(matches!(classifier.api, Api::PiDecision));
        assert_eq!(
            classifier.endpoint.as_str(),
            "https://last.example/v1/decision"
        );
        assert_eq!(classifier.descriptor()["name"], "Last classifier");
        let headers = classifier.configured_headers(&classifier.endpoint);
        assert_eq!(headers["x-last"], "retained");
        assert!(!headers.contains_key("x-first"));
        assert!(!headers.contains_key("x-provider"));
        assert!(classifier.api_key.is_none());
    }

    #[test]
    fn bundled_replacements_preserve_credentials_on_the_single_configured_route() {
        let relay_base = "https://relay.example/v1";
        for (id, bundled_api, default_api, other_default, explicit_api) in [
            (
                "black-forest-labs/flux-3-image",
                Api::OpenRouterImageGeneration,
                Api::PiDecision,
                Api::PiImage,
                Api::PiClassifier,
            ),
            (
                "~liquid/d1-latest",
                Api::SystemOne,
                Api::PiImage,
                Api::PiDecision,
                Api::OpenRouterImages,
            ),
        ] {
            let bundled_kind = bundled_api.kind();
            let relay_kind = default_api.kind();
            for (provider_api, provider_base, relay_api) in [
                (None, None, default_api),
                (Some(default_api), None, default_api),
                (Some(other_default), None, default_api),
                (Some(default_api), Some(relay_base), explicit_api),
            ] {
                let config = json!({"openrouter":{
                    "api":provider_api,
                    "baseUrl":provider_base,
                    "apiKey":"fixture-key",
                    "headers":{"X-Provider":"fixture-header"},
                    "models":[
                        {"type":bundled_kind,"id":id,"name":"Earlier bundled label"},
                        {"type":relay_kind,"id":id,"api":relay_api,"baseUrl":relay_base},
                        {"type":bundled_kind,"id":id,"name":"Bundled label"},
                        {"type":relay_kind,"id":id,"name":"Relay label"}
                    ]
                }});
                let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
                let entry = |kind| {
                    catalogue
                        .0
                        .iter()
                        .find(|entry| {
                            entry.provider == "openrouter"
                                && entry.model.id == id
                                && entry.api.kind() == kind
                        })
                        .unwrap()
                };

                let bundled = entry(bundled_kind);
                assert_eq!(bundled.descriptor()["name"], "Bundled label");
                assert_eq!(bundled.descriptor()["api"], json!(bundled_api));
                assert_eq!(
                    bundled.endpoint.as_str(),
                    format!("https://openrouter.ai/api/v1/{}", bundled_api.route())
                );
                assert!(bundled.api_key.is_none());
                assert!(
                    !bundled
                        .configured_headers(&bundled.endpoint)
                        .contains_key("x-provider")
                );

                let relay = entry(relay_kind);
                assert_eq!(relay.descriptor()["name"], "Relay label");
                assert_eq!(relay.descriptor()["api"], json!(relay_api));
                assert_eq!(
                    relay.endpoint.as_str(),
                    format!("{relay_base}/{}", relay_api.route())
                );
                assert_eq!(relay.api_key.as_deref(), Some("fixture-key"));
                assert_eq!(
                    relay.configured_headers(&relay.endpoint)["x-provider"],
                    "fixture-header"
                );
            }
        }
    }

    #[test]
    fn replacing_a_bundled_operation_keeps_its_api_unless_the_model_specifies_one() {
        for (id, bundled_api, provider_api) in [
            (
                "black-forest-labs/flux-3-image",
                Api::OpenRouterImageGeneration,
                Api::PiImage,
            ),
            ("~liquid/d1-latest", Api::SystemOne, Api::PiDecision),
        ] {
            let configured_base = "https://model.example/v2";
            for (model_api, model_base, expected_base) in [
                (None, None, "https://openrouter.ai/api/v1"),
                (None, Some(configured_base), configured_base),
                (Some(provider_api), Some(configured_base), configured_base),
            ] {
                let kind = bundled_api.kind();
                let config = json!({"openrouter":{
                    "api":provider_api,
                    "baseUrl":"https://provider.example/v1",
                    "apiKey":"fixture-key",
                    "headers":{"X-Provider":"fixture-header"},
                    "models":[{"type":kind,"id":id,"api":model_api,"baseUrl":model_base}]
                }});
                let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
                let entry = catalogue
                    .0
                    .iter()
                    .find(|entry| {
                        entry.provider == "openrouter"
                            && entry.model.id == id
                            && entry.api.kind() == kind
                    })
                    .unwrap();
                let expected_api = model_api.unwrap_or(bundled_api);
                assert_eq!(entry.descriptor()["api"], json!(expected_api));
                assert_eq!(
                    entry.endpoint.as_str(),
                    format!("{expected_base}/{}", expected_api.route())
                );
                assert!(entry.api_key.is_none());
                assert!(
                    !entry
                        .configured_headers(&entry.endpoint)
                        .contains_key("x-provider")
                );
            }
        }
    }

    #[test]
    fn bundled_replacement_headers_require_a_configured_route() {
        let relay = "https://relay.invalid/v1";
        let official = "https://openrouter.ai/api/v1";
        for (id, bundled_api, provider_api) in [
            (
                "black-forest-labs/flux-3-image",
                Api::OpenRouterImageGeneration,
                Api::PiImage,
            ),
            ("~liquid/d1-latest", Api::SystemOne, Api::PiDecision),
        ] {
            for (provider_base, model_base) in [
                (None, None),
                (Some(relay), None),
                (Some(relay), Some("https://model.invalid/v2")),
            ] {
                let kind = bundled_api.kind();
                let config = json!({"openrouter": {
                    "api": provider_api,
                    "baseUrl": provider_base,
                    "apiKey": "fixture-key",
                    "headers": {"X-Provider": "fixture-provider"},
                    "models": [
                        {"type": kind, "id": id, "baseUrl": model_base,
                         "headers": {"X-Model": "fixture-model"}},
                        {"type": kind, "id": "fixture-relay", "baseUrl": relay}
                    ]
                }});
                let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
                let lookup = |id| {
                    catalogue
                        .0
                        .iter()
                        .find(|entry| entry.provider == "openrouter" && entry.model.id == id)
                        .unwrap()
                };

                let replacement = lookup(id);
                assert_eq!(replacement.descriptor()["api"], json!(bundled_api));
                let base = model_base.or(provider_base).unwrap_or(official);
                assert_eq!(
                    replacement.endpoint.as_str(),
                    format!("{base}/{}", bundled_api.route())
                );
                let headers = replacement.configured_headers(&replacement.endpoint);
                assert_eq!(
                    headers.get("x-model").map(String::as_str),
                    (base != official).then_some("fixture-model")
                );
                assert_eq!(
                    headers.get("x-provider").map(String::as_str),
                    (Some(base) == provider_base).then_some("fixture-provider")
                );
                assert_eq!(
                    replacement.api_key.as_deref(),
                    (Some(base) == provider_base).then_some("fixture-key")
                );

                let sibling = lookup("fixture-relay");
                assert_eq!(
                    sibling.endpoint.as_str(),
                    format!("{relay}/{}", provider_api.route())
                );
                assert_eq!(sibling.api_key.as_deref(), Some("fixture-key"));
                let headers = sibling.configured_headers(&sibling.endpoint);
                assert_eq!(headers["x-provider"], "fixture-provider");
                assert!(!headers.contains_key("x-model"));
            }
        }
    }

    #[test]
    fn inherited_bundled_api_binds_provider_auth_to_an_unambiguous_model_url() {
        let relay = "https://relay.invalid/v1";
        let with_slash = format!("{relay}/");
        for (id, bundled_api, provider_api) in [
            (
                "black-forest-labs/flux-3-image",
                Api::OpenRouterImageGeneration,
                Api::PiImage,
            ),
            ("~liquid/d1-latest", Api::SystemOne, Api::PiDecision),
        ] {
            let kind = bundled_api.kind();
            let complete = format!("{relay}/{}", bundled_api.route());
            let query = format!("{complete}?profile=other");
            for (earlier_base, last_base, earlier_api, unambiguous) in [
                (relay, relay, None, true),
                (with_slash.as_str(), relay, None, true),
                (with_slash.as_str(), relay, Some(provider_api), false),
                (complete.as_str(), relay, None, true),
                (relay, complete.as_str(), None, true),
                ("https://earlier.invalid/v1", relay, None, false),
                ("https://relay.invalid/v2", relay, None, false),
                (query.as_str(), relay, None, false),
                (relay, complete.as_str(), Some(provider_api), false),
            ] {
                let last_api = earlier_api.map(|_| bundled_api);
                let config = json!({"openrouter": {
                    "api": provider_api,
                    "apiKey": "fixture-key",
                    "headers": {"X-Provider": "fixture-provider"},
                    "models": [
                        {"type": kind, "id": id, "api": earlier_api, "baseUrl": earlier_base},
                        {"type": kind, "id": id, "api": last_api, "baseUrl": last_base},
                        {"type": kind, "id": id, "headers": {"X-Model": "fixture-model"}}
                    ]
                }});
                let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
                let replacement = catalogue
                    .0
                    .iter()
                    .find(|entry| entry.provider == "openrouter" && entry.model.id == id)
                    .unwrap();
                assert_eq!(replacement.descriptor()["api"], json!(bundled_api));
                assert_eq!(replacement.endpoint.as_str(), complete);
                assert_eq!(
                    replacement.api_key.as_deref(),
                    unambiguous.then_some("fixture-key")
                );
                let headers = replacement.configured_headers(&replacement.endpoint);
                assert_eq!(
                    headers.get("x-provider").map(String::as_str),
                    unambiguous.then_some("fixture-provider")
                );
                assert_eq!(headers["x-model"], "fixture-model");

                let different_route = Url::parse(&format!("{relay}/other")).unwrap();
                assert!(replacement.configured_headers(&different_route).is_empty());
            }
        }
    }

    #[test]
    fn equivalent_model_urls_keep_credentials_scoped_to_the_provider_and_kind() {
        let id = "black-forest-labs/flux-3-image";
        let relay = "https://relay.invalid/v1";
        let complete = "https://relay.invalid/v1/images";
        for (last_image_base, mixed_kinds, provider_base, inherits_auth) in [
            (complete, false, None, true),
            (complete, true, None, false),
            (relay, true, None, true),
            (complete, true, Some(relay), true),
        ] {
            let mut models = vec![
                json!({"type": "image", "id": id, "baseUrl": relay}),
                json!({"type": "image", "id": id, "baseUrl": last_image_base}),
            ];
            if mixed_kinds {
                models.push(json!({
                    "type": "classifier", "id": id, "api": "pi-decision", "baseUrl": relay
                }));
            }
            let config = json!({
                "openrouter": {
                    "api": "pi-image",
                    "baseUrl": provider_base,
                    "apiKey": "fixture-key",
                    "headers": {"X-Provider": "fixture-provider"},
                    "models": models
                },
                "fixture": {
                    "api": "pi-image",
                    "models": [
                        {"type": "image", "id": id, "api": "openrouter-image-generation",
                         "baseUrl": complete}
                    ]
                }
            });
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let lookup = |provider, kind| {
                catalogue
                    .0
                    .iter()
                    .find(|entry| {
                        entry.provider == provider
                            && entry.model.id == id
                            && entry.api.kind() == kind
                    })
                    .unwrap()
            };
            let image = lookup("openrouter", Kind::Image);
            assert_eq!(image.endpoint.as_str(), complete);
            assert_eq!(
                image.api_key.as_deref(),
                inherits_auth.then_some("fixture-key")
            );
            assert_eq!(
                image
                    .configured_headers(&image.endpoint)
                    .get("x-provider")
                    .map(String::as_str),
                inherits_auth.then_some("fixture-provider")
            );

            let other = lookup("fixture", Kind::Image);
            assert_eq!(other.endpoint, image.endpoint);
            assert!(other.api_key.is_none());
            assert!(other.configured_headers(&other.endpoint).is_empty());

            if mixed_kinds {
                let classifier = lookup("openrouter", Kind::Classifier);
                assert_eq!(classifier.endpoint.as_str(), format!("{relay}/decision"));
                assert_eq!(
                    classifier.api_key.as_deref(),
                    inherits_auth.then_some("fixture-key")
                );
                assert_eq!(
                    classifier
                        .configured_headers(&classifier.endpoint)
                        .get("x-provider")
                        .map(String::as_str),
                    inherits_auth.then_some("fixture-provider")
                );
            }
        }
    }

    #[test]
    fn cloudflare_template_and_literal_account_do_not_share_inferred_credentials() {
        let id = "@cf/cloudflare/clef";
        let config = json!({"cloudflare-workers-ai": {
            "api": "pi-decision",
            "apiKey": "fixture-key",
            "headers": {"X-Provider": "fixture-provider"},
            "models": [
                {"type": "classifier", "id": id,
                 "baseUrl": "https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai"},
                {"type": "classifier", "id": id, "baseUrl": CLOUDFLARE_TEMPLATE}
            ]
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let classifier = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "cloudflare-workers-ai" && entry.model.id == id)
            .unwrap();
        assert_eq!(
            classifier.endpoint.as_str(),
            format!("{CLOUDFLARE_TEMPLATE}/run")
        );
        assert!(!classifier.cloudflare_default);
        assert!(classifier.api_key.is_none());
        assert!(
            classifier
                .configured_headers(&classifier.endpoint)
                .is_empty()
        );
    }

    #[tokio::test]
    async fn replacing_an_operation_definition_keeps_credentials_on_its_inherited_route() {
        use clap::Parser;

        let operation = Operations::with_client(Cli::parse_from(["pi"]), reqwest::Client::new());
        let settings = super::super::config::Settings::default();
        for (provider, api, kind) in [
            ("fixture-relay", "pi-decision", "classifier"),
            ("fixture-relay", "pi-image", "image"),
            ("fixture-relay", "typesafe-system-one", "classifier"),
            (
                "cloudflare-workers-ai",
                "cloudflare-workers-ai-system-one",
                "classifier",
            ),
        ] {
            let config = json!({(provider):{
                "apiKey":"fixture-key",
                "headers":{"X-Provider":"fixture-provider"},
                "models":[
                    {"type":kind,"id":"fixture","api":api,
                     "baseUrl":"http://127.0.0.1:1/v1","headers":{"X-Old":"old"}},
                    {"type":kind,"id":"fixture","name":"Replacement","headers":{"X-New":"new"}}
                ]
            }});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == "fixture")
                .unwrap();
            let (endpoint, headers) = operation
                .request_target(entry, &Keys::default(), &settings)
                .await
                .unwrap();
            assert_eq!(endpoint.path(), format!("/v1/{}", entry.api.route()));
            assert_eq!(endpoint.port(), Some(1));
            assert_eq!(entry.descriptor()["name"], "Replacement");
            assert_eq!(headers["authorization"], "Bearer fixture-key");
            assert_eq!(headers["x-provider"], "fixture-provider");
            assert_eq!(headers["x-new"], "new");
            assert!(!headers.contains_key("x-old"));
        }
    }

    #[test]
    fn replacing_a_decision_definition_keeps_ambiguous_credentials_unbound() {
        let config = json!({"relay":{
            "api":"pi-decision",
            "apiKey":"ambiguous-key",
            "headers":{"X-Private":"ambiguous-header"},
            "models":[
                {"type":"classifier","id":"judge","baseUrl":"https://first.example/v1"},
                {"type":"classifier","id":"judge","baseUrl":"https://last.example/v1"},
                {"type":"classifier","id":"judge","name":"Replacement"}
            ]
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay" && entry.model.id == "judge")
            .unwrap();
        assert_eq!(entry.endpoint.as_str(), "https://last.example/v1/decision");
        assert!(entry.api_key.is_none());
        assert!(entry.configured_headers(&entry.endpoint).is_empty());
    }

    #[tokio::test]
    async fn available_classifiers_at_the_same_endpoint_respect_provider_key_inheritance() {
        let initial = json!({
            "type": "classifier", "id": "judge", "api": "pi-classifier",
            "baseUrl": "https://relay.invalid/v1/"
        });
        let replacement = json!({
            "type": "classifier", "id": "judge", "api": "pi-decision",
            "baseUrl": "https://relay.invalid/v1"
        });
        let sibling = json!({
            "type": "classifier", "id": "other", "api": "pi-decision",
            "baseUrl": "https://relay.invalid/v1"
        });
        let keys = Keys::default();
        for (models, first_id) in [
            ([&initial, &replacement, &sibling], "judge"),
            ([&sibling, &initial, &replacement], "other"),
        ] {
            let config = json!({"relay": {
                "api": "pi-decision",
                "apiKey": "fixture-key",
                "models": models
            }});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let all = catalogue
                .list(Kind::Classifier, Some("relay"), None, false, &keys)
                .await;
            assert_eq!(all.len(), 2);
            assert_eq!(all[0]["id"], first_id);

            let available = catalogue
                .list(Kind::Classifier, Some("relay"), None, true, &keys)
                .await;
            assert_eq!(available.len(), 1, "first model: {first_id}");
            assert_eq!(available[0]["id"], "other");
        }
    }

    #[test]
    fn decision_profile_override_headers_stay_on_declared_routes() {
        let config = json!({"openai":{
            "api":"pi-decision",
            "baseUrl":"https://decision.example/v2",
            "apiKey":"decision-key",
            "headers":{"X-Private":"provider-secret"},
            "models":[{"type":"classifier","id":"judge"}],
            "classifierModelOverrides":{
                "judge":{"headers":{"X-Private":"override-secret"}},
                "gpt-6-luna":{"name":"Bundled Decision","headers":{"X-Private":"isolated-secret"}}
            }
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let lookup = |id: &str| {
            catalogue
                .0
                .iter()
                .find(|entry| entry.provider == "openai" && entry.model.id == id)
                .unwrap()
        };
        let custom = lookup("judge");
        assert!(matches!(custom.api, Api::PiDecision));
        assert_eq!(
            custom.endpoint.as_str(),
            "https://decision.example/v2/decision"
        );
        assert_eq!(custom.api_key.as_deref(), Some("decision-key"));
        assert_eq!(
            custom.configured_headers(&custom.endpoint)["x-private"],
            "override-secret"
        );
        let other = Url::parse("https://other.example/v2/decision").unwrap();
        assert!(custom.configured_headers(&other).is_empty());
        let bundled = lookup("gpt-6-luna");
        assert_eq!(bundled.descriptor()["name"], "Bundled Decision");
        assert_eq!(
            bundled.endpoint.as_str(),
            "https://api.openai.com/v1/decisions"
        );
        assert!(bundled.api_key.is_none());
        assert!(
            !bundled
                .configured_headers(&bundled.endpoint)
                .contains_key("x-private")
        );
    }

    #[test]
    fn copilot_subscriber_routing_keeps_bundled_client_headers() {
        let config = json!({"github-copilot":{
            "headers":{"X-Private":"provider-secret"},
            "classifierModelOverrides":{"microsoft-decision-1":{
                "headers":{"X-Override":"model-secret","User-Agent":"user-agent-override"}
            }}
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| {
                entry.provider == "github-copilot" && entry.model.id == "microsoft-decision-1"
            })
            .unwrap();
        let configured = entry.configured_headers(&entry.endpoint);
        assert_eq!(configured["x-private"], "provider-secret");
        assert_eq!(configured["x-override"], "model-secret");
        assert_eq!(configured["user-agent"], "user-agent-override");
        let subscriber = Url::parse("https://api.business.githubcopilot.com/v1/systemone").unwrap();
        let bundled = entry.configured_headers(&subscriber);
        assert_eq!(bundled["user-agent"], "GitHubCopilotChat/0.35.0");
        assert!(!bundled.contains_key("x-private"));
        assert!(!bundled.contains_key("x-override"));
    }

    #[test]
    fn radius_discovery_applies_only_typed_metadata() {
        let config = json!({"radius":{
            "classifierModelOverrides":{"shared":{
                "name":"Judge override","contextWindow":16384,"cost":{"input":2},
                "headers":{"X-Private":"classifier-secret"}
            }},
            "imageModelOverrides":{"shared":{
                "name":"Image override","output":["image","text"],"cost":{"imageOutput":3},
                "headers":{"X-Private":"image-secret"}
            }}
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let base = Url::parse("https://radius.example/relay/v1").unwrap();
        let catalog = radius_catalog::Catalog {
            endpoint: base.clone(),
            base,
            models: vec![],
            classifiers: vec![radius_catalog::Classifier {
                id: "shared".into(),
                name: "Judge".into(),
                input: vec!["text".into()],
                context_window: 8192,
                cost: Cost {
                    output: 4.0,
                    ..Cost::default()
                },
            }],
            images: vec![radius_catalog::ImageModel {
                id: "shared".into(),
                name: "Image".into(),
                input: vec!["text".into()],
                output: vec!["image".into()],
                cost: Cost::default(),
            }],
        };
        let classifiers = catalogue.radius_entries(&catalog, Kind::Classifier);
        let images = catalogue.radius_entries(&catalog, Kind::Image);
        let classifier = &classifiers[0];
        assert_eq!(classifier.descriptor()["name"], "Judge override");
        assert_eq!(classifier.model.context_window, Some(16384));
        assert_eq!(classifier.model.cost.input, 2.0);
        assert_eq!(classifier.model.cost.output, 4.0);
        assert_eq!(classifier.endpoint.path(), "/relay/v1/decision");
        let image = &images[0];
        assert_eq!(image.descriptor()["name"], "Image override");
        assert_eq!(image.descriptor()["output"], json!(["image", "text"]));
        assert_eq!(image.model.cost.image_output, Some(3.0));
        assert_eq!(image.endpoint.path(), "/relay/v1/image");
        for entry in [classifier, image] {
            assert!(entry.configured_headers(&entry.endpoint).is_empty());
            assert!(entry.api_key.is_none());
        }
    }

    #[test]
    fn invalid_operation_overrides_are_reported_without_values() {
        for invalid in [
            json!({"imageModelOverrides":[]}),
            json!({"imageModelOverrides":{"fixture":{"output":["text"]}}}),
            json!({"classifierModelOverrides":{"fixture":{"contextWindow":0}}}),
            json!({"classifierModelOverrides":{"fixture":{"cost":{"input":-1}}}}),
            json!({"classifierModelOverrides":{"fixture":{"inputLimits":{"images":{"resize":{"jpegQuality":101}}}}}}),
            json!({"classifierModelOverrides":{"fixture":{"headers":{"Host":"private-value"}}}}),
        ] {
            let config = json!({"fixture":invalid});
            assert!(matches!(Catalogue::parse(config.as_object().unwrap()),
                Err(Error::Config(message)) if message.contains("fixture") && !message.contains("private-value")
            ));
        }
    }

    #[test]
    fn operation_catalogue_exposes_image_limits_and_classifier_compatibility() {
        let catalog = Catalogue::parse(&Map::new()).unwrap();
        let images: Vec<_> = catalog
            .0
            .iter()
            .filter(|entry| entry.provider == "openrouter" && entry.api.kind() == Kind::Image)
            .collect();
        assert_eq!(
            images
                .iter()
                .filter(|entry| entry.descriptor().get("inputLimits").is_some())
                .count(),
            69
        );
        let flux = images
            .iter()
            .find(|entry| entry.model.id == "black-forest-labs/flux-3-image")
            .unwrap()
            .descriptor();
        assert_eq!(
            flux["inputLimits"]["images"]["resize"],
            json!({"maxWidth":2000,"maxHeight":2000,"maxBytes":4718592,"jpegQuality":80})
        );
        assert!(flux.get("headers").is_none());
        assert!(flux.get("baseUrl").is_none());
        let recraft = images
            .iter()
            .find(|entry| entry.model.id == "recraft/recraft-v4.1-flash")
            .unwrap()
            .descriptor();
        assert!(recraft.get("inputLimits").is_none());
        let classifier = catalog
            .0
            .iter()
            .find(|entry| entry.provider == "openrouter" && entry.model.id == "~liquid/d1-latest")
            .unwrap()
            .descriptor();
        assert_eq!(
            classifier["compat"],
            json!({"imageInput":"state-image-urls","sendImageOptInHeader":false})
        );
        let configured = json!({"relay":{"baseUrl":"http://127.0.0.1:1/v1","models":[{"type":"image","id":"custom","api":"openrouter-images","headers":{"x-secret":"hidden"},"inputLimits":{"images":{"maxPerRequest":2}}}]}});
        let custom = Catalogue::parse(configured.as_object().unwrap()).unwrap();
        let value = custom
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap()
            .descriptor();
        assert_eq!(value["inputLimits"]["images"]["maxPerRequest"], 2);
        assert!(value.get("headers").is_none());
        assert!(value.get("baseUrl").is_none());
    }

    #[test]
    fn classifier_rejects_non_object_state_before_request() {
        let config = json!({"relay":{"baseUrl":"http://127.0.0.1:1234", "models":[{
            "type":"classifier", "id":"fixture", "api":"typesafe-system-one"
        }]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        let questions = json!({"ok":{"type":"bool","instructions":"test","criteria":{"true":"yes","false":"no"}}});
        for state in [json!(null), json!([]), json!("text"), json!(42)] {
            let error = classifier_payload(entry, &json!({"state":state,"questions":questions}))
                .unwrap_err();
            assert!(error.to_string().contains("state must be an object"));
        }
        assert!(classifier_payload(entry, &json!({"state":{},"questions":questions})).is_ok());
    }

    #[tokio::test]
    async fn classifier_retries_transient_http_failures_with_server_controls() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (api, responses, expected_success, expected_error) in [
            (
                Api::OpenAiDecisions,
                vec![(504, "x-should-retry: true\r\nretry-after-ms: 0\r\n")],
                false,
                "OpenAI Decisions error (504)",
            ),
            (
                Api::OpenAiDecisions,
                vec![(503, "retry-after-ms: 0\r\n"), (200, "")],
                true,
                "",
            ),
            (
                Api::SystemOne,
                vec![(429, "retry-after-ms: 0\r\n"), (200, "")],
                true,
                "",
            ),
            (
                Api::SystemOne,
                vec![
                    (400, "x-should-retry: true\r\nretry-after-ms: 0\r\n"),
                    (200, ""),
                ],
                true,
                "",
            ),
            (
                Api::SystemOne,
                vec![(503, "x-should-retry: false\r\n")],
                false,
                "HTTP 503",
            ),
            (Api::SystemOne, vec![(400, "")], false, "HTTP 400"),
            (
                Api::SystemOne,
                vec![(400, "x-should-retry: true\r\nx-should-retry: false\r\n")],
                false,
                "HTTP 400",
            ),
            (
                Api::SystemOne,
                vec![
                    (
                        503,
                        "x-should-retry: false\r\nx-should-retry: true\r\nretry-after-ms: 0\r\n",
                    ),
                    (200, ""),
                ],
                true,
                "",
            ),
            (
                Api::SystemOne,
                vec![(601, "retry-after-ms: 0\r\n"), (200, "")],
                true,
                "",
            ),
            (
                Api::SystemOne,
                vec![
                    (429, "retry-after-ms: 0\r\n"),
                    (429, "retry-after-ms: 0\r\n"),
                    (429, "retry-after-ms: 0\r\n"),
                ],
                false,
                "HTTP 429",
            ),
            (
                Api::SystemOne,
                vec![(429, "retry-after-ms: 60001\r\n")],
                false,
                "over 60 seconds",
            ),
            (
                Api::SystemOne,
                vec![(429, "retry-after: Mon Nov  6 08:51:00 2095\r\n")],
                false,
                "over 60 seconds",
            ),
            (
                Api::OpenRouterImages,
                vec![(429, "retry-after-ms: 0\r\n")],
                false,
                "HTTP 429",
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let mut requests = Vec::new();
                for (status, headers) in responses {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    let (end, length) = loop {
                        let mut chunk = [0u8; 1024];
                        let read = stream.read(&mut chunk).await.unwrap();
                        assert_ne!(read, 0);
                        request.extend_from_slice(&chunk[..read]);
                        if let Some(position) =
                            request.windows(4).position(|part| part == b"\r\n\r\n")
                        {
                            let end = position + 4;
                            let header = std::str::from_utf8(&request[..end]).unwrap();
                            let length = header
                                .lines()
                                .find_map(|line| {
                                    let (name, value) = line.split_once(':')?;
                                    name.eq_ignore_ascii_case("content-length")
                                        .then(|| value.trim().parse::<usize>().unwrap())
                                })
                                .unwrap();
                            break (end, length);
                        }
                    };
                    while request.len() < end + length {
                        let mut chunk = [0u8; 1024];
                        let read = stream.read(&mut chunk).await.unwrap();
                        assert_ne!(read, 0);
                        request.extend_from_slice(&chunk[..read]);
                    }
                    requests.push(request[end..end + length].to_vec());
                    stream.write_all(format!("HTTP/1.1 {status} Fixture\r\n{headers}content-length: 0\r\nconnection: close\r\n\r\n").as_bytes()).await.unwrap();
                }
                requests
            });
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let request = client
                .post(format!("http://{address}/test"))
                .header("authorization", "Bearer fixture")
                .body("fixture-body")
                .build()
                .unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                send_model_request(&client, request, api, true),
            )
            .await
            .unwrap();
            assert_eq!(result.is_ok(), expected_success);
            if let Err(error) = result {
                assert!(error.to_string().contains(expected_error), "{error}");
            }
            let requests = tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap();
            assert!(requests.iter().all(|request| request == b"fixture-body"));
        }
    }

    #[test]
    fn classifier_retry_delays_honor_server_limit_and_dates() {
        let now = chrono::DateTime::parse_from_rfc2822("Wed, 21 Oct 2015 07:28:00 GMT")
            .unwrap()
            .to_utc();
        let mut headers = HeaderMap::new();
        assert!(
            (Duration::from_millis(375)..=Duration::from_millis(500))
                .contains(&classifier_retry_delay(&headers, 0, now).unwrap())
        );
        assert!(
            (Duration::from_millis(750)..=Duration::from_secs(1))
                .contains(&classifier_retry_delay(&headers, 1, now).unwrap())
        );
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:05 GMT"),
        );
        assert_eq!(
            classifier_retry_delay(&headers, 0, now).unwrap(),
            Duration::from_secs(5)
        );
        headers.insert("retry-after-ms", HeaderValue::from_static("12.5"));
        assert_eq!(
            classifier_retry_delay(&headers, 0, now).unwrap(),
            Duration::from_micros(12500)
        );
        headers.insert("retry-after-ms", HeaderValue::from_static("60001"));
        assert!(classifier_retry_delay(&headers, 0, now).is_err());
        headers.insert("retry-after-ms", HeaderValue::from_static("60001ms"));
        assert!(classifier_retry_delay(&headers, 0, now).is_err());
        headers.insert("retry-after-ms", HeaderValue::from_static(" 12.5ms"));
        assert_eq!(
            classifier_retry_delay(&headers, 0, now).unwrap(),
            Duration::from_micros(12500)
        );
        headers.remove("retry-after-ms");
        headers.insert("retry-after", HeaderValue::from_static("1.5, 1.5"));
        assert_eq!(
            classifier_retry_delay(&headers, 0, now).unwrap(),
            Duration::from_millis(1500)
        );
        headers.insert("retry-after", HeaderValue::from_static("61"));
        assert!(classifier_retry_delay(&headers, 0, now).is_err());
        for value in ["1e308", "-1e308"] {
            headers.insert("retry-after", HeaderValue::from_static(value));
            assert!(
                (Duration::from_millis(375)..=Duration::from_millis(500))
                    .contains(&classifier_retry_delay(&headers, 0, now).unwrap())
            );
        }
        assert_eq!(retry_number("1e+seconds"), Some(1.0));
        assert_eq!(retry_number(".25e2 seconds"), Some(25.0));
        assert_eq!(retry_number("Wed, 21 Oct 2015 07:28:05 GMT"), None);
        let old_now = chrono::DateTime::parse_from_rfc2822("Sun, 06 Nov 1994 08:49:32 GMT")
            .unwrap()
            .to_utc();
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Sunday, 06-Nov-94 08:49:37 GMT"),
        );
        assert_eq!(
            classifier_retry_delay(&headers, 0, old_now).unwrap(),
            Duration::from_secs(5)
        );
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Sunday, 06-Nov-94 08:51:00 GMT"),
        );
        assert!(classifier_retry_delay(&headers, 0, old_now).is_err());
        for zone in ["GMT", "UTC"] {
            headers.insert(
                "retry-after",
                HeaderValue::from_str(&format!("Mon Nov  6 08:49:37 1994 {zone}")).unwrap(),
            );
            assert_eq!(
                classifier_retry_delay(&headers, 0, old_now).unwrap(),
                Duration::from_secs(5)
            );
        }
        use chrono::TimeZone;
        let local_now = chrono::Local
            .with_ymd_and_hms(1994, 11, 6, 8, 49, 32)
            .earliest()
            .unwrap()
            .to_utc();
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Sun Nov  6 08:49:37 1994"),
        );
        assert_eq!(
            classifier_retry_delay(&headers, 0, local_now).unwrap(),
            Duration::from_secs(5)
        );
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Sun Nov  6 08:51:00 1994"),
        );
        assert!(classifier_retry_delay(&headers, 0, local_now).is_err());
        assert_eq!(
            classifier_retry_date("Sunday, 06-Nov-50 08:49:37 GMT")
                .unwrap()
                .to_rfc3339(),
            "1950-11-06T08:49:37+00:00"
        );
        assert_eq!(
            classifier_retry_date("Sunday, 06-Nov-49 08:49:37 GMT")
                .unwrap()
                .to_rfc3339(),
            "2049-11-06T08:49:37+00:00"
        );
    }

    #[cfg(unix)]
    #[test]
    fn classifier_retry_asctime_follows_local_clock_changes() {
        const CHILD: &str = "PI_RS_CLASSIFIER_RETRY_CLOCK_FIXTURE";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "operation_models::tests::classifier_retry_asctime_follows_local_clock_changes",
                ])
                .env(CHILD, "1")
                .env("TZ", "America/New_York")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        for (header, expected) in [
            ("Sun Mar 10 02:00:05 2024", "2024-03-10T07:00:05+00:00"),
            ("Sun Nov  3 01:00:05 2024", "2024-11-03T05:00:05+00:00"),
        ] {
            assert_eq!(
                classifier_retry_date(header).unwrap().to_rfc3339(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn cancellation_interrupts_classifier_retry_wait() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sent, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                let mut chunk = [0u8; 1024];
                let read = stream.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&chunk[..read]);
            }
            stream.write_all(b"HTTP/1.1 429 Fixture\r\nretry-after-ms: 5000\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
            sent.send(()).unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(250), listener.accept())
                    .await
                    .is_err()
            );
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = client
            .post(format!("http://{address}/test"))
            .body("")
            .build()
            .unwrap();
        let cancellation = pi_rs::CancellationToken::new();
        let operation = tokio::spawn({
            let cancellation = cancellation.clone();
            async move {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => true,
                    _ = send_model_request(&client, request, Api::SystemOne, true) => false,
                }
            }
        });
        received.await.unwrap();
        cancellation.cancel();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), operation)
                .await
                .unwrap()
                .unwrap()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn classifier_retries_timeouts_before_headers_and_during_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (body_stall, cancel) in [(false, false), (true, false), (false, true), (true, true)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (ready, received) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut first, _) = listener.accept().await.unwrap();
                let mut bytes = [0u8; 2048];
                assert_ne!(first.read(&mut bytes).await.unwrap(), 0);
                if body_stall {
                    first
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 12\r\n\r\n{")
                        .await
                        .unwrap();
                }
                ready.send(()).unwrap();
                if cancel {
                    assert!(
                        tokio::time::timeout(Duration::from_millis(1500), listener.accept())
                            .await
                            .is_err(),
                        "cancelled request was retried"
                    );
                } else {
                    let (mut second, _) =
                        tokio::time::timeout(Duration::from_secs(5), listener.accept())
                            .await
                            .expect("timeout was not retried")
                            .unwrap();
                    assert_ne!(second.read(&mut bytes).await.unwrap(), 0);
                    second
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                        )
                        .await
                        .unwrap();
                }
                drop(first);
            });
            let client = reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_millis(500))
                .build()
                .unwrap();
            let request = client
                .post(format!("http://{address}/test"))
                .body("fixture")
                .build()
                .unwrap();
            let cancellation = pi_rs::CancellationToken::new();
            let operation = tokio::spawn({
                let cancellation = cancellation.clone();
                async move {
                    tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => None,
                        result = send_model_request(&client, request, Api::SystemOne, true) => Some(result),
                    }
                }
            });
            received.await.unwrap();
            if cancel {
                cancellation.cancel();
            }
            let result = tokio::time::timeout(Duration::from_secs(5), operation)
                .await
                .unwrap()
                .unwrap();
            if cancel {
                assert!(result.is_none());
            } else {
                assert_eq!(result.unwrap().unwrap(), b"ok");
            }
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn classifier_image_header_defaults_are_independent_of_wire_format() {
        use clap::Parser;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (
            provider,
            mode,
            override_header,
            with_image,
            expected,
            provider_header,
            model_header,
            expected_custom,
        ) in [
            (
                "typesafe",
                "state-image-urls",
                None,
                true,
                Some("true"),
                None,
                None,
                None,
            ),
            ("openrouter", "assets", None, true, None, None, None, None),
            (
                "openrouter",
                "assets",
                Some(true),
                true,
                Some("true"),
                None,
                None,
                None,
            ),
            (
                "typesafe",
                "images",
                Some(false),
                true,
                None,
                None,
                None,
                None,
            ),
            (
                "typesafe",
                "state-image-urls",
                None,
                false,
                None,
                None,
                None,
                None,
            ),
            (
                "openrouter",
                "assets",
                Some(true),
                false,
                None,
                None,
                None,
                None,
            ),
            (
                "typesafe",
                "assets",
                None,
                true,
                Some("true"),
                Some(("TypeSafe-Danger-Zone-Images", "false")),
                Some(("typesafe-danger-zone-images", "false")),
                None,
            ),
            (
                "typesafe",
                "assets",
                Some(false),
                true,
                Some("false"),
                Some(("typesafe-danger-zone-images", "false")),
                None,
                None,
            ),
            (
                "typesafe",
                "assets",
                None,
                false,
                Some("false"),
                None,
                Some(("TypeSafe-Danger-Zone-Images", "false")),
                None,
            ),
            (
                "typesafe",
                "assets",
                None,
                true,
                Some("true"),
                Some(("x-fixture", "provider")),
                Some(("X-Fixture", "model")),
                Some("model"),
            ),
            (
                "typesafe",
                "assets",
                None,
                true,
                Some("true"),
                Some(("X-Fixture", "provider")),
                Some(("x-fixture", "model")),
                Some("model"),
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let (header_end, content_length) = loop {
                    let mut chunk = [0u8; 2048];
                    let count = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(count, 0);
                    request.extend_from_slice(&chunk[..count]);
                    if let Some(pos) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let end = pos + 4;
                        let headers = std::str::from_utf8(&request[..end]).unwrap();
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap();
                        break (end, length);
                    }
                };
                while request.len() < header_end + content_length {
                    let mut chunk = [0u8; 2048];
                    let count = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(count, 0);
                    request.extend_from_slice(&chunk[..count]);
                }
                let response = b"{\"answers\":{\"ok\":{\"type\":\"noul\",\"noul\":0.6}}}";
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).as_bytes()).await.unwrap();
                stream.write_all(response).await.unwrap();
                request
            });
            let mut compat = json!({"imageInput":mode});
            if let Some(value) = override_header {
                compat["sendImageOptInHeader"] = json!(value);
            }
            let provider_headers: BTreeMap<_, _> = provider_header.into_iter().collect();
            let model_headers: BTreeMap<_, _> = model_header.into_iter().collect();
            let config = json!({provider:{"baseUrl":format!("http://{address}/v1"), "apiKey":"test-key", "headers":provider_headers, "models":[{
                "type":"classifier", "id":"parity-fixture", "api":"typesafe-system-one", "input":["text","image"], "compat":compat, "headers":model_headers
            }]}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider && entry.model.id == "parity-fixture")
                .unwrap();
            let context = json!({"state":{"text":"test"}, "questions":{"ok":{"type":"bool", "instructions":"decide", "criteria":{"true":"yes", "false":"no"}}},
                "images":if with_image { json!([{"type":"image", "mimeType":"image/png", "data":"aGVsbG8="}]) } else { json!([]) }});
            let operation = Operations::with_client(
                Cli::parse_from(["pi"]),
                reqwest::Client::builder().no_proxy().build().unwrap(),
            );
            let mut data = json!({});
            tokio::time::timeout(
                Duration::from_secs(10),
                operation.perform(entry, &context, &Keys::parse(&json!({})), &mut data),
            )
            .await
            .unwrap()
            .unwrap();
            let request = tokio::time::timeout(Duration::from_secs(10), server)
                .await
                .unwrap()
                .unwrap();
            let end = request
                .windows(4)
                .position(|part| part == b"\r\n\r\n")
                .unwrap()
                + 4;
            let headers = std::str::from_utf8(&request[..end]).unwrap();
            let header_values = |wanted: &str| {
                headers
                    .lines()
                    .filter_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case(wanted).then(|| value.trim())
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                header_values("typesafe-danger-zone-images"),
                expected.into_iter().collect::<Vec<_>>(),
                "{provider} {mode} {override_header:?}"
            );
            assert_eq!(
                header_values("x-fixture"),
                expected_custom.into_iter().collect::<Vec<_>>()
            );
            let body: Value = serde_json::from_slice(&request[end..]).unwrap();
            assert_eq!(body["questions"]["ok"]["type"], "noul");
            if with_image {
                match mode {
                    "assets" => assert!(body["assets"]["<image-1>"].is_object()),
                    "state-image-urls" => assert_eq!(body["state"][0]["type"], "image_url"),
                    "images" => assert!(
                        body["images"][0]
                            .as_str()
                            .unwrap()
                            .starts_with("data:image/png;base64,")
                    ),
                    _ => unreachable!(),
                }
            }
            assert_eq!(data["answers"]["ok"]["probability"], 0.6);
        }
    }

    #[test]
    fn classifier_header_default_detects_openrouter_host_independently() {
        let config = json!({"relay":{"baseUrl":"https://eu.openrouter.ai/api/v1", "models":[{
            "type":"classifier", "id":"fixture", "api":"typesafe-system-one", "input":["text","image"], "compat":{"imageInput":"assets"}
        }]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "relay")
            .unwrap();
        let context = json!({"state":{"text":"test"}, "questions":{"ok":{"type":"bool","instructions":"test","criteria":{"true":"yes","false":"no"}}}, "images":[{"type":"image","mimeType":"image/png","data":"aGVsbG8="}]});
        let (body, opt_in) = classifier_payload(entry, &context).unwrap();
        assert!(body["assets"]["<image-1>"].is_object());
        assert!(!opt_in);
    }

    #[tokio::test]
    async fn operation_credentials_prefer_stored_then_configured_then_environment() {
        for (provider, variable) in [
            ("typesafe", "TYPESAFE_API_KEY"),
            ("openrouter", "OPENROUTER_API_KEY"),
        ] {
            let config = json!({provider: {"apiKey":"configured-key"}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entry = catalogue
                .0
                .iter()
                .find(|entry| entry.provider == provider)
                .unwrap();
            let env = |name: &str| (name == variable).then(|| "environment-key".to_owned());
            let empty = Keys::parse(&json!({}));
            assert_eq!(
                entry
                    .credential_with_env(&empty, env)
                    .and_then(|key| key.literal().map(str::to_owned))
                    .as_deref(),
                Some("configured-key")
            );
            let saved = Keys::parse(&json!({provider: {"type":"api_key", "key":"stored-key"}}));
            assert_eq!(
                entry
                    .credential_with_env(&saved, env)
                    .and_then(|key| key.literal().map(str::to_owned))
                    .as_deref(),
                Some("stored-key")
            );
            let mut no_config = entry.clone();
            no_config.api_key = None;
            assert_eq!(
                no_config
                    .credential_with_env(&empty, env)
                    .and_then(|key| key.literal().map(str::to_owned))
                    .as_deref(),
                Some("environment-key")
            );
            no_config.endpoint = Url::parse("https://proxy.example/v1/systemone").unwrap();
            assert!(no_config.credential_with_env(&empty, env).is_none());
            let mut invalid = entry.clone();
            invalid.api_key = Some("${PI_RS_MISSING_OPERATION_KEY_TEST_8E43B}".into());
            assert!(
                invalid
                    .credential_with_env(&empty, env)
                    .unwrap()
                    .resolve()
                    .await
                    .is_err()
            );
            invalid.api_key = Some(String::new());
            assert!(
                invalid
                    .credential_with_env(&empty, env)
                    .unwrap()
                    .resolve()
                    .await
                    .is_err()
            );
            for key in ["", "${PI_RS_MISSING_OPERATION_KEY_TEST_8E43B}"] {
                let saved = Keys::parse(&json!({provider: {"type":"api_key", "key":key}}));
                assert!(
                    entry
                        .credential_with_env(&saved, env)
                        .unwrap()
                        .resolve()
                        .await
                        .is_err()
                );
            }
        }
    }

    #[tokio::test]
    async fn missing_stored_key_falls_back_and_stored_env_resolves_headers() {
        let catalogue = Catalogue::parse(json!({}).as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "typesafe")
            .unwrap();
        let keys = Keys::parse(
            &json!({"typesafe":{"type":"api_key", "env":{"HEADER_SECRET":"local-header"}}}),
        );
        let env = |name: &str| (name == "TYPESAFE_API_KEY").then(|| "environment-key".to_owned());
        assert_eq!(
            entry
                .credential_with_env(&keys, env)
                .unwrap()
                .resolve()
                .await
                .unwrap(),
            "environment-key"
        );
        let stored_env =
            keys.operation_environment("typesafe", entry.endpoint.as_str(), entry.is_official());
        assert_eq!(
            resolve_header("$HEADER_SECRET", stored_env)
                .await
                .as_deref(),
            Some("local-header")
        );
        assert!(
            keys.operation_environment("typesafe", "https://other.example/v1/systemone", false)
                .is_none()
        );
        let invalid = Keys::parse(
            &json!({"typesafe":{"type":"api_key", "key":"$PI_RS_MISSING_KEY_TEST_3F64"}}),
        );
        assert!(
            entry
                .credential_with_env(&invalid, env)
                .unwrap()
                .resolve()
                .await
                .is_err()
        );
    }

    #[test]
    fn operation_endpoints_normalize_complete_route_trailing_slashes() {
        let (_, plain) = endpoints("https://proxy.example/v1/systemone", "systemone").unwrap();
        let (_, slash) = endpoints("https://proxy.example/v1/systemone/", "systemone").unwrap();
        assert_eq!(plain, slash);
        let config = json!({"relay":{"apiKey":"secret", "models":[
            {"type":"classifier", "id":"one", "api":"typesafe-system-one", "baseUrl":"https://proxy.example/v1/systemone/"},
            {"type":"classifier", "id":"two", "api":"typesafe-system-one", "baseUrl":"https://proxy.example/v1/systemone"}
        ]}});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        for entry in catalogue.0.iter().filter(|entry| entry.provider == "relay") {
            assert_eq!(entry.endpoint, plain);
            assert_eq!(entry.api_key.as_deref(), Some("secret"));
        }
    }

    #[tokio::test]
    async fn operation_uses_slash_terminated_saved_endpoint_before_configured_key() {
        let config = json!({"proxy":{
            "baseUrl":"https://proxy.example/v1", "apiKey":"configured-key",
            "models":[{"type":"classifier", "id":"classifier", "api":"typesafe-system-one"}]
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let entry = catalogue
            .0
            .iter()
            .find(|entry| entry.provider == "proxy")
            .unwrap();
        let keys = Keys::parse(&json!({"proxy":{
            "type":"api_key", "key":"stored-key", "endpoint":"https://proxy.example/v1/systemone/",
            "env":{"HEADER":"saved-header"}
        }}));
        assert_eq!(
            entry.credential(&keys).unwrap().resolve().await.unwrap(),
            "stored-key"
        );
        let env = keys.operation_environment("proxy", entry.endpoint.as_str(), entry.is_official());
        assert_eq!(
            resolve_header("$HEADER", env).await.as_deref(),
            Some("saved-header")
        );
    }

    #[tokio::test]
    async fn slash_terminated_official_saved_bases_keep_key_precedence() {
        for (provider, base, variable) in [
            ("typesafe", "https://api.typesafe.ai/v1", "TYPESAFE_API_KEY"),
            (
                "openrouter",
                "https://openrouter.ai/api/v1",
                "OPENROUTER_API_KEY",
            ),
        ] {
            let config = json!({provider:{"apiKey":"configured-key"}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entries: Vec<_> = catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == provider && entry.is_official())
                .collect();
            assert!(!entries.is_empty());
            let env = |name: &str| (name == variable).then(|| "ambient-key".to_owned());
            for saved_base in [base.to_owned(), format!("{base}/")] {
                let keys = Keys::parse(
                    &json!({provider:{"type":"api_key", "key":"stored-key", "endpoint":saved_base, "env":{"HEADER":"stored-header"}}}),
                );
                for entry in &entries {
                    assert_eq!(
                        entry
                            .credential_with_env(&keys, env)
                            .unwrap()
                            .resolve()
                            .await
                            .unwrap(),
                        "stored-key"
                    );
                    let header_env =
                        keys.operation_environment(provider, entry.endpoint.as_str(), true);
                    assert_eq!(
                        resolve_header("$HEADER", header_env).await.as_deref(),
                        Some("stored-header")
                    );
                    assert!(
                        keys.operation_credential(
                            provider,
                            "https://other.example/v1/systemone",
                            false
                        )
                        .is_none()
                    );
                }
            }
            let other = Keys::parse(
                &json!({provider:{"type":"api_key", "key":"wrong-key", "endpoint":"https://other.example/v1/"}}),
            );
            for entry in entries {
                assert_eq!(
                    entry
                        .credential_with_env(&other, env)
                        .unwrap()
                        .resolve()
                        .await
                        .unwrap(),
                    "configured-key"
                );
                assert!(
                    other
                        .operation_environment(provider, entry.endpoint.as_str(), true)
                        .is_none()
                );
            }
        }
    }

    #[test]
    fn configured_key_is_bound_to_provider_endpoint_not_model_override() {
        for (base, override_base) in [
            ("https://api.typesafe.ai/v1", "https://proxy.example/v1"),
            ("https://proxy.example/v1", "https://api.typesafe.ai/v1"),
        ] {
            let config = json!({"typesafe": {
                "baseUrl": base, "apiKey": "provider-key",
                "models": [
                    {"type":"classifier", "id":"same", "api":"typesafe-system-one"},
                    {"type":"classifier", "id":"override", "api":"typesafe-system-one", "baseUrl":override_base}
                ]
            }});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let find = |id| {
                catalogue
                    .0
                    .iter()
                    .find(|entry| entry.provider == "typesafe" && entry.model.id == id)
                    .unwrap()
            };
            assert_eq!(find("same").api_key.as_deref(), Some("provider-key"));
            assert!(find("override").api_key.is_none());
            let keys = Keys::parse(&json!({}));
            let env = |name: &str| (name == "TYPESAFE_API_KEY").then(|| "ambient-key".to_owned());
            assert_eq!(
                find("same")
                    .credential_with_env(&keys, env)
                    .and_then(|key| key.literal().map(str::to_owned))
                    .as_deref(),
                Some("provider-key")
            );
            assert_eq!(
                find("override")
                    .credential_with_env(&keys, env)
                    .and_then(|key| key.literal().map(str::to_owned))
                    .as_deref(),
                (override_base == "https://api.typesafe.ai/v1").then_some("ambient-key")
            );
        }
    }

    #[test]
    fn configured_key_uses_unambiguous_model_base_when_provider_has_none() {
        let model = |id, base| json!({"type":"classifier", "id":id, "api":"typesafe-system-one", "baseUrl":base});
        for (models, expected) in [
            (vec![model("one", "https://proxy.example/v1")], true),
            (
                vec![
                    model("one", "https://proxy.example/v1"),
                    model("two", "https://proxy.example/v1/"),
                ],
                true,
            ),
            (
                vec![
                    model("one", "https://proxy.example/v1"),
                    model("two", "https://other.example/v1"),
                ],
                false,
            ),
        ] {
            let config = json!({"relay":{"apiKey":"provider-key", "models":models}});
            let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
            let entries: Vec<_> = catalogue
                .0
                .iter()
                .filter(|entry| entry.provider == "relay")
                .collect();
            assert!(!entries.is_empty());
            for entry in entries {
                assert_eq!(entry.api_key.as_deref(), expected.then_some("provider-key"));
            }
        }
    }

    #[test]
    fn model_operations_use_distinct_routes_for_equal_model_ids() {
        let config = json!({"proxy": {
            "baseUrl":"http://127.0.0.1:5000/v1",
            "models":[
                {"type":"classifier","api":"typesafe-system-one","id":"shared"},
                {"type":"image","api":"openrouter-images","id":"shared"},
            ]
        }});
        let catalogue = Catalogue::parse(config.as_object().unwrap()).unwrap();
        let routes: Vec<_> = catalogue
            .0
            .iter()
            .filter(|model| model.provider == "proxy")
            .map(|model| model.endpoint.path())
            .collect();
        assert_eq!(routes, ["/v1/systemone", "/v1/chat/completions"]);
        assert!(endpoints("http://example.com/v1", "systemone").is_err());
        assert!(endpoints("https://token@example.com/v1", "systemone").is_err());
    }
}
