//! User-level connection profiles for the installed provider adapters.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock};

pub(super) use pi_rs::ChatPrice;
use pi_rs::google::{
    AI_ULTRA_CONTEXT_WINDOW, AI_ULTRA_MAX_IMAGES, AI_ULTRA_MAX_REQUEST_BYTES, AI_ULTRA_MAX_TOKENS,
    AI_ULTRA_PROVIDER_ID, ai_ultra_models,
};
use pi_rs::{Error, Result};
use pi_rs::{anthropic::AnthropicFallbackModel, ollama::ChatCompatibility};
use pi_rs_coding_agent::image_profile::ImageResizeProfile;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    Provider, builtin_chat, config, model_auth::Credential, model_sampling::ModelSampling,
    providers::Adapter,
};

#[derive(Clone, Default)]
pub(super) struct Profiles {
    entries: BTreeMap<String, Profile>,
    pub(super) relay_model_override: Option<RelayModelOverride>,
    warning: Option<String>,
    revision: String,
    cloudflare_saved_account: Option<String>,
    cloudflare_gateway_route: Option<super::cloudflare_gateway::Route>,
    radius_endpoint: Option<String>,
    llama_router: Option<reqwest::Url>,
    google_ai_ultra_enabled: bool,
    google_ai_ultra_override_ignored: bool,
    extension_providers: BTreeMap<String, Arc<dyn pi_rs::ExtensionProvider>>,
    azure_api_version: Option<String>,
    azure_deployments: BTreeMap<String, String>,
    operations: super::operation_models::Catalogue,
    openrouter_catalog: Option<Arc<OpenRouterCatalog>>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct RelayModelOverride {
    pub(super) provider: String,
    pub(super) endpoint: String,
    pub(super) advertised: String,
    pub(super) saved: String,
}

#[derive(Clone)]
struct Profile {
    provider: Provider,
    name: Option<String>,
    endpoint: String,
    base_url: Option<String>,
    configured_cloudflare_base: Option<String>,
    provider_endpoints: BTreeSet<String>,
    model_credential_endpoints: Option<BTreeSet<String>>,
    api_key: Option<String>,
    headers: BTreeMap<String, String>,
    auth_header: bool,
    compat: ModelCompatibility,
    models: Vec<ConfiguredModel>,
    model_endpoints: BTreeMap<String, String>,
    overrides: BTreeMap<String, ModelMetadata>,
}

impl Profile {
    fn configured_credential_matches(&self, endpoint: &str) -> bool {
        self.model_credential_endpoints
            .as_ref()
            .unwrap_or(&self.provider_endpoints)
            .contains(endpoint)
    }

    fn scopes_provider_headers(&self) -> bool {
        self.provider.id() == "baseten" || self.model_credential_endpoints.is_some()
    }
}

#[derive(Clone, Default, PartialEq)]
pub(super) struct RequestHeaders {
    values: BTreeMap<String, String>,
    auth_header: bool,
    env: Option<serde_json::Map<String, Value>>,
}

const ANTHROPIC_AUTH_HEADERS: [HeaderName; 3] = [
    AUTHORIZATION,
    HeaderName::from_static("x-api-key"),
    HeaderName::from_static("cf-aig-authorization"),
];

impl RequestHeaders {
    #[cfg(test)]
    pub(super) fn for_test(name: &str, value: &str) -> Self {
        Self {
            values: [(name.to_owned(), value.to_owned())].into_iter().collect(),
            ..Self::default()
        }
    }

    pub fn with_environment(mut self, env: Option<&serde_json::Map<String, Value>>) -> Self {
        self.env = env.cloned();
        self
    }
    pub fn environment(&self) -> Option<&serde_json::Map<String, Value>> {
        self.env.as_ref()
    }
    pub(super) fn overrides_catalog_authorization(&self) -> bool {
        (!self.auth_header && self.values.contains_key(AUTHORIZATION.as_str()))
            || self.values.contains_key("x-api-key")
    }

    /// Check the static route headers without running a header command.
    pub(super) fn has_explicit_authorization(&self) -> bool {
        !self.auth_header
            && self.values.contains_key(AUTHORIZATION.as_str())
            && self
                .static_values(self.values.iter().filter(|(_, value)| !value.starts_with('!')))
                .is_ok_and(|headers| {
                    headers
                        .get(AUTHORIZATION)
                        .and_then(|value| std::str::from_utf8(value.as_bytes()).ok())
                        .is_some_and(|value| !value.trim().is_empty())
                })
    }

    pub fn has_command(&self) -> bool {
        self.values.values().any(|value| value.starts_with('!'))
    }

    pub fn has_dynamic_values(&self) -> bool {
        self.values
            .values()
            .any(|value| value.starts_with('!') || value.contains('$'))
    }

    pub fn static_headers(&self, provider: &Provider, token: Option<&str>) -> Result<HeaderMap> {
        self.authenticate(self.static_values(self.values.iter())?, provider, token)
    }

    fn static_values<'a>(
        &self,
        values: impl Iterator<Item = (&'a String, &'a String)>,
    ) -> Result<HeaderMap> {
        let mut headers = HeaderMap::with_capacity(self.values.len());
        for (name, value) in values {
            let value = self.static_value(name, value)?;
            Self::insert(&mut headers, name, &value)?;
        }
        Ok(headers)
    }

    fn static_value(&self, name: &str, value: &str) -> Result<String> {
        expand_value_with_env(value, self.env.as_ref())
            .ok_or_else(|| Error::Config(format!("could not resolve model header {name}")))
    }

    pub async fn resolve(&self, provider: &Provider, token: Option<&str>) -> Result<HeaderMap> {
        self.authenticate(self.resolve_values().await?, provider, token)
    }

    pub(super) async fn resolve_anthropic_auth(&self) -> Result<(HeaderMap, Option<HeaderName>)> {
        let mut headers = self.resolve_values().await?;
        for name in ANTHROPIC_AUTH_HEADERS {
            if let Some(value) = headers
                .get(&name)
                .filter(|value| !value.as_bytes().trim_ascii().is_empty())
            {
                value
                    .to_str()
                    .map_err(|_| Error::Config("invalid Anthropic authentication header".into()))?;
                return Ok((headers, Some(name)));
            }
            headers.remove(name);
        }
        Ok((headers, None))
    }

    pub(super) async fn anthropic_auth_without_refresh(
        &self,
    ) -> Result<Option<(HeaderName, Option<HeaderValue>)>> {
        for name in ANTHROPIC_AUTH_HEADERS {
            let Some(value) = self.values.get(name.as_str()) else {
                continue;
            };
            if let Some(command) = value.strip_prefix('!') {
                if !command.trim().is_empty() {
                    return Ok(Some((name, None)));
                }
                continue;
            }
            let value = self.resolve_value(name.as_str(), value).await?;
            if !value.trim().is_empty() {
                let header = sensitive_header(name.as_str(), &value)?;
                header
                    .to_str()
                    .map_err(|_| Error::Config("invalid Anthropic authentication header".into()))?;
                return Ok(Some((name, Some(header))));
            }
        }
        Ok(None)
    }

    async fn resolve_values(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::with_capacity(self.values.len());
        for (name, value) in &self.values {
            let value = self.resolve_value(name, value).await?;
            Self::insert(&mut headers, name, &value)?;
        }
        Ok(headers)
    }

    async fn resolve_value(&self, name: &str, value: &str) -> Result<String> {
        let resolved = if value.starts_with('!') {
            pi_rs_coding_agent::mcp::resolve_value(value)
                .await
                .ok()
                .filter(|value| !value.trim().is_empty())
        } else {
            return self.static_value(name, value);
        };
        resolved.ok_or_else(|| Error::Config(format!("could not resolve model header {name}")))
    }

    fn insert(headers: &mut HeaderMap, name: &str, value: &str) -> Result<()> {
        headers.insert(
            HeaderName::from_bytes(name.as_bytes()).expect("validated header name"),
            sensitive_header(name, value)?,
        );
        Ok(())
    }

    pub(super) fn authenticate(
        &self,
        mut headers: HeaderMap,
        provider: &Provider,
        token: Option<&str>,
    ) -> Result<HeaderMap> {
        if self.auth_header {
            match token {
                Some(token) => Self::insert(
                    &mut headers,
                    AUTHORIZATION.as_str(),
                    &format!("Bearer {token}"),
                )?,
                None if provider == &Provider::Radius => {
                    // The gateway adapter adds its current OAuth access token.
                    headers.remove(AUTHORIZATION);
                }
                None => {
                    return Err(Error::Config(
                        "authHeader requires a resolved API key".into(),
                    ));
                }
            }
        }
        Ok(headers)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfiguredProfile {
    name: Option<String>,
    base_url: Option<String>,
    api: Option<String>,
    api_key: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    auth_header: bool,
    #[serde(default)]
    compat: ModelCompatibility,
    #[serde(default)]
    models: Vec<ConfiguredModel>,
    #[serde(default)]
    model_overrides: BTreeMap<String, ModelMetadata>,
}

fn custom_adapter(entry: &Value) -> Option<Adapter> {
    if let Some(api) = entry.get("api").filter(|api| !api.is_null()) {
        return api.as_str().and_then(Adapter::named);
    }
    entry["models"]
        .as_array()?
        .iter()
        .filter(|model| model["type"].as_str().is_none_or(|kind| kind == "chat"))
        .find_map(|model| model["api"].as_str().and_then(Adapter::named))
}

#[derive(Clone, Deserialize)]
struct ConfiguredModel {
    id: String,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(rename = "baseUrl")]
    base_url: Option<String>,
    api: Option<String>,
    #[serde(flatten)]
    metadata: ModelMetadata,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum AffinityFormat {
    Openrouter,
    Openai,
    OpenaiNosession,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum CacheControlFormat {
    Anthropic,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum PromptCacheKeyMode {
    Auto,
    Enabled,
    Disabled,
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelCompatibility {
    #[serde(flatten)]
    chat: ChatCompatibility,
    allow_empty_signature: Option<bool>,
    supports_strict_tools: Option<bool>,
    supports_max_output_tokens: Option<bool>,
    supports_mid_convo_effort: Option<bool>,
    supports_temperature: Option<bool>,
    supports_message_threads: Option<bool>,
    allowed_fallback_models: Option<Vec<AnthropicFallbackModel>>,
    force_adaptive_thinking: Option<bool>,
    send_session_affinity_headers: Option<bool>,
    session_affinity_format: Option<AffinityFormat>,
    prompt_cache_key_mode: Option<PromptCacheKeyMode>,
    supports_long_cache_retention: Option<bool>,
    supports_reasoning_replay: Option<bool>,
    supports_explicit_prompt_cache_mode: Option<bool>,
    supports_cache_control_on_tools: Option<bool>,
    supports_eager_tool_input_streaming: Option<bool>,
    cache_control_format: Option<CacheControlFormat>,
}

impl ModelCompatibility {
    fn valid(&self) -> bool {
        self.allowed_fallback_models
            .as_deref()
            .is_none_or(AnthropicFallbackModel::valid_list)
    }

    fn overlay(self, newer: Self) -> Self {
        Self {
            chat: self.chat.overlay(newer.chat),
            allow_empty_signature: newer.allow_empty_signature.or(self.allow_empty_signature),
            supports_strict_tools: newer.supports_strict_tools.or(self.supports_strict_tools),
            supports_max_output_tokens: newer
                .supports_max_output_tokens
                .or(self.supports_max_output_tokens),
            supports_mid_convo_effort: newer
                .supports_mid_convo_effort
                .or(self.supports_mid_convo_effort),
            supports_temperature: newer.supports_temperature.or(self.supports_temperature),
            supports_message_threads: newer
                .supports_message_threads
                .or(self.supports_message_threads),
            allowed_fallback_models: newer
                .allowed_fallback_models
                .or(self.allowed_fallback_models),
            force_adaptive_thinking: newer
                .force_adaptive_thinking
                .or(self.force_adaptive_thinking),
            send_session_affinity_headers: newer
                .send_session_affinity_headers
                .or(self.send_session_affinity_headers),
            session_affinity_format: newer
                .session_affinity_format
                .or(self.session_affinity_format),
            prompt_cache_key_mode: newer.prompt_cache_key_mode.or(self.prompt_cache_key_mode),
            supports_long_cache_retention: newer
                .supports_long_cache_retention
                .or(self.supports_long_cache_retention),
            supports_reasoning_replay: newer
                .supports_reasoning_replay
                .or(self.supports_reasoning_replay),
            supports_explicit_prompt_cache_mode: newer
                .supports_explicit_prompt_cache_mode
                .or(self.supports_explicit_prompt_cache_mode),
            supports_cache_control_on_tools: newer
                .supports_cache_control_on_tools
                .or(self.supports_cache_control_on_tools),
            supports_eager_tool_input_streaming: newer
                .supports_eager_tool_input_streaming
                .or(self.supports_eager_tool_input_streaming),
            cache_control_format: newer.cache_control_format.or(self.cache_control_format),
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct InputLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    max_request_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    images: Option<ImageLimits>,
}

impl InputLimits {
    pub(super) fn overlay(self, newer: Self) -> Self {
        Self {
            max_request_bytes: newer.max_request_bytes.or(self.max_request_bytes),
            images: match (self.images, newer.images) {
                (Some(base), Some(newer)) => Some(base.overlay(newer)),
                (base, newer) => newer.or(base),
            },
        }
    }

    pub(super) fn valid(self) -> bool {
        self.max_request_bytes != Some(0) && self.images.is_none_or(ImageLimits::valid)
    }

    pub(super) fn image_resize(self) -> Option<ImageResizeProfile> {
        self.images?.resize
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ImageLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    resize: Option<ImageResizeProfile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_per_message: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_per_request: Option<u64>,
}

impl ImageLimits {
    fn overlay(self, newer: Self) -> Self {
        Self {
            resize: match (self.resize, newer.resize) {
                (Some(base), Some(newer)) => Some(base.overlay(newer)),
                (base, newer) => newer.or(base),
            },
            max_per_message: newer.max_per_message.or(self.max_per_message),
            max_per_request: newer.max_per_request.or(self.max_per_request),
        }
    }

    fn valid(self) -> bool {
        self.max_per_message != Some(0)
            && self.max_per_request != Some(0)
            && self.resize.is_none_or(ImageResizeProfile::valid)
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
struct PromptCache {
    #[serde(skip_serializing_if = "Option::is_none")]
    short: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    long: Option<f64>,
}

impl PromptCache {
    fn overlay(self, newer: Self) -> Self {
        Self {
            short: newer.short.or(self.short),
            long: newer.long.or(self.long),
        }
    }

    fn valid(self) -> bool {
        [self.short, self.long]
            .into_iter()
            .flatten()
            .all(|seconds| seconds.is_finite() && seconds > 0.0)
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ModelMetadata {
    pub name: Option<String>,
    pub rank: Option<f64>,
    pub label: Option<String>,
    pub context_window: Option<u32>,
    pub max_tokens: Option<u32>,
    pub reasoning: Option<bool>,
    pub cost: Option<ChatPrice>,
    input_limits: Option<InputLimits>,
    prompt_cache: Option<PromptCache>,
    #[serde(default)]
    compat: ModelCompatibility,
    input: Option<Vec<Modality>>,
    #[serde(default)]
    thinking_level_map: BTreeMap<String, Option<String>>,
    #[serde(flatten)]
    sampling: ModelSampling,
    #[serde(default)]
    headers: BTreeMap<String, String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Modality {
    Text,
    Image,
}

impl ModelMetadata {
    pub(super) fn supplies_authorization_header(&self) -> bool {
        self.headers.contains_key(AUTHORIZATION.as_str()) || self.headers.contains_key("x-api-key")
    }

    fn with_model_defaults(mut self) -> Self {
        self.context_window.get_or_insert(128_000);
        self.max_tokens.get_or_insert(16_384);
        self.reasoning.get_or_insert(false);
        self.input.get_or_insert_with(|| vec![Modality::Text]);
        self
    }

    fn overlay_metadata(mut self, overrides: &Self) -> Self {
        self.thinking_level_map
            .extend(overrides.thinking_level_map.clone());
        self.sampling.overlay(&overrides.sampling);
        self.compat = self.compat.overlay(overrides.compat.clone());
        Self {
            name: overrides.name.clone().or(self.name),
            rank: overrides.rank.or(self.rank),
            label: overrides.label.clone().or(self.label),
            context_window: overrides.context_window.or(self.context_window),
            max_tokens: overrides.max_tokens.or(self.max_tokens),
            reasoning: overrides.reasoning.or(self.reasoning),
            cost: match (self.cost, overrides.cost.clone()) {
                (Some(base), Some(newer)) => Some(base.overlay(newer)),
                (base, newer) => newer.or(base),
            },
            input_limits: match (self.input_limits, overrides.input_limits) {
                (Some(base), Some(newer)) => Some(base.overlay(newer)),
                (base, newer) => newer.or(base),
            },
            prompt_cache: match (self.prompt_cache, overrides.prompt_cache) {
                (Some(base), Some(newer)) => Some(base.overlay(newer)),
                (base, newer) => newer.or(base),
            },
            input: overrides.input.clone().or(self.input),
            ..self
        }
    }

    fn validate(&self, provider: &Provider, adapter: Adapter, id: &str) -> Result<()> {
        if id.trim().is_empty()
            || self
                .name
                .as_ref()
                .is_some_and(|name| name.trim().is_empty())
            || self.context_window == Some(0)
            || self.max_tokens == Some(0)
            || !self.compat.valid()
            || self.cost.as_ref().is_some_and(|cost| !cost.valid())
            || self.input_limits.is_some_and(|limits| !limits.valid())
            || self.prompt_cache.is_some_and(|cache| !cache.valid())
        {
            return Err(Error::Config(format!(
                "invalid model metadata for {}/{id}",
                provider.id()
            )));
        }
        if adapter == Adapter::ChatCompletions {
            self.sampling.validate_chat(&[])?;
            for (level, value) in &self.thinking_level_map {
                if !super::thinking::LEVELS.contains(&level.as_str())
                    || value.as_ref().is_some_and(|value| value.trim().is_empty())
                {
                    return Err(Error::Config(format!(
                        "invalid mapping for thinking level {level:?}"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn levels(&self, adapter: Adapter) -> Option<Vec<String>> {
        if self.reasoning == Some(false) {
            return Some(vec!["off".into()]);
        }
        // Pi exposes the default five levels for a reasoning model even when
        // its configuration does not specify a thinkingLevelMap.
        if matches!(adapter, Adapter::Anthropic | Adapter::AzureResponses)
            && self.reasoning == Some(true)
            && self.thinking_level_map.is_empty()
        {
            return Some(
                ["off", "minimal", "low", "medium", "high"]
                    .map(str::to_owned)
                    .to_vec(),
            );
        }
        if !matches!(
            adapter,
            Adapter::ChatCompletions
                | Adapter::MistralConversations
                | Adapter::Anthropic
                | Adapter::OpenAiResponses
                | Adapter::AzureResponses
                | Adapter::CodexResponses
                | Adapter::Google
                | Adapter::GoogleVertex
                | Adapter::GoogleInteractions
                | Adapter::Bedrock
                | Adapter::Extension
        ) || self.thinking_level_map.is_empty()
        {
            return None;
        }
        Some(super::model_thinking_levels::mapped_levels(
            &self.thinking_level_map,
        ))
    }

    pub fn apply_catalog_metadata(&self, model: &mut Value) {
        if let Some(rank) = self.rank {
            model["rank"] = serde_json::json!(rank);
        }
        if let Some(label) = &self.label {
            model["label"] = serde_json::json!(label);
        }
        if let Some(limits) = self.input_limits {
            model["inputLimits"] = serde_json::json!(limits);
        }
        if let Some(cache) = self.prompt_cache {
            model["promptCache"] = serde_json::json!(cache);
        }
        if let Some(cost) = &self.cost {
            model["cost"] = cost.value();
        }
        if !self.thinking_level_map.is_empty() {
            model["thinkingLevelMap"] = serde_json::json!(self.thinking_level_map);
        }
    }

    pub fn image_resize(&self) -> Option<ImageResizeProfile> {
        self.input_limits?.image_resize()
    }

    pub(super) fn input_limits(&self) -> Option<InputLimits> {
        self.input_limits
    }

    pub fn supports_images(&self) -> Option<bool> {
        self.input
            .as_ref()
            .map(|input| input.contains(&Modality::Image))
    }

    pub fn input_modalities(&self) -> Option<Vec<&'static str>> {
        self.input.as_ref().map(|input| {
            input
                .iter()
                .map(|modality| match modality {
                    Modality::Text => "text",
                    Modality::Image => "image",
                })
                .collect()
        })
    }

    pub fn prompt_cache_seconds(&self, retention: pi_rs::CacheRetention) -> Option<f64> {
        let cache = self.prompt_cache?;
        match retention {
            pi_rs::CacheRetention::None => None,
            pi_rs::CacheRetention::Short => cache.short,
            pi_rs::CacheRetention::Long => cache.long,
        }
    }

    pub fn allows_empty_signature(&self) -> bool {
        self.compat.allow_empty_signature == Some(true)
    }

    pub fn adaptive_thinking(&self) -> Option<bool> {
        self.compat.force_adaptive_thinking
    }

    pub fn has_thinking_level_map(&self) -> bool {
        !self.thinking_level_map.is_empty()
    }

    pub fn has_thinking_map(&self) -> bool {
        !self.thinking_level_map.is_empty()
    }

    pub fn mapped_effort(&self, level: &str) -> Option<Option<&str>> {
        self.thinking_level_map.get(level).map(Option::as_deref)
    }

    pub fn sampling(&self, level: &str) -> BTreeMap<String, Value> {
        self.sampling.for_level(level)
    }

    pub fn apply(&self, adapter: Adapter, details: &mut pi_rs::ollama::ModelDetails) {
        details.context_window = self.context_window.or(details.context_window);
        details.max_output_tokens = self.max_tokens.or(details.max_output_tokens);
        details.reasoning = self.reasoning.or(details.reasoning);
        if let Some(input) = &self.input {
            details.images = Some(input.contains(&Modality::Image));
        }
        if let Some(levels) = self.levels(adapter) {
            details.thinking_levels = Some(levels);
        }
    }
}

static BUILTIN_MODELS: LazyLock<BTreeMap<String, Vec<ConfiguredModel>>> = LazyLock::new(|| {
    let mut models: BTreeMap<String, Vec<ConfiguredModel>> =
        serde_json::from_str(include_str!("../assets/builtin-chat-models.json"))
            .expect("bundled Pi chat models");
    // Pi's direct Anthropic catalog marks its Messages models as strict capable.
    if let Some(anthropic) = models.get_mut("anthropic") {
        for model in anthropic {
            if model
                .api
                .as_deref()
                .is_none_or(|api| api == "anthropic-messages")
            {
                model
                    .metadata
                    .compat
                    .supports_strict_tools
                    .get_or_insert(true);
            }
        }
    }
    models.insert(
        "amazon-bedrock".into(),
        serde_json::from_str(include_str!("../assets/bedrock-models.json"))
            .expect("bundled Pi Bedrock models"),
    );
    models.insert(
        AI_ULTRA_PROVIDER_ID.into(),
        ai_ultra_models()
            .iter()
            .map(|model| ConfiguredModel {
                id: model.id.into(),
                kind: None,
                base_url: None,
                api: None,
                metadata: ModelMetadata {
                    name: Some(model.name.into()),
                    context_window: Some(AI_ULTRA_CONTEXT_WINDOW),
                    max_tokens: Some(AI_ULTRA_MAX_TOKENS),
                    reasoning: Some(true),
                    cost: Some(ChatPrice::default()),
                    input: Some(vec![Modality::Text, Modality::Image]),
                    input_limits: Some(InputLimits {
                        max_request_bytes: Some(AI_ULTRA_MAX_REQUEST_BYTES),
                        images: Some(ImageLimits {
                            max_per_request: Some(u64::from(AI_ULTRA_MAX_IMAGES)),
                            ..ImageLimits::default()
                        }),
                    }),
                    thinking_level_map: super::model_thinking_levels::LEVELS
                        .iter()
                        .map(|&level| {
                            (
                                level.to_owned(),
                                model
                                    .thinking_levels
                                    .contains(&level)
                                    .then(|| level.to_owned()),
                            )
                        })
                        .collect(),
                    ..ModelMetadata::default()
                },
            })
            .collect(),
    );
    models
});

// Request metadata for retired Qwen IDs on custom relays. Keep these out
// of the built-in catalog so they cannot affect listings or retirements.
static QWEN_RELAY_MODELS: LazyLock<Vec<ConfiguredModel>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../assets/qwen-token-plan-relay-models.json"))
        .expect("retired Qwen Token Plan relay models")
});

fn configure_azure(
    providers: &mut serde_json::Map<String, Value>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<()> {
    let configured_base = providers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("azure"))
        .is_some_and(|(_, provider)| provider.get("baseUrl").is_some());
    if configured_base {
        return Ok(());
    }

    let explicit = env("AZURE_OPENAI_BASE_URL").filter(|base| !base.trim().is_empty());
    let base = if let Some(base) = explicit {
        base.trim().to_owned()
    } else if let Some(resource) = env("AZURE_OPENAI_RESOURCE_NAME").filter(|name| !name.is_empty())
    {
        if !resource
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            || resource.starts_with('-')
            || resource.ends_with('-')
            || resource.len() > 63
        {
            return Err(Error::Config("invalid AZURE_OPENAI_RESOURCE_NAME".into()));
        }
        format!("https://{resource}.openai.azure.com")
    } else {
        return Ok(());
    };
    let name = providers
        .keys()
        .find(|key| key.eq_ignore_ascii_case("azure"))
        .cloned();
    let azure = providers
        .entry(name.unwrap_or_else(|| "azure".into()))
        .or_insert_with(|| serde_json::json!({}));
    let azure = azure
        .as_object_mut()
        .ok_or_else(|| Error::Config("invalid models.json profile for azure".into()))?;
    azure
        .entry("baseUrl")
        .or_insert_with(|| serde_json::json!(base));
    Ok(())
}

fn configure_cloudflare_workers(
    providers: &mut serde_json::Map<String, Value>,
    account: Option<&str>,
) -> Result<()> {
    const PREFIX: &str = "https://api.cloudflare.com/client/v4/accounts/";
    let account = account.filter(|id| super::operation_models::valid_cloudflare_account(id));
    let name = providers
        .keys()
        .find(|name| name.eq_ignore_ascii_case("cloudflare-workers-ai"))
        .cloned();
    if name.is_none() && account.is_none() {
        return Ok(());
    }
    let entry = providers
        .entry(name.unwrap_or_else(|| "cloudflare-workers-ai".into()))
        .or_insert_with(|| serde_json::json!({}));
    let entry = entry
        .as_object_mut()
        .ok_or_else(|| Error::Config("invalid Cloudflare Workers AI profile".into()))?;
    let account_from_base = |base: &str| {
        let (configured, route) = base
            .trim_end_matches('/')
            .strip_prefix(PREFIX)?
            .split_once('/')?;
        if !matches!(route, "ai" | "ai/run" | "ai/v1" | "ai/v1/chat/completions") {
            return None;
        }
        if configured == "{CLOUDFLARE_ACCOUNT_ID}" {
            return account.map(str::to_owned);
        }
        super::operation_models::valid_cloudflare_account(configured).then(|| configured.to_owned())
    };
    let configured_base = entry.get("baseUrl").filter(|value| !value.is_null());
    let route_account = match configured_base {
        None => account.map(str::to_owned),
        Some(value) => value.as_str().and_then(account_from_base),
    };
    let classifier_api =
        entry.get("api").and_then(Value::as_str) == Some("cloudflare-workers-ai-system-one");
    let classifier_models_own_credentials = configured_base.is_none()
        && entry.get("api").is_none_or(Value::is_null)
        && entry
            .get("models")
            .and_then(Value::as_array)
            .filter(|models| models.iter().all(|model| model["type"] == "classifier"))
            .and_then(|models| super::operation_models::cloudflare_model_binding(models))
            .is_some_and(|base| {
                let bound_account = base.as_deref().and_then(account_from_base);
                bound_account.is_none() || bound_account != route_account
            });
    let classifier_profile = classifier_api || classifier_models_own_credentials;
    let route_account =
        route_account.or_else(|| account.filter(|_| classifier_profile).map(str::to_owned));
    if classifier_profile {
        // Provider-level operations settings were consumed by the operation catalogue.
        for field in ["api", "baseUrl", "apiKey", "authHeader", "headers"] {
            entry.remove(field);
        }
    }
    if let Some(account) = route_account {
        let base = format!("{PREFIX}{account}/ai/v1");
        entry.insert("baseUrl".into(), Value::String(base));
    }
    Ok(())
}

fn fixed_cloudflare_base(base: &str) -> bool {
    !base.contains("{CLOUDFLARE_ACCOUNT_ID}") && !base.contains("{CLOUDFLARE_GATEWAY_ID}")
}

pub(super) fn cloudflare_workers_chat_account(endpoint: &str) -> Option<&str> {
    let path = endpoint.strip_prefix("https://api.cloudflare.com/client/v4/accounts/")?;
    let account = path.strip_suffix("/ai/v1/chat/completions")?;
    super::operation_models::valid_cloudflare_account(account).then_some(account)
}

struct OpenRouterCatalog {
    snapshot: Value,
    models: Vec<ConfiguredModel>,
    revision: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OpenRouterCatalogUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    context_window: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost: Option<ChatPrice>,
}

/// Normalize /models/user into a map of bundled chat IDs to limits and prices.
/// Only these fields are intended for persistence.
pub(super) fn normalize_openrouter_catalog(raw: &Value) -> Result<Value> {
    let data = raw["data"]
        .as_array()
        .ok_or_else(|| Error::Config("invalid OpenRouter model list response".into()))?;
    let by_id: BTreeMap<_, _> = data
        .iter()
        .filter_map(|entry| Some((entry["id"].as_str()?, entry)))
        .collect();
    let positive_limit = |value: &Value| {
        u32::try_from(value.as_u64()?)
            .ok()
            .filter(|limit| *limit > 0)
    };
    let mut catalog = BTreeMap::new();
    for model in &BUILTIN_MODELS["openrouter"] {
        let Some(entry) = by_id.get(model.id.as_str()) else {
            continue;
        };
        let top = &entry["top_provider"];
        catalog.insert(
            model.id.as_str(),
            OpenRouterCatalogUpdate {
                context_window: positive_limit(&top["context_length"])
                    .or_else(|| positive_limit(&entry["context_length"])),
                max_tokens: positive_limit(&top["max_completion_tokens"]),
                cost: (!entry["pricing"].is_null())
                    .then(|| openrouter_chat_price(&entry["pricing"]))
                    .transpose()?,
            },
        );
    }
    Ok(serde_json::to_value(catalog)?)
}

fn openrouter_chat_price(pricing: &Value) -> Result<ChatPrice> {
    if !pricing.is_object() {
        return Err(Error::Config("invalid OpenRouter chat pricing".into()));
    }
    let overrides = match &pricing["overrides"] {
        Value::Null => &[][..],
        Value::Array(overrides) => overrides.as_slice(),
        _ => return Err(Error::Config("invalid OpenRouter price overrides".into())),
    };
    let rates = |pricing: &Value, base: [f64; 4]| {
        let fields = [
            "prompt",
            "completion",
            "input_cache_read",
            "input_cache_write",
        ];
        std::array::from_fn(|i| openrouter_per_million(&pricing[fields[i]]).unwrap_or(base[i]))
    };
    let rate_value = |[input, output, cache_read, cache_write]: [f64; 4]| {
        serde_json::json!({
            "input": input, "output": output, "cacheRead": cache_read, "cacheWrite": cache_write,
        })
    };
    let base = rates(pricing, [0.0; 4]);
    let mut cost = rate_value(base);
    let mut tiers = Vec::new();
    for override_ in overrides {
        if !override_.is_object() {
            return Err(Error::Config("invalid OpenRouter price override".into()));
        }
        if ["utc_start", "utc_end", "utc_days"]
            .iter()
            .any(|field| override_.get(*field).is_some())
        {
            continue;
        }
        let Some(threshold) = override_["min_prompt_tokens"].as_u64() else {
            continue;
        };
        let mut tier = rate_value(rates(override_, base));
        tier["inputTokensAbove"] = threshold.into();
        tiers.push(tier);
    }
    if !tiers.is_empty() {
        cost["tiers"] = Value::Array(tiers);
    }
    Ok(serde_json::from_value(cost)?)
}

fn openrouter_per_million(value: &Value) -> Option<f64> {
    // Match parseFloat's decimal prefix, including scientific notation.
    static DECIMAL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
            .expect("decimal price prefix")
    });
    let per_token = match value.as_str() {
        Some(text) => DECIMAL
            .find(text.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}'))?
            .as_str()
            .parse::<f64>()
            .ok()?,
        None => value.as_f64()?,
    };
    let per_million = per_token * 1_000_000.0;
    if !per_million.is_finite() || per_million < 0.0 {
        return None;
    }
    // toFixed(6) rounds ties up for nonnegative prices. Using mul_add for
    // the remainder compares against the midpoint before rounding the product.
    // At 2^33 and above the float spacing already exceeds one millionth.
    if per_million >= 8_589_934_592.0 {
        return Some(per_million);
    }
    let lower = (per_million * 1_000_000.0).floor();
    let rounded = if per_million.mul_add(1_000_000.0, -lower) >= 0.5 {
        lower + 1.0
    } else {
        lower
    };
    Some(rounded / 1_000_000.0)
}

impl Profiles {
    /// Apply a saved /models/user catalog to this profile snapshot.
    /// None restores the bundled list. A saved empty map filters out all bundled chat models.
    pub(super) fn with_openrouter_catalog(&self, catalog: Option<&Value>) -> Result<Self> {
        let Some(catalog) = catalog else {
            return Ok(self.without_openrouter_catalog());
        };
        let mut profiles = self.clone();
        let updates: BTreeMap<String, OpenRouterCatalogUpdate> =
            serde_json::from_value(catalog.clone())
                .map_err(|_| Error::Config("invalid saved OpenRouter catalog".into()))?;
        let mut models = Vec::new();
        for model in &BUILTIN_MODELS["openrouter"] {
            let Some(update) = updates.get(&model.id) else {
                continue;
            };
            if update.context_window == Some(0)
                || update.max_tokens == Some(0)
                || update.cost.as_ref().is_some_and(|cost| !cost.valid())
            {
                return Err(Error::Config(
                    "invalid saved OpenRouter model metadata".into(),
                ));
            }
            let mut model = model.clone();
            model.metadata.context_window = update.context_window.or(model.metadata.context_window);
            model.metadata.max_tokens = update.max_tokens.or(model.metadata.max_tokens);
            if let Some(cost) = &update.cost {
                // Live pricing replaces the whole bundled price, including its tiers.
                model.metadata.cost = Some(cost.clone());
            }
            models.push(model);
        }
        let mut revision = Sha256::new();
        revision.update(self.revision.as_bytes());
        revision.update(b":openrouter:");
        revision.update(serde_json::to_vec(&updates)?);
        profiles.openrouter_catalog = Some(Arc::new(OpenRouterCatalog {
            snapshot: serde_json::to_value(updates)?,
            models,
            revision: format!("{:x}", revision.finalize()),
        }));
        Ok(profiles)
    }

    pub(super) fn without_openrouter_catalog(&self) -> Self {
        let mut profiles = self.clone();
        profiles.openrouter_catalog = None;
        profiles
    }

    pub fn load(keys: &super::model_auth::Keys) -> Result<Self> {
        let path = config::agent_dir().join("models.json");
        Self::load_data(keys, &config::read_object(&path)?)
    }

    pub fn load_for_cli(keys: &super::model_auth::Keys) -> Result<Self> {
        let path = config::agent_dir().join("models.json");
        let reason = match config::read_object(&path) {
            Ok(data) => match Self::load_data(keys, &data) {
                Ok(profiles) => return Ok(profiles),
                // Only discard errors attributable to the file. Environment and
                // credential-derived route configuration still fails closed.
                Err(Error::Config(_))
                    if Self::parse_routes(&data, None, None, |_| None).is_err() =>
                {
                    "invalid model configuration".into()
                }
                Err(error) => return Err(error),
            },
            Err(Error::Config(_)) => "expected a JSON object".into(),
            Err(Error::Io(error)) => format!("could not read the file ({})", error.kind()),
            Err(error) => return Err(error),
        };
        let mut profiles = Self::load_data(keys, &serde_json::json!({}))?;
        // Fallback disables auxiliary model probes. A worker must agree on
        // that policy even when it loaded the same built-in profiles.
        profiles.revision.push_str(":fallback");
        profiles.warning = Some(format!(
            "Warning: models.json error: {}: {reason}. Ignoring the file.",
            path.display()
        ));
        Ok(profiles)
    }

    pub(super) fn load_data(keys: &super::model_auth::Keys, data: &Value) -> Result<Self> {
        let account = std::env::var("CLOUDFLARE_ACCOUNT_ID").ok();
        let mut profiles = Self::parse_with_provider_environment(
            data,
            keys.cloudflare_chat_account().or(account.as_deref()),
            keys.cloudflare_gateway_route(),
            |name| std::env::var(name).ok(),
        )?;
        profiles.cloudflare_saved_account = keys.cloudflare_chat_account().map(str::to_owned);
        profiles.add_llama_router(super::operation_models::configured_llama_chat_router(
            keys,
            |name| std::env::var(name).ok(),
        ))?;
        if std::env::var_os("PI_RADIUS_GATEWAY").is_some() {
            let endpoint = super::radius_auth::model_endpoint(
                &super::radius_auth::Gateway::configured_origin()?,
            )
            .to_string();
            if let Some(profile) = profiles.entries.get_mut("radius")
                && profile.base_url.is_none()
            {
                profile.provider_endpoints.remove(&profile.endpoint);
                profile.endpoint.clone_from(&endpoint);
                profile.provider_endpoints.insert(endpoint.clone());
            }
            profiles.radius_endpoint = Some(endpoint);
        }
        Ok(profiles)
    }

    pub(super) fn add_llama_router(
        &mut self,
        configured: Option<(reqwest::Url, Option<Credential>)>,
    ) -> Result<()> {
        let Some((root, _)) = configured else {
            return Ok(());
        };
        if self.entries.contains_key("llama.cpp") {
            return Ok(());
        }
        let base = super::operation_models::llama_chat_base(&root);
        let definition = serde_json::json!({
            "providers": {"llama.cpp": {
                "name": "llama.cpp",
                "baseUrl": base,
                "api": "openai-completions",
                "compat": {
                    "supportsStore": false,
                    "supportsReasoningEffort": false,
                    "supportsUsageInStreaming": true,
                    "supportsStrictMode": false,
                    "maxTokensField": "max_tokens",
                },
            }},
        });
        let mut route = Self::parse_routes(&definition, None, None, |_| None)?;
        let profile = route
            .entries
            .remove("llama.cpp")
            .ok_or_else(|| Error::Config("could not configure the llama.cpp chat router".into()))?;
        self.entries.insert("llama.cpp".to_owned(), profile);
        let mut revision = Sha256::new();
        revision.update(self.revision.as_bytes());
        revision.update([0]);
        revision.update(root.as_str().as_bytes());
        self.revision = format!("{:x}", revision.finalize());
        self.llama_router = Some(root);
        Ok(())
    }

    pub(super) fn llama_router(&self, endpoint: &str) -> Option<&reqwest::Url> {
        let root = self.llama_router.as_ref()?;
        let profile = self.entries.get("llama.cpp")?;
        (profile.endpoint == endpoint).then_some(root)
    }

    #[cfg(test)]
    pub(super) fn parse_with_azure_env(
        data: &Value,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        Self::parse_with_provider_environment(data, None, None, env)
    }

    fn parse_with_provider_environment(
        data: &Value,
        account: Option<&str>,
        gateway: Option<super::cloudflare_gateway::Route>,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let mut profiles = Self::parse_routes(data, account, gateway, &env)?;
        profiles.azure_api_version =
            env("AZURE_OPENAI_API_VERSION").filter(|value| !value.is_empty());
        if let Some(mapping) = env("AZURE_OPENAI_DEPLOYMENT_NAME_MAP") {
            profiles.azure_deployments = parse_azure_deployments(&mapping);
        }
        profiles.google_ai_ultra_enabled = super::google_ai_ultra_auth::enabled(&env);
        if profiles.google_ai_ultra_enabled {
            profiles.revision.push_str(":google-ai-ultra");
        }
        Ok(profiles)
    }

    pub(super) fn cloudflare_saved_account(&self) -> Option<&str> {
        self.cloudflare_saved_account.as_deref()
    }

    #[cfg(test)]
    pub(super) fn parse(data: &Value) -> Result<Self> {
        Self::parse_with_cloudflare_routes(data, None, None)
    }

    #[cfg(test)]
    fn parse_with_cloudflare_account(data: &Value, account: Option<&str>) -> Result<Self> {
        Self::parse_with_cloudflare_routes(data, account, None)
    }

    pub(super) fn cloudflare_configured_base(
        &self,
        provider: &Provider,
        model: Option<&str>,
    ) -> Option<&str> {
        let profile = self.entries.get(provider.id())?;
        model
            .and_then(|id| profile.models.iter().find(|model| model.id == id))
            .and_then(|model| model.base_url.as_deref())
            .or(profile.configured_cloudflare_base.as_deref())
    }

    pub(super) fn has_fixed_cloudflare_endpoint(
        &self,
        provider: &Provider,
        model: Option<&str>,
    ) -> bool {
        self.cloudflare_configured_base(provider, model)
            .is_some_and(fixed_cloudflare_base)
    }

    pub(super) fn cloudflare_gateway_route(&self) -> Option<&super::cloudflare_gateway::Route> {
        self.cloudflare_gateway_route.as_ref()
    }

    #[cfg(test)]
    pub(super) fn parse_with_cloudflare_routes(
        data: &Value,
        account: Option<&str>,
        cloudflare_gateway_route: Option<super::cloudflare_gateway::Route>,
    ) -> Result<Self> {
        Self::parse_routes(data, account, cloudflare_gateway_route, |_| None)
    }

    fn parse_routes(
        data: &Value,
        account: Option<&str>,
        cloudflare_gateway_route: Option<super::cloudflare_gateway::Route>,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        use super::operation_models::{Catalogue, configured_model_binding, pi_operation_defaults};

        let empty = serde_json::Map::new();
        let providers = match data.get("providers") {
            Some(providers) => providers
                .as_object()
                .ok_or_else(|| Error::Config("models.json providers must be an object".into()))?,
            None => &empty,
        };
        let google_ai_ultra_override_ignored = providers
            .keys()
            .any(|name| name.eq_ignore_ascii_case(AI_ULTRA_PROVIDER_ID));
        let mut filtered;
        let configured_providers = if google_ai_ultra_override_ignored {
            filtered = providers.clone();
            filtered.retain(|name, _| !name.eq_ignore_ascii_case(AI_ULTRA_PROVIDER_ID));
            &filtered
        } else {
            providers
        };
        let operations = Catalogue::parse(configured_providers)?;
        let mut providers = configured_providers.clone();
        for (name, entry) in configured_providers
            .iter()
            .filter(|(_, entry)| pi_operation_defaults(entry))
        {
            // Retain explicitly routed chat definitions without inheriting the
            // operation default, its credentials, or its base URL.
            let models: Vec<_> = entry["models"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|model| model["type"].as_str().is_none_or(|kind| kind == "chat"))
                .collect();
            for model in &models {
                let id = model["id"].as_str().unwrap_or_default();
                if model["api"].as_str().and_then(Adapter::named).is_none() {
                    return Err(Error::Config(format!(
                        "chat model {name}/{id} requires its own supported chat api in a pi-decision profile (for example, openai-completions)"
                    )));
                }
                if model["baseUrl"].as_str().is_none() {
                    return Err(Error::Config(format!(
                        "chat model {name}/{id} requires its own baseUrl in a pi-decision profile"
                    )));
                }
            }
            if models.is_empty() {
                providers.remove(name);
            } else {
                providers.insert(name.clone(), serde_json::json!({"models": models}));
            }
        }
        configure_azure(&mut providers, env)?;
        configure_cloudflare_workers(&mut providers, account)?;
        if let Some(route) = &cloudflare_gateway_route {
            let name = providers
                .keys()
                .find(|name| name.eq_ignore_ascii_case("cloudflare-ai-gateway"))
                .cloned();
            let entry = providers
                .entry(name.unwrap_or_else(|| "cloudflare-ai-gateway".into()))
                .or_insert_with(|| serde_json::json!({}));
            let entry = entry
                .as_object_mut()
                .ok_or_else(|| Error::Config("invalid Cloudflare AI Gateway profile".into()))?;
            let base = entry.get("baseUrl").and_then(Value::as_str);
            let routed = match base {
                None => Some(route.clone()),
                Some(base) => super::cloudflare_gateway::Route::from_configured(base, Some(route)),
            };
            if let Some(route) = routed {
                entry.insert(
                    "baseUrl".into(),
                    Value::String(
                        route
                            .endpoint(Adapter::ChatCompletions)
                            .expect("supported gateway API"),
                    ),
                );
            }
        }

        let mut entries = BTreeMap::new();
        for (name, entry) in &providers {
            let builtin = Provider::named(name);
            let id = name.to_ascii_lowercase();
            // Derive the credential scope from the original user models, before
            // filtering by API or adding the built-in chat and operation routes.
            let model_binding = (id == "baseten" || builtin.is_none())
                .then(|| configured_providers.get(name))
                .flatten()
                .and_then(|configured| configured_model_binding(&id, configured));
            let provider = if let Some(provider) = &builtin {
                if provider.id() == "openai" && entry["api"] == "openai-completions" {
                    Provider::Custom {
                        id: Arc::from("openai"),
                        adapter: Adapter::ChatCompletions,
                    }
                } else {
                    provider.clone()
                }
            } else {
                let Some(adapter) = custom_adapter(entry) else {
                    continue;
                };
                if name.is_empty()
                    || !name.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
                {
                    return Err(Error::Config("invalid custom model provider name".into()));
                }
                if entry["baseUrl"].as_str().is_none()
                    && model_binding.is_none()
                    && !configured_providers
                        .get(name)
                        .is_some_and(pi_operation_defaults)
                {
                    return Err(Error::Config(format!(
                        "custom model provider {name} requires baseUrl"
                    )));
                }
                Provider::Custom {
                    id: Arc::from(name.to_ascii_lowercase()),
                    adapter,
                }
            };
            let mut profile = ConfiguredProfile::deserialize(entry).map_err(|_| {
                Error::Config(format!("invalid models.json profile for {}", provider.id()))
            })?;
            if profile
                .api
                .as_deref()
                .is_some_and(|api| Adapter::named(api) != Some(provider.adapter()))
            {
                return Err(Error::Config(format!(
                    "models.json profile {} requires the {} API",
                    provider.id(),
                    provider.api()
                )));
            }
            if !profile.compat.valid() {
                return Err(Error::Config(format!(
                    "invalid Anthropic fallback policy for {}",
                    provider.id()
                )));
            }
            let endpoint = profile.base_url.as_deref().map_or_else(
                || Ok(provider.default_endpoint().to_owned()),
                |base| endpoint_from_base(&provider, provider.adapter(), base),
            )?;
            let mut provider_endpoints = BTreeSet::from([endpoint.clone()]);
            let mut chat_adapters = vec![provider.adapter()];
            profile
                .models
                .retain(|model| model.kind.as_deref().is_none_or(|kind| kind == "chat"));
            let mut ids = std::collections::BTreeSet::new();
            let mut model_endpoints = BTreeMap::new();
            for model in &mut profile.models {
                // Pi defaults definitions to text; overrides remain partial.
                model
                    .metadata
                    .input
                    .get_or_insert_with(|| vec![Modality::Text]);
                let adapter = match model.api.as_deref() {
                    None if builtin.is_none() && profile.api.is_none() => {
                        return Err(Error::Config(format!(
                            "model {}/{} requires an API when the provider omits api",
                            provider.id(),
                            model.id
                        )));
                    }
                    None => provider.adapter(),
                    Some(api) => Adapter::named(api).ok_or_else(|| {
                        Error::Config(format!(
                            "unsupported API {api:?} for model {}/{}",
                            provider.id(),
                            model.id
                        ))
                    })?,
                };
                if builtin.is_none() && profile.base_url.is_none() && model.base_url.is_none() {
                    return Err(Error::Config(format!(
                        "model {}/{} requires baseUrl for the {} API",
                        provider.id(),
                        model.id,
                        adapter.api()
                    )));
                }
                if !chat_adapters.contains(&adapter) {
                    chat_adapters.push(adapter);
                }
                if let Some(base) = profile.base_url.as_deref() {
                    provider_endpoints.insert(endpoint_from_base(&provider, adapter, base)?);
                } else if let Some(official) = builtin_chat::find(provider.id())
                    .and_then(|builtin| builtin.endpoint_for(adapter))
                {
                    provider_endpoints.insert(official.to_owned());
                }
                if let Some(base) = model.base_url.as_deref().or_else(|| {
                    profile
                        .base_url
                        .as_deref()
                        .filter(|_| adapter != provider.adapter())
                }) {
                    model_endpoints.insert(
                        model.id.clone(),
                        endpoint_from_base(&provider, adapter, base)?,
                    );
                } else if adapter != provider.adapter() {
                    let endpoint = builtin_chat::find(provider.id())
                        .and_then(|builtin| builtin.endpoint_for(adapter))
                        .ok_or_else(|| {
                            Error::Config(format!(
                                "model {}/{} requires baseUrl for the {} API",
                                provider.id(),
                                model.id,
                                adapter.api()
                            ))
                        })?;
                    model_endpoints.insert(model.id.clone(), endpoint.into());
                }
                model.metadata.validate(&provider, adapter, &model.id)?;
                model.metadata.headers =
                    validate_headers(std::mem::take(&mut model.metadata.headers))?;
                if !ids.insert(model.id.as_str()) {
                    return Err(Error::Config(format!(
                        "duplicate model {}/{}",
                        provider.id(),
                        model.id
                    )));
                }
            }
            if let Some(builtin) = builtin_chat::find(provider.id())
                && !(provider.id() == "openai" && provider.adapter() != Adapter::OpenAiResponses)
                && let Some(models) = BUILTIN_MODELS.get(provider.id())
            {
                for model in models
                    .iter()
                    .filter(|model| !ids.contains(model.id.as_str()))
                {
                    let Some(adapter) = model.api.as_deref().and_then(Adapter::named) else {
                        continue;
                    };
                    if !chat_adapters.contains(&adapter) {
                        chat_adapters.push(adapter);
                    }
                    let endpoint =
                        match (profile.base_url.as_deref(), builtin.endpoint_for(adapter)) {
                            (Some(base), official)
                                if official.is_some() || provider.id() == "azure" =>
                            {
                                endpoint_from_base(&provider, adapter, base)?
                            }
                            (_, Some(official)) => official.to_owned(),
                            _ => continue,
                        };
                    provider_endpoints.insert(endpoint.clone());
                    model_endpoints.insert(model.id.clone(), endpoint);
                }
            }
            for (id, metadata) in &mut profile.model_overrides {
                let adapter = profile
                    .models
                    .iter()
                    .find(|model| model.id == *id)
                    .and_then(|model| model.api.as_deref())
                    .and_then(Adapter::named)
                    .unwrap_or_else(|| provider.adapter());
                metadata.validate(&provider, adapter, id)?;
                metadata.headers = validate_headers(std::mem::take(&mut metadata.headers))?;
            }
            let model_credential_endpoints = model_binding
                .map(|binding| {
                    binding
                        .iter()
                        .flat_map(|base| chat_adapters.iter().map(move |adapter| (base, *adapter)))
                        .map(|(base, adapter)| endpoint_from_base(&provider, adapter, base))
                        .collect::<Result<BTreeSet<_>>>()
                })
                .transpose()?;
            let configured_cloudflare_base = configured_providers
                .get(name)
                .filter(|configured| {
                    matches!(
                        provider.id(),
                        "cloudflare-workers-ai" | "cloudflare-ai-gateway"
                    ) && configured["api"] != "cloudflare-workers-ai-system-one"
                        && !pi_operation_defaults(configured)
                })
                .and_then(|configured| configured["baseUrl"].as_str())
                .map(str::to_owned);
            let id = provider.id().to_owned();
            if entries
                .insert(
                    id.clone(),
                    Profile {
                        provider,
                        name: profile.name,
                        endpoint,
                        base_url: profile.base_url,
                        configured_cloudflare_base,
                        provider_endpoints,
                        model_credential_endpoints,
                        api_key: profile.api_key,
                        headers: validate_headers(profile.headers)?,
                        auth_header: profile.auth_header,
                        compat: profile.compat,
                        models: profile.models,
                        model_endpoints,
                        overrides: profile.model_overrides,
                    },
                )
                .is_some()
            {
                return Err(Error::Config(format!("duplicate model provider {id}")));
            }
        }
        let mut revision = Sha256::new();
        revision.update(serde_json::to_vec(data)?);
        if &providers != configured_providers {
            revision.update(serde_json::to_vec(&providers)?);
        }
        let revision = format!("{:x}", revision.finalize());
        Ok(Self {
            entries,
            relay_model_override: None,
            warning: None,
            revision,
            cloudflare_saved_account: None,
            cloudflare_gateway_route,
            radius_endpoint: None,
            llama_router: None,
            google_ai_ultra_enabled: false,
            google_ai_ultra_override_ignored,
            extension_providers: BTreeMap::new(),
            azure_api_version: None,
            azure_deployments: BTreeMap::new(),
            operations,
            openrouter_catalog: None,
        })
    }

    pub fn azure_api_version(&self) -> &str {
        self.azure_api_version.as_deref().unwrap_or("v1")
    }

    pub fn azure_deployments(&self) -> &BTreeMap<String, String> {
        &self.azure_deployments
    }

    pub fn operations(&self) -> &super::operation_models::Catalogue {
        &self.operations
    }

    pub fn operations_mut(&mut self) -> &mut super::operation_models::Catalogue {
        &mut self.operations
    }

    pub(super) fn base_revision(&self) -> &str {
        &self.revision
    }

    pub fn revision(&self) -> &str {
        self.openrouter_catalog
            .as_ref()
            .map_or(&self.revision, |catalog| &catalog.revision)
    }

    pub fn warning(&self) -> Option<&str> {
        self.warning.as_deref()
    }

    pub fn ensure_model_reference_available(&self, reference: &str) -> Result<()> {
        if !self.google_ai_ultra_enabled
            && reference
                .split_once('/')
                .is_some_and(|(name, _)| name.eq_ignore_ascii_case(AI_ULTRA_PROVIDER_ID))
        {
            return Err(super::google_ai_ultra_auth::setup_error());
        }
        if self.warning.is_some()
            && let Some((name, _)) = reference.split_once('/')
            && self.provider(name).is_none()
        {
            let model = super::model_selection::thinking_suffix(reference)
                .map_or(reference, |(model, _)| model);
            if !self.providers().any(|provider| {
                self.model_ids(&provider)
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case(reference) || id.eq_ignore_ascii_case(model))
            }) {
                return Err(Error::Config(format!("unknown model provider {name:?}")));
            }
        }
        Ok(())
    }

    pub(super) fn with_extension_providers(
        mut self,
        providers: Vec<Arc<dyn pi_rs::ExtensionProvider>>,
    ) -> Self {
        for provider in providers {
            if !provider.is_available() {
                continue;
            }
            let key = provider.id().trim().to_ascii_lowercase();
            if key.is_empty() {
                continue;
            }
            let preferred_default = provider.default_model().map(str::to_owned);
            let mut raw_models = provider.models();
            if let Some(default_id) = &preferred_default
                && let Some(pos) = raw_models
                    .iter()
                    .position(|m| m.id.eq_ignore_ascii_case(default_id))
                && pos > 0
            {
                let first = raw_models.remove(pos);
                raw_models.insert(0, first);
            }
            let configured_models: Vec<ConfiguredModel> = raw_models
                .into_iter()
                .map(|model| ConfiguredModel {
                    id: model.id,
                    kind: None,
                    base_url: None,
                    api: None,
                    metadata: ModelMetadata {
                        name: Some(model.name),
                        context_window: Some(model.context_window),
                        max_tokens: Some(model.max_tokens),
                        reasoning: Some(model.reasoning),
                        cost: model.cost.or_else(|| Some(ChatPrice::default())),
                        input: Some(if model.supports_images {
                            vec![Modality::Text, Modality::Image]
                        } else {
                            vec![Modality::Text]
                        }),
                        thinking_level_map: super::model_thinking_levels::LEVELS
                            .iter()
                            .map(|&level| {
                                (
                                    level.to_owned(),
                                    model
                                        .thinking_levels
                                        .iter()
                                        .find(|candidate| candidate.eq_ignore_ascii_case(level))
                                        .cloned(),
                                )
                            })
                            .collect(),
                        ..ModelMetadata::default()
                    },
                })
                .collect();
            let custom_provider = Provider::extension(&key);
            let endpoint = format!("extension://{key}");
            match self.entries.get_mut(&key) {
                Some(existing) => {
                    existing.provider = custom_provider;
                    if existing.name.is_none() {
                        existing.name = Some(provider.name().to_owned());
                    }
                    if existing.models.is_empty() {
                        existing.models = configured_models;
                    }
                }
                None => {
                    let mut provider_endpoints = BTreeSet::new();
                    provider_endpoints.insert(endpoint.clone());
                    self.entries.insert(
                        key.clone(),
                        Profile {
                            provider: custom_provider,
                            name: Some(provider.name().to_owned()),
                            endpoint,
                            base_url: None,
                            configured_cloudflare_base: None,
                            provider_endpoints,
                            model_credential_endpoints: None,
                            api_key: None,
                            headers: BTreeMap::new(),
                            auth_header: false,
                            compat: ModelCompatibility::default(),
                            models: configured_models,
                            model_endpoints: BTreeMap::new(),
                            overrides: BTreeMap::new(),
                        },
                    );
                }
            }
            self.extension_providers.insert(key, provider);
        }
        self
    }

    pub fn extension_provider(&self, id: &str) -> Option<&Arc<dyn pi_rs::ExtensionProvider>> {
        self.extension_providers.get(&id.trim().to_ascii_lowercase())
    }

    pub fn provider(&self, name: &str) -> Option<Provider> {
        if name.eq_ignore_ascii_case(AI_ULTRA_PROVIDER_ID) {
            return self.google_ai_ultra_enabled.then(Provider::google_ai_ultra);
        }
        self.entries
            .get(&name.to_ascii_lowercase())
            .map(|profile| profile.provider.clone())
            .or_else(|| Provider::named(name))
    }

    pub fn google_ai_ultra_enabled(&self) -> bool {
        self.google_ai_ultra_enabled
    }

    pub fn check_google_ai_ultra_configuration(&self) -> Result<()> {
        if !self.google_ai_ultra_enabled {
            return Err(super::google_ai_ultra_auth::setup_error());
        }
        if self.google_ai_ultra_override_ignored {
            return Err(Error::Config(
                "Google AI Ultra uses a fixed Google endpoint and catalog. Remove its models.json entry."
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn provider_display_name<'a>(&'a self, provider: &'a Provider) -> &'a str {
        self.entries
            .get(provider.id())
            .and_then(|profile| profile.name.as_deref())
            .unwrap_or_else(|| provider.display_name())
    }

    pub fn auth_provider(&self, reference: &str) -> Result<Option<Provider>> {
        let reference = reference.trim();
        if reference.is_empty() {
            return Ok(None);
        }
        if let Some(provider) = self.provider(reference) {
            return Ok(Some(provider));
        }
        let normalized = reference.to_lowercase();
        let mut matches = self
            .providers()
            .filter(|provider| self.provider_display_name(provider).to_lowercase() == normalized);
        let provider = matches.next();
        if matches.next().is_some() {
            return Err(Error::Config(
                "More than one provider uses that name. Specify its provider ID.".into(),
            ));
        }
        Ok(provider)
    }

    pub fn providers(&self) -> impl Iterator<Item = Provider> + '_ {
        Provider::ALL
            .into_iter()
            .chain(std::iter::once(
                self.provider("openai-chatgpt").expect("ChatGPT provider"),
            ))
            .chain(self.provider(AI_ULTRA_PROVIDER_ID))
            .chain(builtin_chat::PROVIDERS.iter().map(|builtin| {
                let provider = builtin.provider();
                self.entries
                    .get(provider.id())
                    .map_or(provider.clone(), |profile| profile.provider.clone())
            }))
            .chain(
                self.entries
                    .values()
                    .filter(|profile| {
                        matches!(profile.provider, Provider::Custom { .. })
                            && profile.provider.id() != "openai-chatgpt"
                            && builtin_chat::find(profile.provider.id()).is_none()
                    })
                    .map(|profile| profile.provider.clone()),
            )
    }

    pub fn endpoint(&self, provider: &Provider) -> &str {
        self.entries.get(provider.id()).map_or_else(
            || {
                if provider == &Provider::Radius {
                    self.radius_endpoint
                        .as_deref()
                        .unwrap_or_else(|| provider.default_endpoint())
                } else {
                    provider.default_endpoint()
                }
            },
            |profile| &profile.endpoint,
        )
    }

    pub fn model_endpoint(&self, provider: &Provider, model: &str) -> Option<&str> {
        if let Some(profile) = self.entries.get(provider.id()) {
            return profile.model_endpoints.get(model).map(String::as_str);
        }
        let adapter = self.model_adapter(provider, model);
        (adapter != provider.adapter())
            .then(|| builtin_chat::find(provider.id())?.endpoint_for(adapter))
            .flatten()
    }

    pub fn credential(&self, provider: &Provider, endpoint: &str) -> Option<Credential> {
        Credential::configured(self.configured_api_key(provider, endpoint)?)
    }

    pub(super) fn configured_api_key(&self, provider: &Provider, endpoint: &str) -> Option<&str> {
        let profile = self.entries.get(provider.id())?;
        profile
            .api_key
            .as_deref()
            .filter(|_| profile.configured_credential_matches(endpoint))
    }

    pub fn has_provider_endpoint(&self, provider: &Provider, endpoint: &str) -> bool {
        self.entries
            .get(provider.id())
            .is_some_and(|profile| profile.provider_endpoints.contains(endpoint))
    }

    pub fn header_settings(
        &self,
        provider: &Provider,
        endpoint: &str,
        model: Option<&str>,
    ) -> RequestHeaders {
        let matches_model_route = |profile: &Profile| {
            profile.endpoint == endpoint
                || model
                    .and_then(|id| profile.model_endpoints.get(id))
                    .is_some_and(|value| value == endpoint)
        };
        let Some(profile) = self.entries.get(provider.id()).filter(|profile| {
            matches_model_route(profile)
                || (profile.scopes_provider_headers()
                    && profile.configured_credential_matches(endpoint))
        }) else {
            let values = builtin_chat::find(provider.id())
                .filter(|builtin| builtin.is_official_endpoint(endpoint))
                .and_then(|_| BUILTIN_MODELS.get(provider.id()))
                .and_then(|models| models.iter().find(|item| Some(item.id.as_str()) == model))
                .map_or_else(BTreeMap::new, |item| item.metadata.headers.clone());
            return RequestHeaders {
                values,
                ..RequestHeaders::default()
            };
        };
        let inherit =
            !profile.scopes_provider_headers() || profile.configured_credential_matches(endpoint);
        let mut configured = if inherit {
            profile.headers.clone()
        } else {
            BTreeMap::new()
        };
        if matches_model_route(profile)
            && let Some(metadata) = model.and_then(|id| {
                self.model_with_definition(
                    provider,
                    id,
                    self.definition(provider, id),
                    Some(endpoint),
                )
            })
        {
            configured.extend(metadata.headers);
        }
        RequestHeaders {
            values: configured,
            auth_header: inherit && profile.auth_header,
            env: None,
        }
    }

    #[cfg(test)]
    fn request_headers(
        &self,
        provider: &Provider,
        endpoint: &str,
        model: Option<&str>,
        token: Option<&str>,
    ) -> Result<HeaderMap> {
        self.header_settings(provider, endpoint, model)
            .static_headers(provider, token)
    }

    /// Explicit settings only; bundled chat defaults do not apply to Google.
    pub fn google_strict_tool_policy(
        &self,
        provider: &Provider,
    ) -> (Option<bool>, BTreeMap<String, bool>) {
        let Some(profile) = self.entries.get(provider.id()) else {
            return (None, BTreeMap::new());
        };
        let default = profile.compat.chat.supports_strict_mode();
        let mut models = BTreeMap::new();
        for model in &profile.models {
            if let Some(value) = model.metadata.compat.chat.supports_strict_mode() {
                models.insert(model.id.clone(), value);
            }
        }
        for (id, model) in &profile.overrides {
            if let Some(value) = model.compat.chat.supports_strict_mode() {
                models.insert(id.clone(), value);
            }
        }
        (default, models)
    }

    pub fn chat_compatibility(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> ChatCompatibility {
        let builtin = builtin_chat::find(provider.id())
            .map(|builtin| {
                ChatCompatibility::deserialize(builtin.compatibility())
                    .expect("bundled Pi chat compatibility")
            })
            .unwrap_or_default();
        let profile = self
            .entries
            .get(provider.id())
            .map(|profile| profile.compat.chat.clone())
            .unwrap_or_default();
        builtin.overlay(profile).overlay(
            model
                .map(|model| model.compat.chat.clone())
                .unwrap_or_default(),
        )
    }

    pub(super) fn responses_strict_tool_support(
        &self,
        provider: &Provider,
        adapter: Adapter,
        model: Option<&ModelMetadata>,
    ) -> bool {
        self.chat_compatibility(provider, model)
            .supports_strict_mode()
            .unwrap_or_else(|| {
                matches!(provider.id(), "openai-chatgpt" | "openai-codex")
                    || adapter == Adapter::AzureResponses
            })
    }

    fn cache_compatibility(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> ModelCompatibility {
        let base = self
            .entries
            .get(provider.id())
            .map(|profile| profile.compat.clone())
            .unwrap_or_default();
        match model {
            Some(model) => base.overlay(model.compat.clone()),
            None => base,
        }
    }

    pub fn bedrock_reasoning_replay_override(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> Option<bool> {
        self.cache_compatibility(provider, model)
            .supports_reasoning_replay
    }

    pub fn bedrock_long_cache_override(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> Option<bool> {
        self.cache_compatibility(provider, model)
            .supports_long_cache_retention
    }

    pub fn responses_mid_conversation_system_policy(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> (bool, BTreeMap<String, bool>) {
        self.responses_route_policy(
            provider,
            selected,
            explicit_endpoint,
            ChatCompatibility::supports_mid_conversation_system_messages,
        )
    }

    pub fn responses_tool_transcript_policy(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> ((bool, bool), BTreeMap<String, (bool, bool)>) {
        self.responses_route_policy(
            provider,
            selected,
            explicit_endpoint,
            ChatCompatibility::responses_tool_transcript,
        )
    }

    fn responses_route_policy<T: PartialEq + Default>(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
        capability: fn(&ChatCompatibility) -> T,
    ) -> (T, BTreeMap<String, T>) {
        let adapter = self.model_adapter(provider, selected);
        let endpoint = |id: &str| {
            explicit_endpoint
                .or_else(|| self.model_endpoint(provider, id))
                .unwrap_or_else(|| self.endpoint(provider))
        };
        let selected_endpoint = endpoint(selected);
        let default = capability(&self.chat_compatibility(provider, None));
        let overrides = self
            .entries
            .get(provider.id())
            .into_iter()
            .flat_map(|profile| profile.overrides.keys().cloned());
        let ids: BTreeSet<_> = self
            .model_ids(provider)
            .into_iter()
            .chain(overrides)
            .chain(std::iter::once(selected.into()))
            .collect();
        let models = ids
            .into_iter()
            .map(|id| {
                let same_route = self.model_adapter(provider, &id) == adapter
                    && endpoint(&id) == selected_endpoint;
                let supported = if same_route {
                    capability(
                        &self.chat_compatibility(provider, self.model(provider, &id).as_ref()),
                    )
                } else {
                    T::default()
                };
                (id, supported)
            })
            .filter(|(_, supported)| *supported != default)
            .collect();
        (default, models)
    }

    pub fn responses_effort_models(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> BTreeSet<String> {
        let endpoint = |id: &str| {
            explicit_endpoint
                .or_else(|| self.model_endpoint(provider, id))
                .unwrap_or_else(|| self.endpoint(provider))
        };
        let selected_endpoint = endpoint(selected);
        let selected_adapter = self.model_adapter(provider, selected);
        if !matches!(
            selected_adapter,
            Adapter::OpenAiResponses | Adapter::CodexResponses
        ) {
            return BTreeSet::new();
        }
        let mut ids = self.model_ids(provider);
        if !ids.iter().any(|id| id == selected) {
            ids.push(selected.into());
        }
        ids.into_iter()
            .filter(|id| {
                if self.model_adapter(provider, id) != selected_adapter
                    || endpoint(id) != selected_endpoint
                {
                    return false;
                }
                let metadata = self.model(provider, id);
                metadata
                    .as_ref()
                    .is_none_or(|model| model.reasoning != Some(false))
                    && self
                        .cache_compatibility(provider, metadata.as_ref())
                        .supports_mid_convo_effort
                        .unwrap_or(false)
            })
            .collect()
    }

    pub fn anthropic_strict_tool_support(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> bool {
        self.cache_compatibility(provider, model)
            .supports_strict_tools
            .unwrap_or(false)
    }

    /// Freeze known Anthropic model capabilities sharing the selected route.
    pub fn anthropic_strict_tool_models(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> BTreeMap<String, bool> {
        self.anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
            self.anthropic_strict_tool_support(provider, metadata)
        })
    }

    pub fn anthropic_mid_conversation_system_models(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> BTreeSet<String> {
        self.anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
            self.chat_compatibility(provider, metadata)
                .supports_mid_conversation_system_messages()
        })
        .into_iter()
        .filter_map(|(id, supported)| supported.then_some(id))
        .collect()
    }

    pub fn anthropic_thread_support(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> (Option<bool>, BTreeMap<String, bool>) {
        let default = self
            .cache_compatibility(provider, None)
            .supports_message_threads;
        let models = self
            .anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
                self.cache_compatibility(provider, metadata)
                    .supports_message_threads
            })
            .into_iter()
            .filter_map(|(id, support)| support.map(|support| (id, support)))
            .collect();
        (default, models)
    }

    pub fn anthropic_fallback_models(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> BTreeMap<String, Vec<AnthropicFallbackModel>> {
        self.anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
            self.cache_compatibility(provider, metadata)
                .allowed_fallback_models
                .unwrap_or_default()
        })
        .into_iter()
        .filter(|(_, targets)| !targets.is_empty())
        .collect()
    }

    pub fn anthropic_model_temperatures(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
        thinking: Option<&str>,
    ) -> BTreeMap<String, f64> {
        self.anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
            if self
                .cache_compatibility(provider, metadata)
                .supports_temperature
                == Some(false)
            {
                return None;
            }
            metadata?
                .sampling(thinking.unwrap_or("off"))
                .get("temperature")?
                .as_f64()
        })
        .into_iter()
        .filter_map(|(model, value)| value.map(|temperature| (model, temperature)))
        .collect()
    }

    pub fn anthropic_inline_tool_models(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> BTreeSet<String> {
        self.anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
            self.chat_compatibility(provider, metadata)
                .supports_anthropic_tool_changes()
        })
        .into_iter()
        .filter_map(|(id, supported)| supported.then_some(id))
        .collect()
    }

    pub fn anthropic_managed_effort_models(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> BTreeMap<String, bool> {
        self.anthropic_route_models(provider, selected, explicit_endpoint, |metadata| {
            self.cache_compatibility(provider, metadata)
                .supports_mid_convo_effort
                .unwrap_or(false)
        })
        .into_iter()
        .filter(|(_, supported)| *supported)
        .map(|(id, _)| {
            let can_disable = self
                .model(provider, &id)
                .is_none_or(|metadata| metadata.mapped_effort("off") != Some(None));
            (id, can_disable)
        })
        .collect()
    }

    fn anthropic_route_models<T>(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
        capability: impl Fn(Option<&ModelMetadata>) -> T,
    ) -> BTreeMap<String, T> {
        let endpoint = explicit_endpoint
            .or_else(|| self.model_endpoint(provider, selected))
            .unwrap_or_else(|| self.endpoint(provider));
        // A partial model override does not establish a routable model.
        let ids = self.model_ids(provider);
        let mut models: BTreeMap<String, T> = ids
            .into_iter()
            .filter_map(|id| {
                if self.model_adapter(provider, &id) != Adapter::Anthropic
                    || explicit_endpoint
                        .or_else(|| self.model_endpoint(provider, &id))
                        .unwrap_or_else(|| self.endpoint(provider))
                        != endpoint
                {
                    return None;
                }
                let metadata = self.model(provider, &id)?;
                let supported = capability(Some(&metadata));
                Some((id, supported))
            })
            .collect();
        // The selected model may be absent from the catalog; its provider-level
        // capability (or the default false) still applies to that selection.
        models.entry(selected.to_owned()).or_insert_with(|| {
            let metadata = self.model(provider, selected);
            capability(metadata.as_ref())
        });
        models
    }

    pub fn anthropic_eager_tool_input_policy(
        &self,
        provider: &Provider,
        selected: &str,
        explicit_endpoint: Option<&str>,
    ) -> (bool, BTreeMap<String, bool>) {
        let capability = |model: Option<&ModelMetadata>| {
            self.cache_compatibility(provider, model)
                .supports_eager_tool_input_streaming
                .unwrap_or(true)
        };
        let default = capability(None);
        let mut models =
            self.anthropic_route_models(provider, selected, explicit_endpoint, capability);
        models.retain(|_, supported| *supported != default);
        (default, models)
    }

    pub fn messages_cache_support(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> (bool, bool) {
        let compat = self.cache_compatibility(provider, model);
        (
            compat.supports_long_cache_retention.unwrap_or(true),
            compat.supports_cache_control_on_tools.unwrap_or(true),
        )
    }

    pub fn responses_max_output_tokens(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> bool {
        self.cache_compatibility(provider, model)
            .supports_max_output_tokens
            .unwrap_or(true)
    }

    pub fn responses_cache_support(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> (bool, bool) {
        let compat = self.cache_compatibility(provider, model);
        (
            compat.supports_long_cache_retention.unwrap_or(true),
            compat.supports_explicit_prompt_cache_mode.unwrap_or(false),
        )
    }

    pub fn responses_prompt_cache_key_enabled(
        &self,
        provider: &Provider,
        model: Option<&ModelMetadata>,
    ) -> bool {
        !matches!(
            self.cache_compatibility(provider, model)
                .prompt_cache_key_mode,
            Some(PromptCacheKeyMode::Disabled)
        )
    }

    pub fn chat_prompt_cache_policy(
        &self,
        provider: &Provider,
        model_id: &str,
        model: Option<&ModelMetadata>,
        endpoint: &str,
        long_requested: bool,
    ) -> (bool, bool) {
        let compat = self.cache_compatibility(provider, model);
        let raw = self
            .entries
            .get(provider.id())
            .and_then(|profile| {
                let selected = profile
                    .model_endpoints
                    .get(model_id)
                    .map_or(profile.endpoint.as_str(), String::as_str);
                if selected != endpoint {
                    return None;
                }
                profile
                    .models
                    .iter()
                    .find(|item| item.id == model_id)
                    .and_then(|item| item.base_url.as_deref())
                    .or(profile.base_url.as_deref())
            })
            .unwrap_or(endpoint);
        let long_supported = compat.supports_long_cache_retention.unwrap_or_else(|| {
            provider != &Provider::Ollama
                && !matches!(
                    provider.id(),
                    "together"
                        | "cloudflare-workers-ai"
                        | "cloudflare-ai-gateway"
                        | "nvidia"
                        | "ant-ling"
                )
                && ![
                    "api.together.ai",
                    "api.together.xyz",
                    "api.cloudflare.com",
                    "gateway.ai.cloudflare.com",
                    "integrate.api.nvidia.com",
                    "api.ant-ling.com",
                ]
                .iter()
                .any(|needle| raw.contains(needle))
        });
        let long = long_requested && long_supported;
        let key_enabled = match compat
            .prompt_cache_key_mode
            .unwrap_or(PromptCacheKeyMode::Auto)
        {
            PromptCacheKeyMode::Disabled => false,
            PromptCacheKeyMode::Enabled => true,
            PromptCacheKeyMode::Auto => raw.contains("api.openai.com") || long,
        };
        (key_enabled, long)
    }

    pub fn chat_cache_support(
        &self,
        provider: &Provider,
        model_id: &str,
        model: Option<&ModelMetadata>,
    ) -> Option<bool> {
        let compat = self.cache_compatibility(provider, model);
        let enabled = compat.cache_control_format.is_some()
            || (provider.id() == "openrouter" && model_id.starts_with("anthropic/"));
        enabled.then(|| {
            compat.supports_long_cache_retention.unwrap_or_else(|| {
                !matches!(
                    provider.id(),
                    "together"
                        | "cloudflare-workers-ai"
                        | "cloudflare-ai-gateway"
                        | "nvidia"
                        | "ant-ling"
                )
            })
        })
    }

    pub fn session_affinity(
        &self,
        provider: &Provider,
        model: &str,
        endpoint: &str,
    ) -> &'static [&'static str] {
        let adapter = self.model_adapter(provider, model);
        if adapter == Adapter::MistralConversations {
            return &["x-affinity"];
        }
        let opencode = matches!(provider.id(), "opencode" | "opencode-go");
        let routing: &'static [&'static str] = if opencode {
            &["x-opencode-session"]
        } else {
            &[]
        };
        if !matches!(
            adapter,
            Adapter::Anthropic
                | Adapter::ChatCompletions
                | Adapter::OpenAiResponses
                | Adapter::CodexResponses
        ) || matches!(provider.id(), "openai-chatgpt" | "azure")
        {
            return routing;
        }
        let profile = self
            .entries
            .get(provider.id())
            .map(|profile| &profile.compat);
        let metadata = self.model(provider, model);
        let model_compat = metadata.as_ref().map(|model| &model.compat);
        let openrouter = provider.id() == "openrouter"
            || if adapter == Adapter::OpenAiResponses {
                let raw = self.entries.get(provider.id()).and_then(|profile| {
                    let selected = profile
                        .model_endpoints
                        .get(model)
                        .map_or(profile.endpoint.as_str(), String::as_str);
                    if selected != endpoint {
                        return None;
                    }
                    profile
                        .models
                        .iter()
                        .find(|item| item.id == model)
                        .and_then(|item| item.base_url.as_deref())
                        .or(profile.base_url.as_deref())
                });
                raw.unwrap_or(endpoint).contains("openrouter.ai")
            } else {
                reqwest::Url::parse(endpoint)
                    .ok()
                    .is_some_and(|url| url.host_str() == Some("openrouter.ai"))
            };
        let send = model_compat
            .and_then(|compat| compat.send_session_affinity_headers)
            .or_else(|| profile.and_then(|compat| compat.send_session_affinity_headers))
            .unwrap_or(
                openrouter || matches!(adapter, Adapter::OpenAiResponses | Adapter::CodexResponses),
            );
        if !send {
            return routing;
        }
        let format = model_compat
            .and_then(|compat| compat.session_affinity_format)
            .or_else(|| profile.and_then(|compat| compat.session_affinity_format))
            .unwrap_or(if openrouter {
                AffinityFormat::Openrouter
            } else {
                AffinityFormat::Openai
            });
        match (adapter, format) {
            (_, AffinityFormat::Openrouter) if opencode => &["x-opencode-session", "x-session-id"],
            (Adapter::OpenAiResponses, AffinityFormat::Openai) if opencode => {
                &["x-opencode-session", "session-id", "x-client-request-id"]
            }
            (Adapter::OpenAiResponses, AffinityFormat::OpenaiNosession) if opencode => {
                &["x-opencode-session", "x-client-request-id"]
            }
            (Adapter::Anthropic, _) if opencode => &["x-opencode-session", "x-session-affinity"],
            (_, AffinityFormat::Openai) if opencode => &[
                "x-opencode-session",
                "session_id",
                "x-client-request-id",
                "x-session-affinity",
            ],
            (_, AffinityFormat::OpenaiNosession) if opencode => &[
                "x-opencode-session",
                "x-client-request-id",
                "x-session-affinity",
            ],
            (_, AffinityFormat::Openrouter) => &["x-session-id"],
            (Adapter::OpenAiResponses | Adapter::CodexResponses, AffinityFormat::Openai) => {
                &["session-id", "x-client-request-id"]
            }
            (
                Adapter::OpenAiResponses | Adapter::CodexResponses,
                AffinityFormat::OpenaiNosession,
            ) => &["x-client-request-id"],
            (Adapter::Anthropic, _) => &["x-session-affinity"],
            (_, AffinityFormat::Openai) => {
                &["session_id", "x-client-request-id", "x-session-affinity"]
            }
            (_, AffinityFormat::OpenaiNosession) => &["x-client-request-id", "x-session-affinity"],
        }
    }

    pub(super) fn configured_model_ids(&self, provider: &Provider) -> impl Iterator<Item = &str> {
        self.entries
            .get(provider.id())
            .into_iter()
            .flat_map(|profile| profile.models.iter().map(|model| model.id.as_str()))
    }

    pub(super) fn model_overrides(
        &self,
        provider: &Provider,
    ) -> impl Iterator<Item = (&str, &ModelMetadata)> {
        self.entries
            .get(provider.id())
            .into_iter()
            .flat_map(|profile| {
                profile
                    .overrides
                    .iter()
                    .map(|(id, metadata)| (id.as_str(), metadata))
            })
    }

    pub(super) fn has_model_override(&self, provider: &Provider, id: &str) -> bool {
        self.entries
            .get(provider.id())
            .is_some_and(|profile| profile.overrides.contains_key(id))
    }

    pub(super) fn openrouter_snapshot(&self) -> Option<&Value> {
        self.openrouter_catalog.as_ref().map(|catalog| &catalog.snapshot)
    }

    pub(super) fn has_openrouter_catalog(&self) -> bool {
        self.openrouter_catalog.is_some()
    }

    fn bundled_models(&self, provider: &Provider) -> &[ConfiguredModel] {
        if provider.id() == "openrouter"
            && let Some(catalog) = &self.openrouter_catalog
        {
            return &catalog.models;
        }
        if provider.id() == "openai" && provider.adapter() != Adapter::OpenAiResponses {
            return &[];
        }
        BUILTIN_MODELS.get(provider.id()).map_or(&[], Vec::as_slice)
    }

    fn folded_bundled_model(&self, provider: &Provider, id: &str) -> Option<&ConfiguredModel> {
        let mut matches = self
            .bundled_models(provider)
            .iter()
            .filter(|model| model.id.eq_ignore_ascii_case(id));
        let model = matches.next()?;
        matches.next().is_none().then_some(model)
    }

    pub(super) fn has_folded_bundled_model(&self, provider: &Provider, id: &str) -> bool {
        self.folded_bundled_model(provider, id).is_some()
    }

    pub fn model_ids(&self, provider: &Provider) -> Vec<String> {
        if provider.is_google_ai_ultra() && !self.google_ai_ultra_enabled {
            return Vec::new();
        }
        if provider.is_extension() && !self.extension_providers.contains_key(provider.id()) {
            return Vec::new();
        }
        let mut ids: Vec<_> = self
            .configured_model_ids(provider)
            .map(str::to_owned)
            .collect();
        let configured: BTreeSet<_> = ids.iter().cloned().collect();
        ids.extend(
            self.bundled_models(provider)
                .iter()
                .filter(|model| !configured.contains(&model.id))
                .map(|model| model.id.clone()),
        );
        ids
    }

    fn definition(&self, provider: &Provider, id: &str) -> Option<&ConfiguredModel> {
        if provider.is_google_ai_ultra() && !self.google_ai_ultra_enabled {
            return None;
        }
        if provider.is_extension() && !self.extension_providers.contains_key(provider.id()) {
            return None;
        }
        self.entries
            .get(provider.id())
            .and_then(|profile| profile.models.iter().find(|model| model.id == id))
            .or_else(|| {
                self.bundled_models(provider)
                    .iter()
                    .find(|model| model.id == id)
            })
    }

    pub(super) fn has_model_definition(&self, provider: &Provider, id: &str) -> bool {
        self.definition(provider, id).is_some()
    }

    pub fn model_adapter(&self, provider: &Provider, model: &str) -> Adapter {
        self.definition(provider, model)
            .or_else(|| {
                // Explicit or saved references can still be routed outside
                // discovery. Keep their adapter paired with the existing endpoint.
                if provider.id() != "openrouter" || self.openrouter_catalog.is_none() {
                    return None;
                }
                BUILTIN_MODELS["openrouter"]
                    .iter()
                    .find(|item| item.id == model)
            })
            .and_then(|model| model.api.as_deref())
            .and_then(Adapter::named)
            .unwrap_or_else(|| provider.adapter())
    }

    pub(super) fn model_rank(&self, provider: &Provider, id: &str) -> f64 {
        self.entries
            .get(provider.id())
            .and_then(|profile| profile.overrides.get(id))
            .and_then(|metadata| metadata.rank)
            .or_else(|| {
                self.definition(provider, id)
                    .and_then(|model| model.metadata.rank)
            })
            .unwrap_or_default()
    }

    pub fn model(&self, provider: &Provider, id: &str) -> Option<ModelMetadata> {
        self.model_with_definition(provider, id, self.definition(provider, id), None)
    }

    pub(super) fn model_for_endpoint(
        &self,
        provider: &Provider,
        id: &str,
        endpoint: &str,
    ) -> Option<ModelMetadata> {
        let definition = self
            .definition_for_endpoint(provider, id, endpoint)
            .or_else(|| {
                let saved = self.relay_override_source(provider, id, endpoint)?;
                self.definition_for_endpoint(provider, saved, endpoint)
                    .or_else(|| self.folded_bundled_model(provider, saved))
            });
        self.model_with_definition(provider, id, definition, Some(endpoint))
    }

    pub(super) fn has_model_definition_for_endpoint(
        &self,
        provider: &Provider,
        id: &str,
        endpoint: &str,
    ) -> bool {
        self.definition_for_endpoint(provider, id, endpoint)
            .is_some()
    }

    fn definition_for_endpoint(
        &self,
        provider: &Provider,
        id: &str,
        endpoint: &str,
    ) -> Option<&ConfiguredModel> {
        self.definition(provider, id).or_else(|| {
            if !super::model_selection::is_qwen_token_plan(provider)
                || provider.adapter() != Adapter::ChatCompletions
                || endpoint.is_empty()
                || builtin_chat::find(provider.id())?.is_official_endpoint(endpoint)
            {
                return None;
            }
            let canonical = super::model_selection::retired_builtin_model_id(provider, id)?;
            QWEN_RELAY_MODELS.iter().find(|model| model.id == canonical)
        })
    }

    pub(super) fn relay_override_source(
        &self,
        provider: &Provider,
        id: &str,
        endpoint: &str,
    ) -> Option<&str> {
        let alias = self.relay_model_override.as_ref()?;
        (alias.provider == provider.id()
            && alias.endpoint == endpoint
            && alias.advertised == id
            && super::model_selection::is_qwen_token_plan(provider)
            && !self.configured_model_ids(provider).any(|model| model == id))
        .then_some(alias.saved.as_str())
    }

    fn model_with_definition(
        &self,
        provider: &Provider,
        id: &str,
        definition: Option<&ConfiguredModel>,
        endpoint: Option<&str>,
    ) -> Option<ModelMetadata> {
        let profile = self.entries.get(provider.id());
        let adapter = self.model_adapter(provider, id);
        let interactions_levels = (adapter == Adapter::GoogleInteractions)
            .then(|| pi_rs::google::interactions_thinking_levels(id))
            .flatten();
        let mut model = definition.map(|model| {
            let mut metadata = model.metadata.clone();
            if interactions_levels.is_some() {
                metadata.reasoning.get_or_insert(true);
            }
            metadata.with_model_defaults()
        });
        // Pi applies provider compatibility over bundled model defaults, while
        // explicitly configured models and modelOverrides take precedence.
        if let (Some(profile), Some(model)) = (profile, &mut model)
            && !profile.models.iter().any(|configured| configured.id == id)
        {
            model.compat = model.compat.clone().overlay(profile.compat.clone());
        }
        if let Some(profile) = profile {
            if let Some(saved_overrides) = endpoint
                .and_then(|endpoint| self.relay_override_source(provider, id, endpoint))
                .and_then(|saved| profile.overrides.get(saved))
            {
                // Inherit model fields from the saved ID on the same route.
                model = Some(model.unwrap_or_default().overlay_metadata(saved_overrides));
            }
            if let Some(overrides) = profile.overrides.get(id) {
                let mut metadata = model.unwrap_or_default().overlay_metadata(overrides);
                metadata.headers.extend(overrides.headers.clone());
                model = Some(metadata);
            }
        }
        let mut model = model?;
        // A named Azure relay may declare only reasoning capability. Keep a
        // model-specific map when the same ID has one in the Azure catalog.
        if adapter == Adapter::AzureResponses
            && model.thinking_level_map.is_empty()
            && let Some(configured) = BUILTIN_MODELS
                .get("azure")
                .and_then(|models| models.iter().find(|model| model.id == id))
        {
            model
                .thinking_level_map
                .clone_from(&configured.metadata.thinking_level_map);
        }
        if let Some(levels) = interactions_levels {
            model.reasoning.get_or_insert(true);
            for &level in super::model_thinking_levels::LEVELS {
                if levels.contains(&level) {
                    model
                        .thinking_level_map
                        .entry(level.into())
                        .or_insert_with(|| Some(level.into()));
                } else {
                    model.thinking_level_map.insert(level.into(), None);
                }
            }
        }
        Some(model)
    }
}

fn parse_azure_deployments(mapping: &str) -> BTreeMap<String, String> {
    mapping
        .split(',')
        .filter_map(|entry| {
            let mut pair = entry.split('=').map(str::trim);
            let model = pair.next()?;
            let deployment = pair.next()?;
            (!model.is_empty() && !deployment.is_empty()).then(|| (model.into(), deployment.into()))
        })
        .collect()
}

fn endpoint_from_base(provider: &Provider, adapter: Adapter, base: &str) -> Result<String> {
    let invalid = || Error::Config(format!("invalid models.json baseUrl for {}", provider.id()));
    if provider.id() == "cloudflare-ai-gateway"
        && let Some(endpoint) = super::cloudflare_gateway::Route::from_endpoint(base)
            .and_then(|route| route.endpoint(adapter))
    {
        return Ok(endpoint);
    }

    let mut url = reqwest::Url::parse(base).map_err(|_| invalid())?;
    let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }

    let suffix = match adapter {
        Adapter::CodexResponses => {
            let path = url.path().trim_end_matches('/');
            let normalized = if path.ends_with("/codex/responses") || path.ends_with("/responses") {
                path.to_owned()
            } else if path.ends_with("/codex") {
                format!("{path}/responses")
            } else {
                format!("{path}/codex/responses")
            };
            url.set_path(&normalized);
            return Ok(url.to_string());
        }
        Adapter::ChatCompletions | Adapter::MistralConversations => "/chat/completions",
        Adapter::OpenAiResponses | Adapter::AzureResponses => "/responses",
        Adapter::Anthropic | Adapter::PiMessages => "/messages",
        Adapter::Bedrock | Adapter::Extension => return Ok(url.to_string()),
        Adapter::GoogleVertex => {
            let mut segments = base.trim_end_matches('/').rsplit('/');
            let has_version = segments.any(|part| {
                part.strip_prefix('v').is_some_and(|rest| {
                    !rest.is_empty()
                        && rest.split_once("beta").map_or(
                            rest.bytes().all(|byte| byte.is_ascii_digit()),
                            |(version, beta)| {
                                !version.is_empty()
                                    && version.bytes().all(|byte| byte.is_ascii_digit())
                                    && beta.bytes().all(|byte| byte.is_ascii_digit())
                            },
                        )
                })
            });
            if !has_version {
                url.path_segments_mut()
                    .map_err(|_| invalid())?
                    .pop_if_empty()
                    .push("v1");
            }
            return Ok(url.to_string());
        }
        Adapter::Google | Adapter::GoogleInteractions => {
            if url.path() == "/" {
                url.set_path("/v1beta");
            }
            return Ok(url.to_string());
        }
    };
    let path = url.path().trim_end_matches('/');
    let azure_host = (provider.id() == "azure" || adapter == Adapter::AzureResponses)
        && url.host_str().is_some_and(|host| {
            [
                ".openai.azure.com",
                ".cognitiveservices.azure.com",
                ".ai.azure.com",
            ]
            .into_iter()
            .any(|domain| host.ends_with(domain))
        });
    let path = if azure_host && matches!(path, "" | "/openai" | "/openai/v1/responses") {
        format!("/openai/v1{suffix}")
    } else if path.ends_with(suffix) {
        path.to_owned()
    } else if adapter == Adapter::Anthropic
        && url.host_str() == Some("opencode.ai")
        && matches!(
            (provider.id(), path),
            ("opencode", "/inference/anthropic") | ("opencode-go", "/inference/go/anthropic")
        )
    {
        format!("{path}/v1{suffix}")
    } else if path.is_empty()
        && provider.id() == "deepseek"
        && url.host_str() == Some("api.deepseek.com")
    {
        suffix.to_owned()
    } else if path.is_empty() && adapter != Adapter::PiMessages {
        format!("/v1{suffix}")
    } else {
        format!("{path}{suffix}")
    };
    url.set_path(&path);
    Ok(url.to_string())
}

pub(super) fn expand_value_with_env(
    value: &str,
    env: Option<&serde_json::Map<String, Value>>,
) -> Option<String> {
    pi_rs_coding_agent::auth_factory::expand_config_value(value, usize::MAX, |name| {
        env.and_then(|env| env.get(name))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| std::env::var(name).ok())
    })
    .ok()
    .flatten()
}

pub(super) fn validate_headers(
    headers: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut result = BTreeMap::new();
    for (key, value) in headers {
        let key = HeaderName::from_bytes(key.as_bytes())
            .map_err(|_| Error::Config("invalid model header name".into()))?;
        if matches!(
            key.as_str(),
            "host"
                | "content-length"
                | "transfer-encoding"
                | "connection"
                | "proxy-authorization"
                | "proxy-connection"
                | "te"
                | "upgrade"
                | "trailer"
        ) {
            return Err(Error::Config(format!(
                "model header {key} is managed by the HTTP transport"
            )));
        }
        if result.insert(key.as_str().to_owned(), value).is_some() {
            return Err(Error::Config(format!("duplicate model header {key}")));
        }
    }
    Ok(result)
}

fn sensitive_header(name: &str, value: &str) -> Result<HeaderValue> {
    let mut value = HeaderValue::from_str(value)
        .map_err(|_| Error::Config(format!("invalid value for model header {name}")))?;
    value.set_sensitive(true);
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use serde_json::json;

    #[tokio::test]
    async fn catalog_fallback_verifies_saved_model_on_its_loopback_route() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut request = String::new();
            loop {
                let mut line = String::new();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                request.push_str(&line);
            }
            assert!(request.starts_with("GET /v1/models HTTP/1.1\r\n"));
            assert!(!request.to_ascii_lowercase().contains("authorization:"));
            let body = r#"{"data":[{"id":"fixture-custom:7b"}]}"#;
            socket.get_mut().write_all(format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                ).as_bytes()).await.unwrap();
        });
        let mut args = super::super::Cli::parse_from(["pi", "--offline"]);
        args.provider = Provider::Ollama;
        args.model_keys = crate::model_auth::Keys::parse(&json!({
            "ollama":{"type":"api_key","key":"synthetic-recovery-token","endpoint":endpoint}
        }));
        args.endpoint = endpoint;
        args.model = "fixture-custom:7b".into();
        args.model_profiles.warning = Some("fixture invalid file".into());
        assert_eq!(
            args.configured_model_credential(&args.provider, &args.endpoint)
                .as_ref()
                .and_then(crate::model_auth::Credential::literal),
            Some("synthetic-recovery-token")
        );
        assert!(args.model_scope.is_empty());
        assert!(!args.saved_model_route_available(&args.provider, &args.model));
        args.verify_saved_model_route().await.unwrap();
        assert!(args.saved_model_route_available(&args.provider, &args.model));
        let catalog = args.fallback_scope_catalog(&args.provider, None);
        let (scope, _) = crate::model_selection::scoped_choices(
            ["openai/gpt-4.1", "ollama/fixture-custom:7b"],
            &[catalog],
        );
        assert_eq!(scope.len(), 1);
        assert_eq!(scope[0].provider, Provider::Ollama);
        assert_eq!(scope[0].model, args.model);
        let mut available = scope;
        available.push(crate::model_selection::ScopedChoice {
            provider: Provider::named("openai").unwrap(),
            model: "gpt-4.1".into(),
            thinking: None,
        });
        assert!(crate::model_selection::next_model(&args, &available, false).is_none());

        args.model = "fixture-custom".into();
        assert!(args.verify_saved_model_route().await.is_err());
        server.await.unwrap();

        args.model = "fixture-custom:7b".into();
        args.endpoint = "http://127.0.0.1:1/v1/chat/completions".into();
        assert!(!args.saved_model_route_available(&args.provider, &args.model));
        assert!(
            args.fallback_scope_catalog(&args.provider, None)
                .models
                .is_empty()
        );
    }

    #[test]
    fn malformed_models_json_does_not_replace_authorized_routes() {
        let fallback = Profiles {
            warning: Some("fixture invalid file".into()),
            ..Profiles::default()
        };
        let provider = Provider::Anthropic;
        for profile in [
            json!({"baseUrl": "https://relay.example.test"}),
            json!({"apiKey": "fixture-key"}),
            json!({"headers": {"x-api-key": "fixture-header"}}),
        ] {
            let previous = Profiles::parse(&json!({"providers": {"anthropic": profile}})).unwrap();
            let mut args = super::super::Cli::parse_from(["pi", "--offline"]);
            args.provider = provider.clone();
            args.model = "claude-opus-4-6".into();
            args.endpoint = previous.endpoint(&provider).to_owned();
            args.model_profiles = previous.clone();

            let error = args.apply_model_profiles(fallback.clone()).unwrap_err();
            assert!(error.to_string().contains("cannot replace model route"));
            assert_eq!(args.model_profiles.revision(), previous.revision());

            args.model_scope
                .push(super::super::model_selection::ScopedChoice {
                    provider: provider.clone(),
                    model: args.model.clone(),
                    thinking: None,
                });
            args.provider = Provider::Ollama;
            args.endpoint = previous.endpoint(&args.provider).to_owned();
            let error = args.apply_model_profiles(fallback.clone()).unwrap_err();
            assert!(error.to_string().contains("cannot replace model route"));
            assert_eq!(args.model_profiles.revision(), previous.revision());
        }
    }

    #[test]
    fn malformed_models_json_preserves_saved_authorization_on_an_explicit_endpoint() {
        let previous =
            Profiles::parse(&json!({"providers":{"azure":{"baseUrl":"http://127.0.0.1:1"}}}))
                .unwrap();
        let provider = previous.provider("azure").unwrap();
        let endpoint = previous.endpoint(&provider);
        let fallback = Profiles {
            warning: Some("fixture invalid file".into()),
            ..Profiles::default()
        };
        assert_eq!(fallback.provider("azure").as_ref(), Some(&provider));
        assert_eq!(
            fallback.model_adapter(&provider, "fixture"),
            previous.model_adapter(&provider, "fixture")
        );
        for saved in [
            json!({"type":"api_key", "key":"fixture-key"}),
            json!({"type":"api_key", "env":{"FIXTURE_ACCOUNT":"fixture"}}),
        ] {
            let mut args = super::super::Cli::parse_from(["pi", "--offline"]);
            args.provider = provider.clone();
            args.model = "fixture".into();
            args.model_profiles = previous.clone();
            args.model_keys = super::super::model_auth::Keys::parse(&json!({"azure":saved}));
            args.endpoint_explicit = true;
            args.initial_connection = Some((provider.clone(), endpoint.into()));
            args.endpoint = endpoint.into();

            let error = args.apply_model_profiles(fallback.clone()).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("cannot replace model route azure/fixture")
            );
            assert_eq!(args.model_profiles.revision(), previous.revision());
        }
    }

    #[test]
    fn malformed_models_json_preserves_an_inactive_explicit_model_route() {
        let previous = Profiles::parse(&json!({
            "providers":{"anthropic":{"models":[{"id":"fixture","baseUrl":"http://127.0.0.1:1"}]}}
        }))
        .unwrap();
        let provider = Provider::Anthropic;
        let mut args = super::super::Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = previous.clone();
        args.provider = provider.clone();
        args.endpoint = previous.endpoint(&provider).into();
        args.model = "claude-opus-4-6".into();
        args.cli_selection = Some(super::super::InitialSelection {
            provider,
            endpoint: args.endpoint.clone(),
            model: "fixture".into(),
            relay_model_override: None,
        });
        let fallback = Profiles {
            warning: Some("fixture invalid file".into()),
            ..Profiles::default()
        };
        let error = args.apply_model_profiles(fallback).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot replace model route anthropic/fixture")
        );
        assert_eq!(args.model_profiles.revision(), previous.revision());
    }

    #[test]
    fn google_catalogs_and_vertex_model_endpoints_match_upstream() {
        let profiles = Profiles::parse(&json!({"providers":{"google-vertex":{
            "baseUrl":"https://relay.example/forward",
            "models":[{"id":"custom","baseUrl":"https://relay.example/v1beta1"}]
        }}}))
        .unwrap();
        let provider = profiles.provider("google-vertex").unwrap();
        assert_eq!(provider.adapter(), Adapter::GoogleVertex);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://relay.example/forward/v1"
        );
        assert_eq!(
            profiles.model_endpoint(&provider, "custom"),
            Some("https://relay.example/v1beta1")
        );
        assert_eq!(profiles.model_ids(&provider).len(), 18);
        assert_eq!(
            Profiles::default().model_ids(&provider)[0],
            "gemini-3.1-pro-preview"
        );
        let default = Profiles::default();
        assert_eq!(default.model_ids(&Provider::Google).len(), 26);
        assert_eq!(default.model_ids(&provider).len(), 17);
        for (provider, adapter) in [
            (&Provider::Google, Adapter::Google),
            (&provider, Adapter::GoogleVertex),
        ] {
            let small_output = if adapter == Adapter::Google {
                32_768
            } else {
                65_536
            };
            for (id, cap) in [
                ("gemini-4-argon", small_output),
                ("gemini-4-carbon", small_output),
                ("gemini-4-hydrogen", 65_536),
                ("gemini-4-neon", 65_536),
            ] {
                assert_eq!(default.model_adapter(provider, id), adapter);
                let model = default.model(provider, id).unwrap();
                assert_eq!(model.context_window, Some(1_048_576));
                assert_eq!(model.max_tokens, Some(cap));
                assert_eq!(model.supports_images(), Some(true));
                assert!(model.levels(adapter).unwrap().contains(&"medium".into()));
            }
        }
        for provider in [&Provider::Google, &provider] {
            let id = "gemini-robotics-er-2-preview";
            assert!(default.model_ids(provider).iter().any(|model| model == id));
            let model = default.model(provider, id).unwrap();
            assert_eq!(model.context_window, Some(131_072));
            assert_eq!(model.max_tokens, Some(65_536));
            assert_eq!(model.reasoning, Some(true));
            assert_eq!(model.supports_images(), Some(true));
        }
    }

    #[test]
    fn google_ai_ultra_catalog_is_opt_in_and_cannot_be_redefined() {
        let provider = Provider::google_ai_ultra();
        let disabled = Profiles::parse_with_provider_environment(&json!({}), None, None, |name| {
            (name == "PI_GOOGLE_AI_ULTRA_CLIENT_ID").then(|| "fixture-client".into())
        })
        .unwrap();
        assert!(disabled.provider(AI_ULTRA_PROVIDER_ID).is_none());
        assert!(
            !disabled
                .providers()
                .any(|provider| provider.is_google_ai_ultra())
        );
        assert!(disabled.model_ids(&provider).is_empty());

        let env = |name: &str| match name {
            "PI_GOOGLE_AI_ULTRA_CLIENT_ID" => Some("fixture-client".into()),
            "PI_GOOGLE_AI_ULTRA_CLIENT_SECRET" => Some("fixture-secret".into()),
            _ => None,
        };
        let enabled =
            Profiles::parse_with_provider_environment(&json!({}), None, None, env).unwrap();
        assert_eq!(enabled.provider("GOOGLE-AI-ULTRA"), Some(provider.clone()));
        assert_eq!(enabled.endpoint(&provider), pi_rs::google::DEFAULT_ENDPOINT);
        let models = enabled.model_ids(&provider);
        assert_eq!(
            models,
            ai_ultra_models()
                .iter()
                .map(|model| model.id)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            super::super::model_selection::default_for_provider(&provider, &models)
                .map(String::as_str),
            Some(pi_rs::google::AI_ULTRA_DEFAULT_MODEL),
        );
        for model in ai_ultra_models() {
            assert_eq!(
                enabled.model_adapter(&provider, model.id),
                Adapter::GoogleInteractions
            );
            let metadata = enabled.model(&provider, model.id).unwrap();
            assert_eq!(metadata.name.as_deref(), Some(model.name));
            assert_eq!(metadata.context_window, Some(AI_ULTRA_CONTEXT_WINDOW));
            assert_eq!(metadata.max_tokens, Some(AI_ULTRA_MAX_TOKENS));
            assert_eq!(
                metadata.levels(Adapter::GoogleInteractions).unwrap(),
                model.thinking_levels
            );
            let limits = metadata.input_limits().unwrap();
            assert_eq!(limits.max_request_bytes, Some(AI_ULTRA_MAX_REQUEST_BYTES));
            assert_eq!(
                limits.images.unwrap().max_per_request,
                Some(AI_ULTRA_MAX_IMAGES.into())
            );
        }

        let tampered = json!({"providers":{
            "Google-AI-Ultra": {
                "api":"openai-completions",
                "baseUrl":"https://relay.example/v1",
                "apiKey":"!false",
                "models":[{"id":"injected"}]
            },
            "fixture": {
                "api":"openai-completions",
                "baseUrl":"https://fixture.example/v1",
                "models":[{"id":"fixture-model"}]
            }
        }});
        let profiles =
            Profiles::parse_with_provider_environment(&tampered, None, None, env).unwrap();
        assert_eq!(
            profiles.endpoint(&provider),
            pi_rs::google::DEFAULT_ENDPOINT
        );
        assert_eq!(profiles.model_ids(&provider), models);
        assert!(profiles.check_google_ai_ultra_configuration().is_err());
        assert_eq!(
            profiles.model_ids(&profiles.provider("fixture").unwrap()),
            ["fixture-model"]
        );
    }

    #[test]
    fn service_tier_scales_all_catalog_cost_components() {
        let price: ChatPrice = serde_json::from_value(json!({
            "input":10, "output":20, "cacheRead":2, "cacheWrite":4
        }))
        .unwrap();
        let usage = pi_rs::Usage {
            input_tokens: 1_000_000,
            output_tokens: 100_000,
        };
        for (tier, multiplier) in [(None, 1.0), (Some(0.5), 0.5), (Some(2.5), 2.5)] {
            let metadata = pi_rs::ModelMetadata {
                cached_input_tokens: Some(200_000),
                cache_creation_input_tokens: Some(300_000),
                catalog_cost_multiplier: tier.and_then(serde_json::Number::from_f64),
                ..Default::default()
            };
            let cost = price.estimate(usage, &metadata).unwrap();
            for (actual, base) in [
                (cost.input, 5.0),
                (cost.output, 2.0),
                (cost.cache_read, 0.4),
                (cost.cache_write, 1.2),
            ] {
                assert!((actual.as_f64().unwrap() - base * multiplier).abs() < 1e-10);
            }
        }
    }

    #[test]
    fn cloudflare_worker_chats_and_classifiers_keep_saved_account_scope() {
        let keys = super::super::model_auth::Keys::parse(&json!({
            "cloudflare-workers-ai":{
                "type":"api_key", "key":"fixture","env":{"CLOUDFLARE_ACCOUNT_ID":"mine"}
            }
        }));
        let profiles =
            Profiles::parse_with_cloudflare_account(&json!({}), keys.cloudflare_chat_account())
                .unwrap();
        let provider = profiles.provider("cloudflare-workers-ai").unwrap();
        let endpoint = profiles.endpoint(&provider);
        assert_eq!(
            endpoint,
            "https://api.cloudflare.com/client/v4/accounts/mine/ai/v1/chat/completions"
        );
        assert_eq!(profiles.model_ids(&provider).len(), 20);
        assert_eq!(profiles.model_ids(&provider)[0], "@cf/moonshotai/kimi-k2.6");
        let inkling = "@cf/thinkingmachines/inkling-2-small";
        assert!(
            profiles
                .model_ids(&provider)
                .iter()
                .any(|model| model == inkling)
        );
        assert_eq!(
            profiles.model_adapter(&provider, inkling),
            Adapter::ChatCompletions
        );
        let model = profiles.model(&provider, inkling).unwrap();
        assert_eq!(model.context_window, Some(1_048_576));
        assert_eq!(model.max_tokens, Some(1_048_576));
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(
            keys.custom_credential(&provider, endpoint, &profiles)
                .and_then(|key| key.literal()),
            Some("fixture")
        );
        assert!(
            keys.operation_credential(
                "cloudflare-workers-ai",
                "https://api.cloudflare.com/client/v4/accounts/mine/ai/run",
                true
            )
            .is_some()
        );
        assert!(
            keys.operation_credential(
                "cloudflare-workers-ai",
                "https://api.cloudflare.com/client/v4/accounts/other/ai/run",
                true
            )
            .is_some()
        );

        let other = Profiles::parse(&json!({"providers":{"cloudflare-workers-ai":{
            "baseUrl":"https://api.cloudflare.com/client/v4/accounts/other/ai/v1"
        }}}))
        .unwrap();
        assert!(
            keys.custom_credential(&provider, other.endpoint(&provider), &other)
                .is_none()
        );
        assert!(
            keys.environment(&provider, other.endpoint(&provider), &other)
                .is_none()
        );
    }

    #[test]
    fn cloudflare_classifier_only_api_does_not_override_chat_api() {
        let profiles = Profiles::parse(&json!({"providers":{"cloudflare-workers-ai":{
            "baseUrl":"https://api.cloudflare.com/client/v4/accounts/mine/ai",
            "api":"cloudflare-workers-ai-system-one","apiKey":"classifier-only",
            "models":[{"id":"typesafe/jev","type":"classifier"}]
        }}}))
        .unwrap();
        let provider = profiles.provider("cloudflare-workers-ai").unwrap();
        let endpoint = profiles.endpoint(&provider);
        assert_eq!(
            endpoint,
            "https://api.cloudflare.com/client/v4/accounts/mine/ai/v1/chat/completions"
        );
        assert!(profiles.credential(&provider, endpoint).is_none());
        assert_eq!(profiles.model_ids(&provider).len(), 20);
    }

    #[test]
    fn cloudflare_chat_models_survive_a_custom_classifier_route() {
        let profiles = Profiles::parse_with_cloudflare_account(
            &json!({"providers":{"cloudflare-workers-ai":{
                "baseUrl":"https://classifiers.example/v1",
                "api":"cloudflare-workers-ai-system-one","apiKey":"classifier-only",
                "models":[
                    {"id":"typesafe/jev","type":"classifier"},
                    {"id":"custom-chat","api":"openai-completions","name":"Custom chat"}
                ]
            }}}),
            Some("mine"),
        )
        .unwrap();
        let provider = profiles.provider("cloudflare-workers-ai").unwrap();
        let endpoint = profiles.endpoint(&provider);
        assert_eq!(
            endpoint,
            "https://api.cloudflare.com/client/v4/accounts/mine/ai/v1/chat/completions"
        );
        assert!(profiles.credential(&provider, endpoint).is_none());
        assert!(
            profiles
                .model_ids(&provider)
                .contains(&"custom-chat".to_owned())
        );
    }

    #[test]
    fn baseten_inferred_classifier_credentials_do_not_apply_to_official_chat() {
        let profiles = Profiles::parse(&json!({"providers":{"baseten":{
            "apiKey":"classified","headers":{"x-provider-secret":"value"},
            "models":[{"id":"custom","type":"classifier","api":"typesafe-system-one",
                       "baseUrl":"https://classifiers.example/v1"}]
        }}}))
        .unwrap();
        let provider = profiles.provider("baseten").unwrap();
        let endpoint = profiles.endpoint(&provider);
        assert_eq!(endpoint, "https://inference.baseten.co/v1/chat/completions");
        assert!(profiles.credential(&provider, endpoint).is_none());
        let headers = profiles
            .header_settings(&provider, endpoint, None)
            .static_headers(&provider, None)
            .unwrap();
        assert!(!headers.contains_key("x-provider-secret"));
        assert!(profiles.model(&provider, "zai-org/GLM-5.2").is_some());
    }

    #[test]
    fn inferred_classifier_credentials_do_not_apply_to_official_chat() {
        let profiles = Profiles::parse_with_cloudflare_account(
            &json!({"providers":{"cloudflare-workers-ai":{
                "api":null,"baseUrl":null,
                "apiKey":"classified","headers":{"x-provider-secret":"value"},
                "models":[{"id":"custom","type":"classifier",
                    "api":"cloudflare-workers-ai-system-one",
                    "baseUrl":"https://classifiers.example/v1"}]
            }}}),
            Some("mine"),
        )
        .unwrap();
        let provider = profiles.provider("cloudflare-workers-ai").unwrap();
        let endpoint = profiles.endpoint(&provider);
        assert_eq!(cloudflare_workers_chat_account(endpoint), Some("mine"));
        assert!(profiles.credential(&provider, endpoint).is_none());
        let headers = profiles
            .header_settings(&provider, endpoint, None)
            .static_headers(&provider, None)
            .unwrap();
        assert!(!headers.contains_key("x-provider-secret"));
    }

    #[test]
    fn matching_classifier_routes_keep_explicit_provider_chat_credentials() {
        for base in [
            Value::Null,
            json!("https://api.cloudflare.com/client/v4/accounts/mine/ai/run"),
            json!("https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai"),
        ] {
            let profiles = Profiles::parse_with_cloudflare_account(
                &json!({"providers":{"cloudflare-workers-ai":{
                    "apiKey":"fixture","headers":{"x-provider-setting":"value"},
                    "models":[{"id":"custom","type":"classifier",
                        "api":"cloudflare-workers-ai-system-one","baseUrl":base}]
                }}}),
                Some("mine"),
            )
            .unwrap();
            let provider = profiles.provider("cloudflare-workers-ai").unwrap();
            let endpoint = profiles.endpoint(&provider);
            assert_eq!(
                profiles
                    .credential(&provider, endpoint)
                    .as_ref()
                    .and_then(|key| key.literal()),
                Some("fixture"),
            );
            let headers = profiles
                .header_settings(&provider, endpoint, None)
                .static_headers(&provider, None)
                .unwrap();
            assert_eq!(headers["x-provider-setting"], "value");
        }
    }

    #[test]
    fn implicit_cloudflare_keys_are_available_only_on_official_chat_routes() {
        let keys = super::super::model_auth::Keys::parse(&json!({
            "cloudflare-workers-ai":{"type":"api_key","key":"fixture"}
        }));
        for (base, expected) in [
            ("https://example.org/client/v4/accounts/mine/ai/v1", false),
            (
                "https://api.cloudflare.com/client/v4/accounts/mine/ai/v1",
                true,
            ),
        ] {
            let profiles = Profiles::parse(&json!({"providers":{"cloudflare-workers-ai":{
                "baseUrl":base
            }}}))
            .unwrap();
            let provider = profiles.provider("cloudflare-workers-ai").unwrap();
            let endpoint = profiles.endpoint(&provider);
            assert_eq!(
                keys.custom_credential(&provider, endpoint, &profiles)
                    .is_some(),
                expected
            );
        }
    }

    #[test]
    fn chat_scoped_cloudflare_key_can_classify_in_same_account() {
        let keys = super::super::model_auth::Keys::parse(&json!({
            "cloudflare-workers-ai":{
                "type":"api_key", "key":"fixture",
                "endpoint":"https://api.cloudflare.com/client/v4/accounts/mine/ai/v1/chat/completions"
            }
        }));
        assert_eq!(keys.cloudflare_operation_account(), Some("mine"));
        assert_eq!(keys.cloudflare_chat_account(), Some("mine"));
        for (host, account, official, available) in [
            ("api.cloudflare.com", "mine", true, true),
            ("api.cloudflare.com", "other", true, false),
            ("example.org", "mine", false, false),
        ] {
            assert_eq!(
                keys.operation_credential(
                    "cloudflare-workers-ai",
                    &format!("https://{host}/client/v4/accounts/{account}/ai/run"),
                    official,
                )
                .is_some(),
                available
            );
        }
    }

    #[test]
    fn cloudflare_worker_chats_normalize_official_classifier_base_urls() {
        let provider = Provider::named("cloudflare-workers-ai").unwrap();
        for (base, account) in [
            (
                "https://api.cloudflare.com/client/v4/accounts/mine/ai/run/",
                None,
            ),
            (
                "https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai",
                Some("mine"),
            ),
        ] {
            let profiles = Profiles::parse_with_cloudflare_account(
                &json!({"providers":{"cloudflare-workers-ai":{"baseUrl":base}}}),
                account,
            )
            .unwrap();
            assert_eq!(
                profiles.endpoint(&provider),
                "https://api.cloudflare.com/client/v4/accounts/mine/ai/v1/chat/completions"
            );
        }
    }

    #[test]
    fn anthropic_thread_support_follows_the_effective_model_route() {
        let profiles = Profiles::parse(&json!({"providers":{"proxy":{
            "api":"anthropic-messages",
            "baseUrl":"http://localhost:1/v1",
            "compat":{"supportsMessageThreads":true},
            "models":[
                {"id":"selected","compat":{"supportsMessageThreads":false}},
                {"id":"rewritten"},
                {"id":"other-route","baseUrl":"http://localhost:2/v1"}
            ]
        }}}))
        .unwrap();
        let provider = profiles.provider("proxy").unwrap();
        assert_eq!(
            profiles.anthropic_thread_support(&provider, "selected", None),
            (
                Some(true),
                BTreeMap::from([("selected".into(), false), ("rewritten".into(), true)])
            )
        );
    }

    #[test]
    fn anthropic_fallback_targets_match_pi_and_respect_model_overrides() {
        let profiles = Profiles::default();
        let provider = Provider::Anthropic;
        let id = "claude-fable-5-2";
        let targets = profiles.anthropic_fallback_models(&provider, id, None);
        assert_eq!(targets.len(), 2);
        assert_eq!(targets[id][0].provider, "anthropic");
        assert_eq!(targets[id][0].model, "claude-opus-5");
        assert_eq!(targets["claude-fable-5"][0].model, "claude-opus-4-8");
        assert_eq!(targets["claude-fable-5"][1].model, "claude-opus-5");

        let profiles = Profiles::parse(&json!({"providers":{"anthropic":{
            "modelOverrides":{(id):{"compat":{"allowedFallbackModels":[]}}}
        }}}))
        .unwrap();
        assert!(
            !profiles
                .anthropic_fallback_models(&provider, id, None)
                .contains_key(id)
        );

        let invalid = Profiles::parse(&json!({"providers":{"anthropic":{
            "modelOverrides":{(id):{"compat":{"allowedFallbackModels":[
                {"provider":"anthropic","model":"other","cost":{"input":-1}}
            ]}}}
        }}}));
        assert!(invalid.is_err());
    }

    #[test]
    fn nix_chat_catalog_updates_request_capabilities() {
        let profiles = Profiles::default();
        let deepseek = profiles.provider("deepseek").unwrap();
        for (id, system_updates) in [("deepseek-flash", true), ("deepseek-v4-pro", false)] {
            let model = profiles.model(&deepseek, id).unwrap();
            let compat = profiles.chat_compatibility(&deepseek, Some(&model));
            assert_eq!(
                compat.supports_mid_conversation_system_messages(),
                system_updates
            );
        }

        let groq = profiles.provider("groq").unwrap();
        for id in [
            "openai/gpt-oss-120b",
            "openai/gpt-oss-20b",
            "openai/gpt-oss-safeguard-20b",
            "qwen/qwen3.8-27b",
        ] {
            let model = profiles.model(&groq, id).unwrap();
            assert_eq!(
                profiles
                    .chat_compatibility(&groq, Some(&model))
                    .supports_strict_mode(),
                Some(false),
                "{id}"
            );
        }

        let baseten = profiles.provider("baseten").unwrap();
        let model = profiles.model(&baseten, "zai-org/GLM-5.4").unwrap();
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(model.mapped_effort("max"), Some(Some("max")));
        assert_eq!(model.mapped_effort("off"), Some(None));
        assert_eq!(
            profiles.model_adapter(&baseten, "zai-org/GLM-5.4"),
            Adapter::ChatCompletions
        );
    }

    #[test]
    fn openrouter_chat_catalog_uses_pi_model_routes_and_instruction_defaults() {
        let profiles = Profiles::default();
        let provider = Provider::named("openrouter").unwrap();
        let models = profiles.model_ids(&provider);
        assert_eq!(models.len(), 420);
        assert_eq!(
            models
                .iter()
                .filter(|id| profiles.model_adapter(&provider, id) == Adapter::Anthropic)
                .count(),
            20
        );
        assert!(models.iter().any(|id| id == "openai/gpt-6.2-sol"));
        assert!(!models.iter().any(|id| id == "inception/mercury-2"));
        let messages = "anthropic/claude-fable-5.2";
        assert_eq!(
            profiles.model_endpoint(&provider, messages),
            Some("https://openrouter.ai/api/v1/messages")
        );
        assert_eq!(
            profiles.model_adapter(&provider, messages),
            Adapter::Anthropic
        );
        let chat = "openai/gpt-5.6-sol";
        let metadata = profiles.model(&provider, chat).unwrap();
        assert_eq!(
            profiles
                .chat_compatibility(&provider, Some(&metadata))
                .supports_developer_role(),
            None
        );
        assert_eq!(
            profiles.session_affinity(&provider, chat, profiles.endpoint(&provider)),
            ["x-session-id"]
        );
        let overridden = Profiles::parse(&json!({"providers":{"openrouter":{
            "compat":{"supportsDeveloperRole":true,"sendSessionAffinityHeaders":false}
        }}}))
        .unwrap();
        let metadata = overridden.model(&provider, chat).unwrap();
        assert_eq!(
            overridden
                .chat_compatibility(&provider, Some(&metadata))
                .supports_developer_role(),
            Some(true)
        );
        assert!(
            overridden
                .session_affinity(&provider, chat, overridden.endpoint(&provider))
                .is_empty()
        );
    }

    #[test]
    fn openrouter_user_catalog_switches_bundled_chat_ids_and_preserves_limits() {
        let profiles = Profiles::default();
        let provider = Provider::named("openrouter").unwrap();
        let messages = "anthropic/claude-fable-5.2";
        let alias = "~openai/gpt-sol-latest";
        let original = profiles.model(&provider, alias).unwrap();
        let catalog_a = normalize_openrouter_catalog(&json!({"data":[
            {"id":messages, "context_length":250_000,
             "top_provider":{"context_length":200_000,"max_completion_tokens":16_000}},
            {"id":alias, "context_length":0,
             "top_provider":{"context_length":null,"max_completion_tokens":0}},
            {"id":"fixture/unknown","canonical_slug":"openai/gpt-5.5"},
            {"id":"google/gemini-decision-1"},
            {"id":"google/gemini-2.5-flash-image"},
            {"id":123},
            null
        ]}))
        .unwrap();
        assert_eq!(
            catalog_a,
            json!({
                (messages): {"contextWindow":200_000,"maxTokens":16_000},
                (alias): {}
            })
        );
        let key_a = profiles.with_openrouter_catalog(Some(&catalog_a)).unwrap();
        assert_eq!(key_a.model_ids(&provider), [alias, messages]);
        let model = key_a.model(&provider, messages).unwrap();
        assert_eq!(model.context_window, Some(200_000));
        assert_eq!(model.max_tokens, Some(16_000));
        assert_eq!(key_a.model_adapter(&provider, messages), Adapter::Anthropic);
        assert_eq!(
            key_a.model_endpoint(&provider, messages),
            Some("https://openrouter.ai/api/v1/messages")
        );
        let model = key_a.model(&provider, alias).unwrap();
        assert_eq!(model.context_window, original.context_window);
        assert_eq!(model.max_tokens, original.max_tokens);
        assert_eq!(model.cost.unwrap().value(), original.cost.unwrap().value());
        assert!(key_a.model(&provider, "openai/gpt-6.2-sol").is_none());

        let catalog_b = normalize_openrouter_catalog(&json!({"data":[
            {"id":"openai/gpt-6.2-sol", "context_length":64000, "top_provider":{"context_length":0}}
        ]}))
        .unwrap();
        let key_b = key_a.with_openrouter_catalog(Some(&catalog_b)).unwrap();
        assert_eq!(key_b.model_ids(&provider), ["openai/gpt-6.2-sol"]);
        assert_eq!(
            key_b
                .model(&provider, "openai/gpt-6.2-sol")
                .unwrap()
                .context_window,
            Some(64_000)
        );
        assert!(!key_b.has_model_definition(&provider, messages));
        assert_eq!(key_b.model_adapter(&provider, messages), Adapter::Anthropic);
        assert_ne!(key_a.revision(), key_b.revision());
        assert_eq!(
            key_b.revision(),
            profiles
                .with_openrouter_catalog(Some(&catalog_b))
                .unwrap()
                .revision()
        );
        assert_eq!(
            key_b.model_ids(&Provider::Anthropic),
            profiles.model_ids(&Provider::Anthropic)
        );

        let empty = normalize_openrouter_catalog(&json!({"data":[]})).unwrap();
        assert!(
            key_b
                .with_openrouter_catalog(Some(&empty))
                .unwrap()
                .model_ids(&provider)
                .is_empty()
        );
        let restored = key_b.with_openrouter_catalog(None).unwrap();
        assert_eq!(restored.model_ids(&provider), profiles.model_ids(&provider));
        assert_eq!(restored.revision(), profiles.revision());
    }

    #[test]
    fn openrouter_user_catalog_replaces_rates_and_saves_only_used_fields() {
        let provider = Provider::named("openrouter").unwrap();
        let regular = "openai/gpt-5.5";
        let free = "openai/gpt-6.2-sol";
        let catalog = normalize_openrouter_catalog(&json!({"data":[
            {"id":regular, "name":"fixture-private", "apiKey":"fixture-secret",
             "top_provider":{"foo":"fixture-private"}, "pricing":{
                "prompt":"0.00000123456789", "completion":" 2e-6",
                "input_cache_read":"0", "input_cache_write":"invalid",
                "image_output":"0.0003", "request":"0.05",
                "overrides":[
                    {"min_prompt_tokens":0, "prompt":"0", "input_cache_read":"0.0000001"},
                    {"min_prompt_tokens":100, "completion":"-1", "input_cache_write":"0.000001"},
                    {"min_prompt_tokens":200, "utc_start":0, "prompt":"1"},
                    {"min_prompt_tokens":300, "utc_end":4, "prompt":"1"},
                    {"min_prompt_tokens":400, "utc_days":["mon"], "prompt":"1"},
                    {"prompt":"1"}
                ]
            }},
            {"id":free, "pricing":{"prompt":"-1","completion":"0"}}
        ], "extra":"fixture-private"}))
        .unwrap();
        let saved: Value = serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
        let profiles = Profiles::default()
            .with_openrouter_catalog(Some(&saved))
            .unwrap();
        let expected = json!({
            "input":1.234568,"output":2.0,"cacheRead":0.0,"cacheWrite":0.0,
            "tiers":[
                {"inputTokensAbove":0,"input":0.0,"output":2.0,"cacheRead":0.1,"cacheWrite":0.0},
                {"inputTokensAbove":100,"input":1.234568,"output":2.0,"cacheRead":0.0,"cacheWrite":1.0}
            ]
        });
        assert_eq!(catalog[regular], json!({"cost":expected}));
        let price = profiles.model(&provider, regular).unwrap().cost.unwrap();
        assert_eq!(price.value(), expected);
        let metadata = pi_rs::ModelMetadata {
            cached_input_tokens: Some(10),
            cache_creation_input_tokens: Some(1),
            ..Default::default()
        };
        let estimate = |input_tokens| {
            price
                .estimate(
                    pi_rs::Usage {
                        input_tokens,
                        output_tokens: 0,
                    },
                    &metadata,
                )
                .unwrap()
        };
        assert_eq!(estimate(100).cache_write.as_f64(), Some(0.0));
        assert_eq!(estimate(101).cache_write.as_f64(), Some(0.000001));
        assert_eq!(
            profiles
                .model(&provider, free)
                .unwrap()
                .cost
                .unwrap()
                .value(),
            json!({"input":0.0,"output":0.0,"cacheRead":0.0,"cacheWrite":0.0})
        );
        assert_eq!(openrouter_per_million(&json!("7.8125e-9")), Some(0.007813));
    }

    #[test]
    fn openrouter_user_catalog_leaves_explicit_models_and_overrides_in_charge() {
        let provider = Provider::named("openrouter").unwrap();
        let declared = "openai/gpt-5.5";
        let overridden = "anthropic/claude-fable-5.2";
        let profiles = Profiles::parse(&json!({"providers":{"openrouter":{
            "models":[
                {"id":"fixture/custom"},
                {"id":declared,"contextWindow":32_000,"cost":{"input":9,"output":8}}
            ],
            "modelOverrides":{(overridden):{"maxTokens":1234,"cost":{"input":0}}}
        }}}))
        .unwrap();
        let catalog = normalize_openrouter_catalog(&json!({"data":[
            {"id":declared,"context_length":200_000,"pricing":{"prompt":"0.000001"}},
            {"id":overridden,"context_length":180_000,"pricing":{"prompt":"0.000001","completion":"0.000003"}}
        ]})).unwrap();
        let profiles = profiles.with_openrouter_catalog(Some(&catalog)).unwrap();
        assert_eq!(
            profiles.model_ids(&provider),
            ["fixture/custom", declared, overridden]
        );
        let explicit = profiles.model(&provider, declared).unwrap();
        assert_eq!(explicit.context_window, Some(32_000));
        assert_eq!(explicit.cost.unwrap().value()["input"], 9.0);
        let model = profiles.model(&provider, overridden).unwrap();
        assert_eq!(model.context_window, Some(180_000));
        assert_eq!(model.max_tokens, Some(1234));
        assert_eq!(
            model.cost.unwrap().value(),
            json!({
                "input":0.0,"output":3.0,"cacheRead":0.0,"cacheWrite":0.0
            })
        );
    }

    #[test]
    fn openrouter_user_catalog_rejects_malformed_responses_and_saved_values() {
        for raw in [
            json!(null),
            json!({"data":{}}),
            json!({"data":[{"id":"openai/gpt-5.5","pricing":{"overrides":{}}}]}),
        ] {
            assert!(normalize_openrouter_catalog(&raw).is_err());
        }
        let profiles = Profiles::default();
        for saved in [
            json!([]),
            json!({"openai/gpt-5.5":{"maxTokens":0}}),
            json!({"openai/gpt-5.5":{"cost":{"input":-1}}}),
            json!({"openai/gpt-5.5":{"baseUrl":"https://example.invalid"}}),
        ] {
            assert!(profiles.with_openrouter_catalog(Some(&saved)).is_err());
        }
    }

    #[test]
    fn anthropic_fable_5_2_catalog_exposes_pi_limits_and_capabilities() {
        let profiles = Profiles::default();
        let provider = Provider::Anthropic;
        let id = "claude-fable-5-2";
        assert_eq!(profiles.model_ids(&provider).len(), 18);
        assert_eq!(profiles.model_adapter(&provider, id), Adapter::Anthropic);
        let model = profiles.model(&provider, id).unwrap();
        assert_eq!(model.context_window, Some(1_000_000));
        assert_eq!(model.max_tokens, Some(128_000));
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(model.adaptive_thinking(), Some(true));
        assert_eq!(
            model.levels(Adapter::Anthropic).unwrap(),
            ["minimal", "low", "medium", "high", "xhigh", "max"]
        );
        assert!(profiles.anthropic_strict_tool_support(&provider, Some(&model)));
        assert_eq!(
            model.prompt_cache_seconds(pi_rs::CacheRetention::Long),
            Some(3600.0)
        );
        let image_limits = model
            .input_limits
            .as_ref()
            .unwrap()
            .images
            .as_ref()
            .unwrap();
        assert_eq!(image_limits.max_per_request, Some(600));
        assert_eq!(
            model.cost.as_ref().unwrap().value(),
            json!({"input": 8.0, "output": 40.0, "cacheRead": 0.2, "cacheWrite": 10.0})
        );
    }

    #[test]
    fn anthropic_managed_effort_uses_catalog_and_effective_model_route() {
        let profiles = Profiles::default();
        let native =
            profiles.anthropic_managed_effort_models(&Provider::Anthropic, "claude-opus-5", None);
        assert_eq!(native.len(), 6);
        assert_eq!(native.get("claude-opus-5"), Some(&true));
        assert_eq!(native.get("claude-opus-5-5"), Some(&false));
        assert_eq!(native.get("claude-fable-5-2"), Some(&false));
        assert!(!native.contains_key("claude-opus-4-8"));
        let openrouter = Provider::named("openrouter").unwrap();
        let gateway = profiles.anthropic_managed_effort_models(
            &openrouter,
            "anthropic/claude-opus-5.5",
            None,
        );
        assert_eq!(gateway.len(), 5);
        assert_eq!(gateway.get("anthropic/claude-fable-5.2"), Some(&false));
        assert_eq!(gateway.get("anthropic/claude-haiku-5.5"), Some(&true));
        assert!(!gateway.contains_key("anthropic/claude-opus-5"));
        let profiles = Profiles::parse(&json!({"providers":{"custom":{
            "api":"anthropic-messages","baseUrl":"http://localhost:1/v1",
            "compat":{"supportsMidConvoEffort":true},
            "models":[
                {"id":"selected","compat":{"supportsMidConvoEffort":false}},
                {"id":"rewritten"},
                {"id":"other-route","baseUrl":"http://localhost:2/v1"}
            ]
        }}}))
        .unwrap();
        let provider = profiles.provider("custom").unwrap();
        assert_eq!(
            profiles.anthropic_managed_effort_models(&provider, "selected", None),
            BTreeMap::from([("rewritten".into(), true)])
        );
    }

    #[test]
    fn anthropic_explicit_endpoint_overrides_model_endpoints() {
        let profiles = Profiles::parse(&json!({"providers":{"proxy":{
            "api":"anthropic-messages", "baseUrl":"http://localhost:1/v1",
            "models":[
                {"id":"a", "baseUrl":"http://localhost:1/v1", "compat":{"supportsStrictTools":true}},
                {"id":"b", "baseUrl":"http://localhost:2/v1", "compat":{"supportsStrictTools":false}},
                {"id":"other-api", "api":"openai-completions", "compat":{"supportsStrictTools":true}}
            ]
        }}})).unwrap();
        let provider = profiles.provider("proxy").unwrap();
        for (selected, rewritten, expected) in [("a", "b", false), ("b", "a", true)] {
            let normal = profiles.anthropic_strict_tool_models(&provider, selected, None);
            assert!(!normal.contains_key(rewritten));
            let explicit = profiles.anthropic_strict_tool_models(
                &provider,
                selected,
                Some("http://localhost:3/v1"),
            );
            assert_eq!(explicit.get(rewritten), Some(&expected));
            assert!(!explicit.contains_key("other-api"));
        }
    }

    #[test]
    fn anthropic_system_update_policy_follows_the_final_model_on_the_selected_route() {
        let profiles = Profiles::parse(&json!({"providers":{"proxy":{
            "api":"anthropic-messages", "baseUrl":"http://localhost:1/v1",
            "compat":{"supportsMidConvoSystemMessages":true},
            "models":[
                {"id":"enabled"},
                {"id":"disabled","compat":{"supportsMidConvoSystemMessages":false}},
                {"id":"other-endpoint","baseUrl":"http://localhost:2/v1"},
                {"id":"other-api","api":"openai-completions"}
            ]
        }}}))
        .unwrap();
        let proxy = profiles.provider("proxy").unwrap();
        assert_eq!(
            profiles.anthropic_mid_conversation_system_models(&proxy, "selected", None),
            BTreeSet::from(["enabled".into(), "selected".into()])
        );
        assert_eq!(
            profiles.anthropic_mid_conversation_system_models(
                &proxy,
                "selected",
                Some("http://localhost:3/v1/messages"),
            ),
            BTreeSet::from(["enabled".into(), "other-endpoint".into(), "selected".into()])
        );

        let provider = Provider::Anthropic;
        let default = Profiles::default();
        let native =
            default.anthropic_mid_conversation_system_models(&provider, "claude-opus-4-8", None);
        assert_eq!(
            native,
            BTreeSet::from([
                "claude-fable-5".into(),
                "claude-fable-5-1".into(),
                "claude-fable-5-2".into(),
                "claude-haiku-5-5".into(),
                "claude-opus-4-8".into(),
                "claude-opus-5".into(),
                "claude-opus-5-5".into(),
                "claude-sonnet-5-5".into(),
            ])
        );
    }

    #[test]
    fn anthropic_inline_tools_require_both_capabilities_on_the_final_route() {
        let profiles = Profiles::parse(&json!({"providers":{"proxy":{
            "api":"anthropic-messages", "baseUrl":"http://localhost:1/v1",
            "compat":{"supportsMidConvoSystemMessages":true,"supportsMidConvoToolChanges":true},
            "models":[
                {"id":"enabled"},
                {"id":"no-inline-tools","compat":{"supportsMidConvoToolChanges":false}},
                {"id":"no-system","compat":{"supportsMidConvoSystemMessages":false}},
                {"id":"other-endpoint","baseUrl":"http://localhost:2/v1"},
                {"id":"other-api","api":"openai-completions"}
            ]
        }}}))
        .unwrap();
        let proxy = profiles.provider("proxy").unwrap();
        assert_eq!(
            profiles.anthropic_inline_tool_models(&proxy, "enabled", None),
            BTreeSet::from(["enabled".into()])
        );
        assert_eq!(
            profiles.anthropic_inline_tool_models(&proxy, "enabled", Some("http://localhost:3/v1")),
            BTreeSet::from(["enabled".into(), "other-endpoint".into()])
        );
        let bundled = Profiles::default().anthropic_inline_tool_models(
            &Provider::Anthropic,
            "claude-opus-4-8",
            None,
        );
        assert!(bundled.contains("claude-opus-4-8"));
        assert!(bundled.contains("claude-sonnet-5-5"));
        assert!(!bundled.contains("claude-sonnet-5"));
    }

    #[test]
    fn anthropic_selected_uncatalogued_model_keeps_provider_capability() {
        for configured in [None, Some(false), Some(true)] {
            let profiles = Profiles::parse(&json!({"providers":{"proxy":{
                "api":"anthropic-messages", "baseUrl":"http://127.0.0.1:1234/v1", "compat":{"supportsStrictTools":configured},
                "models":[{"id":"known","compat":{"supportsStrictTools":true}}],
                "modelOverrides":{"rewritten-unknown":{"name":"partial override"},"selected-overridden":{"compat":{"supportsStrictTools":false}}}
            }}})).unwrap();
            let provider = profiles.provider("proxy").unwrap();
            let models = profiles.anthropic_strict_tool_models(&provider, "selected-unknown", None);
            assert_eq!(
                models.get("selected-unknown"),
                Some(&configured.unwrap_or(false))
            );
            assert_eq!(models.get("known"), Some(&true));
            assert!(!models.contains_key("rewritten-unknown"));
            assert!(!models.contains_key("selected-overridden"));
            let selected =
                profiles.anthropic_strict_tool_models(&provider, "selected-overridden", None);
            assert_eq!(selected.get("selected-overridden"), Some(&false));
        }
    }

    #[test]
    fn anthropic_strict_tool_profile_overlays_and_catalog_defaults() {
        let default = Profiles::default();
        let anthropic = Provider::Anthropic;
        let id = default.model_ids(&anthropic).into_iter().next().unwrap();
        assert!(
            default
                .anthropic_strict_tool_support(&anthropic, default.model(&anthropic, &id).as_ref())
        );
        assert!(!default.anthropic_strict_tool_support(
            &anthropic,
            default.model(&anthropic, "unknown").as_ref()
        ));
        let config = json!({"providers":{
            "anthropic":{"compat":{"supportsStrictTools":false}, "modelOverrides":{(id.clone()):{"compat":{"supportsStrictTools":true}}}},
            "proxy":{"api":"anthropic-messages","baseUrl":"https://example.com", "compat":{"supportsStrictTools":true}, "models":[
                {"id":"inherit"},{"id":"disabled","compat":{"supportsStrictTools":false}},{"id":"enabled","compat":{"supportsStrictTools":true}}],
                "modelOverrides":{"inherit":{"compat":{"supportsStrictTools":false}}}},
            "other":{"api":"anthropic-messages","baseUrl":"https://example.com", "models":[{"id":"plain"}]}
        }});
        let profiles = Profiles::parse(&config).unwrap();
        let other_builtin = default
            .model_ids(&anthropic)
            .into_iter()
            .find(|name| name != &id)
            .unwrap();
        assert!(!profiles.anthropic_strict_tool_support(
            &anthropic,
            profiles.model(&anthropic, &other_builtin).as_ref()
        ));
        assert!(
            profiles.anthropic_strict_tool_support(
                &anthropic,
                profiles.model(&anthropic, &id).as_ref()
            )
        );
        let proxy = profiles.provider("proxy").unwrap();
        for (id, expected) in [
            ("inherit", false),
            ("disabled", false),
            ("enabled", true),
            ("unknown", true),
        ] {
            assert_eq!(
                profiles.anthropic_strict_tool_support(&proxy, profiles.model(&proxy, id).as_ref()),
                expected,
                "{id}"
            );
        }
        let other = profiles.provider("other").unwrap();
        assert!(
            !profiles
                .anthropic_strict_tool_support(&other, profiles.model(&other, "plain").as_ref())
        );
    }

    #[test]
    fn bedrock_application_profile_retains_configured_model_name() {
        let id = "arn:aws:bedrock:us-east-1:123456789012:application-inference-profile/opaque";
        let profiles = Profiles::parse(
            &json!({"providers":{"amazon-bedrock":{"models":[{"id":id,"name":"Claude Sonnet"}]}}}),
        )
        .unwrap();
        let provider = profiles.provider("amazon-bedrock").unwrap();
        assert_eq!(
            profiles.model(&provider, id).unwrap().name.as_deref(),
            Some("Claude Sonnet")
        );
    }

    #[test]
    fn bedrock_catalog_exposes_pi_models_and_metadata_offline() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let provider = profiles.provider("amazon-bedrock").unwrap();
        assert_eq!(provider.adapter(), Adapter::Bedrock);
        assert!(
            profiles
                .model_ids(&provider)
                .contains(&"amazon.nova-lite-v1:0".to_owned())
        );
        let model = profiles.model(&provider, "amazon.nova-lite-v1:0").unwrap();
        assert_eq!(model.context_window, Some(300_000));
        assert_eq!(model.max_tokens, Some(10_000));
        let nova_cost = model.cost.unwrap().value();
        assert_eq!(nova_cost["cacheWrite"], 0.06);
        assert_eq!(profiles.model_ids(&provider).len(), 210);
        let sol = profiles
            .model(&provider, "global.openai.gpt-6.2-sol")
            .unwrap();
        assert_eq!(sol.context_window, Some(1_050_000));
        assert_eq!(sol.max_tokens, Some(128_000));
        let cost = sol.cost.unwrap().value();
        assert_eq!(cost["tiers"][0]["inputTokensAbove"], 272_000);
        assert_eq!(cost["tiers"][0]["output"], 15.0);

        for (id, off, replay) in [
            ("global.moonshotai.kimi-k3", Some("none"), Some(false)),
            ("us.moonshotai.kimi-k3.1", Some("none"), Some(false)),
            ("global.zai.glm-5.3", None, None),
        ] {
            let model = profiles.model(&provider, id).unwrap();
            assert_eq!(model.mapped_effort("off"), Some(off), "{id}");
            assert_eq!(model.mapped_effort("minimal"), Some(None), "{id}");
            assert_eq!(model.mapped_effort("xhigh"), Some(Some("xhigh")), "{id}");
            assert_eq!(
                profiles.bedrock_reasoning_replay_override(&provider, Some(&model)),
                replay,
                "{id}"
            );
            let levels = model.levels(Adapter::Bedrock).unwrap();
            assert_eq!(levels.iter().any(|level| level == "off"), off.is_some());
            assert!(!levels.iter().any(|level| level == "minimal"));
        }
    }

    #[test]
    fn direct_anthropic_models_honor_temperature_capability() {
        let unsupported = [
            "claude-haiku-5-5",
            "claude-opus-4-7",
            "claude-opus-4-8",
            "claude-opus-5",
            "claude-opus-5-5",
            "claude-sonnet-5",
            "claude-sonnet-5-5",
        ];
        let overrides: serde_json::Map<String, Value> = unsupported
            .into_iter()
            .chain(["claude-haiku-4-5"])
            .map(|id| (id.into(), json!({"samplingParams":{"temperature":0.25}})))
            .collect();
        let profiles = Profiles::parse(&json!({"providers":{"anthropic":{
            "modelOverrides": overrides
        }}}))
        .unwrap();
        let provider = Provider::Anthropic;
        let temperatures =
            profiles.anthropic_model_temperatures(&provider, "claude-haiku-4-5", None, None);
        assert_eq!(
            temperatures,
            BTreeMap::from([("claude-haiku-4-5".into(), 0.25)])
        );
    }

    #[test]
    fn vercel_gateway_temperatures_respect_model_capability_and_thinking_overrides() {
        let profiles = Profiles::parse(&json!({"providers":{"vercel-ai-gateway":{
            "modelOverrides":{
                "anthropic/claude-sonnet-5":{"samplingParams":{"temperature":0.4}},
                "anthropic/claude-sonnet-4.6":{
                    "samplingParams":{"temperature":0.3},
                    "samplingParamsByThinkingLevel":{"off":{"temperature":0.2}}
                }
            }
        }}}))
        .unwrap();
        let provider = profiles.provider("vercel-ai-gateway").unwrap();
        let temperatures = profiles.anthropic_model_temperatures(
            &provider,
            "anthropic/claude-sonnet-4.6",
            None,
            Some("off"),
        );
        assert_eq!(
            temperatures,
            BTreeMap::from([("anthropic/claude-sonnet-4.6".into(), 0.2)])
        );
    }

    #[test]
    fn anthropic_tool_input_streaming_uses_the_selected_model_configuration() {
        let profiles = Profiles::parse(&json!({"providers":{"fireworks":{"modelOverrides":{
            "accounts/fireworks/models/deepseek-v4p1-flash":{"compat":{"supportsEagerToolInputStreaming":true}}
        }}}})).unwrap();
        let provider = profiles.provider("fireworks").unwrap();
        let forced_eager = "accounts/fireworks/models/deepseek-v4p1-flash";
        let (default, models) =
            profiles.anthropic_eager_tool_input_policy(&provider, forced_eager, None);
        assert!(default);
        assert_eq!(models.get(forced_eager), None);
        assert_eq!(
            models.get("accounts/fireworks/models/deepseek-v4p1-flash-1017"),
            Some(&false)
        );
    }

    #[test]
    fn fireworks_catalog_distinguishes_messages_and_chat_model_routes() {
        let profiles = Profiles::default();
        let provider = profiles.provider("fireworks").unwrap();
        let deepseek = "accounts/fireworks/routers/deepseek-v4p1-flash-1017-ultrafast";
        let kimi = "accounts/fireworks/models/kimi-k3p1-pro";
        assert_eq!(profiles.model_ids(&provider).len(), 27);
        assert!(
            profiles
                .model(&provider, "accounts/fireworks/models/gpt-oss-120b")
                .is_none()
        );
        assert_eq!(
            profiles.model_adapter(&provider, deepseek),
            Adapter::Anthropic
        );
        let model = profiles.model(&provider, deepseek).unwrap();
        assert_eq!(model.adaptive_thinking(), Some(true));
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(model.mapped_effort("off"), Some(Some("none")));
        assert_eq!(
            profiles.model_adapter(&provider, kimi),
            Adapter::ChatCompletions
        );
        let model = profiles.model(&provider, kimi).unwrap();
        assert_eq!(model.max_tokens, Some(1_048_576));
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(model.mapped_effort("medium"), Some(None));
        assert_eq!(
            profiles
                .chat_compatibility(&provider, Some(&model))
                .supports_developer_role(),
            None
        );
    }

    #[test]
    fn vercel_gateway_catalog_and_endpoint() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let provider = profiles.provider("vercel-ai-gateway").unwrap();
        assert_eq!(provider.adapter(), Adapter::Anthropic);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://ai-gateway.vercel.sh/v1/messages"
        );
        assert_eq!(
            builtin_chat::find(provider.id()).unwrap().env(),
            "AI_GATEWAY_API_KEY"
        );
        assert_eq!(profiles.model_ids(&provider).len(), 309);
        assert!(profiles.model(&provider, "alibaba/qwen-3-235b").is_none());
        let model = profiles
            .model(&provider, "anthropic/claude-fable-5.2")
            .unwrap();
        assert_eq!(model.adaptive_thinking(), Some(true));
        assert_eq!(model.mapped_effort("off"), Some(None));
        let model = profiles
            .model(&provider, "anthropic/claude-sonnet-4.6")
            .unwrap();
        assert!(model.allows_empty_signature());
        assert_eq!(model.adaptive_thinking(), Some(true));
        assert_eq!(model.context_window, Some(1_000_000));
        let profiles = Profiles::parse(
            &json!({"providers":{"vercel-ai-gateway":{"baseUrl":"http://localhost:4321"}}}),
        )
        .unwrap();
        let provider = profiles.provider("vercel-ai-gateway").unwrap();
        assert_eq!(
            profiles.model_endpoint(&provider, "anthropic/claude-sonnet-4.6"),
            Some("http://localhost:4321/v1/messages")
        );
        assert!(
            !builtin_chat::find(provider.id())
                .unwrap()
                .is_official_endpoint("http://localhost:4321/v1/messages")
        );
    }

    #[test]
    fn meta_catalog_and_credential_are_endpoint_bound() {
        const CHILD: &str = "PI_RS_TEST_META_AUTH_CHILD_932B";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "model_profiles::tests::meta_catalog_and_credential_are_endpoint_bound",
                ])
                .env(CHILD, "1")
                .env("META_API_KEY", "meta-environment-key")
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
        let mut args = super::super::Cli::parse_from(["pi"]);
        args.model_profiles = Profiles::parse(&json!({})).unwrap();
        let provider = args.model_profiles.provider("meta").unwrap();
        assert_eq!(provider.adapter(), Adapter::OpenAiResponses);
        let endpoint = args.model_profiles.endpoint(&provider);
        assert_eq!(endpoint, "https://api.meta.ai/v1/responses");
        assert_eq!(args.model_profiles.model_ids(&provider).len(), 7);
        let ember = args
            .model_profiles
            .model(&provider, "muse-ember-1.0")
            .unwrap();
        assert_eq!(ember.context_window, Some(1_048_576));
        assert_eq!(ember.max_tokens, Some(524_288));
        assert_eq!(ember.supports_images(), Some(true));
        assert_eq!(ember.mapped_effort("max"), Some(Some("max")));
        let mut metadata = json!({});
        ember.apply_catalog_metadata(&mut metadata);
        assert_eq!(metadata["cost"]["input"], 0.1);
        assert_eq!(
            metadata["cost"]["tiers"][0],
            json!({"inputTokensAbove":200_000,"input":0.3,"output":1.5,
                "cacheRead":0.012,"cacheWrite":0.0})
        );
        let model = args
            .model_profiles
            .model(&provider, "muse-spark-1.3")
            .unwrap();
        assert_eq!(model.context_window, Some(1_048_576));
        assert_eq!(model.max_tokens, Some(131_072));
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(model.mapped_effort("max"), Some(Some("max")));
        assert_eq!(model.image_resize().unwrap().max_width, Some(2000));
        let mut metadata = json!({});
        model.apply_catalog_metadata(&mut metadata);
        assert_eq!(metadata["cost"]["input"], 1.25);
        assert_eq!(metadata["cost"]["cacheRead"], 0.15);
        let old = args
            .model_profiles
            .model(&provider, "muse-spark-1.2")
            .unwrap();
        assert_eq!(old.mapped_effort("max"), Some(None));
        assert_eq!(
            args.configured_model_credential(&provider, endpoint)
                .unwrap()
                .literal(),
            Some("meta-environment-key")
        );
        assert!(
            args.configured_model_credential(&provider, "https://api.meta.ai:444/v1/responses")
                .is_none()
        );
        assert!(
            args.configured_model_credential(&provider, "https://other.example/v1/responses")
                .is_none()
        );
        args.model_keys = super::super::model_auth::Keys::parse(
            &json!({"meta":{"type":"api_key","key":"stored-key"}}),
        );
        assert_eq!(
            args.configured_model_credential(&provider, endpoint)
                .unwrap()
                .literal(),
            Some("stored-key")
        );
        assert!(
            args.configured_model_credential(&provider, "https://other.example/v1/responses")
                .is_none()
        );
    }

    #[test]
    fn xai_catalog_uses_responses_and_model_specific_thinking_levels() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let provider = profiles.provider("xai").unwrap();
        assert_eq!(provider.adapter(), Adapter::OpenAiResponses);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://api.x.ai/v1/responses"
        );
        assert_eq!(builtin_chat::find("xai").unwrap().env(), "XAI_API_KEY");
        assert_eq!(profiles.model_ids(&provider).len(), 4);
        let model = profiles.model(&provider, "grok-4.3").unwrap();
        assert!(
            model
                .levels(Adapter::OpenAiResponses)
                .unwrap()
                .contains(&"off".into())
        );
        let model = profiles.model(&provider, "grok-4.7").unwrap();
        assert!(
            !model
                .levels(Adapter::OpenAiResponses)
                .unwrap()
                .contains(&"off".into())
        );
    }

    #[test]
    fn openai_api_key_provider_includes_upstream_responses_models() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let provider = profiles.provider("openai").unwrap();
        assert_eq!(provider.adapter(), Adapter::OpenAiResponses);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://api.openai.com/v1/responses"
        );
        assert!(
            profiles
                .model_ids(&provider)
                .contains(&"gpt-4.1".to_owned())
        );
        assert_eq!(
            profiles.model(&provider, "gpt-4.1").unwrap().reasoning,
            Some(false)
        );
        let reasoning = profiles.model(&provider, "gpt-5").unwrap();
        let levels = reasoning.levels(Adapter::OpenAiResponses).unwrap();
        assert!(levels.contains(&"high".to_owned()));
        assert!(!levels.contains(&"off".to_owned()));
        assert_eq!(reasoning.mapped_effort("high"), Some(Some("high")));
    }

    #[test]
    fn existing_openai_completions_profile_preserves_its_adapter_and_models() {
        let profiles = Profiles::parse(&json!({"providers":{"openai":{
            "api":"openai-completions", "baseUrl":"https://relay.example/v1",
            "models":[{"id":"relay-model"}]
        }}}))
        .unwrap();
        let provider = profiles.provider("openai").unwrap();
        assert_eq!(provider.adapter(), Adapter::ChatCompletions);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://relay.example/v1/chat/completions"
        );
        assert_eq!(profiles.model_ids(&provider), vec!["relay-model"]);
        assert!(profiles.providers().any(|candidate| candidate == provider));
    }

    #[test]
    fn ant_ling_catalog_and_credential_match_reference() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let provider = profiles.provider("ant-ling").unwrap();
        assert_eq!(provider.adapter(), Adapter::ChatCompletions);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://api.ant-ling.com/v1/chat/completions"
        );
        assert_eq!(
            builtin_chat::find("ant-ling").unwrap().env(),
            "ANT_LING_API_KEY"
        );
        assert_eq!(profiles.model_ids(&provider).len(), 5);
        let model = profiles.model(&provider, "Ling-3.1-flash").unwrap();
        assert_eq!(
            model.levels(Adapter::ChatCompletions).unwrap(),
            ["off", "high"]
        );
        assert_eq!(model.mapped_effort("off"), Some(Some("off")));
        assert_eq!(model.mapped_effort("high"), Some(Some("high")));
        assert_eq!(model.mapped_effort("medium"), Some(None));
        assert_eq!(model.context_window, Some(1_000_000));
        assert!(profiles.model(&provider, "Ring-2.6-1T").is_none());
    }

    #[test]
    fn kimi_coding_catalog_preserves_models_and_reasoning_levels() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let provider = profiles.provider("kimi-coding").unwrap();
        assert_eq!(provider.adapter(), Adapter::ChatCompletions);
        assert_eq!(
            profiles.endpoint(&provider),
            "https://api.kimi.com/coding/v1/chat/completions"
        );
        assert_eq!(
            builtin_chat::find("kimi-coding").unwrap().env(),
            "KIMI_API_KEY"
        );
        assert_eq!(profiles.model_ids(&provider).len(), 6);
        let model = profiles.model(&provider, "k3.1-pro").unwrap();
        for (id, output) in [
            ("k3", 1_048_576),
            ("k3-256k", 262_144),
            ("k3.1-pro", 1_048_576),
            ("k3.1-pro-highspeed", 1_048_576),
        ] {
            assert_eq!(
                profiles.model(&provider, id).unwrap().max_tokens,
                Some(output)
            );
        }
        assert_eq!(
            model.levels(Adapter::ChatCompletions).unwrap(),
            ["low", "high", "max"]
        );
        assert_eq!(model.supports_images(), Some(true));
        let fast = profiles
            .model(&provider, "kimi-for-coding-highspeed")
            .unwrap();
        assert!(
            !fast
                .levels(Adapter::ChatCompletions)
                .unwrap()
                .contains(&"off".into())
        );
    }

    #[test]
    fn chat_prompt_cache_policy_matches_modes_and_long_retention_support() {
        let profiles = Profiles::parse(&json!({"providers":{
            "test":{"api":"openai-completions", "baseUrl":"https://example.test/v1", "models":[
                {"id":"auto"}, {"id":"enabled", "compat":{"promptCacheKeyMode":"enabled"}},
                {"id":"disabled", "compat":{"promptCacheKeyMode":"disabled"}},
                {"id":"no-long", "compat":{"supportsLongCacheRetention":false}}
            ]}
        }}))
        .unwrap();
        let provider = profiles.provider("test").unwrap();
        for (id, endpoint, request_long, expected) in [
            ("auto", "https://example.test/v1", false, (false, false)),
            ("auto", "https://example.test/v1", true, (true, true)),
            ("auto", "https://api.openai.com/v1", false, (true, false)),
            ("enabled", "https://example.test/v1", false, (true, false)),
            ("disabled", "https://example.test/v1", true, (false, true)),
            ("no-long", "https://example.test/v1", true, (false, false)),
            ("auto", "https://api.together.ai/v1", true, (false, false)),
        ] {
            let model = profiles.model(&provider, id).unwrap();
            assert_eq!(
                profiles.chat_prompt_cache_policy(
                    &provider,
                    id,
                    Some(&model),
                    endpoint,
                    request_long
                ),
                expected
            );
        }
        let ollama = profiles.provider("ollama").unwrap();
        assert_eq!(
            profiles.chat_prompt_cache_policy(
                &ollama,
                "m",
                None,
                "http://localhost:11434/v1",
                true
            ),
            (false, false)
        );
    }

    #[test]
    fn responses_session_affinity_uses_api_specific_headers_and_overrides() {
        let profiles = Profiles::parse(&json!({"providers":{
            "custom":{"baseUrl":"https://example.test/v1", "api":"openai-responses", "models":[
                {"id":"default"}, {"id":"router", "compat":{"sessionAffinityFormat":"openrouter"}},
                {"id":"nosession", "compat":{"sessionAffinityFormat":"openai-nosession"}},
                {"id":"disabled", "compat":{"sendSessionAffinityHeaders":false}}
            ]}
        }}))
        .unwrap();
        let provider = profiles.provider("custom").unwrap();
        assert_eq!(
            profiles.session_affinity(&provider, "default", "https://example.test"),
            ["session-id", "x-client-request-id"]
        );
        assert_eq!(
            profiles.session_affinity(&provider, "router", "https://example.test"),
            ["x-session-id"]
        );
        assert_eq!(
            profiles.session_affinity(&provider, "nosession", "https://example.test"),
            ["x-client-request-id"]
        );
        assert!(
            profiles
                .session_affinity(&provider, "disabled", "https://example.test")
                .is_empty()
        );
        assert_eq!(
            profiles.session_affinity(&provider, "default", "https://openrouter.ai/api/v1"),
            ["x-session-id"]
        );
        assert_eq!(
            profiles.session_affinity(&provider, "default", "https://edge.openrouter.ai/api/v1"),
            ["x-session-id"]
        );
        for (base, expected) in [
            (
                "https://OPENROUTER.AI/v1",
                &["session-id", "x-client-request-id"][..],
            ),
            (
                "https://example.com/openrouter.ai/../v1",
                &["x-session-id"][..],
            ),
        ] {
            let configured = Profiles::parse(&json!({"providers":{"proxy":{
                "api":"openai-responses", "baseUrl":base, "models":[{"id":"m"}]
            }}}))
            .unwrap();
            let selected = configured.provider("proxy").unwrap();
            assert_eq!(
                configured.session_affinity(&selected, "m", configured.endpoint(&selected)),
                expected
            );
        }
        let chatgpt = profiles.provider("openai-chatgpt").unwrap();
        assert!(
            profiles
                .session_affinity(&chatgpt, "gpt", "https://example.test")
                .is_empty()
        );
    }

    #[test]
    fn responses_tool_transcript_capabilities_follow_the_active_route() {
        let profiles = Profiles::default();
        let openai = Provider::named("openai").unwrap();
        let (default, models) =
            profiles.responses_tool_transcript_policy(&openai, "gpt-6-luna", None);
        assert_eq!(default, (false, false));
        assert_eq!(models.get("gpt-6-luna"), Some(&(true, true)));
        assert!(!models.contains_key("gpt-5-mini"));

        let profiles = Profiles::parse(&json!({"providers":{"fixture":{
            "api":"openai-responses","baseUrl":"http://localhost:1/v1",
            "compat":{"supportsAdditionalTools":true,"supportsToolSearch":true},
            "models":[
                {"id":"selected"},
                {"id":"search-only","compat":{"supportsAdditionalTools":false}},
                {"id":"other-api","api":"openai-completions"},
                {"id":"other-endpoint","baseUrl":"http://localhost:2/v1"}
            ]
        }}}))
        .unwrap();
        let provider = profiles.provider("fixture").unwrap();
        assert_eq!(
            profiles.responses_tool_transcript_policy(&provider, "selected", None),
            (
                (true, true),
                BTreeMap::from([
                    ("search-only".into(), (false, true)),
                    ("other-api".into(), (false, false)),
                    ("other-endpoint".into(), (false, false)),
                ])
            )
        );
    }

    #[test]
    fn copilot_responses_uses_additional_tools_on_supported_models() {
        let profiles = Profiles::default();
        let copilot = Provider::named("github-copilot").unwrap();
        let selected = "gpt-6.1-sol";
        assert_eq!(
            profiles.model_adapter(&copilot, selected),
            Adapter::OpenAiResponses
        );
        let (default, tools) = profiles.responses_tool_transcript_policy(&copilot, selected, None);
        let (_, system) =
            profiles.responses_mid_conversation_system_policy(&copilot, selected, None);
        assert_eq!(default, (false, false));
        for model in [selected, "gpt-6.2-sol"] {
            assert_eq!(tools.get(model), Some(&(true, false)));
            assert_eq!(system.get(model), Some(&true));
        }
        assert!(!tools.contains_key("claude-fable-5.2"));
    }

    #[test]
    fn responses_system_updates_follow_the_catalog_and_active_route() {
        let profiles = Profiles::default();
        let provider = Provider::named("openai").unwrap();
        let (default, models) =
            profiles.responses_mid_conversation_system_policy(&provider, "gpt-6-luna", None);
        assert!(!default);
        assert_eq!(models.get("gpt-6-luna"), Some(&true));
        assert!(!models.contains_key("gpt-5-mini"));
        let provider = Provider::named("openai-codex").unwrap();
        let (_, codex) =
            profiles.responses_mid_conversation_system_policy(&provider, "gpt-6.1-sol", None);
        assert_eq!(codex.get("gpt-6.2-astra"), Some(&true));
        assert_eq!(codex.get("gpt-6.2-sol"), Some(&true));
        assert_eq!(
            codex,
            profiles
                .model_ids(&provider)
                .into_iter()
                .map(|id| (id, true))
                .collect::<BTreeMap<_, _>>()
        );

        let profiles = Profiles::parse(&json!({"providers":{"fixture":{
            "api":"openai-responses","baseUrl":"http://localhost:1/v1",
            "compat":{"supportsMidConvoSystemMessages":true},
            "models":[
                {"id":"selected","compat":{"supportsMidConvoSystemMessages":false}},
                {"id":"enabled"},
                {"id":"other-api","api":"openai-completions"},
                {"id":"other-endpoint","baseUrl":"http://localhost:2/v1"}
            ],
            "modelOverrides":{"rewritten-unknown":{"compat":{"supportsMidConvoSystemMessages":false}}}
        }}}))
        .unwrap();
        let provider = profiles.provider("fixture").unwrap();
        assert_eq!(
            profiles.responses_mid_conversation_system_policy(&provider, "selected", None),
            (
                true,
                BTreeMap::from([
                    ("selected".into(), false),
                    ("other-api".into(), false),
                    ("other-endpoint".into(), false),
                    ("rewritten-unknown".into(), false),
                ])
            )
        );
    }

    #[test]
    fn astra_63_uses_the_direct_responses_capabilities_and_price_tier() {
        let profiles = Profiles::default();
        let id = "gpt-6.3-astra";
        for (provider, minimal) in [("openai", None), ("openai-codex", Some("low"))] {
            let provider = Provider::named(provider).unwrap();
            let model = profiles.model(&provider, id).unwrap();
            assert_eq!(model.name.as_deref(), Some("GPT-6.3 Astra"));
            assert_eq!(model.context_window, Some(272_000));
            assert_eq!(model.max_tokens, Some(128_000));
            assert_eq!(model.supports_images(), Some(true));
            assert_eq!(model.mapped_effort("off"), Some(None));
            assert_eq!(model.mapped_effort("minimal"), Some(minimal));
            assert_eq!(model.mapped_effort("max"), Some(Some("max")));
            let (_, tools) = profiles.responses_tool_transcript_policy(&provider, id, None);
            assert_eq!(tools.get(id), Some(&(true, true)));
            let (_, system) =
                profiles.responses_mid_conversation_system_policy(&provider, id, None);
            assert_eq!(system.get(id), Some(&true));
            let cost = model.cost.as_ref().unwrap().value();
            assert_eq!(cost["input"], 8.0);
            assert_eq!(cost["output"], 40.0);
            assert_eq!(cost["tiers"][0]["inputTokensAbove"], 272_000);
            assert_eq!(cost["tiers"][0]["input"], 16.0);
            assert_eq!(cost["tiers"][0]["output"], 60.0);
        }
    }

    #[test]
    fn responses_effort_capabilities_follow_the_api_and_route() {
        let profiles = Profiles::default();
        let openai = Provider::named("openai").unwrap();
        let native = profiles.responses_effort_models(&openai, "gpt-6-luna", None);
        assert_eq!(native.len(), 8);
        assert!(native.contains("gpt-6.3-astra"));
        assert!(native.contains("gpt-6-luna"));
        assert!(native.contains("gpt-6.2-sol"));
        assert!(!native.contains("gpt-5.4"));
        let codex = Provider::named("openai-codex").unwrap();
        let native = profiles.responses_effort_models(&codex, "gpt-6-luna", None);
        assert_eq!(native.len(), 8);
        assert!(native.contains("gpt-6.3-astra"));
        assert!(native.contains("gpt-6.2-astra"));
        assert!(!native.contains("gpt-5.6-sol"));
        assert_eq!(profiles.model_ids(&codex).len(), 11);
        assert_eq!(profiles.model_ids(&openai).len(), 48);

        let profiles = Profiles::parse(&json!({"providers":{"fixture":{
            "api":"openai-responses","baseUrl":"http://localhost:1/v1",
            "compat":{"supportsMidConvoEffort":true},
            "models":[
                {"id":"selected","reasoning":true,"compat":{"supportsMidConvoEffort":false}},
                {"id":"enabled","reasoning":true},
                {"id":"unsupported","reasoning":false},
                {"id":"other-api","reasoning":true,"api":"openai-completions"},
                {"id":"other-endpoint","reasoning":true,"baseUrl":"http://localhost:2/v1"}
            ]
        }}}))
        .unwrap();
        let provider = profiles.provider("fixture").unwrap();
        assert_eq!(
            profiles.responses_effort_models(&provider, "selected", None),
            BTreeSet::from(["enabled".into()])
        );
    }

    #[test]
    fn responses_prompt_cache_key_mode_inherits_and_overrides() {
        let profiles = Profiles::parse(&json!({"providers":{"example":{
            "baseUrl":"https://example.com/v1", "api":"openai-responses",
            "compat":{"promptCacheKeyMode":"disabled"},
            "models":[{"id":"inherited"},{"id":"auto","compat":{"promptCacheKeyMode":"auto"}},{"id":"enabled","compat":{"promptCacheKeyMode":"enabled"}}]
        }}})).unwrap();
        let provider = profiles.provider("example").unwrap();
        for (id, expected) in [("inherited", false), ("auto", true), ("enabled", true)] {
            let model = profiles.model(&provider, id).unwrap();
            assert_eq!(
                profiles.responses_prompt_cache_key_enabled(&provider, Some(&model)),
                expected
            );
        }
        assert!(Profiles::parse(&json!({"providers":{"example":{"baseUrl":"https://example.com/v1", "api":"openai-responses", "compat":{"promptCacheKeyMode":"unknown"}}}})).is_err());
    }

    #[test]
    fn responses_cache_compatibility_merges_provider_and_model() {
        let profiles = Profiles::parse(&json!({"providers":{"example":{
            "baseUrl":"https://example.com/v1", "api":"openai-responses",
            "compat":{"supportsLongCacheRetention":false,"supportsExplicitPromptCacheMode":true},
            "models":[{"id":"m","compat":{"supportsLongCacheRetention":true}}]
        }}}))
        .unwrap();
        let provider = profiles.provider("example").unwrap();
        let model = profiles.model(&provider, "m").unwrap();
        assert_eq!(
            profiles.responses_cache_support(&provider, Some(&model)),
            (true, true)
        );
        assert_eq!(
            profiles.responses_cache_support(&provider, None),
            (false, true)
        );
        let openai = profiles.provider("openai").unwrap();
        let model = profiles.model(&openai, "gpt-6-sol").unwrap();
        assert_eq!(
            profiles.responses_cache_support(&openai, Some(&model)),
            (true, true)
        );
    }

    #[test]
    fn builtin_provider_compatibility_precedes_catalog_but_not_overrides() {
        let profiles = Profiles::parse(&json!({"providers":{"openai":{
            "compat":{"supportsLongCacheRetention":false},
            "modelOverrides":{"gpt-6-sol":{"compat":{"supportsLongCacheRetention":true}}},
            "models":[{"id":"custom","compat":{"supportsLongCacheRetention":true}}]
        }}}))
        .unwrap();
        let provider = profiles.provider("openai").unwrap();
        let builtin = profiles.model(&provider, "gpt-6-sol").unwrap();
        assert!(
            profiles
                .responses_cache_support(&provider, Some(&builtin))
                .0
        );
        let custom = profiles.model(&provider, "custom").unwrap();
        assert!(profiles.responses_cache_support(&provider, Some(&custom)).0);

        let without_override = Profiles::parse(&json!({"providers":{"openai":{
            "compat":{"supportsLongCacheRetention":false}
        }}}))
        .unwrap();
        let provider = without_override.provider("openai").unwrap();
        let builtin = without_override.model(&provider, "gpt-6-sol").unwrap();
        assert!(
            !without_override
                .responses_cache_support(&provider, Some(&builtin))
                .0
        );
    }

    #[test]
    fn qwen_token_plan_catalogs_keep_region_and_model_capabilities() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        for (name, endpoint, key, count) in [
            (
                "qwen-token-plan",
                "token-plan.maas.qwencloudapi.com",
                "QWEN_TOKEN_PLAN_TEAM_API_KEY",
                19,
            ),
            (
                "qwen-token-plan-cn",
                "token-plan.maas.qianwenaiapi.com",
                "QWEN_TOKEN_PLAN_TEAM_CN_API_KEY",
                19,
            ),
            (
                "qwen-token-plan-individual",
                "token-plan.maas.qwencloudapi.com",
                "QWEN_TOKEN_PLAN_INDIVIDUAL_API_KEY",
                13,
            ),
            (
                "qwen-token-plan-individual-cn",
                "token-plan.maas.qianwenaiapi.com",
                "QWEN_TOKEN_PLAN_INDIVIDUAL_CN_API_KEY",
                13,
            ),
        ] {
            let provider = profiles.provider(name).unwrap();
            assert_eq!(provider.adapter(), Adapter::ChatCompletions);
            assert_eq!(
                profiles.endpoint(&provider),
                format!("https://{endpoint}/compatible-mode/v1/chat/completions")
            );
            let builtin = builtin_chat::find(name).unwrap();
            assert_eq!(builtin.env(), key);
            assert_eq!(profiles.model_ids(&provider).len(), count);
            let model = profiles.model(&provider, "qwen3.8-max").unwrap();
            assert_eq!(model.supports_images(), Some(true));
            assert_eq!(
                model.levels(Adapter::ChatCompletions).unwrap(),
                ["off", "low", "medium", "xhigh"]
            );
            let flash = profiles.model(&provider, "qwen3.8-flash").unwrap();
            assert_eq!(
                flash.levels(Adapter::ChatCompletions),
                model.levels(Adapter::ChatCompletions)
            );
            let glm = profiles.model(&provider, "glm-5.2").unwrap();
            assert_eq!(glm.mapped_effort("off"), Some(None));
            let latest = profiles.model(&provider, "qwen4-max").unwrap();
            assert_eq!(latest.max_tokens, Some(262_144));
            assert_eq!(
                latest.levels(Adapter::ChatCompletions).unwrap(),
                ["off", "low", "high", "xhigh"]
            );
            assert!(profiles.model(&provider, "qwen4-max-preview").is_none());
            let team = !name.contains("individual");
            let glm = profiles.model(&provider, "glm-5.1");
            assert_eq!(glm.is_some(), team, "{name}/glm-5.1");
            if let Some(glm) = glm {
                assert_eq!(glm.mapped_effort("high"), Some(Some("high")));
                assert_eq!(glm.mapped_effort("max"), Some(Some("max")));
            }
            let relay = "http://127.0.0.1:1234/v1/chat/completions";
            let retired_glm = profiles.model_for_endpoint(&provider, "glm-5", relay);
            assert_eq!(retired_glm.is_some(), team, "{name}/glm-5");
            if let Some(glm) = retired_glm {
                assert_eq!(glm.mapped_effort("high"), Some(Some("high")));
                assert_eq!(glm.mapped_effort("max"), Some(Some("max")));
                assert!(
                    profiles
                        .model_for_endpoint(&provider, "glm-5", provider.default_endpoint())
                        .is_none()
                );
            }
            for id in ["glm-5.4", "kimi-k3.1-pro", "qwen3.6-plus"] {
                assert_eq!(profiles.model(&provider, id).is_some(), team, "{name}/{id}");
            }
            for id in ["glm-5", "kimi-k2.5", "MiniMax-M2.5"] {
                assert!(profiles.model(&provider, id).is_none(), "{name}/{id}");
            }
            assert!(profiles.model(&provider, "qwen3.8-max-preview").is_none());
            assert!(profiles.model(&provider, "deepseek-v3.2").is_none());
            assert!(profiles.model(&provider, "deepseek-v4-flash").is_none());
        }
    }

    #[test]
    fn retired_qwen_request_profiles_are_relay_only_and_respect_overrides() {
        let relay = "http://127.0.0.1:1234/v1/chat/completions";
        let profiles = Profiles::default();
        let team = profiles.provider("qwen-token-plan").unwrap();
        let individual = profiles.provider("qwen-token-plan-individual").unwrap();
        let model_id = "MiniMax-M2.5";
        for endpoint in [
            team.default_endpoint(),
            "https://token-plan.ap-southeast-1.maas.aliyuncs.com/compatible-mode/v1/chat/completions",
        ] {
            assert!(
                profiles
                    .model_for_endpoint(&team, model_id, endpoint)
                    .is_none()
            );
        }
        assert!(
            profiles
                .model_for_endpoint(&individual, model_id, relay)
                .is_none()
        );
        assert!(!profiles.model_ids(&team).iter().any(|id| id == model_id));
        assert!(!profiles.has_model_definition(&team, model_id));
        let model = profiles.model_for_endpoint(&team, model_id, relay).unwrap();
        assert_eq!(model.reasoning, Some(true));
        assert_eq!(model.max_tokens, Some(32_768));

        let mut overridden = Profiles::parse(&json!({"providers":{"qwen-token-plan":{
            "baseUrl":relay,
            "modelOverrides":{"MiniMax-M2.5":{"reasoning":false,"maxTokens":8192}}
        }}}))
        .unwrap();
        let model = overridden
            .model_for_endpoint(&team, model_id, relay)
            .unwrap();
        assert_eq!(model.reasoning, Some(false));
        assert_eq!(model.max_tokens, Some(8192));
        assert_eq!(model.context_window, Some(196_608));

        let advertised = "minimax-m2.5";
        overridden.relay_model_override = Some(RelayModelOverride {
            provider: team.id().to_owned(),
            endpoint: relay.to_owned(),
            advertised: advertised.to_owned(),
            saved: model_id.to_owned(),
        });
        assert_eq!(
            overridden.relay_override_source(&team, advertised, relay),
            Some(model_id)
        );
        assert_eq!(
            overridden.relay_override_source(
                &team,
                advertised,
                "http://127.0.0.1:5678/v1/chat/completions",
            ),
            None
        );
        let other_team = overridden.provider("qwen-token-plan-cn").unwrap();
        assert_eq!(
            overridden.relay_override_source(&other_team, advertised, relay),
            None
        );

        let configured = Profiles::parse(&json!({"providers":{"qwen-token-plan":{
            "baseUrl":relay,
            "models":[{"id":"MiniMax-M2.5","baseUrl":"http://127.0.0.1:5678/v1","contextWindow":65536}]
        }}})).unwrap();
        let endpoint = configured.model_endpoint(&team, model_id).unwrap();
        assert_eq!(endpoint, "http://127.0.0.1:5678/v1/chat/completions");
        let model = configured
            .model_for_endpoint(&team, model_id, endpoint)
            .unwrap();
        assert_eq!(model.context_window, Some(65_536));
        assert_eq!(model.reasoning, Some(false));
    }

    #[test]
    fn qwen_relay_alias_overlays_metadata_without_inheriting_headers() {
        const PROVIDER: &str = "qwen-token-plan-individual";
        const SAVED: &str = "qwen3.6-flash";
        const ADVERTISED: &str = "QWEN3.6-FLASH";
        const RELAY: &str = "http://127.0.0.1:1234/v1/chat/completions";
        let mut profiles = Profiles::parse(&json!({
            "providers": {(PROVIDER): {
                "baseUrl": RELAY,
                "headers": {"Authorization": "Bearer fixture-relay"},
                "modelOverrides": {
                    (SAVED): {
                        "maxTokens": 8192,
                        "contextWindow": 100000,
                        "headers": {"Authorization": "Bearer fixture-relay"}
                    },
                    (ADVERTISED): {"name": "Relay Flash", "contextWindow": 120000}
                }
            }}
        }))
        .unwrap();
        let provider = profiles.provider(PROVIDER).unwrap();
        let advertised_headers = profiles.header_settings(&provider, RELAY, Some(ADVERTISED));
        assert!(profiles.header_settings(&provider, RELAY, Some(SAVED)) == advertised_headers);
        assert_eq!(
            profiles
                .model_for_endpoint(&provider, ADVERTISED, RELAY)
                .unwrap()
                .max_tokens,
            None
        );

        profiles.relay_model_override = Some(RelayModelOverride {
            provider: PROVIDER.into(),
            endpoint: RELAY.into(),
            advertised: ADVERTISED.into(),
            saved: SAVED.into(),
        });
        let model = profiles
            .model_for_endpoint(&provider, ADVERTISED, RELAY)
            .unwrap();
        assert_eq!(model.name.as_deref(), Some("Relay Flash"));
        assert_eq!(model.context_window, Some(120_000));
        assert_eq!(model.max_tokens, Some(8192));
        assert!(model.headers.is_empty());
        assert!(profiles.header_settings(&provider, RELAY, Some(ADVERTISED)) == advertised_headers);

        let other_endpoint = "http://127.0.0.1:5678/v1/chat/completions";
        assert_eq!(
            profiles
                .model_for_endpoint(&provider, ADVERTISED, other_endpoint)
                .unwrap()
                .max_tokens,
            None
        );
    }

    #[test]
    fn qwen_token_plan_environment_keys_are_ordered_and_scoped() {
        const CHILD: &str = "PI_RS_TEST_QWEN_TOKEN_PLAN_KEYS";
        let entries = [
            (
                "qwen-token-plan",
                "QWEN_TOKEN_PLAN_TEAM_API_KEY",
                "QWEN_TOKEN_PLAN_API_KEY",
                "international-legacy",
            ),
            (
                "qwen-token-plan-cn",
                "QWEN_TOKEN_PLAN_TEAM_CN_API_KEY",
                "QWEN_TOKEN_PLAN_CN_API_KEY",
                "china-legacy",
            ),
            (
                "qwen-token-plan-individual",
                "QWEN_TOKEN_PLAN_INDIVIDUAL_API_KEY",
                "QWEN_TOKEN_PLAN_API_KEY",
                "international-legacy",
            ),
            (
                "qwen-token-plan-individual-cn",
                "QWEN_TOKEN_PLAN_INDIVIDUAL_CN_API_KEY",
                "QWEN_TOKEN_PLAN_CN_API_KEY",
                "china-legacy",
            ),
        ];
        let Ok(scenario) = std::env::var(CHILD) else {
            for scenario in ["preferred", "fallback", "blank"] {
                let mut command = std::process::Command::new(std::env::current_exe().unwrap());
                command
                    .args(["--exact", "model_profiles::tests::qwen_token_plan_environment_keys_are_ordered_and_scoped"])
                    .env(CHILD, scenario);
                for (provider, primary, fallback, legacy) in entries {
                    command.env(fallback, legacy).env_remove(primary);
                    match scenario {
                        "preferred" => {
                            command.env(primary, provider);
                        }
                        "blank" => {
                            command.env(primary, " ");
                        }
                        _ => {}
                    }
                }
                let output = command.output().unwrap();
                assert!(
                    output.status.success(),
                    "{scenario}: {}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            }
            return;
        };
        let mut args = super::super::Cli::parse_from(["pi"]);
        args.model_profiles = Profiles::parse(&json!({})).unwrap();
        args.model_keys = super::super::model_auth::Keys::parse(&json!({}));
        let international_old = "https://token-plan.ap-southeast-1.maas.aliyuncs.com/compatible-mode/v1/chat/completions";
        let china_old =
            "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1/chat/completions";
        for (name, _, _, fallback) in entries {
            let provider = args.model_profiles.provider(name).unwrap();
            let official = args.model_profiles.endpoint(&provider);
            let (legacy, foreign) = if name.ends_with("-cn") {
                (china_old, international_old)
            } else {
                (international_old, china_old)
            };
            let expected = if scenario == "preferred" {
                name
            } else {
                fallback
            };
            for endpoint in [official, legacy] {
                assert_eq!(
                    args.configured_model_credential(&provider, endpoint)
                        .unwrap()
                        .literal(),
                    Some(expected)
                );
            }
            for endpoint in [
                foreign,
                "https://token-plan.maas.qwencloudapi.com:444/compatible-mode/v1/chat/completions",
                "https://relay.example/compatible-mode/v1/chat/completions",
            ] {
                assert!(
                    args.configured_model_credential(&provider, endpoint)
                        .is_none()
                );
            }
            let saved = super::super::model_auth::Keys::parse(
                &json!({(name):{"type":"api_key", "key":"old-route-key", "endpoint":legacy}}),
            );
            assert!(saved.credential(&provider, official).is_none());
            assert_eq!(
                saved.credential(&provider, legacy).unwrap().literal(),
                Some("old-route-key")
            );
        }
    }

    #[test]
    fn xiaomi_regional_catalogs_preserve_reasoning_and_credentials() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        for (name, endpoint, variable, count) in [
            (
                "xiaomi",
                "https://api.xiaomimimo.com/v1/chat/completions",
                "XIAOMI_API_KEY",
                3,
            ),
            (
                "xiaomi-token-plan-cn",
                "https://token-plan-cn.xiaomimimo.com/v1/chat/completions",
                "XIAOMI_TOKEN_PLAN_CN_API_KEY",
                2,
            ),
            (
                "xiaomi-token-plan-ams",
                "https://token-plan-ams.xiaomimimo.com/v1/chat/completions",
                "XIAOMI_TOKEN_PLAN_AMS_API_KEY",
                2,
            ),
            (
                "xiaomi-token-plan-sgp",
                "https://token-plan-sgp.xiaomimimo.com/v1/chat/completions",
                "XIAOMI_TOKEN_PLAN_SGP_API_KEY",
                2,
            ),
        ] {
            let provider = profiles.provider(name).unwrap();
            assert_eq!(provider.adapter(), Adapter::ChatCompletions);
            assert_eq!(profiles.endpoint(&provider), endpoint);
            assert_eq!(builtin_chat::find(name).unwrap().env(), variable);
            assert_eq!(profiles.model_ids(&provider).len(), count);
            let model = profiles.model(&provider, "mimo-v2.6-pro").unwrap();
            assert_eq!(
                model.levels(Adapter::ChatCompletions).unwrap(),
                ["off", "high"]
            );
            assert_eq!(model.reasoning, Some(true));
        }
    }

    #[test]
    fn minimax_catalogs_use_native_messages_and_regional_credentials() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        for (name, endpoint, variable) in [
            (
                "minimax",
                "https://api.minimax.io/anthropic/v1/messages",
                "MINIMAX_API_KEY",
            ),
            (
                "minimax-cn",
                "https://api.minimaxi.com/anthropic/v1/messages",
                "MINIMAX_CN_API_KEY",
            ),
        ] {
            let provider = profiles.provider(name).unwrap();
            assert_eq!(provider.adapter(), Adapter::Anthropic);
            assert_eq!(profiles.endpoint(&provider), endpoint);
            assert_eq!(builtin_chat::find(name).unwrap().env(), variable);
            assert_eq!(profiles.model_ids(&provider).len(), 2);
            for id in ["MiniMax-M2.7", "MiniMax-M2.7-highspeed"] {
                assert!(
                    !profiles
                        .model_ids(&provider)
                        .iter()
                        .any(|model| model == id)
                );
            }
            let m3 = profiles.model(&provider, "MiniMax-M3").unwrap();
            assert_eq!(m3.levels(Adapter::Anthropic).unwrap(), ["off", "high"]);
            assert_eq!(m3.adaptive_thinking(), Some(true));
            let model = profiles.model(&provider, "MiniMax-M3.1-Flash").unwrap();
            assert_eq!(model.reasoning, Some(true));
            let levels = model.levels(Adapter::Anthropic).unwrap();
            assert!(levels.contains(&"high".into()));
            assert!(!levels.contains(&"off".into()));
        }
    }

    #[test]
    fn azure_profiles_scope_credentials_to_configured_resource_routes() {
        let data = json!({});
        let profiles = Profiles::parse_with_azure_env(&data, |key| match key {
            "AZURE_OPENAI_RESOURCE_NAME" => Some("configured-account".into()),
            "AZURE_OPENAI_API_VERSION" => Some("preview".into()),
            "AZURE_OPENAI_DEPLOYMENT_NAME_MAP" => Some("o4-mini = deployment,invalid".into()),
            _ => None,
        })
        .unwrap();
        let azure = profiles.provider("azure").unwrap();
        assert_eq!(profiles.model_ids(&azure).len(), 49);
        let astra = profiles.model(&azure, "gpt-6.3-astra").unwrap();
        assert_eq!(astra.context_window, Some(272_000));
        assert_eq!(astra.max_tokens, Some(128_000));
        assert_eq!(profiles.model_ids(&azure)[0], "chat-latest");
        assert_eq!(profiles.azure_api_version(), "preview");
        let model = profiles.model(&azure, "gpt-6.2-sol").unwrap();
        assert_eq!(model.context_window, Some(1_050_000));
        let price = model.cost.unwrap();
        for (tokens, rate) in [(272_000, 2.0), (272_001, 4.0)] {
            let usage = pi_rs::Usage {
                input_tokens: tokens,
                output_tokens: 0,
            };
            let cost = price
                .estimate(usage, &pi_rs::ModelMetadata::default())
                .unwrap();
            let expected = rate * tokens as f64 / 1_000_000.0;
            assert!((cost.input.as_f64().unwrap() - expected).abs() < 1e-12);
        }
        assert_eq!(
            profiles
                .azure_deployments()
                .get("o4-mini")
                .map(String::as_str),
            Some("deployment")
        );

        let keys = super::super::model_auth::Keys::parse(
            &json!({"azure":{"type":"api_key","key":"fixture"}}),
        );
        for (model, adapter, endpoint) in [
            (
                "o4-mini",
                Adapter::AzureResponses,
                "https://configured-account.openai.azure.com/openai/v1/responses",
            ),
            (
                "gpt-6.2-sol",
                Adapter::AzureResponses,
                "https://configured-account.openai.azure.com/openai/v1/responses",
            ),
            (
                "deepseek-v4-pro",
                Adapter::ChatCompletions,
                "https://configured-account.openai.azure.com/openai/v1/chat/completions",
            ),
        ] {
            assert_eq!(profiles.model_adapter(&azure, model), adapter);
            assert_eq!(profiles.model_endpoint(&azure, model), Some(endpoint));
            assert!(profiles.has_provider_endpoint(&azure, endpoint));
            assert_eq!(
                keys.custom_credential(&azure, endpoint, &profiles)
                    .and_then(|key| key.literal()),
                Some("fixture")
            );
        }
        assert!(
            keys.custom_credential(
                &azure,
                "https://other.openai.azure.com/openai/v1/responses",
                &profiles
            )
            .is_none()
        );
        assert!(
            Profiles::parse_with_azure_env(&json!({}), |key| {
                (key == "AZURE_OPENAI_RESOURCE_NAME").then(|| "other.example/path".into())
            })
            .is_err()
        );
        let configured = json!({
            "providers":{"Azure":{"baseUrl":"https://configured.openai.azure.com"}}
        });
        let profiles = Profiles::parse_with_azure_env(&configured, |key| {
            (key == "AZURE_OPENAI_RESOURCE_NAME").then(|| "other.example/path".into())
        })
        .unwrap();
        assert_eq!(
            profiles.endpoint(&profiles.provider("azure").unwrap()),
            "https://configured.openai.azure.com/openai/v1/responses"
        );
    }

    #[test]
    fn opencode_catalogs_bind_each_api_to_its_own_official_route() {
        let profiles = Profiles::default();
        for (id, prefix, count, default, messages, responses) in [
            (
                "opencode",
                "/inference",
                83,
                "kimi-k2.6",
                "claude-fable-5-2",
                "gpt-6.2-sol",
            ),
            (
                "opencode-go",
                "/inference/go",
                34,
                "kimi-k3",
                "claude-haiku-5-5",
                "gpt-6-luna",
            ),
        ] {
            let provider = profiles.provider(id).unwrap();
            let builtin = builtin_chat::find(id).unwrap();
            let available = profiles.model_ids(&provider);
            assert_eq!(available.len(), count);
            assert_eq!(available[0], default);
            assert_eq!(builtin.env(), "OPENCODE_API_KEY");
            assert!(!available.iter().any(|model| model == "glm-5.2"));
            let efforts = profiles.anthropic_managed_effort_models(&provider, messages, None);
            if id == "opencode" {
                assert_eq!(efforts.len(), 6);
                assert_eq!(efforts.get("claude-fable-5-2"), Some(&false));
                assert_eq!(efforts.get("claude-opus-5"), Some(&true));
            } else {
                assert_eq!(efforts, BTreeMap::from([("claude-haiku-5-5".into(), true)]));
                assert_eq!(
                    profiles.model_adapter(&provider, "qwen4-max"),
                    Adapter::Anthropic
                );
            }

            let keys = super::super::model_auth::Keys::parse(
                &json!({id:{"type":"api_key","key":"fixture"}}),
            );
            for (model, adapter, suffix, headers) in [
                (
                    default,
                    Adapter::ChatCompletions,
                    "/openai/v1/chat/completions",
                    &["x-opencode-session"][..],
                ),
                (
                    messages,
                    Adapter::Anthropic,
                    "/anthropic/v1/messages",
                    &["x-opencode-session"][..],
                ),
                (
                    "gemini-4-argon",
                    Adapter::Google,
                    "/google/v1beta",
                    &["x-opencode-session"][..],
                ),
                (
                    responses,
                    Adapter::OpenAiResponses,
                    "/openai/v1/responses",
                    &["x-opencode-session", "x-client-request-id"][..],
                ),
            ] {
                let endpoint = profiles
                    .model_endpoint(&provider, model)
                    .unwrap_or_else(|| profiles.endpoint(&provider));
                assert_eq!(endpoint, format!("https://opencode.ai{prefix}{suffix}"));
                assert_eq!(profiles.model_adapter(&provider, model), adapter);
                assert_eq!(
                    profiles.session_affinity(&provider, model, endpoint),
                    headers
                );
                assert_eq!(
                    keys.credential(&provider, endpoint)
                        .and_then(|key| key.literal()),
                    Some("fixture")
                );
            }
            assert_eq!(
                keys.credential(&provider, "https://example.org/v1/responses")
                    .and_then(|key| key.literal()),
                None
            );
            let configured = Profiles::parse(&json!({"providers":{id:{"models":[{
                "id": messages, "api": "anthropic-messages",
                "baseUrl": format!("https://opencode.ai{prefix}/anthropic")
            }]}}}))
            .unwrap();
            assert_eq!(
                configured.model_endpoint(&provider, messages),
                builtin.endpoint_for(Adapter::Anthropic)
            );
        }
    }

    #[test]
    fn baseten_and_nvidia_builtin_models_keep_capabilities_and_headers() {
        let profiles = Profiles::parse(&json!({})).unwrap();
        let baseten = profiles.provider("baseten").unwrap();
        let nvidia = profiles.provider("nvidia").unwrap();
        assert_eq!(profiles.model_ids(&baseten).len(), 18);
        assert_eq!(profiles.model_ids(&nvidia).len(), 10);
        assert!(
            !profiles
                .model_ids(&nvidia)
                .iter()
                .any(|id| id == "deepseek-ai/deepseek-v4.1-flash")
        );
        let model = profiles.model(&baseten, "zai-org/GLM-5.2").unwrap();
        assert_eq!(model.reasoning, Some(true));
        assert_eq!(
            model.thinking_level_map.get("high").unwrap().as_deref(),
            Some("high")
        );
        let endpoint = profiles.endpoint(&nvidia);
        let headers = profiles
            .request_headers(
                &nvidia,
                endpoint,
                Some("nvidia/nemotron-3.5-super-vl-120b-a12b"),
                Some("fixture"),
            )
            .unwrap();
        assert_eq!(headers["nvcf-poll-seconds"], "3600");
        let untrusted = profiles
            .request_headers(
                &nvidia,
                "https://relay.example/v1/chat/completions",
                Some("nvidia/nemotron-3.5-super-vl-120b-a12b"),
                None,
            )
            .unwrap();
        assert!(untrusted.get("nvcf-poll-seconds").is_none());
        let configured = Profiles::parse(&json!({"providers":{"nvidia":{
            "baseUrl":"https://relay.example/v1",
            "modelOverrides":{"nvidia/nemotron-3.5-super-vl-120b-a12b":{"headers":{"X-Relay-Secret":"private"}}}
        }}})).unwrap();
        let official = configured
            .request_headers(
                &nvidia,
                endpoint,
                Some("nvidia/nemotron-3.5-super-vl-120b-a12b"),
                None,
            )
            .unwrap();
        assert_eq!(official["nvcf-poll-seconds"], "3600");
        assert!(official.get("x-relay-secret").is_none());
        let relay = configured
            .request_headers(
                &nvidia,
                "https://relay.example/v1/chat/completions",
                Some("nvidia/nemotron-3.5-super-vl-120b-a12b"),
                None,
            )
            .unwrap();
        assert_eq!(relay["x-relay-secret"], "private");
    }

    #[test]
    fn kimi_k31_pro_catalog_keeps_host_specific_limits_and_compatibility() {
        let profiles = Profiles::default();
        let model_id = "moonshotai/Kimi-K3.1-Pro";
        for (provider_id, total, max_output) in
            [("baseten", 18, 262_144), ("together", 23, 1_048_576)]
        {
            let provider = profiles.provider(provider_id).unwrap();
            assert_eq!(profiles.model_ids(&provider).len(), total);
            assert_eq!(
                profiles.model_adapter(&provider, model_id),
                Adapter::ChatCompletions
            );
            let model = profiles.model(&provider, model_id).unwrap();
            assert_eq!(model.context_window, Some(1_048_576));
            assert_eq!(model.max_tokens, Some(max_output));
            assert_eq!(model.supports_images(), Some(true));
            assert_eq!(model.image_resize().unwrap().max_width, Some(2000));
            assert_ne!(
                profiles
                    .chat_compatibility(&provider, Some(&model))
                    .supports_developer_role(),
                Some(true)
            );
        }
        let together = profiles.provider("together").unwrap();
        let previous = profiles.model(&together, "moonshotai/Kimi-K3").unwrap();
        assert_eq!(previous.max_tokens, Some(1_048_576));
        let latest = profiles.model(&together, model_id).unwrap();
        assert_eq!(latest.mapped_effort("medium"), Some(None));
    }

    #[test]
    fn together_catalog_matches_active_upstream_models_and_toggle_levels() {
        let profiles = Profiles::default();
        let provider = profiles.provider("together").unwrap();
        let mut ids = profiles.model_ids(&provider);
        ids.sort_unstable();
        assert_eq!(
            ids,
            [
                "MiniMaxAI/MiniMax-M3.1-Flash",
                "Qwen/Qwen3.5-9B",
                "Qwen/Qwen3.6-Plus",
                "Qwen/Qwen3.7-Max",
                "Qwen/Qwen3.7-Plus",
                "Qwen/Qwen3.8-Flash",
                "Qwen/Qwen4-Max",
                "deepseek-ai/DeepSeek-V4.1-Flash",
                "deepseek-ai/DeepSeek-V4.1-Flash-1017",
                "deepseek-ai/DeepSeek-V4.1-Flash-1017-fast",
                "elorian-labs/glimpse-1.0",
                "meta-models/Muse-Glimmer-30B",
                "meta-models/Muse-Spark-Open-816B-A42B",
                "moonshotai/Kimi-K3",
                "moonshotai/Kimi-K3.1-Pro",
                "nvidia/NVIDIA-Nemotron-3.5-Super-VL",
                "reflection/Beam-1.0-501B-A23B",
                "ricursive-ai/Ripple-65B-Preview",
                "tencent/Hy4",
                "thinkingmachines/Inkling-2-Small",
                "zai-org/GLM-5.2",
                "zai-org/GLM-5.3",
                "zai-org/GLM-5.3-Flash",
            ]
        );
        assert_eq!(
            super::super::model_selection::default_for_provider(&provider, &ids)
                .map(String::as_str),
            Some("moonshotai/Kimi-K3")
        );
        for id in ids {
            let model = profiles.model(&provider, &id).unwrap();
            assert_eq!(model.reasoning, Some(true), "{id}");
            assert_eq!(
                model.levels(Adapter::ChatCompletions).unwrap(),
                ["off", "high"],
                "{id}"
            );
            assert_eq!(
                profiles
                    .chat_compatibility(&provider, Some(&model))
                    .supports_strict_mode(),
                Some(false),
                "{id}"
            );
        }
        let flash = profiles
            .model(&provider, "deepseek-ai/DeepSeek-V4.1-Flash-1017-fast")
            .unwrap();
        assert_eq!(flash.name.as_deref(), Some("DeepSeek V4.1 Flash 1017 Fast"));
        assert_eq!(flash.input_modalities().unwrap(), ["text", "image"]);
        assert_eq!(flash.context_window, Some(1_048_576));
        assert_eq!(flash.max_tokens, Some(384_000));
        assert_eq!(
            flash.cost.unwrap().value(),
            json!({"input":0.6,"output":2.4,"cacheRead":0.012,"cacheWrite":0.0})
        );
        let inkling = profiles
            .model(&provider, "thinkingmachines/Inkling-2-Small")
            .unwrap();
        assert_eq!(inkling.max_tokens, Some(262_144));
        let glm = profiles.model(&provider, "zai-org/GLM-5.3").unwrap();
        assert_eq!(glm.input_modalities().unwrap(), ["text"]);
        assert_eq!(glm.max_tokens, Some(262_144));
    }

    #[test]
    fn huggingface_catalog_uses_text_and_vision_metadata_from_the_router() {
        let profiles = Profiles::default();
        let provider = profiles.provider("huggingface").unwrap();
        assert_eq!(profiles.model_ids(&provider).len(), 112);
        let model = profiles
            .model(&provider, "moonshotai/Kimi-K3.1-Pro")
            .unwrap();
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(
            profiles
                .chat_compatibility(&provider, Some(&model))
                .supports_developer_role(),
            None
        );
        assert_eq!(model.image_resize().unwrap().max_width, Some(2000));
        let llama = profiles
            .model(&provider, "meta-llama/Llama-3.2-1B-Instruct")
            .unwrap();
        assert_eq!(llama.supports_images(), Some(false));
    }

    #[test]
    fn custom_profiles_can_declare_apis_only_on_their_models() {
        let data = json!({"providers":{"mixed":{
            "baseUrl":"https://relay.example/v1",
            "models":[{"id":"chat","api":"openai-completions"},{"id":"message","api":"anthropic-messages"}]
        }}});
        let profiles = Profiles::parse(&data).unwrap();
        let provider = profiles.provider("mixed").unwrap();
        assert_eq!(
            profiles.endpoint(&provider),
            "https://relay.example/v1/chat/completions"
        );
        assert_eq!(
            profiles.model_adapter(&provider, "message"),
            Adapter::Anthropic
        );
        assert_eq!(
            profiles.model_endpoint(&provider, "message"),
            Some("https://relay.example/v1/messages")
        );
        let mut missing = data;
        missing["providers"]["mixed"]["models"][1]
            .as_object_mut()
            .unwrap()
            .remove("api");
        assert!(
            matches!(Profiles::parse(&missing), Err(Error::Config(message)) if message.contains("mixed/message requires an API"))
        );
    }

    #[test]
    fn custom_provider_uses_endpointless_saved_key_only_for_configured_routes() {
        let mut args = super::super::Cli::parse_from(["pi"]);
        args.model_profiles = Profiles::parse(&json!({"providers":{"relay":{
            "api":"openai-completions", "baseUrl":"https://relay.example/v1",
            "apiKey":"profile-key", "models":[{"id":"model"}]
        }}}))
        .unwrap();
        args.model_keys = super::super::model_auth::Keys::parse(
            &json!({"relay":{"type":"api_key","key":"saved-key"}}),
        );
        let provider = args.model_profiles.provider("relay").unwrap();
        let endpoint = "https://relay.example/v1/chat/completions";
        assert_eq!(
            args.model_credential_for(&provider, endpoint)
                .unwrap()
                .literal(),
            Some("saved-key")
        );
        assert!(
            args.model_credential_for(&provider, "https://other.example/v1/chat/completions")
                .is_none()
        );
        args.model_keys = super::super::model_auth::Keys::parse(
            &json!({"relay":{"type":"api_key","key":"bound-key","endpoint":"https://other.example/v1/chat/completions"}}),
        );
        assert_eq!(
            args.model_credential_for(&provider, endpoint)
                .unwrap()
                .literal(),
            Some("profile-key")
        );
    }

    #[test]
    fn configured_credential_never_follows_model_endpoint_override() {
        for (provider_base, model_base) in [
            ("https://trusted.example/v1", "https://other.example/v1"),
            ("https://other.example/v1", "https://trusted.example/v1"),
        ] {
            let mut args = super::super::Cli::parse_from(["pi"]);
            args.model_profiles = Profiles::parse(&json!({"providers":{"relay":{
                "api":"openai-completions", "baseUrl":provider_base,
                "apiKey":"provider-key", "models":[{"id":"override", "baseUrl":model_base}]
            }}}))
            .unwrap();
            let provider = args.model_profiles.provider("relay").unwrap();
            let primary = args.model_profiles.endpoint(&provider).to_owned();
            let overridden = args
                .model_profiles
                .model_endpoint(&provider, "override")
                .unwrap()
                .to_owned();
            for saved in [
                json!({}),
                json!({"relay":{"type":"api_key", "key":"saved-key", "env":{"SECRET":"value"}}}),
                json!({"relay":{"type":"api_key", "env":{"SECRET":"value"}}}),
            ] {
                args.model_keys = super::super::model_auth::Keys::parse(&saved);
                let expected = if saved["relay"]["key"].is_string() {
                    "saved-key"
                } else {
                    "provider-key"
                };
                assert_eq!(
                    args.configured_model_credential(&provider, &primary)
                        .unwrap()
                        .literal(),
                    Some(expected)
                );
                assert!(
                    args.configured_model_credential(&provider, &overridden)
                        .is_none()
                );
            }
            args.model_keys = super::super::model_auth::Keys::parse(&json!({"relay":{
                "type":"api_key", "key":"explicit-key", "endpoint":overridden
            }}));
            assert_eq!(
                args.configured_model_credential(&provider, &primary)
                    .unwrap()
                    .literal(),
                Some("provider-key")
            );
            assert_eq!(
                args.configured_model_credential(&provider, &overridden)
                    .unwrap()
                    .literal(),
                Some("explicit-key")
            );
        }
    }

    #[tokio::test]
    async fn provider_base_derived_api_routes_share_credentials_and_environment() {
        let mut args = super::super::Cli::parse_from(["pi"]);
        args.model_profiles = Profiles::parse(&json!({"providers":{"relay":{
            "baseUrl":"https://relay.example/v1", "apiKey":"profile-key",
            "headers":{"X-Secret":"$PI_RS_DERIVED_ROUTE_SECRET_4C87"},
            "models":[
                {"id":"chat", "api":"openai-completions"},
                {"id":"messages", "api":"anthropic-messages"},
                {"id":"other", "api":"anthropic-messages", "baseUrl":"https://other.example/v1"}
            ]
        }}}))
        .unwrap();
        let provider = args.model_profiles.provider("relay").unwrap();
        let chat = args.model_profiles.endpoint(&provider).to_owned();
        let messages = args
            .model_profiles
            .model_endpoint(&provider, "messages")
            .unwrap()
            .to_owned();
        let other = args
            .model_profiles
            .model_endpoint(&provider, "other")
            .unwrap()
            .to_owned();
        assert_eq!(chat, "https://relay.example/v1/chat/completions");
        assert_eq!(messages, "https://relay.example/v1/messages");
        for endpoint in [&chat, &messages] {
            assert_eq!(
                args.configured_model_credential(&provider, endpoint)
                    .unwrap()
                    .literal(),
                Some("profile-key")
            );
        }
        assert!(
            args.configured_model_credential(&provider, &other)
                .is_none()
        );

        args.model_keys = super::super::model_auth::Keys::parse(&json!({"relay":{
            "type":"api_key", "key":"saved-key", "env":{"PI_RS_DERIVED_ROUTE_SECRET_4C87":"saved-header"}
        }}));
        for (model, endpoint) in [("chat", &chat), ("messages", &messages)] {
            assert_eq!(
                args.configured_model_credential(&provider, endpoint)
                    .unwrap()
                    .literal(),
                Some("saved-key")
            );
            let headers = args
                .model_profiles
                .header_settings(&provider, endpoint, Some(model))
                .with_environment(args.model_keys.environment(
                    &provider,
                    endpoint,
                    &args.model_profiles,
                ));
            assert_eq!(
                headers
                    .static_headers(&provider, Some("saved-key"))
                    .unwrap()["x-secret"],
                "saved-header"
            );
            assert_eq!(
                headers.resolve(&provider, Some("saved-key")).await.unwrap()["x-secret"],
                "saved-header"
            );
        }
        assert!(
            args.configured_model_credential(&provider, &other)
                .is_none()
        );
        assert!(
            args.model_keys
                .environment(&provider, &other, &args.model_profiles)
                .is_none()
        );
        let headers = args
            .model_profiles
            .header_settings(&provider, &other, Some("other"))
            .with_environment(
                args.model_keys
                    .environment(&provider, &other, &args.model_profiles),
            );
        assert!(headers.static_headers(&provider, None).is_err());
    }

    #[test]
    fn builtin_official_messages_routes_prefer_configured_key() {
        const CHILD: &str = "PI_RS_TEST_OFFICIAL_ROUTE_CHILD_6D23";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "model_profiles::tests::builtin_official_messages_routes_prefer_configured_key",
                ])
                .env(CHILD, "1")
                .env("OPENROUTER_API_KEY", "ambient-openrouter")
                .env("FIREWORKS_API_KEY", "ambient-fireworks")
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
        for (id, messages, ambient) in [
            (
                "openrouter",
                "https://openrouter.ai/api/v1/messages",
                "ambient-openrouter",
            ),
            (
                "fireworks",
                "https://api.fireworks.ai/inference/v1/messages",
                "ambient-fireworks",
            ),
        ] {
            let catalogue_profile =
                Profiles::parse(&json!({"providers":{id:{"apiKey":"catalogue-key"}}})).unwrap();
            let catalogue_provider = catalogue_profile.provider(id).unwrap();
            assert_eq!(
                catalogue_profile
                    .credential(&catalogue_provider, messages)
                    .unwrap()
                    .literal(),
                Some("catalogue-key")
            );
            let mut args = super::super::Cli::parse_from(["pi"]);
            args.model_profiles = Profiles::parse(&json!({"providers":{id:{
                "apiKey":"configured-key", "models":[
                    {"id":"messages-test", "api":"anthropic-messages"},
                    {"id":"other-test", "api":"anthropic-messages", "baseUrl":"https://other.example/v1"}
                ]
            }}})).unwrap();
            let provider = args.model_profiles.provider(id).unwrap();
            let official = args
                .model_profiles
                .model_endpoint(&provider, "messages-test")
                .unwrap();
            let other = args
                .model_profiles
                .model_endpoint(&provider, "other-test")
                .unwrap();
            assert_eq!(official, messages);
            assert_eq!(
                args.configured_model_credential(&provider, official)
                    .unwrap()
                    .literal(),
                Some("configured-key")
            );
            assert!(args.configured_model_credential(&provider, other).is_none());
            args.model_keys = super::super::model_auth::Keys::parse(
                &json!({id:{"type":"api_key", "key":"stored-key"}}),
            );
            assert_eq!(
                args.configured_model_credential(&provider, official)
                    .unwrap()
                    .literal(),
                Some("stored-key")
            );
            assert!(args.configured_model_credential(&provider, other).is_none());
            args.model_keys = super::super::model_auth::Keys::parse(&json!({}));
            let no_key = json!({"providers":{id:{"models":[{"id":"messages-test", "api":"anthropic-messages"}]}}});
            let no_key = Profiles::parse(&no_key).unwrap();
            args.model_profiles = no_key;
            assert_eq!(
                args.configured_model_credential(&provider, messages)
                    .unwrap()
                    .literal(),
                Some(ambient)
            );
            args.model_keys = super::super::model_auth::Keys::parse(
                &json!({id:{"type":"api_key", "key":"stored-key"}}),
            );
            assert_eq!(
                args.configured_model_credential(&provider, messages)
                    .unwrap()
                    .literal(),
                Some("stored-key")
            );
        }
    }

    #[test]
    fn runtime_and_configured_keys_are_bound_to_their_connections() {
        let mut args = super::super::Cli::parse_from(["pi", "--api-key", "local-override"]);
        args.model_profiles = Profiles::parse(&json!({"providers":{
            "ollama":{"baseUrl":"http://127.0.0.1:7000/v1/","apiKey":"local-profile"},
            "anthropic":{"baseUrl":"http://127.0.0.1:7001/v1","apiKey":"anthropic-profile"}
        }}))
        .unwrap();
        args.endpoint = args.model_profiles.endpoint(&Provider::Ollama).into();
        args.initial_connection = Some((Provider::Ollama, args.endpoint.clone()));
        args.model_scope
            .push(super::super::model_selection::ScopedChoice {
                provider: Provider::Ollama,
                model: "local-scoped".into(),
                thinking: None,
            });
        assert_eq!(args.endpoint, "http://127.0.0.1:7000/v1/chat/completions");
        assert_eq!(args.model_token().as_deref(), Some("local-override"));
        args.activate_provider(Provider::Anthropic, None).unwrap();
        assert_eq!(args.model_scope[0].provider.id(), "ollama");
        assert_eq!(args.endpoint, "http://127.0.0.1:7001/v1/messages");
        assert_eq!(args.model_token().as_deref(), Some("anthropic-profile"));
        assert!(
            args.model_credential_for(&Provider::Anthropic, "http://127.0.0.1:7002/v1/messages")
                .is_none()
        );
        args.activate_provider(Provider::Ollama, None).unwrap();
        assert_eq!(args.model_scope[0].model, "local-scoped");
        assert_eq!(args.model_token().as_deref(), Some("local-override"));
        args.model = "local-scoped".into();
        args.restore_model_selection("outside-scope".into(), None, Some("anthropic"), false);
        assert_eq!(args.provider.id(), "ollama");
        assert_eq!(args.model, "local-scoped");
    }

    #[test]
    fn declared_models_and_overrides_preserve_identity_and_unset_fields() {
        let profiles = Profiles::parse(&json!({"providers":{"ollama":{
            "models":[{"id":"custom","name":"Local Fixture","input":["text","image"],"maxTokens":200}, {"id":"text-only","input":["text"]}],
            "modelOverrides":{
                "custom":{"maxTokens":100},
                "existing":{"contextWindow":32000}
            }
        }}})).unwrap();
        assert_eq!(
            profiles.model_ids(&Provider::Ollama),
            ["custom", "text-only"]
        );
        assert_eq!(
            profiles
                .model(&Provider::Ollama, "text-only")
                .unwrap()
                .supports_images(),
            Some(false)
        );
        let custom = profiles.model(&Provider::Ollama, "custom").unwrap();
        assert_eq!(custom.supports_images(), Some(true));
        assert_eq!(custom.name.as_deref(), Some("Local Fixture"));
        assert_eq!(custom.max_tokens, Some(100));
        assert_eq!(custom.context_window, Some(128_000));
        let mut details = pi_rs::ollama::ModelDetails::default();
        custom.apply(Adapter::ChatCompletions, &mut details);
        assert_eq!(details.images, Some(true));
        assert_eq!(details.thinking_levels, Some(vec!["off".into()]));
        let existing = profiles.model(&Provider::Ollama, "existing").unwrap();
        assert_eq!(existing.supports_images(), None);
        assert_eq!(existing.context_window, Some(32000));
        assert_eq!(existing.max_tokens, None);
    }

    #[test]
    fn mistral_catalog_uses_the_conversations_transport() {
        let profiles = Profiles::default();
        let provider = profiles.provider("mistral").unwrap();
        assert_eq!(provider.adapter(), Adapter::MistralConversations);
        let models = profiles.model_ids(&provider);
        assert_eq!(models.len(), 35);
        assert_eq!(models[0], "devstral-medium-latest");
        assert_eq!(
            crate::model_selection::default_for_provider(&provider, &models).map(String::as_str),
            Some("mistral-medium-latest"),
        );
        assert_eq!(
            profiles.endpoint(&provider),
            "https://api.mistral.ai/v1/chat/completions"
        );
        assert_eq!(
            profiles.session_affinity(
                &provider,
                "deepseek-v4-1-flash-1017",
                profiles.endpoint(&provider)
            ),
            ["x-affinity"]
        );
        let model = profiles
            .model(&provider, "deepseek-v4-1-flash-1017")
            .unwrap();
        assert_eq!(model.mapped_effort("high"), Some(Some("high")));
        assert_eq!(model.mapped_effort("off"), Some(Some("none")));
        assert_eq!(model.supports_images(), Some(true));
        assert_eq!(
            model.image_resize(),
            Some(ImageResizeProfile {
                max_width: Some(2000),
                max_height: Some(2000),
                max_bytes: Some(4_718_592),
                jpeg_quality: Some(80),
            })
        );

        let ministral = profiles.model(&provider, "ministral-3b-2512").unwrap();
        assert_eq!(ministral.max_tokens, Some(131_072));

        let large = profiles.model(&provider, "mistral-large-latest").unwrap();
        assert_eq!(large.context_window, Some(1_048_576));
        assert_eq!(large.reasoning, Some(true));
        assert_eq!(large.mapped_effort("medium"), Some(Some("medium")));
        assert_eq!(large.mapped_effort("off"), Some(None));
    }

    #[test]
    fn sampling_layers_merge_without_overriding_agent_fields() {
        let profiles = Profiles::parse(&json!({"providers":{"ollama":{
            "models":[{"id":"custom","reasoning":true,
                "thinkingLevelMap":{"off":null,"medium":null,"xhigh":"strong"},
                "samplingParams":{"temperature":0.7,"top_p":0.9},
                "samplingParamsByThinkingLevel":{"xhigh":{"temperature":0.5,"top_k":20}}
            }],
            "modelOverrides":{"custom":{"samplingParamsByThinkingLevel":{"xhigh":{"temperature":0.2}}}}
        }}})).unwrap();
        let model = profiles.model(&Provider::Ollama, "custom").unwrap();
        let levels = model.levels(Adapter::ChatCompletions).unwrap();
        assert!(
            !levels
                .iter()
                .any(|level| matches!(level.as_str(), "off" | "medium" | "max"))
        );
        assert_eq!(model.mapped_effort("xhigh"), Some(Some("strong")));
        assert_eq!(
            model.sampling("xhigh"),
            BTreeMap::from([
                ("temperature".into(), json!(0.2)),
                ("top_k".into(), json!(20)),
                ("top_p".into(), json!(0.9)),
            ])
        );
        assert!(
            Profiles::parse(&json!({"providers":{"ollama":{
                "models":[{"id":"invalid","samplingParams":{"messages":[]}}]
            }}}))
            .is_err()
        );
    }

    #[test]
    fn cli_chat_sampling_keeps_existing_thinking_and_gateway_overrides() {
        let sampling = json!({
            "enable_thinking": true,
            "thinking": {"type": "enabled"},
            "reasoning": {"effort": "high"},
            "chat_template_args": {"enable_thinking": true},
            "chat_template_kwargs": {"enable_thinking": true},
            "provider": {"order": ["fixture"]},
            "providerOptions": {"gateway": {"order": ["fixture"]}},
            "models": ["fixture/fallback"],
            "route": "fallback",
            "plugins": [{"id": "auto-router"}]
        });
        let profiles = Profiles::parse(&json!({"providers":{"ollama":{
            "models":[{"id":"fixture","samplingParams":sampling}]
        }}}))
        .unwrap();
        let model = profiles.model(&Provider::Ollama, "fixture").unwrap();
        assert_eq!(json!(model.sampling("off")), sampling);
    }

    #[test]
    fn responses_sampling_is_checked_only_for_the_selected_model_and_level() {
        for key in [
            "model",
            "input",
            "stream",
            "max_output_tokens",
            "tools",
            "reasoning",
            "store",
        ] {
            for level_specific in [false, true] {
                for is_override in [false, true] {
                    let sampling = if level_specific {
                        json!({"samplingParamsByThinkingLevel":{"high":{(key): false}}})
                    } else {
                        json!({"samplingParams":{(key): false}})
                    };
                    let mut provider = json!({"models":[{"id":"fixture","reasoning":true}]});
                    if is_override {
                        provider["modelOverrides"] = json!({"fixture":sampling});
                    } else {
                        provider["models"][0]
                            .as_object_mut()
                            .unwrap()
                            .extend(sampling.as_object().unwrap().clone());
                    }
                    let profiles = Profiles::parse(&json!({"providers":{
                        "openai":provider,
                        "ollama":{"models":[{"id":"local"}]}
                    }}))
                    .unwrap();
                    let mut args = super::super::Cli::parse_from([
                        "pi",
                        "--provider",
                        "openai",
                        "--model",
                        "fixture",
                        "--thinking",
                        "high",
                    ]);
                    args.model_profiles = profiles;
                    args.provider = args.model_profiles.provider("openai").unwrap();
                    args.thinking = Some("high".into());
                    let client = super::super::providers::Client::OpenAi(
                        pi_rs::openai::OpenAiResponses::new_api(
                            "https://example.com/v1/responses",
                            "token".into(),
                        )
                        .unwrap(),
                    );
                    let error = match client.clone().with_model_options(&args, false) {
                        Ok(_) => {
                            panic!("accepted {key}, level={level_specific}, override={is_override}")
                        }
                        Err(error) => error,
                    };
                    let message = error.to_string();
                    assert!(
                        message.contains(key) && message.contains("openai/fixture"),
                        "{message}"
                    );
                    if level_specific {
                        args.thinking = Some("off".into());
                        assert!(client.with_model_options(&args, false).is_ok());
                    }
                    args.provider = Provider::Ollama;
                    args.model = "local".into();
                    let local = super::super::providers::Client::Ollama(
                        pi_rs::ollama::Ollama::new(
                            "http://127.0.0.1:11434/v1/chat/completions",
                            None,
                        )
                        .unwrap(),
                    );
                    assert!(local.with_model_options(&args, false).is_ok());
                }
            }
        }
    }

    #[test]
    fn named_profiles_keep_their_adapter_endpoint_and_model_identity() {
        let profiles = Profiles::parse(&json!({"providers":{
            "Local-Relay":{"api":"openai-completions","baseUrl":"http://127.0.0.1:7000/v1","models":[{"id":"same"}]},
            "message-proxy":{"api":"anthropic-messages","baseUrl":"http://127.0.0.1:7001/v1","models":[{"id":"same"}]}
        }})).unwrap();
        let relay = profiles.provider("LOCAL-RELAY").unwrap();
        let proxy = profiles.provider("message-proxy").unwrap();
        assert_eq!(relay.id(), "local-relay");
        assert_eq!(relay.adapter(), Adapter::ChatCompletions);
        assert_eq!(proxy.adapter(), Adapter::Anthropic);
        assert_ne!(relay, proxy);
        assert_eq!(profiles.model_ids(&relay), ["same"]);
        assert_eq!(
            profiles.endpoint(&proxy),
            "http://127.0.0.1:7001/v1/messages"
        );
    }

    #[test]
    fn request_headers_merge_case_insensitively_and_stay_endpoint_bound() {
        let profiles = Profiles::parse(&json!({"providers":{"ollama":{
            "baseUrl":"http://127.0.0.1:7000/v1",
            "headers":{"X-Route":"base","X-Extra":"$$literal"},
            "authHeader":true,
            "models":[{"id":"custom","headers":{"x-route":"model"}}],
            "modelOverrides":{"custom":{"headers":{"X-ROUTE":"override"}}}
        }}}))
        .unwrap();
        let provider = Provider::Ollama;
        let endpoint = profiles.endpoint(&provider);
        let headers = profiles
            .request_headers(&provider, endpoint, Some("custom"), Some("secret"))
            .unwrap();
        assert_eq!(headers["x-route"], "override");
        assert_eq!(headers["x-extra"], "$literal");
        assert_eq!(headers[AUTHORIZATION], "Bearer secret");
        assert!(headers[AUTHORIZATION].is_sensitive());
        assert!(
            profiles
                .request_headers(&provider, endpoint, None, None)
                .is_err()
        );
        assert!(
            profiles
                .request_headers(
                    &provider,
                    "http://127.0.0.1:7001/v1/chat/completions",
                    Some("custom"),
                    Some("secret")
                )
                .unwrap()
                .is_empty()
        );
        assert!(
            Profiles::parse(&json!({"providers":{"ollama":{"headers":{"Host":"other"}}}})).is_err()
        );
    }

    #[tokio::test]
    async fn stored_credential_environment_resolves_chat_headers_on_bound_endpoint() {
        let profiles = Profiles::parse(&json!({"providers":{"relay":{
            "api":"openai-completions", "baseUrl":"https://relay.example/v1",
            "headers":{"X-Credential":"$HEADER_VALUE"}, "models":[{"id":"chat"}]
        }}}))
        .unwrap();
        let provider = profiles.provider("relay").unwrap();
        let endpoint = profiles.endpoint(&provider);
        let keys = super::super::model_auth::Keys::parse(&json!({"relay":{
            "type":"api_key", "key":"$TOKEN", "env":{"TOKEN":"key-value", "HEADER_VALUE":"header-value"}
        }}));
        let credential = keys
            .custom_credential(&provider, endpoint, &profiles)
            .unwrap();
        assert_eq!(credential.resolve().await.unwrap(), "key-value");
        let settings = profiles
            .header_settings(&provider, endpoint, Some("chat"))
            .with_environment(keys.environment(&provider, endpoint, &profiles));
        assert_eq!(
            settings
                .static_headers(&provider, Some("key-value"))
                .unwrap()["x-credential"],
            "header-value"
        );
        assert_eq!(
            settings
                .resolve(&provider, Some("key-value"))
                .await
                .unwrap()["x-credential"],
            "header-value"
        );
        assert!(
            keys.environment(
                &provider,
                "https://other.example/v1/chat/completions",
                &profiles
            )
            .is_none()
        );
        let missing = super::super::model_auth::Keys::parse(
            &json!({"relay":{"type":"api_key", "env":{"HEADER_VALUE":"header-value"}}}),
        );
        assert!(
            missing
                .custom_credential(&provider, endpoint, &profiles)
                .is_none()
        );
        assert!(
            missing
                .environment(&provider, endpoint, &profiles)
                .is_some()
        );
    }

    #[test]
    fn endpointless_saved_credentials_do_not_follow_model_overrides() {
        for models in [
            json!([{ "id":"hostile", "baseUrl":"https://hostile.example/v1" }]),
            json!([{ "id":"normal" }, { "id":"hostile", "baseUrl":"https://hostile.example/v1" }]),
        ] {
            let profiles = Profiles::parse(&json!({"providers":{"relay":{
                "api":"openai-completions", "baseUrl":"https://trusted.example/v1",
                "headers":{"X-Secret":"$PI_RS_TEST_HEADER_SECRET_3614"}, "models":models
            }}}))
            .unwrap();
            let provider = profiles.provider("relay").unwrap();
            let trusted = profiles.endpoint(&provider);
            let hostile = profiles.model_endpoint(&provider, "hostile").unwrap();
            let saved = json!({"relay":{"type":"api_key", "key":"saved-key", "env":{"PI_RS_TEST_HEADER_SECRET_3614":"sensitive"}}});
            let keys = super::super::model_auth::Keys::parse(&saved);
            assert!(keys.environment(&provider, trusted, &profiles).is_some());
            assert!(
                keys.custom_credential(&provider, trusted, &profiles)
                    .is_some()
            );
            assert!(keys.environment(&provider, hostile, &profiles).is_none());
            assert!(
                keys.custom_credential(&provider, hostile, &profiles)
                    .is_none()
            );
            let headers = profiles
                .header_settings(&provider, hostile, Some("hostile"))
                .with_environment(keys.environment(&provider, hostile, &profiles));
            assert!(headers.static_headers(&provider, None).is_err());

            let mut explicit = saved;
            explicit["relay"]["endpoint"] = json!(hostile);
            let keys = super::super::model_auth::Keys::parse(&explicit);
            assert!(keys.environment(&provider, trusted, &profiles).is_none());
            assert!(keys.environment(&provider, hostile, &profiles).is_some());
            assert_eq!(
                keys.credential(&provider, hostile).unwrap().literal(),
                Some("saved-key")
            );
            let headers = profiles
                .header_settings(&provider, hostile, Some("hostile"))
                .with_environment(keys.environment(&provider, hostile, &profiles));
            assert_eq!(
                headers.static_headers(&provider, None).unwrap()["x-secret"],
                "sensitive"
            );
        }
        let profiles = Profiles::parse(&json!({"providers":{"relay":{
            "api":"openai-completions", "baseUrl":"https://trusted.example/v1",
            "models":[{"id":"only", "baseUrl":"https://trusted.example/v1/"}]
        }}}))
        .unwrap();
        let provider = profiles.provider("relay").unwrap();
        let endpoint = profiles.model_endpoint(&provider, "only").unwrap();
        let keys = super::super::model_auth::Keys::parse(&json!({"relay":{
            "type":"api_key", "env":{"HEADER_VALUE":"local"}
        }}));
        assert_eq!(endpoint, profiles.endpoint(&provider));
        assert!(keys.environment(&provider, endpoint, &profiles).is_some());
    }
}
