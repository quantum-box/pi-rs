//! Native Google Gemini Generate Content, Interactions and model catalog support.

mod ai_ultra;
mod interactions;
mod interactions_errors;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub mod oauth;

pub use ai_ultra::{
    AI_ULTRA_CONTEXT_WINDOW, AI_ULTRA_DEFAULT_MODEL, AI_ULTRA_MAX_IMAGES,
    AI_ULTRA_MAX_REQUEST_BYTES, AI_ULTRA_MAX_TOKENS, AI_ULTRA_PROVIDER_ID, AI_ULTRA_PROVIDER_NAME,
    AiUltraModel, ai_ultra_models,
};
pub use interactions::interactions_thinking_levels;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use pi_rs_core::{
    Error, Message, Model, ModelApi, ModelEvent, ModelMetadata, ModelRequest, ModelStream,
    ProviderReplay, ResolvedModelIdentity, Result, ToolCall, Usage, extract_tool_images,
};
use reqwest::{
    Client, Response, Url,
    header::{HeaderMap, HeaderValue},
};
use serde_json::{Value, json};

pub const DEFAULT_ENDPOINT: &str = "https://generativelanguage.googleapis.com/v1beta";
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct CatalogEntry {
    pub id: String,
    pub context_window: Option<u32>,
    pub max_output_tokens: Option<u32>,
    pub reasoning: bool,
    pub thinking_levels: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    WaitingForModel,
    Thinking,
    Generating,
    PreparingTool,
}

type ReasoningObserver = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
pub struct Google {
    client: Client,
    http_proxies: Vec<reqwest::Proxy>,
    provider_retry: pi_rs_core::ProviderRetry,
    endpoint: Url,
    vertex: bool,
    interactions: bool,
    ai_ultra: bool,
    bearer: Option<HeaderValue>,
    api_key: HeaderValue,
    provider: Arc<str>,
    replay_scope: Arc<str>,
    headers: HeaderMap,
    user_agent: Option<HeaderValue>,
    catalog: Arc<RwLock<BTreeMap<String, CatalogEntry>>>,
    probe_context: bool,
    thinking: Option<String>,
    thinking_budgets: Option<Value>,
    disabled_thinking_fallback: Option<String>,
    reasoning_supported: Option<bool>,
    strict_tool_support: Option<bool>,
    strict_tool_models: BTreeMap<String, bool>,
    strict_tool_route_default: bool,
    strict_tool_routes: BTreeMap<String, bool>,
    bound_tools: Option<(Vec<Value>, bool)>,
    progress: Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    reasoning: Option<ReasoningObserver>,
}

impl Google {
    pub fn new(endpoint: &str, key: &str) -> Result<Self> {
        let endpoint = Url::parse(endpoint)
            .map_err(|_| Error::Config("invalid Google Gemini API base URL".into()))?;
        let loopback = matches!(
            endpoint.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]")
        );
        if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && loopback))
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(Error::Config("Google Gemini base URL must use HTTPS or loopback HTTP with no credentials, query, or fragment".into()));
        }
        let mut api_key = HeaderValue::from_str(key)
            .ok()
            .filter(|key| !key.is_empty())
            .ok_or_else(|| Error::Config("missing or invalid Google Gemini API key".into()))?;
        api_key.set_sensitive(true);
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| Error::Config("could not build Google Gemini HTTP client".into()))?;
        Ok(Self {
            client,
            http_proxies: Vec::new(),
            provider_retry: pi_rs_core::ProviderRetry::default(),
            endpoint,
            vertex: false,
            interactions: false,
            ai_ultra: false,
            bearer: None,
            api_key,
            provider: Arc::from("google"),
            replay_scope: Arc::from("google"),
            headers: HeaderMap::new(),
            user_agent: pi_rs_core::ClientIdentity::default().native_user_agent()?,
            catalog: Arc::default(),
            probe_context: true,
            thinking: None,
            thinking_budgets: None,
            disabled_thinking_fallback: None,
            reasoning_supported: None,
            strict_tool_support: None,
            strict_tool_models: BTreeMap::new(),
            strict_tool_route_default: true,
            strict_tool_routes: BTreeMap::new(),
            bound_tools: None,
            progress: None,
            reasoning: None,
        })
    }

    /// Use a Google AI Ultra plan access token and the approved app's `app/version` identity.
    /// The model catalog and Google endpoint are fixed for this provider.
    pub fn new_ai_ultra(access_token: &str, client_identity: &str) -> Result<Self> {
        if access_token.is_empty() || access_token.bytes().any(|byte| !byte.is_ascii_graphic()) {
            return Err(Error::Config("invalid Google AI Ultra access token".into()));
        }
        if !client_identity
            .split_once('/')
            .is_some_and(|(app, version)| http_token(app) && http_token(version))
        {
            return Err(Error::Config(
                "Google AI Ultra client identity must use app/version".into(),
            ));
        }
        let user_agent = HeaderValue::from_str(client_identity)
            .map_err(|_| Error::Config("invalid Google AI Ultra client identity".into()))?;
        let mut client = Self::new(DEFAULT_ENDPOINT, access_token)?.with_interactions(true)?;
        client.ai_ultra = true;
        client.provider = Arc::from(AI_ULTRA_PROVIDER_ID);
        client.replay_scope = Arc::from(AI_ULTRA_PROVIDER_ID);
        client
            .headers
            .insert(reqwest::header::USER_AGENT, user_agent);
        Ok(client)
    }

    /// Use Vertex AI's publisher model collection with a Cloud API key or access token.
    pub fn with_vertex(mut self, bearer: bool) -> Result<Self> {
        if self.ai_ultra {
            return Err(Error::Config(
                "Google AI Ultra requires per-user quota".into(),
            ));
        }
        self.vertex = true;
        self.interactions = false;
        self.probe_context = false;
        if self.provider.as_ref() == "google" {
            self.provider = Arc::from("google-vertex");
        }
        if self.replay_scope.as_ref() == "google" {
            self.replay_scope =
                pi_rs_core::endpoint_replay_scope("google-vertex", self.endpoint.as_str()).into();
        }
        self.with_bearer(bearer)
    }

    /// Use the stateless Gemini Interactions API. With per-user quota enabled,
    /// the constructor credential is a caller-supplied OAuth access token.
    pub fn with_interactions(mut self, per_user_quota: bool) -> Result<Self> {
        if self.ai_ultra && !per_user_quota {
            return Err(Error::Config(
                "Google AI Ultra requires per-user quota".into(),
            ));
        }
        self.vertex = false;
        self.interactions = true;
        self.probe_context = false;
        self.with_bearer(per_user_quota)
    }

    pub fn uses_interactions(&self) -> bool {
        self.interactions
    }

    fn with_bearer(mut self, bearer: bool) -> Result<Self> {
        self.bearer = if bearer {
            let mut auth = HeaderValue::from_str(&format!(
                "Bearer {}",
                self.api_key.to_str().unwrap_or_default(),
            ))
            .map_err(|_| Error::Config("invalid Google access token".into()))?;
            auth.set_sensitive(true);
            Some(auth)
        } else {
            None
        };
        Ok(self)
    }

    fn authenticate(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let request = match &self.bearer {
            Some(bearer) => request.header(reqwest::header::AUTHORIZATION, bearer.clone()),
            None => request.header("x-goog-api-key", self.api_key.clone()),
        };
        let mut headers = self.headers.clone();
        if self.interactions {
            headers.remove(reqwest::header::AUTHORIZATION);
            headers.remove("x-goog-api-key");
        }
        request.headers(headers)
    }

    fn model_post(&self, url: Url) -> reqwest::RequestBuilder {
        let mut request = self.client.post(url);
        if !self.ai_ultra
            && !self.headers.contains_key(reqwest::header::USER_AGENT)
            && let Some(user_agent) = &self.user_agent
        {
            request = request.header(reqwest::header::USER_AGENT, user_agent.clone());
        }
        self.authenticate(request)
    }

    fn api(&self) -> ModelApi {
        if self.interactions {
            ModelApi::GoogleInteractions
        } else if self.vertex {
            ModelApi::GoogleVertex
        } else {
            ModelApi::GoogleGenerativeAi
        }
    }

    pub fn with_http_idle_timeout(self, timeout: Option<Duration>) -> Result<Self> {
        let proxies = self.http_proxies.clone();
        self.with_http_options(timeout, &proxies)
    }

    /// Configure the per-read deadline and explicit HTTP proxies.
    pub fn with_http_options(
        mut self,
        timeout: Option<Duration>,
        proxies: &[reqwest::Proxy],
    ) -> Result<Self> {
        if self.ai_ultra && !proxies.is_empty() {
            return Err(Error::Config(
                "Google AI Ultra requires a direct connection".into(),
            ));
        }
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10));
        for proxy in proxies {
            builder = builder.proxy(proxy.clone());
        }
        if let Some(timeout) = timeout {
            builder = builder.read_timeout(timeout);
        }
        self.client = builder
            .build()
            .map_err(|_| Error::Config("could not build Google Gemini HTTP client".into()))?;
        self.http_proxies = proxies.to_vec();
        Ok(self)
    }

    /// Configure retries for retryable HTTP statuses before streaming.
    pub fn with_provider_retry(mut self, policy: pi_rs_core::ProviderRetry) -> Self {
        self.provider_retry = policy;
        self
    }

    /// Bind signed Gemini parts to a named provider and its model route.
    pub fn with_provider(mut self, provider: &str, replay_scope: impl Into<Arc<str>>) -> Self {
        if !self.ai_ultra {
            self.provider = Arc::from(provider);
            self.replay_scope = replay_scope.into();
        }
        self
    }

    /// Return the configured request headers for protected context identity.
    pub fn context_headers(&self) -> reqwest::header::HeaderMap {
        self.headers.clone()
    }

    #[doc(hidden)]
    pub async fn prepare_header_override(&self, headers: &HeaderMap) -> Option<HeaderMap> {
        if self.ai_ultra {
            return None;
        }
        pi_rs_core::provider_header_session_id()?;
        let secrets = [self.api_key.to_str().unwrap_or_default().to_owned()];
        pi_rs_core::prepare_provider_headers(headers, &secrets).await
    }

    /// Set the fallback User-Agent for model requests with no explicit User-Agent.
    pub fn with_client_identity(mut self, identity: &pi_rs_core::ClientIdentity) -> Result<Self> {
        if !self.ai_ultra {
            self.user_agent = identity.native_user_agent()?;
        }
        Ok(self)
    }

    pub fn with_headers(mut self, headers: HeaderMap) -> Self {
        if !self.ai_ultra {
            self.headers = headers;
        }
        self
    }

    /// Add request defaults while preserving explicitly configured headers.
    pub fn with_default_headers(mut self, headers: &HeaderMap) -> Self {
        if !self.ai_ultra {
            for (name, value) in headers {
                self.headers
                    .entry(name.clone())
                    .or_insert_with(|| value.clone());
            }
        }
        self
    }

    pub fn with_context_probe(mut self, enabled: bool) -> Self {
        self.probe_context = enabled && !self.vertex && !self.interactions;
        self
    }
    pub fn with_thinking(mut self, thinking: Option<&str>) -> Self {
        self.thinking = thinking.map(str::to_owned);
        self
    }
    /// Configure optional Pi thinking budgets for token-budget Gemini models.
    pub fn with_thinking_budget_settings(mut self, budgets: Option<Value>) -> Self {
        self.thinking_budgets = budgets;
        self
    }
    /// Select the mapped fallback for a discrete model that cannot disable thinking.
    pub fn with_disabled_thinking_fallback(mut self, fallback: Option<&str>) -> Self {
        self.disabled_thinking_fallback = fallback.map(str::to_owned);
        self
    }
    /// Apply configured reasoning capability when model discovery is unavailable.
    pub fn with_reasoning_support(mut self, supported: Option<bool>) -> Self {
        self.reasoning_supported = supported;
        self
    }
    /// Override model-derived strict tool support for compatible endpoints.
    pub fn with_strict_tool_support(mut self, supported: Option<bool>) -> Self {
        self.strict_tool_support = supported;
        self.strict_tool_models.clear();
        self.strict_tool_route_default = true;
        self.strict_tool_routes.clear();
        self
    }

    /// Bind provider defaults and model-specific overrides for the final request model.
    pub fn with_strict_tool_policy(
        mut self,
        default: Option<bool>,
        models: BTreeMap<String, bool>,
    ) -> Self {
        self.strict_tool_support = default;
        self.strict_tool_models = models;
        self
    }

    /// Bind effective route eligibility for each model and unknown model IDs.
    pub fn with_strict_tool_routes(
        mut self,
        default: bool,
        models: BTreeMap<String, bool>,
    ) -> Self {
        self.strict_tool_route_default = default;
        self.strict_tool_routes = models;
        self
    }

    fn strict_tool_route_allowed(&self, model: &str) -> bool {
        self.strict_tool_routes
            .get(model)
            .or_else(|| match model.strip_prefix("models/") {
                Some(id) => self.strict_tool_routes.get(id),
                None => self.strict_tool_routes.get(&format!("models/{model}")),
            })
            .copied()
            .unwrap_or(self.strict_tool_route_default)
    }

    pub fn prepare_bound_tool_dispatch(
        &self,
        request: &ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
        context: &pi_rs_core::ToolDispatchContext,
    ) -> Result<Box<dyn pi_rs_core::PreparedToolDispatch>> {
        if self.interactions {
            return Err(Error::Config(
                "Google Interactions does not support prepared tool dispatch".into(),
            ));
        }
        if request.tools.len() != declarations.len()
            || request
                .tools
                .iter()
                .zip(declarations)
                .any(|(a, b)| a != &b.spec)
        {
            return Err(Error::Config(
                "tool declarations do not match the effective request".into(),
            ));
        }
        if declarations.iter().any(|declaration| {
            matches!(
                declaration.constrained_sampling,
                Some(pi_rs_core::ToolConstraint::JsonSchema { .. })
            )
        }) && !self.strict_tool_route_allowed(&request.model)
        {
            return Err(Error::Config("Google strict-tool capability cannot be resolved for the final request model and route".into()));
        }
        let supported = self
            .strict_tool_models
            .get(&request.model)
            .or_else(|| self.strict_tool_models.get(model_id(&request.model)))
            .copied()
            .or(self.strict_tool_support)
            .unwrap_or_else(|| gemini_major(model_id(&request.model)).is_some_and(|v| v >= 3));
        let mut effective = Vec::new();
        let mut schemas = Vec::new();
        let mut validated = false;
        for declaration in declarations {
            let spec = &declaration.spec;
            let strict = match &declaration.constrained_sampling {
                Some(pi_rs_core::ToolConstraint::JsonSchema { strict }) => {
                    pi_rs_core::resolve_strict_tool_schema(
                        &spec.name,
                        &spec.parameters,
                        *strict,
                        supported,
                        |_, _| false,
                    )
                    .map_err(|e| Error::Config(e.to_string()))?
                }
                _ => None,
            };
            let sampling = if strict.is_some() {
                validated = true;
                pi_rs_core::EffectiveToolSampling::StrictJsonSchema {
                    original_schema: spec.parameters.clone(),
                    normalization_version: pi_rs_core::STRICT_TOOL_NORMALIZATION_VERSION,
                }
            } else {
                pi_rs_core::EffectiveToolSampling::Unconstrained
            };
            schemas.push(rewrite_const_as_enum(
                strict.as_ref().unwrap_or(&spec.parameters),
                false,
            ));
            effective.push(pi_rs_core::EffectiveToolDeclaration {
                spec: spec.clone(),
                sampling,
            });
        }
        pi_rs_core::validate_effective_tool_declarations(request, declarations, &effective)
            .map_err(|e| Error::Config(e.to_string()))?;
        let snapshot =
            pi_rs_core::ToolDecisionSnapshot::capture(context, request, declarations, &effective)
                .map_err(|e| Error::Config(e.to_string()))?;
        let mut reservation = request.clone();
        for (tool, schema) in reservation.tools.iter_mut().zip(&schemas) {
            tool.parameters = schema.clone();
        }
        let mut client = self.clone();
        client.bound_tools = Some((schemas, validated));
        Ok(Box::new(PreparedGoogleDispatch {
            client,
            request: request.clone(),
            reservation,
            effective,
            snapshot,
            context: context.clone(),
        }))
    }

    // Declaration-only streams cannot return the effective decision needed for
    // normalization and journaling. Resolve first and fail closed if strict.
    async fn stream_unretained_declarations(
        &self,
        request: ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
        context: pi_rs_core::ToolDispatchContext,
    ) -> Result<pi_rs_core::DetailedModelStream> {
        if self.interactions {
            pi_rs_core::validate_legacy_tool_declarations(&request, declarations)?;
            return self.stream_interactions(request).await;
        }
        let prepared = self.prepare_bound_tool_dispatch(&request, declarations, &context)?;
        pi_rs_core::validate_prepared_tool_dispatch(
            prepared.as_ref(),
            &context,
            &request,
            declarations,
        )?;
        if prepared.effective_tools().iter().any(|tool| {
            matches!(
                tool.sampling,
                pi_rs_core::EffectiveToolSampling::StrictJsonSchema { .. }
            )
        }) {
            return Err(Error::Config("strict tool sampling requires prepared dispatch so its effective decisions can be retained".into()));
        }
        prepared.dispatch().await
    }

    pub fn with_progress(mut self, observer: impl Fn(Progress) + Send + Sync + 'static) -> Self {
        self.progress = Some(Arc::new(observer));
        self
    }
    pub fn with_reasoning(mut self, observer: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.reasoning = Some(Arc::new(observer));
        self
    }

    fn error_secrets(&self) -> Vec<String> {
        pi_rs_core::provider_error_secrets(
            self.api_key.to_str().ok(),
            self.headers.iter().filter_map(|(name, value)| {
                value.to_str().ok().map(|value| (name.as_str(), value))
            }),
        )
    }

    fn url(&self, resource: Option<&str>) -> Url {
        let mut url = self.endpoint.clone();
        let mut segments = url.path_segments_mut().expect("HTTP base URL");
        segments.pop_if_empty();
        if self.vertex {
            segments.extend(["publishers", "google"]);
        }
        segments.push("models");
        if let Some(resource) = resource {
            segments.push(resource);
        }
        drop(segments);
        url
    }

    async fn read_model(&self, url: Url) -> Result<Value> {
        let response = self
            .authenticate(self.client.get(url))
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|_| Error::Model("Google model catalog request failed".into()))?;
        let mut response = check_status(response, &self.error_secrets()).await?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Error::Model("Google model catalog response interrupted".into()))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(Error::Model(
                    "Google model catalog exceeds size limit".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub fn cached_model(&self, id: &str) -> Option<CatalogEntry> {
        if self.ai_ultra {
            let id = self.interactions_model_id(id);
            return ai_ultra_models()
                .iter()
                .find(|entry| entry.id == id)
                .map(ultra_catalog_entry);
        }
        if self.interactions {
            return None;
        }
        self.catalog
            .read()
            .expect("Google catalog")
            .get(model_id(id))
            .cloned()
    }

    pub async fn model(&self, id: &str) -> Option<CatalogEntry> {
        if self.interactions {
            return self.cached_model(id);
        }
        let id = model_id(id);
        if !valid_model_id(id) {
            return None;
        }
        if let Some(entry) = self.cached_model(id) {
            return Some(entry);
        }
        let raw = self.read_model(self.url(Some(id))).await.ok()?;
        let entry = catalog_entry(&raw)?;
        if entry.id != id {
            return None;
        }
        self.catalog
            .write()
            .expect("Google catalog")
            .insert(entry.id.clone(), entry.clone());
        Some(entry)
    }

    pub async fn models(&self) -> Result<Vec<CatalogEntry>> {
        if self.ai_ultra {
            return Ok(ai_ultra_models().iter().map(ultra_catalog_entry).collect());
        }
        if self.interactions {
            return Ok(Vec::new());
        }
        let mut entries = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut page = None::<String>;
        for _ in 0..32 {
            let mut url = self.url(None);
            if let Some(cursor) = &page {
                url.query_pairs_mut().append_pair("pageToken", cursor);
            }
            let value = self.read_model(url).await?;
            let models = value["models"]
                .as_array()
                .ok_or_else(|| Error::Model("invalid Google model catalog".into()))?;
            for raw in models {
                if let Some(entry) = catalog_entry(raw) {
                    entries.insert(entry.id.clone(), entry);
                }
            }
            page = value["nextPageToken"]
                .as_str()
                .filter(|token| !token.is_empty())
                .map(str::to_owned);
            let Some(cursor) = &page else {
                self.catalog
                    .write()
                    .expect("Google catalog")
                    .extend(entries.clone());
                return Ok(entries.into_values().collect());
            };
            if !seen.insert(cursor.clone()) {
                return Err(Error::Model(
                    "Google model catalog repeated a page token".into(),
                ));
            }
        }
        Err(Error::Model(
            "Google model catalog exceeded pagination limit".into(),
        ))
    }
}

fn model_id(model: &str) -> &str {
    model.strip_prefix("models/").unwrap_or(model)
}

fn http_token(token: &str) -> bool {
    !token.is_empty()
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

fn ultra_catalog_entry(model: &AiUltraModel) -> CatalogEntry {
    CatalogEntry {
        id: model.id.into(),
        context_window: Some(AI_ULTRA_CONTEXT_WINDOW),
        max_output_tokens: Some(AI_ULTRA_MAX_TOKENS),
        reasoning: true,
        thinking_levels: model
            .thinking_levels
            .iter()
            .map(|&level| level.into())
            .collect(),
    }
}

fn valid_model_id(id: &str) -> bool {
    !id.is_empty()
        && !matches!(id, "." | "..")
        && id.len() <= 160
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn catalog_entry(raw: &Value) -> Option<CatalogEntry> {
    let id = model_id(raw["name"].as_str()?);
    if !valid_model_id(id)
        || !raw["supportedGenerationMethods"]
            .as_array()
            .is_some_and(|methods| methods.iter().any(|method| method == "generateContent"))
    {
        return None;
    }
    let enabled = raw["thinking"]
        .as_bool()
        .unwrap_or_else(|| family(id).is_some());
    let limit = |field: &str| {
        raw[field]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| *n != 0)
    };
    Some(CatalogEntry {
        id: id.into(),
        context_window: limit("inputTokenLimit"),
        max_output_tokens: limit("outputTokenLimit"),
        reasoning: enabled,
        thinking_levels: available_thinking(id, enabled)
            .into_iter()
            .map(str::to_owned)
            .collect(),
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ThinkingFamily {
    LevelPro,
    LevelFlash,
    BudgetPro,
    BudgetFlash,
}

fn family(id: &str) -> Option<ThinkingFamily> {
    let normalized = id.to_ascii_lowercase();
    let id = normalized.as_str();
    let gemini = gemini_version(id);
    if gemini.is_some_and(|(version, _)| version >= 3)
        || matches!(id, "gemini-flash-latest" | "gemini-flash-lite-latest")
        || id.starts_with("gemma-4")
        || id.starts_with("gemma4-")
    {
        let model = gemini.map_or(id, |(_, model)| model);
        Some(if model.contains("-pro") {
            ThinkingFamily::LevelPro
        } else {
            ThinkingFamily::LevelFlash
        })
    } else if id.starts_with("gemini-2.5") {
        Some(if id.contains("-pro") {
            ThinkingFamily::BudgetPro
        } else {
            ThinkingFamily::BudgetFlash
        })
    } else {
        None
    }
}

fn gemini_major(id: &str) -> Option<u32> {
    gemini_version(&id.to_ascii_lowercase()).map(|(version, _)| version)
}

fn gemini_version(id: &str) -> Option<(u32, &str)> {
    id.match_indices("gemini-").find_map(|(start, marker)| {
        let model = &id[start..];
        let version = &model[marker.len()..];
        let version = version.strip_prefix("live-").unwrap_or(version);
        version
            .bytes()
            .take_while(u8::is_ascii_digit)
            .fold(None, |value: Option<u32>, digit| {
                Some(
                    value
                        .unwrap_or(0)
                        .saturating_mul(10)
                        .saturating_add((digit - b'0') as u32),
                )
            })
            .map(|major| (major, model))
    })
}

/// Whether the model expects call IDs in both function calls and their responses.
pub fn uses_tool_call_ids(model: &str) -> bool {
    let id = model_id(model);
    gemini_major(id).is_some_and(|version| version >= 3)
        || id.starts_with("claude-")
        || id.starts_with("gpt-oss-")
}

pub fn model_thinking_levels(id: &str) -> Vec<String> {
    let id = model_id(id);
    available_thinking(id, family(id).is_some())
        .into_iter()
        .map(str::to_owned)
        .collect()
}

fn supports_xhigh(id: &str) -> bool {
    gemini_version(&id.to_ascii_lowercase()).is_some_and(|(_, model)| {
        ["gemini-4-hydrogen", "gemini-4-neon"].iter().any(|name| {
            model
                .strip_prefix(name)
                .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('-'))
        })
    })
}

fn available_thinking(id: &str, enabled: bool) -> Vec<&'static str> {
    if !enabled {
        return vec!["off"];
    }
    if supports_xhigh(id) {
        return vec!["low", "medium", "high", "xhigh"];
    }
    match family(id) {
        Some(ThinkingFamily::LevelPro) => vec!["low", "high"],
        Some(ThinkingFamily::LevelFlash) => vec!["minimal", "low", "medium", "high"],
        Some(ThinkingFamily::BudgetPro) => vec!["minimal", "low", "medium", "high"],
        Some(ThinkingFamily::BudgetFlash) => {
            vec!["off", "minimal", "low", "medium", "high"]
        }
        None => vec!["low"],
    }
}

/// Whether the model uses discrete Google thinking levels.
pub fn uses_discrete_thinking(id: &str) -> bool {
    matches!(
        family(model_id(id)),
        Some(ThinkingFamily::LevelPro | ThinkingFamily::LevelFlash)
    )
}

fn thinking_config(id: &str, level: Option<&str>) -> Option<Value> {
    let normalized = id.to_ascii_lowercase();
    let id = normalized.as_str();
    let family = family(id)?;
    let level = level.unwrap_or("off");
    if level == "off" {
        return Some(json!({"thinkingBudget":0}));
    }
    match family {
        ThinkingFamily::LevelPro | ThinkingFamily::LevelFlash => {
            let native = match level {
                "minimal" => "MINIMAL",
                "low" => "LOW",
                "medium" => "MEDIUM",
                "xhigh" if supports_xhigh(id) => "XHIGH",
                _ => "HIGH",
            };
            Some(json!({"thinkingLevel":native,"includeThoughts":true}))
        }
        ThinkingFamily::BudgetPro | ThinkingFamily::BudgetFlash => {
            let requested = match level {
                "minimal" if id.contains("flash-lite") => 512,
                "minimal" => 128,
                "low" => 2_048,
                "medium" => 8_192,
                _ if family == ThinkingFamily::BudgetPro => 32_768,
                _ => 24_576,
            };
            Some(json!({"thinkingBudget":requested,"includeThoughts":true}))
        }
    }
}

fn apply_thinking_budget(
    config: &mut Value,
    level: Option<&str>,
    budgets: Option<&Value>,
) -> Result<()> {
    let (Some(level), Some(budgets)) = (level, budgets) else {
        return Ok(());
    };
    if level == "off" || config.get("thinkingBudget").is_none() {
        return Ok(());
    }
    let key = match level {
        "minimal" => "minimal",
        "low" => "low",
        "medium" => "medium",
        _ => "high",
    };
    let object = budgets
        .as_object()
        .ok_or_else(|| Error::Config("thinkingBudgets must be an object".into()))?;
    if let Some(value) = object.get(key) {
        if !value.is_number() {
            return Err(Error::Config(format!(
                "thinkingBudgets.{key} must be a number"
            )));
        }
        config["thinkingBudget"] = value.clone();
    }
    Ok(())
}

async fn check_status(response: Response, secrets: &[String]) -> Result<Response> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let message = format!("Google Gemini returned HTTP {status}");
    if status.as_u16() == 413 {
        return Err(Error::Model("413 request too large".into()));
    }
    if matches!(status.as_u16(), 400 | 422) {
        let overflow =
            pi_rs_core::provider_context_overflow_stream(response.bytes_stream(), secrets).await;
        return Err(Error::Model(if overflow {
            "context window exceeded".into()
        } else {
            message
        }));
    }
    if (status.as_u16() == 429 || status.is_server_error())
        && pi_rs_core::permanent_provider_limit(response.bytes_stream(), secrets).await
    {
        Err(Error::Model(
            "Google Gemini account quota or billing limit reached".into(),
        ))
    } else if status.as_u16() == 429 || status.is_server_error() {
        Err(Error::RetryableModel(message))
    } else {
        Err(Error::Model(message))
    }
}

fn identity(provider: &str, model: &str) -> ResolvedModelIdentity {
    ResolvedModelIdentity {
        provider: provider.into(),
        model: model.into(),
    }
}

fn identity_for_scope(provider: &str, model: &str) -> ResolvedModelIdentity {
    identity(provider, model)
}

fn push_content(contents: &mut Vec<Value>, role: &str, parts: Vec<Value>, merge: bool) {
    if parts.is_empty() {
        return;
    }
    let tool_result = parts
        .first()
        .is_some_and(|part| part.get("functionResponse").is_some());
    if merge
        && let Some(last) = contents.last_mut().filter(|last| {
            last["role"] == role
                && last["parts"][0].get("functionResponse").is_some() == tool_result
        })
    {
        last["parts"]
            .as_array_mut()
            .expect("content parts")
            .extend(parts);
    } else {
        contents.push(json!({"role":role,"parts":parts}));
    }
}

// Only traverse schema locations, never literal defaults/examples or property names.
fn rewrite_const_as_enum(value: &Value, name_map: bool) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|v| rewrite_const_as_enum(v, false))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (key, value) in map {
                let names = matches!(
                    key.as_str(),
                    "properties"
                        | "patternProperties"
                        | "$defs"
                        | "definitions"
                        | "dependentSchemas"
                        | "dependencies"
                );
                let subschema = matches!(
                    key.as_str(),
                    "additionalProperties"
                        | "unevaluatedProperties"
                        | "propertyNames"
                        | "items"
                        | "prefixItems"
                        | "additionalItems"
                        | "unevaluatedItems"
                        | "contains"
                        | "allOf"
                        | "anyOf"
                        | "oneOf"
                        | "not"
                        | "if"
                        | "then"
                        | "else"
                        | "contentSchema"
                );
                out.insert(
                    key.clone(),
                    if name_map || subschema {
                        rewrite_const_as_enum(value, false)
                    } else if names {
                        rewrite_const_as_enum(value, true)
                    } else {
                        value.clone()
                    },
                );
            }
            if !name_map
                && !out.contains_key("enum")
                && out
                    .get("const")
                    .is_some_and(|v| v.is_string() || v.is_number())
            {
                let v = out.remove("const").unwrap();
                out.insert("enum".into(), json!([v]));
            }
            Value::Object(out)
        }
        _ => value.clone(),
    }
}

struct PreparedGoogleDispatch {
    client: Google,
    request: ModelRequest,
    reservation: ModelRequest,
    effective: Vec<pi_rs_core::EffectiveToolDeclaration>,
    snapshot: pi_rs_core::ToolDecisionSnapshot,
    context: pi_rs_core::ToolDispatchContext,
}
#[async_trait::async_trait]
impl pi_rs_core::PreparedToolDispatch for PreparedGoogleDispatch {
    fn effective_tools(&self) -> &[pi_rs_core::EffectiveToolDeclaration] {
        &self.effective
    }
    fn decision_snapshot(&self) -> &pi_rs_core::ToolDecisionSnapshot {
        &self.snapshot
    }
    fn dispatch_request(&self) -> &ModelRequest {
        &self.request
    }
    fn reservation_request(&self) -> &ModelRequest {
        &self.reservation
    }
    async fn dispatch(self: Box<Self>) -> Result<pi_rs_core::DetailedModelStream> {
        if self.context.summary {
            self.client
                .stream_detailed_for_summary(
                    self.context.request_id,
                    self.context.session_id,
                    self.request,
                )
                .await
        } else {
            self.client
                .stream_detailed_in_session_with_identity(
                    self.context.request_id,
                    self.context.session_id,
                    &self.context.external_id,
                    self.request,
                )
                .await
        }
    }
}

#[cfg(test)]
fn wire_request(
    request: &ModelRequest,
    thinking: Option<&str>,
    replay_scope: &str,
    edited_scope: &str,
) -> Result<Value> {
    wire_request_for_api(
        request,
        thinking,
        replay_scope,
        edited_scope,
        ModelApi::GoogleGenerativeAi,
    )
}

fn wire_request_for_api(
    request: &ModelRequest,
    thinking: Option<&str>,
    replay_scope: &str,
    edited_scope: &str,
    api: ModelApi,
) -> Result<Value> {
    let identity = identity(replay_scope, model_id(&request.model));
    let gemini_v3 = gemini_major(&identity.model).is_some_and(|version| version >= 3);
    let multimodal_tool_response = gemini_major(&identity.model).is_none_or(|version| version >= 3);
    let explicit_tool_ids = uses_tool_call_ids(&identity.model);
    let mut contents = Vec::new();
    let mut system = Vec::new();
    let mut calls = BTreeMap::new();
    let mut tool_images = Vec::new();
    for message in &request.messages {
        if !matches!(message, Message::Tool { .. } | Message::System { .. })
            && !tool_images.is_empty()
        {
            push_content(
                &mut contents,
                "user",
                std::mem::take(&mut tool_images),
                false,
            );
        }
        match message {
            Message::System { content } => {
                if !content.is_empty() {
                    system.push(content.as_str());
                }
            }
            Message::User { content } => {
                push_content(&mut contents, "user", vec![json!({"text":content})], true)
            }
            Message::UserWithImages { content, images } => {
                let mut parts = Vec::new();
                if !content.is_empty() {
                    parts.push(json!({"text":content}));
                }
                for image in images {
                    image.validate()?;
                    parts
                        .push(json!({"inlineData":{"mimeType":image.mime_type,"data":image.data}}));
                }
                push_content(&mut contents, "user", parts, true);
            }
            Message::Assistant {
                content,
                calls: invocations,
                replay,
            } => {
                let parts = if let Some(replay) = replay.as_ref().filter(|replay| {
                    replay.identity
                        == if replay.is_context_edit() {
                            identity_for_scope(edited_scope, &identity.model)
                        } else {
                            identity.clone()
                        }
                        && replay.supports_api(api)
                }) {
                    let mut first_call = true;
                    replay
                        .blocks
                        .iter()
                        .filter(|part| part.get("_pi_context_edit_api").is_none())
                        .cloned()
                        .map(|mut part| {
                            if part.get("functionCall").is_some() {
                                if first_call
                                    && gemini_v3
                                    && replay.is_context_edit()
                                    && part.get("thoughtSignature").is_none()
                                {
                                    part["thoughtSignature"] =
                                        json!("skip_thought_signature_validator");
                                }
                                first_call = false;
                            }
                            if !explicit_tool_ids
                                && let Some(call) =
                                    part.get_mut("functionCall").and_then(Value::as_object_mut)
                            {
                                call.remove("id");
                            }
                            part
                        })
                        .collect()
                } else {
                    let mut parts = Vec::new();
                    if !content.is_empty() {
                        parts.push(json!({"text":content}));
                    }
                    for (index, call) in invocations.iter().enumerate() {
                        let arguments = serde_json::from_str::<Value>(&call.arguments)
                            .ok()
                            .filter(Value::is_object)
                            .unwrap_or_else(|| json!({}));
                        let mut part = json!({"functionCall":{"name":call.name,"args":arguments}});
                        if explicit_tool_ids {
                            part["functionCall"]["id"] = json!(call.id);
                        }
                        // Google accepts this sentinel when a turn originated on another provider.
                        if gemini_v3 && index == 0 {
                            part["thoughtSignature"] = json!("skip_thought_signature_validator");
                        }
                        parts.push(part);
                    }
                    parts
                };
                for (call, part) in invocations
                    .iter()
                    .zip(parts.iter().filter(|part| part["functionCall"].is_object()))
                {
                    let id = part["functionCall"]["id"].as_str();
                    calls.insert(
                        call.id.as_str(),
                        (call.name.as_str(), id.map(str::to_owned)),
                    );
                }
                push_content(&mut contents, "model", parts, false);
            }
            Message::Tool {
                call_id,
                content,
                is_structured,
                is_error,
                ..
            } => {
                let Some((name, id)) = calls.get(call_id.as_str()) else {
                    return Err(Error::Model(
                        "Google tool result has no preceding call".into(),
                    ));
                };
                let (text, images) =
                    if pi_rs_core::tool_content_is_structured(content, *is_structured) {
                        extract_tool_images(content.clone())
                    } else {
                        (content.clone(), Vec::new())
                    };
                let result = if *is_error {
                    json!({"error": text})
                } else {
                    json!({"output": text})
                };
                let mut response = json!({"name": name, "response": result});
                if let Some(id) = id {
                    response["id"] = json!(id);
                }
                if multimodal_tool_response {
                    if !images.is_empty() {
                        response["parts"] = json!(images.iter().map(|image| json!({"inlineData":{"mimeType":image.mime_type,"data":image.data}})).collect::<Vec<_>>());
                    }
                } else if !images.is_empty() {
                    tool_images.push(json!({"text":"Tool result image:"}));
                    tool_images.extend(images.iter().map(|image| json!({"inlineData":{"mimeType":image.mime_type,"data":image.data}})));
                }
                push_content(
                    &mut contents,
                    "user",
                    vec![json!({"functionResponse":response})],
                    true,
                );
            }
        }
    }
    push_content(&mut contents, "user", tool_images, false);
    let mut body = json!({"contents":contents,"generationConfig":{"maxOutputTokens":request.max_output_tokens,"candidateCount":1}});
    if !system.is_empty() {
        body["systemInstruction"] = json!({"parts":[{"text":system.join("\n\n")}]});
    }
    if !request.tools.is_empty() {
        let declarations = request.tools.iter().map(|tool| json!({
            "name":tool.name,"description":tool.description,"parametersJsonSchema":rewrite_const_as_enum(&tool.parameters, false)
        })).collect::<Vec<_>>();
        body["tools"] = json!([{"functionDeclarations":declarations}]);
        body["toolConfig"] = json!({"functionCallingConfig":{"mode":"AUTO"}});
    }
    if let Some(config) = thinking_config(&identity.model, thinking) {
        body["generationConfig"]["thinkingConfig"] = config;
    }
    Ok(body)
}

#[async_trait::async_trait]
impl Model for Google {
    async fn prepare_context<'a>(
        &'a self,
        _: &ModelRequest,
    ) -> Result<Option<std::sync::Arc<dyn Model + 'a>>> {
        Ok(self
            .prepare_header_override(&self.headers)
            .await
            .map(|headers| {
                std::sync::Arc::new(self.clone().with_headers(headers))
                    as std::sync::Arc<dyn Model + 'a>
            }))
    }

    async fn prepare_tool_dispatch<'a>(
        &'a self,
        request: &ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
        context: &pi_rs_core::ToolDispatchContext,
    ) -> Result<Option<Box<dyn pi_rs_core::PreparedToolDispatch + 'a>>> {
        if self.interactions {
            pi_rs_core::validate_legacy_tool_declarations(request, declarations)?;
            return Ok(None);
        }
        Ok(Some(self.prepare_bound_tool_dispatch(
            request,
            declarations,
            context,
        )?))
    }
    async fn stream_detailed_with_tool_declarations(
        &self,
        request_id: uuid::Uuid,
        session_id: uuid::Uuid,
        external_id: &str,
        request: ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
    ) -> Result<pi_rs_core::DetailedModelStream> {
        self.stream_unretained_declarations(
            request,
            declarations,
            pi_rs_core::ToolDispatchContext {
                request_id,
                session_id,
                external_id: external_id.into(),
                summary: false,
            },
        )
        .await
    }

    async fn stream_detailed_summary_with_tool_declarations(
        &self,
        request_id: uuid::Uuid,
        session_id: uuid::Uuid,
        request: ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
    ) -> Result<pi_rs_core::DetailedModelStream> {
        self.stream_unretained_declarations(
            request,
            declarations,
            pi_rs_core::ToolDispatchContext {
                request_id,
                session_id,
                external_id: session_id.to_string(),
                summary: true,
            },
        )
        .await
    }

    fn context_identity(&self) -> Option<String> {
        if !self.http_proxies.is_empty() {
            return None;
        }
        let mut headers: Vec<_> = self
            .headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes()))
            .collect();
        headers.sort();
        if !self.strict_tool_models.is_empty() {
            let mut base = self.clone();
            base.strict_tool_models.clear();
            return pi_rs_core::protected_model_fingerprint(&(
                "google-model-strict-v1",
                base.context_identity(),
                &self.strict_tool_models,
            ));
        }
        if let Some(supported) = self.strict_tool_support {
            return pi_rs_core::protected_model_fingerprint(&(
                "google-strict-v1",
                {
                    let mut base = self.clone();
                    base.strict_tool_support = None;
                    base.context_identity()
                },
                supported,
            ));
        }
        pi_rs_core::protected_model_fingerprint(&(
            headers,
            if self.interactions {
                if self.bearer.is_some() {
                    "google-interactions-quota-v1"
                } else {
                    "google-interactions-v1"
                }
            } else if self.bearer.is_some() {
                "google-vertex-adc-v3"
            } else if self.vertex {
                "google-vertex-v3"
            } else {
                "google-v5"
            },
            self.endpoint.as_str(),
            self.provider.as_ref(),
            self.replay_scope.as_ref(),
            self.api_key.as_bytes(),
            &self.thinking,
            &self.thinking_budgets,
            &self.disabled_thinking_fallback,
            &self.reasoning_supported,
        ))
    }

    fn estimate_message_tokens(&self, request: &ModelRequest, message: &Message) -> u64 {
        if self.interactions {
            return self.estimate_interactions_message_tokens(request, message);
        }
        let edited_scope =
            pi_rs_core::endpoint_replay_scope(&self.replay_scope, self.endpoint.as_str());
        match message {
            Message::Assistant {
                replay: Some(replay),
                ..
            } if replay.identity
                == identity(
                    if replay.is_context_edit() {
                        &edited_scope
                    } else {
                        &self.replay_scope
                    },
                    model_id(&request.model),
                ) =>
            {
                pi_rs_core::estimate_replay_tokens(&replay.blocks)
                    .max(pi_rs_core::estimate_message_tokens(message))
            }
            _ => pi_rs_core::estimate_message_tokens(message),
        }
    }

    async fn context_window(&self, model: &str) -> Option<u32> {
        if self.probe_context {
            self.model(model).await?.context_window
        } else {
            self.cached_model(model)?.context_window
        }
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        Ok(pi_rs_core::legacy_model_events(
            self.stream_detailed(request).await?,
        ))
    }

    async fn stream_detailed_in_session_with_identity(
        &self,
        _request_id: uuid::Uuid,
        _session_id: uuid::Uuid,
        _external_id: &str,
        request: ModelRequest,
    ) -> Result<pi_rs_core::DetailedModelStream> {
        self.stream_detailed(request).await
    }
}

impl Google {
    async fn stream_detailed(
        &self,
        mut request: ModelRequest,
    ) -> Result<pi_rs_core::DetailedModelStream> {
        if self.interactions {
            return self.stream_interactions(request).await;
        }
        let tool_call_boundaries = pi_rs_core::model_tool_call_boundaries_requested();
        let model = model_id(&request.model).to_owned();
        if !valid_model_id(&model) {
            return Err(Error::Config("invalid Google Gemini model ID".into()));
        }
        let catalog = if self.probe_context {
            self.model(&model).await
        } else {
            self.cached_model(&model)
        };
        if let Some(limit) = catalog.as_ref().and_then(|entry| entry.max_output_tokens) {
            request.max_output_tokens = request.max_output_tokens.min(limit);
        }
        let supports_thinking = self
            .reasoning_supported
            .unwrap_or_else(|| catalog.as_ref().is_none_or(|entry| entry.reasoning));
        let thinking = self.thinking.as_deref();
        let edited_scope =
            pi_rs_core::endpoint_replay_scope(&self.replay_scope, self.endpoint.as_str());
        let api = self.api();
        let mut body =
            wire_request_for_api(&request, thinking, &self.replay_scope, &edited_scope, api)?;
        if let Some((schemas, validated)) = &self.bound_tools
            && let Some(tools) = body
                .pointer_mut("/tools/0/functionDeclarations")
                .and_then(Value::as_array_mut)
        {
            for (tool, schema) in tools.iter_mut().zip(schemas) {
                tool["parametersJsonSchema"] = schema.clone();
            }
            if *validated {
                body["toolConfig"]["functionCallingConfig"]["mode"] = json!("VALIDATED");
            }
        }
        if !supports_thinking {
            body["generationConfig"]
                .as_object_mut()
                .expect("generation config")
                .remove("thinkingConfig");
        } else if thinking.is_none()
            && uses_discrete_thinking(&model)
            && let Some(fallback) = &self.disabled_thinking_fallback
        {
            body["generationConfig"]["thinkingConfig"] =
                json!({"thinkingLevel":fallback.to_ascii_uppercase()});
        } else {
            if body["generationConfig"].get("thinkingConfig").is_none()
                && self.reasoning_supported == Some(true)
            {
                body["generationConfig"]["thinkingConfig"] =
                    if thinking.is_none_or(|level| level == "off") {
                        json!({"thinkingBudget":0})
                    } else {
                        json!({"thinkingBudget":-1,"includeThoughts":true})
                    };
            }
            if let Some(config) = body["generationConfig"].get_mut("thinkingConfig") {
                apply_thinking_budget(config, thinking, self.thinking_budgets.as_ref())?;
            }
        }
        let mut url = self.url(Some(&format!("{model}:streamGenerateContent")));
        url.query_pairs_mut().append_pair("alt", "sse");
        let mut last_progress = None;
        report_progress(
            &self.progress,
            &mut last_progress,
            Progress::WaitingForModel,
        );
        let requested_model = request.model;
        let request = self.model_post(url).json(&body);
        let response = self
            .provider_retry
            .send_status_only(
                || {
                    let request = request.try_clone().ok_or_else(|| {
                        Error::Config("Google Gemini request cannot be replayed".into())
                    });
                    async {
                        request?.send().await.map_err(|error| {
                            Error::RetryableModel(
                                if error.is_timeout() && !error.is_connect() {
                                    "HTTP idle timeout"
                                } else {
                                    "Google Gemini request failed"
                                }
                                .into(),
                            )
                        })
                    }
                },
                |response| response.status().as_u16(),
            )
            .await?;
        let error_secrets = self.error_secrets();
        pi_rs_core::observe_provider_response(
            response.status(),
            response.headers(),
            &error_secrets,
            &self.headers,
        )
        .await;
        let response = check_status(response, &error_secrets).await?;
        let progress = self.progress.clone();
        let observe_reasoning = self.reasoning.clone();
        let provider = self.provider.clone();
        let replay_scope = self.replay_scope.clone();
        let observation_headers =
            pi_rs_core::observes_provider_stream().then(|| self.headers.clone());
        Ok(Box::pin(async_stream::try_stream! {
            let mut stream = response.bytes_stream().eventsource();
            let mut metadata = ModelMetadata {
                provider_api: Some(api),
                replay_identity: Some(identity(&edited_scope, &model)),
                ..ModelMetadata::default()
            };
            let mut calls = Vec::new();
            let mut call_ids = BTreeSet::new();
            let mut next_content_index = 0;
            let mut current_text_kind = None;
            let mut blocks = Vec::new();
            let mut reasoning = String::new();
            let mut total_bytes = 0usize;
            let mut usage = None;
            let mut finish = None;
            while let Some(event) = stream.next().await {
                let event = event.map_err(|error| match error {
                    eventsource_stream::EventStreamError::Transport(error) if error.is_timeout() => Error::RetryableModel("HTTP idle timeout".into()),
                    _ => Error::RetryableModel("Google Gemini stream interrupted".into()),
                })?;
                total_bytes = total_bytes.saturating_add(event.data.len());
                if total_bytes > MAX_RESPONSE_BYTES {
                    Err(Error::Model("Google Gemini response exceeds size limit".into()))?;
                }
                if event.data == "[DONE]" {
                    break;
                }
                let value: Value = serde_json::from_str(&event.data)
                    .map_err(|_| Error::Model("invalid Google Gemini stream chunk".into()))?;
                if let Some(headers) = &observation_headers {
                    pi_rs_core::observe_provider_stream(
                        &provider, api, &requested_model, &value, &error_secrets, headers,
                    ).await;
                }
                if let Some(error) = value.get("error") {
                    let code = error["code"].as_u64().unwrap_or_default();
                    Err(if pi_rs_core::permanent_provider_error(error, &error_secrets) {
                        Error::Model("Google Gemini account quota or billing limit reached".into())
                    } else if code == 429 || (500..600).contains(&code) || pi_rs_core::retryable_provider_error(error, &error_secrets) {
                        Error::RetryableModel("Google Gemini returned a transient stream error".into())
                    } else if pi_rs_core::provider_context_overflow(error, &error_secrets) {
                        Error::Model("context window exceeded".into())
                    } else {
                        Error::Model("Google Gemini returned a stream error".into())
                    })?;
                }
                let mut new_response_id = false;
                if let Some(id) = value["responseId"].as_str().filter(|id| !id.is_empty() && id.len() <= 160)
                    && metadata.provider_request_id.is_none() {
                    metadata.provider_request_id = Some(id.into());
                    new_response_id = true;
                }
                if let Some(version) = value["modelVersion"].as_str().filter(|version| valid_model_id(version)) {
                    metadata.resolved_model = Some(identity(&provider, version));
                }
                if let Some(stats) = value.get("usageMetadata") {
                    let previous: Usage = usage.unwrap_or_default();
                    let previous_thoughts = metadata.reasoning_output_tokens.unwrap_or_default();
                    let candidates = stats["candidatesTokenCount"].as_u64()
                        .unwrap_or_else(|| previous.output_tokens.saturating_sub(previous_thoughts));
                    metadata.reasoning_output_tokens = stats["thoughtsTokenCount"].as_u64()
                        .or(metadata.reasoning_output_tokens);
                    metadata.cached_input_tokens = stats["cachedContentTokenCount"].as_u64()
                        .or(metadata.cached_input_tokens);
                    usage = Some(Usage {
                        input_tokens: stats["promptTokenCount"].as_u64().unwrap_or(previous.input_tokens),
                        output_tokens: candidates.saturating_add(metadata.reasoning_output_tokens.unwrap_or_default()),
                    });
                }
                if value["promptFeedback"]["blockReason"].as_str().is_some_and(|reason| !reason.is_empty() && reason != "BLOCK_REASON_UNSPECIFIED") {
                    Err(Error::Model("Google Gemini blocked the prompt".into()))?;
                }
                let candidates = value["candidates"].as_array();
                if candidates.is_some_and(|candidates| candidates.len() > 1 || candidates.first().is_some_and(|candidate| candidate["index"].as_u64().unwrap_or_default() != 0)) {
                    Err(Error::Model("unexpected Google Gemini candidate".into()))?;
                }
                if new_response_id {
                    yield (ModelEvent::Metadata(metadata.clone())).into();
                }
                let Some(candidates) = candidates else {
                    continue;
                };
                let Some(candidate) = candidates.first() else {
                    continue;
                };
                if let Some(parts) = candidate["content"]["parts"].as_array() {
                    for part in parts {
                        let thought = part["thought"].as_bool().unwrap_or(false);
                        if thought {
                            report_progress(&progress, &mut last_progress, Progress::Thinking);
                        }
                        // Pi opens a block even for an empty text part.
                        if let Some(text) = part["text"].as_str() {
                            if tool_call_boundaries && current_text_kind != Some(thought) {
                                let position = next_content_index;
                                next_content_index += 1;
                                current_text_kind = Some(thought);
                                if text.is_empty() {
                                    yield pi_rs_core::DetailedModelEvent::assistant_content_start(position);
                                }
                            }
                            if !text.is_empty() {
                                let event = if thought {
                                    reasoning.push_str(text);
                                    if let Some(observer) = &observe_reasoning {
                                        observer(text);
                                    }
                                    ModelEvent::Reasoning(text.into())
                                } else {
                                    report_progress(&progress, &mut last_progress, Progress::Generating);
                                    ModelEvent::Text(text.into())
                                };
                                let mut event = pi_rs_core::DetailedModelEvent::from(event);
                                if tool_call_boundaries {
                                    event = event.with_assistant_content_index(next_content_index - 1);
                                }
                                yield event;
                            }
                        }
                        if let Some(call) = part.get("functionCall") {
                            report_progress(&progress, &mut last_progress, Progress::PreparingTool);
                            let name = call["name"].as_str().filter(|name| !name.is_empty()).ok_or_else(|| Error::Model("invalid Google Gemini function name".into()))?;
                            let arguments = match call.get("args") {
                                None | Some(Value::Null) => "{}".to_owned(),
                                Some(args) if args.is_object() => args.to_string(),
                                _ => Err(Error::Model("Google Gemini function arguments are not an object".into()))?,
                            };
                            let provided = call["id"].as_str().filter(|id| !id.is_empty() && id.len() <= 160);
                            let mut id = provided.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
                            while !call_ids.insert(id.clone()) {
                                id = uuid::Uuid::new_v4().to_string();
                            }
                            if calls.len() == 64 {
                                Err(Error::Model("too many Google Gemini function calls".into()))?;
                            }
                            let index = calls.len() as u64;
                            calls.push(ToolCall { id: id.clone(), name: name.into(), arguments: arguments.clone() });
                            let mut start = pi_rs_core::DetailedModelEvent::from(ModelEvent::ToolCallDelta(
                                pi_rs_core::ToolCallDelta { index, id, name: name.into(), arguments },
                            ));
                            if tool_call_boundaries {
                                start = start.with_assistant_content_index(next_content_index);
                                next_content_index += 1;
                                current_text_kind = None;
                            }
                            yield start;
                            if tool_call_boundaries {
                                yield pi_rs_core::DetailedModelEvent::tool_call_end(index, calls.last().expect("just appended tool call").clone());
                            }
                        }
                        // Preserve every part exactly: signatures belong to their original part.
                        blocks.push(part.clone());
                    }
                }
                if let Some(reason) = candidate["finishReason"].as_str().filter(|reason| *reason != "FINISH_REASON_UNSPECIFIED") {
                    finish = Some(reason.to_owned());
                }
            }
            metadata.finish_reason = Some(match finish.as_deref() {
                Some("STOP") if calls.is_empty() => "stop",
                Some("STOP") => "tool_calls",
                Some("MAX_TOKENS" | "CONTINUATION") => {
                    calls.clear();
                    blocks.retain(|part| part.get("functionCall").is_none());
                    "length"
                }
                None => Err(Error::RetryableModel("Google Gemini stream ended without a finish reason".into()))?,
                Some(_) => Err(Error::Model("Google Gemini did not complete the response".into()))?,
            }.into());
            if !blocks.is_empty() {
                metadata.replay = Some(Box::new(ProviderReplay { identity: identity(&replay_scope, &model), blocks }));
            }
            metadata.reasoning = (!reasoning.is_empty()).then_some(reasoning);
            yield (ModelEvent::Metadata(metadata)).into();
            yield (ModelEvent::Complete { calls, usage }).into();
        }))
    }
}

fn report_progress(
    observer: &Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    last: &mut Option<Progress>,
    stage: Progress,
) {
    if *last != Some(stage) {
        *last = Some(stage);
        if let Some(observer) = observer {
            observer(stage);
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn ai_ultra_binds_the_fixed_catalog_and_per_user_route() {
        use reqwest::header::{AUTHORIZATION, HOST, USER_AGENT};

        let mut attempted_headers = HeaderMap::new();
        attempted_headers.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong-token"),
        );
        attempted_headers.insert(HOST, HeaderValue::from_static("elsewhere.example"));
        attempted_headers.insert(USER_AGENT, HeaderValue::from_static("different-app/1"));
        let client = Google::new_ai_ultra("test-ultra-token", "approved-fixture/1.0")
            .unwrap()
            .with_client_identity(&pi_rs_core::ClientIdentity {
                user_agent: Some(pi_rs_core::UserAgentMode::Custom("sdk-fixture/2".into())),
                ..Default::default()
            })
            .unwrap()
            .with_default_headers(&attempted_headers)
            .with_headers(attempted_headers)
            .with_provider("other-provider", "other-scope");
        assert_eq!(client.provider.as_ref(), AI_ULTRA_PROVIDER_ID);
        assert!(client.clone().with_vertex(true).is_err());
        assert!(client.clone().with_interactions(false).is_err());
        let proxy = reqwest::Proxy::all("http://localhost:1234").unwrap();
        assert!(client.clone().with_http_options(None, &[proxy]).is_err());

        let post = client
            .model_post(client.interactions_url())
            .build()
            .unwrap();
        assert_eq!(
            post.url().as_str(),
            "https://generativelanguage.googleapis.com/v1beta/interactions:createPerUserQuota"
        );
        assert_eq!(post.headers()[USER_AGENT], "approved-fixture/1.0");
        assert_eq!(post.headers()[AUTHORIZATION], "Bearer test-ultra-token");
        assert!(post.headers()[AUTHORIZATION].is_sensitive());
        assert!(!post.headers().contains_key(HOST));
        assert!(!post.headers().contains_key("x-goog-api-key"));

        let catalog = client.models().await.unwrap();
        assert_eq!(catalog.len(), 4);
        for (entry, model) in catalog.into_iter().zip(ai_ultra_models()) {
            assert_eq!(entry.id, model.id);
            let qualified = format!("{AI_ULTRA_PROVIDER_ID}/{}", model.id);
            assert_eq!(
                client.context_window(&qualified).await,
                Some(AI_ULTRA_CONTEXT_WINDOW)
            );
            assert_eq!(entry.max_output_tokens, Some(AI_ULTRA_MAX_TOKENS));
            assert_eq!(entry.thinking_levels, model.thinking_levels);
        }
        assert!(client.model("gemini-2.5-pro").await.is_none());
        let result = client
            .stream(ModelRequest {
                model: "gemini-2.5-pro".into(),
                messages: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: 128,
            })
            .await;
        assert!(
            matches!(result, Err(Error::Config(message)) if message.contains("outside the Google AI Ultra catalog"))
        );

        let generic = Google::new(DEFAULT_ENDPOINT, "test-key")
            .unwrap()
            .with_interactions(false)
            .unwrap();
        assert!(generic.models().await.unwrap().is_empty());
        assert!(Google::new_ai_ultra("test token", "approved-fixture/1.0").is_err());
        assert!(Google::new_ai_ultra("test-ultra-token", "approved-fixture").is_err());
    }

    #[test]
    fn prepared_google_strict_decision_and_wire_projection() {
        use pi_rs_core::{
            EffectiveToolSampling, StrictToolPolicy, ToolConstraint, ToolDeclaration,
            ToolDispatchContext, ToolSpec,
        };
        let client = Google::new("http://localhost:9999", "key").unwrap();
        let spec = ToolSpec {
            name: "test".into(),
            description: "test".into(),
            parameters: json!({"type":"object", "properties":{"x":{"type":"string", "const":"a"}}, "required":[]}),
        };
        let declaration = ToolDeclaration {
            spec: spec.clone(),
            constrained_sampling: Some(ToolConstraint::JsonSchema {
                strict: StrictToolPolicy::Require,
            }),
        };
        let mut request = ModelRequest {
            model: "gemini-3-pro".into(),
            messages: vec![],
            tools: vec![spec],
            max_output_tokens: 32,
        };
        let context = ToolDispatchContext {
            request_id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            external_id: "session".into(),
            summary: false,
        };
        let prepared = client
            .prepare_bound_tool_dispatch(&request, std::slice::from_ref(&declaration), &context)
            .unwrap();
        pi_rs_core::validate_prepared_tool_dispatch(
            prepared.as_ref(),
            &context,
            &request,
            std::slice::from_ref(&declaration),
        )
        .unwrap();
        assert!(matches!(
            prepared.effective_tools()[0].sampling,
            EffectiveToolSampling::StrictJsonSchema { .. }
        ));
        let schema = &prepared.reservation_request().tools[0].parameters;
        assert_eq!(schema["properties"]["x"]["anyOf"][0]["enum"], json!(["a"]));
        assert_eq!(schema["required"], json!(["x"]));
        request.model = "gemini-2.5-pro".into();
        assert!(
            client
                .prepare_bound_tool_dispatch(&request, std::slice::from_ref(&declaration), &context)
                .is_err()
        );
        let mut preferred = declaration;
        preferred.constrained_sampling = Some(ToolConstraint::JsonSchema {
            strict: StrictToolPolicy::Prefer,
        });
        let fallback = client
            .prepare_bound_tool_dispatch(&request, &[preferred], &context)
            .unwrap();
        assert!(matches!(
            fallback.effective_tools()[0].sampling,
            EffectiveToolSampling::Unconstrained
        ));
        assert_eq!(
            fallback.reservation_request().tools[0].parameters["properties"]["x"]["enum"],
            json!(["a"])
        );
    }

    #[tokio::test]
    async fn vertex_uses_publisher_resources_and_separates_key_from_bearer_auth() {
        use std::io::{BufRead, BufReader, Read, Write};
        for bearer in [false, true] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let base = if bearer {
                "/v1/projects/fixture/locations/us-central1"
            } else {
                "/v1"
            };
            let worker = std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).unwrap();
                assert_eq!(
                    line.trim(),
                    format!(
                        "POST {base}/publishers/google/models/gemini-2.5-flash:streamGenerateContent?alt=sse HTTP/1.1"
                    )
                );
                let mut headers = String::new();
                let mut length = 0;
                loop {
                    line.clear();
                    socket.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                    let line = line.to_ascii_lowercase();
                    if let Some(value) = line.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                    headers.push_str(&line);
                }
                assert_eq!(
                    headers.contains("authorization: bearer vertex-fixture"),
                    bearer
                );
                assert_eq!(headers.contains("x-goog-api-key: vertex-fixture"), !bearer);
                let mut body = vec![0; length];
                socket.read_exact(&mut body).unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["contents"][0]["parts"][0]["text"], "hello");
                let body = format!(
                    "data: {}\n\n",
                    json!({
                        "responseId":"vertex-fixture",
                        "candidates":[{"index":0,"finishReason":"STOP","content":{"parts":[{"text":"result"}]}}]
                    }),
                );
                write!(
                    socket.get_mut(),
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(), body
                ).unwrap();
            });
            let client = Google::new(&format!("http://{address}{base}"), "vertex-fixture")
                .unwrap()
                .with_vertex(bearer)
                .unwrap();
            let request = ModelRequest {
                model: "gemini-2.5-flash".into(),
                messages: vec![Message::User {
                    content: "hello".into(),
                }],
                tools: vec![],
                max_output_tokens: 64,
            };
            let mut stream = client.stream(request).await.unwrap();
            let mut saw_vertex = false;
            while let Some(event) = stream.next().await {
                if let ModelEvent::Metadata(metadata) = event.unwrap() {
                    saw_vertex |= metadata.provider_api == Some(ModelApi::GoogleVertex);
                }
            }
            assert!(saw_vertex);
            worker.join().unwrap();
        }
    }

    #[tokio::test]
    async fn declaration_streams_fail_closed_only_for_effective_strict() {
        use pi_rs_core::{StrictToolPolicy, ToolConstraint, ToolDeclaration, ToolSpec};
        let client = Google::new("http://localhost:9", "key")
            .unwrap()
            .with_context_probe(false);
        let spec = ToolSpec {
            name: "test".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        };
        let request = ModelRequest {
            model: "gemini-3-pro".into(),
            messages: vec![],
            tools: vec![spec.clone()],
            max_output_tokens: 32,
        };
        let decl = ToolDeclaration {
            spec,
            constrained_sampling: Some(ToolConstraint::JsonSchema {
                strict: StrictToolPolicy::Prefer,
            }),
        };
        let id = uuid::Uuid::new_v4();
        let error = match client
            .stream_detailed_with_tool_declarations(
                id,
                id,
                "s",
                request.clone(),
                std::slice::from_ref(&decl),
            )
            .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("strict decision was not retained"),
        };
        assert!(error.contains("requires prepared dispatch"));
        let error = match client
            .stream_detailed_summary_with_tool_declarations(
                id,
                id,
                request.clone(),
                std::slice::from_ref(&decl),
            )
            .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("strict decision was not retained"),
        };
        assert!(error.contains("requires prepared dispatch"));
        let mut old = request;
        old.model = "gemini-2.5-pro".into();
        let error = match client
            .stream_detailed_with_tool_declarations(id, id, "s", old, &[decl])
            .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected connection failure"),
        };
        assert!(
            !error.contains("requires prepared dispatch"),
            "fallback should dispatch: {error}"
        );
    }

    #[test]
    fn mixed_google_tools_bind_strict_and_fallback_individually() {
        use pi_rs_core::{
            EffectiveToolSampling, StrictToolPolicy, ToolConstraint, ToolDeclaration,
            ToolDispatchContext, ToolSpec,
        };
        let client = Google::new("http://localhost:9", "key").unwrap();
        let strict = ToolSpec {
            name: "strict".into(),
            description: "".into(),
            parameters: json!({"type":"object", "properties":{"x":{"type":"string"}}}),
        };
        let fallback = ToolSpec {
            name: "fallback".into(),
            description: "".into(),
            parameters: json!({"type":"object", "$dynamicRef":"#x", "properties":{"tag":{"const":"a"}}}),
        };
        let declarations: Vec<_> = [strict, fallback]
            .into_iter()
            .map(|spec| ToolDeclaration {
                spec,
                constrained_sampling: Some(ToolConstraint::JsonSchema {
                    strict: StrictToolPolicy::Prefer,
                }),
            })
            .collect();
        let request = ModelRequest {
            model: "gemini-3-pro".into(),
            messages: vec![],
            tools: declarations.iter().map(|d| d.spec.clone()).collect(),
            max_output_tokens: 32,
        };
        let context = ToolDispatchContext {
            request_id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            external_id: "s".into(),
            summary: false,
        };
        let bound = client
            .prepare_bound_tool_dispatch(&request, &declarations, &context)
            .unwrap();
        assert!(matches!(
            bound.effective_tools()[0].sampling,
            EffectiveToolSampling::StrictJsonSchema { .. }
        ));
        assert!(matches!(
            bound.effective_tools()[1].sampling,
            EffectiveToolSampling::Unconstrained
        ));
        assert_eq!(
            bound.reservation_request().tools[1].parameters["properties"]["tag"]["enum"],
            json!(["a"])
        );
        assert_eq!(
            bound.reservation_request().tools[1].parameters["$dynamicRef"],
            "#x"
        );
    }

    #[tokio::test]
    async fn old_google_usage_anchor_is_invalidated_by_wire_version() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        struct AnchorModel {
            old: String,
            current: String,
            upgraded: AtomicBool,
            estimates: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl Model for AnchorModel {
            fn context_identity(&self) -> Option<String> {
                Some(
                    if self.upgraded.load(Ordering::SeqCst) {
                        &self.current
                    } else {
                        &self.old
                    }
                    .clone(),
                )
            }
            fn estimate_request_tokens(&self, _: &ModelRequest) -> u64 {
                self.estimates.fetch_add(1, Ordering::SeqCst);
                1
            }
            async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
                Ok(Box::pin(futures_util::stream::iter(vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: Some(Usage {
                            input_tokens: 1,
                            output_tokens: 1,
                        }),
                    }),
                ])))
            }
        }
        let google = Google::new("http://localhost:9", "key").unwrap();
        let headers: Vec<(&str, &[u8])> = vec![];
        let old = pi_rs_core::protected_model_fingerprint(&(
            headers,
            "google-v3-tool-errors",
            google.endpoint.as_str(),
            google.provider.as_ref(),
            google.replay_scope.as_ref(),
            google.api_key.as_bytes(),
            &google.thinking,
            &google.thinking_budgets,
            &google.disabled_thinking_fallback,
            &google.reasoning_supported,
        ))
        .unwrap();
        let current = google.context_identity().unwrap();
        assert_ne!(old, current);
        let model = Arc::new(AnchorModel {
            old,
            current,
            upgraded: AtomicBool::new(false),
            estimates: AtomicUsize::new(0),
        });
        let mut session = pi_rs_core::SessionBuilder::new(model.clone(), "gemini-3-pro")
            .limits(pi_rs_core::Limits {
                context_window: Some(5000),
                output_tokens_per_request: 1,
                ..Default::default()
            })
            .in_memory()
            .unwrap();
        session
            .controls()
            .set_auto_compaction_enabled(false)
            .unwrap();
        session.prompt("first").await.unwrap();
        let first = model.estimates.load(Ordering::SeqCst);
        session.prompt("second").await.unwrap();
        assert_eq!(
            model.estimates.load(Ordering::SeqCst),
            first,
            "old identity should reuse its usage anchor"
        );
        model.upgraded.store(true, Ordering::SeqCst);
        session.prompt("third").await.unwrap();
        assert!(
            model.estimates.load(Ordering::SeqCst) > first,
            "new wire identity must invalidate the existing anchor"
        );
    }

    #[tokio::test]
    async fn prepared_google_dispatch_sends_bound_validated_schema() {
        use pi_rs_core::{
            StrictToolPolicy, ToolConstraint, ToolDeclaration, ToolDispatchContext, ToolSpec,
        };
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut data = Vec::new();
            let mut buf = [0; 4096];
            let body_start = loop {
                let n = socket.read(&mut buf).unwrap();
                assert!(n > 0);
                data.extend_from_slice(&buf[..n]);
                if let Some(i) = data.windows(4).position(|v| v == b"\r\n\r\n") {
                    break i + 4;
                }
            };
            let headers = String::from_utf8_lossy(&data[..body_start]);
            let length: usize = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|n| n.trim().parse().unwrap())
                })
                .unwrap();
            while data.len() < body_start + length {
                let n = socket.read(&mut buf).unwrap();
                assert!(n > 0);
                data.extend_from_slice(&buf[..n]);
            }
            let body: Value =
                serde_json::from_slice(&data[body_start..body_start + length]).unwrap();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            body
        });
        let client = Google::new(&format!("http://{address}"), "key")
            .unwrap()
            .with_context_probe(false);
        let spec = ToolSpec {
            name: "test".into(),
            description: "".into(),
            parameters: json!({"type":"object","properties":{"x":{"type":"string"}}}),
        };
        let fallback = ToolSpec {
            name: "fallback".into(),
            description: "".into(),
            parameters: json!({"type":"object", "$dynamicRef":"#x", "properties":{"tag":{"const":"a"}}}),
        };
        let request = ModelRequest {
            model: "gemini-3-pro".into(),
            messages: vec![],
            tools: vec![spec.clone(), fallback.clone()],
            max_output_tokens: 32,
        };
        let decl = ToolDeclaration {
            spec,
            constrained_sampling: Some(ToolConstraint::JsonSchema {
                strict: StrictToolPolicy::Require,
            }),
        };
        let fallback_decl = ToolDeclaration {
            spec: fallback,
            constrained_sampling: Some(ToolConstraint::JsonSchema {
                strict: StrictToolPolicy::Prefer,
            }),
        };
        let context = ToolDispatchContext {
            request_id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            external_id: "s".into(),
            summary: true,
        };
        let prepared = client
            .prepare_bound_tool_dispatch(&request, &[decl, fallback_decl], &context)
            .unwrap();
        let expected = prepared.reservation_request().tools[0].parameters.clone();
        let expected_fallback = prepared.reservation_request().tools[1].parameters.clone();
        let _ = prepared.dispatch().await.unwrap();
        let body = server.join().unwrap();
        assert_eq!(
            body["toolConfig"]["functionCallingConfig"]["mode"],
            "VALIDATED"
        );
        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["parametersJsonSchema"],
            expected
        );
        assert_eq!(
            body["tools"][0]["functionDeclarations"][1]["parametersJsonSchema"],
            expected_fallback
        );
        assert_eq!(expected_fallback["properties"]["tag"]["enum"], json!(["a"]));
    }

    #[test]
    fn google_route_guard_preserves_unknown_inference_and_provider_defaults() {
        use pi_rs_core::{
            EffectiveToolSampling, StrictToolPolicy, ToolConstraint, ToolDeclaration,
            ToolDispatchContext, ToolSpec,
        };
        let base = Google::new("http://localhost:9", "key")
            .unwrap()
            .with_strict_tool_routes(
                true,
                [("models/away".into(), false), ("elsewhere".into(), false)]
                    .into_iter()
                    .collect(),
            );
        let spec = ToolSpec {
            name: "t".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        };
        let decl = ToolDeclaration {
            spec: spec.clone(),
            constrained_sampling: Some(ToolConstraint::JsonSchema {
                strict: StrictToolPolicy::Prefer,
            }),
        };
        let context = ToolDispatchContext {
            request_id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            external_id: "s".into(),
            summary: false,
        };
        for (id, strict) in [
            ("gemini-3-uncatalogued", true),
            ("gemini-2-uncatalogued", false),
        ] {
            let request = ModelRequest {
                model: id.into(),
                messages: vec![],
                tools: vec![spec.clone()],
                max_output_tokens: 10,
            };
            let dispatch = base
                .prepare_bound_tool_dispatch(&request, std::slice::from_ref(&decl), &context)
                .unwrap();
            assert_eq!(
                matches!(
                    dispatch.effective_tools()[0].sampling,
                    EffectiveToolSampling::StrictJsonSchema { .. }
                ),
                strict
            );
            let forced = base
                .clone()
                .with_strict_tool_policy(Some(true), BTreeMap::new());
            let dispatch = forced
                .prepare_bound_tool_dispatch(&request, std::slice::from_ref(&decl), &context)
                .unwrap();
            assert!(matches!(
                dispatch.effective_tools()[0].sampling,
                EffectiveToolSampling::StrictJsonSchema { .. }
            ));
        }
        for id in ["away", "models/away", "elsewhere", "models/elsewhere"] {
            let request = ModelRequest {
                model: id.into(),
                messages: vec![],
                tools: vec![spec.clone()],
                max_output_tokens: 10,
            };
            assert!(
                base.prepare_bound_tool_dispatch(&request, std::slice::from_ref(&decl), &context)
                    .is_err()
            );
        }
    }

    #[test]
    fn google_model_strict_policy_changes_context_identity() {
        let base = Google::new("http://localhost:9", "key").unwrap();
        let policy = base
            .clone()
            .with_strict_tool_policy(None, [("gemini-3-pro".into(), false)].into_iter().collect());
        let changed = base
            .clone()
            .with_strict_tool_policy(None, [("gemini-3-pro".into(), true)].into_iter().collect());
        assert_ne!(base.context_identity(), policy.context_identity());
        assert_ne!(policy.context_identity(), changed.context_identity());
        assert_eq!(
            base.context_identity(),
            policy.with_strict_tool_support(None).context_identity()
        );
    }

    #[test]
    fn google_strict_overrides_and_unsafe_schema_fallback() {
        use pi_rs_core::{
            EffectiveToolSampling, StrictToolPolicy, ToolConstraint, ToolDeclaration,
            ToolDispatchContext, ToolSpec,
        };
        let base = Google::new("http://localhost:9999", "key").unwrap();
        let spec = ToolSpec {
            name: "test".into(),
            description: "".into(),
            parameters: json!({"type":"object","properties":{"x":{"type":"string"}}}),
        };
        let request = ModelRequest {
            model: "gemini-2.5-pro".into(),
            messages: vec![],
            tools: vec![spec.clone()],
            max_output_tokens: 32,
        };
        let mut decl = ToolDeclaration {
            spec,
            constrained_sampling: Some(ToolConstraint::JsonSchema {
                strict: StrictToolPolicy::Require,
            }),
        };
        let context = ToolDispatchContext {
            request_id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            external_id: "s".into(),
            summary: true,
        };
        assert!(
            base.clone()
                .with_strict_tool_support(Some(true))
                .prepare_bound_tool_dispatch(&request, &[decl.clone()], &context)
                .is_ok()
        );
        assert_ne!(
            base.context_identity(),
            base.clone()
                .with_strict_tool_support(Some(true))
                .context_identity()
        );
        let mut unsupported = request.clone();
        unsupported.model = "gemini-3-pro".into();
        unsupported.tools[0].parameters = json!({"type":"object", "$dynamicRef":"#x"});
        decl.spec = unsupported.tools[0].clone();
        assert!(
            base.prepare_bound_tool_dispatch(&unsupported, &[decl.clone()], &context)
                .is_err()
        );
        decl.constrained_sampling = Some(ToolConstraint::JsonSchema {
            strict: StrictToolPolicy::Prefer,
        });
        let prepared = base
            .prepare_bound_tool_dispatch(&unsupported, &[decl], &context)
            .unwrap();
        assert!(matches!(
            prepared.effective_tools()[0].sampling,
            EffectiveToolSampling::Unconstrained
        ));
        assert_eq!(
            prepared.reservation_request().tools[0].parameters,
            unsupported.tools[0].parameters
        );
    }

    #[test]
    fn google_const_rewrite_preserves_literal_data_and_names() {
        let schema = json!({"properties":{"const":{"const":"v"}, "n":{"const":2}, "b":{"const":true}, "e":{"const":"x", "enum":["y"]}}, "default":{"const":"literal"}});
        let result = rewrite_const_as_enum(&schema, false);
        assert_eq!(result["properties"]["const"]["enum"], json!(["v"]));
        assert_eq!(result["properties"]["n"]["enum"], json!([2]));
        assert_eq!(result["properties"]["b"]["const"], true);
        assert_eq!(result["properties"]["e"]["const"], "x");
        assert_eq!(result["default"]["const"], "literal");
    }

    #[tokio::test]
    async fn response_id_survives_handled_agent_cancellation() {
        use pi_rs_core::{
            Agent, CancellationToken, Event, Limits, MemoryStore, ModelFailure, Notification,
            Registry, Session,
        };
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = [0; 8192];
            let _ = socket.read(&mut request).unwrap();
            let body = format!(
                "data: {}\n\ndata: {}\n\n",
                json!({"responseId":"first"}),
                json!({"candidates":[{"index":0,"content":{"parts":[{"text":"partial"}]}}]})
            );
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{}",
                body
            )
            .unwrap();
            socket.flush().unwrap();
            wait.recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        });
        let model = Google::new(&format!("http://{address}"), "key")
            .unwrap()
            .with_context_probe(false);
        let registry = Registry::default();
        let agent = Agent {
            model: &model,
            model_name: "m",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
        let cancel = CancellationToken::new();
        let result = agent
            .run(
                &mut session,
                Some("hello".into()),
                &mut inputs,
                &cancel,
                &mut |event| {
                    if matches!(event, Notification::Text("partial")) {
                        cancel.cancel();
                    }
                },
            )
            .await;
        release.send(()).unwrap();
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
        assert!(
            session
                .records()
                .iter()
                .any(|record| matches!(&record.event,
            Event::ModelFinished { metadata, failure: Some(ModelFailure::Cancelled), .. }
                if metadata.provider_request_id.as_deref() == Some("first")))
        );
        worker.join().unwrap();
    }

    #[tokio::test]
    async fn response_id_is_reported_before_an_interrupted_stream() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = [0; 8192];
            let _ = socket.read(&mut request).unwrap();
            let body = format!(
                "data: {}\n\ndata: {}\n\n",
                json!({"responseId":"first"}),
                json!({"error":{"code":503,"message":"unavailable"}})
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        });
        let model = Google::new(&format!("http://{address}"), "key")
            .unwrap()
            .with_context_probe(false);
        let request = ModelRequest {
            model: "m".into(),
            messages: vec![],
            tools: vec![],
            max_output_tokens: 16,
        };
        let mut stream = model.stream(request).await.unwrap();
        match stream.next().await.unwrap().unwrap() {
            ModelEvent::Metadata(metadata) => {
                assert_eq!(metadata.provider_request_id.as_deref(), Some("first"))
            }
            _ => panic!("expected early response metadata"),
        }
        assert!(matches!(
            stream.next().await,
            Some(Err(Error::RetryableModel(_)))
        ));
        worker.join().unwrap();
    }

    #[tokio::test]
    async fn provider_retry_uses_gemini_http_status_without_retry_headers() {
        assert_provider_retry_by_status(false).await;
    }

    #[tokio::test]
    async fn provider_retry_uses_vertex_http_status_without_retry_headers() {
        assert_provider_retry_by_status(true).await;
    }

    async fn assert_provider_retry_by_status(vertex: bool) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let replies = [
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 86400\r\nX-Should-Retry: false\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"responseId\":\"retried\"}\n\n",
            ];
            for reply in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 8192];
                assert!(socket.read(&mut request).await.unwrap() > 0);
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let model = Google::new(&format!("http://{address}"), "key")
            .unwrap()
            .with_context_probe(false)
            .with_provider_retry(pi_rs_core::ProviderRetry {
                max_retries: 1,
                max_retry_delay_ms: 1,
                timeout: Some(Duration::from_millis(1)),
            });
        let model = if vertex {
            model.with_vertex(true).unwrap()
        } else {
            model
        };
        let request = ModelRequest {
            model: "m".into(),
            messages: vec![],
            tools: vec![],
            max_output_tokens: 16,
        };
        let mut stream = tokio::time::timeout(Duration::from_secs(5), model.stream(request))
            .await
            .unwrap()
            .unwrap();
        match stream.next().await.unwrap().unwrap() {
            ModelEvent::Metadata(metadata) => {
                assert_eq!(metadata.provider_request_id.as_deref(), Some("retried"));
            }
            _ => panic!("expected response metadata"),
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn keeps_first_valid_nonempty_response_id() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = [0; 8192];
            let _ = socket.read(&mut request).unwrap();
            let events = [
                json!({"responseId":""}),
                json!({"responseId":"x".repeat(161)}),
                json!({"responseId":"first"}),
                json!({"responseId":""}),
                json!({"responseId":"later","candidates":[{"index":0,"finishReason":"STOP"}]}),
            ];
            let body: String = events
                .iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        });
        let model = Google::new(&format!("http://{address}"), "key")
            .unwrap()
            .with_context_probe(false);
        let request = ModelRequest {
            model: "m".into(),
            messages: vec![],
            tools: vec![],
            max_output_tokens: 16,
        };
        let mut stream = model.stream(request).await.unwrap();
        let mut id = None;
        let mut completed = false;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelEvent::Metadata(metadata) => id = metadata.provider_request_id,
                ModelEvent::Complete { .. } => completed = true,
                _ => {}
            }
        }
        worker.join().unwrap();
        assert_eq!(id.as_deref(), Some("first"));
        assert!(completed);
    }

    #[tokio::test]
    async fn code_less_stream_errors_use_transient_classifier() {
        use std::io::{Read, Write};
        for (message, retryable, permanent) in [
            ("server overloaded", true, false),
            ("server overloaded: quota exceeded", false, true),
            ("invalid request", false, false),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let event = json!({"error":{"message":message}});
            let worker = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = [0; 8192];
                let _ = socket.read(&mut request).unwrap();
                let body = format!("data: {event}\n\n");
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
            });
            let model = Google::new(&format!("http://{address}"), "ordinary-key")
                .unwrap()
                .with_context_probe(false);
            let request = ModelRequest {
                model: "m".into(),
                messages: vec![],
                tools: vec![],
                max_output_tokens: 16,
            };
            let mut stream = model.stream(request).await.unwrap();
            let error = loop {
                match stream.next().await {
                    Some(Err(error)) => break error,
                    Some(Ok(_)) => {}
                    None => panic!("missing stream error"),
                }
            };
            assert_eq!(
                matches!(error, Error::RetryableModel(_)),
                retryable,
                "{message}"
            );
            assert_eq!(
                error.to_string().contains("quota or billing limit"),
                permanent,
                "{message}"
            );
            assert!(!error.to_string().contains("ordinary-key"));
            worker.join().unwrap();
        }
    }

    #[tokio::test]
    async fn auth_header_error_literals_are_not_classified() {
        use std::io::{Read, Write};
        for (name, value) in [("x-api-key", "quota exceeded"), ("x-auth-token", "timeout")] {
            for streaming in [false, true] {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let address = listener.local_addr().unwrap();
                let event = json!({"error":{"code":400,"message":value}});
                let worker = std::thread::spawn(move || {
                    let (mut socket, _) = listener.accept().unwrap();
                    socket
                        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
                        .unwrap();
                    let mut request = Vec::new();
                    let mut chunk = [0; 2048];
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let count = socket.read(&mut chunk).unwrap();
                        assert!(
                            count != 0 && request.len() + count <= 32 * 1024,
                            "incomplete request headers"
                        );
                        request.extend_from_slice(&chunk[..count]);
                    }
                    let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
                    assert!(
                        request.contains(&format!("{name}: {value}")),
                        "header missing from fixture request"
                    );
                    let body = if streaming {
                        format!("data: {event}\n\n")
                    } else {
                        json!({"error":{"message":value}}).to_string()
                    };
                    let status = if streaming { "200 OK" } else { "503 Fixture" };
                    let content_type = if streaming {
                        "text/event-stream"
                    } else {
                        "application/json"
                    };
                    write!(socket, "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
                });
                let model = Google::new(&format!("http://{address}"), "ordinary-key")
                    .unwrap()
                    .with_context_probe(false)
                    .with_headers({
                        let mut headers = reqwest::header::HeaderMap::new();
                        headers.insert(name, value.parse().unwrap());
                        headers
                    });
                let request = ModelRequest {
                    model: "m".into(),
                    messages: vec![],
                    tools: vec![],
                    max_output_tokens: 16,
                };
                let error = match model.stream(request).await {
                    Err(error) => error,
                    Ok(mut stream) => loop {
                        match stream.next().await {
                            Some(Err(error)) => break error,
                            Some(Ok(_)) => {}
                            None => panic!("missing stream error"),
                        }
                    },
                };
                assert_eq!(
                    matches!(error, Error::RetryableModel(_)),
                    !streaming,
                    "{name} {streaming}"
                );
                assert!(!error.to_string().contains(value));
                worker.join().unwrap();
            }
        }
    }

    #[tokio::test]
    async fn quota_stream_error_ignores_metadata_and_redacts() {
        use std::io::{Read, Write};
        for (message, permanent, retryable) in [
            ("quota exceeded sk-billing-timeout-secret", true, false),
            ("timeout sk-billing-timeout-secret", false, true),
            ("sk-billing-timeout-secret", false, true),
            ("sk-timeout-secret", false, true),
            ("service-is-unavailable", false, true),
            ("sk-header-billing-timeout-secret", false, true),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let event = json!({"error":{"code":503,"message":message,"request_id":"billing-sentinel-secret"}});
            let worker = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = [0; 8192];
                let _ = socket.read(&mut request).unwrap();
                let body = format!("data: {event}\n\n");
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
            });
            let model = Google::new(&format!("http://{address}"), "sk-billing-timeout-secret")
                .unwrap()
                .with_context_probe(false)
                .with_headers({
                    let mut headers = reqwest::header::HeaderMap::new();
                    headers.insert("x-routing", "timeout".parse().unwrap());
                    headers.insert("x-secret", "sk-timeout-secret".parse().unwrap());
                    headers.insert(
                        "x-bearer",
                        "Bearer  sk-header-billing-timeout-secret".parse().unwrap(),
                    );
                    headers.insert("x-service", "service-is-unavailable".parse().unwrap());
                    headers
                });
            let request = ModelRequest {
                model: "m".into(),
                messages: vec![],
                tools: vec![],
                max_output_tokens: 16,
            };
            let mut stream = match model.stream(request).await {
                Ok(stream) => stream,
                Err(error) => panic!("{error}"),
            };
            let error = loop {
                match stream.next().await {
                    Some(Err(error)) => break error,
                    Some(Ok(_)) => {}
                    None => panic!("stream ended without an error"),
                }
            };
            assert_eq!(
                error.to_string().contains("quota or billing limit"),
                permanent
            );
            assert_eq!(matches!(error, Error::RetryableModel(_)), retryable);
            assert!(!error.to_string().contains("sentinel-secret"));
            assert!(!error.to_string().contains("sk-billing-timeout-secret"));
            assert!(!error.to_string().contains("sk-timeout-secret"));
            assert!(
                !error
                    .to_string()
                    .contains("sk-header-billing-timeout-secret")
            );
            worker.join().unwrap();
        }
    }

    #[tokio::test]
    async fn quota_429_is_permanent_and_transient_is_retryable() {
        use std::io::{Read, Write};
        for (status, body, permanent) in [
            (
                503,
                r#"{"error":{"message":"sk-header-billing-timeout-secret"}}"#,
                false,
            ),
            (503, r#"{"error":{"message":"sk-timeout-secret"}}"#, false),
            (
                503,
                r#"{"error":{"message":"sk-billing-timeout-secret"}}"#,
                false,
            ),
            (
                429,
                r#"{"error":{"code":"insufficient_quota","secret":"sentinel-secret"}}"#,
                true,
            ),
            (
                503,
                r#"{"error":{"message":"quota exceeded","secret":"sentinel-secret"}}"#,
                true,
            ),
            (
                503,
                r#"{"error":{"message":"quota exceeded sk-billing-timeout-secret"}}"#,
                true,
            ),
            (
                429,
                r#"{"error":{"message":"rate limit exceeded"},"request_id":"billing-sentinel-secret"}"#,
                false,
            ),
            (
                503,
                r#"{"error":{"message":"temporarily unavailable"},"request_id":"billing-sentinel-secret"}"#,
                false,
            ),
            (
                429,
                r#"{"error":{"message":"rate limit","request_id":"billing-sentinel-secret"}}"#,
                false,
            ),
            (
                429,
                r#"{"error":{"message":"rate limit sk-billing-timeout-secret"}}"#,
                false,
            ),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let worker = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = [0; 8192];
                let _ = socket.read(&mut request).unwrap();
                write!(socket, "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
            });
            let credential = if body.contains("sk-timeout-secret") {
                "sk-timeout-secret"
            } else {
                "sk-billing-timeout-secret"
            };
            let model = Google::new(&format!("http://{address}"), credential)
                .unwrap()
                .with_context_probe(false);
            let model = model.with_headers({
                let mut headers = reqwest::header::HeaderMap::new();
                headers.insert(
                    "x-bearer",
                    "Bearer  sk-header-billing-timeout-secret".parse().unwrap(),
                );
                headers.insert("x-service", "service-is-unavailable".parse().unwrap());
                headers
            });
            let result = model
                .stream(ModelRequest {
                    model: "m".into(),
                    messages: vec![],
                    tools: vec![],
                    max_output_tokens: 16,
                })
                .await;
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("expected error"),
            };
            assert_eq!(matches!(error, Error::Model(_)), permanent);
            assert_eq!(matches!(error, Error::RetryableModel(_)), !permanent);
            if permanent {
                assert!(error.to_string().contains("quota or billing limit"));
            }
            assert!(!error.to_string().contains("sentinel-secret"));
            assert!(
                !error
                    .to_string()
                    .contains("sk-header-billing-timeout-secret")
            );
            assert!(!error.to_string().contains("sk-billing-timeout-secret"));
            worker.join().unwrap();
        }
    }

    use super::*;

    #[cfg(any(unix, windows))]
    #[test]
    fn static_custom_header_has_protected_stable_identity() {
        let make = |secret: &'static str| {
            let mut headers = HeaderMap::new();
            let mut value = reqwest::header::HeaderValue::from_static(secret);
            value.set_sensitive(true);
            headers.insert("x-route-secret", value);
            Google::new("https://example.com/v1", "key")
                .unwrap()
                .with_headers(headers)
        };
        let first = make("pin-one");
        let same = make("pin-one");
        let changed = make("pin-two");
        assert!(first.context_identity().is_some());
        assert_eq!(first.context_identity(), same.context_identity());
        assert_ne!(first.context_identity(), changed.context_identity());
        assert!(!first.context_identity().unwrap().contains("pin-one"));
    }

    #[test]
    fn gemini_parallel_calls_only_add_fallback_to_first_call() {
        let scope = pi_rs_core::endpoint_replay_scope("google", "https://example.com/v1");
        for signed in [true, false] {
            let mut first = json!({"functionCall":{"name":"one","args":{}}});
            if signed {
                first["thoughtSignature"] = json!("real-signature");
            }
            let request = ModelRequest {
                model: "gemini-3-pro".into(),
                messages: vec![Message::Assistant {
                    content: String::new(),
                    calls: vec![
                        ToolCall {
                            id: "a".into(),
                            name: "one".into(),
                            arguments: "{}".into(),
                        },
                        ToolCall {
                            id: "b".into(),
                            name: "two".into(),
                            arguments: "{}".into(),
                        },
                    ],
                    replay: Some(Box::new(ProviderReplay {
                        identity: identity(&scope, "gemini-3-pro"),
                        blocks: vec![
                            first,
                            json!({"functionCall":{"name":"two","args":{}}}),
                            json!({"_pi_context_edit_api":"google-generative-ai"}),
                        ],
                    })),
                }],
                tools: vec![],
                max_output_tokens: 16,
            };
            let body = wire_request(&request, None, "google", &scope).unwrap();
            let parts = body["contents"][0]["parts"].as_array().unwrap();
            assert_eq!(
                parts[0]["thoughtSignature"],
                if signed {
                    "real-signature"
                } else {
                    "skip_thought_signature_validator"
                }
            );
            assert!(parts[1].get("thoughtSignature").is_none());
        }
    }

    #[test]
    fn default_vertex_sdk_replay_is_bound_to_its_provider_and_endpoint() {
        let endpoint = "https://vertex.example/v1/projects/one/locations/global";
        let gemini = Google::new(endpoint, "fixture").unwrap();
        let vertex = gemini.clone().with_vertex(false).unwrap();
        let other_vertex = Google::new(
            "https://vertex.example/v1/projects/two/locations/global",
            "fixture",
        )
        .unwrap()
        .with_vertex(false)
        .unwrap();
        let custom = gemini
            .clone()
            .with_provider("configured", "configured-route")
            .with_vertex(false)
            .unwrap();
        assert_eq!(custom.provider.as_ref(), "configured");
        assert_eq!(custom.replay_scope.as_ref(), "configured-route");
        assert_eq!(vertex.provider.as_ref(), "google-vertex");
        for (origin, target, matching) in [
            (&gemini, &gemini, true),
            (&vertex, &vertex, true),
            (&gemini, &vertex, false),
            (&vertex, &gemini, false),
            (&vertex, &other_vertex, false),
        ] {
            let request = ModelRequest {
                model: "gemini-3-pro".into(),
                messages: vec![Message::Assistant {
                    content: String::new(),
                    calls: vec![ToolCall {
                        id: "call".into(),
                        name: "test".into(),
                        arguments: "{}".into(),
                    }],
                    replay: Some(Box::new(ProviderReplay {
                        identity: identity(&origin.replay_scope, "gemini-3-pro"),
                        blocks: vec![
                            json!({"functionCall":{"name":"test","args":{}},"thoughtSignature":"fixture-signature"}),
                        ],
                    })),
                }],
                tools: vec![],
                max_output_tokens: 32,
            };
            let body = wire_request_for_api(&request, None, &target.replay_scope, "", target.api())
                .unwrap();
            assert_eq!(body.to_string().contains("fixture-signature"), matching);
        }
    }

    #[test]
    fn edited_replay_is_endpoint_bound_and_gemini_calls_keep_or_gain_signature() {
        let scope_a = pi_rs_core::endpoint_replay_scope("google", "https://a.example/v1");
        let scope_b = pi_rs_core::endpoint_replay_scope("google", "https://b.example/v1");
        let mut request = ModelRequest {
            model: "gemini-3-pro".into(),
            messages: vec![Message::Assistant {
                content: "answer".into(),
                calls: vec![ToolCall {
                    id: "c".into(),
                    name: "read".into(),
                    arguments: "{}".into(),
                }],
                replay: Some(Box::new(ProviderReplay {
                    identity: identity(&scope_a, "gemini-3-pro"),
                    blocks: vec![
                        json!({"text":"answer","thoughtSignature":"text-sig"}),
                        json!({"thought":true,"text":"secret","thoughtSignature":"thinking-sig"}),
                        json!({"functionCall":{"id":"c","name":"read","args":{}},"thoughtSignature":"call-sig"}),
                        json!({"_pi_context_edit_api":"google-generative-ai"}),
                    ],
                })),
            }],
            tools: vec![],
            max_output_tokens: 16,
        };
        let same = wire_request(&request, None, "google", &scope_a).unwrap();
        assert_eq!(
            same["contents"][0]["parts"][0]["thoughtSignature"],
            "text-sig"
        );
        assert_eq!(
            same["contents"][0]["parts"][2]["thoughtSignature"],
            "call-sig"
        );
        let other = wire_request(&request, None, "google", &scope_b).unwrap();
        assert!(!other.to_string().contains("secret"));
        assert_eq!(
            other["contents"][0]["parts"][1]["thoughtSignature"],
            "skip_thought_signature_validator"
        );
        if let Message::Assistant {
            replay: Some(replay),
            ..
        } = &mut request.messages[0]
        {
            replay.blocks[2]
                .as_object_mut()
                .unwrap()
                .remove("thoughtSignature");
        }
        let unsigned = wire_request(&request, None, "google", &scope_a).unwrap();
        assert_eq!(
            unsigned["contents"][0]["parts"][2]["thoughtSignature"],
            "skip_thought_signature_validator"
        );
        if let Message::Assistant { content, calls, .. } = &mut request.messages[0] {
            content.clear();
            calls.clear();
        }
        assert!(
            wire_request(&request, None, "google", &scope_b).unwrap()["contents"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn edited_replay_keeps_thought_order_only_for_original_model() {
        let replay = ProviderReplay {
            identity: identity("google", "gemini"),
            blocks: vec![
                json!({"text":"first"}),
                json!({"thought":true,"text":"private","thoughtSignature":"sig"}),
                json!({"text":"last"}),
                json!({"_pi_context_edit_api":"google-generative-ai"}),
            ],
        };
        let mut request = ModelRequest {
            model: "gemini".into(),
            messages: vec![Message::Assistant {
                content: "firstlast".into(),
                calls: vec![],
                replay: Some(Box::new(replay)),
            }],
            tools: vec![],
            max_output_tokens: 16,
        };
        assert_eq!(
            wire_request(&request, None, "google", "google").unwrap()["contents"][0]["parts"],
            json!([{"text":"first"},{"thought":true,"text":"private","thoughtSignature":"sig"},{"text":"last"}])
        );
        request.model = "other".into();
        assert_eq!(
            wire_request(&request, None, "google", "google").unwrap()["contents"][0]["parts"],
            json!([{"text":"firstlast"}])
        );
    }

    #[test]
    fn capacity_estimate_matches_image_and_replay_serialization() {
        let model = Google::new("https://example.com", "key").unwrap();
        let request = ModelRequest {
            model: "fixture".into(),
            messages: vec![],
            tools: vec![],
            max_output_tokens: 16,
        };
        let tool = |n| {
            Message::Tool { call_id: "c".into(), content: json!({"data":{"content":[{"type":"image","mimeType":"image/png","data":"A".repeat(n)}]}}).to_string(), is_error: false, is_structured: Some(true) }
        };
        let small = model.estimate_message_tokens(&request, &tool(4));
        let large = model.estimate_message_tokens(&request, &tool(20000));
        assert_eq!(small, large);
        let replay = ProviderReplay {
            identity: identity("google", "fixture"),
            blocks: vec![
                json!({"text":"answer"}),
                json!({"text":"x".repeat(5000),"thought":true}),
            ],
        };
        let assistant = Message::Assistant {
            content: "answer".into(),
            calls: vec![],
            replay: Some(Box::new(replay)),
        };
        assert!(model.estimate_message_tokens(&request, &assistant) > 1000);
        let mismatch = if let Message::Assistant {
            replay: Some(mut replay),
            ..
        } = assistant.clone()
        {
            replay.identity.model = "different".into();
            Message::Assistant {
                content: "answer".into(),
                calls: vec![],
                replay: Some(replay),
            }
        } else {
            unreachable!()
        };
        assert_eq!(
            model.estimate_message_tokens(&request, &mismatch),
            pi_rs_core::estimate_message_tokens(&mismatch)
        );
    }

    #[test]
    fn plain_json_tool_output_is_not_extracted_as_an_image() {
        let text = r#"{ "data": { "content": [{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}] } }"#;
        let mut request = ModelRequest {
            model: "gemini-3-pro-preview".into(),
            messages: vec![
                Message::Assistant {
                    content: String::new(),
                    calls: vec![ToolCall {
                        id: "call".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    }],
                    replay: None,
                },
                Message::Tool {
                    call_id: "call".into(),
                    content: text.into(),
                    is_error: false,
                    is_structured: Some(false),
                },
            ],
            tools: vec![],
            max_output_tokens: 32,
        };
        let body = wire_request(&request, None, "google", "google").unwrap();
        let response = &body["contents"][1]["parts"][0]["functionResponse"];
        assert_eq!(response["response"]["output"], text);
        assert!(response.get("parts").is_none());
        request.messages[1] =
            serde_json::from_value(json!({"role":"tool","call_id":"call","content":text})).unwrap();
        let body = wire_request(&request, None, "google", "google").unwrap();
        assert_eq!(
            body["contents"][1]["parts"][0]["functionResponse"]["parts"][0]["inlineData"]["data"],
            "aW1hZ2U="
        );
    }

    #[test]
    fn tool_images_follow_model_multimodal_response_support() {
        let image_result = json!({"data":{"content":[
            {"type":"text","text":"picture"},
            {"type":"image","mimeType":"image/png","data":"YWJj"},
            {"type":"image","mimeType":"image/jpeg","data":"ZGVm"}
        ]}})
        .to_string();
        for (model, nested) in [
            ("gemini-2.5-flash", false),
            ("gateway-gemini-2.5-flash", false),
            ("gateway-gemini-4-argon", true),
            ("Gemini-2.5-flash", false),
            ("GeMiNi-LiVe-2.5-flash", false),
            ("gemini-2_flash", false),
            ("GEMINI-LIVE-2extra", false),
            ("gemini-3-pro-preview", true),
            ("GeMiNi-3-pro-preview", true),
            ("gemini-3_flash", true),
            ("claude-sonnet-4", true),
            ("other-model", true),
        ] {
            let request = ModelRequest {
                model: model.into(),
                messages: vec![
                    Message::System {
                        content: "Initial instructions".into(),
                    },
                    Message::Assistant {
                        content: String::new(),
                        calls: ["a", "b"]
                            .into_iter()
                            .map(|id| ToolCall {
                                id: id.into(),
                                name: "read".into(),
                                arguments: "{}".into(),
                            })
                            .collect(),
                        replay: None,
                    },
                    Message::Tool {
                        is_structured: Some(true),
                        is_error: false,
                        call_id: "a".into(),
                        content: image_result.clone(),
                    },
                    Message::System {
                        content: String::new(),
                    },
                    Message::System {
                        content: "Later instructions".into(),
                    },
                    Message::Tool {
                        is_structured: Some(false),
                        is_error: true,
                        call_id: "b".into(),
                        content: "second result".into(),
                    },
                    Message::User {
                        content: "follow up".into(),
                    },
                ],
                tools: vec![],
                max_output_tokens: 32,
            };
            let body = wire_request(&request, None, "google", "google").unwrap();
            assert_eq!(
                body["systemInstruction"]["parts"][0]["text"],
                "Initial instructions\n\nLater instructions"
            );
            let contents = body["contents"].as_array().unwrap();
            if model.to_ascii_lowercase().starts_with("gemini") {
                let call = &contents[0]["parts"][0];
                assert_eq!(call["functionCall"].get("id").is_some(), nested, "{model}");
                assert_eq!(call.get("thoughtSignature").is_some(), nested, "{model}");
            }
            let responses = contents[1]["parts"].as_array().unwrap();
            assert_eq!(responses.len(), 2, "{model}");
            assert_eq!(
                responses[1]["functionResponse"]["response"],
                json!({"error": "second result"})
            );
            let images = json!([
                {"inlineData":{"mimeType":"image/png","data":"YWJj"}},
                {"inlineData":{"mimeType":"image/jpeg","data":"ZGVm"}}
            ]);
            if nested {
                assert_eq!(contents.len(), 3, "{model}");
                assert_eq!(responses[0]["functionResponse"]["parts"], images, "{model}");
            } else {
                assert_eq!(contents.len(), 3, "{model}");
                assert!(responses[0]["functionResponse"].get("parts").is_none());
                assert_eq!(contents[2]["parts"][0]["text"], "Tool result image:");
                assert_eq!(
                    &contents[2]["parts"].as_array().unwrap()[1..3],
                    images.as_array().unwrap()
                );
            }
            assert_eq!(
                contents.last().unwrap()["parts"]
                    .as_array()
                    .unwrap()
                    .last()
                    .unwrap()["text"],
                "follow up"
            );
            let output = responses[0]["functionResponse"]["response"]["output"]
                .as_str()
                .unwrap();
            assert!(!output.contains("YWJj"));
            assert!(!output.contains("ZGVm"));
        }
    }

    #[test]
    fn gemini_major_accepts_leading_digits_before_any_suffix() {
        for (id, expected) in [
            ("gemini-2_flash", Some(2)),
            ("GEMINI-LIVE-03preview", Some(3)),
            ("gemini-12abc", Some(12)),
            ("gemini-0000000000000000000002x", Some(2)),
            ("gemini-9999999999999999999999x", Some(u32::MAX)),
            ("gemini-_2", None),
            ("gemini-live-", None),
            ("gemini-live2", None),
            ("gateway-gemini-4-argon", Some(4)),
            ("gateway-gemini-LIVE-03preview", Some(3)),
            ("gemini-proxy-gemini-12", Some(12)),
        ] {
            assert_eq!(gemini_major(id), expected, "{id}");
        }
        assert_eq!(
            model_thinking_levels("gemini-3_flash"),
            model_thinking_levels("gemini-3-flash")
        );
        assert_eq!(
            thinking_config("gemini-3_flash", Some("low")),
            thinking_config("gemini-3-flash", Some("low"))
        );
        assert_eq!(
            thinking_config("gateway-gemini-4-argon", Some("high")),
            thinking_config("gemini-4-argon", Some("high"))
        );
        assert!(uses_tool_call_ids("gateway-gemini-4-argon"));
        assert_eq!(
            model_thinking_levels("provider-proxy-gemini-4-argon"),
            model_thinking_levels("gemini-4-argon")
        );
        assert_eq!(model_thinking_levels("gemini-2_flash"), vec!["off"]);
        assert_eq!(thinking_config("gemini-2_flash", Some("low")), None);
    }

    #[test]
    fn mixed_case_gemini_ids_use_the_same_model_controls() {
        for (lower, mixed) in [
            ("gemini-2.5-flash-lite", "Gemini-2.5-Flash-Lite"),
            ("gemini-2.5-pro", "Gemini-2.5-Pro"),
            ("gemini-3-pro-preview", "GeMiNi-3-Pro-Preview"),
            ("gemini-live-3-flash", "GeMiNi-LiVe-3-Flash"),
        ] {
            assert_eq!(gemini_major(lower), gemini_major(mixed));
            assert_eq!(uses_tool_call_ids(lower), uses_tool_call_ids(mixed));
            assert_eq!(model_thinking_levels(lower), model_thinking_levels(mixed));
            assert_eq!(
                thinking_config(lower, Some("minimal")),
                thinking_config(mixed, Some("minimal"))
            );
        }
        assert_eq!(gemini_major("not-gemini-2"), Some(2));
        assert_eq!(gemini_major("gemini-unknown"), None);
    }

    #[tokio::test]
    async fn continuation_is_truncated_and_drops_unfinished_tool_calls() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let _ = socket.read(&mut [0; 8192]).unwrap();
            let event = json!({"candidates":[{
                "content":{"parts":[
                    {"text":"partial answer","thoughtSignature":"signed-text"},
                    {"functionCall":{"name":"read","id":"unfinished","args":{"path":"file"}}}
                ]},
                "finishReason":"CONTINUATION",
                "continuationToken":"unconsumed-token"
            }]});
            let body = format!("data: {event}\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        });
        let model = Google::new(&format!("http://{address}"), "key")
            .unwrap()
            .with_context_probe(false);
        let mut stream = model
            .stream(ModelRequest {
                model: "gateway-gemini-4-argon".into(),
                messages: vec![],
                tools: vec![],
                max_output_tokens: 32,
            })
            .await
            .unwrap();
        let mut text = String::new();
        let mut finish = None;
        let mut replay = None;
        let mut complete = false;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelEvent::Text(delta) => text.push_str(&delta),
                ModelEvent::Metadata(metadata) => {
                    finish = metadata.finish_reason;
                    replay = metadata.replay;
                }
                ModelEvent::Complete { calls, .. } => {
                    assert!(calls.is_empty());
                    complete = true;
                }
                _ => {}
            }
        }
        assert!(complete);
        assert_eq!(finish.as_deref(), Some("length"));
        assert_eq!(text, "partial answer");
        assert_eq!(
            replay.unwrap().blocks,
            vec![json!({"text":"partial answer","thoughtSignature":"signed-text"})]
        );
        worker.join().unwrap();
    }

    #[tokio::test]
    async fn streamed_parts_replay_with_original_signature_boundaries() {
        assert_streamed_parts(false).await;
        assert_streamed_parts(true).await;
    }

    async fn assert_streamed_parts(opt_in: bool) {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        let serve = std::thread::spawn(move || {
            let (mut socket, _) = server.accept().unwrap();
            let mut reader = BufReader::new(&socket);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            let parts = [
                json!({"thought":true,"text":"think ","thoughtSignature":"first"}),
                json!({"thought":true,"text":"more"}),
                json!({"text":"answer ","thoughtSignature":"old"}),
                json!({"text":"done","thoughtSignature":"new"}),
                json!({"text":" unsigned"}),
                json!({"text":"","thoughtSignature":"empty-text"}),
                json!({"thoughtSignature":"signature-only"}),
                json!({"thought":true,"text":""}),
                json!({"functionCall":{"name":"read","args":{}},"thoughtSignature":"call"}),
                json!({"text":"after"}),
            ];
            let mut body = String::new();
            for part in parts {
                body.push_str(&format!(
                    "data: {}\n\n",
                    json!({"candidates":[{"content":{"parts":[part]}}]})
                ));
            }
            body.push_str(&format!(
                "data: {}\n\n",
                json!({
                    "usageMetadata":{"promptTokenCount":12,"thoughtsTokenCount":4}
                })
            ));
            body.push_str(&format!(
                "data: {}\n\n",
                json!({
                    "candidates":[{"finishReason":"STOP"}],
                    "usageMetadata":{"candidatesTokenCount":5}
                })
            ));
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        });
        let model = Google::new(&endpoint, "test")
            .unwrap()
            .with_context_probe(false);
        let id = uuid::Uuid::new_v4();
        let open = model.stream_detailed_in_session_with_identity(
            id,
            id,
            "fixture",
            ModelRequest {
                model: "gemini-3.5-flash".into(),
                messages: vec![],
                tools: vec![],
                max_output_tokens: 32,
            },
        );
        let mut stream = if opt_in {
            pi_rs_core::with_model_tool_call_boundaries(open).await
        } else {
            open.await
        }
        .unwrap();
        let mut events = Vec::new();
        let mut replay = None;
        let mut closed = None;
        let mut layout = Vec::new();
        while let Some(event) = stream.next().await {
            let event = event.unwrap();
            if let Some((index, call)) = event.tool_call_end_ref() {
                assert_eq!(index, 0);
                assert_eq!(events.last().map(String::as_str), Some("text: unsigned"));
                assert!(closed.replace(call.clone()).is_none());
                continue;
            }
            let position = event.assistant_content_index();
            if let Some(index) = event.assistant_content_start_index() {
                layout.push(("empty", index));
                assert!(event.into_enriched().is_none());
                continue;
            }
            let pi_rs_core::EnrichedModelEvent::Legacy(event) = event.event else {
                panic!("expected legacy event");
            };
            match event {
                ModelEvent::Reasoning(s) => {
                    if let Some(position) = position {
                        layout.push(("thinking", position));
                    }
                    events.push(format!("thinking:{s}"));
                }
                ModelEvent::Text(s) => {
                    if let Some(position) = position {
                        layout.push(("text", position));
                    }
                    events.push(format!("text:{s}"));
                }
                ModelEvent::Metadata(metadata) => {
                    assert_eq!(metadata.reasoning_output_tokens, Some(4));
                    replay = metadata.replay;
                }
                ModelEvent::ToolCallDelta(delta) => {
                    assert_eq!(delta.index, 0);
                    assert_eq!(position, opt_in.then_some(3));
                    if let Some(position) = position {
                        layout.push(("tool", position));
                    }
                }
                ModelEvent::Complete { calls, usage } => {
                    assert_eq!(calls.len(), 1);
                    assert_eq!(closed.as_ref(), opt_in.then(|| &calls[0]));
                    assert_eq!(usage.unwrap().output_tokens, 9);
                }
            }
        }
        serve.join().unwrap();
        if opt_in {
            assert_eq!(
                layout,
                [
                    ("thinking", 0),
                    ("thinking", 0),
                    ("text", 1),
                    ("text", 1),
                    ("text", 1),
                    ("empty", 2),
                    ("tool", 3),
                    ("text", 4),
                ]
            );
        } else {
            assert!(layout.is_empty());
        }
        assert_eq!(
            events,
            [
                "thinking:think ",
                "thinking:more",
                "text:answer ",
                "text:done",
                "text: unsigned",
                "text:after"
            ]
        );
        let replay = replay.unwrap();
        assert_eq!(
            replay.blocks,
            vec![
                json!({"thought":true,"text":"think ","thoughtSignature":"first"}),
                json!({"thought":true,"text":"more"}),
                json!({"text":"answer ","thoughtSignature":"old"}),
                json!({"text":"done","thoughtSignature":"new"}),
                json!({"text":" unsigned"}),
                json!({"text":"","thoughtSignature":"empty-text"}),
                json!({"thoughtSignature":"signature-only"}),
                json!({"thought":true,"text":""}),
                json!({"functionCall":{"name":"read","args":{}},"thoughtSignature":"call"}),
                json!({"text":"after"}),
            ]
        );
        let expected = json!(replay.blocks);
        let request = ModelRequest {
            model: "gemini-3.5-flash".into(),
            messages: vec![Message::Assistant {
                content: "answer done unsignedafter".into(),
                calls: vec![],
                replay: Some(replay),
            }],
            tools: vec![],
            max_output_tokens: 32,
        };
        assert_eq!(
            wire_request(&request, None, "google", "google").unwrap()["contents"][0]["parts"],
            expected
        );
    }

    #[test]
    fn signed_tool_parts_and_wire_ids_stay_with_the_exact_model() {
        let original = json!({"functionCall":{"name":"read","id":"original-call","args":{"path":"a"}},"thoughtSignature":"opaque"});
        let mut request = ModelRequest {
            model: "gemini-3.5-flash".into(),
            messages: vec![
                Message::Assistant {
                    content: String::new(),
                    calls: vec![ToolCall {
                        id: "logical-call".into(),
                        name: "read".into(),
                        arguments: r#"{"path":"a"}"#.into(),
                    }],
                    replay: Some(Box::new(ProviderReplay {
                        identity: identity("google", "gemini-3.5-flash"),
                        blocks: vec![original.clone()],
                    })),
                },
                Message::Tool {
                    is_structured: Some(false),
                    is_error: false,
                    call_id: "logical-call".into(),
                    content: "tool output".into(),
                },
                Message::User {
                    content: "Follow-up after the tool result".into(),
                },
            ],
            tools: Vec::new(),
            max_output_tokens: 1024,
        };
        let wire = wire_request(&request, Some("low"), "google", "google").unwrap();
        assert_eq!(wire["contents"][0]["parts"][0], original);
        assert_eq!(
            wire["contents"][1]["parts"][0]["functionResponse"]["id"],
            "original-call"
        );
        assert_eq!(wire["contents"][1]["parts"].as_array().unwrap().len(), 1);
        assert_eq!(
            wire["contents"][2]["parts"][0]["text"],
            "Follow-up after the tool result"
        );
        request.model = "gemini-3.1-pro".into();
        let other = wire_request(&request, Some("low"), "google", "google").unwrap();
        let call = &other["contents"][0]["parts"][0];
        assert_eq!(call["functionCall"]["id"], "logical-call");
        assert_ne!(call["thoughtSignature"], original["thoughtSignature"]);
        assert_eq!(
            other["contents"][1]["parts"][0]["functionResponse"]["id"],
            "logical-call"
        );
    }

    #[test]
    fn gemini_4_hydrogen_and_neon_use_native_xhigh() {
        for model in ["gemini-4-hydrogen", "gateway-gemini-4-neon-preview"] {
            assert_eq!(
                model_thinking_levels(model),
                ["low", "medium", "high", "xhigh"]
            );
            assert_eq!(
                thinking_config(model, Some("xhigh")),
                Some(json!({"thinkingLevel":"XHIGH","includeThoughts":true}))
            );
        }
        assert!(
            !model_thinking_levels("gemini-4-argon")
                .iter()
                .any(|level| level == "xhigh")
        );
        assert_eq!(
            thinking_config("gemini-4-argon", Some("xhigh")),
            Some(json!({"thinkingLevel":"HIGH","includeThoughts":true}))
        );
    }

    #[test]
    fn thinking_config_uses_the_models_native_control() {
        assert_eq!(
            thinking_config("gemini-3.1-pro", Some("low")),
            Some(json!({"thinkingLevel":"LOW","includeThoughts":true}))
        );
        assert_eq!(
            thinking_config("gemini-3.1-pro", Some("minimal")),
            Some(json!({"thinkingLevel":"MINIMAL","includeThoughts":true}))
        );
        assert_eq!(
            thinking_config("gemini-3.1-pro", Some("off")),
            Some(json!({"thinkingBudget":0}))
        );
        assert_eq!(
            thinking_config("gemini-2.5-flash", None),
            Some(json!({"thinkingBudget":0}))
        );
        assert_eq!(
            thinking_config("gemini-3.1-pro", Some("medium")),
            Some(json!({"thinkingLevel":"MEDIUM","includeThoughts":true}))
        );
        assert_eq!(
            thinking_config("gemini-2.5-flash-lite", Some("off")),
            Some(json!({"thinkingBudget":0}))
        );
        assert_eq!(
            thinking_config("gemini-2.5-pro", Some("high")),
            Some(json!({"thinkingBudget":32768,"includeThoughts":true}))
        );
    }

    #[tokio::test]
    async fn discrete_and_disabled_thinking_options_reach_the_wire() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        for (model, level, fallback, supported, expected) in [
            (
                "gemini-3.1-pro",
                Some("minimal"),
                None,
                None,
                Some(json!({"thinkingLevel":"MINIMAL","includeThoughts":true})),
            ),
            (
                "gemini-2.5-flash",
                None,
                None,
                None,
                Some(json!({"thinkingBudget":0})),
            ),
            (
                "gemini-3.1-pro",
                None,
                Some("low"),
                None,
                Some(json!({"thinkingLevel":"LOW"})),
            ),
            (
                "gemini-3.1-pro",
                Some("off"),
                None,
                None,
                Some(json!({"thinkingBudget":0})),
            ),
            ("gemini-3.1-pro", None, None, Some(false), None),
            (
                "gemini-4-carbon",
                Some("medium"),
                None,
                Some(true),
                Some(json!({"thinkingLevel":"MEDIUM","includeThoughts":true})),
            ),
            (
                "gemini-robotics-er-2-preview",
                Some("low"),
                None,
                Some(true),
                Some(json!({"thinkingBudget":-1,"includeThoughts":true})),
            ),
            (
                "custom-reasoner",
                None,
                None,
                Some(true),
                Some(json!({"thinkingBudget":0})),
            ),
            (
                "custom-reasoner",
                Some("low"),
                None,
                Some(true),
                Some(json!({"thinkingBudget":-1,"includeThoughts":true})),
            ),
            (
                "custom-reasoner-config",
                Some("low"),
                None,
                Some(true),
                Some(json!({"thinkingBudget":1234,"includeThoughts":true})),
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let server = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(socket.try_clone().unwrap());
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut bytes = vec![0; length];
                reader.read_exact(&mut bytes).unwrap();
                let response = "data: {\"candidates\":[{\"finishReason\":\"STOP\"}]}\n\n";
                write!(socket,"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",response.len()).unwrap();
                serde_json::from_slice::<Value>(&bytes).unwrap()
            });
            let client = Google::new(&endpoint, "fixture")
                .unwrap()
                .with_context_probe(false)
                .with_thinking(level)
                .with_disabled_thinking_fallback(fallback)
                .with_reasoning_support(supported)
                .with_thinking_budget_settings(
                    (model == "custom-reasoner-config").then(|| json!({"low":1234})),
                );
            let request = ModelRequest {
                model: model.into(),
                messages: vec![],
                tools: vec![],
                max_output_tokens: 256,
            };
            let mut stream = client.stream(request).await.unwrap();
            while let Some(event) = stream.next().await {
                event.unwrap();
            }
            let body = server.join().unwrap();
            assert_eq!(
                body["generationConfig"].get("thinkingConfig"),
                expected.as_ref()
            );
        }
    }

    #[tokio::test]
    async fn budget_thinking_is_independent_of_output_limit_and_honors_settings() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;

        let request = ModelRequest {
            model: "gemini-2.5-pro".into(),
            messages: vec![],
            tools: vec![],
            max_output_tokens: 256,
        };
        let body = wire_request(&request, Some("high"), "google", "google").unwrap();
        assert_eq!(body["generationConfig"]["maxOutputTokens"], 256);
        assert_eq!(
            body["generationConfig"]["thinkingConfig"],
            json!({"thinkingBudget":32768,"includeThoughts":true})
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            reader.read_exact(&mut bytes).unwrap();
            let response = "data: {\"candidates\":[{\"finishReason\":\"STOP\"}]}\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
            serde_json::from_slice::<Value>(&bytes).unwrap()
        });
        let model = Google::new(&endpoint, "test")
            .unwrap()
            .with_context_probe(false)
            .with_thinking(Some("high"))
            .with_thinking_budget_settings(Some(json!({"high": 9000})));
        let mut stream = model.stream(request).await.unwrap();
        while let Some(event) = stream.next().await {
            event.unwrap();
        }
        let body = server.join().unwrap();
        assert_eq!(body["generationConfig"]["maxOutputTokens"], 256);
        assert_eq!(
            body["generationConfig"]["thinkingConfig"],
            json!({"thinkingBudget":9000,"includeThoughts":true})
        );
        let mut disabled = thinking_config("gemini-2.5-flash", Some("off")).unwrap();
        apply_thinking_budget(&mut disabled, Some("off"), Some(&json!({"high":"invalid"})))
            .unwrap();
        assert_eq!(disabled, json!({"thinkingBudget":0}));
        let mut level = thinking_config("gemini-3-flash", Some("high")).unwrap();
        apply_thinking_budget(&mut level, Some("high"), Some(&json!({"high":9000}))).unwrap();
        assert_eq!(
            level,
            json!({"thinkingLevel":"HIGH","includeThoughts":true})
        );
        let mut budget = thinking_config("gemini-2.5-flash", Some("low")).unwrap();
        assert!(
            apply_thinking_budget(&mut budget, Some("low"), Some(&json!({"low":"invalid"})))
                .is_err()
        );
    }
}
