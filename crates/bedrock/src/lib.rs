//! Amazon Bedrock ConverseStream adapter.
mod headers;
mod options;
mod response;
mod stream_observer;
mod tool_sampling;
use aws_sdk_bedrockruntime::{
    Client,
    types::{
        self, ContentBlock, ContentBlockDelta, ContentBlockStart, ConversationRole,
        ConverseStreamOutput,
    },
};
use aws_smithy_types::{Blob, Document, Number};
use aws_types::request_id::RequestId;
use base64::Engine;
pub use options::{
    ReasoningLevel, ThinkingBudgets, ThinkingDisplay, requires_thinking, thinking_levels,
};
use pi_rs_core::{
    CacheRetention, ClientIdentity, Error, Message, Model, ModelEvent, ModelMetadata, ModelRequest,
    ModelStream, ProviderReplay, ResolvedModelIdentity, Result, ToolCall, ToolCallDelta, Usage,
};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Select how ConverseStream uses the tools in a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolChoice {
    /// Let the model select a tool or return text.
    Auto,
    /// Require at least one tool.
    Any,
    /// Omit tool configuration for this request.
    None,
    /// Require the named tool, for models that support named selection.
    Tool { name: String },
}

/// Reasoning options resolved from the catalog for one Bedrock model.
#[derive(Clone, Debug, Default)]
pub struct ModelReasoning {
    pub model_name: Option<String>,
    pub level: Option<ReasoningLevel>,
    pub mapped_effort: Option<String>,
    pub off_effort: Option<String>,
    pub supports_replay: Option<bool>,
}

impl ModelReasoning {
    fn replay_enabled(&self, model: &str) -> bool {
        self.supports_replay
            .unwrap_or_else(|| !model.contains("moonshotai.kimi-k3"))
    }
}

type ReasoningResolver = dyn Fn(&str) -> ModelReasoning + Send + Sync;

/// A client configured with the AWS SDK's region and refreshing credential provider chain.
#[derive(Clone)]
pub struct Bedrock {
    client: std::sync::Arc<tokio::sync::OnceCell<Client>>,
    headers: BTreeMap<String, Vec<String>>,
    user_agent_suffix: Option<Cow<'static, str>>,
    sensitive_headers: BTreeSet<String>,
    unsupported: Option<String>,
    bearer: Option<String>,
    force_sigv4: bool,
    profile: Option<String>,
    model_name: Option<(String, String)>,
    known_config: Option<std::sync::Arc<tokio::sync::OnceCell<aws_types::SdkConfig>>>,
    prepared_identity: Option<String>,
    environment_config: bool,
    direct_http_client: Option<aws_smithy_runtime_api::client::http::SharedHttpClient>,
    http_client: Option<aws_smithy_runtime_api::client::http::SharedHttpClient>,
    credentials_http_client: Option<aws_smithy_runtime_api::client::http::SharedHttpClient>,
    reasoning: ModelReasoning,
    reasoning_resolver: Option<Arc<ReasoningResolver>>,
    omit_reasoning_fields: bool,
    thinking_budgets: ThinkingBudgets,
    configured_thinking_budgets: Option<Value>,
    thinking_display: ThinkingDisplay,
    interleaved_thinking: bool,
    tool_choice: Option<ToolChoice>,
    strict_tool_support: bool,
    temperature: Option<f32>,
    request_metadata: Option<BTreeMap<String, String>>,
    cache_retention: CacheRetention,
    long_cache_support: Option<bool>,
    force_cache: bool,
    summary: bool,
}
impl Bedrock {
    /// Resolve the region and standard AWS credential chain lazily.
    pub fn from_env() -> Self {
        Self {
            client: std::sync::Arc::new(tokio::sync::OnceCell::new()),
            headers: BTreeMap::new(),
            user_agent_suffix: Some(Cow::Borrowed(headers::DEFAULT_USER_AGENT_SUFFIX)),
            sensitive_headers: BTreeSet::new(),
            unsupported: None,
            bearer: None,
            force_sigv4: false,
            profile: None,
            model_name: None,
            known_config: Some(std::sync::Arc::new(tokio::sync::OnceCell::new())),
            prepared_identity: None,
            environment_config: true,
            direct_http_client: None,
            http_client: None,
            credentials_http_client: None,
            reasoning: ModelReasoning::default(),
            reasoning_resolver: None,
            omit_reasoning_fields: false,
            thinking_budgets: ThinkingBudgets::default(),
            configured_thinking_budgets: None,
            thinking_display: ThinkingDisplay::default(),
            interleaved_thinking: true,
            tool_choice: None,
            strict_tool_support: false,
            temperature: None,
            request_metadata: None,
            cache_retention: default_cache_retention(),
            long_cache_support: None,
            force_cache: std::env::var("AWS_BEDROCK_FORCE_CACHE").is_ok_and(|v| v == "1"),
            summary: false,
        }
    }
    /// Use a caller-configured SDK client, including custom profile or endpoint settings.
    pub fn new(client: Client) -> Self {
        Self::configured_client(
            client,
            None,
            default_cache_retention(),
            std::env::var("AWS_BEDROCK_FORCE_CACHE").is_ok_and(|value| value == "1"),
        )
    }

    /// Construct from a shared SDK configuration whose route can be inspected.
    pub fn from_sdk_config(config: aws_types::SdkConfig) -> Self {
        Self::configured_client(
            Client::new(&config),
            Some(config),
            default_cache_retention(),
            std::env::var("AWS_BEDROCK_FORCE_CACHE").is_ok_and(|value| value == "1"),
        )
    }

    /// Construct a Bedrock Runtime client from an explicit endpoint, region and
    /// literal bearer token. Endpoint, region and authentication do not use
    /// the AWS profile, default credential chain or environment. The SDK
    /// still adds its standard transport metadata.
    pub fn from_bearer_endpoint(endpoint: &str, region: &str, token: String) -> Result<Self> {
        validate_bearer_token(&token)?;
        let endpoint_uri = endpoint
            .parse::<http::Uri>()
            .map_err(|_| Error::Config("invalid Bedrock endpoint".into()))?;
        let host = endpoint_uri.host().unwrap_or_default();
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback());
        if host.is_empty()
            || endpoint_uri
                .authority()
                .is_some_and(|authority| authority.as_str().contains('@'))
            || endpoint_uri.query().is_some()
            || endpoint.contains('#')
            || !(endpoint_uri.scheme_str() == Some("https")
                || (endpoint_uri.scheme_str() == Some("http") && loopback))
        {
            return Err(Error::Config("invalid Bedrock endpoint".into()));
        }
        if region.is_empty()
            || !region.split('-').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
            })
        {
            return Err(Error::Config("invalid Bedrock region".into()));
        }
        let config = aws_types::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_types::region::Region::new(region.to_owned()))
            .endpoint_url(endpoint)
            .build();
        // The generated client's default transport consults proxy environment
        // variables. Build a direct transport and retain it during preparation.
        use aws_smithy_http_client::{Builder, tls};
        let transport = Builder::new()
            .tls_provider(tls::Provider::Rustls(
                tls::rustls_provider::CryptoMode::AwsLc,
            ))
            .build_https();
        let client = bearer_client(
            aws_sdk_bedrockruntime::config::Builder::from(&config).http_client(transport.clone()),
            &token,
        );
        let mut model = Self::configured_client(client, Some(config), CacheRetention::Short, false);
        model.direct_http_client = Some(transport);
        model.bearer = Some(token);
        Ok(model)
    }

    fn configured_client(
        client: Client,
        config: Option<aws_types::SdkConfig>,
        cache_retention: CacheRetention,
        force_cache: bool,
    ) -> Self {
        Self {
            client: std::sync::Arc::new(tokio::sync::OnceCell::new_with(Some(client))),
            headers: BTreeMap::new(),
            user_agent_suffix: Some(Cow::Borrowed(headers::DEFAULT_USER_AGENT_SUFFIX)),
            sensitive_headers: BTreeSet::new(),
            unsupported: None,
            bearer: None,
            force_sigv4: false,
            profile: None,
            model_name: None,
            known_config: config
                .map(|config| std::sync::Arc::new(tokio::sync::OnceCell::new_with(Some(config)))),
            prepared_identity: None,
            environment_config: false,
            direct_http_client: None,
            http_client: None,
            credentials_http_client: None,
            reasoning: ModelReasoning::default(),
            reasoning_resolver: None,
            omit_reasoning_fields: false,
            thinking_budgets: ThinkingBudgets::default(),
            configured_thinking_budgets: None,
            thinking_display: ThinkingDisplay::default(),
            interleaved_thinking: true,
            tool_choice: None,
            strict_tool_support: false,
            temperature: None,
            request_metadata: None,
            cache_retention,
            long_cache_support: None,
            force_cache,
            summary: false,
        }
    }

    /// Configure the identity appended to the AWS SDK User-Agent for ConverseStream.
    /// An explicit request User-Agent takes precedence. The suffix applies only
    /// to a single User-Agent matching the SDK default. An empty custom value
    /// disables the suffix.
    pub fn with_client_identity(mut self, identity: &ClientIdentity) -> Result<Self> {
        self.user_agent_suffix = headers::user_agent_suffix(identity)?.map(Cow::Owned);
        Ok(self)
    }

    /// Replace custom request headers; authentication and SigV4 headers are ignored.
    pub fn with_headers(mut self, headers: http::HeaderMap) -> Result<Self> {
        self.sensitive_headers = headers
            .iter()
            .filter(|(_, value)| value.is_sensitive())
            .map(|(name, _)| name.as_str().to_owned())
            .collect();
        self.headers = headers::filtered(headers)?;
        self.prepared_identity = None;
        Ok(self)
    }
    /// Add missing default headers without overriding configured request headers.
    pub fn with_default_headers(mut self, headers: &http::HeaderMap) -> Result<Self> {
        for (name, value) in headers::filtered(headers.clone())? {
            if let std::collections::btree_map::Entry::Vacant(entry) = self.headers.entry(name) {
                if headers
                    .get_all(entry.key().as_str())
                    .iter()
                    .any(http::HeaderValue::is_sensitive)
                {
                    self.sensitive_headers.insert(entry.key().clone());
                }
                entry.insert(value);
            }
        }
        self.prepared_identity = None;
        Ok(self)
    }
    #[doc(hidden)]
    pub fn context_headers(&self) -> http::HeaderMap {
        let mut headers = http::HeaderMap::new();
        for (name, values) in &self.headers {
            let key = http::HeaderName::from_bytes(name.as_bytes()).expect("validated header name");
            for value in values {
                let mut value = http::HeaderValue::from_str(value).expect("validated header value");
                value.set_sensitive(self.sensitive_headers.contains(name));
                headers.append(key.clone(), value);
            }
        }
        headers
    }

    /// Freeze inspectable AWS authentication before editing configured headers.
    #[doc(hidden)]
    pub async fn prepare_header_context(&self, defaults: &http::HeaderMap) -> Result<Self> {
        let prepared = self.prepare_bedrock_with_auth(true).await?;
        let (resolved, secrets, opaque_auth) = match prepared {
            Some((resolved, secrets)) => (resolved, secrets, false),
            None => (
                self.clone(),
                self.bearer.iter().cloned().collect(),
                self.bearer.is_none(),
            ),
        };
        let mut headers = resolved.context_headers();
        if opaque_auth {
            // A caller-supplied signer can hold credentials this adapter cannot inspect.
            for value in headers.values_mut() {
                value.set_sensitive(true);
            }
        }
        for (name, value) in defaults {
            headers.entry(name.clone()).or_insert_with(|| value.clone());
        }
        let Some(headers) = pi_rs_core::prepare_provider_headers(&headers, &secrets).await else {
            return Ok(resolved);
        };
        let identity = resolved.prepared_identity.clone();
        let mut resolved = resolved.with_headers(headers)?;
        resolved.prepared_identity = identity.and_then(|identity| {
            pi_rs_core::protected_model_fingerprint(&(
                "bedrock-header-override-v1",
                identity,
                &resolved.headers,
            ))
        });
        Ok(resolved)
    }

    /// Prefer bearer authentication over the AWS credential chain.
    pub fn with_bearer_token(mut self, token: String) -> Result<Self> {
        validate_bearer_token(&token)?;
        let client = self
            .client
            .get()
            .map(|client| bearer_client(client.config().to_builder(), &token));
        self.client = std::sync::Arc::new(tokio::sync::OnceCell::new_with(client));
        self.bearer = Some(token);
        self.force_sigv4 = false;
        self.prepared_identity = None;
        Ok(self)
    }
    /// Rebuild from the standard SDK configuration using a named profile, without
    /// modifying the process environment. This replaces any caller-supplied client.
    pub fn with_profile(mut self, profile: String) -> Self {
        self.profile = Some(profile);
        self.bearer = None;
        self.force_sigv4 = true;
        self.direct_http_client = None;
        self.client = std::sync::Arc::new(tokio::sync::OnceCell::new());
        self.known_config = Some(std::sync::Arc::new(tokio::sync::OnceCell::new()));
        self.prepared_identity = None;
        self
    }

    /// Rebuild from the standard SDK configuration using the credential chain,
    /// ignoring any ambient Bedrock bearer token and replacing a supplied client.
    pub fn with_credential_chain(mut self) -> Self {
        self.profile = None;
        self.force_sigv4 = true;
        self.bearer = None;
        self.direct_http_client = None;
        self.client = std::sync::Arc::new(tokio::sync::OnceCell::new());
        self.known_config = Some(std::sync::Arc::new(tokio::sync::OnceCell::new()));
        self.prepared_identity = None;
        self
    }

    async fn load_config(&self) -> aws_types::SdkConfig {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        if let Some(client) = &self.credentials_http_client {
            loader = loader.http_client(client.clone());
        }
        if let Some(profile) = &self.profile {
            // Load the effective region first, including the selected profile's region.
            // The profile provider uses it for STS when assuming a role.
            let config = loader.profile_name(profile).load().await;
            let mut provider_config = aws_config::provider_config::ProviderConfig::without_region()
                .with_region(config.region().cloned());
            if let Some(client) = &self.credentials_http_client {
                provider_config = provider_config.with_http_client(client.clone());
            }
            let credentials = aws_config::profile::ProfileFileCredentialsProvider::builder()
                .configure(&provider_config)
                .profile_name(profile)
                .build();
            config
                .to_builder()
                .credentials_provider(
                    aws_credential_types::provider::SharedCredentialsProvider::new(credentials),
                )
                .build()
        } else {
            loader.load().await
        }
    }
    /// Bind a configured model name to its ID for model-specific Converse behavior.
    pub fn with_model_name(mut self, model: &str, name: Option<&str>) -> Self {
        self.model_name = name.map(|name| (model.to_owned(), name.to_owned()));
        self.prepared_identity = None;
        self
    }
    fn model_name_for<'a>(&'a self, model: &str, reasoning: &'a ModelReasoning) -> Option<&'a str> {
        reasoning.model_name.as_deref().or_else(|| {
            self.model_name
                .as_ref()
                .filter(|(id, _)| id == model)
                .map(|(_, name)| name.as_str())
        })
    }

    fn is_claude(&self, model: &str) -> bool {
        options::is_claude(
            model,
            self.model_name_for(model, &self.model_reasoning(model)),
        )
    }
    /// Freeze an inspectable SDK configuration and its effective authentication for one request.
    pub async fn prepare_bedrock(&self) -> Result<Option<Self>> {
        Ok(self
            .prepare_bedrock_with_auth(false)
            .await?
            .map(|(model, _)| model))
    }

    async fn prepare_bedrock_with_auth(
        &self,
        collect_header_secrets: bool,
    ) -> Result<Option<(Self, Vec<String>)>> {
        use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
        if self.unsupported.is_some() || self.http_client.is_some() {
            return Ok(None);
        }
        let Some(config) = &self.known_config else {
            return Ok(None);
        };
        let config = config
            .get_or_init(|| async { self.load_config().await })
            .await;
        // A caller-supplied HTTP transport can reroute requests independently
        // of the SDK endpoint configuration.
        if config.http_client().is_some() {
            return Ok(None);
        }
        let Some(region) = config.region().map(|region| region.as_ref().to_owned()) else {
            return Ok(None);
        };
        // A caller-provided bearer resolver may change independently; explicit
        // bearer tokens and the service-specific environment token are fixed here.
        let service_value = |service: &'static str, env: &'static str, profile: &'static str| {
            let key = aws_types::service_config::ServiceConfigKey::builder()
                .service_id(service)
                .env(env)
                .profile(profile)
                .build()
                .ok()?;
            config.service_config()?.load_config(key)
        };
        let endpoint = if config.get_origin("endpoint_url").is_client_config() {
            config.endpoint_url().map(str::to_owned)
        } else {
            service_value("Bedrock Runtime", "AWS_ENDPOINT_URL", "endpoint_url")
                .or_else(|| config.endpoint_url().map(str::to_owned))
        };
        let bearer = self.bearer.clone().or_else(|| {
            if self.force_sigv4
                || (!self.environment_config && config.token_provider().is_some())
                || config
                    .get_origin("auth_scheme_preference")
                    .is_client_config()
            {
                return None;
            }
            service_value("bedrock", "AWS_BEARER_TOKEN", "")
        });
        let mut frozen = config.clone();
        let auth_identity = if let Some(token) = bearer.as_ref() {
            if token.is_empty() || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
                return Ok(None);
            }
            ("bearer", token.clone(), String::new(), None, None)
        } else {
            if !self.force_sigv4
                && ((!self.environment_config && config.token_provider().is_some())
                    || config.auth_scheme_preference().is_some()
                    || config
                        .get_origin("auth_scheme_preference")
                        .is_client_config())
            {
                return Ok(None);
            }
            let Some(provider) = config.credentials_provider() else {
                return Ok(None);
            };
            let Ok(credentials) = provider.provide_credentials().await else {
                return Ok(None);
            };
            let identity = (
                "sigv4",
                credentials.access_key_id().to_owned(),
                credentials.secret_access_key().to_owned(),
                credentials.session_token().map(str::to_owned),
                credentials.account_id().map(|id| id.as_str().to_owned()),
            );
            frozen = config
                .to_builder()
                .credentials_provider(SharedCredentialsProvider::new(credentials))
                .build();
            identity
        };
        let secrets = if collect_header_secrets {
            [
                Some(auth_identity.1.clone()),
                Some(auth_identity.2.clone()),
                auth_identity.3.clone(),
            ]
            .into_iter()
            .flatten()
            .filter(|value| !value.is_empty())
            .collect()
        } else {
            Vec::new()
        };
        let identity = pi_rs_core::protected_model_fingerprint(&(
            if self.direct_http_client.is_some() {
                "bedrock-converse-direct-v2"
            } else {
                "bedrock-converse-v2"
            },
            &region,
            &endpoint,
            config.use_fips(),
            config.use_dual_stack(),
            auth_identity,
            &self.model_name,
            &self.headers,
            (
                &self.reasoning.model_name,
                format!("{:?}", self.reasoning.level),
                &self.reasoning.mapped_effort,
                &self.reasoning.off_effort,
                self.reasoning.supports_replay,
            ),
            (
                format!("{:?}", self.thinking_budgets),
                &self.configured_thinking_budgets,
                format!("{:?}", self.thinking_display),
                self.interleaved_thinking,
            ),
            match self.cache_retention {
                CacheRetention::None => "none",
                CacheRetention::Short => "short",
                CacheRetention::Long => "long",
            },
            self.long_cache_support,
            self.force_cache,
            self.summary,
        ));
        let identity = if self.omit_reasoning_fields {
            identity.and_then(|identity| {
                pi_rs_core::protected_model_fingerprint(&("bedrock-omit-reasoning-v1", identity))
            })
        } else {
            identity
        };
        let identity = if let Some(choice) = &self.tool_choice {
            identity.and_then(|identity| {
                pi_rs_core::protected_model_fingerprint(&(
                    "bedrock-tool-choice-v1",
                    identity,
                    format!("{choice:?}"),
                ))
            })
        } else {
            identity
        };
        let identity = if self.strict_tool_support {
            identity.and_then(|id| {
                pi_rs_core::protected_model_fingerprint(&(id, "bedrock-strict-tools-v1"))
            })
        } else {
            identity
        };
        let identity = if self.temperature.is_some() || self.request_metadata.is_some() {
            identity.and_then(|id| {
                pi_rs_core::protected_model_fingerprint(&(
                    "bedrock-request-options-v1",
                    id,
                    self.temperature,
                    &self.request_metadata,
                ))
            })
        } else {
            identity
        };
        let mut builder = aws_sdk_bedrockruntime::config::Builder::from(&frozen)
            .identity_cache(aws_sdk_bedrockruntime::config::IdentityCache::no_cache());
        // Freeze the endpoint selected above instead of consulting service
        // environment settings again during dispatch.
        builder.set_endpoint_url(endpoint);
        if let Some(client) = &self.direct_http_client {
            builder.set_http_client(Some(client.clone()));
        }
        let client = if let Some(token) = bearer.as_deref() {
            bearer_client(builder, token)
        } else {
            use aws_smithy_runtime_api::client::auth::AuthSchemeId;
            Client::from_conf(
                builder
                    .auth_scheme_preference([AuthSchemeId::new("sigv4")])
                    .build(),
            )
        };
        let mut prepared = self.clone();
        prepared.client = std::sync::Arc::new(tokio::sync::OnceCell::new_with(Some(client)));
        prepared.bearer = bearer;
        prepared.known_config = None;
        prepared.prepared_identity = identity.filter(|_| self.reasoning_resolver.is_none());
        Ok(Some((prepared, secrets)))
    }

    /// Configure Pi's reasoning level and an optional model-specific effort mapping.
    pub fn with_reasoning(
        mut self,
        level: Option<&str>,
        mapped_effort: Option<&str>,
    ) -> Result<Self> {
        self.reasoning.level = level.map(ReasoningLevel::parse).transpose()?;
        self.omit_reasoning_fields = false;
        self.reasoning.mapped_effort = mapped_effort.map(str::to_owned);
        self.reasoning.off_effort = mapped_effort
            .filter(|_| self.reasoning.level == Some(ReasoningLevel::Off))
            .map(str::to_owned);
        self.prepared_identity = None;
        Ok(self)
    }
    /// Override whether this route accepts reasoning from earlier assistant messages.
    pub fn with_reasoning_replay_support(mut self, supported: Option<bool>) -> Self {
        self.reasoning.supports_replay = supported;
        self.prepared_identity = None;
        self
    }

    /// Omit Converse reasoning controls for a model declared non-reasoning.
    pub fn without_reasoning_fields(mut self) -> Self {
        self.omit_reasoning_fields = true;
        self.prepared_identity = None;
        self
    }

    /// Bind one model's explicit effort, retaining the selected host catalog
    /// entry's name, summary effort and replay policy unless overridden.
    pub fn with_model_reasoning(
        self,
        model: &str,
        name: Option<&str>,
        level: &str,
        effort: Option<&str>,
    ) -> Result<Self> {
        let mut client = self.bind_reasoning_model(model);
        if let Some(name) = name {
            client.reasoning.model_name = Some(name.to_owned());
        }
        let level = ReasoningLevel::parse(level)?;
        options::validate_explicit_reasoning(
            model,
            client.model_name_for(model, &client.reasoning),
            level,
            effort,
        )?;
        client.reasoning.level = Some(level);
        client.reasoning.mapped_effort = effort.map(str::to_owned);
        if level == ReasoningLevel::Off {
            client.reasoning.off_effort = effort.map(str::to_owned);
        }
        client.omit_reasoning_fields = false;
        client.prepared_identity = None;
        Ok(client)
    }

    /// Set the declared off effort for summaries on models with a flat effort field.
    pub fn with_reasoning_off_effort(mut self, effort: &str) -> Self {
        self.reasoning.off_effort = Some(effort.to_owned());
        self.prepared_identity = None;
        self
    }

    /// Resolve host catalog options against each request's final model ID.
    pub fn with_reasoning_resolver(
        mut self,
        resolve: impl Fn(&str) -> ModelReasoning + Send + Sync + 'static,
    ) -> Self {
        self.reasoning_resolver = Some(Arc::new(resolve));
        self.prepared_identity = None;
        self
    }

    /// Bind catalog options before preparing a request's context identity.
    pub fn bind_reasoning_model(mut self, model: &str) -> Self {
        if let Some(resolve) = self.reasoning_resolver.take() {
            self.reasoning = resolve(model);
            self.prepared_identity = None;
        }
        self
    }

    fn model_reasoning(&self, model: &str) -> Cow<'_, ModelReasoning> {
        self.reasoning_resolver.as_ref().map_or_else(
            || Cow::Borrowed(&self.reasoning),
            |resolve| Cow::Owned(resolve(model)),
        )
    }

    fn supports_reasoning_replay(&self, model: &str) -> bool {
        self.model_reasoning(model).replay_enabled(model)
    }

    /// Override per-level budgets for non-adaptive Claude thinking.
    pub fn with_thinking_budgets(mut self, budgets: ThinkingBudgets) -> Self {
        self.thinking_budgets = budgets;
        self.configured_thinking_budgets = None;
        self.prepared_identity = None;
        self
    }
    /// Set Pi's raw budget settings; only the budget used by a request is validated.
    pub fn with_thinking_budget_settings(mut self, settings: Value) -> Self {
        self.configured_thinking_budgets = Some(settings);
        self.prepared_identity = None;
        self
    }
    /// Control whether Claude returns readable reasoning text.
    pub fn with_thinking_display(mut self, display: ThinkingDisplay) -> Self {
        self.thinking_display = display;
        self.prepared_identity = None;
        self
    }
    /// Control Pi's interleaved-thinking beta for budgeted Claude requests.
    pub fn with_interleaved_thinking(mut self, enabled: bool) -> Self {
        self.interleaved_thinking = enabled;
        self.prepared_identity = None;
        self
    }
    fn has_tools(&self, request: &ModelRequest) -> bool {
        !request.tools.is_empty() && self.tool_choice != Some(ToolChoice::None)
    }

    /// Set Pi's tool-choice behavior for ConverseStream requests.
    pub fn with_tool_choice(mut self, choice: ToolChoice) -> Self {
        self.tool_choice = Some(choice);
        self.prepared_identity = None;
        self
    }
    /// Enable strict JSON Schema sampling when the selected route supports it.
    pub fn with_strict_tool_support(mut self, supported: bool) -> Self {
        self.strict_tool_support = supported;
        self.prepared_identity = None;
        self
    }

    /// Set the ConverseStream inference temperature. Omit it to use the model default.
    pub fn with_temperature(mut self, temperature: f32) -> Result<Self> {
        if !(0.0..=1.0).contains(&temperature) {
            return Err(Error::Config(
                "Bedrock temperature must be between 0 and 1".into(),
            ));
        }
        self.temperature = Some(temperature);
        self.prepared_identity = None;
        Ok(self)
    }

    /// Attach key-value labels used to filter Bedrock invocation logs.
    pub fn with_request_metadata(mut self, metadata: BTreeMap<String, String>) -> Self {
        self.request_metadata = Some(metadata);
        self.prepared_identity = None;
        self
    }

    /// Freeze the effective sampling decisions together with the AWS tool declarations.
    pub fn prepare_bound_tool_dispatch(
        &self,
        request: &ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
        context: &pi_rs_core::ToolDispatchContext,
    ) -> Result<Box<dyn pi_rs_core::PreparedToolDispatch>> {
        let supports_strict = self.strict_tool_support && self.has_tools(request);
        let client = if context.summary {
            self.clone().for_summary()
        } else {
            self.clone()
        };
        Ok(Box::new(tool_sampling::Prepared::new(
            client,
            request,
            declarations,
            context,
            supports_strict,
        )?))
    }

    async fn stream_without_retained_decisions(
        &self,
        request: &ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
        context: &pi_rs_core::ToolDispatchContext,
    ) -> Result<pi_rs_core::DetailedModelStream> {
        let prepared = self.prepare_bound_tool_dispatch(request, declarations, context)?;
        if prepared.effective_tools().iter().any(|tool| {
            matches!(
                tool.sampling,
                pi_rs_core::EffectiveToolSampling::StrictJsonSchema { .. }
            )
        }) {
            return Err(Error::Config(
                "strict tool sampling requires prepared dispatch so its effective decisions can be retained".into(),
            ));
        }
        prepared.dispatch().await
    }

    /// Set explicit cache retention. Use `None` for compaction and other one-off requests.
    pub fn with_cache_retention(mut self, retention: CacheRetention) -> Self {
        self.cache_retention = retention;
        self.prepared_identity = None;
        self
    }
    /// Override model-based one-hour cache support; `None` uses known model capabilities.
    pub fn with_long_cache_support(mut self, supported: Option<bool>) -> Self {
        self.long_cache_support = supported;
        self.prepared_identity = None;
        self
    }
    /// Prepare a one-off summary without cache checkpoints or optional thinking.
    pub fn for_summary(mut self) -> Self {
        self.cache_retention = CacheRetention::None;
        self.summary = true;
        self.prepared_identity = None;
        self
    }
    /// Enable cache checkpoints for a model whose capabilities cannot be inferred from its name.
    pub fn with_force_cache(mut self, enabled: bool) -> Self {
        self.force_cache = enabled;
        self.prepared_identity = None;
        self
    }
    /// Route requests through a caller-supplied Smithy HTTP client.
    pub fn with_http_client(
        self,
        client: aws_smithy_runtime_api::client::http::SharedHttpClient,
    ) -> Self {
        self.with_http_clients(client.clone(), client)
    }

    /// Route Runtime and SDK credential-provider traffic through separate transports.
    pub fn with_http_clients(
        mut self,
        client: aws_smithy_runtime_api::client::http::SharedHttpClient,
        credentials_client: aws_smithy_runtime_api::client::http::SharedHttpClient,
    ) -> Self {
        // Environment-backed credential providers must be rebuilt with the
        // transport as well, including any previously loaded SDK config.
        let existing = if self.environment_config {
            self.known_config = Some(std::sync::Arc::new(tokio::sync::OnceCell::new()));
            None
        } else {
            self.client.get().map(|current| {
                Client::from_conf(
                    current
                        .config()
                        .to_builder()
                        .http_client(client.clone())
                        .build(),
                )
            })
        };
        self.client = std::sync::Arc::new(tokio::sync::OnceCell::new_with(existing));
        self.direct_http_client = None;
        self.http_client = Some(client);
        self.credentials_http_client = Some(credentials_client);
        self.prepared_identity = None;
        self
    }
    /// Mark unsupported host settings so they fail explicitly when used.
    pub fn unsupported(mut self, reason: impl Into<String>) -> Self {
        self.unsupported = Some(reason.into());
        self.prepared_identity = None;
        self
    }
}
fn default_cache_retention() -> CacheRetention {
    if std::env::var("PI_CACHE_RETENTION").is_ok_and(|v| v == "long") {
        CacheRetention::Long
    } else {
        CacheRetention::Short
    }
}
#[derive(Default)]
struct ToolIds {
    mapped: BTreeMap<String, String>,
    used: BTreeSet<String>,
}
impl ToolIds {
    fn get(&mut self, original: &str) -> String {
        if let Some(id) = self.mapped.get(original) {
            return id.clone();
        }
        let base: String = original
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .take(64)
            .collect();
        let base = if base.is_empty() {
            "_".to_owned()
        } else {
            base
        };
        let mut candidate = base.clone();
        let mut suffix = 2_u64;
        while self.used.contains(&candidate) {
            let tail = format!("_{suffix}");
            candidate = format!("{}{}", &base[..base.len().min(64 - tail.len())], tail);
            suffix += 1;
        }
        self.used.insert(candidate.clone());
        self.mapped.insert(original.to_owned(), candidate.clone());
        candidate
    }
}
fn required_text(text: String) -> String {
    if text.trim().is_empty() {
        "<empty>".into()
    } else {
        text
    }
}
// Inspect at most 64 KiB of source text, redacting complete secrets before
// copying any bytes. This bounds allocations even for untrusted long errors.
fn bounded_redacted(value: &str, secrets: &[String], max_chars: usize) -> String {
    const MAX_SCAN_BYTES: usize = 64 * 1024;
    let mut output = String::new();
    let mut offset = 0;
    let mut count = 0;
    while offset < value.len() && offset < MAX_SCAN_BYTES && count < max_chars {
        let tail = &value[offset..];
        if let Some(secret) = secrets
            .iter()
            .find(|secret| !secret.is_empty() && tail.starts_with(secret.as_str()))
        {
            for c in "[REDACTED]".chars() {
                if count == max_chars {
                    break;
                }
                output.push(c);
                count += 1;
            }
            offset = offset.saturating_add(secret.len());
            continue;
        }
        let c = tail.chars().next().expect("nonempty tail");
        if offset + c.len_utf8() > MAX_SCAN_BYTES {
            break;
        }
        offset += c.len_utf8();
        if !c.is_control() {
            output.push(c);
            count += 1;
        }
    }
    output
}

fn diagnostic(
    meta: &aws_smithy_types::error::metadata::ErrorMetadata,
    fallback_id: Option<&str>,
    secrets: &[String],
) -> String {
    let redact = |value: &str| {
        let mut value = value.to_owned();
        for secret in secrets {
            if !secret.is_empty() {
                value = value.replace(secret, "[REDACTED]");
            }
        }
        value
    };
    let mut parts = vec!["Bedrock error".to_owned()];
    if let Some(code) = meta.code().filter(|s| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.#".contains(&b))
    }) {
        parts.push(code.into());
    }
    if let Some(message) = meta
        .message()
        .map(|message| bounded_redacted(message, secrets, 512))
        .filter(|s| !s.trim().is_empty())
    {
        parts.push(message);
    }
    if let Some(id) = meta.request_id().or(fallback_id).filter(|s| {
        s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    }) {
        parts.push(format!("request id: {id}"));
    }
    redact(&parts.join(": "))
}
fn validate_bearer_token(token: &str) -> Result<()> {
    if token.is_empty() || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err(Error::Config("invalid Bedrock bearer token".into()));
    }
    Ok(())
}

fn bearer_client(builder: aws_sdk_bedrockruntime::config::Builder, token: &str) -> Client {
    let config = builder
        .bearer_token(aws_sdk_bedrockruntime::config::Token::new(
            token.to_owned(),
            None,
        ))
        .auth_scheme_preference([
            aws_smithy_runtime_api::client::auth::http::HTTP_BEARER_AUTH_SCHEME_ID,
        ])
        .build();
    Client::from_conf(config)
}
fn image_block(image: pi_rs_core::ImageContent) -> Result<types::ImageBlock> {
    image.validate()?;
    let format = match image.mime_type.as_str() {
        "image/png" => types::ImageFormat::Png,
        "image/jpeg" => types::ImageFormat::Jpeg,
        "image/gif" => types::ImageFormat::Gif,
        "image/webp" => types::ImageFormat::Webp,
        _ => return Err(Error::Config("unsupported Bedrock image format".into())),
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(image.data)
        .map_err(build_error)?;
    types::ImageBlock::builder()
        .format(format)
        .source(types::ImageSource::Bytes(Blob::new(bytes)))
        .build()
        .map_err(build_error)
}
#[derive(Default)]
struct ReasoningBlock {
    text: String,
    signature: String,
    redacted: Vec<u8>,
}

const REDACTED_THINKING: &str = "[Reasoning redacted]";

fn push_replay_text(out: &mut Vec<ContentBlock>, pending_whitespace: &mut String, text: &str) {
    if text.trim().is_empty() {
        if let Some(ContentBlock::Text(previous)) = out.last_mut() {
            previous.push_str(text);
        } else {
            pending_whitespace.push_str(text);
        }
    } else {
        pending_whitespace.push_str(text);
        out.push(ContentBlock::Text(std::mem::take(pending_whitespace)));
    }
}

fn replay_blocks(
    replay: &ProviderReplay,
    model: &str,
    is_claude: bool,
    include_reasoning: bool,
    text: &str,
    calls: &[ToolCall],
    ids: &mut ToolIds,
) -> Option<Vec<ContentBlock>> {
    if !replay.supports_api(pi_rs_core::ModelApi::BedrockConverseStream)
        || replay.identity.provider != "amazon-bedrock"
        || replay.identity.model != model
    {
        return None;
    }
    let rendered: String = replay
        .blocks
        .iter()
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str())
        .collect();
    if rendered != text {
        return None;
    }
    let replay_calls: Vec<_> = replay
        .blocks
        .iter()
        .filter(|b| b["type"] == "tool_use")
        .collect();
    if replay_calls.len() != calls.len()
        || replay_calls.iter().zip(calls).any(|(b, c)| {
            b["id"] != c.id
                || b["name"] != c.name
                || b.get("raw_arguments")
                    .and_then(Value::as_str)
                    .is_some_and(|raw| !matches_journal_arguments(raw, &c.arguments))
                || history_tool_input(&c.arguments) != b["input"]
        })
    {
        return None;
    }
    let mut out: Vec<ContentBlock> = Vec::new();
    let mut pending_whitespace = String::new();
    for b in &replay.blocks {
        if b.get("_pi_context_edit_api").is_some() {
            continue;
        }
        match b["type"].as_str()? {
            "text" => push_replay_text(&mut out, &mut pending_whitespace, b["text"].as_str()?),
            "tool_use" => {
                pending_whitespace.clear();
                out.push(ContentBlock::ToolUse(
                    types::ToolUseBlock::builder()
                        .tool_use_id(ids.get(b["id"].as_str()?))
                        .name(b["name"].as_str()?)
                        .input(doc(b["input"].clone()))
                        .build()
                        .ok()?,
                ));
            }
            "reasoning" if !include_reasoning => continue,
            "reasoning" => {
                let reasoning = if let Some(encoded) = b["redacted"].as_str() {
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()?;
                    if bytes.is_empty() {
                        return None;
                    }
                    types::ReasoningContentBlock::RedactedContent(Blob::new(bytes))
                } else {
                    let text = b["text"].as_str()?;
                    let signature = b["signature"].as_str().filter(|s| !s.is_empty());
                    if text.is_empty() && (!is_claude || signature.is_none()) {
                        return None;
                    }
                    if is_claude && signature.is_none() {
                        push_replay_text(&mut out, &mut pending_whitespace, text);
                        continue;
                    }
                    let sig = if is_claude {
                        signature.map(str::to_owned)
                    } else {
                        None
                    };
                    types::ReasoningContentBlock::ReasoningText(
                        types::ReasoningTextBlock::builder()
                            .text(text)
                            .set_signature(sig)
                            .build()
                            .ok()?,
                    )
                };
                pending_whitespace.clear();
                out.push(ContentBlock::ReasoningContent(reasoning));
            }
            _ => return None,
        }
    }
    Some(out)
}
fn matches_journal_arguments(raw: &str, current: &str) -> bool {
    if raw == current {
        return true;
    }
    if serde_json::from_str::<Value>(raw).is_ok_and(|value| value.is_object()) {
        return false;
    }
    let projected = pi_rs_core::parse_tool_arguments(raw)
        .map_or_else(|_| "{}".to_owned(), |value| value.to_string());
    current == projected
}
fn history_tool_input(raw: &str) -> Value {
    pi_rs_core::parse_tool_arguments(raw).unwrap_or_else(|_| serde_json::json!({}))
}
fn doc(v: Value) -> Document {
    match v {
        Value::Null => Document::Null,
        Value::Bool(x) => Document::Bool(x),
        Value::String(x) => Document::String(x),
        Value::Number(x) => Document::Number(if let Some(n) = x.as_i64() {
            if n < 0 {
                Number::NegInt(n)
            } else {
                Number::PosInt(n as u64)
            }
        } else if let Some(n) = x.as_u64() {
            Number::PosInt(n)
        } else {
            Number::Float(x.as_f64().unwrap_or_default())
        }),
        Value::Array(xs) => Document::Array(xs.into_iter().map(doc).collect()),
        Value::Object(xs) => Document::Object(xs.into_iter().map(|(k, v)| (k, doc(v))).collect()),
    }
}
fn build_error(e: impl std::fmt::Display) -> Error {
    Error::Config(format!("invalid Bedrock request: {e}"))
}

// Pi's agent does not retry account or billing exhaustion even when a
// provider reports it through a normally retryable service exception.
// Classify the already redacted diagnostic and never echo the source text in
// the permanent-limit message.
fn permanent_bedrock_limit(value: &str, secrets: &[String]) -> bool {
    const MARKERS: &[&str] = &[
        "gousagelimiterror",
        "freeusagelimiterror",
        "monthly usage limit reached",
        "available balance",
        "insufficient_quota",
        "out of budget",
        "quota exceeded",
        "billing",
        "subscription_sharing_usage_limit_exceeded",
        "subscription_sharing_workplace_individual_usage_limit_exceeded",
    ];
    // The longest literal is well below 128 bytes. Keep a fixed-size window
    // while scanning the entire SDK message; no copy grows with its length.
    #[derive(Clone, Copy)]
    enum Code {
        None,
        Colon,
        Number(bool),
        Digits(u8),
        Lookahead,
    }
    let mut code = Code::None;
    let mut window = String::with_capacity(128);
    {
        let mut feed = |ch: char| {
            let c = ch.to_ascii_lowercase();
            code = match code {
                Code::Colon if (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}' => {
                    Code::Colon
                }
                Code::Colon if c == ':' => Code::Number(false),
                Code::Number(quoted)
                    if ((c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}') && !quoted =>
                {
                    Code::Number(false)
                }
                Code::Number(false) if c == '\"' => Code::Number(true),
                Code::Number(_) if c == '1' => Code::Digits(1),
                Code::Digits(1) if c == '3' => Code::Digits(2),
                Code::Digits(2) if c == '0' => Code::Digits(3),
                Code::Digits(3) if c == '8' => Code::Lookahead,
                Code::Lookahead if !c.is_ascii_digit() => return true,
                _ => Code::None,
            };
            window.push(if c.is_ascii() { c } else { '\0' });
            if window.len() > 128 {
                window.remove(0);
            }
            if MARKERS.iter().any(|marker| window.ends_with(marker)) {
                return true;
            }
            if window.ends_with("\"code\"") {
                code = Code::Colon;
            }
            false
        };
        let mut offset = 0;
        while offset < value.len() {
            let tail = &value[offset..];
            if let Some(secret) = secrets
                .iter()
                .find(|secret| !secret.is_empty() && tail.starts_with(secret.as_str()))
            {
                if "[REDACTED]".chars().any(&mut feed) {
                    return true;
                }
                offset += secret.len();
            } else {
                let c = tail.chars().next().expect("nonempty tail");
                offset += c.len_utf8();
                if feed(c) {
                    return true;
                }
            }
        }
    }
    // End of input satisfies the numeric negative lookahead.
    matches!(code, Code::Lookahead)
}

fn bedrock_service_error(
    message: String,
    retryable: bool,
    meta: &aws_smithy_types::error::metadata::ErrorMetadata,
    secrets: &[String],
) -> Error {
    let permanent = [meta.message(), meta.code()]
        .into_iter()
        .flatten()
        .any(|value| permanent_bedrock_limit(value, secrets));
    if retryable && permanent {
        Error::Model("Bedrock account quota or billing limit reached".into())
    } else if retryable {
        Error::RetryableModel(message)
    } else {
        Error::Model(message)
    }
}

fn request_error(
    e: aws_sdk_bedrockruntime::error::SdkError<
        aws_sdk_bedrockruntime::operation::converse_stream::ConverseStreamError,
    >,
    secrets: &[String],
) -> Error {
    if let Some(service) = e.as_service_error() {
        let message = diagnostic(service.meta(), service.request_id(), secrets);
        let retryable = service.is_throttling_exception()
            || service.is_model_timeout_exception()
            || service.is_service_unavailable_exception()
            || service.is_internal_server_exception();
        bedrock_service_error(message, retryable, service.meta(), secrets)
    } else {
        match &e {
                    aws_sdk_bedrockruntime::error::SdkError::TimeoutError(_) => Error::RetryableModel("Bedrock transport timed out".into()),
                    aws_sdk_bedrockruntime::error::SdkError::DispatchFailure(failure) if failure.is_io() || failure.is_timeout() || matches!(failure.as_other(), Some(aws_smithy_types::retry::ErrorKind::TransientError | aws_smithy_types::retry::ErrorKind::ThrottlingError | aws_smithy_types::retry::ErrorKind::ServerError)) => Error::RetryableModel("Bedrock transport failed".into()),
                    aws_sdk_bedrockruntime::error::SdkError::DispatchFailure(_) | aws_sdk_bedrockruntime::error::SdkError::ConstructionFailure(_) => Error::Config("Bedrock could not resolve AWS credentials or configure the request; check AWS_PROFILE, credentials, and region".into()),
                    _ => Error::Model("Bedrock request failed".into()),
                }
    }
}

#[async_trait::async_trait]
impl Model for Bedrock {
    // Only a prepared, inspectable SDK configuration has a stable identity.
    async fn prepare_context<'a>(
        &'a self,
        request: &ModelRequest,
    ) -> Result<Option<std::sync::Arc<dyn Model + 'a>>> {
        let client = self.clone().bind_reasoning_model(&request.model);
        let prepared = if pi_rs_core::provider_header_session_id().is_some() {
            Some(
                client
                    .prepare_header_context(&http::HeaderMap::new())
                    .await?,
            )
        } else {
            client.prepare_bedrock().await?
        };
        Ok(prepared.map(|model| std::sync::Arc::new(model) as std::sync::Arc<dyn Model + 'a>))
    }

    fn context_identity(&self) -> Option<String> {
        self.prepared_identity.clone()
    }

    fn can_reuse_measured_context(&self, request: &ModelRequest) -> bool {
        // Converse reports aggregate output usage, which can include reasoning
        // that will be absent from the next request.
        self.supports_reasoning_replay(&request.model)
    }

    fn estimate_request_tokens(&self, request: &ModelRequest) -> u64 {
        let mut base = request.clone();
        base.messages.clear();
        if self.tool_choice == Some(ToolChoice::None) {
            base.tools.clear();
        }
        request.messages.iter().fold(
            pi_rs_core::estimate_request_tokens(&base),
            |total, message| total.saturating_add(self.estimate_message_tokens(request, message)),
        )
    }

    fn estimate_message_tokens(&self, request: &ModelRequest, message: &Message) -> u64 {
        fn text_tokens(text: &str) -> u64 {
            (text.encode_utf16().count() as u64).div_ceil(4)
        }
        match message {
            Message::System { content } if content.trim().is_empty() => 0,
            Message::User { content } => text_tokens(&required_text(content.clone())),
            Message::UserWithImages { content, images }
                if images.is_empty() && content.trim().is_empty() =>
            {
                text_tokens("<empty>")
            }
            Message::Tool {
                call_id,
                content,
                is_error,
                is_structured,
            } => {
                let (text, images) =
                    if pi_rs_core::tool_content_is_structured(content, *is_structured) {
                        pi_rs_core::extract_tool_images(content.clone())
                    } else {
                        (content.clone(), Vec::new())
                    };
                let text = if !self.has_tools(request) {
                    format!(
                        "Historical tool result ({}; {}):\n{}",
                        call_id,
                        if *is_error { "error" } else { "success" },
                        text
                    )
                } else {
                    let mut text = required_text(text);
                    if *is_error && self.is_claude(&request.model) && !images.is_empty() {
                        text.push_str("Images from the tool error result:");
                    }
                    text
                };
                pi_rs_core::estimate_message_tokens(&Message::UserWithImages {
                    content: text,
                    images,
                })
            }
            Message::Assistant {
                content,
                calls,
                replay,
            } => {
                let tool_free = !self.has_tools(request);
                let mut visible = if content.trim().is_empty() {
                    String::new()
                } else {
                    content.clone()
                };
                for call in calls {
                    if tool_free {
                        visible.push_str(&format!(
                            "Historical tool call ({}; {}):\n{}",
                            call.id, call.name, call.arguments
                        ));
                    } else {
                        visible.push_str(&call.name);
                        visible.push_str(&history_tool_input(&call.arguments).to_string());
                    }
                }
                let base = text_tokens(&visible);
                let Some(replay) = replay.as_deref().filter(|_| !tool_free || calls.is_empty())
                else {
                    return base;
                };
                let claude = self.is_claude(&request.model);
                let include_reasoning = self.supports_reasoning_replay(&request.model);
                if replay_blocks(
                    replay,
                    &request.model,
                    claude,
                    include_reasoning,
                    content,
                    calls,
                    &mut ToolIds::default(),
                )
                .is_none()
                {
                    return base;
                }
                let mut ids = ToolIds::default();
                let blocks: Vec<_> = replay.blocks.iter().filter(|block| {
                    include_reasoning || block["type"] != "reasoning"
                }).map(|block| match block["type"].as_str() {
                    Some("text") => serde_json::json!({"type":"text","text":block["text"]}),
                    Some("tool_use") => serde_json::json!({"type":"tool_use","id":ids.get(block["id"].as_str().unwrap_or_default()),"name":block["name"],"input":block["input"]}),
                    Some("reasoning") if block["redacted"].is_string() => serde_json::json!({"type":"reasoning","redacted":block["redacted"]}),
                    Some("reasoning") if claude && block["signature"].as_str().is_some_and(|signature| !signature.is_empty()) => serde_json::json!({"type":"reasoning","text":block["text"],"signature":block["signature"]}),
                    Some("reasoning") => serde_json::json!({"type":"reasoning","text":block["text"]}),
                    _ => serde_json::Value::Null,
                }).collect();
                pi_rs_core::estimate_replay_tokens(&blocks).max(base)
            }
            _ => pi_rs_core::estimate_message_tokens(message),
        }
    }

    async fn prepare_tool_dispatch<'a>(
        &'a self,
        request: &ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
        context: &pi_rs_core::ToolDispatchContext,
    ) -> Result<Option<Box<dyn pi_rs_core::PreparedToolDispatch + 'a>>> {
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
        let context = pi_rs_core::ToolDispatchContext {
            request_id,
            session_id,
            external_id: external_id.into(),
            summary: false,
        };
        self.stream_without_retained_decisions(&request, declarations, &context)
            .await
    }

    async fn stream_detailed_summary_with_tool_declarations(
        &self,
        request_id: uuid::Uuid,
        session_id: uuid::Uuid,
        request: ModelRequest,
        declarations: &[pi_rs_core::ToolDeclaration],
    ) -> Result<pi_rs_core::DetailedModelStream> {
        let context = pi_rs_core::ToolDispatchContext {
            request_id,
            session_id,
            external_id: session_id.to_string(),
            summary: true,
        };
        self.stream_without_retained_decisions(&request, declarations, &context)
            .await
    }

    async fn stream_for_summary(
        &self,
        _request_id: uuid::Uuid,
        _session_id: uuid::Uuid,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        self.clone().for_summary().stream(request).await
    }
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        Ok(pi_rs_core::legacy_model_events(
            self.stream_with_tools(request, None).await?,
        ))
    }

    async fn stream_detailed_in_session_with_identity(
        &self,
        _request_id: uuid::Uuid,
        _session_id: uuid::Uuid,
        _external_id: &str,
        request: ModelRequest,
    ) -> Result<pi_rs_core::DetailedModelStream> {
        self.stream_with_tools(request, None).await
    }
}

impl Bedrock {
    async fn stream_with_tools(
        &self,
        request: ModelRequest,
        prepared_tools: Option<Vec<types::Tool>>,
    ) -> Result<pi_rs_core::DetailedModelStream> {
        let tool_call_boundaries = pi_rs_core::model_tool_call_boundaries_requested();
        if let Some(reason) = &self.unsupported {
            return Err(Error::Config(reason.clone()));
        }
        if request.max_output_tokens == 0 || request.model.contains(":prompt/") {
            return Err(Error::Config("Bedrock requires a positive max output token limit and does not support managed prompt ARNs".into()));
        }
        let tool_free = !self.has_tools(&request);
        let reasoning_options = self.model_reasoning(&request.model);
        let include_reasoning = reasoning_options.replay_enabled(&request.model);
        let model_name = self.model_name_for(&request.model, &reasoning_options);
        let is_claude = options::is_claude(&request.model, model_name);
        let checkpoint = if options::supports_cache(&request.model, model_name, self.force_cache) {
            let retention = if self.cache_retention == CacheRetention::Long
                && !self
                    .long_cache_support
                    .unwrap_or_else(|| options::supports_long_cache(&request.model, model_name))
            {
                CacheRetention::Short
            } else {
                self.cache_retention
            };
            options::cache_point(retention)?
        } else {
            None
        };
        let mut ids = ToolIds::default();
        let mut system = Vec::new();
        let mut messages: Vec<types::Message> = Vec::new();
        let mut pending_error_images = Vec::new();
        for message in request.messages {
            if !matches!(&message, Message::Tool { .. })
                && let Some(last) = messages.last_mut()
            {
                last.content.append(&mut pending_error_images);
            }
            let (role, blocks) = match message {
                Message::System { content } => {
                    if !content.trim().is_empty() {
                        system.push(types::SystemContentBlock::Text(content));
                    }
                    continue;
                }
                Message::User { content } => (
                    ConversationRole::User,
                    vec![ContentBlock::Text(required_text(content))],
                ),
                Message::UserWithImages { content, images } => {
                    let mut blocks = Vec::new();
                    if !content.trim().is_empty() {
                        blocks.push(ContentBlock::Text(content));
                    }
                    for image in images {
                        blocks.push(ContentBlock::Image(image_block(image)?));
                    }
                    if blocks.is_empty() {
                        blocks.push(ContentBlock::Text("<empty>".into()));
                    }
                    (ConversationRole::User, blocks)
                }
                Message::Assistant {
                    content,
                    calls,
                    replay,
                } => {
                    if let Some(blocks) = replay
                        .as_deref()
                        .filter(|_| !tool_free || calls.is_empty())
                        .and_then(|r| {
                            replay_blocks(
                                r,
                                &request.model,
                                is_claude,
                                include_reasoning,
                                &content,
                                &calls,
                                &mut ids,
                            )
                        })
                    {
                        (ConversationRole::Assistant, blocks)
                    } else {
                        let mut blocks = Vec::new();
                        if !content.trim().is_empty() {
                            blocks.push(ContentBlock::Text(content));
                        }
                        for call in calls {
                            if tool_free {
                                blocks.push(ContentBlock::Text(format!(
                                    "Historical tool call ({}; {}):\n{}",
                                    call.id, call.name, call.arguments
                                )));
                                continue;
                            }
                            let input = history_tool_input(&call.arguments);
                            blocks.push(ContentBlock::ToolUse(
                                types::ToolUseBlock::builder()
                                    .tool_use_id(ids.get(&call.id))
                                    .name(call.name)
                                    .input(doc(input))
                                    .build()
                                    .map_err(build_error)?,
                            ));
                        }
                        (ConversationRole::Assistant, blocks)
                    }
                }
                Message::Tool {
                    call_id,
                    content,
                    is_error,
                    is_structured,
                } => {
                    if tool_free {
                        let (content, images) =
                            if pi_rs_core::tool_content_is_structured(&content, is_structured) {
                                pi_rs_core::extract_tool_images(content)
                            } else {
                                (content, Vec::new())
                            };
                        let mut blocks = vec![ContentBlock::Text(format!(
                            "Historical tool result ({}; {}):\n{}",
                            call_id,
                            if is_error { "error" } else { "success" },
                            content
                        ))];
                        for image in images {
                            blocks.push(ContentBlock::Image(image_block(image)?));
                        }
                        (ConversationRole::User, blocks)
                    } else {
                        let (content, images) =
                            if pi_rs_core::tool_content_is_structured(&content, is_structured) {
                                pi_rs_core::extract_tool_images(content)
                            } else {
                                (content, Vec::new())
                            };
                        let mut tool = types::ToolResultBlock::builder()
                            .tool_use_id(ids.get(&call_id))
                            .content(types::ToolResultContentBlock::Text(required_text(content)))
                            .status(if is_error {
                                types::ToolResultStatus::Error
                            } else {
                                types::ToolResultStatus::Success
                            });
                        let mut trailing = Vec::new();
                        let claude_error = is_error && is_claude;
                        for image in images {
                            let image = image_block(image)?;
                            if claude_error {
                                trailing.push(ContentBlock::Image(image));
                            } else {
                                tool = tool.content(types::ToolResultContentBlock::Image(image));
                            }
                        }
                        let blocks =
                            vec![ContentBlock::ToolResult(tool.build().map_err(build_error)?)];
                        if !trailing.is_empty() {
                            pending_error_images.push(ContentBlock::Text(
                                "Images from the tool error result:".into(),
                            ));
                            pending_error_images.extend(trailing);
                        }
                        (ConversationRole::User, blocks)
                    }
                }
            };
            if blocks.is_empty() {
                continue;
            }
            if let Some(last) = messages.last_mut()
                && last.role == role
            {
                last.content.extend(blocks);
                continue;
            }
            messages.push(
                types::Message::builder()
                    .role(role)
                    .set_content(Some(blocks))
                    .build()
                    .map_err(build_error)?,
            );
        }
        if let Some(last) = messages.last_mut() {
            last.content.append(&mut pending_error_images);
        }
        if let Some(point) = &checkpoint {
            if !system.is_empty() {
                system.push(types::SystemContentBlock::CachePoint(point.clone()));
            }
            if let Some(last) = messages.last_mut()
                && last.role == ConversationRole::User
            {
                last.content.push(ContentBlock::CachePoint(point.clone()));
            }
        }
        let tool_config = if tool_free {
            None
        } else {
            let tools = if let Some(prepared) = prepared_tools {
                prepared
            } else {
                request
                    .tools
                    .iter()
                    .map(|spec| tool_sampling::wire_tool(spec, None))
                    .collect::<Result<_>>()?
            };
            let choice = match &self.tool_choice {
                Some(ToolChoice::Auto) => Some(types::ToolChoice::Auto(
                    types::AutoToolChoice::builder().build(),
                )),
                Some(ToolChoice::Any) => Some(types::ToolChoice::Any(
                    types::AnyToolChoice::builder().build(),
                )),
                Some(ToolChoice::Tool { name }) => Some(types::ToolChoice::Tool(
                    types::SpecificToolChoice::builder()
                        .name(name)
                        .build()
                        .map_err(build_error)?,
                )),
                Some(ToolChoice::None) | None => None,
            };
            Some(
                types::ToolConfiguration::builder()
                    .set_tools(Some(tools))
                    .set_tool_choice(choice)
                    .build()
                    .map_err(build_error)?,
            )
        };
        let client = self
            .client
            .get_or_init(|| async {
                {
                    let config = if let Some(known) = &self.known_config {
                        known
                            .get_or_init(|| async { self.load_config().await })
                            .await
                            .clone()
                    } else {
                        aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await
                    };
                    let config = if let Some(http_client) = self
                        .http_client
                        .as_ref()
                        .or(self.direct_http_client.as_ref())
                    {
                        config.to_builder().http_client(http_client.clone()).build()
                    } else {
                        config
                    };
                    if let Some(token) = &self.bearer {
                        bearer_client(
                            aws_sdk_bedrockruntime::config::Builder::from(&config),
                            token,
                        )
                    } else if self.force_sigv4 {
                        use aws_smithy_runtime_api::client::auth::AuthSchemeId;
                        Client::from_conf(
                            aws_sdk_bedrockruntime::config::Builder::from(&config)
                                .auth_scheme_preference([AuthSchemeId::new("sigv4")])
                                .build(),
                        )
                    } else {
                        Client::new(&config)
                    }
                }
            })
            .await;
        if client.config().region().is_none() {
            return Err(Error::Config("Bedrock requires an AWS region; set AWS_REGION or configure a region in the selected AWS profile".into()));
        }
        let (reasoning, mapped_effort) = if self.summary {
            if options::requires_thinking(&request.model, model_name)
                && !(tool_free && options::sonnet_55(&request.model, model_name))
            {
                (Some(ReasoningLevel::Low), None)
            } else {
                let off_effort = if options::uses_flat_mapped_effort(&request.model, model_name) {
                    reasoning_options.off_effort.as_deref()
                } else {
                    None
                };
                (Some(ReasoningLevel::Off), off_effort)
            }
        } else {
            (
                reasoning_options.level,
                reasoning_options.mapped_effort.as_deref(),
            )
        };
        let fields = if self.omit_reasoning_fields {
            None
        } else {
            options::reasoning_fields(
                &request.model,
                model_name,
                reasoning,
                mapped_effort,
                request.max_output_tokens,
                options::ReasoningContext {
                    region: client.config().region().map(|region| region.as_ref()),
                    tool_free,
                    budgets: &self.thinking_budgets,
                    configured_budgets: self.configured_thinking_budgets.as_ref(),
                    display: self.thinking_display,
                    interleaved: self.interleaved_thinking,
                },
            )?
        };
        if !tool_free
            && matches!(
                self.tool_choice,
                Some(ToolChoice::Any | ToolChoice::Tool { .. })
            )
            && fields
                .as_ref()
                .is_some_and(|fields| fields["thinking"]["type"] == "enabled")
        {
            return Err(Error::Config(
                "Bedrock Claude extended thinking requires automatic tool selection or no tools"
                    .into(),
            ));
        }
        let requested_model = request.model.clone();
        let mut command = client
            .converse_stream()
            .model_id(request.model)
            .set_messages(Some(messages))
            .set_system((!system.is_empty()).then_some(system))
            .set_tool_config(tool_config)
            .set_request_metadata(
                self.request_metadata
                    .as_ref()
                    .map(|metadata| metadata.clone().into_iter().collect()),
            )
            .inference_config(
                types::InferenceConfiguration::builder()
                    .max_tokens(i32::try_from(request.max_output_tokens).map_err(build_error)?)
                    .set_temperature(self.temperature)
                    .build(),
            );
        if let Some(fields) = fields {
            command = command.additional_model_request_fields(doc(fields));
        }
        let headers = self.headers.clone();
        let mut secrets: Vec<_> = self
            .headers
            .values()
            .flatten()
            .filter(|value| !value.is_empty())
            .cloned()
            .collect();
        if let Some(token) = self.bearer.as_ref().filter(|token| !token.is_empty()) {
            secrets.push(token.clone());
        }
        secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        use tracing::instrument::WithSubscriber;
        let has_secrets = !secrets.is_empty();
        let mut request = command.customize();
        let stream_capture =
            pi_rs_core::observes_provider_stream().then(stream_observer::Capture::default);
        if let Some(capture) = &stream_capture {
            request = request.interceptor(capture.clone());
        }
        let observations = if pi_rs_core::observes_provider_response() {
            let (capture, observations) = response::Capture::channel();
            request = request.interceptor(capture);
            Some(observations)
        } else {
            None
        };
        let suffix = self
            .user_agent_suffix
            .clone()
            .filter(|_| !headers.contains_key("user-agent"));
        if !headers.is_empty() || suffix.is_some() {
            request = request.interceptor(headers::RequestHeaders {
                custom: headers,
                user_agent_suffix: suffix,
            });
        }
        let request = request.send();
        let guarded_dispatch = has_secrets.then(|| {
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            tracing::Dispatch::new(headers::SigningTraceGuard(dispatch))
        });
        let send = async {
            if let Some(dispatch) = &guarded_dispatch {
                request.with_subscriber(dispatch.clone()).await
            } else {
                request.await
            }
        };
        let response = if let Some(observations) = observations {
            response::observe_while_sending(send, observations, &secrets).await
        } else {
            send.await
        };
        let mut response = response.map_err(|error| request_error(error, &secrets))?;
        let stream_observation = stream_capture.and_then(|capture| capture.finish(&secrets));
        let request_id = response.request_id().map(str::to_owned);
        Ok(Box::pin(async_stream::try_stream! {
            let mut calls: BTreeMap<i32, ToolCall> = BTreeMap::new();
            let mut usage=None; let mut stop=None; let mut cache_read=None; let mut cache_write=None; let mut cache_write_1h=None; let mut received=0usize;
            let mut open_tools = std::collections::BTreeSet::new();
            let mut text_blocks: BTreeMap<i32, String> = BTreeMap::new();
            let mut reasoning: BTreeMap<i32, ReasoningBlock> = BTreeMap::new();
            let mut stopped_blocks = BTreeSet::new();
            let mut legacy_content_positions = BTreeMap::new();
            loop {
                let receive = response.stream.recv();
                let next = if let Some(dispatch) = &guarded_dispatch {
                    receive.with_subscriber(dispatch.clone()).await
                } else {
                    receive.await
                };
                if !matches!(&next, Ok(None))
                    && let Some(observation) = &stream_observation
                {
                    observation.notify_next(&requested_model).await;
                }
                let Some(event) = next.map_err(|e| {
                if let Some(service) = e.as_service_error() {
                    let mut message=diagnostic(service.meta(), request_id.as_deref(), &secrets);
                    if service.meta().code().is_none() {
                        let code = if service.is_validation_exception() { Some("ValidationException") } else if service.is_throttling_exception() { Some("ThrottlingException") } else if service.is_service_unavailable_exception() { Some("ServiceUnavailableException") } else if service.is_internal_server_exception() { Some("InternalServerException") } else if service.is_model_stream_error_exception() { Some("ModelStreamErrorException") } else { None };
                        if let Some(code) = code { message.insert_str(0, &format!("{code}: ")); }
                    }
                    let retryable = service.is_throttling_exception() || service.is_service_unavailable_exception() || service.is_internal_server_exception() || service.is_model_stream_error_exception();
                    bedrock_service_error(message, retryable, service.meta(), &secrets)
                } else { Error::RetryableModel("Bedrock stream transport failed".into()) }
            })? else { break };
                match event {
                    ConverseStreamOutput::ContentBlockStart(event) => if let Some(ContentBlockStart::ToolUse(tool))=event.start {
                        let index=event.content_block_index;
                        if index < 0 || calls.contains_key(&index) || text_blocks.contains_key(&index) || reasoning.contains_key(&index) || stopped_blocks.contains(&index) { Err(Error::Model("invalid Bedrock tool index".into()))?; }
                        open_tools.insert(index);
                        let call=ToolCall {id:tool.tool_use_id().into(), name:tool.name().into(), arguments:String::new()};
                        let mut start = pi_rs_core::DetailedModelEvent::from(ModelEvent::ToolCallDelta(
                            ToolCallDelta { index:index as u64, id:call.id.clone(), name:call.name.clone(), arguments:String::new() },
                        ));
                        if tool_call_boundaries {
                            // These maps retain blocks in all three kinds once opened.
                            let position = calls.len() + text_blocks.len() + reasoning.len();
                            start = start.with_assistant_content_index(position as u64);
                        }
                        yield start;
                        calls.insert(index,call);
                    },
                    ConverseStreamOutput::ContentBlockDelta(event) => match event.delta {
                        Some(ContentBlockDelta::Text(text)) => {
                            let index=event.content_block_index;
                            if index < 0 || stopped_blocks.contains(&index) || reasoning.contains_key(&index) || calls.contains_key(&index) { Err(Error::Model("invalid Bedrock text block".into()))?; }
                            received=received.saturating_add(text.len());
                            if received > 4 * 1024 * 1024 { Err(Error::Model("Bedrock stream exceeds size limit".into()))?; }
                            let position = tool_call_boundaries.then(|| {
                                let position = (calls.len() + text_blocks.len() + reasoning.len()) as u64;
                                *legacy_content_positions.entry(index).or_insert(position)
                            });
                            text_blocks.entry(index).or_default().push_str(&text);
                            let delta = pi_rs_core::DetailedModelEvent::from(ModelEvent::Text(text));
                            yield if let Some(position) = position {
                                delta.with_assistant_content_index(position)
                            } else {
                                delta
                            };
                        },
                        Some(ContentBlockDelta::ReasoningContent(delta)) => {
                            let index=event.content_block_index;
                            if index < 0 || stopped_blocks.contains(&index) || text_blocks.contains_key(&index) || calls.contains_key(&index) { Err(Error::Model("invalid Bedrock reasoning block".into()))?; }
                            let position = if tool_call_boundaries {
                                let next_position = (calls.len() + text_blocks.len() + reasoning.len()) as u64;
                                let position = *legacy_content_positions.entry(index).or_insert(next_position);
                                if !reasoning.contains_key(&index) {
                                    yield pi_rs_core::DetailedModelEvent::assistant_content_start(position);
                                }
                                Some(position)
                            } else {
                                None
                            };
                            let block=reasoning.entry(index).or_default();
                            let reasoning_event = |text| {
                                let event = pi_rs_core::DetailedModelEvent::from(ModelEvent::Reasoning(text));
                                if let Some(position) = position {
                                    event.with_assistant_content_index(position)
                                } else {
                                    event
                                }
                            };
                            match delta {
                                types::ReasoningContentBlockDelta::Text(text) => { if !block.redacted.is_empty() { Err(Error::Model("mixed Bedrock reasoning block".into()))?; } received=received.saturating_add(text.len()); block.text.push_str(&text); yield reasoning_event(text); },
                                types::ReasoningContentBlockDelta::Signature(signature) => { if !block.redacted.is_empty() { Err(Error::Model("mixed Bedrock reasoning block".into()))?; } received=received.saturating_add(signature.len()); block.signature.push_str(&signature); },
                                types::ReasoningContentBlockDelta::RedactedContent(blob) => { if !block.text.is_empty() || !block.signature.is_empty() { Err(Error::Model("mixed Bedrock reasoning block".into()))?; } received=received.saturating_add(blob.as_ref().len()); if block.redacted.is_empty() && !blob.as_ref().is_empty() { yield reasoning_event(REDACTED_THINKING.into()); } block.redacted.extend_from_slice(blob.as_ref()); },
                                _ => Err(Error::Model("unsupported Bedrock reasoning delta".into()))?,
                            }
                            if received > 4 * 1024 * 1024 { Err(Error::Model("Bedrock stream exceeds size limit".into()))?; }
                        },
                        Some(ContentBlockDelta::ToolUse(delta)) => { let index=event.content_block_index; if !open_tools.contains(&index) { Err(Error::Model("Bedrock tool delta without open block".into()))?; } received=received.saturating_add(delta.input().len()); if received > 4 * 1024 * 1024 { Err(Error::Model("Bedrock stream exceeds size limit".into()))?; } let call=calls.get_mut(&index).ok_or_else(|| Error::Model("Bedrock tool delta without start".into()))?; call.arguments.push_str(delta.input()); yield (ModelEvent::ToolCallDelta(ToolCallDelta {index:index as u64,id:String::new(),name:String::new(),arguments:delta.input().into()})).into(); },
                        _ => Err(Error::Model("unsupported Bedrock content delta".into()))?,
                    },
                    ConverseStreamOutput::MessageStop(event) => { let reason=event.stop_reason().as_str().to_owned(); if !matches!(reason.as_str(),"end_turn"|"stop_sequence"|"tool_use"|"max_tokens"|"model_context_window_exceeded") { Err(Error::Model(format!("Bedrock stopped with: {reason}")))?; } stop=Some(reason); },
                    ConverseStreamOutput::Metadata(event) => if let Some(u)=event.usage {
                        cache_read=u.cache_read_input_tokens().map(|n| n.max(0) as u64); cache_write=u.cache_write_input_tokens().map(|n| n.max(0) as u64);
                        cache_write_1h = u.cache_details.as_ref().map(|details| details.iter().filter(|d| d.ttl().as_str()=="1h").fold(0u64, |sum,d|sum.saturating_add(d.input_tokens().max(0) as u64)));
                        usage=Some(Usage {input_tokens:(u.input_tokens().max(0) as u64).saturating_add(cache_read.unwrap_or(0)).saturating_add(cache_write.unwrap_or(0)),output_tokens:u.output_tokens().max(0) as u64});
                    },
                    ConverseStreamOutput::ContentBlockStop(event) => {
                        let index = event.content_block_index;
                        if open_tools.remove(&index) && tool_call_boundaries {
                            let call = calls.get(&index).expect("open tool block has a call");
                            yield pi_rs_core::DetailedModelEvent::tool_call_end(index as u64, call.clone());
                        }
                        stopped_blocks.insert(index);
                    },
                    ConverseStreamOutput::MessageStart(_) => {},
                    _ => Err(Error::Model("unsupported Bedrock stream event".into()))?,
                }
            }
            let reason=stop.ok_or_else(|| Error::RetryableModel("Bedrock stream ended before messageStop".into()))?;
            // The agent answers calls cut off by the output limit without running them.
            let truncated = matches!(reason.as_str(), "max_tokens" | "model_context_window_exceeded");
            if (!truncated && (!open_tools.is_empty() || (!calls.is_empty() && reason != "tool_use"))) || (calls.is_empty() && reason == "tool_use") { Err(Error::Model("incomplete Bedrock tool response".into()))?; }
            if reasoning.keys().any(|i| !stopped_blocks.contains(i)) { Err(Error::Model("incomplete Bedrock reasoning block".into()))?; }
            let reasoning_text: String = reasoning.values().map(|b| if b.redacted.is_empty() { b.text.as_str() } else { REDACTED_THINKING }).collect();
            let mut ordered = BTreeMap::new();
            for (i,text) in text_blocks { ordered.insert(i, serde_json::json!({"type":"text", "text":text})); }
            for (i,call) in &calls { let input=history_tool_input(&call.arguments); ordered.insert(*i, serde_json::json!({"type":"tool_use", "id":call.id,"name":call.name,"input":input,"raw_arguments":call.arguments})); }
            for (i,block) in &reasoning {
                let value=if block.redacted.is_empty() { serde_json::json!({"type":"reasoning", "text":block.text, "signature":block.signature}) } else { serde_json::json!({"type":"reasoning", "redacted":base64::engine::general_purpose::STANDARD.encode(&block.redacted)}) };
                ordered.insert(*i,value);
            }
            let replay=(!reasoning.is_empty() && !truncated).then(|| Box::new(ProviderReplay { identity:ResolvedModelIdentity {provider:"amazon-bedrock".into(),model:requested_model.clone()},blocks:ordered.into_values().collect() }));
            let finish_reason = match reason.as_str() { "end_turn" | "stop_sequence" => "stop", "tool_use" => "tool_calls", "max_tokens" | "model_context_window_exceeded" => "length", _ => unreachable!() };
            yield (ModelEvent::Metadata(ModelMetadata {finish_reason:Some(finish_reason.into()), cached_input_tokens:cache_read, cache_creation_input_tokens:cache_write, cache_write_1h_tokens:cache_write_1h, provider_api:Some(pi_rs_core::ModelApi::BedrockConverseStream), replay_identity:Some(ResolvedModelIdentity { provider:"amazon-bedrock".into(), model:requested_model }), reasoning:(!reasoning_text.is_empty()).then_some(reasoning_text), replay, ..Default::default()})).into();
            yield (ModelEvent::Complete { calls:calls.into_values().collect(), usage }).into();
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quota_classification_keeps_transient_and_secret_safe() {
        use aws_smithy_types::error::metadata::ErrorMetadata;
        for message in [
            "Insufficient_Quota",
            "Monthly usage limit reached",
            "Billing issue",
            r#"{"code":"1308"}"#,
        ] {
            let meta = ErrorMetadata::builder().message(message).build();
            assert!(
                matches!(bedrock_service_error(message.into(), true, &meta, &[]), Error::Model(text) if text == "Bedrock account quota or billing limit reached")
            );
        }
        for message in ["rate limit reached", r#"{"code":13080}"#] {
            let meta = ErrorMetadata::builder().message(message).build();
            assert!(matches!(
                bedrock_service_error(message.into(), true, &meta, &[]),
                Error::RetryableModel(_)
            ));
        }
        let metadata = ErrorMetadata::builder()
            .message("quota exceeded secret-token")
            .build();
        let redacted = diagnostic(&metadata, None, &["secret-token".into()]);
        let error = bedrock_service_error(redacted, true, &metadata, &["secret-token".into()]);
        assert!(!error.to_string().contains("secret-token"));
        let meta = ErrorMetadata::builder()
            .message("temporary throttling")
            .build();
        let diagnostic = diagnostic(&meta, Some("billing-123"), &[]);
        assert!(matches!(
            bedrock_service_error(diagnostic, true, &meta, &[]),
            Error::RetryableModel(_)
        ));
        assert!(matches!(
            bedrock_service_error("validation failed".into(), false, &meta, &[]),
            Error::Model(_)
        ));
    }

    #[test]
    fn quota_scan_is_bounded_and_masks_secrets_before_classification() {
        use aws_smithy_types::error::metadata::ErrorMetadata;
        let secrets = vec!["billing-secret".to_owned()];
        for (message, permanent) in [
            (format!("{} quota exceeded", "x".repeat(520)), true),
            (format!("{} quota exceeded", "x".repeat(64 * 1024)), true),
            (
                format!("{}\"code\":13089", "x".repeat(64 * 1024 - 11)),
                false,
            ),
            ("temporary billing-secret".to_owned(), false),
            (
                format!("{}billing-secret", "x".repeat(64 * 1024 - 3)),
                false,
            ),
        ] {
            let meta = ErrorMetadata::builder().message(message).build();
            let display = diagnostic(&meta, Some("billing-123"), &secrets);
            let error = bedrock_service_error(display, true, &meta, &secrets);
            assert_eq!(matches!(error, Error::Model(_)), permanent);
            assert!(!error.to_string().contains("billing-secret"));
        }
    }

    #[test]
    fn omitted_thinking_replays_empty_text_with_signature() {
        let replay = ProviderReplay {
            identity: ResolvedModelIdentity {
                provider: "amazon-bedrock".into(),
                model: "anthropic.claude-opus-4-8".into(),
            },
            blocks: vec![
                serde_json::json!({"type":"reasoning", "text":"", "signature":"signed"}),
                serde_json::json!({"type":"text", "text":"answer"}),
            ],
        };
        let blocks = replay_blocks(
            &replay,
            "anthropic.claude-opus-4-8",
            true,
            true,
            "answer",
            &[],
            &mut ToolIds::default(),
        )
        .unwrap();
        assert!(
            matches!(&blocks[0], ContentBlock::ReasoningContent(types::ReasoningContentBlock::ReasoningText(block)) if block.text() == "" && block.signature() == Some("signed"))
        );
        assert!(matches!(&blocks[1], ContentBlock::Text(text) if text == "answer"));
    }
    #[tokio::test]
    async fn prepared_identity_changes_with_effective_custom_headers() {
        let config = aws_types::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_types::region::Region::new("us-east-1"))
            .endpoint_url("https://example.invalid")
            .credentials_provider(
                aws_credential_types::provider::SharedCredentialsProvider::new(
                    aws_credential_types::Credentials::new("access", "secret", None, None, "test"),
                ),
            )
            .build();
        let identity = |value: &'static str, reserved: &'static str| {
            let config = config.clone();
            async move {
                let mut headers = http::HeaderMap::new();
                headers.insert("x-context", http::HeaderValue::from_static(value));
                headers.insert("authorization", http::HeaderValue::from_static(reserved));
                Bedrock::from_sdk_config(config)
                    .with_headers(headers)
                    .unwrap()
                    .prepare_bedrock()
                    .await
                    .unwrap()
                    .unwrap()
                    .context_identity()
                    .unwrap()
            }
        };
        let a = identity("private-a", "ignored-a").await;
        let same = identity("private-a", "ignored-b").await;
        let b = identity("private-b", "ignored-a").await;
        assert_eq!(a, same);
        assert_ne!(a, b);
        let mut repeated = http::HeaderMap::new();
        repeated.append("x-context", http::HeaderValue::from_static("private-a"));
        repeated.append("x-context", http::HeaderValue::from_static("private-b"));
        let repeated_identity = Bedrock::from_sdk_config(config)
            .with_headers(repeated)
            .unwrap()
            .prepare_bedrock()
            .await
            .unwrap()
            .unwrap()
            .context_identity()
            .unwrap();
        assert_ne!(a, repeated_identity);
        assert!(!a.contains("private-a"));
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn selected_profile_wins_over_ambient_keys_without_mutating_environment() {
        use aws_credential_types::provider::ProvideCredentials;
        if std::env::var_os("PI_RS_PROFILE_TEST_CHILD").is_some() {
            let before = std::env::var("AWS_PROFILE").unwrap();
            let model = Bedrock::from_env().with_profile("selected".into());
            let config = model.load_config().await;
            let credentials = config
                .credentials_provider()
                .unwrap()
                .provide_credentials()
                .await
                .unwrap();
            assert_eq!(credentials.access_key_id(), "SELECTEDKEY");
            assert_eq!(config.region().unwrap().as_ref(), "us-west-2");

            // The last selection must win in either order, even after a
            // previously selected profile has populated its SDK config.
            let _ = model.prepare_bedrock().await.unwrap();
            let chain = model.with_credential_chain();
            let chain_config = chain.load_config().await;
            assert_eq!(chain_config.region().unwrap().as_ref(), "ap-southeast-1");
            let credentials = chain_config
                .credentials_provider()
                .unwrap()
                .provide_credentials()
                .await
                .unwrap();
            assert_eq!(credentials.access_key_id(), "AMBIENTKEY");
            let prepared = chain.prepare_bedrock().await.unwrap().unwrap();
            let fresh = Bedrock::from_env()
                .with_credential_chain()
                .prepare_bedrock()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(prepared.context_identity(), fresh.context_identity());
            assert!(prepared.context_identity().is_some());
            let mut custom = http::HeaderMap::new();
            custom.append("x-profile-route", http::HeaderValue::from_static("first"));
            custom.append("x-profile-route", http::HeaderValue::from_static("second"));
            let profile = chain
                .with_headers(custom)
                .unwrap()
                .with_profile("selected".into());
            let prepared = profile.prepare_bedrock().await.unwrap().unwrap();
            assert_eq!(prepared.headers["x-profile-route"], ["first", "second"]);
            let credentials = profile
                .load_config()
                .await
                .credentials_provider()
                .unwrap()
                .provide_credentials()
                .await
                .unwrap();
            assert_eq!(credentials.access_key_id(), "SELECTEDKEY");
            assert_eq!(std::env::var("AWS_PROFILE").unwrap(), before);
            assert_eq!(std::env::var("AWS_ACCESS_KEY_ID").unwrap(), "AMBIENTKEY");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let credentials = dir.path().join("credentials");
        let config = dir.path().join("config");
        std::fs::write(
            &credentials,
            "[selected]\naws_access_key_id=SELECTEDKEY\naws_secret_access_key=SELECTEDSECRET\n",
        )
        .unwrap();
        std::fs::write(
            &config,
            "[profile selected]\nregion=us-west-2\n[profile ambient]\nregion=ap-southeast-1\n",
        )
        .unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::selected_profile_wins_over_ambient_keys_without_mutating_environment",
            ])
            .env("PI_RS_PROFILE_TEST_CHILD", "1")
            .env("AWS_PROFILE", "ambient")
            .env("AWS_ACCESS_KEY_ID", "AMBIENTKEY")
            .env("AWS_SECRET_ACCESS_KEY", "AMBIENTSECRET")
            .env("AWS_SHARED_CREDENTIALS_FILE", credentials)
            .env("AWS_CONFIG_FILE", config)
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env_remove("AWS_REGION")
            .env_remove("AWS_DEFAULT_REGION")
            .env_remove("AWS_BEARER_TOKEN_BEDROCK")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(any(unix, windows))]
    fn configure_sts_fixture_socket(
        socket: &std::net::TcpStream,
        timeout: std::time::Duration,
    ) -> std::io::Result<()> {
        // Accepted sockets may inherit the listener's nonblocking mode on macOS.
        socket.set_nonblocking(false)?;
        socket.set_read_timeout(Some(timeout))?;
        socket.set_write_timeout(Some(timeout))
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn sts_fixture_socket_waits_for_data_with_a_timeout() {
        use std::io::{Read, Write};
        use std::time::{Duration, Instant};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_nonblocking(true).unwrap();
        let timeout = Duration::from_millis(200);
        configure_sts_fixture_socket(&socket, timeout).unwrap();

        // Keep the connected client idle. Verify that the empty read waits
        // instead of immediately returning WouldBlock on an inherited mode.
        let mut byte = [0];
        let started = Instant::now();
        let error = socket.read(&mut byte).unwrap_err();
        assert!(matches!(
            error.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ));
        assert!(started.elapsed() >= timeout / 2);

        // Queue the byte before reading so no writer thread has to be
        // scheduled inside the socket timeout.
        client.write_all(b"x").unwrap();
        socket.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"x");
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn selected_assume_role_profile_uses_its_region_for_sts() {
        use aws_credential_types::provider::ProvideCredentials;
        if std::env::var_os("PI_RS_ASSUME_ROLE_TEST_CHILD").is_some() {
            let config = Bedrock::from_env()
                .with_profile("selected".into())
                .load_config()
                .await;
            assert_eq!(config.region().unwrap().as_ref(), "us-west-2");
            let credentials = config
                .credentials_provider()
                .unwrap()
                .provide_credentials()
                .await
                .unwrap();
            assert_eq!(credentials.access_key_id(), "ASSUMEDKEY");
            assert_eq!(std::env::var("AWS_PROFILE").unwrap(), "ambient");
            return;
        }
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        let credentials = dir.path().join("credentials");
        let config = dir.path().join("config");
        std::fs::write(
            &credentials,
            "[source]\naws_access_key_id=SOURCEKEY\naws_secret_access_key=SOURCESECRET\n",
        )
        .unwrap();
        std::fs::write(&config, "[profile selected]\nregion=us-west-2\nrole_arn=arn:aws:iam::123456789012:role/test\nsource_profile=source\n").unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::selected_assume_role_profile_uses_its_region_for_sts",
            ])
            .env("PI_RS_ASSUME_ROLE_TEST_CHILD", "1")
            .env("AWS_PROFILE", "ambient")
            .env("AWS_ACCESS_KEY_ID", "AMBIENTKEY")
            .env("AWS_SECRET_ACCESS_KEY", "AMBIENTSECRET")
            .env("AWS_SHARED_CREDENTIALS_FILE", credentials)
            .env("AWS_CONFIG_FILE", config)
            .env("AWS_ENDPOINT_URL_STS", endpoint)
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env_remove("AWS_REGION")
            .env_remove("AWS_DEFAULT_REGION")
            .env_remove("AWS_ENDPOINT_URL")
            .env_remove("AWS_BEARER_TOKEN_BEDROCK")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline || child.try_wait().unwrap().is_some()
                    {
                        let _ = child.kill();
                        let output = child.wait_with_output().unwrap();
                        panic!(
                            "STS was not called: {} {}",
                            String::from_utf8_lossy(&output.stdout),
                            String::from_utf8_lossy(&output.stderr)
                        );
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => panic!("STS listener: {e}"),
            }
        };
        configure_sts_fixture_socket(&socket, std::time::Duration::from_secs(5)).unwrap();
        let mut data = Vec::new();
        let mut buffer = [0; 4096];
        let (header_end, length) = loop {
            let n = socket.read(&mut buffer).unwrap();
            assert!(n > 0);
            data.extend_from_slice(&buffer[..n]);
            if let Some(pos) = data.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&data[..pos]);
                let len = headers
                    .lines()
                    .find_map(|line| {
                        line.split_once(':')
                            .filter(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                            .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                break (pos + 4, len);
            }
        };
        while data.len() < header_end + length {
            let n = socket.read(&mut buffer).unwrap();
            assert!(n > 0);
            data.extend_from_slice(&buffer[..n]);
        }
        let request = String::from_utf8_lossy(&data);
        assert!(
            request.contains("Credential=SOURCEKEY/")
                && request.contains("/us-west-2/sts/aws4_request"),
            "{request}"
        );
        assert!(request.contains("Action=AssumeRole"));
        let body = "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><AssumeRoleResult><Credentials><AccessKeyId>ASSUMEDKEY</AccessKeyId><SecretAccessKey>ASSUMEDSECRET</SecretAccessKey><SessionToken>SESSION</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult><ResponseMetadata><RequestId>fixture</RequestId></ResponseMetadata></AssumeRoleResponse>";
        write!(socket, "HTTP/1.1 200 OK\r\ncontent-type: text/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}", body.len(), body).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn environment_auth_produces_a_prepared_identity() {
        if std::env::var_os("PI_RS_BEDROCK_AUTH_CHILD").is_some() {
            let prepared = Bedrock::from_env()
                .prepare_bedrock()
                .await
                .unwrap()
                .unwrap();
            assert!(prepared.context_identity().is_some());
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        for bearer in [false, true] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "tests::environment_auth_produces_a_prepared_identity",
                ])
                .env("PI_RS_BEDROCK_AUTH_CHILD", "1")
                .env("PI_RS_HOME", dir.path())
                .env("AWS_REGION", "us-east-1")
                .env("AWS_DEFAULT_REGION", "us-east-1")
                .env("AWS_ACCESS_KEY_ID", "fixture-access")
                .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
                .env("AWS_EC2_METADATA_DISABLED", "true")
                .env("AWS_CONFIG_FILE", dir.path().join("missing-config"))
                .env(
                    "AWS_SHARED_CREDENTIALS_FILE",
                    dir.path().join("missing-credentials"),
                )
                .env_remove("AWS_PROFILE")
                .env_remove("AWS_SESSION_TOKEN")
                .env_remove("AWS_ENDPOINT_URL")
                .env_remove("AWS_ENDPOINT_URL_BEDROCK_RUNTIME");
            if bearer {
                command.env("AWS_BEARER_TOKEN_BEDROCK", "fixture-bearer");
            } else {
                command.env_remove("AWS_BEARER_TOKEN_BEDROCK");
            }
            let result = command.output().unwrap();
            assert!(
                result.status.success(),
                "child failed: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
        }
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn inspectable_sdk_config_produces_route_and_auth_bound_identity() {
        use aws_credential_types::provider::SharedCredentialsProvider;
        let make = |region: &str, endpoint: &str, access: &str, secret: &str| {
            let credentials =
                aws_credential_types::Credentials::new(access, secret, None, None, "fixture");
            aws_types::SdkConfig::builder()
                .behavior_version(aws_config::BehaviorVersion::latest())
                .region(aws_types::region::Region::new(region.to_owned()))
                .endpoint_url(endpoint)
                .credentials_provider(SharedCredentialsProvider::new(credentials))
                .build()
        };
        let prepare = |config| async move {
            Bedrock::from_sdk_config(config)
                .prepare_bedrock()
                .await
                .unwrap()
                .unwrap()
                .context_identity()
                .unwrap()
        };
        let first = prepare(make("us-east-1", "https://one.example", "access", "secret")).await;
        let same = prepare(make("us-east-1", "https://one.example", "access", "secret")).await;
        let region = prepare(make("us-west-2", "https://one.example", "access", "secret")).await;
        let endpoint = prepare(make("us-east-1", "https://two.example", "access", "secret")).await;
        let credential = prepare(make("us-east-1", "https://one.example", "other", "secret")).await;
        assert_eq!(first, same);
        assert_ne!(first, region);
        assert_ne!(first, endpoint);
        assert_ne!(first, credential);
        assert!(!first.contains("secret"));
        let config = make("us-east-1", "https://one.example", "access", "secret");
        let bearer = Bedrock::from_sdk_config(config.clone())
            .with_bearer_token("token-a".into())
            .unwrap()
            .prepare_bedrock()
            .await
            .unwrap()
            .unwrap();
        let same_bearer = Bedrock::from_sdk_config(config.clone())
            .with_bearer_token("token-a".into())
            .unwrap()
            .prepare_bedrock()
            .await
            .unwrap()
            .unwrap();
        let other_bearer = Bedrock::from_sdk_config(config)
            .with_bearer_token("token-b".into())
            .unwrap()
            .prepare_bedrock()
            .await
            .unwrap()
            .unwrap();
        assert!(bearer.context_identity().is_some());
        assert_eq!(bearer.context_identity(), same_bearer.context_identity());
        assert_ne!(bearer.context_identity(), other_bearer.context_identity());
        assert_ne!(Some(first), bearer.context_identity());
        let token_provider = aws_credential_types::provider::token::SharedTokenProvider::new(
            aws_credential_types::Token::new("unresolved-token", None),
        );
        let config = make("us-east-1", "https://one.example", "access", "secret")
            .to_builder()
            .token_provider(token_provider)
            .build();
        let mut untrusted = Bedrock::from_sdk_config(config);
        assert!(untrusted.prepare_bedrock().await.unwrap().is_none());
        // The default environment loader always installs an SSO token provider;
        // SDK default auth still selects SigV4 first when credentials exist.
        untrusted.environment_config = true;
        assert!(
            untrusted
                .prepare_bedrock()
                .await
                .unwrap()
                .unwrap()
                .context_identity()
                .is_some()
        );
        let opaque = Bedrock::new(Client::from_conf(
            aws_sdk_bedrockruntime::Config::builder()
                .behavior_version_latest()
                .region(aws_types::region::Region::new("us-east-1"))
                .build(),
        ))
        .with_bearer_token("token-a".into())
        .unwrap();
        assert!(opaque.prepare_bedrock().await.unwrap().is_none());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn implicit_kimi_replay_uses_a_new_prepared_identity() {
        let region = "us-east-1";
        let endpoint = "http://127.0.0.1:1";
        let model = "global.moonshotai.kimi-k3";
        let config = aws_types::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_types::region::Region::new(region))
            .endpoint_url(endpoint)
            .build();
        let legacy = pi_rs_core::protected_model_fingerprint(&(
            "bedrock-converse-v1",
            region,
            Some(endpoint),
            config.use_fips(),
            config.use_dual_stack(),
            ("bearer", "fixture", "", None::<String>, None::<String>),
            Some((model, "Kimi K3")),
            BTreeMap::<String, Vec<String>>::new(),
            "None",
            None::<String>,
            (
                format!("{:?}", ThinkingBudgets::default()),
                None::<Value>,
                "Summarized",
                true,
            ),
            "short",
            None::<bool>,
            false,
            false,
        ))
        .unwrap();
        let client = Bedrock::from_sdk_config(config)
            .with_bearer_token("fixture".into())
            .unwrap()
            .with_model_name(model, Some("Kimi K3"))
            .with_cache_retention(CacheRetention::Short)
            .with_force_cache(false);
        let request = ModelRequest {
            model: model.into(),
            messages: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: 128,
        };

        let prepared = client.prepare_context(&request).await.unwrap().unwrap();
        assert_ne!(prepared.context_identity().unwrap(), legacy);
        assert!(!prepared.can_reuse_measured_context(&request));
        let override_client = client.clone().with_reasoning_replay_support(Some(true));
        let with_replay = override_client
            .prepare_context(&request)
            .await
            .unwrap()
            .unwrap();
        assert!(with_replay.can_reuse_measured_context(&request));
        assert_ne!(prepared.context_identity(), with_replay.context_identity());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn reasoning_and_cache_options_are_bound_to_prepared_identity() {
        use aws_credential_types::provider::SharedCredentialsProvider;
        let credentials =
            aws_credential_types::Credentials::new("access", "secret", None, None, "fixture");
        let config = aws_types::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_types::region::Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(credentials))
            .build();
        let base = Bedrock::from_sdk_config(config)
            .with_cache_retention(CacheRetention::Short)
            .with_force_cache(false);
        let expected = base
            .prepare_bedrock()
            .await
            .unwrap()
            .unwrap()
            .context_identity()
            .unwrap();
        let options = [
            base.clone().with_reasoning(Some("high"), None).unwrap(),
            base.clone().with_reasoning(None, Some("high")).unwrap(),
            base.clone().with_thinking_budgets(ThinkingBudgets {
                low: Some(1500),
                ..Default::default()
            }),
            base.clone()
                .with_thinking_budget_settings(serde_json::json!({"low": 1500})),
            base.clone().with_thinking_display(ThinkingDisplay::Omitted),
            base.clone().with_interleaved_thinking(false),
            base.clone().with_tool_choice(ToolChoice::Any),
            base.clone().with_temperature(0.0).unwrap(),
            base.clone()
                .with_request_metadata(BTreeMap::from([("team".into(), "fixture".into())])),
            base.clone().with_cache_retention(CacheRetention::None),
            base.clone().with_long_cache_support(Some(false)),
            base.clone().with_force_cache(true),
            base.clone().for_summary(),
        ];
        for option in options {
            let prepared = option.prepare_bedrock().await.unwrap().unwrap();
            assert_ne!(prepared.context_identity().unwrap(), expected);
            assert!(
                prepared
                    .with_cache_retention(CacheRetention::Long)
                    .context_identity()
                    .is_none()
            );
        }
    }

    #[test]
    fn temperature_rejects_invalid_aws_values() {
        for temperature in [f32::NAN, f32::INFINITY, -0.1, 1.1] {
            assert!(matches!(
                Bedrock::from_env().with_temperature(temperature),
                Err(Error::Config(_))
            ));
        }
    }

    #[test]
    fn capacity_estimate_matches_multimodal_tool_and_reasoning_replay() {
        let model = Bedrock::from_env();
        assert!(model.context_identity().is_none());
        let mut request = ModelRequest {
            model: "anthropic.claude-test".into(),
            messages: vec![],
            tools: vec![],
            max_output_tokens: 1,
        };
        let tool = |size, is_error| {
            Message::Tool { call_id: "id".into(), content: serde_json::json!({"data":{"content":[{"type":"image","mimeType":"image/png","data":"A".repeat(size)}]}}).to_string(), is_error, is_structured: Some(true) }
        };
        assert_eq!(
            model.estimate_message_tokens(&request, &tool(4, false)),
            model.estimate_message_tokens(&request, &tool(20000, false))
        );
        request.tools.push(pi_rs_core::ToolSpec {
            name: "lookup".into(),
            description: "".into(),
            parameters: serde_json::json!({}),
        });
        let normal = model.estimate_message_tokens(&request, &tool(4, false));
        assert_eq!(
            normal,
            model.estimate_message_tokens(&request, &tool(20000, false))
        );
        assert!(model.estimate_message_tokens(&request, &tool(4, true)) > normal);
        let mut plain = tool(20000, false);
        if let Message::Tool { is_structured, .. } = &mut plain {
            *is_structured = Some(false);
        }
        assert!(model.estimate_message_tokens(&request, &plain) > 4000);
        let user_image = Message::UserWithImages {
            content: "look".into(),
            images: vec![pi_rs_core::ImageContent {
                mime_type: "image/png".into(),
                data: "A".repeat(20000),
            }],
        };
        assert_eq!(model.estimate_message_tokens(&request, &user_image), 1201);
        let replay = ProviderReplay {
            identity: ResolvedModelIdentity {
                provider: "amazon-bedrock".into(),
                model: request.model.clone(),
            },
            blocks: vec![
                serde_json::json!({"type":"reasoning","text":"x".repeat(8000),"signature":"sig"}),
                serde_json::json!({"type":"text","text":"ok"}),
            ],
        };
        let assistant = Message::Assistant {
            content: "ok".into(),
            calls: vec![],
            replay: Some(Box::new(replay)),
        };
        let replay_cost = model.estimate_message_tokens(&request, &assistant);
        assert!(replay_cost > 1900);
        // Reasoning and cache settings add request controls/checkpoints, not
        // additional replay text or base64-sized image content.
        request.messages = vec![user_image.clone(), assistant.clone(), tool(20000, false)];
        let estimate = model.estimate_request_tokens(&request);
        for configured in [
            model.clone().with_reasoning(Some("high"), None).unwrap(),
            model.clone().with_cache_retention(CacheRetention::Long),
            model.clone().with_force_cache(true),
        ] {
            assert_eq!(configured.estimate_request_tokens(&request), estimate);
            assert_eq!(
                configured.estimate_message_tokens(&request, &assistant),
                replay_cost
            );
        }
        let mut with_unused_metadata = assistant.clone();
        if let Message::Assistant {
            replay: Some(replay),
            ..
        } = &mut with_unused_metadata
        {
            replay.blocks[0]["ignored"] = serde_json::json!("x".repeat(30000));
        }
        assert_eq!(
            model.estimate_message_tokens(&request, &with_unused_metadata),
            replay_cost
        );
        let mut changed = assistant.clone();
        if let Message::Assistant {
            replay: Some(replay),
            ..
        } = &mut changed
        {
            replay.identity.model = "other".into();
        }
        assert_eq!(model.estimate_message_tokens(&request, &changed), 1);
        let call = ToolCall {
            id: "id".into(),
            name: "lookup".into(),
            arguments: "{\"x\":1}".into(),
        };
        let mut with_call = assistant.clone();
        if let Message::Assistant {
            calls,
            replay: Some(replay),
            ..
        } = &mut with_call
        {
            calls.push(call);
            replay.blocks.push(
                serde_json::json!({"type":"tool_use","id":"id","name":"lookup","input":{"x":1}}),
            );
        }
        assert!(model.estimate_message_tokens(&request, &with_call) > 1900);
        request.tools.clear();
        assert!(model.estimate_message_tokens(&request, &with_call) < 100);
    }

    #[test]
    fn edited_replay_omits_blank_text_without_losing_signed_reasoning() {
        let replay = ProviderReplay {
            identity: ResolvedModelIdentity {
                provider: "amazon-bedrock".into(),
                model: "anthropic.claude-test".into(),
            },
            blocks: vec![
                serde_json::json!({"type":"text","text":""}),
                serde_json::json!({"type":"text","text":"first"}),
                serde_json::json!({"type":"text","text":" \n"}),
                serde_json::json!({"type":"text","text":"second"}),
                serde_json::json!({"type":"reasoning","text":"private","signature":"sig"}),
                serde_json::json!({"type":"text","text":"   "}),
                serde_json::json!({"type":"tool_use","id":"id","name":"lookup","input":{}}),
                serde_json::json!({"_pi_context_edit_api":"bedrock-converse-stream"}),
            ],
        };
        let call = ToolCall {
            id: "id".into(),
            name: "lookup".into(),
            arguments: "{}".into(),
        };
        let blocks = replay_blocks(
            &replay,
            "anthropic.claude-test",
            true,
            true,
            "first \nsecond   ",
            &[call],
            &mut ToolIds::default(),
        )
        .unwrap();
        assert!(matches!(&blocks[0], ContentBlock::Text(text) if text == "first \n"));
        assert!(matches!(&blocks[1], ContentBlock::Text(text) if text == "second"));
        assert!(
            matches!(&blocks[2], ContentBlock::ReasoningContent(types::ReasoningContentBlock::ReasoningText(text)) if text.signature() == Some("sig"))
        );
        assert!(matches!(&blocks[3], ContentBlock::ToolUse(_)));
        assert!(
            blocks
                .iter()
                .all(|block| !matches!(block, ContentBlock::Text(text) if text.trim().is_empty()))
        );
    }

    #[test]
    fn whitespace_before_unsigned_reasoning_is_preserved_as_text() {
        let replay = ProviderReplay {
            identity: ResolvedModelIdentity {
                provider: "amazon-bedrock".into(),
                model: "anthropic.claude-test".into(),
            },
            blocks: vec![
                serde_json::json!({"type":"text","text":" \n"}),
                serde_json::json!({"type":"reasoning","text":"reason","signature":""}),
                serde_json::json!({"type":"text","text":"visible"}),
                serde_json::json!({"type":"tool_use","id":"id","name":"lookup","input":{}}),
                serde_json::json!({"_pi_context_edit_api":"bedrock-converse-stream"}),
            ],
        };
        let call = ToolCall {
            id: "id".into(),
            name: "lookup".into(),
            arguments: "{}".into(),
        };
        let blocks = replay_blocks(
            &replay,
            "anthropic.claude-test",
            true,
            true,
            " \nvisible",
            std::slice::from_ref(&call),
            &mut ToolIds::default(),
        )
        .unwrap();
        assert!(matches!(&blocks[0], ContentBlock::Text(text) if text == " \nreason"));
        assert!(matches!(&blocks[1], ContentBlock::Text(text) if text == "visible"));
        assert!(matches!(&blocks[2], ContentBlock::ToolUse(_)));
        let mut signed = replay.clone();
        signed.blocks[1]["signature"] = serde_json::json!("sig");
        let blocks = replay_blocks(
            &signed,
            "anthropic.claude-test",
            true,
            true,
            " \nvisible",
            &[call],
            &mut ToolIds::default(),
        )
        .unwrap();
        assert!(
            matches!(&blocks[0], ContentBlock::ReasoningContent(types::ReasoningContentBlock::ReasoningText(text)) if text.signature() == Some("sig"))
        );
        assert!(matches!(&blocks[1], ContentBlock::Text(text) if text == "visible"));
    }

    #[test]
    fn unsigned_whitespace_reasoning_never_emits_blank_text_blocks() {
        for thinking_first in [true, false] {
            let thinking = serde_json::json!({"type":"reasoning","text":" \n","signature":""});
            let visible = serde_json::json!({"type":"text","text":"visible"});
            let mut blocks = if thinking_first {
                vec![thinking, visible]
            } else {
                vec![visible, thinking]
            };
            blocks
                .push(serde_json::json!({"type":"tool_use","id":"id","name":"lookup","input":{}}));
            blocks.push(serde_json::json!({"_pi_context_edit_api":"bedrock-converse-stream"}));
            let replay = ProviderReplay {
                identity: ResolvedModelIdentity {
                    provider: "amazon-bedrock".into(),
                    model: "anthropic.claude-test".into(),
                },
                blocks,
            };
            let call = ToolCall {
                id: "id".into(),
                name: "lookup".into(),
                arguments: "{}".into(),
            };
            let blocks = replay_blocks(
                &replay,
                "anthropic.claude-test",
                true,
                true,
                "visible",
                &[call],
                &mut ToolIds::default(),
            )
            .unwrap();
            assert!(
                blocks.iter().all(
                    |block| !matches!(block, ContentBlock::Text(text) if text.trim().is_empty())
                )
            );
            assert!(blocks.iter().any(
                |block| matches!(block, ContentBlock::Text(text) if text.contains("visible"))
            ));
            assert!(
                blocks
                    .iter()
                    .any(|block| matches!(block, ContentBlock::ToolUse(_)))
            );
        }
    }

    #[test]
    fn replay_requires_unchanged_model_text_and_tool_calls() {
        let replay = ProviderReplay {
            identity: ResolvedModelIdentity {
                provider: "amazon-bedrock".into(),
                model: "anthropic.claude-test".into(),
            },
            blocks: vec![
                serde_json::json!({"type":"reasoning","text":"thought","signature":"sig"}),
                serde_json::json!({"type":"text","text":"answer"}),
                serde_json::json!({"type":"tool_use","id":"id!","name":"lookup","input":{"x":1}}),
            ],
        };
        let call = ToolCall {
            id: "id!".into(),
            name: "lookup".into(),
            arguments: "{\"x\":1}".into(),
        };
        assert!(
            replay_blocks(
                &replay,
                "anthropic.claude-test",
                true,
                true,
                "answer",
                std::slice::from_ref(&call),
                &mut ToolIds::default()
            )
            .is_some()
        );
        assert!(
            replay_blocks(
                &replay,
                "other-model",
                false,
                true,
                "answer",
                std::slice::from_ref(&call),
                &mut ToolIds::default()
            )
            .is_none()
        );
        assert!(
            replay_blocks(
                &replay,
                "anthropic.claude-test",
                true,
                true,
                "edited",
                std::slice::from_ref(&call),
                &mut ToolIds::default()
            )
            .is_none()
        );
        let changed = ToolCall {
            arguments: "{\"x\":2}".into(),
            ..call
        };
        assert!(
            replay_blocks(
                &replay,
                "anthropic.claude-test",
                true,
                true,
                "answer",
                &[changed],
                &mut ToolIds::default()
            )
            .is_none()
        );
    }

    #[test]
    fn malformed_replayed_arguments_must_remain_unchanged() {
        let replay = ProviderReplay {
            identity: ResolvedModelIdentity {
                provider: "amazon-bedrock".into(),
                model: "model".into(),
            },
            blocks: vec![
                serde_json::json!({"type":"tool_use","id":"id","name":"tool","input":{},"raw_arguments":"{bad"}),
            ],
        };
        let call = ToolCall {
            id: "id".into(),
            name: "tool".into(),
            arguments: "{bad".into(),
        };
        assert!(
            replay_blocks(
                &replay,
                "model",
                false,
                true,
                "",
                std::slice::from_ref(&call),
                &mut ToolIds::default()
            )
            .is_some()
        );
        let changed = ToolCall {
            arguments: "{different".into(),
            ..call
        };
        assert!(
            replay_blocks(
                &replay,
                "model",
                false,
                true,
                "",
                &[changed],
                &mut ToolIds::default()
            )
            .is_none()
        );
    }

    #[test]
    fn journal_projection_preserves_reasoning_and_detects_changed_arguments() {
        for raw in ["", "{broken", "[1]", r#"{"path":"C:\work"}"#] {
            let input = history_tool_input(raw);
            let replay = ProviderReplay {
                identity: ResolvedModelIdentity {
                    provider: "amazon-bedrock".into(),
                    model: "model".into(),
                },
                blocks: vec![
                    serde_json::json!({"type":"reasoning","text":"think","signature":"sig"}),
                    serde_json::json!({"type":"tool_use","id":"id","name":"tool","input":input,"raw_arguments":raw}),
                ],
            };
            let normalized = pi_rs_core::parse_tool_arguments(raw)
                .map_or_else(|_| "{}".to_owned(), |value| value.to_string());
            let call = ToolCall {
                id: "id".into(),
                name: "tool".into(),
                arguments: normalized,
            };
            let blocks = replay_blocks(
                &replay,
                "model",
                true,
                true,
                "",
                std::slice::from_ref(&call),
                &mut ToolIds::default(),
            )
            .expect("journal-normalized arguments should replay");
            assert!(
                matches!(&blocks[0], ContentBlock::ReasoningContent(types::ReasoningContentBlock::ReasoningText(text)) if text.signature()==Some("sig"))
            );
            let edited = ToolCall {
                arguments: "{\"edited\":true}".into(),
                ..call
            };
            assert!(
                replay_blocks(
                    &replay,
                    "model",
                    true,
                    true,
                    "",
                    &[edited],
                    &mut ToolIds::default()
                )
                .is_none()
            );
        }
        assert!(!matches_journal_arguments("{broken", "{different"));
        assert!(!matches_journal_arguments("{\"x\":1}", "{\"x\": 1}"));
    }

    #[test]
    fn configured_model_name_is_scoped_to_its_id() {
        let model = Bedrock::from_env().with_model_name("opaque-profile", Some("Claude Sonnet"));
        assert!(model.is_claude("opaque-profile"));
        assert!(!model.is_claude("another-profile"));
        assert!(model.is_claude("anthropic.claude-sonnet"));
    }

    #[test]
    fn dispatch_retry_classification_respects_smithy_transient_kind() {
        use aws_sdk_bedrockruntime::error::{ConnectorError, SdkError};
        use aws_smithy_types::retry::ErrorKind;
        let error = |kind| {
            SdkError::dispatch_failure(ConnectorError::other(
                Box::new(std::io::Error::other("incomplete HTTP response")),
                kind,
            ))
        };
        for kind in [
            ErrorKind::TransientError,
            ErrorKind::ThrottlingError,
            ErrorKind::ServerError,
        ] {
            assert!(matches!(
                request_error(error(Some(kind)), &[]),
                Error::RetryableModel(_)
            ));
        }
        assert!(matches!(request_error(error(None), &[]), Error::Config(_)));
        assert!(matches!(
            request_error(error(Some(ErrorKind::ClientError)), &[]),
            Error::Config(_)
        ));
    }

    #[test]
    fn diagnostic_strips_control_characters_and_rejects_unsafe_ids() {
        let meta = aws_smithy_types::error::metadata::ErrorMetadata::builder()
            .code("ValidationException")
            .message("bad\u{1b}[31m input\nnext")
            .build();
        let text = diagnostic(&meta, Some("unsafe\nrequest-id"), &[]);
        assert_eq!(
            text,
            "Bedrock error: ValidationException: bad[31m inputnext"
        );
    }
    #[tokio::test]
    async fn custom_transport_is_not_assigned_a_prepared_context_identity() {
        use aws_smithy_runtime_api::client::http::http_client_fn;
        let config = aws_types::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_types::region::Region::new("us-east-1"))
            .build();
        let http = http_client_fn(|_, _| panic!("transport must not be invoked"));
        let model = Bedrock::from_sdk_config(config).with_http_client(http);
        assert!(model.context_identity().is_none());
        assert!(model.prepare_bedrock().await.unwrap().is_none());
    }
}
