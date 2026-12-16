//! Explicit native provider clients for hosts that own endpoints and credentials.
use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};

use pi_rs::{
    CatalogModelInfo, ChatPrice, Error, HostAuthSnapshot, HostCredentialKind, Model, ModelCatalog,
    ModelCatalogBuilder, Result,
};
use serde::Deserialize;

/// Published rates for an exact model ID in the bundled OpenAI chat catalog.
pub fn builtin_openai_chat_price(model: &str) -> Option<&'static ChatPrice> {
    #[derive(Deserialize)]
    struct ModelPrice {
        id: String,
        cost: Option<ChatPrice>,
    }

    #[derive(Deserialize)]
    struct Catalog {
        openai: Vec<ModelPrice>,
    }

    static CATALOG: LazyLock<Catalog> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../assets/builtin-chat-models.json"))
            .expect("bundled Pi chat prices")
    });
    CATALOG
        .openai
        .iter()
        .find(|entry| entry.id == model)
        .and_then(|entry| entry.cost.as_ref())
}

/// Provider protocol selected by the host. This is not inferred from a model or
/// from session history.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeModelApi {
    OpenAiChat,
    OpenAiResponses,
    OpenAiCodexResponses,
    ChatGptResponses,
    AnthropicMessages,
    PiMessages,
    GoogleGemini,
    BedrockConverse,
}

/// Typed clients kept by the native file snapshot so rebinding does not
/// reconstruct a client or repeat credential and environment resolution.
#[derive(Clone)]
pub(crate) enum NativeRouteClient {
    Chat(Arc<pi_rs::ollama::Ollama>),
    Responses(Arc<pi_rs::openai::OpenAiResponses>),
    Anthropic(Arc<pi_rs::anthropic::Anthropic>),
    Gemini(Arc<pi_rs::google::Google>),
    Bedrock(Arc<pi_rs::bedrock::Bedrock>),
    PiMessages(Arc<crate::native_pi_messages::HostModel>),
}

impl NativeRouteClient {
    pub(crate) fn model(&self) -> Arc<dyn Model> {
        match self {
            Self::Chat(client) => client.clone(),
            Self::Responses(client) => client.clone(),
            Self::Anthropic(client) => client.clone(),
            Self::Gemini(client) => client.clone(),
            Self::Bedrock(client) => client.clone(),
            Self::PiMessages(client) => client.clone(),
        }
    }
}

/// A catalog entry with an explicitly authorized provider protocol and route.
/// Optional metadata is descriptive and cannot change the route.
#[derive(Clone, Debug)]
pub struct NativeModelDefinition<'a> {
    pub api: NativeModelApi,
    pub provider: &'a str,
    pub endpoint: &'a str,
    pub model: &'a str,
    pub info: Option<CatalogModelInfo>,
}

/// A model whose exact provider and endpoint have no binding in the factory's
/// credential snapshot. The endpoint and provider authentication are unchecked.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MissingModelCredential {
    pub provider: String,
    pub model: String,
}

/// Locally constructed clients and models missing an exact credential binding.
pub struct ModelCatalogAvailability {
    pub ready: ModelCatalog,
    /// Entries appear in the order supplied by the caller.
    pub missing_credentials: Vec<MissingModelCredential>,
}

/// Construct clients only from the immutable credentials supplied by the host.
/// This does not discover credentials or models, run commands, refresh OAuth,
/// select endpoints, or perform network requests during creation.
#[derive(Clone, Default)]
pub struct ModelClientFactory {
    credentials: HostAuthSnapshot,
}

impl ModelClientFactory {
    pub fn new(credentials: HostAuthSnapshot) -> Self {
        Self { credentials }
    }

    /// Build an independent catalog from host-supplied definitions. Any
    /// invalid route, missing credential or duplicate identity fails the
    /// entire construction. Provider access is not probed.
    pub fn catalog<'a>(
        &self,
        definitions: impl IntoIterator<Item = NativeModelDefinition<'a>>,
    ) -> Result<ModelCatalog> {
        let mut catalog = ModelCatalogBuilder::new();
        for definition in definitions {
            let client = self.client(definition.api, definition.provider, definition.endpoint)?;
            register_catalog_definition(&mut catalog, definition, client)?;
        }
        Ok(catalog.build())
    }

    /// Build an opt-in model picker snapshot from host-supplied definitions.
    ///
    /// Empty fields and duplicate provider/model identities fail the build,
    /// including for models missing credentials. Missing entries indicate an
    /// absent exact provider/endpoint binding. Bound routes use the normal
    /// client validation and propagate its errors. Construction uses explicit
    /// inputs and does not read environment settings or contact providers.
    pub fn catalog_availability<'a>(
        &self,
        definitions: impl IntoIterator<Item = NativeModelDefinition<'a>>,
    ) -> Result<ModelCatalogAvailability> {
        let definitions: Vec<_> = definitions.into_iter().collect();
        let mut identities = BTreeSet::new();
        for definition in &definitions {
            if definition.provider.trim().is_empty() || definition.model.trim().is_empty() {
                return Err(Error::Config("provider or model name is empty".into()));
            }
            if definition.endpoint.trim().is_empty() {
                return Err(Error::Config("model endpoint is empty".into()));
            }
            if !identities.insert((definition.provider, definition.model)) {
                return Err(Error::Config(
                    "duplicate provider and model identity".into(),
                ));
            }
        }

        let mut ready = ModelCatalogBuilder::new();
        let mut missing_credentials = Vec::new();
        for definition in definitions {
            let NativeModelDefinition {
                api,
                provider,
                endpoint,
                ..
            } = definition;
            if !self.has_credential(provider, endpoint) {
                missing_credentials.push(MissingModelCredential {
                    provider: provider.to_owned(),
                    model: definition.model.to_owned(),
                });
                continue;
            }
            let client = self
                .route_client_without_environment(api, provider, endpoint)?
                .model();
            register_catalog_definition(&mut ready, definition, client)?;
        }
        Ok(ModelCatalogAvailability {
            ready: ready.build(),
            missing_credentials,
        })
    }

    /// Construct a client for an exact registered provider and endpoint.
    /// The host must authorize the endpoint and manage the lifetime of any
    /// returned client. Replacing a snapshot does not revoke existing clients.
    /// Chat, Responses, Anthropic Messages and Pi Messages use complete request
    /// URLs. Pi Messages sends either host credential kind as a bearer. Gemini uses
    /// an API base URL and appends its model-specific streaming path. Granting a
    /// Gemini base authorizes those derived paths. Bedrock uses a regional
    /// Runtime endpoint and appends the model's ConverseStream path. Model discovery probes,
    /// redirects, and implicit proxy discovery are disabled.
    pub fn client(
        &self,
        api: NativeModelApi,
        provider: &str,
        endpoint: &str,
    ) -> Result<Arc<dyn Model>> {
        Ok(self.route_client(api, provider, endpoint)?.model())
    }

    pub(crate) fn route_client(
        &self,
        api: NativeModelApi,
        provider: &str,
        endpoint: &str,
    ) -> Result<NativeRouteClient> {
        use NativeRouteClient as Client;
        match api {
            NativeModelApi::OpenAiChat => Ok(Client::Chat(Arc::new(
                self.chat_client(provider, endpoint)?,
            ))),
            NativeModelApi::OpenAiResponses => Ok(Client::Responses(Arc::new(
                self.responses_client(provider, endpoint)?,
            ))),
            NativeModelApi::OpenAiCodexResponses => Ok(Client::Responses(Arc::new(
                self.codex_client(provider, endpoint)?,
            ))),
            NativeModelApi::ChatGptResponses => Ok(Client::Responses(Arc::new(
                self.chatgpt_client(provider, endpoint)?,
            ))),
            NativeModelApi::AnthropicMessages => Ok(Client::Anthropic(Arc::new(
                self.anthropic_client(provider, endpoint)?,
            ))),
            NativeModelApi::PiMessages => {
                let credential = self.credential(provider, endpoint)?;
                Ok(Client::PiMessages(Arc::new(
                    crate::native_pi_messages::HostModel::new(
                        provider,
                        endpoint,
                        credential.secret().to_owned(),
                    )?,
                )))
            }
            NativeModelApi::GoogleGemini => Ok(Client::Gemini(Arc::new(
                self.gemini_client(provider, endpoint)?,
            ))),
            NativeModelApi::BedrockConverse => Ok(Client::Bedrock(Arc::new(self.bedrock_client(
                provider,
                endpoint,
                &bedrock_endpoint_region(endpoint)?,
            )?))),
        }
    }

    pub(crate) fn route_client_without_environment(
        &self,
        api: NativeModelApi,
        provider: &str,
        endpoint: &str,
    ) -> Result<NativeRouteClient> {
        match api {
            NativeModelApi::OpenAiChat => {
                Ok(NativeRouteClient::Chat(Arc::new(self.chat_client_using(
                    provider,
                    endpoint,
                    pi_rs::ollama::Ollama::new_without_environment,
                )?)))
            }
            _ => self.route_client(api, provider, endpoint),
        }
    }

    pub(crate) fn has_credential(&self, provider: &str, endpoint: &str) -> bool {
        self.credentials.get(provider, endpoint).is_some()
    }

    fn credential(&self, provider: &str, endpoint: &str) -> Result<&pi_rs::HostCredential> {
        self.credentials
            .get(provider, endpoint)
            .ok_or_else(|| Error::Config("model credential is not registered".into()))
    }

    /// A typed Responses client, configurable by the host before registration.
    pub fn responses_client(
        &self,
        provider: &str,
        endpoint: &str,
    ) -> Result<pi_rs::openai::OpenAiResponses> {
        let credential = self.credential(provider, endpoint)?;
        if credential.kind() != HostCredentialKind::ApiKey {
            return Err(Error::Config(
                "credential kind is not supported for this model API".into(),
            ));
        }
        pi_rs::openai::OpenAiResponses::new_api_provider(
            endpoint,
            credential.secret().to_owned(),
            provider,
        )
    }

    /// A typed Codex Responses client. The host supplies a Codex OAuth access
    /// token for an exact route and owns token refresh. The SDK defaults to SSE.
    pub fn codex_client(
        &self,
        provider: &str,
        endpoint: &str,
    ) -> Result<pi_rs::openai::OpenAiResponses> {
        let credential = self.credential(provider, endpoint)?;
        if provider != "openai-codex" || credential.kind() != HostCredentialKind::Bearer {
            return Err(Error::Config(
                "credential kind is not supported for this model API".into(),
            ));
        }
        Ok(pi_rs::openai::OpenAiResponses::new_codex(
            endpoint,
            credential.secret().to_owned(),
            provider,
        )?
        .with_codex_transport(pi_rs::openai::CodexTransport::Sse))
    }

    /// A typed ChatGPT plan client. Only the exact `openai-chatgpt` identity
    /// and a bearer credential are accepted; endpoint validation is delegated to
    /// the native adapter.
    pub fn chatgpt_client(
        &self,
        provider: &str,
        endpoint: &str,
    ) -> Result<pi_rs::openai::OpenAiResponses> {
        let credential = self.credential(provider, endpoint)?;
        if provider != "openai-chatgpt" || credential.kind() != HostCredentialKind::Bearer {
            return Err(Error::Config(
                "credential kind is not supported for this model API".into(),
            ));
        }
        pi_rs::openai::OpenAiResponses::new(endpoint, credential.secret().to_owned())
    }

    /// A typed Messages client with implicit metadata probes disabled.
    pub fn anthropic_client(
        &self,
        provider: &str,
        endpoint: &str,
    ) -> Result<pi_rs::anthropic::Anthropic> {
        let credential = self.credential(provider, endpoint)?;
        let client = match credential.kind() {
            HostCredentialKind::ApiKey => {
                pi_rs::anthropic::Anthropic::new(endpoint, credential.secret())?
            }
            HostCredentialKind::Bearer => {
                pi_rs::anthropic::Anthropic::with_bearer_token(endpoint, credential.secret())?
            }
        };
        Ok(client
            .with_provider(provider, endpoint)
            .with_context_probe(false))
    }

    /// A typed Gemini client with implicit metadata probes disabled.
    pub fn gemini_client(&self, provider: &str, endpoint: &str) -> Result<pi_rs::google::Google> {
        let credential = self.credential(provider, endpoint)?;
        if credential.kind() != HostCredentialKind::ApiKey {
            return Err(Error::Config(
                "credential kind is not supported for this model API".into(),
            ));
        }
        Ok(pi_rs::google::Google::new(endpoint, credential.secret())?
            .with_provider(provider, endpoint)
            .with_context_probe(false))
    }

    /// Construct an explicitly routed Bedrock ConverseStream client. The
    /// caller supplies the region for custom Runtime endpoints. Bedrock API
    /// keys and literal bearer credentials both use the bearer scheme.
    pub fn bedrock_client(
        &self,
        provider: &str,
        endpoint: &str,
        region: &str,
    ) -> Result<pi_rs::bedrock::Bedrock> {
        if provider != "amazon-bedrock" {
            return Err(Error::Config(
                "the Bedrock model API requires the amazon-bedrock provider".into(),
            ));
        }
        let credential = self.credential(provider, endpoint)?;
        pi_rs::bedrock::Bedrock::from_bearer_endpoint(
            endpoint,
            region,
            credential.secret().to_owned(),
        )
    }

    /// Construct a typed chat client so the host can explicitly configure
    /// provider/model compatibility before adding it to a catalog. Defaults do
    /// not infer Pi provider profiles or enable native endpoint probes.
    pub fn chat_client(&self, provider: &str, endpoint: &str) -> Result<pi_rs::ollama::Ollama> {
        self.chat_client_using(provider, endpoint, pi_rs::ollama::Ollama::new)
    }

    fn chat_client_using(
        &self,
        provider: &str,
        endpoint: &str,
        construct: fn(&str, Option<String>) -> Result<pi_rs::ollama::Ollama>,
    ) -> Result<pi_rs::ollama::Ollama> {
        let credential = self.credential(provider, endpoint)?;
        Ok(construct(endpoint, Some(credential.secret().to_owned()))?
            .with_provider(provider)
            .with_native_probes(false))
    }

    /// Construct a typed unauthenticated chat client only when the host
    /// explicitly chooses that mode. No credential lookup or fallback occurs.
    pub fn anonymous_chat(&self, provider: &str, endpoint: &str) -> Result<pi_rs::ollama::Ollama> {
        if provider.trim().is_empty() {
            return Err(Error::Config("model provider is empty".into()));
        }
        Ok(pi_rs::ollama::Ollama::new(endpoint, None)?
            .with_provider(provider)
            .with_native_probes(false))
    }

    /// Register one host-authorized identity in a catalog builder. A duplicate
    /// identity remains an error, so existing clients cannot be replaced silently.
    pub fn register(
        &self,
        catalog: &mut ModelCatalogBuilder,
        api: NativeModelApi,
        provider: &str,
        endpoint: &str,
        model: &str,
    ) -> Result<()> {
        let client = self.client(api, provider, endpoint)?;
        catalog.register(provider, model, client)?;
        Ok(())
    }
}

fn register_catalog_definition(
    catalog: &mut ModelCatalogBuilder,
    definition: NativeModelDefinition<'_>,
    client: Arc<dyn Model>,
) -> Result<()> {
    if let Some(info) = definition.info {
        catalog.register_with_info(definition.provider, definition.model, client, info)?;
    } else {
        catalog.register(definition.provider, definition.model, client)?;
    }
    Ok(())
}

/// The generic catalog route has no separate region field. Read the region
/// only from a standard regional Runtime hostname; custom routes use the
/// typed factory and supply the region explicitly.
fn bedrock_endpoint_region(endpoint: &str) -> Result<String> {
    const MESSAGE: &str = "custom Bedrock endpoints require an explicit region";
    let uri: http::Uri = endpoint
        .parse()
        .map_err(|_| Error::Config(MESSAGE.into()))?;
    let host = uri
        .host()
        .ok_or_else(|| Error::Config(MESSAGE.into()))?
        .to_ascii_lowercase();
    let regional_host = host
        .strip_prefix("bedrock-runtime.")
        .or_else(|| host.strip_prefix("bedrock-runtime-fips."))
        .ok_or_else(|| Error::Config(MESSAGE.into()))?;
    let (region, suffix) = regional_host
        .split_once('.')
        .ok_or_else(|| Error::Config(MESSAGE.into()))?;
    if uri.scheme_str() != Some("https") || !matches!(suffix, "amazonaws.com" | "amazonaws.com.cn")
    {
        return Err(Error::Config(MESSAGE.into()));
    }
    Ok(region.to_owned())
}
