//! Read explicit Pi model declarations into a host-authorized native catalog.
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::num::NonZeroU32;
use std::path::{Component, PathBuf};

use indexmap::IndexMap;
use pi_rs::{
    CatalogModelCost, CatalogModelInfo, Error, HostAuthBuilder, HostCredential, HostCredentialKind,
    ModelCatalog, ModelCatalogBuilder, Result,
};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::auth_factory::{MAX_API_KEY_BYTES, expand_config_value, valid_api_key};
use crate::model_factory::{
    MissingModelCredential, ModelClientFactory, NativeModelApi, NativeRouteClient,
};
use crate::model_thinking_levels::mapped_levels;

mod bound_model;
mod thinking;
use thinking::{BindingEntries, BindingEntry};
pub use thinking::{ModelFileBindingError, ModelFileSnapshot};

/// Authorize one model-file route. Route fields use exact, case-sensitive
/// matches. The declared base URL identifies a file entry; only the host's
/// request endpoint is passed to the native client and credential lookup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelFileRoute {
    pub provider: String,
    pub api: NativeModelApi,
    pub base_url: String,
    pub endpoint: String,
}

/// A host-granted `models.json` file and the provider routes it can declare.
#[derive(Clone, Debug)]
pub struct ModelFileReadGrants {
    pub file: PathBuf,
    pub routes: Vec<ModelFileRoute>,
}

/// Picker snapshot for a host-granted model file.
pub struct ModelFileAvailability {
    /// The usual file snapshot and thinking bindings for locally ready models.
    pub ready: ModelFileSnapshot,
    /// Models with no exact credential after the granted lookup, in selection order.
    pub missing_credentials: Vec<MissingModelCredential>,
}

impl ModelFileReadGrants {
    /// Load a fresh immutable catalog using the factory's own credentials.
    /// A missing file produces an empty catalog. Only chat declarations on
    /// granted routes are eligible. A model can override its provider's API
    /// and base URL when that combination is also granted. The file does not
    /// supply credentials, request headers or provider compatibility options
    /// to clients. There is no built-in lookup or network discovery.
    /// For a repeated model ID on the same granted route, the last declaration
    /// wins. A repeated ID that mixes granted and other routes fails the load.
    /// An explicit thinking-level map supplies catalog choices only.
    pub fn load(&self, factory: &ModelClientFactory) -> Result<ModelCatalog> {
        self.load_with_api_keys(factory, &[], |_, _| None)
    }

    /// Use a provider's configured API key as a fallback for the exact routes
    /// separately granted in the key route list. Credentials bound in the
    /// factory take precedence. The caller supplies variable values for each
    /// route. Commands and unresolved variables do not produce a credential.
    /// Run this synchronous file read off the frontend thread.
    pub fn load_with_api_keys(
        &self,
        factory: &ModelClientFactory,
        key_routes: &[ModelFileRoute],
        lookup: impl FnMut(&ModelFileRoute, &str) -> Option<String>,
    ) -> Result<ModelCatalog> {
        self.read(factory, key_routes, lookup, None, None)
    }

    /// Read a catalog and its opt-in thinking bindings using host credentials.
    /// The returned snapshot is independent of later file and credential changes.
    pub fn snapshot(&self, factory: &ModelClientFactory) -> Result<ModelFileSnapshot> {
        self.snapshot_with_api_keys(factory, &[], |_, _| None)
    }

    /// Read a snapshot with the same exact file-key opt-in and precedence as
    /// [Self::load_with_api_keys]. Resolve credentials during this synchronous
    /// read so bindings never run the lookup callback again.
    pub fn snapshot_with_api_keys(
        &self,
        factory: &ModelClientFactory,
        key_routes: &[ModelFileRoute],
        lookup: impl FnMut(&ModelFileRoute, &str) -> Option<String>,
    ) -> Result<ModelFileSnapshot> {
        let mut entries = BindingEntries::new();
        let catalog = self.read(factory, key_routes, lookup, Some(&mut entries), None)?;
        Ok(ModelFileSnapshot::new(catalog, entries))
    }

    /// Read the granted chat models for an offline picker.
    ///
    /// An exact host credential takes precedence over a file key. The explicit
    /// key grants and lookup follow [Self::snapshot_with_api_keys]. Selection
    /// and binding preserve the ordinary snapshot's metadata and overrides.
    /// Only an absent credential is reported in the missing list. Malformed
    /// definitions and errors constructing a bound client fail the snapshot.
    /// Ready clients use explicit configuration and construction sends no requests.
    pub fn snapshot_availability_with_api_keys(
        &self,
        factory: &ModelClientFactory,
        key_routes: &[ModelFileRoute],
        lookup: impl FnMut(&ModelFileRoute, &str) -> Option<String>,
    ) -> Result<ModelFileAvailability> {
        let mut entries = BindingEntries::new();
        let mut missing_credentials = Vec::new();
        let catalog = self.read(
            factory,
            key_routes,
            lookup,
            Some(&mut entries),
            Some(&mut missing_credentials),
        )?;
        Ok(ModelFileAvailability {
            ready: ModelFileSnapshot::new(catalog, entries),
            missing_credentials,
        })
    }

    fn read(
        &self,
        factory: &ModelClientFactory,
        key_routes: &[ModelFileRoute],
        mut lookup: impl FnMut(&ModelFileRoute, &str) -> Option<String>,
        mut entries: Option<&mut BindingEntries>,
        mut missing_credentials: Option<&mut Vec<MissingModelCredential>>,
    ) -> Result<ModelCatalog> {
        let report_missing = missing_credentials.is_some();
        if !self.file.is_absolute()
            || self
                .file
                .components()
                .any(|part| part == Component::ParentDir)
        {
            return Err(Error::Config(
                "models file grant must be absolute without parent components".into(),
            ));
        }
        let mut authorized = BTreeMap::new();
        for route in &self.routes {
            if [&route.provider, &route.base_url, &route.endpoint]
                .iter()
                .any(|value| value.trim().is_empty())
            {
                return Err(Error::Config(
                    "model file route contains an empty field".into(),
                ));
            }
            let routes = authorized
                .entry(route.provider.as_str())
                .or_insert_with(BTreeMap::new);
            if routes
                .insert((api_name(route.api), route.base_url.as_str()), route)
                .is_some()
            {
                return Err(Error::Config("duplicate model file route".into()));
            }
        }
        let mut file_key_routes = BTreeSet::new();
        for grant in key_routes {
            let key = (api_name(grant.api), grant.base_url.as_str());
            if authorized
                .get(grant.provider.as_str())
                .and_then(|routes| routes.get(&key))
                .is_none_or(|route| *route != grant)
            {
                return Err(Error::Config(
                    "API key route is outside the models file grant".into(),
                ));
            }
            if matches!(
                grant.api,
                NativeModelApi::ChatGptResponses | NativeModelApi::OpenAiCodexResponses
            ) {
                return Err(Error::Config(
                    "ChatGPT and Codex routes require host-provided OAuth credentials".into(),
                ));
            }
            file_key_routes.insert((grant.provider.as_str(), key));
        }

        let mut catalog = ModelCatalogBuilder::new();
        if authorized.is_empty() {
            return Ok(catalog.build());
        }
        let Some(text) =
            crate::prompt_resources::read_optional_resource(&self.file, "models file")?
        else {
            return Ok(catalog.build());
        };
        let normalized = crate::models_json::normalize(text.as_bytes());
        // Serde also accepts positional arrays for derived structs. This
        // file format requires an object with a named providers property.
        if normalized.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
            return Err(Error::Config("invalid models file JSON".into()));
        }
        let config: ModelFile = serde_json::from_slice(&normalized)
            .map_err(|_| Error::Config("invalid models file JSON".into()))?;
        for (provider, routes) in authorized {
            let Some(value) = config.providers.get(provider) else {
                continue;
            };
            let declaration =
                ProviderDeclaration::deserialize(value).map_err(|_| invalid_provider(provider))?;
            let Some(models) = value.get("models") else {
                continue;
            };
            let models = models
                .as_array()
                .ok_or_else(|| invalid_provider(provider))?;
            let overrides = value
                .get("modelOverrides")
                .map(|value| value.as_object().ok_or_else(|| invalid_provider(provider)))
                .transpose()?;
            let mut selected = IndexMap::<_, SelectedModel>::new();
            let mut ungranted_ids = BTreeSet::new();
            for model_value in models {
                let route = RouteDeclaration::deserialize(model_value)
                    .map_err(|_| invalid_provider(provider))?;
                if route.kind.is_some_and(|kind| kind != "chat") {
                    continue;
                }
                let api = route.api.or(declaration.api);
                let base = route.base_url.or(declaration.base_url);
                let Some((key, grant)) = api
                    .zip(base)
                    .and_then(|key| routes.get(&key).map(|grant| (key, *grant)))
                else {
                    if let Some(id) = model_value.get("id").and_then(Value::as_str) {
                        if selected.contains_key(id) {
                            return Err(conflicting_model_routes(provider));
                        }
                        ungranted_ids.insert(id);
                    }
                    continue;
                };
                let model = ModelMetadata::deserialize(model_value)
                    .map_err(|_| invalid_provider(provider))?;
                let id = model.id;
                if report_missing && id.trim().is_empty() {
                    return Err(Error::Config("provider or model name is empty".into()));
                }
                if ungranted_ids.contains(id)
                    || selected
                        .get(id)
                        .is_some_and(|previous| previous.grant != grant)
                {
                    return Err(conflicting_model_routes(provider));
                }
                // Replacing an entry keeps its first position and discards the
                // previous declaration's metadata and binding settings.
                selected.insert(
                    id,
                    SelectedModel {
                        key,
                        grant,
                        model_value,
                        metadata: model.metadata,
                    },
                );
            }
            let mut clients = BTreeMap::new();
            for (
                id,
                SelectedModel {
                    key,
                    grant,
                    model_value,
                    mut metadata,
                },
            ) in selected
            {
                let model_override = overrides.and_then(|overrides| overrides.get(id));
                if let Some(value) = model_override {
                    let overrides = DisplayMetadata::deserialize(value)
                        .map_err(|_| invalid_provider(provider))?;
                    metadata.apply_overrides(overrides);
                }
                let levels = metadata.thinking_levels();
                let client = match clients.entry(key) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(client_for_route(
                        factory,
                        grant,
                        file_key_routes.contains(&(provider, key)),
                        value,
                        &mut lookup,
                        report_missing,
                    )?),
                };
                let Some(client) = client else {
                    missing_credentials
                        .as_deref_mut()
                        .expect("only availability returns missing credentials")
                        .push(MissingModelCredential {
                            provider: provider.into(),
                            model: id.into(),
                        });
                    continue;
                };
                if let Some(entries) = entries.as_deref_mut() {
                    entries.entry(provider.into()).or_default().insert(
                        id.into(),
                        BindingEntry::new(
                            grant,
                            client.clone(),
                            &metadata,
                            value,
                            model_value,
                            model_override,
                        ),
                    );
                }
                let info = metadata.into_catalog_info(id, api_name(grant.api));
                catalog.register_with_info(provider, id, client.model(), info)?;
                if let Some(levels) = levels {
                    catalog.set_thinking_levels(provider, id, levels)?;
                }
            }
        }
        Ok(catalog.build())
    }
}

struct SelectedModel<'a> {
    key: (&'a str, &'a str),
    grant: &'a ModelFileRoute,
    model_value: &'a Value,
    metadata: DisplayMetadata,
}

fn conflicting_model_routes(provider: &str) -> Error {
    Error::Config(format!(
        "duplicate model identity across routes for provider {provider}"
    ))
}

fn client_for_route(
    factory: &ModelClientFactory,
    route: &ModelFileRoute,
    allow_file_key: bool,
    declaration: &Value,
    lookup: &mut impl FnMut(&ModelFileRoute, &str) -> Option<String>,
    report_missing: bool,
) -> Result<Option<NativeRouteClient>> {
    let provider = &route.provider;
    let endpoint = &route.endpoint;
    let mut file_factory = None;
    if allow_file_key
        && !factory.has_credential(provider, endpoint)
        && let Some(value) = declaration.get("apiKey")
    {
        let value = value
            .as_str()
            .ok_or_else(|| Error::Config("configured model API key must be a string".into()))?;
        if let Some(key) =
            expand_config_value(value, MAX_API_KEY_BYTES, |name| lookup(route, name))?
        {
            if !valid_api_key(&key) {
                return Err(Error::Config("invalid configured model API key".into()));
            }
            let mut auth = HostAuthBuilder::new();
            auth.register(
                provider,
                endpoint,
                HostCredential::new(HostCredentialKind::ApiKey, key)?,
            )?;
            file_factory = Some(ModelClientFactory::new(auth.build()));
        }
    }

    let factory = file_factory.as_ref().unwrap_or(factory);
    if report_missing {
        if !factory.has_credential(provider, endpoint) {
            return Ok(None);
        }
        factory
            .route_client_without_environment(route.api, provider, endpoint)
            .map(Some)
    } else {
        // Keep strict constructor validation and error ordering even without a key.
        factory
            .route_client(route.api, provider, endpoint)
            .map(Some)
    }
}

fn api_name(api: NativeModelApi) -> &'static str {
    match api {
        NativeModelApi::OpenAiChat => "openai-completions",
        NativeModelApi::OpenAiResponses | NativeModelApi::ChatGptResponses => "openai-responses",
        NativeModelApi::OpenAiCodexResponses => "openai-codex-responses",
        NativeModelApi::AnthropicMessages => "anthropic-messages",
        NativeModelApi::PiMessages => "pi-messages",
        NativeModelApi::GoogleGemini => "google-generative-ai",
        NativeModelApi::BedrockConverse => "bedrock-converse-stream",
    }
}

fn invalid_provider(provider: &str) -> Error {
    Error::Config(format!(
        "invalid models file declaration for granted provider {provider}"
    ))
}

#[derive(Deserialize)]
struct ModelFile {
    providers: Map<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProviderDeclaration<'a> {
    api: Option<&'a str>,
    base_url: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RouteDeclaration<'a> {
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    api: Option<&'a str>,
    base_url: Option<&'a str>,
}

#[derive(Deserialize)]
struct ModelMetadata<'a> {
    id: &'a str,
    #[serde(flatten)]
    metadata: DisplayMetadata,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DisplayMetadata {
    name: Option<String>,
    context_window: Option<NonZeroU32>,
    max_tokens: Option<NonZeroU32>,
    reasoning: Option<bool>,
    thinking_level_map: Option<BTreeMap<String, Option<String>>>,
    input: Option<Vec<String>>,
    cost: Option<CatalogModelCost>,
}

impl DisplayMetadata {
    fn apply_overrides(&mut self, overrides: Self) {
        self.name = overrides.name.or(self.name.take());
        self.context_window = overrides.context_window.or(self.context_window);
        self.max_tokens = overrides.max_tokens.or(self.max_tokens);
        self.reasoning = overrides.reasoning.or(self.reasoning);
        if let Some(map) = overrides.thinking_level_map {
            self.thinking_level_map
                .get_or_insert_with(BTreeMap::new)
                .extend(map);
        }
        self.input = overrides.input.or(self.input.take());
        if let Some(cost) = overrides.cost {
            let base = self.cost.get_or_insert_with(CatalogModelCost::default);
            base.input = cost.input.or(base.input.take());
            base.output = cost.output.or(base.output.take());
            base.cache_read = cost.cache_read.or(base.cache_read.take());
            base.cache_write = cost.cache_write.or(base.cache_write.take());
        }
    }

    fn thinking_levels(&self) -> Option<Vec<String>> {
        let map = self.thinking_level_map.as_ref()?;
        Some(if self.reasoning == Some(true) {
            mapped_levels(map)
        } else {
            vec!["off".into()]
        })
    }

    fn into_catalog_info(self, id: &str, api: &str) -> CatalogModelInfo {
        CatalogModelInfo {
            display_name: Some(self.name.unwrap_or_else(|| id.into())),
            api: Some(api.into()),
            context_window: Some(self.context_window.map_or(128_000, NonZeroU32::get)),
            max_output_tokens: Some(self.max_tokens.map_or(16_384, NonZeroU32::get)),
            reasoning: Some(self.reasoning.unwrap_or(false)),
            images: Some(
                self.input
                    .as_ref()
                    .is_some_and(|input| input.iter().any(|kind| kind == "image")),
            ),
            cost: self.cost,
        }
    }
}
