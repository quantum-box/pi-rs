//! Model scopes and thinking suffixes shared by startup and terminal cycling.
use std::{cmp::Ordering, collections::BTreeMap};

use pi_rs::{Error, Result};

use super::{
    Cli, CompleteCatalog, ModelChangeMode, Provider, model_auth::Credential,
    model_profiles::RelayModelOverride, openrouter_catalog, operation_models::LlamaCachePolicy,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Choice {
    pub model: String,
    pub thinking: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ScopedChoice {
    pub provider: Provider,
    pub model: String,
    pub thinking: Option<String>,
}

impl ScopedChoice {
    pub(super) fn in_openrouter_catalog(&self, args: &Cli) -> bool {
        self.provider.id() != "openrouter"
            || !args.model_profiles.has_openrouter_catalog()
            || args
                .model_profiles
                .has_model_definition(&self.provider, &self.model)
    }

    pub fn qualified(&self) -> String {
        format!("{}/{}", self.provider.id(), self.model)
    }

    pub fn pattern(&self) -> String {
        let mut name = self.qualified();
        if let Some(level) = &self.thinking {
            name.push(':');
            name.push_str(level);
        }
        name
    }
}

pub fn qualified_model<'a>(
    value: &'a str,
    profiles: &super::model_profiles::Profiles,
) -> Option<(Provider, &'a str)> {
    let (provider, model) = value.split_once('/')?;
    Some((profiles.provider(provider)?, model))
}

/// Human-facing model ID. Fireworks routes carry the account namespace in
/// their wire ID; the provider badge already identifies the provider, so show
/// only the model portion. Wire requests, configuration, and search keep the
/// full ID.
pub fn display_model_id<'a>(provider: &str, id: &'a str) -> &'a str {
    if provider != "fireworks" {
        return id;
    }
    id.strip_prefix("accounts/fireworks/models/")
        .or_else(|| id.strip_prefix("accounts/fireworks/routers/"))
        .unwrap_or(id)
}

// The order is Pi's startup preference across authenticated providers.
const PROVIDER_DEFAULTS: &[(&str, &str)] = &[
    ("amazon-bedrock", "us.anthropic.claude-opus-5-5"),
    ("ant-ling", "Ling-3.1-flash"),
    ("anthropic", "claude-opus-5-5"),
    ("openai", "gpt-6.2-sol"),
    ("azure", "gpt-6.2-sol"),
    ("openai-codex", "gpt-6.2-sol"),
    ("radius", "deepseek-v4.1-flash"),
    ("nvidia", "nvidia/nemotron-3.5-super-vl-120b-a12b"),
    ("deepseek", "deepseek-v4-pro"),
    ("google", "gemini-4-argon"),
    ("google-vertex", "gemini-4-argon"),
    (
        pi_rs::google::AI_ULTRA_PROVIDER_ID,
        pi_rs::google::AI_ULTRA_DEFAULT_MODEL,
    ),
    ("github-copilot", "gpt-6.1-sol"),
    ("openrouter", "moonshotai/kimi-k2.7-code"),
    ("vercel-ai-gateway", "zai/glm-5.3"),
    ("xai", "grok-4.7"),
    ("groq", "openai/gpt-oss-120b"),
    ("cerebras", "gpt-oss-120b"),
    ("zai", "glm-5.3"),
    ("zai-coding-cn", "glm-5.3"),
    ("mistral", "mistral-medium-latest"),
    ("minimax", "MiniMax-M3"),
    ("minimax-cn", "MiniMax-M3"),
    ("moonshotai", "kimi-k2.7-code"),
    ("moonshotai-cn", "kimi-k2.7-code"),
    ("huggingface", "moonshotai/Kimi-K2.7-Code"),
    ("fireworks", "accounts/fireworks/models/kimi-k3"),
    ("together", "moonshotai/Kimi-K3"),
    ("baseten", "zai-org/GLM-5.3"),
    ("opencode", "kimi-k2.7-code"),
    ("opencode-go", "kimi-k3.1-pro"),
    ("kimi-coding", "kimi-for-coding"),
    ("meta", "muse-spark-1.3"),
    ("cloudflare-workers-ai", "@cf/zai-org/glm-5.3"),
    ("cloudflare-ai-gateway", "workers-ai/@cf/zai-org/glm-5.3"),
    ("qwen-token-plan", "qwen3.8-max"),
    ("qwen-token-plan-cn", "qwen3.8-max"),
    ("qwen-token-plan-individual", "qwen3.8-max"),
    ("qwen-token-plan-individual-cn", "qwen3.8-max"),
    ("xiaomi", "mimo-v2.6-pro"),
    ("xiaomi-token-plan-cn", "mimo-v2.6-pro"),
    ("xiaomi-token-plan-ams", "mimo-v2.6-pro"),
    ("xiaomi-token-plan-sgp", "mimo-v2.6-pro"),
];

/// Use the pinned Pi default when it is present in the effective catalog.
pub(super) fn default_for_provider<'a>(
    provider: &Provider,
    models: &'a [String],
) -> Option<&'a String> {
    PROVIDER_DEFAULTS
        .iter()
        .find(|(id, _)| *id == provider.id())
        .and_then(|(_, preferred)| models.iter().find(|model| model == preferred))
        .or_else(|| models.first())
}

pub(super) fn is_unconfigured_retired_builtin_model(
    profiles: &super::model_profiles::Profiles,
    provider: &Provider,
    id: &str,
) -> bool {
    retired_builtin_model_id(provider, id).is_some_and(|canonical| {
        if is_qwen_token_plan(provider) {
            // Metadata overrides do not declare a model in the Qwen catalog.
            !profiles
                .configured_model_ids(provider)
                .any(|configured| configured == id)
        } else {
            profiles.model(provider, id).is_none()
                && (canonical == id || profiles.model(provider, canonical).is_none())
        }
    })
}

pub(super) fn configured_retired_model_id<'a>(
    profiles: &'a super::model_profiles::Profiles,
    provider: &Provider,
    id: &str,
) -> Option<&'a str> {
    retired_builtin_model_id(provider, id)?;
    profiles
        .configured_model_ids(provider)
        .filter(|configured| configured.eq_ignore_ascii_case(id))
        .min_by_key(|configured| *configured != id)
}

pub(super) fn is_qwen_token_plan(provider: &Provider) -> bool {
    matches!(
        provider.id(),
        "qwen-token-plan"
            | "qwen-token-plan-cn"
            | "qwen-token-plan-individual"
            | "qwen-token-plan-individual-cn"
    )
}

pub(super) fn has_distinct_model_spelling(models: &[String], id: &str) -> bool {
    models.iter().any(|model| model == id)
        && models
            .iter()
            .any(|model| model != id && model.eq_ignore_ascii_case(id))
}

pub(super) fn retired_builtin_model_id(provider: &Provider, id: &str) -> Option<&'static str> {
    let ids: &[_] = match provider.id() {
        "ant-ling" => &["Ling-2.6-flash", "Ling-2.6-1T", "Ring-2.6-1T"],
        "qwen-token-plan" | "qwen-token-plan-cn" => {
            &["qwen4-max-preview", "glm-5", "kimi-k2.5", "MiniMax-M2.5"]
        }
        "qwen-token-plan-individual" | "qwen-token-plan-individual-cn" => &["qwen4-max-preview"],
        "together" => &[
            "deepseek-ai/DeepSeek-V4-Pro-0813",
            "MiniMaxAI/MiniMax-M3",
            "openai/gpt-oss-120b",
            "Prism-ML/Ternary-Bonsai-27B",
            "thinkingmachines/Inkling",
        ],
        _ => return None,
    };
    ids.iter()
        .copied()
        .find(|known| known.eq_ignore_ascii_case(id))
}

/// Choose from known catalog entries without resolving credential commands
/// or refreshing OAuth on startup. Native Ollama remains the local fallback.
pub(super) async fn automatic_startup_model(
    args: &mut Cli,
    current_provider_models: Option<&[String]>,
    interactive_terminal: bool,
) -> (Option<ScopedChoice>, bool) {
    use super::{model_auth::Credential, providers::Client};

    let profiles = &args.model_profiles;
    let bedrock_ambient = bedrock_environment_configured(|key| {
        std::env::var_os(key).is_some_and(|value| !value.is_empty())
    });
    let mut candidates = Vec::new();
    for provider in profiles
        .providers()
        .filter(|provider| *provider != Provider::Ollama)
    {
        let radius = if provider == Provider::Radius && profiles.warning().is_none() {
            match args.connect_provider(&provider, None) {
                // A model fallback must not fetch catalogs or refresh OAuth.
                // Pi Messages can read its local Radius catalog without probing.
                Ok(Client::PiMessages(client)) => client
                    .with_context_probe(false)
                    .models()
                    .await
                    .unwrap_or_default(),
                _ => Vec::new(),
            }
        } else {
            Vec::new()
        };
        let base_endpoint = profiles.endpoint(&provider);
        let mut models = if provider == args.provider
            && let Some(models) = current_provider_models
        {
            models.to_vec()
        } else {
            profiles.model_ids(&provider)
        };
        for id in &radius {
            if !models.contains(id) {
                models.push(id.clone());
            }
        }
        for model in models {
            let endpoint = profiles
                .model_endpoint(&provider, &model)
                .unwrap_or(base_endpoint);
            if args
                .model_keys
                .available_model_ids(&provider, endpoint)
                .is_some_and(|available| !available.contains(&model))
            {
                continue;
            }
            let credential = args.configured_model_credential(&provider, endpoint);
            let usable = match credential {
                Some(Credential::Invalid) => false,
                Some(credential) => credential
                    .literal()
                    .is_none_or(super::model_auth::valid_key),
                None => {
                    (provider == Provider::Bedrock && endpoint.is_empty() && bedrock_ambient)
                        || (provider == Provider::Radius
                            && endpoint == base_endpoint
                            && radius.contains(&model))
                }
            };
            if usable {
                let priority = PROVIDER_DEFAULTS
                    .iter()
                    .position(|(id, preferred)| *id == provider.id() && *preferred == model)
                    .unwrap_or(PROVIDER_DEFAULTS.len());
                candidates.push((
                    priority,
                    ScopedChoice {
                        provider: provider.clone(),
                        model,
                        thinking: None,
                    },
                ));
            }
        }
    }
    candidates.sort_by_key(|(priority, _)| *priority);
    select_automatic_startup_model(
        args,
        candidates.into_iter().map(|(_, choice)| choice),
        interactive_terminal,
        super::openrouter_catalog::publish_startup_catalog,
    )
    .await
}

#[cfg(test)]
mod automatic_startup_tests {
    use clap::Parser;
    use serde_json::json;

    use super::*;
    use crate::model_profiles::Profiles;

    const PREFERRED: &str = "moonshotai/kimi-k2.7-code";
    const ALLOWED: &str = "openai/gpt-6.2-sol";

    fn fixture() -> (Cli, ScopedChoice, ScopedChoice) {
        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles = Profiles::parse(&json!({"providers": {
            "openrouter": {"baseUrl": "https://router.invalid/v1", "apiKey": "fixture"}
        }}))
        .unwrap();
        let provider = args.model_profiles.provider("openrouter").unwrap();
        let choice = |model: &str| ScopedChoice {
            provider: provider.clone(),
            model: model.into(),
            thinking: None,
        };
        (args, choice(PREFERRED), choice(ALLOWED))
    }

    #[tokio::test]
    async fn implicit_openrouter_startup_uses_the_account_list_before_selecting_a_model() {
        let (mut args, preferred, allowed) = fixture();
        assert_eq!(args.provider, Provider::Ollama);
        let (selected, checked) = select_automatic_startup_model(
            &mut args,
            [preferred, allowed].into_iter(),
            true,
            async |candidate| {
                assert_eq!(candidate.provider.id(), "openrouter");
                assert_eq!(candidate.model, PREFERRED);
                assert_eq!(
                    candidate.endpoint,
                    "https://router.invalid/v1/chat/completions"
                );
                candidate.model_profiles = candidate
                    .model_profiles
                    .with_openrouter_catalog(Some(&json!({(ALLOWED): {}})))
                    .unwrap();
                true
            },
        )
        .await;

        assert!(checked);
        assert_eq!(selected.unwrap().model, ALLOWED);
    }

    async fn unexpected_refresh(_: &mut Cli) -> bool {
        panic!("unexpected catalog refresh")
    }

    #[tokio::test]
    async fn implicit_startup_refresh_respects_preference_and_connection_policy() {
        let (args, preferred, _) = fixture();
        let earlier = ScopedChoice {
            provider: Provider::Ollama,
            model: "fixture-model".into(),
            thinking: None,
        };
        let mut with_earlier = args.clone();
        let (selected, checked) = select_automatic_startup_model(
            &mut with_earlier,
            [earlier, preferred.clone()].into_iter(),
            true,
            unexpected_refresh,
        )
        .await;
        assert!(!checked);
        assert_eq!(selected.unwrap().provider, Provider::Ollama);

        for (interactive, offline, explicit) in [
            (false, false, false),
            (true, true, false),
            (true, false, true),
        ] {
            let mut args = args.clone();
            args.offline = offline;
            args.model_explicit = explicit;
            let (selected, checked) = select_automatic_startup_model(
                &mut args,
                std::iter::once(preferred.clone()),
                interactive,
                unexpected_refresh,
            )
            .await;
            assert!(!checked);
            assert_eq!(selected.unwrap().model, PREFERRED);
        }

        let mut continuing = args.clone();
        continuing.continue_session = true;
        let (_, checked) = select_automatic_startup_model(
            &mut continuing,
            std::iter::once(preferred.clone()),
            true,
            unexpected_refresh,
        )
        .await;
        assert!(!checked);

        let mut with_snapshot = args.clone();
        with_snapshot.model_profiles = with_snapshot
            .model_profiles
            .with_openrouter_catalog(Some(&json!({(PREFERRED): {}})))
            .unwrap();
        let (_, checked) = select_automatic_startup_model(
            &mut with_snapshot,
            std::iter::once(preferred.clone()),
            true,
            unexpected_refresh,
        )
        .await;
        assert!(!checked);

        let mut with_command = args;
        with_command.model_profiles = Profiles::parse(&json!({"providers": {
            "openrouter": {"baseUrl": "https://router.invalid/v1", "apiKey": "!fixture-command"}
        }}))
        .unwrap();
        let (selected, checked) = select_automatic_startup_model(
            &mut with_command,
            std::iter::once(preferred),
            true,
            unexpected_refresh,
        )
        .await;
        assert!(!checked);
        assert_eq!(selected.unwrap().model, PREFERRED);
    }
}

async fn select_automatic_startup_model(
    args: &mut Cli,
    mut candidates: impl Iterator<Item = ScopedChoice>,
    interactive_terminal: bool,
    refresh: impl std::ops::AsyncFnOnce(&mut Cli) -> bool,
) -> (Option<ScopedChoice>, bool) {
    let connectable = |args: &Cli, candidate: &ScopedChoice| {
        args.connect_provider(&candidate.provider, Some(&candidate.model))
            .is_ok()
    };
    let Some(first) = candidates.find(|choice| connectable(args, choice)) else {
        return (None, false);
    };
    let checked = super::openrouter_catalog::refresh_automatic_startup_catalog(
        args,
        &first,
        interactive_terminal,
        refresh,
    )
    .await;
    // Personalization can remove bundled candidates. Keep the original
    // provider preference order when picking a replacement.
    let selected = if first.in_openrouter_catalog(args) {
        Some(first)
    } else {
        candidates.find(|choice| choice.in_openrouter_catalog(args) && connectable(args, choice))
    };
    (selected, checked)
}

pub struct Catalog {
    pub provider: Provider,
    client: Option<super::providers::Client>,
    pub models: Vec<String>,
    // Alternate routes selectable by literal ID during scope resolution.
    pub(super) scope_literal_models: Vec<String>,
    // Exact scope IDs omitted from automatic relay fallback.
    pub(super) scope_exact_relay_models: Vec<String>,
    aliases: Vec<(String, String)>,
    ranks: BTreeMap<String, f64>,
    pub(super) llama_chat: Option<std::sync::Arc<super::operation_models::LlamaChatCatalog>>,
    probe_details: bool,
    pub advertised_models: Option<Vec<String>>,
}

impl Catalog {
    pub(super) fn static_models(args: &Cli, provider: Provider, models: Vec<String>) -> Self {
        let aliases = aliases(&args.model_profiles, &provider, &models);
        let ranks = catalog_ranks(&args.model_profiles, &provider, &models);
        Self {
            provider,
            client: None,
            models,
            scope_literal_models: Vec::new(),
            scope_exact_relay_models: Vec::new(),
            aliases,
            ranks,
            llama_chat: Default::default(),
            probe_details: false,
            advertised_models: None,
        }
    }

    fn exact_scope_id(&self, id: &str) -> Option<&String> {
        self.models
            .iter()
            .chain(&self.scope_literal_models)
            .filter(|model| model.eq_ignore_ascii_case(id))
            .chain(
                self.scope_exact_relay_models
                    .iter()
                    .filter(|model| model.as_str() == id),
            )
            .min_by_key(|model| is_qwen_token_plan(&self.provider) && model.as_str() != id)
    }

    pub(super) fn is_scope_only_model(&self, id: &str) -> bool {
        self.scope_literal_models
            .iter()
            .chain(&self.scope_exact_relay_models)
            .any(|model| model == id)
    }

    pub(super) async fn discovered_radius_catalog(
        &self,
    ) -> Option<std::sync::Arc<super::radius_catalog::Catalog>> {
        self.client.as_ref()?.discovered_radius_catalog().await
    }

    pub(super) fn needs_scope_discovery(&self, patterns: &[String]) -> bool {
        let catalog = std::slice::from_ref(self);
        let exact = |reference| !exact_scope_matches(reference, Some(self), catalog).is_empty();
        patterns
            .iter()
            .map(|pattern| pattern.trim())
            .filter(|pattern| !pattern.is_empty())
            .any(|pattern| {
                let base = thinking_suffix(pattern).map(|(model, _)| model);
                // Scope resolution checks literal IDs before expanding a glob.
                if pattern.contains(['*', '?', '[']) {
                    !exact(base.unwrap_or(pattern))
                } else {
                    !exact(pattern) && !base.is_some_and(exact)
                }
            })
    }

    pub(super) fn rank(&self, model: &str) -> f64 {
        self.ranks
            .get(model)
            .copied()
            .or_else(|| {
                self.llama_model(model)
                    .and_then(|metadata| metadata.rank)
                    .map(f64::from)
            })
            .unwrap_or_default()
    }

    pub(super) fn llama_model(
        &self,
        model: &str,
    ) -> Option<&super::operation_models::LlamaChatModel> {
        self.llama_chat.as_ref()?.models.get(model)
    }

    pub fn display_name<'a>(&'a self, model: &'a str) -> &'a str {
        self.aliases
            .iter()
            .find(|(id, _)| id == model)
            .map_or(model, |(_, name)| name)
    }

    pub async fn details(
        &self,
        models: &[String],
        args: &Cli,
    ) -> std::collections::BTreeMap<String, pi_rs::ollama::ModelDetails> {
        let mut details = if self.probe_details
            && let Some(client) = &self.client
        {
            client.model_details(models).await
        } else {
            Default::default()
        };
        for model in models {
            if let Some(router) = self.llama_model(model) {
                let detail = details.entry(model.clone()).or_default();
                detail.context_window = Some(router.context_window);
                detail.max_output_tokens = Some(router.context_window);
                detail.images = Some(router.images);
                detail.reasoning = Some(router.reasoning());
            }
            if let Some(metadata) = args.model_metadata(&self.provider, model) {
                metadata.apply(
                    args.model_profiles.model_adapter(&self.provider, model),
                    details.entry(model.clone()).or_default(),
                );
            }
        }
        details
    }
}

fn catalog_client(
    args: &Cli,
    provider: &Provider,
    models: &mut Vec<String>,
) -> Result<Option<super::providers::Client>> {
    if args.endpoint_for(provider).is_empty() {
        let has_model_endpoint = |model: &String| {
            args.model_profiles
                .model_endpoint(provider, model)
                .is_some_and(|endpoint| !endpoint.is_empty())
        };
        if models.iter().any(has_model_endpoint) {
            // Bundled and cached model IDs may have no route in this profile.
            models.retain(has_model_endpoint);
            return Ok(None);
        }
    }
    args.connect_provider(provider, None).map(Some)
}

pub(super) async fn anonymous_local_models(provider: &Provider, endpoint: &str) -> Vec<String> {
    if provider.adapter() == super::providers::Adapter::ChatCompletions
        && reqwest::Url::parse(endpoint)
            .is_ok_and(|url| matches!(url.host_str(), Some("127.0.0.1" | "[::1]")))
        && let Ok(client) = pi_rs::ollama::Ollama::new(endpoint, None)
    {
        return client.models().await.unwrap_or_default();
    }
    Vec::new()
}

#[derive(Clone, Copy)]
enum CatalogLookup {
    Selection(LlamaCachePolicy),
    Listing(LlamaCachePolicy),
    WorkspaceOllama,
}

pub async fn catalog(args: &Cli, provider: Provider, probe: bool) -> Result<Catalog> {
    catalog_with_lookup(
        args,
        provider,
        probe,
        CatalogLookup::Selection(LlamaCachePolicy::ReadWrite),
    )
    .await
}

pub(super) async fn listing_catalog(args: &Cli, provider: Provider, probe: bool) -> Result<Catalog> {
    catalog_with_lookup(
        args,
        provider,
        probe,
        CatalogLookup::Listing(LlamaCachePolicy::ReadWrite),
    )
    .await
}

async fn catalog_with_lookup(
    args: &Cli,
    provider: Provider,
    probe: bool,
    lookup: CatalogLookup,
) -> Result<Catalog> {
    if provider.is_google_ai_ultra() || provider.is_extension() {
        return connected_catalog_with_lookup(args, provider, false, lookup).await;
    }
    if args.model_profiles.warning().is_some() {
        if args.explicit_endpoint_for(&provider).is_some() {
            if probe {
                return connected_catalog_with_lookup(args, provider, true, lookup).await;
            }
            args.connect_provider(&provider, None)?;
        }
        let mut models = args.model_profiles.model_ids(&provider);
        if probe {
            for model in anonymous_local_models(&provider, args.endpoint_for(&provider)).await {
                if !models.contains(&model) {
                    models.push(model);
                }
            }
        }
        return Ok(Catalog::static_models(args, provider, models));
    }
    connected_catalog_with_lookup(args, provider, probe, lookup).await
}

pub(super) async fn connected_catalog(
    args: &Cli,
    provider: Provider,
    probe: bool,
) -> Result<Catalog> {
    connected_catalog_with_lookup(
        args,
        provider,
        probe,
        CatalogLookup::Selection(LlamaCachePolicy::ReadWrite),
    )
    .await
}

async fn connected_catalog_with_lookup(
    args: &Cli,
    provider: Provider,
    probe: bool,
    lookup: CatalogLookup,
) -> Result<Catalog> {
    let mut models = args.model_profiles.model_ids(&provider);
    if provider.is_google_ai_ultra() {
        args.model_profiles.check_google_ai_ultra_configuration()?;
        provider.check_google_ai_ultra_route(provider.adapter(), args.endpoint_for(&provider))?;
        return Ok(Catalog::static_models(args, provider, models));
    }
    if provider.is_extension() {
        return Ok(Catalog::static_models(args, provider, models));
    }
    let mut listing_args;
    let args = if matches!(lookup, CatalogLookup::Listing(_)) && provider.id() == "github-copilot" {
        // A sign-in saved since startup must be visible before client construction.
        listing_args = args.clone();
        args.copilot_listing_snapshot
            .refresh_keys(
                &super::config::agent_dir().join("auth.json"),
                &mut listing_args.model_keys,
            )
            .await;
        &listing_args
    } else {
        args
    };
    let client = catalog_client(args, &provider, &mut models)?;
    catalog_with_client(args, provider, probe, models, client, lookup).await
}

pub(super) async fn workspace_ollama_catalog(args: &Cli) -> Result<Catalog> {
    connected_catalog_with_lookup(args, Provider::Ollama, true, CatalogLookup::WorkspaceOllama)
        .await
}

pub(super) async fn workspace_relay_catalog(args: &Cli, provider: Provider) -> Result<Catalog> {
    let models = args.model_profiles.model_ids(&provider);
    let client = args.connect_workspace_relay_catalog(&provider)?;
    catalog_with_client(
        args,
        provider,
        true,
        models,
        Some(client),
        CatalogLookup::Selection(LlamaCachePolicy::ReadWrite),
    )
    .await
}

async fn catalog_with_client(
    args: &Cli,
    provider: Provider,
    probe: bool,
    mut models: Vec<String>,
    client: Option<super::providers::Client>,
    lookup: CatalogLookup,
) -> Result<Catalog> {
    // A generic relay's /models must not add models outside the list that
    // /models/user returned for this OpenRouter account.
    if provider.id() == "openrouter" && args.model_profiles.has_openrouter_catalog() {
        return Ok(Catalog::static_models(args, provider, models));
    }
    let (listing, llama_cache) = match lookup {
        CatalogLookup::Selection(cache) => (false, cache),
        CatalogLookup::Listing(cache) => (true, cache),
        CatalogLookup::WorkspaceOllama => (false, LlamaCachePolicy::ReadWrite),
    };
    let endpoint = args.endpoint_for(&provider);
    let credential = args.model_credential_for(&provider, endpoint);
    // Availability queries can use configured keys and local catalogs. Account
    // routes use the catalog data available before resolving the client.
    let allow_live = !listing
        || match credential.as_ref() {
            Some(Credential::AnthropicFederation(_)) => {
                // An explicit auth header takes precedence over federation.
                let (_, headers) = args.model_request_authorization(
                    &args.model_profiles,
                    &provider,
                    endpoint,
                    None,
                );
                headers
                    .anthropic_auth_without_refresh()
                    .await
                    .is_ok_and(|header| header.is_some())
            }
            Some(
                Credential::AnthropicOAuth
                | Credential::ChatGpt
                | Credential::Codex
                | Credential::Copilot
                | Credential::GoogleAiUltra
                | Credential::Kimi
                | Credential::Meta
                | Credential::Xai
                | Credential::VertexAdc(_)
                | Credential::BedrockProfile(_)
                | Credential::BedrockChain
                | Credential::ExtensionProvider,
            ) => false,
            None
            | Some(
                Credential::Literal(_)
                | Credential::Bearer(_)
                | Credential::Command(_)
                | Credential::StoredCommand(_)
                | Credential::Invalid,
            ) => true,
        };
    // Radius handles account sign-in inside PiMessages. Its non-probing
    // catalog path loads the account cache or the bundled catalog.
    let probe =
        probe && allow_live && (!listing || provider != Provider::Radius || credential.is_some());
    let client = client.map(|client| {
        if provider == Provider::Radius {
            client.with_context_probes(probe)
        } else {
            client
        }
    });
    let mut probe_details = false;
    let bundled = provider.id() == "azure"
        || (provider.id() == "cloudflare-ai-gateway"
            && super::cloudflare_gateway::Route::is_endpoint(args.endpoint_for(&provider)))
        || (provider.id() == "cloudflare-workers-ai"
            && super::model_profiles::cloudflare_workers_chat_account(
                args.endpoint_for(&provider),
            )
            .is_some())
        || super::builtin_chat::find(provider.id())
            .is_some_and(|builtin| builtin.is_default_endpoint(args.endpoint_for(&provider)));
    let mut advertised_models = None;
    let timing = super::startup_timing_start();
    let llama_chat = super::operation_models::llama_chat_models(
        args,
        &provider,
        args.endpoint_for(&provider),
        probe,
        llama_cache,
    )
    .await;
    super::startup_timing_elapsed(&format!("catalog_llama_{}", provider.id()), timing);
    if let Some(discovered) = &llama_chat {
        let mut seen: std::collections::BTreeSet<_> = models.iter().cloned().collect();
        models.extend(
            discovered
                .models
                .keys()
                .filter(|id| seen.insert((*id).clone()))
                .cloned(),
        );
        advertised_models = Some(discovered.models.keys().cloned().collect());
    } else if let Some(client) = &client
        && allow_live
        && ((probe && !bundled) || provider == Provider::Radius)
    {
        let timing = super::startup_timing_start();
        let discovered = client.models(args.model_profiles.azure_api_version()).await;
        super::startup_timing_elapsed(&format!("catalog_models_{}", provider.id()), timing);
        match discovered {
            Ok(discovered) => {
                let mut seen: std::collections::BTreeSet<_> = models.iter().cloned().collect();
                models.extend(
                    discovered
                        .iter()
                        .filter(|id| seen.insert((*id).clone()))
                        .cloned(),
                );
                advertised_models = Some(discovered);
                probe_details = args.model_profiles.warning().is_none();
            }
            Err(error) if models.is_empty() || matches!(lookup, CatalogLookup::WorkspaceOllama) => {
                return Err(error);
            }
            Err(_) => {}
        }
    }
    if !allow_live {
        // Retain the models already discovered for this provider at startup.
        let mut seen: std::collections::BTreeSet<_> = models.iter().cloned().collect();
        models.extend(
            args.discovered_models
                .iter()
                .filter(|(id, model)| id == provider.id() && seen.insert(model.clone()))
                .map(|(_, model)| model.clone()),
        );
    }
    if matches!(credential, Some(Credential::Copilot)) {
        let current;
        let keys = if listing {
            &args.model_keys
        } else {
            current = super::model_auth::Keys::load_async().await?;
            &current
        };
        if let Some(available) = keys.available_model_ids(&provider, endpoint) {
            models.retain(|model| available.contains(model));
        }
    }
    let mut aliases = aliases(&args.model_profiles, &provider, &models);
    let configured: std::collections::HashSet<_> =
        aliases.iter().map(|(id, _)| id.clone()).collect();
    aliases.extend(
        client
            .iter()
            .flat_map(super::providers::Client::aliases)
            .filter(|(id, _)| !configured.contains(id)),
    );
    let ranks = catalog_ranks(&args.model_profiles, &provider, &models);
    Ok(Catalog {
        provider,
        client,
        models,
        scope_literal_models: Vec::new(),
        scope_exact_relay_models: Vec::new(),
        aliases,
        ranks,
        llama_chat,
        probe_details,
        advertised_models,
    })
}

pub async fn catalogs(args: &Cli, automatic: bool) -> Result<Vec<Catalog>> {
    catalogs_with_llama_cache(
        args,
        automatic,
        LlamaCachePolicy::ReadWrite,
    )
    .await
}

pub(super) async fn catalogs_with_llama_cache(
    args: &Cli,
    automatic: bool,
    llama_cache: LlamaCachePolicy,
) -> Result<Vec<Catalog>> {
    query_catalogs(args, automatic, CatalogLookup::Selection(llama_cache)).await
}

pub(super) async fn listing_catalogs(
    args: &Cli,
    automatic: bool,
    llama_cache: LlamaCachePolicy,
) -> Result<Vec<Catalog>> {
    query_catalogs(args, automatic, CatalogLookup::Listing(llama_cache)).await
}

async fn query_catalogs(args: &Cli, automatic: bool, lookup: CatalogLookup) -> Result<Vec<Catalog>> {
    let timing = super::startup_timing_start();
    let providers = std::iter::once(args.provider.clone()).chain(
        args.model_profiles
            .providers()
            .filter(|provider| *provider != args.provider),
    );
    let discovered = futures_util::future::join_all(providers.filter_map(|provider| {
        let endpoint = args.endpoint_for(&provider);
        let probe = !automatic || args.allow_endpoint_probes(endpoint);
        (probe
            || provider == Provider::Radius
            || (provider.id() == "llama.cpp"
                && args.model_profiles.llama_router(endpoint).is_some())
            || !args.model_profiles.model_ids(&provider).is_empty())
        .then_some(catalog_with_lookup(args, provider, probe, lookup))
    }))
    .await;
    super::startup_timing_elapsed("query_catalogs", timing);
    let mut catalogs = Vec::new();
    let mut first_error = None;
    for entry in discovered {
        match entry {
            Ok(catalog) => catalogs.push(catalog),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    if catalogs.is_empty()
        && (!automatic || !args.offline)
        && let Some(error) = first_error
    {
        return Err(error);
    }
    Ok(catalogs)
}

pub(super) fn discover_models<T: Send + 'static, F: std::future::Future<Output = Result<T>>>(
    query: impl FnOnce() -> F + Send + 'static,
) -> Result<T> {
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(query())
    })
    .join()
    .map_err(|_| Error::Config("model discovery worker stopped".into()))?
}

pub(super) fn available_provider_count(catalogs: &[Catalog]) -> usize {
    catalogs
        .iter()
        .filter(|catalog| !catalog.models.is_empty())
        .map(|catalog| catalog.provider.id())
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

/// Rebuild a workspace scope from the catalog data already available locally.
pub(super) fn cached_catalogs(args: &Cli) -> Vec<Catalog> {
    local_catalogs(args, true)
}

pub(super) fn configured_model_references(args: &Cli) -> Vec<String> {
    local_catalogs(args, false)
        .into_iter()
        .flat_map(|catalog| {
            catalog
                .models
                .into_iter()
                .map(move |model| format!("{}/{model}", catalog.provider.id()))
        })
        .collect()
}

fn local_catalogs(args: &Cli, include_workspace_models: bool) -> Vec<Catalog> {
    let providers = std::iter::once(args.provider.clone()).chain(
        args.model_profiles
            .providers()
            .filter(|provider| *provider != args.provider),
    );
    providers
        .filter_map(|provider| {
            let mut models = args.model_profiles.model_ids(&provider);
            if provider.is_google_ai_ultra() {
                return (!models.is_empty()
                    && args
                        .model_profiles
                        .check_google_ai_ultra_configuration()
                        .is_ok()
                    && provider
                        .check_google_ai_ultra_route(
                            provider.adapter(),
                            args.endpoint_for(&provider),
                        )
                        .is_ok())
                .then(|| Catalog::static_models(args, provider, models));
            }
            if provider.is_extension() {
                return (!models.is_empty()
                    && args
                        .model_profiles
                        .extension_provider(provider.id())
                        .is_some())
                .then(|| Catalog::static_models(args, provider, models));
            }
            if include_workspace_models
                && provider == Provider::Ollama
                && let Some(catalog) = args.stored_catalog(&provider)
            {
                for model in catalog.models.iter().flatten() {
                    if !models.contains(model)
                        && args.model_endpoint_for(&provider, Some(model))
                            == args.endpoint_for(&provider)
                    {
                        models.push(model.clone());
                    }
                }
            } else if include_workspace_models
                && is_qwen_token_plan(&provider)
                && let Some(advertised) = args.advertised_models(&provider)
            {
                for model in advertised {
                    if !models.contains(model) {
                        models.push(model.clone());
                    }
                }
            } else if include_workspace_models
                && !(provider.id() == "openrouter" && args.model_profiles.has_openrouter_catalog())
            {
                for model in args
                    .discovered_models
                    .iter()
                    .filter(|(id, _)| id == provider.id())
                    .map(|(_, model)| model)
                    .chain(
                        args.model_scope
                            .iter()
                            .filter(|choice| choice.provider == provider)
                            // An unconfirmed saved Qwen ID may be in the scope.
                            // Confirmed IDs are already in discovered_models.
                            .filter(|choice| {
                                !(is_qwen_token_plan(&provider)
                                    && is_unconfigured_retired_builtin_model(
                                        &args.model_profiles,
                                        &provider,
                                        &choice.model,
                                    ))
                            })
                            .map(|choice| &choice.model),
                    )
                {
                    if !models.contains(model) {
                        models.push(model.clone());
                    }
                }
            }
            let client = catalog_client(args, &provider, &mut models).ok()?;
            let endpoint = args.endpoint_for(&provider);
            if matches!(
                args.model_credential_for(&provider, endpoint),
                Some(super::model_auth::Credential::Copilot)
            ) && let Some(available) = args.model_keys.available_model_ids(&provider, endpoint)
            {
                models.retain(|model| available.contains(model));
            }
            if models.is_empty() {
                return None;
            }
            let aliases = aliases(&args.model_profiles, &provider, &models);
            let ranks = catalog_ranks(&args.model_profiles, &provider, &models);
            let llama_chat = args
                .llama_chat_catalog
                .as_ref()
                .filter(|catalog| catalog.matches(args, &provider, args.endpoint_for(&provider)))
                .cloned();
            Some(Catalog {
                provider,
                client,
                models,
                scope_literal_models: Vec::new(),
                scope_exact_relay_models: Vec::new(),
                aliases,
                ranks,
                llama_chat,
                probe_details: false,
                advertised_models: None,
            })
        })
        .collect()
}

fn catalog_ranks(
    profiles: &super::model_profiles::Profiles,
    provider: &Provider,
    models: &[String],
) -> BTreeMap<String, f64> {
    models
        .iter()
        .filter_map(|model| {
            let rank = profiles.model_rank(provider, model);
            (rank != 0.0).then(|| (model.clone(), rank))
        })
        .collect()
}

fn exact_scope_matches<'a>(
    model: &str,
    qualified: Option<&'a Catalog>,
    catalogs: &'a [Catalog],
) -> Vec<(&'a Catalog, &'a str)> {
    if let Some(catalog) = qualified {
        let id = unqualified(model, catalog.provider.id());
        if let Some(matched) = catalog.exact_scope_id(id) {
            return vec![(catalog, matched.as_str())];
        }
    }
    catalogs
        .iter()
        .filter_map(|catalog| {
            catalog
                .exact_scope_id(model)
                .map(|id| (catalog, id.as_str()))
        })
        .collect()
}

fn add_scoped_choice(
    selected: &mut Vec<ScopedChoice>,
    provider: &Provider,
    model: String,
    thinking: Option<String>,
) {
    if !selected
        .iter()
        .any(|choice| &choice.provider == provider && choice.model == model)
    {
        selected.push(ScopedChoice {
            provider: provider.clone(),
            model,
            thinking,
        });
    }
}

fn add_scope_matches(
    pattern: &str,
    matches: Vec<(&Catalog, &str)>,
    thinking: Option<&str>,
    selected: &mut Vec<ScopedChoice>,
    warnings: &mut Vec<String>,
) {
    if matches.len() > 1 {
        let mut providers: Vec<_> = matches
            .iter()
            .map(|(catalog, _)| catalog.provider.id())
            .collect();
        providers.sort_unstable();
        warnings.push(format!(
            "Pattern \"{pattern}\" matches several providers: {}. Use provider/id to choose one.",
            providers.join(", ")
        ));
    }
    for (catalog, model) in matches {
        add_scoped_choice(
            selected,
            &catalog.provider,
            model.to_owned(),
            thinking.map(str::to_owned),
        );
    }
}

fn exact_scope_alias<'a>(
    reference: &str,
    catalogs: &'a [Catalog],
) -> Option<(&'a Catalog, &'a str)> {
    let exact = catalogs.iter().find_map(|catalog| {
        catalog
            .aliases
            .iter()
            .find(|(_, name)| name.eq_ignore_ascii_case(reference))
            .map(|(id, _)| (catalog, id.as_str()))
    })?;
    // The native whole-name shortcut only applies when rank cannot affect this search.
    let query = reference.to_lowercase();
    let ranked = catalogs.iter().any(|catalog| {
        catalog
            .ranks
            .keys()
            .any(|id| fuzzy_model_matches(id, Some(catalog.display_name(id)), &query))
    });
    (!ranked).then_some(exact)
}

fn fuzzy_scope_matches<'a>(
    reference: &str,
    catalogs: &'a [Catalog],
) -> Vec<(&'a Catalog, &'a str)> {
    let query = reference.to_lowercase();
    if query.is_empty() {
        return Vec::new();
    }
    let fuzzy: Vec<_> = catalogs
        .iter()
        .flat_map(|catalog| {
            catalog
                .models
                .iter()
                .filter(|id| fuzzy_model_matches(id, Some(catalog.display_name(id)), &query))
                .map(move |id| (catalog, id.as_str()))
        })
        .collect();
    let locale = super::locale::select(|name| std::env::var(name).ok());
    let collator = super::locale::collator(&locale).ok();
    let Some((_, best)) = fuzzy
        .iter()
        .max_by(|(left_catalog, left), (right_catalog, right)| {
            compare_rank(right_catalog.rank(right), left_catalog.rank(left)).then_with(|| {
                compare_fuzzy_ids(left, right, |left, right| {
                    collator
                        .as_ref()
                        .map_or_else(|| left.cmp(right), |collator| collator.compare(left, right))
                })
            })
        })
        .copied()
    else {
        return Vec::new();
    };
    fuzzy
        .into_iter()
        .filter(|(_, model)| *model == best)
        .collect()
}

fn add_bare_scope(
    pattern: &str,
    catalogs: &[Catalog],
    selected: &mut Vec<ScopedChoice>,
    warnings: &mut Vec<String>,
) {
    let mut reference = pattern;
    let mut thinking = None;
    let mut invalid = None;
    loop {
        let mut matches = exact_scope_matches(reference, None, catalogs);
        let parsed_level = thinking_suffix(reference);
        if matches.is_empty()
            && let Some((base, level)) = parsed_level
        {
            matches = exact_scope_matches(base, None, catalogs);
            if !matches.is_empty() {
                thinking.get_or_insert(level);
            }
        }
        if matches.is_empty() {
            if let Some(alias) = exact_scope_alias(reference, catalogs) {
                matches.push(alias);
            } else if let Some((base, level)) = parsed_level
                && let Some(alias) = exact_scope_alias(base, catalogs)
            {
                matches.push(alias);
                thinking.get_or_insert(level);
            } else {
                matches = fuzzy_scope_matches(reference, catalogs);
            }
        }
        if !matches.is_empty() {
            if let Some(suffix) = invalid {
                warnings.push(format!("Invalid thinking level \"{suffix}\" in pattern \"{pattern}\". Using default instead."));
                thinking = None;
            }
            add_scope_matches(pattern, matches, thinking, selected, warnings);
            return;
        }
        if let Some((base, level)) = thinking_suffix(reference) {
            thinking.get_or_insert(level);
            reference = base;
        } else if let Some((base, suffix)) = reference
            .rsplit_once(':')
            .filter(|(base, _)| !base.is_empty())
        {
            invalid.get_or_insert(suffix);
            reference = base;
        } else {
            warnings.push(format!("No models match pattern \"{pattern}\""));
            return;
        }
    }
}

pub(super) fn catalogs_from_references(args: &Cli, references: &[String]) -> Vec<Catalog> {
    let mut groups: Vec<(Provider, Vec<String>)> = Vec::new();
    for reference in references {
        let Some((provider, model)) = qualified_model(reference, &args.model_profiles) else {
            continue;
        };
        if let Some((_, models)) = groups.iter_mut().find(|(known, _)| *known == provider) {
            models.push(model.to_owned());
        } else {
            groups.push((provider, vec![model.to_owned()]));
        }
    }
    groups
        .into_iter()
        .map(|(provider, models)| Catalog::static_models(args, provider, models))
        .collect()
}

pub fn scoped_choices<'a>(
    patterns: impl IntoIterator<Item = &'a str>,
    catalogs: &[Catalog],
) -> (Vec<ScopedChoice>, Vec<String>) {
    let mut selected: Vec<ScopedChoice> = Vec::new();
    let mut warnings = Vec::new();
    for pattern in patterns
        .into_iter()
        .map(str::trim)
        .filter(|pattern| !pattern.is_empty())
    {
        let glob = pattern.contains(['*', '?', '[']);
        let qualified = pattern.split_once('/').and_then(|(prefix, _)| {
            catalogs
                .iter()
                .find(|catalog| prefix.eq_ignore_ascii_case(catalog.provider.id()))
        });
        if !glob && qualified.is_none() {
            add_bare_scope(pattern, catalogs, &mut selected, &mut warnings);
            continue;
        }
        let suffix = thinking_suffix(pattern);
        // Pi strips the suffix before testing a glob-like pattern for a literal ID.
        let (mut exact, mut thinking) = if glob {
            let (model, level) =
                suffix.map_or((pattern, None), |(base, level)| (base, Some(level)));
            (exact_scope_matches(model, qualified, catalogs), level)
        } else {
            (exact_scope_matches(pattern, qualified, catalogs), None)
        };
        if let Some((model, level)) = suffix.filter(|_| exact.is_empty() && !glob) {
            exact = exact_scope_matches(model, qualified, catalogs);
            thinking = Some(level);
        }
        if !exact.is_empty() {
            add_scope_matches(pattern, exact, thinking, &mut selected, &mut warnings);
            continue;
        }
        let mut matched = false;
        for catalog in catalogs
            .iter()
            .filter(|catalog| qualified.is_none_or(|named| named.provider == catalog.provider))
        {
            let resolved = scope(
                [pattern],
                &catalog.models,
                &catalog.aliases,
                catalog.provider.id(),
                |id| catalog.rank(id),
                |reference| {
                    catalog
                        .exact_scope_id(unqualified(reference, catalog.provider.id()))
                        .or_else(|| catalog.exact_scope_id(reference))
                },
            );
            if resolved.choices.is_empty() {
                continue;
            }
            matched = true;
            warnings.extend(resolved.warnings);
            for choice in resolved.choices {
                add_scoped_choice(
                    &mut selected,
                    &catalog.provider,
                    choice.model,
                    choice.thinking,
                );
            }
            if !glob {
                break;
            }
        }
        if !matched {
            warnings.push(format!("No models match pattern \"{pattern}\""));
        }
    }
    (selected, warnings)
}

fn bedrock_environment_configured(present: impl Fn(&str) -> bool) -> bool {
    [
        "AWS_PROFILE",
        "AWS_BEARER_TOKEN_BEDROCK",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
    ]
    .into_iter()
    .any(&present)
        || (present("AWS_ACCESS_KEY_ID") && present("AWS_SECRET_ACCESS_KEY"))
}

/// Resolve a known CLI model before an inline key is bound to a provider.
pub fn cli_catalog_model(args: &Cli, value: &str, inline: bool) -> Result<Option<ScopedChoice>> {
    let ambient_bedrock = bedrock_environment_configured(|name| {
        std::env::var_os(name).is_some_and(|value| !value.is_empty())
    });
    resolve_cli_catalog_model(args, value, inline, ambient_bedrock)
}

fn resolve_cli_catalog_model(
    args: &Cli,
    value: &str,
    inline: bool,
    ambient_bedrock: bool,
) -> Result<Option<ScopedChoice>> {
    struct Match {
        choice: ScopedChoice,
        named: bool,
        authenticated: bool,
        bedrock_chain: bool,
        rank: f64,
    }

    let profiles = &args.model_profiles;
    let value = value.trim();
    let suffix = thinking_suffix(value).map(|(id, level)| (id, Some(level)));
    let catalogs: Vec<_> = profiles
        .providers()
        .map(|provider| {
            let models = profiles.model_ids(&provider);
            (provider, models)
        })
        .collect();
    for (reference, thinking) in std::iter::once((value, None)).chain(suffix) {
        let named = qualified_model(reference, profiles);
        let route_auth = |provider: &Provider, id: &str, include_explicit_header: bool| {
            let endpoint = profiles
                .model_endpoint(provider, id)
                .unwrap_or_else(|| profiles.endpoint(provider));
            let credential = args.configured_model_credential(provider, endpoint);
            let adapter = profiles.model_adapter(provider, id);
            let bedrock_chain = *provider == Provider::Bedrock
                && endpoint.is_empty()
                && adapter == super::providers::Adapter::Bedrock
                && credential.is_none();
            let authenticated = !inline
                && match credential {
                    Some(credential) => {
                        !matches!(credential, super::model_auth::Credential::Invalid)
                    }
                    None => {
                        *provider == Provider::Ollama
                            || (bedrock_chain && ambient_bedrock)
                            || (include_explicit_header
                                && adapter == super::providers::Adapter::ChatCompletions
                                && !endpoint.is_empty()
                                && provider.required_chat_key_env(endpoint).is_none()
                                && profiles
                                    .header_settings(provider, endpoint, Some(id))
                                    .with_environment(
                                        args.model_keys.environment(provider, endpoint, profiles),
                                    )
                                    .has_explicit_authorization())
                    }
                };
            (authenticated, bedrock_chain)
        };
        let candidate = |provider: &Provider, id: String, named: bool, qualified_fuzzy: bool| {
            let (authenticated, bedrock_chain) = route_auth(provider, &id, qualified_fuzzy);
            let rank = profiles.model_rank(provider, &id);
            Match {
                choice: ScopedChoice {
                    provider: provider.clone(),
                    model: id,
                    thinking: thinking.map(str::to_owned),
                },
                named,
                authenticated,
                bedrock_chain,
                rank,
            }
        };
        let mut matches = Vec::new();
        for (provider, models) in &catalogs {
            let explicit = named.as_ref().filter(|(named, _)| provider == named);
            // Exact retired IDs still participate in explicit resolution and
            // credential precedence without appearing in discovery or fuzzy matches.
            let exact_id = |id: &str| {
                models
                    .iter()
                    .find(|model| model.eq_ignore_ascii_case(id))
                    .cloned()
                    .or_else(|| {
                        retired_builtin_model_id(provider, id).map(|canonical| {
                            if args.is_retired_qwen_relay_model(provider, id) {
                                id.to_owned()
                            } else {
                                canonical.to_owned()
                            }
                        })
                    })
            };
            let known = explicit
                .and_then(|(_, id)| exact_id(id))
                .or_else(|| exact_id(reference));
            let qualified_fuzzy = known.is_none() && explicit.is_some();
            let id = known.or_else(|| {
                let (_, id) = explicit?;
                let names = aliases(profiles, provider, models);
                provider_fuzzy_match(
                    id,
                    models,
                    &names,
                    provider.id(),
                    |id| profiles.model_rank(provider, id),
                    |id| route_auth(provider, id, true).0,
                )
                .cloned()
            });
            if let Some(id) = id {
                matches.push(candidate(provider, id, explicit.is_some(), qualified_fuzzy));
            }
        }
        if matches.is_empty() {
            let query = reference.to_lowercase();
            if query.is_empty() {
                continue;
            }
            // Pi treats display names as fuzzy matches, even when the whole
            // name matches. Only literal IDs receive exact precedence here.
            let mut fuzzy = Vec::new();
            for (provider, models) in &catalogs {
                fuzzy.extend(models.iter().filter_map(|id| {
                    let metadata = profiles.model(provider, id);
                    let name = metadata.as_ref().and_then(|model| model.name.as_deref());
                    let matched = fuzzy_model_matches(id, name, &query);
                    matched.then(|| candidate(provider, id.clone(), false, false))
                }));
            }
            let Some(first) = fuzzy.first() else {
                continue;
            };
            let multiple_providers = fuzzy
                .iter()
                .any(|candidate| candidate.choice.provider != first.choice.provider);
            if multiple_providers && fuzzy.iter().any(|candidate| candidate.authenticated) {
                fuzzy.retain(|candidate| candidate.authenticated);
            }
            let locale = super::locale::select(|name| std::env::var(name).ok());
            let collator = super::locale::collator(&locale).map_err(|error| {
                Error::Config(format!("Cannot initialize model collation: {error}"))
            })?;
            let best = fuzzy
                .iter()
                .max_by(|left, right| {
                    compare_rank(right.rank, left.rank).then_with(|| {
                        compare_fuzzy_ids(&left.choice.model, &right.choice.model, |left, right| {
                            collator.compare(left, right)
                        })
                    })
                })
                .expect("nonempty fuzzy candidates")
                .choice
                .model
                .clone();
            matches = fuzzy
                .into_iter()
                .filter(|candidate| candidate.choice.model == best)
                .collect();
        }
        let usable_count = matches.iter().filter(|model| model.authenticated).count();
        if matches.len() == 1 {
            return Ok(matches.pop().map(|model| model.choice));
        }
        if let Some(model) = matches
            .iter()
            .find(|model| model.named && (model.authenticated || usable_count == 0))
            .or_else(|| {
                matches
                    .iter()
                    .find(|model| model.authenticated && usable_count == 1)
            })
        {
            return Ok(Some(model.choice.clone()));
        }
        // The native default may use the SDK chain even when no startup
        // credential is visible. It cannot overrule evidence of usable auth.
        if !inline
            && usable_count == 0
            && args
                .settings
                .string("defaultProvider")
                .is_some_and(|id| id.eq_ignore_ascii_case(Provider::Bedrock.id()))
            && let Some(model) = matches.iter().find(|model| model.bedrock_chain)
        {
            return Ok(Some(model.choice.clone()));
        }
        let mut names: Vec<_> = matches
            .iter()
            .map(|model| model.choice.qualified())
            .collect();
        names.sort_unstable();
        let hint = if inline {
            "--api-key does not choose a provider."
        } else if usable_count == 0 {
            "No matching provider is authenticated."
        } else {
            "More than one matching provider is authenticated."
        };
        return Err(Error::Config(format!(
            "Model \"{value}\" is ambiguous across providers: {}. {hint} Use --provider or provider/model.",
            names.join(", ")
        )));
    }
    Ok(None)
}

pub fn split_with_profiles(
    value: &str,
    available: &[String],
    provider: &Provider,
    profiles: &super::model_profiles::Profiles,
) -> Result<Choice> {
    let mut ids = available.to_vec();
    for id in profiles.model_ids(provider) {
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    let named = unqualified(value, provider.id());
    let id = thinking_suffix(named).map_or(named, |(id, _)| id);
    if let Some(canonical) = retired_builtin_model_id(provider, id)
        && !ids.iter().any(|model| model.eq_ignore_ascii_case(id))
    {
        // Keep an exact retired ID ahead of any successor's partial match.
        ids.push(canonical.to_owned());
    }
    let aliases = aliases(profiles, provider, &ids);
    split(value, &ids, &aliases, provider.id(), |id| {
        profiles.model_rank(provider, id)
    })
}

pub(super) fn fuzzy_profile_model(
    value: &str,
    ids: &[String],
    provider: &Provider,
    profiles: &super::model_profiles::Profiles,
) -> Option<String> {
    provider_fuzzy_match(
        value,
        ids,
        &aliases(profiles, provider, ids),
        provider.id(),
        |id| profiles.model_rank(provider, id),
        |_| true,
    )
    .cloned()
}

fn aliases(
    profiles: &super::model_profiles::Profiles,
    provider: &Provider,
    ids: &[String],
) -> Vec<(String, String)> {
    ids.iter()
        .filter_map(|id| {
            let name = profiles.model(provider, id)?.name?;
            (name != *id).then(|| (id.clone(), name))
        })
        .collect()
}

fn search_ids(ids: &[String], aliases: &[(String, String)]) -> Vec<String> {
    ids.iter()
        .chain(aliases.iter().map(|(_, alias)| alias))
        .cloned()
        .collect()
}

fn canonical_id<'a>(model: &'a str, ids: &[String], aliases: &'a [(String, String)]) -> &'a str {
    if ids.iter().any(|id| id == model) {
        return model;
    }
    aliases
        .iter()
        .find_map(|(id, alias)| (alias == model).then_some(id.as_str()))
        .unwrap_or(model)
}

fn canonical(model: String, ids: &[String], aliases: &[(String, String)]) -> String {
    let id = canonical_id(&model, ids, aliases);
    if id == model { model } else { id.to_owned() }
}

pub(super) fn keeps_relay_catalog(args: &Cli, provider: &Provider) -> bool {
    args.model_profiles.warning().is_none()
        && is_qwen_token_plan(provider)
        && args.retirement_requires_relay_catalog(provider)
}

pub(super) fn restorable_catalog(
    args: &Cli,
    catalog: &Catalog,
    generation: u64,
) -> Option<CompleteCatalog> {
    if catalog.provider == Provider::Ollama {
        args.complete_catalog(catalog, generation)
    } else {
        keeps_relay_catalog(args, &catalog.provider)
            .then(|| args.complete_catalog(catalog, generation))
            .flatten()
    }
}

pub(super) fn available_catalog_model<'a>(
    args: &'a Cli,
    provider: &Provider,
    model: &'a str,
) -> Option<&'a str> {
    if provider != &Provider::Ollama && !keeps_relay_catalog(args, provider) {
        return Some(model);
    }
    let Some(advertised) = args.advertised_models(provider) else {
        return Some(model);
    };
    // A provider-wide list only governs models on its own route.
    if advertised.iter().any(|id| id == model)
        || args
            .model_profiles
            .configured_model_ids(provider)
            .any(|id| id == model)
        || !args.models_share_catalog_route(provider, Some(model), None)
    {
        return Some(model);
    }
    if provider == &Provider::Ollama {
        return None;
    }
    args.unique_qwen_relay_spelling(provider, model, advertised)
}

fn retired_scope_alias(
    args: &Cli,
    choice: &ScopedChoice,
    catalogs: &mut Option<Vec<Catalog>>,
) -> Option<RelayModelOverride> {
    let provider = &choice.provider;
    let model = &choice.model;
    if !args.is_retired_qwen_relay_model(provider, model)
        || !args.advertised_models(provider)?.contains(model)
    {
        return None;
    }

    // Resolve the full pattern before interpreting any thinking suffix.
    // Another model can have a literal ID such as "model:low".
    let catalogs = catalogs.get_or_insert_with(|| cached_catalogs(args));
    let mut references = args.model_scope_patterns.iter().filter_map(|pattern| {
        let pattern = pattern.trim();
        let applies = scoped_choices([pattern], catalogs)
            .0
            .iter()
            .any(|candidate| candidate.provider == *provider && candidate.model == *model);
        if !applies {
            return None;
        }
        let id = unqualified(pattern, provider.id());
        Some(if id.eq_ignore_ascii_case(model) {
            id
        } else {
            thinking_suffix(id).map_or(id, |(base, _)| base)
        })
    });
    // The first match owns the scope position. A separate exact reference
    // still gives the advertised spelling priority over a folded alias.
    let saved = references.next()?;
    if !saved.eq_ignore_ascii_case(model) || saved == model || references.any(|id| id == model) {
        return None;
    }
    args.qwen_relay_alias(provider, saved)
        .filter(|alias| alias.advertised == *model)
}

#[derive(Default)]
pub(super) struct CycleCandidates {
    pub(super) choices: Vec<ScopedChoice>,
    pub(super) relay_overrides: Vec<RelayModelOverride>,
}

impl CycleCandidates {
    pub(super) fn for_scope(args: &Cli) -> Self {
        let mut candidates = Self::default();
        candidates.extend_scope(args, &args.model_scope);
        candidates
    }

    fn extend_scope(&mut self, args: &Cli, scope: &[ScopedChoice]) {
        let mut catalogs = None;
        for choice in scope {
            let Some(model) = available_catalog_model(args, &choice.provider, &choice.model) else {
                continue;
            };
            let mut candidate = choice.clone();
            if model != choice.model {
                // An exact scope entry keeps its own position and thinking level.
                if scope
                    .iter()
                    .chain(&self.choices)
                    .any(|entry| entry.provider == choice.provider && entry.model == model)
                {
                    continue;
                }
                self.relay_overrides.extend(args.relay_model_override(
                    &choice.provider,
                    &choice.model,
                    model,
                ));
                candidate.model = model.to_owned();
            } else if let Some(alias) = retired_scope_alias(args, choice, &mut catalogs)
                && !scope
                    .iter()
                    .any(|entry| entry.provider == choice.provider && entry.model == alias.saved)
            {
                self.relay_overrides.push(alias);
            }
            self.choices.push(candidate);
        }
    }

    pub(super) fn filter_destination(&mut self, args: &Cli, target: Option<Cli>) {
        if !self
            .choices
            .iter()
            .any(|choice| choice.provider.id() == "openrouter")
        {
            return;
        }
        if let Some(target) = target {
            openrouter_catalog::filter_cycle_candidates_for_catalog(
                args,
                target,
                &mut self.choices,
            );
        } else {
            openrouter_catalog::filter_cycle_candidates(args, &mut self.choices);
        }
        if args.has_model_scope() && !args.model_scope_patterns.is_empty() {
            // Re-resolving a bare pattern can add a different provider. Its
            // route and advertised spelling still govern the replacement.
            let refreshed = std::mem::take(&mut self.choices);
            self.extend_scope(args, &refreshed);
        }
    }

    pub(super) fn next(&self, args: &Cli, reverse: bool) -> Option<ScopedChoice> {
        // Keep the session's saved slot when the relay reverts to its original
        // spelling. A distinct, exact advertised choice still takes precedence.
        let current = if self
            .choices
            .iter()
            .any(|choice| choice.provider == args.provider && choice.model == args.model)
        {
            args.model.as_str()
        } else {
            let saved = args.recorded_model();
            self.relay_overrides
                .iter()
                .find(|alias| alias.provider == args.provider.id() && alias.saved == saved)
                .map_or(saved, |alias| alias.advertised.as_str())
        };
        next_model_from(args, (&args.provider, current), &self.choices, reverse)
    }

    pub(super) fn prepare(
        mut self,
        args: &Cli,
        reverse: bool,
        mode: ModelChangeMode,
        check_cancelled: impl Fn() -> Result<()>,
    ) -> Result<Option<Cli>> {
        self.filter_destination(args, None);
        let mut route_error = None;
        loop {
            check_cancelled()?;
            let Some(next) = self.next(args, reverse) else {
                return route_error.map_or(Ok(None), Err);
            };
            let relay_override = self
                .relay_overrides
                .iter()
                .find(|alias| {
                    alias.provider == next.provider.id() && alias.advertised == next.model
                })
                .cloned();
            let prepared = args.prepare_model_change_with_relay_override(
                next.provider.clone(),
                next.model.clone(),
                next.thinking.clone(),
                pi_rs::ModelSelectSource::Cycle,
                mode,
                relay_override,
            );
            check_cancelled()?;
            match prepared {
                Ok(selected) if next.in_openrouter_catalog(&selected) => return Ok(Some(selected)),
                // Preparing the destination can discover an account catalog.
                Ok(selected) if args.has_model_scope() => {
                    self.filter_destination(args, Some(selected));
                }
                Ok(_) => {}
                Err(error @ Error::Config(_)) if next.provider.id() == "openrouter" => {
                    route_error.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
            self.choices
                .retain(|choice| choice.provider != next.provider || choice.model != next.model);
        }
    }
}

#[cfg(test)]
pub fn next_model(args: &Cli, available: &[ScopedChoice], reverse: bool) -> Option<ScopedChoice> {
    next_model_from(args, (&args.provider, &args.model), available, reverse)
}

pub(super) fn next_model_from(
    args: &Cli,
    current: (&Provider, &str),
    available: &[ScopedChoice],
    reverse: bool,
) -> Option<ScopedChoice> {
    let available: Vec<_> = available
        .iter()
        .filter(|choice| {
            choice.in_openrouter_catalog(args)
                && args.saved_model_route_available(&choice.provider, &choice.model)
        })
        .collect();
    let count = available.len();
    let current = available
        .iter()
        .position(|model| (&model.provider, model.model.as_str()) == current);
    let next = match current {
        None if reverse => available.last(),
        None => available.first(),
        Some(_) if count == 1 => None,
        Some(index) if reverse => available.get((index + count - 1) % count),
        Some(index) => available.get((index + 1) % count),
    };
    next.map(|&choice| choice.clone())
}
pub(super) fn unqualified<'a>(value: &'a str, provider: &str) -> &'a str {
    let value = value.trim();
    value
        .split_once('/')
        .filter(|(prefix, _)| prefix.eq_ignore_ascii_case(provider))
        .map_or(value, |(_, model)| model.trim())
}

pub(super) fn exact<T: AsRef<str>>(
    value: &str,
    available: impl IntoIterator<Item = T>,
    provider: &str,
) -> Option<T> {
    let value = value.trim();
    let named = unqualified(value, provider);
    let mut full_match = None;
    for model in available {
        let id = model.as_ref();
        if id.eq_ignore_ascii_case(named) {
            return Some(model);
        }
        if full_match.is_none() && id.eq_ignore_ascii_case(value) {
            full_match = Some(model);
        }
    }
    full_match
}

pub(super) fn thinking_suffix(value: &str) -> Option<(&str, &str)> {
    let (model, thinking) = value.rsplit_once(':')?;
    (!model.is_empty()
        && matches!(
            thinking,
            "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
        ))
    .then_some((model, thinking))
}

fn is_alias(model: &str) -> bool {
    !model.rsplit_once('-').is_some_and(|(_, suffix)| {
        suffix.len() == 8 && suffix.bytes().all(|byte| byte.is_ascii_digit())
    })
}

fn fuzzy_model_matches(id: &str, name: Option<&str>, query: &str) -> bool {
    id.to_lowercase().contains(query)
        || name.is_some_and(|name| name.to_lowercase().contains(query))
}

fn compare_fuzzy_ids(
    left: &str,
    right: &str,
    compare: impl FnOnce(&str, &str) -> std::cmp::Ordering,
) -> std::cmp::Ordering {
    is_alias(left)
        .cmp(&is_alias(right))
        .then_with(|| compare(left, right))
}

pub(super) fn compare_rank(left: f64, right: f64) -> Ordering {
    left.partial_cmp(&right).unwrap_or(Ordering::Equal)
}

fn provider_fuzzy_match<'a>(
    value: &str,
    ids: &'a [String],
    names: &'a [(String, String)],
    provider: &str,
    rank: impl Fn(&str) -> f64,
    usable: impl Fn(&str) -> bool,
) -> Option<&'a String> {
    let unqualified = unqualified(value, provider);
    let query = unqualified.to_lowercase();
    if query.is_empty() {
        return None;
    }

    let mut matches: Vec<_> = ids
        .iter()
        .filter(|id| fuzzy_model_matches(id, None, &query))
        .chain(
            names
                .iter()
                .filter_map(|(id, name)| name.to_lowercase().contains(&query).then_some(id)),
        )
        .map(|id| (usable(id), rank(id), id))
        .collect();
    if matches.is_empty() {
        return None;
    }
    // Models from the same provider can use different credential-bound routes.
    let has_usable = matches.iter().any(|(usable, _, _)| *usable);
    if has_usable {
        matches.retain(|(usable, _, _)| *usable);
    }
    if matches.iter().all(|(_, rank, _)| *rank == 0.0)
        && let Some(id) = [unqualified, value.trim()].into_iter().find_map(|text| {
            names.iter().find_map(|(id, name)| {
                (name.eq_ignore_ascii_case(text) && (!has_usable || usable(id))).then_some(id)
            })
        })
    {
        return Some(id);
    }

    let locale = super::locale::select(|name| std::env::var(name).ok());
    let collator = super::locale::collator(&locale).ok();
    matches
        .into_iter()
        .max_by(|(_, left_rank, left), (_, right_rank, right)| {
            compare_rank(*right_rank, *left_rank).then_with(|| {
                compare_fuzzy_ids(left, right, |left, right| {
                    collator
                        .as_ref()
                        .map_or_else(|| left.cmp(right), |collator| collator.compare(left, right))
                })
            })
        })
        .map(|(_, _, id)| id)
}

fn catalog_choice<'a>(
    value: &str,
    lenient: bool,
    find_exact: impl Fn(&str) -> Option<&'a String>,
    find_fuzzy: impl Fn(&str) -> Option<&'a String>,
) -> Option<(Choice, Option<String>)> {
    let mut text = value.trim();
    let mut thinking = None;
    let mut warning = None;
    loop {
        if let Some(model) = find_exact(text).or_else(|| find_fuzzy(text)) {
            return Some((
                Choice {
                    model: model.clone(),
                    thinking: if warning.is_some() { None } else { thinking },
                },
                warning,
            ));
        }
        if let Some((base, level)) = thinking_suffix(text) {
            thinking.get_or_insert_with(|| level.to_owned());
            text = base;
        } else if lenient {
            let (base, suffix) = text.rsplit_once(':')?;
            if base.is_empty() {
                return None;
            }
            warning.get_or_insert_with(|| format!("Invalid thinking level \"{suffix}\" in pattern \"{value}\". Using default instead."));
            text = base;
        } else {
            return None;
        }
    }
}

fn split(
    value: &str,
    available: &[String],
    names: &[(String, String)],
    provider: &str,
    rank: impl Fn(&str) -> f64,
) -> Result<Choice> {
    let named = unqualified(value, provider);
    if named.is_empty() {
        return Err(Error::Config("model ID is required".into()));
    }
    if let Some((choice, _)) = catalog_choice(
        value,
        false,
        |text| exact(text, available, provider),
        |text| provider_fuzzy_match(text, available, names, provider, &rank, |_| true),
    ) {
        return Ok(choice);
    }
    literal_choice(named, true)
}

pub(super) fn literal_choice(value: &str, parse_thinking: bool) -> Result<Choice> {
    let named = value.trim();
    if named.is_empty() {
        return Err(Error::Config("model ID is required".into()));
    }
    let (model, thinking) = parse_thinking
        .then(|| thinking_suffix(named))
        .flatten()
        .map_or((named, None), |(model, level)| {
            (model, Some(level.to_owned()))
        });
    Ok(Choice {
        model: model.into(),
        thinking,
    })
}

#[derive(Default)]
pub struct Scope {
    pub choices: Vec<Choice>,
    pub warnings: Vec<String>,
}

fn scope<'a, 'model>(
    patterns: impl IntoIterator<Item = &'a str>,
    available: &'model [String],
    names: &'model [(String, String)],
    provider: &str,
    rank: impl Fn(&str) -> f64,
    find_exact: impl Fn(&str) -> Option<&'model String>,
) -> Scope {
    let mut scope = Scope::default();
    for pattern in patterns
        .into_iter()
        .map(str::trim)
        .filter(|pattern| !pattern.is_empty())
    {
        let choices = if pattern.contains(['*', '?', '[']) {
            let (pattern, thinking) = thinking_suffix(pattern)
                .map_or((pattern, None), |(base, level)| (base, Some(level)));
            let candidates = search_ids(available, names);
            let matches = if let Some(model) = exact(pattern, &candidates, provider) {
                vec![model]
            } else if let Ok(glob) = globset::GlobBuilder::new(pattern)
                .case_insensitive(true)
                .literal_separator(true)
                .backslash_escape(true)
                .build()
            {
                let matcher = glob.compile_matcher();
                candidates
                    .iter()
                    .filter(|model| {
                        matcher.is_match(model) || matcher.is_match(format!("{provider}/{model}"))
                    })
                    .collect()
            } else {
                Vec::new()
            };
            matches
                .into_iter()
                .map(|model| Choice {
                    model: canonical(model.clone(), available, names),
                    thinking: thinking.map(str::to_owned),
                })
                .collect()
        } else if let Some((choice, warning)) = catalog_choice(pattern, true, &find_exact, |text| {
            provider_fuzzy_match(text, available, names, provider, &rank, |_| true)
        }) {
            scope.warnings.extend(warning);
            vec![choice]
        } else {
            Vec::new()
        };
        if choices.is_empty() {
            scope
                .warnings
                .push(format!("No models match pattern \"{pattern}\""));
        }
        for choice in choices {
            if scope
                .choices
                .iter()
                .all(|existing| existing.model != choice.model)
            {
                scope.choices.push(choice);
            }
        }
    }
    scope
}
pub fn fuzzy(query: &str, value: &str) -> bool {
    let value = value.to_lowercase();
    let mut characters = value.chars();
    query
        .to_lowercase()
        .chars()
        .all(|wanted| characters.any(|character| character == wanted))
}

#[cfg(test)]
mod tests {
    use super::{Choice, Scope};

    #[test]
    fn updated_provider_defaults_exist_in_the_builtin_catalog() {
        for (id, expected) in [
            ("ant-ling", "Ling-3.1-flash"),
            ("cloudflare-workers-ai", "@cf/zai-org/glm-5.3"),
            ("cloudflare-ai-gateway", "workers-ai/@cf/zai-org/glm-5.3"),
        ] {
            let profiles = crate::model_profiles::Profiles::default();
            let provider = profiles.provider(id).unwrap();
            let models = profiles.model_ids(&provider);
            assert_eq!(
                super::default_for_provider(&provider, &models).map(String::as_str),
                Some(expected),
            );
        }
    }

    #[test]
    fn radius_default_comes_from_the_effective_catalog() {
        let gateway = reqwest::Url::parse(crate::radius_auth::DEFAULT_GATEWAY).unwrap();
        let catalog = crate::radius_catalog::baseline(&gateway).unwrap();
        let models = catalog
            .models
            .iter()
            .map(|model| model.id.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            super::default_for_provider(&super::Provider::Radius, &models).map(String::as_str),
            Some("deepseek-v4.1-flash"),
        );
        let older = ["balanced".to_owned()];
        assert_eq!(
            super::default_for_provider(&super::Provider::Radius, &older).map(String::as_str),
            Some("balanced"),
        );
    }

    #[tokio::test]
    async fn unqueried_dynamic_catalog_is_not_complete() {
        use clap::Parser;
        let args = super::Cli::parse_from(["pi"]);
        let catalog = super::catalog(&args, super::Provider::Ollama, false)
            .await
            .unwrap();
        assert!(catalog.advertised_models.is_none());
    }

    #[test]
    fn cached_azure_catalog_omits_unrouted_bundled_and_cached_models() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = crate::model_profiles::Profiles::parse_with_azure_env(
            &json!({"providers":{"azure":{
                "models":[{"id":"routed","api":"azure-openai-responses","baseUrl":"http://127.0.0.1:2"}]
            }}}),
            |_| None,
        ).unwrap();
        args.discovered_models
            .push(("azure".into(), "old-deployment".into()));
        let catalog = super::cached_catalogs(&args)
            .into_iter()
            .find(|catalog| catalog.provider.id() == "azure")
            .unwrap();
        assert_eq!(catalog.models, ["routed"]);
        assert!(catalog.client.is_none());
    }

    #[tokio::test]
    async fn live_azure_catalog_keeps_model_specific_routes_without_provider_endpoint() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = crate::model_profiles::Profiles::parse_with_azure_env(
            &json!({"providers":{"azure":{
                "models":[{"id":"routed","api":"azure-openai-responses","baseUrl":"http://127.0.0.1:2"}]
            }}}),
            |_| None,
        ).unwrap();
        let catalog = super::catalog(&args, super::Provider::named("azure").unwrap(), true)
            .await
            .unwrap();
        assert_eq!(catalog.models, ["routed"]);
        assert!(catalog.client.is_none());
        assert!(catalog.advertised_models.is_none());
    }

    #[tokio::test]
    async fn account_listing_retains_startup_models() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi"]);
        let provider = super::Provider::Anthropic;
        args.provider = provider.clone();
        args.endpoint = provider.default_endpoint().into();
        args.model_keys = crate::model_auth::Keys::parse(&json!({
            "anthropic": {
                "type": "oauth", "access": "sk-ant-oat-access", "refresh": "fixture-refresh",
                "expires": 0
            }
        }));
        args.discovered_models = vec![
            ("anthropic".into(), "claude-opus-4-6".into()),
            ("anthropic".into(), "fixture-account-model".into()),
            ("ollama".into(), "fixture-other-provider".into()),
        ];

        let catalog = super::listing_catalog(&args, provider, false).await.unwrap();
        for id in ["claude-opus-4-6", "fixture-account-model"] {
            let count = catalog.models.iter().filter(|model| *model == id).count();
            assert_eq!(count, 1, "{id}");
        }
        assert!(
            !catalog
                .models
                .iter()
                .any(|model| model == "fixture-other-provider")
        );
        assert!(catalog.advertised_models.is_none());
    }

    #[test]
    fn copilot_cached_catalog_filters_new_models_by_subscription() {
        use clap::Parser;
        use serde_json::json;
        let mut args = super::Cli::parse_from(["pi"]);
        let provider = super::Provider::named("github-copilot").unwrap();
        args.provider = provider.clone();
        args.endpoint = args.model_profiles.endpoint(&provider).into();
        args.model = "gpt-6.2-sol".into();
        args.model_keys = crate::model_auth::Keys::parse(&json!({
            "github-copilot": {
                "type": "oauth", "access": "fixture", "refresh": "other-fixture",
                "expires": 4_000_000_000_000_u64,
                "availableModelIds": ["gemini-4-neon", "gpt-6.2-sol", "unknown"]
            }
        }));
        let selected = super::cached_catalogs(&args)
            .into_iter()
            .find(|catalog| catalog.provider == provider)
            .unwrap();
        assert_eq!(selected.models, ["gemini-4-neon", "gpt-6.2-sol"]);
    }

    #[test]
    fn scope_keeps_provider_identity_and_pattern_order() {
        use super::{Catalog, Provider, scoped_choices};
        let catalogs = [
            Catalog {
                provider: Provider::Ollama,
                client: None,
                models: [
                    "same",
                    "exact-extra",
                    "literal[1m]",
                    "literal1",
                    "anthropic/same",
                    "alias-extra",
                    "alias:high-next",
                    "widget-a",
                    "widget-z-20260101",
                    "duplicate-model",
                    "literal-suffix:high-next",
                ]
                .map(str::to_owned)
                .to_vec(),
                scope_literal_models: Vec::new(),
                scope_exact_relay_models: Vec::new(),
                aliases: Vec::new(),
                ranks: Default::default(),
                llama_chat: Default::default(),
                probe_details: false,
                advertised_models: None,
            },
            Catalog {
                provider: Provider::Anthropic,
                client: None,
                models: [
                    "same",
                    "exact",
                    "literalm",
                    "literal2",
                    "widget-z",
                    "duplicate-model",
                ]
                .map(str::to_owned)
                .to_vec(),
                scope_literal_models: Vec::new(),
                scope_exact_relay_models: Vec::new(),
                aliases: vec![("exact".into(), "alias".into())],
                ranks: Default::default(),
                llama_chat: Default::default(),
                probe_details: false,
                advertised_models: None,
            },
        ];
        let (choices, warnings) = scoped_choices(
            [
                "anthropic/same:high",
                "ollama/same:off",
                "exact",
                "ollama/exact-*",
            ],
            &catalogs,
        );
        assert!(warnings.is_empty());
        assert_eq!(
            choices
                .iter()
                .map(super::ScopedChoice::pattern)
                .collect::<Vec<_>>(),
            [
                "anthropic/same:high",
                "ollama/same:off",
                "anthropic/exact",
                "ollama/exact-extra"
            ]
        );

        for (pattern, expected) in [
            ("SAME", ["ollama/same", "anthropic/same"]),
            ("same:high", ["ollama/same:high", "anthropic/same:high"]),
        ] {
            let (choices, warnings) = scoped_choices([pattern, "anthropic/same:off"], &catalogs);
            assert_eq!(
                choices
                    .iter()
                    .map(super::ScopedChoice::pattern)
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                warnings,
                [format!(
                    "Pattern \"{pattern}\" matches several providers: anthropic, ollama. Use provider/id to choose one."
                )]
            );
        }

        let (choices, warnings) = scoped_choices(
            ["literal[1m]:high", "literal[12]", "alias", "anthropic/same"],
            &catalogs,
        );
        assert!(warnings.is_empty());
        assert_eq!(
            choices
                .iter()
                .map(super::ScopedChoice::pattern)
                .collect::<Vec<_>>(),
            [
                "ollama/literal[1m]:high",
                "ollama/literal1",
                "anthropic/literal2",
                "anthropic/exact",
                "anthropic/same"
            ]
        );

        for (pattern, expected) in [
            ("widget", vec!["anthropic/widget-z"]),
            ("widget:high", vec!["anthropic/widget-z:high"]),
            ("widget:high:low", vec!["anthropic/widget-z:low"]),
            ("alias:high", vec!["anthropic/exact:high"]),
            (
                "literal-suffix:high",
                vec!["ollama/literal-suffix:high-next"],
            ),
        ] {
            let (choices, warnings) = scoped_choices([pattern], &catalogs);
            assert!(warnings.is_empty(), "{pattern}: {warnings:?}");
            assert_eq!(
                choices
                    .iter()
                    .map(super::ScopedChoice::pattern)
                    .collect::<Vec<_>>(),
                expected,
                "{pattern}"
            );
        }
        let (choices, warnings) = scoped_choices(["duplicate:high"], &catalogs);
        assert_eq!(
            choices
                .iter()
                .map(super::ScopedChoice::pattern)
                .collect::<Vec<_>>(),
            [
                "ollama/duplicate-model:high",
                "anthropic/duplicate-model:high"
            ]
        );
        assert!(warnings[0].contains("matches several providers: anthropic, ollama"));
        let (choices, warnings) = scoped_choices(["widget:bad:high"], &catalogs);
        assert_eq!(choices[0].pattern(), "anthropic/widget-z");
        assert!(warnings[0].contains("Invalid thinking level \"bad\""));
    }

    #[test]
    fn qwen_alternate_routes_use_literal_scope_matching() {
        use super::{Catalog, Cli, Provider, scoped_choices};
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let provider = Provider::named("qwen-token-plan-individual").unwrap();
        let mut relay = Catalog::static_models(
            &args,
            provider,
            ["qwen4-max", "bracket1"].map(str::to_owned).to_vec(),
        );
        relay
            .aliases
            .push(("qwen4-max".into(), "Qwen display name".into()));
        relay.scope_literal_models = [
            "QWEN4-MAX",
            "Project-Only",
            "Bracket[1m]",
            "Tagged",
            "Tagged:high",
        ]
        .map(str::to_owned)
        .to_vec();
        let local = Catalog::static_models(&args, Provider::Ollama, vec!["project-only".into()]);
        let catalogs = [relay, local];

        let (choices, warnings) = scoped_choices(
            [
                "qwen-token-plan-individual/qwen*:off",
                "qwen-token-plan-individual/QWEN4-MAX:low",
                "qwen-token-plan-individual/project-only:high",
                "qwen-token-plan-individual/bracket[1m]:low",
                "qwen-token-plan-individual/tagged:high",
                "qwen-token-plan-individual/tagged:max",
            ],
            &catalogs,
        );
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(
            choices
                .iter()
                .map(super::ScopedChoice::pattern)
                .collect::<Vec<_>>(),
            [
                "qwen-token-plan-individual/qwen4-max:off",
                "qwen-token-plan-individual/QWEN4-MAX:low",
                "qwen-token-plan-individual/Project-Only:high",
                "qwen-token-plan-individual/Bracket[1m]:low",
                "qwen-token-plan-individual/Tagged:high",
                "qwen-token-plan-individual/Tagged:max",
            ]
        );
        assert_eq!(choices[4].model, "Tagged:high");
        assert_eq!(choices[4].thinking, None);

        let (choices, warnings) = scoped_choices(
            ["Qwen display name", "qwen-token-plan-individual/project"],
            &catalogs,
        );
        assert_eq!(choices.len(), 1);
        assert_eq!(choices[0].model, "qwen4-max");
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("No models match pattern"));

        let (choices, warnings) =
            scoped_choices(["qwen-token-plan-individual/tagged:invalid"], &catalogs);
        assert_eq!(choices.len(), 1);
        assert_eq!(choices[0].model, "Tagged");
        assert_eq!(choices[0].thinking, None);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("Invalid thinking level"));

        let (choices, warnings) = scoped_choices(["project-only"], &catalogs);
        assert_eq!(choices.len(), 2);
        assert_eq!(choices[0].model, "Project-Only");
        assert_eq!(choices[1].provider, Provider::Ollama);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("matches several providers"));
    }

    #[test]
    fn qwen_relay_fallback_keeps_configured_route_ownership_for_each_advertised_id() {
        use clap::Parser;
        use serde_json::json;

        let name = "qwen-token-plan-individual";
        let lower = "qwen4-max";
        let upper = "QWEN4-MAX";
        let replacement = "relay-replacement";
        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers":{(name):{
                "baseUrl":"https://relay.example/v1",
                "models":[{"id":upper,"baseUrl":"https://other.example/v1"}],
            }}
        }))
        .unwrap();
        let provider = args.model_profiles.provider(name).unwrap();
        args.provider = provider.clone();
        args.endpoint = args.model_profiles.endpoint(&provider).to_owned();

        for (generation, (advertised, expected)) in [
            (vec![lower, replacement], vec![replacement]),
            (vec![upper, lower, replacement], vec![lower, replacement]),
        ]
        .into_iter()
        .enumerate()
        {
            args.remember_advertised_models(super::super::CompleteCatalog {
                endpoint: args.endpoint.clone(),
                provider: provider.clone(),
                ollama_scope: None,
                qwen_configuration: Some(args.qwen_catalog_configuration()),
                models: Some(advertised.into_iter().map(str::to_owned).collect()),
                generation: generation as u64,
            });
            assert_eq!(
                args.relay_fallback_models(&provider, false, "qwen4-max-preview")
                    .unwrap(),
                expected
            );
            // When the unavailable ID itself is ambiguous, a change of case
            // must not put it back into the list of fallbacks.
            assert_eq!(
                args.relay_fallback_models(&provider, false, "Qwen4-Max")
                    .unwrap(),
                [replacement]
            );
        }
    }

    #[test]
    fn together_relay_fallback_keeps_merged_models_on_the_relay_route() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = crate::model_profiles::Profiles::parse(&json!({
            "providers":{"together":{
                "baseUrl":"https://relay.example/v1",
                "models":[
                    {"id":"separate", "baseUrl":"https://other.example/v1"},
                    {"id":"Qwen/Qwen4-Max", "baseUrl":"https://other.example/v1"},
                    {"id":"MOONSHOTAI/KIMI-K3", "baseUrl":"https://other.example/v1"},
                    {"id":"Relay-Configured"}
                ]
            }}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("together").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        for advertised in [
            vec![],
            vec![
                "relay-only".into(),
                "separate".into(),
                "Qwen/Qwen4-Max".into(),
                "moonshotai/Kimi-K3".into(),
                "relay-configured".into(),
            ],
        ] {
            args.remember_advertised_models(super::super::CompleteCatalog {
                provider: args.provider.clone(),
                endpoint: args.endpoint.clone(),
                ollama_scope: None,
                qwen_configuration: None,
                models: Some(advertised.clone()),
                generation: 0,
            });
            let models = args
                .relay_fallback_models(&args.provider, true, "retired")
                .unwrap();
            assert!(
                !models
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case("moonshotai/Kimi-K3"))
            );
            assert!(models.iter().any(|id| id == "Relay-Configured"));
            assert_eq!(
                models
                    .iter()
                    .filter(|id| id.eq_ignore_ascii_case("Relay-Configured"))
                    .count(),
                1
            );
            assert!(models.iter().any(|id| id == "moonshotai/Kimi-K3.1-Pro"));
            assert_eq!(
                models.iter().any(|id| id == "relay-only"),
                !advertised.is_empty()
            );
            assert!(
                !models
                    .iter()
                    .any(|id| id == "separate" || id == "Qwen/Qwen4-Max")
            );
            let preferred = args
                .relay_fallback_models(&args.provider, false, "retired")
                .unwrap();
            assert!(
                !preferred
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case("moonshotai/Kimi-K3"))
            );
        }
        args.complete_catalogs.clear();
        assert!(
            args.relay_fallback_models(&args.provider, true, "retired")
                .is_none()
        );
    }

    #[test]
    fn retired_together_resume_requires_catalog_authority_for_its_endpoint() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers":{"together":{"baseUrl":"https://fixture.example/v1","apiKey":"fixture"}}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("together").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        let retired = "thinkingmachines/Inkling";
        for (catalog_endpoint, listed, expected) in [
            (None, false, retired),
            (
                Some("https://other.example/v1/chat/completions"),
                false,
                retired,
            ),
            (Some(args.endpoint.as_str()), false, "moonshotai/Kimi-K3"),
            (Some(args.endpoint.as_str()), true, retired),
        ] {
            let mut args = args.clone();
            args.model = "moonshotai/Kimi-K3".into();
            args.remember_initial_selection();
            if let Some(endpoint) = catalog_endpoint {
                args.complete_catalogs.push(super::super::CompleteCatalog {
                    provider: args.provider.clone(),
                    endpoint: endpoint.into(),
                    ollama_scope: None,
                    qwen_configuration: None,
                    models: Some(if listed {
                        vec![retired.into()]
                    } else {
                        Vec::new()
                    }),
                    generation: 0,
                });
            }
            if listed {
                args.discovered_models
                    .push(("together".into(), retired.into()));
            }
            args.restore_branch_selection(retired.into(), None, Some("together"))
                .unwrap();
            assert_eq!(
                args.model, expected,
                "{catalog_endpoint:?}, listed={listed}"
            );
        }
    }

    #[test]
    fn cli_model_reference_prefers_the_only_authenticated_matching_gateway() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers":{
                "direct": {"api":"anthropic-messages","baseUrl":"https://direct.example/v1",
                    "models":[{"id":"other"},{"id":"named"},{"id":"direct/own"},
                        {"id":"part-long"},{"id":"actual-id","name":"fast"},{"id":"fast-pro"}]},
                "gateway-one": {"api":"openai-completions","baseUrl":"https://one.example/v1",
                    "models":[{"id":"direct/model"},{"id":"direct/named"},{"id":"model:high"},{"id":"direct/own"}]},
                "gateway-two": {"api":"openai-completions","baseUrl":"https://two.example/v1",
                    "models":[{"id":"direct/model"},{"id":"direct/named"},{"id":"direct/part"}]}
            }
        }))
        .unwrap();
        args.model_keys = super::super::model_auth::Keys::parse(&json!({
            "gateway-two":{"type":"api_key","key":"fixture","endpoint":"https://two.example/v1/chat/completions"}
        }));

        for (value, expected) in [
            ("DIRECT/model", "gateway-two/direct/model"),
            ("direct/model:high", "gateway-two/direct/model:high"),
            ("direct/named", "gateway-two/direct/named"),
            ("model:high", "gateway-one/model:high"),
        ] {
            let selected = super::cli_catalog_model(&args, value, false)
                .unwrap()
                .unwrap();
            assert_eq!(selected.pattern(), expected);
        }
        let inline = super::cli_catalog_model(&args, "direct/model", true)
            .err()
            .expect("inline key cannot disambiguate");
        assert!(
            inline
                .to_string()
                .contains("--api-key does not choose a provider.")
        );
        let named = super::cli_catalog_model(&args, "direct/named", true)
            .unwrap()
            .unwrap();
        assert_eq!(named.qualified(), "direct/named");

        let own = super::cli_catalog_model(&args, "direct/own", false)
            .unwrap()
            .unwrap();
        assert_eq!(own.qualified(), "direct/direct/own");
        let partial = super::cli_catalog_model(&args, "direct/part", true)
            .unwrap()
            .unwrap();
        assert_eq!(partial.qualified(), "direct/part-long");

        let display_name = super::cli_catalog_model(&args, "direct/FAST", true)
            .unwrap()
            .unwrap();
        assert_eq!(display_name.qualified(), "direct/actual-id");

        args.model_keys = Default::default();
        let unauthenticated = super::cli_catalog_model(&args, "direct/model", false)
            .err()
            .expect("no authenticated gateway");
        assert!(unauthenticated.to_string().contains(
            "gateway-one/direct/model, gateway-two/direct/model. No matching provider is authenticated."
        ));
        assert!(
            super::cli_catalog_model(&args, "local-only:latest", false)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn model_rank_affects_only_fuzzy_resolution_and_keeps_credential_precedence() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {
                "direct": {"api":"openai-completions", "baseUrl":"https://direct.example/v1",
                    "models":[
                        {"id":"fixture-draft", "name":"Candidate A", "rank":3},
                        {"id":"fixture-20261130", "name":"Candidate A", "rank":-1,
                            "label":"Origami"},
                        {"id":"fixture-default"},
                    ]
                },
                "relay": {"api":"openai-completions", "baseUrl":"https://relay.example/v1",
                    "models":[{"id":"fixture-unavailable", "rank":-50}]
                }
            }
        }))
        .unwrap();
        args.model_keys = super::super::model_auth::Keys::parse(&json!({
            "direct":{"type":"api_key","key":"fixture","endpoint":"https://direct.example/v1/chat/completions"}
        }));
        let select = |query| {
            super::resolve_cli_catalog_model(&args, query, false, false)
                .unwrap()
                .map(|choice| choice.pattern())
        };
        for (query, expected) in [
            ("fixture", "direct/fixture-20261130"),
            ("direct/fixture:high", "direct/fixture-20261130:high"),
            ("direct/fixture-draft", "direct/fixture-draft"),
            ("Candidate A", "direct/fixture-20261130"),
            ("fixture-unavailable", "relay/fixture-unavailable"),
        ] {
            assert_eq!(select(query).as_deref(), Some(expected), "{query}");
        }
        assert!(select("Origami").is_none());

        let direct = args.model_profiles.provider("direct").unwrap();
        let models = args.model_profiles.model_ids(&direct);
        let unqualified =
            super::split_with_profiles("fixture", &models, &direct, &args.model_profiles).unwrap();
        assert_eq!(unqualified.model, "fixture-20261130");
        let catalogs = [super::Catalog::static_models(&args, direct, models)];
        for (pattern, expected) in [
            ("Candidate A", "direct/fixture-20261130"),
            ("direct/Candid:high", "direct/fixture-20261130:high"),
        ] {
            let (scope, warnings) = super::scoped_choices([pattern], &catalogs);
            assert!(warnings.is_empty(), "{warnings:?}");
            assert_eq!(scope.len(), 1, "{pattern}");
            assert_eq!(scope[0].pattern(), expected);
        }
        let (scope, warnings) =
            super::scoped_choices(["fixture:high", "direct/fixture-draft"], &catalogs);
        assert!(warnings.is_empty(), "{warnings:?}");
        assert!(
            scope
                .iter()
                .map(|choice| choice.pattern())
                .eq(["direct/fixture-20261130:high", "direct/fixture-draft",])
        );
    }

    #[test]
    fn qualified_cli_model_ranks_authenticated_routes_before_unusable_routes() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {
                "relay": {
                    "api":"openai-completions", "baseUrl":"https://relay.example/v1",
                    "models":[
                        {"id":"query-a", "name":"Query", "rank":-20,
                            "baseUrl":"https://other-route.example/v1"},
                        {"id":"query-z", "name":"Query"},
                        {"id":"header-empty", "rank":-30,
                            "baseUrl":"https://other-route.example/v1",
                            "headers":{"Authorization":" "}},
                        {"id":"header-explicit", "rank":-20,
                            "baseUrl":"https://other-route.example/v1",
                            "headers":{"Authorization":"Bearer fixture-header"}},
                        {"id":"header-saved"}
                    ]
                },
                "gateway": {
                    "api":"openai-completions", "baseUrl":"https://gateway.example/v1",
                    "apiKey":"fixture", "models":[{"id":"relay/query"}, {"id":"relay/header"}]
                }
            }
        }))
        .unwrap();
        args.model_keys = super::super::model_auth::Keys::parse(&json!({
            "relay":{"type":"api_key","key":"fixture","endpoint":"https://relay.example/v1/chat/completions"}
        }));
        let select = |args: &super::Cli, query: &str, inline| {
            super::resolve_cli_catalog_model(args, query, inline, false)
                .unwrap()
                .unwrap()
                .pattern()
        };
        for (query, inline, expected) in [
            ("relay/query", false, "relay/query-z"),
            ("relay/query:low", false, "relay/query-z:low"),
            ("relay/query-a", false, "relay/query-a"),
            ("relay/query", true, "relay/query-a"),
            ("relay/header", false, "relay/header-explicit"),
            ("relay/header:low", false, "relay/header-explicit:low"),
            ("relay/header", true, "relay/header-empty"),
        ] {
            assert_eq!(select(&args, query, inline), expected, "{query}");
        }
        args.model_keys = Default::default();
        assert_eq!(select(&args, "relay/query", false), "gateway/relay/query");
    }

    #[test]
    fn qualified_cli_model_checks_static_companion_headers_without_running_commands() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {
                "relay": {
                    "api": "openai-completions", "baseUrl": "https://relay.example/v1",
                    "models": [
                        {"id": "query-invalid", "rank": -20,
                            "baseUrl": "https://other-route.example/v1",
                            "headers": {"Authorization": "Bearer fixture", "X-Route": "\n"}},
                        {"id": "query-saved"},
                        {"id": "alternate-deferred", "rank": -20,
                            "baseUrl": "https://other-route.example/v1",
                            "headers": {"Authorization": "Bearer fixture", "X-Route": "!exit 41"}},
                        {"id": "alternate-saved"}
                    ]
                }
            }
        }))
        .unwrap();
        args.model_keys = super::super::model_auth::Keys::parse(&json!({
            "relay": {"type": "api_key", "key": "fixture",
                "endpoint": "https://relay.example/v1/chat/completions"}
        }));

        for (query, expected) in [
            ("relay/query", "relay/query-saved"),
            ("relay/alternate", "relay/alternate-deferred"),
        ] {
            let selected = super::resolve_cli_catalog_model(&args, query, false, false)
                .unwrap()
                .unwrap();
            assert_eq!(selected.qualified(), expected);
        }
    }

    #[test]
    fn cli_counts_ambient_bedrock_auth_when_a_gateway_lists_the_same_model() {
        use clap::Parser;
        use serde_json::json;

        for configured in [
            &["AWS_PROFILE"][..],
            &["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"][..],
            &["AWS_BEARER_TOKEN_BEDROCK"][..],
            &["AWS_CONTAINER_CREDENTIALS_FULL_URI"][..],
            &["AWS_WEB_IDENTITY_TOKEN_FILE"][..],
        ] {
            assert!(super::bedrock_environment_configured(
                |name| configured.contains(&name)
            ));
        }
        assert!(!super::bedrock_environment_configured(
            |name| name == "AWS_ACCESS_KEY_ID"
        ));

        let mut args = super::Cli::parse_from(["pi"]);
        let model = "us.anthropic.claude-opus-4-6-v1";
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers":{"gateway":{"api":"openai-completions",
                "baseUrl":"https://gateway.example/v1","models":[{"id":model}]}}
        }))
        .unwrap();
        let bedrock = super::resolve_cli_catalog_model(&args, model, false, true)
            .unwrap()
            .unwrap();
        assert_eq!(bedrock.qualified(), format!("amazon-bedrock/{model}"));
        assert!(super::resolve_cli_catalog_model(&args, model, true, true).is_err());
        args.model_keys = super::super::model_auth::Keys::parse(&json!({
            "gateway":{"type":"api_key","key":"fixture",
                "endpoint":"https://gateway.example/v1/chat/completions"}
        }));
        assert!(super::resolve_cli_catalog_model(&args, model, false, true).is_err());
        args.settings = serde_json::from_value(json!({
            "value":{"defaultProvider":"amazon-bedrock"},
            "resource_layers":[],
            "diagnostics":[]
        }))
        .unwrap();
        let gateway = super::resolve_cli_catalog_model(&args, model, false, false)
            .unwrap()
            .unwrap();
        assert_eq!(gateway.qualified(), format!("gateway/{model}"));
        args.model_keys = Default::default();
        let default = super::resolve_cli_catalog_model(&args, model, false, false)
            .unwrap()
            .unwrap();
        assert_eq!(default.qualified(), format!("amazon-bedrock/{model}"));
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers":{
                "amazon-bedrock": {"models":[{"id":model,"api":"openai-completions",
                    "baseUrl":"https://relay.example/v1"}]},
                "gateway":{"api":"openai-completions",
                    "baseUrl":"https://gateway.example/v1","models":[{"id":model}]}
            }
        }))
        .unwrap();
        assert!(super::resolve_cli_catalog_model(&args, model, false, true).is_err());
    }

    #[test]
    fn cli_counts_a_configured_chatgpt_model_only_once() {
        use clap::Parser;
        use serde_json::json;

        let mut args = super::Cli::parse_from(["pi"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {
                "openai-chatgpt": {
                    "api": "openai-responses",
                    "models": [{"id": "chatgpt-custom"}]
                }
            }
        }))
        .unwrap();
        let selected = super::cli_catalog_model(&args, "chatgpt-custom", false)
            .unwrap()
            .unwrap();
        assert_eq!(selected.qualified(), "openai-chatgpt/chatgpt-custom");
    }

    fn split(value: &str, available: &[String]) -> pi_rs::Result<Choice> {
        super::split(value, available, &[], "ollama", |_| 0.0)
    }

    fn scope<'a>(patterns: impl IntoIterator<Item = &'a str>, available: &[String]) -> Scope {
        super::scope(
            patterns,
            available,
            &[],
            "ollama",
            |_| 0.0,
            |text| super::exact(text, available, "ollama"),
        )
    }
    #[test]
    fn cycling_starts_at_the_first_or_last_choice_when_current_model_is_missing() {
        use super::{Cli, Provider, ScopedChoice, next_model_from};
        use clap::Parser;
        let args = Cli::try_parse_from(["pi"]).unwrap();
        let choices = ["first", "second", "third"].map(|model| ScopedChoice {
            provider: Provider::Ollama,
            model: model.into(),
            thinking: None,
        });
        let next = |model: &str, available: &[ScopedChoice], reverse| {
            next_model_from(&args, (&Provider::Ollama, model), available, reverse)
                .map(|choice| choice.model)
        };
        assert_eq!(next("missing", &choices, false).as_deref(), Some("first"));
        assert_eq!(next("missing", &choices, true).as_deref(), Some("third"));
        for reverse in [false, true] {
            assert_eq!(
                next("missing", &choices[..1], reverse).as_deref(),
                Some("first")
            );
            assert_eq!(next("first", &choices[..1], reverse), None);
            assert_eq!(next("missing", &[], reverse), None);
        }
    }

    #[test]
    fn preserves_model_tags_and_extracts_only_known_thinking_levels() {
        assert_eq!(split("qwen3.5:4b", &[]).unwrap().model, "qwen3.5:4b");
        assert_eq!(
            split("qwen3.5:4b:high", &[]).unwrap(),
            Choice {
                model: "qwen3.5:4b".into(),
                thinking: Some("high".into())
            }
        );
    }
    #[test]
    fn qualified_references_keep_exact_tags_and_unrelated_namespaces() {
        let models = vec![
            "org/qwen:high".into(),
            "org/qwen:4b".into(),
            "ollama/literal:low".into(),
        ];
        assert_eq!(
            split("OLLAMA/org/qwen:high", &models).unwrap(),
            Choice {
                model: "org/qwen:high".into(),
                thinking: None
            }
        );
        assert_eq!(
            split("ollama/org/qwen:4b:high", &models).unwrap(),
            Choice {
                model: "org/qwen:4b".into(),
                thinking: Some("high".into())
            }
        );
        assert_eq!(
            split("ollama/literal:low", &models).unwrap().model,
            "ollama/literal:low"
        );
        assert_eq!(split("other/qwen:4b", &[]).unwrap().model, "other/qwen:4b");
        assert_eq!(scope(["ollama/org/*:medium"], &models).choices.len(), 2);
        assert!(split("ollama/", &models).is_err());
    }

    #[test]
    fn scopes_keep_pattern_order_deduplicate_and_filter_case_insensitively() {
        let models = vec!["alpha:4b".into(), "beta:8b".into(), "beta:4b".into()];
        let choices = scope(["BETA*:high", "alpha:4b", "beta:4"], &models).choices;
        assert_eq!(
            choices
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            vec!["beta:8b", "beta:4b", "alpha:4b"]
        );
        assert_eq!(choices[0].thinking.as_deref(), Some("high"));
        assert_eq!(scope(["missing"], &models).warnings.len(), 1);
        assert_eq!(scope(["alpha:4b", ""], &models).choices.len(), 1);
    }
    #[test]
    fn scope_prefers_aliases_and_reports_unmatched_patterns_and_invalid_thinking() {
        let models = vec![
            "alpha-1".into(),
            "alpha-1-20260101".into(),
            "alpha-2".into(),
            "alpha-3-20260501".into(),
            "org/bracketed[1m]".into(),
            "org/item-1".into(),
            "org/item-2".into(),
            "org/nested/item-2".into(),
        ];
        let scope = scope(
            [
                "missing",
                "alpha:invalid",
                "ollama/org/bracketed[1m]:high",
                "ollama/org/item-[12]:low",
            ],
            &models,
        );
        assert_eq!(
            scope.choices,
            vec![
                Choice {
                    model: "alpha-2".into(),
                    thinking: None
                },
                Choice {
                    model: "org/bracketed[1m]".into(),
                    thinking: Some("high".into())
                },
                Choice {
                    model: "org/item-1".into(),
                    thinking: Some("low".into())
                },
                Choice {
                    model: "org/item-2".into(),
                    thinking: Some("low".into())
                },
            ]
        );
        assert_eq!(
            scope.warnings,
            [
                "No models match pattern \"missing\"",
                "Invalid thinking level \"invalid\" in pattern \"alpha:invalid\". Using default instead.",
            ]
        );
        assert_eq!(split("alpha:medium", &models).unwrap().model, "alpha-2");
    }

    #[test]
    fn restored_sessions_stay_inside_the_requested_scope() {
        use clap::Parser;
        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.model_scope = vec![super::ScopedChoice {
            provider: super::Provider::Ollama,
            model: "beta:4b".into(),
            thinking: Some("high".into()),
        }];
        args.model = "beta:4b".into();
        args.restore_model_selection("alpha:4b".into(), Some("low".into()), None, false);
        assert_eq!(args.model, "beta:4b");
        assert_eq!(args.thinking.as_deref(), Some("high"));
        args.thinking_explicit = true;
        args.thinking = Some("off".into());
        args.restore_model_selection("beta:4b".into(), Some("low".into()), None, false);
        assert_eq!(args.thinking.as_deref(), Some("off"));
    }

    #[test]
    fn fireworks_display_ids_strip_the_account_namespace() {
        assert_eq!(
            super::display_model_id(
                "fireworks",
                "accounts/fireworks/models/deepseek-v4p1-flash"
            ),
            "deepseek-v4p1-flash"
        );
        assert_eq!(
            super::display_model_id(
                "fireworks",
                "accounts/fireworks/routers/deepseek-v4p1-flash-spot"
            ),
            "deepseek-v4p1-flash-spot"
        );
        assert_eq!(
            super::display_model_id("fireworks", "custom-model"),
            "custom-model"
        );
        assert_eq!(
            super::display_model_id(
                "openrouter",
                "accounts/fireworks/models/deepseek-v4p1-flash"
            ),
            "accounts/fireworks/models/deepseek-v4p1-flash"
        );
    }
}
