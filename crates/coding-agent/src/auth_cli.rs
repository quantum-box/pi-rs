//! Manage credentials using the normal endpoint-bound auth sources.
use std::io::{self, Write};
use std::time::Duration;

use clap::Subcommand;
use pi_rs::{Error, Result};
use serde_json::{Value, json};

use super::{Cli, Provider, model_selection, radius_auth};

#[derive(Clone, Subcommand)]
pub(super) enum AuthCommand {
    /// Sign in with a provider account or save an API key.
    #[command(override_usage = "pi auth login <provider> [--api-key] [--no-browser]")]
    Login {
        provider: String,
        #[arg(long, hide = true, action = clap::ArgAction::SetTrue, overrides_with = "use_api_key")]
        use_api_key: bool,
        #[arg(long, action = clap::ArgAction::SetTrue, overrides_with = "no_browser")]
        no_browser: bool,
    },
    /// Remove a saved credential for a provider.
    Logout { provider: String },
    /// Check whether a provider has usable credentials.
    Check {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        credentials: bool,
        #[arg(long)]
        no_refresh: bool,
    },
    /// Print the configured API key for the selected provider.
    PrintApiKey,
    /// Print the OAuth bearer token for the selected provider.
    PrintBearerToken {
        #[arg(long, value_parser = expiry)]
        min_expiry: Option<Duration>,
    },
}

struct Candidate {
    provider: Provider,
    model: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AuthType {
    ApiKey,
    OAuth,
    UnresolvedAuthorization,
}

struct Resolved {
    kind: AuthType,
    value: Option<String>,
}

fn expiry(input: &str) -> std::result::Result<Duration, String> {
    let input = input.to_ascii_lowercase();
    let split = input.find(|character: char| !character.is_ascii_digit());
    let duration = split.and_then(|index| {
        let amount = input[..index].parse::<u64>().ok()?;
        let scale = match &input[index..] {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            _ => return None,
        };
        amount.checked_mul(scale).map(Duration::from_millis)
    });
    duration.ok_or_else(|| "--min-expiry requires a duration such as 30m or 1h".into())
}

fn candidates(args: &Cli) -> Result<Vec<Candidate>> {
    let selected = args.provider_argument.as_deref().map(str::trim);
    let model = args.model_explicit.then_some(args.model.trim());
    if selected.is_none_or(str::is_empty) && model.is_none_or(str::is_empty) {
        return Err(Error::Config("auth requires --provider or --model".into()));
    }
    if let Some(name) = selected {
        let Some(provider) = args.model_profiles.provider(name) else {
            return Ok(Vec::new());
        };
        let model = model
            .map(|model| {
                model_selection::split_with_profiles(model, &[], &provider, &args.model_profiles)
            })
            .transpose()?
            .map(|choice| choice.model);
        return Ok(vec![Candidate { provider, model }]);
    }
    let model = model.expect("auth selector validation");
    if let Some((provider, _)) = model_selection::qualified_model(model, &args.model_profiles) {
        let choice =
            model_selection::split_with_profiles(model, &[], &provider, &args.model_profiles)?;
        return Ok(vec![Candidate {
            provider,
            model: Some(choice.model),
        }]);
    }
    let mut matches = Vec::new();
    for provider in args.model_profiles.providers() {
        let choice =
            model_selection::split_with_profiles(model, &[], &provider, &args.model_profiles)?;
        if args
            .model_profiles
            .model(&provider, &choice.model)
            .is_some()
        {
            matches.push(Candidate {
                provider,
                model: Some(choice.model),
            });
        }
    }
    Ok(matches)
}

fn check_candidate(args: &Cli) -> Result<Option<Candidate>> {
    let model = args.model.trim();
    if !args.model_explicit
        || args.provider_argument.is_some()
        || model_selection::qualified_model(model, &args.model_profiles).is_some()
    {
        // Keep the existing provider-constrained lookup, including native
        // qualified IDs for models not present in the local catalog.
        return candidates(args).map(|mut candidates| candidates.pop());
    }
    // Pi's auth-check catalog does not refresh availability, so credential
    // presence does not disambiguate the model.
    let choice = model_selection::cli_catalog_model(args, model, true)?
        .ok_or_else(|| Error::Config(format!("Model \"{model}\" not found")))?;
    Ok(Some(Candidate {
        provider: choice.provider,
        model: Some(choice.model),
    }))
}

async fn resolve(
    args: &Cli,
    candidate: &Candidate,
    no_refresh: bool,
    minimum: Duration,
    wanted: Option<AuthType>,
) -> Result<Option<Resolved>> {
    let provider = &candidate.provider;
    let model = candidate.model.as_deref();
    let endpoint = model
        .and_then(|id| args.model_profiles.model_endpoint(provider, id))
        .unwrap_or_else(|| args.model_profiles.endpoint(provider));
    if provider.is_google_ai_ultra() {
        if wanted.is_some()
            || model.is_some_and(|id| !args.model_profiles.has_model_definition(provider, id))
        {
            return Ok(None);
        }
        args.model_profiles.check_google_ai_ultra_configuration()?;
    }
    if let Some(credential) = args.configured_model_credential(provider, endpoint) {
        if credential == super::model_auth::Credential::GoogleAiUltra {
            super::google_ai_ultra_auth::access(
                &super::config::agent_dir().join("auth.json"),
                no_refresh,
            )
            .await?;
            return Ok(Some(Resolved {
                kind: AuthType::OAuth,
                value: None,
            }));
        }
        if let super::model_auth::Credential::AnthropicFederation(federation) = &credential {
            if model.is_some_and(|id| {
                args.model_profiles.model_adapter(provider, id)
                    != super::providers::Adapter::Anthropic
            }) {
                return Ok(None);
            }
            let headers = args
                .model_profiles
                .header_settings(provider, endpoint, model)
                .with_environment(args.model_keys.environment(
                    provider,
                    endpoint,
                    &args.model_profiles,
                ));
            let selected = if no_refresh {
                headers.anthropic_auth_without_refresh().await?
            } else {
                let (headers, selected) = headers.resolve_anthropic_auth().await?;
                selected.map(|name| {
                    let value = headers[&name].clone();
                    (name, Some(value))
                })
            };
            if let Some((name, value)) = selected {
                let value = value
                    .as_ref()
                    .map(|value| value.to_str().expect("validated Anthropic header"));
                let (kind, value) = match (name.as_str(), value) {
                    ("x-api-key", value) => (AuthType::ApiKey, value.map(str::trim)),
                    ("authorization", None) => (AuthType::UnresolvedAuthorization, None),
                    ("authorization", Some(value)) => {
                        let mut parts = value.split_ascii_whitespace();
                        match (parts.next(), parts.next(), parts.next()) {
                            (Some(scheme), Some(token), None)
                                if scheme.eq_ignore_ascii_case("bearer") =>
                            {
                                (AuthType::OAuth, Some(token))
                            }
                            _ => (AuthType::ApiKey, None),
                        }
                    }
                    _ => (AuthType::ApiKey, None),
                };
                return Ok(wanted
                    .is_none_or(|wanted| wanted == kind)
                    .then(|| Resolved {
                        kind,
                        value: value.map(str::to_owned),
                    }));
            }
            if wanted == Some(AuthType::ApiKey) {
                return Ok(None);
            }
            let value = if no_refresh {
                federation.check_identity_file().await?;
                None
            } else {
                Some(
                    federation
                        .access_with_minimum(&args.settings, minimum)
                        .await?,
                )
            };
            return Ok(Some(Resolved {
                kind: AuthType::OAuth,
                value,
            }));
        }
        if matches!(credential, super::model_auth::Credential::BedrockChain) {
            return Ok(
                (wanted.is_none() && bedrock_ambient_configured(false)).then_some(Resolved {
                    kind: AuthType::ApiKey,
                    value: None,
                }),
            );
        }
        if matches!(credential, super::model_auth::Credential::VertexAdc(_)) {
            return Ok((wanted.is_none()).then_some(Resolved {
                kind: AuthType::ApiKey,
                value: None,
            }));
        }
        if matches!(credential, super::model_auth::Credential::BedrockProfile(_)) {
            return Ok((wanted.is_none()).then_some(Resolved {
                kind: AuthType::ApiKey,
                value: None,
            }));
        }
        if matches!(credential, super::model_auth::Credential::ExtensionProvider) {
            return Ok((wanted.is_none()).then_some(Resolved {
                kind: AuthType::OAuth,
                value: None,
            }));
        }
        let kind = if args.model_keys.oauth(provider, endpoint) {
            AuthType::OAuth
        } else {
            AuthType::ApiKey
        };
        if wanted.is_some_and(|wanted| wanted != kind) {
            return Ok(None);
        }
        let value = if matches!(credential, super::model_auth::Credential::AnthropicOAuth) {
            super::anthropic_auth::access(
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else if matches!(credential, super::model_auth::Credential::ChatGpt) {
            super::chatgpt_auth::access_options(
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else if matches!(credential, super::model_auth::Credential::Codex) {
            super::codex_auth::access(
                &super::config::agent_dir().join("auth.json"),
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else if matches!(credential, super::model_auth::Credential::Copilot) {
            super::copilot_auth::access(
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else if matches!(credential, super::model_auth::Credential::Kimi) {
            super::kimi_auth::access(
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else if matches!(credential, super::model_auth::Credential::Xai) {
            super::xai_auth::access(
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else if matches!(credential, super::model_auth::Credential::Meta) {
            super::meta_auth::access(
                &args.settings,
                (wanted == Some(AuthType::OAuth)).then_some(minimum),
                no_refresh,
            )
            .await?
        } else {
            credential.resolve().await?
        };
        if !super::model_auth::valid_key(&value) {
            return Err(Error::Config("invalid provider credential".into()));
        }
        return Ok(Some(Resolved {
            kind,
            value: Some(value),
        }));
    }
    // Pi checks for configured AWS sources without contacting AWS. Such sources
    // do not expose a single API key that can safely be printed.
    if provider == &Provider::Bedrock && wanted.is_none() && bedrock_ambient_configured(true) {
        return Ok(Some(Resolved {
            kind: AuthType::ApiKey,
            value: None,
        }));
    }
    if provider == &Provider::Radius && wanted != Some(AuthType::ApiKey) {
        let gateway = radius_auth::Gateway::configured_with_settings(&args.settings)?;
        if gateway.model_endpoint().as_str() == endpoint {
            let access = if no_refresh {
                gateway.cached_access().await?
            } else if wanted == Some(AuthType::OAuth) {
                gateway.access_with_minimum(minimum).await?
            } else {
                gateway.access(minimum).await?
            };
            return Ok(access.map(|value| Resolved {
                kind: AuthType::OAuth,
                value: Some(value),
            }));
        }
    }
    Ok(None)
}

fn bedrock_ambient_configured(include_bearer: bool) -> bool {
    let has = |name| std::env::var(name).is_ok_and(|value| !value.is_empty());
    (include_bearer && has("AWS_BEARER_TOKEN_BEDROCK"))
        || has("AWS_PROFILE")
        || (has("AWS_ACCESS_KEY_ID") && has("AWS_SECRET_ACCESS_KEY"))
        || has("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        || has("AWS_CONTAINER_CREDENTIALS_FULL_URI")
        || has("AWS_WEB_IDENTITY_TOKEN_FILE")
}

fn emit(line: &str) -> Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{line}")?;
    out.flush()?;
    Ok(())
}

fn auth_type(entry: &Value) -> Option<AuthType> {
    match entry["type"].as_str() {
        Some("api_key") => Some(AuthType::ApiKey),
        Some("oauth") => Some(AuthType::OAuth),
        _ => None,
    }
}

fn radius_refresh_pending(entry: &Value) -> bool {
    entry
        .get(radius_auth::REFRESH_PENDING)
        .is_some_and(|pending| pending != false)
}

async fn logout(settings: &super::config::Settings, reference: &str) -> Result<i32> {
    use super::{auth_lock, config, model_auth, model_profiles};

    let printable = |value: &str| -> String {
        value
            .chars()
            .filter(|character| !character.is_control())
            .collect()
    };
    let path = config::agent_dir().join("auth.json");
    let data = config::read_auth_object(&path).await?;
    let exact = auth_type(&data[reference]).is_some();
    let profiles = match model_profiles::Profiles::load(&model_auth::Keys::parse(&data)) {
        Ok(profiles) => profiles,
        Err(_) if exact => model_profiles::Profiles::default(),
        Err(error) => return Err(error),
    };
    let (provider, id) = if exact {
        (profiles.provider(reference), reference.to_owned())
    } else {
        let provider = profiles.auth_provider(reference)?;
        let id = provider.as_ref().map_or(reference, Provider::id).to_owned();
        (provider, id)
    };
    let id = id.as_str();
    let name = printable(provider.as_ref().map_or(reference, |provider| {
        profiles.provider_display_name(provider)
    }));
    let stored = auth_type(&data[id]);
    if provider.is_none() && stored.is_none() {
        let mut ids: Vec<_> = data
            .as_object()
            .expect("auth object")
            .iter()
            .filter(|(_, entry)| auth_type(entry).is_some())
            .map(|(id, _)| printable(id))
            .collect();
        ids.sort_unstable();
        eprintln!("Unknown provider \"{name}\".");
        let saved = if ids.is_empty() {
            "none".into()
        } else {
            ids.join(", ")
        };
        eprintln!("Stored credentials: {saved}");
        return Ok(1);
    }

    let removed = match id {
        "openai-chatgpt" if stored != Some(AuthType::ApiKey) => {
            super::chatgpt_auth::logout(settings)
                .await?
                .then_some(AuthType::OAuth)
        }
        "radius" if stored == Some(AuthType::OAuth) || radius_refresh_pending(&data[id]) => {
            radius_auth::Gateway::configured_with_settings(settings)?
                .logout()
                .await?
                .then_some(AuthType::OAuth)
        }
        _ if stored.is_some() => {
            let guard = auth_lock::acquire_async(&path).await?;
            let data = config::read_auth_object_locked(&guard)?;
            let current = auth_type(&data[id]);
            if current.is_some()
                && (id != "radius"
                    || (current == Some(AuthType::ApiKey) && !radius_refresh_pending(&data[id])))
                && (id != "openai-chatgpt" || current == Some(AuthType::ApiKey))
            {
                config::update_object_locked(&path, Some(&guard), |entries| {
                    entries.remove(id);
                    Ok(())
                })?;
                current
            } else {
                None
            }
        }
        _ => None,
    };
    match removed {
        Some(AuthType::OAuth) => emit(&format!("Logged out of {name}."))?,
        Some(AuthType::ApiKey) => emit(&format!(
            "Removed stored API key for {name}. Environment variables and models.json config are unchanged."
        ))?,
        Some(AuthType::UnresolvedAuthorization) => {
            emit(&format!("Removed stored credentials for {name}."))?;
        }
        None => emit(&format!(
            "No stored credentials for {name}. Environment variables and models.json config are unchanged."
        ))?,
    }
    Ok(0)
}

pub(super) async fn run(mut args: Cli, command: AuthCommand) -> Result<i32> {
    // Auth commands are dispatched before normal interactive configuration is loaded.
    // Honor existing trust decisions without prompting in this noninteractive command.
    let explicit = if args.no_trust {
        Some(false)
    } else if args.trust || args.project.is_some() {
        Some(true)
    } else {
        None
    };
    args.trusted = super::config::project_trust(&args.workspace, explicit)?.unwrap_or(false);
    args.settings = super::config::Settings::load(&args.workspace, args.trusted)?;
    for warning in args.settings.diagnostics() {
        eprintln!("{warning}");
    }
    if args.api_key.is_some() {
        return Err(Error::Config(
            "omit --api-key when resolving configured credentials".into(),
        ));
    }
    if let AuthCommand::Login {
        provider,
        use_api_key,
        no_browser,
    } = command
    {
        return super::auth_login::login(&args, &provider, use_api_key, no_browser).await;
    }
    if let AuthCommand::Logout { provider } = command {
        return logout(&args.settings, &provider).await;
    }
    let name = args
        .provider_argument
        .as_deref()
        .or_else(|| args.model_explicit.then_some(args.model.as_str()))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| Error::Config("auth requires --provider or --model".into()))?;
    let configuration = super::model_auth::Keys::load_async()
        .await
        .and_then(|keys| {
            let profiles = super::model_profiles::Profiles::load(&keys)?
                .with_extension_providers(args.discover_extension_providers());
            Ok((profiles, keys))
        });
    match configuration {
        Ok((profiles, keys)) => {
            args.model_profiles = profiles;
            args.model_keys = keys;
        }
        Err(error) => {
            if let AuthCommand::Check { json, .. } = command {
                if json {
                    emit(
                        &json!({"status":"invalid","provider":name,"reason":"invalid_state"})
                            .to_string(),
                    )?;
                } else {
                    emit("invalid")?;
                }
                return Ok(2);
            }
            return Err(error);
        }
    }
    if let AuthCommand::Check {
        json,
        credentials,
        no_refresh,
    } = command
    {
        let mut status = "not_ready";
        let mut reason = Some("provider_not_found");
        let mut auth_type = None;
        let mut output_credential = None;
        let mut provider = name;
        let candidate = check_candidate(&args);
        if let Ok(Some(candidate)) = &candidate {
            provider = candidate.provider.id();
            match resolve(&args, candidate, no_refresh, Duration::ZERO, None).await {
                Ok(Some(value)) => {
                    if credentials && value.value.is_none() {
                        status = "not_ready";
                        reason = Some("credential_not_available");
                    } else {
                        status = "ready";
                        reason = None;
                        auth_type = match value.kind {
                            AuthType::ApiKey => Some("api_key"),
                            AuthType::OAuth => Some("oauth"),
                            AuthType::UnresolvedAuthorization => None,
                        };
                        if credentials {
                            output_credential = value.value;
                        }
                    }
                }
                Ok(None) => reason = Some("credentials_not_configured"),
                Err(_) => {
                    status = "invalid";
                    reason = Some("invalid_state");
                }
            }
        } else if candidate.is_err() {
            status = "invalid";
            reason = Some("invalid_state");
        }
        if json {
            let mut value = json!({"status":status,"provider":provider});
            if let Some(reason) = reason {
                value["reason"] = json!(reason);
            }
            if let Some(kind) = auth_type {
                value["authType"] = json!(kind);
            }
            if let Some(credential) = output_credential {
                value["credentials"] = json!(credential);
            }
            emit(&value.to_string())?;
        } else {
            emit(output_credential.as_deref().unwrap_or(status))?;
        }
        match status {
            "ready" => return Ok(0),
            "not_ready" => return Ok(1),
            _ => return Ok(2),
        }
    }

    let (kind, minimum, description) = match command {
        AuthCommand::PrintApiKey => (AuthType::ApiKey, Duration::ZERO, "API key"),
        AuthCommand::PrintBearerToken { min_expiry } => (
            AuthType::OAuth,
            min_expiry.unwrap_or(Duration::from_secs(30 * 60)),
            "OAuth bearer token",
        ),
        AuthCommand::Check { .. } | AuthCommand::Login { .. } | AuthCommand::Logout { .. } => {
            unreachable!("credential management already returned")
        }
    };
    let mut matches = Vec::new();
    let candidates = candidates(&args)?;
    for candidate in &candidates {
        if let Some(credential) = resolve(&args, candidate, false, minimum, Some(kind)).await?
            && let Some(value) = credential.value
        {
            matches.push((candidate.provider.id(), value));
        }
    }
    match matches.as_slice() {
        [(_, credential)] => emit(credential).map(|()| 0),
        [] if kind == AuthType::OAuth
            && candidates.iter().any(|candidate| candidate.provider.is_google_ai_ultra()) =>
        {
            Err(Error::Config(
                "Google AI Ultra access tokens are reserved for the configured app's direct model route"
                    .into(),
            ))
        }
        [] => Err(Error::Config(format!(
            "No usable {description} is configured for {name}"
        ))),
        _ => Err(Error::Config(format!(
            "Multiple configured providers matched ({}). Specify --provider.",
            matches
                .iter()
                .map(|(provider, _)| *provider)
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}
