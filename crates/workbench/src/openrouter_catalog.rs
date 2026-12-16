//! Refresh OpenRouter's account-specific chat catalog. Headless and worker
//! startup only read the last published snapshot.
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pi_rs::{Error, Result};
use reqwest::{StatusCode, Url};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Cli, config, http_proxy, model_auth, model_profiles};
use model_profiles::{Profiles, normalize_openrouter_catalog};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(15);

fn cache_path() -> PathBuf {
    config::agent_dir().join("openrouter-models.json")
}

fn models_url(endpoint: &str) -> Option<Url> {
    let mut url = Url::parse(endpoint).ok()?;
    let local = matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"));
    if !(url.scheme() == "https" || (local && url.scheme() == "http"))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let path = url.path().trim_end_matches('/');
    let base = path
        .strip_suffix("/chat/completions")
        .or_else(|| path.strip_suffix("/messages"))
        .or_else(|| path.strip_suffix("/responses"))?;
    url.set_path(&format!("{}/models/user", base.trim_end_matches('/')));
    Some(url)
}

fn route(url: &Url) -> String {
    format!("{:x}", Sha256::digest(url.as_str().as_bytes()))
}

fn read_cache(path: &Path) -> Result<Option<Vec<u8>>> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if !file.metadata()?.is_file() {
        return Err(Error::Config(
            "OpenRouter catalog must be a regular file".into(),
        ));
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}

fn saved(bytes: &[u8], url: &Url) -> Option<Value> {
    if bytes.len() > MAX_BYTES {
        return None;
    }
    let mut value: Value = serde_json::from_slice(bytes).ok()?;
    (value["version"] == 1 && value["route"] == route(url) && value["models"].is_object())
        .then(|| value["models"].take())
}

pub(super) fn endpoint(profiles: &Profiles) -> Option<&str> {
    let provider = profiles.provider("openrouter")?;
    Some(profiles.endpoint(&provider))
}

pub(super) fn cached(profiles: Profiles) -> Profiles {
    if profiles.warning().is_none()
        && let Some(url) = endpoint(&profiles).and_then(models_url)
        && let Ok(Some(bytes)) = read_cache(&cache_path())
        && let Some(catalog) = saved(&bytes, &url)
        && let Ok(updated) = profiles.with_openrouter_catalog(Some(&catalog))
    {
        return updated;
    }
    profiles
}

pub(super) fn overridden(args: &Cli, profiles: &Profiles) -> bool {
    profiles.provider("openrouter").is_some_and(|provider| {
        args.explicit_endpoint_for(&provider).is_some_and(|endpoint| {
            let configured = profiles.endpoint(&provider);
            endpoint != configured
                && models_url(endpoint).is_none_or(|url| Some(url) != models_url(configured))
        })
    })
}

fn refresh_target(args: &Cli) -> Option<(super::Provider, Url)> {
    if args.offline
        || args.worker_settings_stdin
        || args.model_profiles.warning().is_some()
        || overridden(args, &args.model_profiles)
    {
        return None;
    }
    let provider = args.model_profiles.provider("openrouter")?;
    let url = models_url(args.model_profiles.endpoint(&provider))?;
    Some((provider, url))
}

enum CredentialScope {
    Session,
    Configured,
}

fn authorization(
    args: &Cli,
    provider: &super::Provider,
    url: &Url,
    scope: CredentialScope,
) -> Option<(Option<model_auth::Credential>, bool)> {
    if matches!(scope, CredentialScope::Session)
        && let Some((_, initial_endpoint)) = args
            .initial_connection
            .as_ref()
            .filter(|(initial_provider, _)| initial_provider == provider)
    {
        let bound_endpoint = args
            .initial_model_endpoint
            .as_deref()
            .unwrap_or(initial_endpoint);
        if let Some(key) = args.model_override_token(provider, bound_endpoint) {
            // Both chat APIs can share the same account catalog. Keep the
            // override bound to the original origin and base path.
            return (models_url(bound_endpoint).as_ref() == Some(url))
                .then_some((Some(model_auth::Credential::Literal(key)), true));
        }
    }
    let endpoint = args.model_profiles.endpoint(provider);
    Some((args.configured_model_credential(provider, endpoint), false))
}

pub(super) fn eligible(args: &Cli) -> bool {
    refresh_target(args)
        .and_then(|(provider, url)| authorization(args, &provider, &url, CredentialScope::Session))
        .is_some_and(|(credential, _)| {
            credential.is_some() || args.model_profiles.has_openrouter_catalog()
        })
}

fn needs_startup_refresh(args: &Cli, interactive_terminal: bool) -> bool {
    interactive_terminal
        && matches!(args.command, None | Some(super::Command::Interactive))
        && args.model.is_empty()
        && args.provider.id() == "openrouter"
        && args.model_profiles.has_openrouter_catalog()
        && args.model_profiles.model_ids(&args.provider).is_empty()
        && eligible(args)
}

pub(super) async fn refresh_empty_startup_catalog(
    args: &mut Cli,
    interactive_terminal: bool,
) -> bool {
    // A default model is required before startup can reach the background refresh.
    if !needs_startup_refresh(args, interactive_terminal) {
        return false;
    }
    match fetch(args).await {
        Ok(Some(update)) => update.publish(args).unwrap_or(false),
        _ => false,
    }
}

fn unavailable() -> Error {
    Error::Config("Could not refresh the OpenRouter model catalog".into())
}

async fn request(
    args: &Cli,
    url: Url,
    credential: model_auth::Credential,
) -> Result<Option<Value>> {
    let key = credential.resolve().await.map_err(|_| unavailable())?;
    if key.trim().is_empty() {
        return Ok(None);
    }
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT);
    for proxy in http_proxy::configured(&args.settings)? {
        builder = builder.proxy(proxy);
    }
    let mut response = builder
        .build()
        .map_err(|_| unavailable())?
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .bearer_auth(key)
        .send()
        .await
        .map_err(|_| unavailable())?;
    match response.status() {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => {
            return Ok(None);
        }
        status if !status.is_success() => {
            return Err(Error::Config(format!(
                "OpenRouter model list request failed (HTTP {})",
                status.as_u16()
            )));
        }
        _ => {}
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
        if body.len().saturating_add(chunk.len()) > MAX_BYTES {
            return Err(Error::Config("OpenRouter model list is too large".into()));
        }
        body.extend_from_slice(&chunk);
    }
    let raw = serde_json::from_slice(&body).map_err(|_| unavailable())?;
    normalize_openrouter_catalog(&raw)
        .map(Some)
        .map_err(|_| unavailable())
}

// A picker can be closed, superseded or outlive a credential change. Fetch
// has no disk side effects. Only the owner of a current result may publish it.
#[derive(Clone, Debug)]
pub(super) struct Update {
    profile_revision: String,
    key_revision: Option<[u8; 32]>,
    previous: Option<[u8; 32]>,
    session_only: bool,
    document: Value,
}

fn fingerprint(bytes: Option<&[u8]>) -> Option<[u8; 32]> {
    bytes.map(|b| Sha256::digest(b).into())
}

impl Update {
    fn profiles(&self, args: &Cli) -> Result<Option<Profiles>> {
        if args.offline
            || overridden(args, &args.model_profiles)
            || args.model_profiles.revision() != self.profile_revision
            || args.model_keys.openrouter_revision() != self.key_revision
        {
            return Ok(None);
        }
        let models = &self.document["models"];
        args.model_profiles
            .with_openrouter_catalog((!models.is_null()).then_some(models))
            .map(Some)
    }

    fn save(&self, path: &Path) -> Result<bool> {
        self.save_with(path, config::write_json)
    }

    fn save_with(
        &self,
        path: &Path,
        write: impl FnOnce(&Path, &Value) -> Result<()>,
    ) -> Result<bool> {
        // Hold the same lock as login through publication. A new login must
        // start its refresh from the cache committed by the previous holder.
        let auth = super::auth_lock::acquire(&path.with_file_name("auth.json"))?;
        let keys = model_auth::Keys::parse(&config::read_auth_object_locked(&auth)?);
        if keys.openrouter_revision() != self.key_revision {
            return Ok(false);
        }
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        let current = read_cache(path)?;
        if current
            .as_deref()
            .and_then(|b| serde_json::from_slice::<Value>(b).ok())
            .as_ref()
            == Some(&self.document)
        {
            return Ok(true);
        }
        if fingerprint(current.as_deref()) != self.previous {
            return Ok(false);
        }
        if serde_json::to_vec_pretty(&self.document)?.len() >= MAX_BYTES {
            return Err(Error::Config("OpenRouter model list is too large".into()));
        }
        auth.check()?;
        write(path, &self.document)?;
        Ok(true)
    }

    pub(super) fn publish(self, args: &mut Cli) -> Result<bool> {
        self.publish_at(args, &cache_path())
    }

    fn publish_at(self, args: &mut Cli, path: &Path) -> Result<bool> {
        let Some(profiles) = self.profiles(args)? else {
            return Ok(false);
        };
        if !self.session_only && !self.save(path)? {
            return Ok(false);
        }
        args.model_profiles = profiles;
        args.openrouter_session_catalog = self.session_only;
        args.thinking_profile = None;
        Ok(true)
    }
}

pub(super) async fn fetch(args: &Cli) -> Result<Option<Update>> {
    fetch_with_scope(args, CredentialScope::Session).await
}

async fn fetch_with_scope(args: &Cli, scope: CredentialScope) -> Result<Option<Update>> {
    let Some((provider, url)) = refresh_target(args) else {
        return Ok(None);
    };
    let Some((credential, session_only)) = authorization(args, &provider, &url, scope) else {
        return Ok(None);
    };
    if credential.is_none() && !args.model_profiles.has_openrouter_catalog() {
        return Ok(None);
    }
    let previous = if session_only {
        None
    } else {
        fingerprint(read_cache(&cache_path())?.as_deref())
    };
    let catalog = match credential {
        Some(credential) => tokio::time::timeout(TIMEOUT, request(args, url.clone(), credential))
            .await
            .map_err(|_| unavailable())??,
        None => None,
    };
    // Validate before publishing. A transient or malformed response must
    // never replace the previous offline snapshot.
    args.model_profiles
        .with_openrouter_catalog(catalog.as_ref())?;
    Ok(Some(Update {
        profile_revision: args.model_profiles.revision().to_owned(),
        key_revision: args.model_keys.openrouter_revision(),
        previous,
        session_only,
        document: json!({"version":1,"route":route(&url),"models":catalog}),
    }))
}

pub(super) async fn update(args: &Cli) -> Result<()> {
    if let Some(update) = fetch_with_scope(args, CredentialScope::Configured).await?
        && !update.save(&cache_path())?
    {
        return Err(Error::Config(
            "OpenRouter model catalog changed during refresh".into(),
        ));
    }
    Ok(())
}

pub(super) async fn after_login(args: &Cli, provider: &str) {
    if args.offline || provider != "openrouter" {
        return;
    }
    let refresh = async {
        let mut current = args.clone();
        current.model_keys = model_auth::Keys::load_async().await?;
        current.model_profiles = cached(Profiles::load(&current.model_keys)?);
        update(&current).await
    };
    if refresh.await.is_err() {
        eprintln!("Could not refresh the OpenRouter model catalog; using cached models.");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_endpoint_owns_its_model_list() {
        assert_eq!(
            models_url("https://us.openrouter.ai/api/v1/chat/completions")
                .unwrap()
                .as_str(),
            "https://us.openrouter.ai/api/v1/models/user"
        );
        let local = models_url("http://127.0.0.1:4311/proxy/v1/messages").unwrap();
        assert_eq!(local.as_str(), "http://127.0.0.1:4311/proxy/v1/models/user");
        for endpoint in [
            "http://example.org/api/v1/chat/completions",
            "https://example.org/chat/completions?key=test",
            "https://user@example.org/chat/completions",
            "https://example.org/api/v1/chat/completions/other",
        ] {
            assert!(models_url(endpoint).is_none());
        }
    }

    fn fixture_args() -> Cli {
        use clap::Parser;

        let mut args = Cli::parse_from([
            "pi",
            "--provider",
            "openrouter",
            "--model",
            "openai/gpt-5.6-sol",
            "--api-key",
            "fixture-inline",
        ]);
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model_keys = model_auth::Keys::parse(&json!({
            "openrouter": {"type": "api_key", "key": "fixture-saved", "endpoint": args.endpoint}
        }));
        args
    }

    #[test]
    fn catalog_refresh_uses_the_cli_key_across_chat_apis_on_the_same_base_url() {
        let mut args = fixture_args();
        let provider = args.provider.clone();
        args.model = "anthropic/claude-fable-5.2".into();
        args.bind_initial_model_endpoint();
        let chat_endpoint = args.model_endpoint_for(&provider, Some(&args.model));
        assert_eq!(chat_endpoint, "https://openrouter.ai/api/v1/messages");
        let url = models_url(&args.endpoint).unwrap();
        let chat = args
            .model_request_authorization(
                &args.model_profiles,
                &provider,
                chat_endpoint,
                Some(&args.model),
            )
            .0;
        assert_eq!(
            chat.as_ref().and_then(model_auth::Credential::literal),
            Some("fixture-inline")
        );

        for base in [
            "https://openrouter.ai/api/v1",
            "https://us.openrouter.ai/api/v1",
            "https://eu.openrouter.ai/api/v1",
            "https://relay.example/proxy/v1",
        ] {
            let completions = format!("{base}/chat/completions");
            let messages = format!("{base}/messages");
            args.model_profiles = Profiles::parse(&json!({
                "providers": {"openrouter": {"baseUrl": base, "apiKey": "fixture-saved"}}
            }))
            .unwrap();
            args.initial_connection = Some((provider.clone(), messages.clone()));
            args.initial_model_endpoint = Some(messages);
            args.endpoint_explicit = true;
            assert!(!overridden(&args, &args.model_profiles));
            let (_, url) = refresh_target(&args).unwrap();
            assert_eq!(url, models_url(&completions).unwrap());
            let (credential, session_only) =
                authorization(&args, &provider, &url, CredentialScope::Session).unwrap();
            assert_eq!(
                credential.as_ref().and_then(model_auth::Credential::literal),
                Some("fixture-inline")
            );
            assert!(session_only);
        }

        // Configured refreshes use the saved key independently of interactive CLI overrides.
        let args = fixture_args();
        let (configured, session_only) =
            authorization(&args, &provider, &url, CredentialScope::Configured).unwrap();
        assert_eq!(
            configured.as_ref().and_then(model_auth::Credential::literal),
            Some("fixture-saved")
        );
        assert!(!session_only);
    }

    #[test]
    fn mismatched_cli_key_route_skips_refresh_without_a_saved_key_fallback() {
        let mut args = fixture_args();
        args.model_profiles = Profiles::parse(&json!({
            "providers": {"openrouter": {
                "baseUrl": "https://us.openrouter.ai/api/v1",
                "apiKey": "fixture-other-account"
            }}
        }))
        .unwrap()
        .with_openrouter_catalog(Some(&json!({"openai/gpt-5.6-sol": {}})))
        .unwrap();
        let provider = args.provider.clone();
        args.initial_connection = Some((
            provider.clone(),
            "https://us.openrouter.ai/api/v1/chat/completions".into(),
        ));
        let (_, url) = refresh_target(&args).unwrap();
        for endpoint in [
            "https://openrouter.ai/api/v1/messages",
            "https://eu.openrouter.ai/api/v1/messages",
            "https://us.openrouter.ai/different/v1/messages",
            "https://us.openrouter.ai:8443/api/v1/messages",
            "https://relay.example/api/v1/messages",
        ] {
            let mut args = args.clone();
            args.initial_model_endpoint = Some(endpoint.into());
            assert!(authorization(&args, &provider, &url, CredentialScope::Session).is_none());
            assert!(!eligible(&args));

            args.endpoint_explicit = true;
            args.initial_connection = Some((provider.clone(), endpoint.into()));
            assert!(overridden(&args, &args.model_profiles));
            assert!(refresh_target(&args).is_none());
        }
    }

    #[test]
    fn a_different_providers_cli_key_is_not_used_for_openrouter() {
        let mut args = fixture_args();
        let provider = args.provider.clone();
        let url = models_url(&args.endpoint).unwrap();
        args.initial_connection = Some((super::super::Provider::Anthropic, args.endpoint.clone()));
        args.initial_model_endpoint = Some(args.endpoint.clone());
        let (credential, session_only) =
            authorization(&args, &provider, &url, CredentialScope::Session).unwrap();
        assert_eq!(
            credential.as_ref().and_then(model_auth::Credential::literal),
            Some("fixture-saved")
        );
        assert!(!session_only);
    }

    #[test]
    fn runtime_key_catalog_leaves_the_shared_cache_intact() {
        let mut args = fixture_args();
        let provider = args.provider.clone();
        args.model = "anthropic/claude-fable-5.2".into();
        args.bind_initial_model_endpoint();
        let url = models_url(&args.endpoint).unwrap();
        let (_, session_only) =
            authorization(&args, &provider, &url, CredentialScope::Session).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let saved = json!({"version":1,"route":route(&url),"models":{"openai/gpt-5.6-sol":{}}});
        config::write_json(&path, &saved).unwrap();
        let before = read_cache(&path).unwrap().unwrap();
        let update = Update {
            profile_revision: args.model_profiles.revision().to_owned(),
            key_revision: args.model_keys.openrouter_revision(),
            previous: fingerprint(Some(&before)),
            session_only,
            document: json!({"version":1,"route":route(&url),"models":{"openai/gpt-6.2-sol":{"maxTokens":8192}}}),
        };

        assert!(update.publish_at(&mut args, &path).unwrap());
        assert!(args.openrouter_session_catalog);
        assert_eq!(
            args.model_profiles.model_ids(&provider),
            ["openai/gpt-6.2-sol"]
        );
        assert_eq!(
            args.model_profiles
                .model(&provider, "openai/gpt-6.2-sol")
                .unwrap()
                .max_tokens,
            Some(8192)
        );
        assert_eq!(read_cache(&path).unwrap().unwrap(), before);
    }

    #[test]
    fn an_empty_account_cache_can_refresh_before_default_model_selection() {
        let mut args = fixture_args();
        args.model.clear();
        args.api_key = None;
        let empty = normalize_openrouter_catalog(&json!({"data":[]})).unwrap();
        let url = models_url(&args.endpoint).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        config::write_json(
            &dir.path().join("auth.json"),
            &json!({
                "openrouter": {"type": "api_key", "key": "fixture-saved", "endpoint": args.endpoint}
            }),
        )
        .unwrap();
        config::write_json(
            &path,
            &json!({"version":1,"route":route(&url),"models":empty}),
        )
        .unwrap();
        let bytes = read_cache(&path).unwrap().unwrap();
        let catalog = saved(&bytes, &url).unwrap();
        args.model_profiles = args
            .model_profiles
            .with_openrouter_catalog(Some(&catalog))
            .unwrap();

        let models = args.model_profiles.model_ids(&args.provider);
        assert!(
            super::super::model_selection::default_for_provider(&args.provider, &models).is_none()
        );
        assert!(needs_startup_refresh(&args, true));
        assert!(!needs_startup_refresh(&args, false));
        args.offline = true;
        assert!(!needs_startup_refresh(&args, true));
        args.offline = false;
        args.worker_settings_stdin = true;
        assert!(!needs_startup_refresh(&args, true));
        args.worker_settings_stdin = false;

        let update = Update {
            profile_revision: args.model_profiles.revision().to_owned(),
            key_revision: args.model_keys.openrouter_revision(),
            previous: fingerprint(Some(&bytes)),
            session_only: false,
            document: json!({"version":1,"route":route(&url),"models":{"openai/gpt-6.2-sol":{}}}),
        };
        assert!(update.publish_at(&mut args, &path).unwrap());
        assert!(!needs_startup_refresh(&args, true));
        let models = args.model_profiles.model_ids(&args.provider);
        assert_eq!(
            super::super::model_selection::default_for_provider(&args.provider, &models)
                .map(String::as_str),
            Some("openai/gpt-6.2-sol")
        );
    }

    #[test]
    fn a_late_response_from_an_older_login_cannot_win_the_cache_race() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        let auth = dir.path().join("auth.json");
        let login = |key: &str| {
            let data = json!({"openrouter":{"type":"api_key","key":key}});
            config::write_json(&auth, &data).unwrap();
            Update {
                profile_revision: String::new(),
                key_revision: model_auth::Keys::parse(&data).openrouter_revision(),
                previous: None,
                session_only: false,
                document: json!({"version":1,"route":"local","models":{}}),
            }
        };
        let stale = login("fixture-previous");
        let current = login("fixture-current");
        assert!(!stale.save(&path).unwrap());
        assert!(!path.exists());
        // Logging out of a different provider must not reject a fresh catalog.
        let mut credentials = super::config::read_object(&auth).unwrap();
        credentials["mistral"] = json!({"type":"api_key","key":"other-fixture"});
        let mut session = model_auth::Keys::parse(&credentials);
        session.forget("mistral");
        let current = Update {
            key_revision: session.openrouter_revision(),
            ..current
        };
        assert!(current.save(&path).unwrap());
        assert!(!stale.save(&path).unwrap());
    }

    #[tokio::test]
    async fn login_and_catalog_publication_share_the_auth_lock() {
        let dir = tempfile::tempdir().unwrap();
        let auth = dir.path().join("auth.json");
        let path = dir.path().join("openrouter-models.json");
        let account = |key: &str| json!({"openrouter":{"type":"api_key","key":key}});
        let previous = account("fixture-previous");
        let current = account("fixture-current");
        config::write_json(&auth, &previous).unwrap();
        let url = models_url("https://example.com/v1/chat/completions").unwrap();
        let stale = Update {
            profile_revision: String::new(),
            key_revision: model_auth::Keys::parse(&previous).openrouter_revision(),
            previous: None,
            session_only: false,
            document: json!({
                "version": 1, "route": route(&url), "models": {"openai/gpt-5.6-sol": {}}
            }),
        };
        let replace_login = || {
            config::update_object(&auth, |entries| {
                entries.insert("openrouter".into(), current["openrouter"].clone());
                Ok(())
            })
        };

        let published = stale
            .save_with(&path, |path, document| {
                // A writer in a Tokio context tries the shared lock without waiting.
                assert!(replace_login().is_err());
                config::write_json(path, document)
            })
            .unwrap();
        assert!(published);

        replace_login().unwrap();
        let bytes = read_cache(&path).unwrap().unwrap();
        let fresh = Update {
            key_revision: model_auth::Keys::parse(&current).openrouter_revision(),
            previous: fingerprint(Some(&bytes)),
            document: json!({
                "version": 1, "route": route(&url), "models": {"openai/gpt-6.2-sol": {}}
            }),
            ..stale.clone()
        };
        assert!(fresh.save(&path).unwrap());
        assert!(!stale.save(&path).unwrap());
        assert_eq!(
            saved(&read_cache(&path).unwrap().unwrap(), &url),
            Some(json!({"openai/gpt-6.2-sol": {}}))
        );
    }

    #[test]
    fn cache_distinguishes_empty_access_from_fallback_and_rejects_stale_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        let a = models_url("https://example.org/a/chat/completions").unwrap();
        let b = models_url("https://example.org/b/chat/completions").unwrap();
        let mut update = Update {
            profile_revision: String::new(),
            key_revision: None,
            previous: None,
            session_only: false,
            document: json!({"version":1, "route":route(&a), "models":{}}),
        };
        assert!(update.save(&path).unwrap());
        let bytes = read_cache(&path).unwrap().unwrap();
        assert_eq!(saved(&bytes, &a), Some(json!({})));
        assert!(saved(&bytes, &b).is_none());
        assert!(saved(b"{", &a).is_none());
        assert!(update.save(&path).unwrap());
        update.document["models"] = Value::Null;
        assert!(!update.save(&path).unwrap());
        assert_eq!(read_cache(&path).unwrap().unwrap(), bytes);
        update.previous = fingerprint(Some(&bytes));
        assert!(update.save(&path).unwrap());
        assert!(saved(&read_cache(&path).unwrap().unwrap(), &a).is_none());
    }
}
