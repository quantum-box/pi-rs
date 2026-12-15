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

pub(super) fn cached(profiles: Profiles) -> Profiles {
    if profiles.warning().is_none()
        && let Some(provider) = profiles.provider("openrouter")
        && let Some(url) = models_url(profiles.endpoint(&provider))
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
        args.explicit_endpoint_for(&provider)
            .is_some_and(|endpoint| endpoint != profiles.endpoint(&provider))
    })
}

pub(super) fn eligible(args: &Cli) -> bool {
    if args.offline
        || args.model_profiles.warning().is_some()
        || overridden(args, &args.model_profiles)
    {
        return false;
    }
    let Some(provider) = args.model_profiles.provider("openrouter") else {
        return false;
    };
    let endpoint = args.model_profiles.endpoint(&provider);
    // Never send the selected model's --api-key or a worker override to
    // another endpoint during an implicit refresh.
    models_url(endpoint).is_some()
        && (args.model_profiles.has_openrouter_catalog()
            || args
                .configured_model_credential(&provider, endpoint)
                .is_some())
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
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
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
        // The caller's in-memory revision alone does not notice a successful
        // login in another process while the HTTP request was in flight.
        let auth = path.with_file_name("auth.json");
        if model_auth::Keys::load_path(&auth)?.openrouter_revision() != self.key_revision {
            return Ok(false);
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
        config::write_json(path, &self.document)?;
        Ok(true)
    }

    pub(super) fn publish(self, args: &mut Cli) -> Result<bool> {
        let Some(profiles) = self.profiles(args)? else {
            return Ok(false);
        };
        if !self.save(&cache_path())? {
            return Ok(false);
        }
        args.model_profiles = profiles;
        args.thinking_profile = None;
        Ok(true)
    }
}

pub(super) async fn fetch(args: &Cli) -> Result<Option<Update>> {
    if !eligible(args) {
        return Ok(None);
    }
    let provider = args
        .model_profiles
        .provider("openrouter")
        .ok_or_else(unavailable)?;
    let endpoint = args.model_profiles.endpoint(&provider);
    let url = models_url(endpoint).ok_or_else(unavailable)?;
    let previous = fingerprint(read_cache(&cache_path())?.as_deref());
    let catalog = match args.configured_model_credential(&provider, endpoint) {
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
        document: json!({"version":1,"route":route(&url),"models":catalog}),
    }))
}

pub(super) async fn update(args: &Cli) -> Result<()> {
    if let Some(update) = fetch(args).await?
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
