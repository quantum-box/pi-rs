//! Refresh OpenRouter's account-specific chat catalog. Headless and worker
//! startup only read the last published snapshot.
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pi_rs::{Error, Result};
use reqwest::{StatusCode, Url};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{
    Cli, config, http_proxy, model_auth, model_profiles,
    model_selection::{Catalog, ScopedChoice, keeps_relay_catalog},
};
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

fn saved(bytes: &[u8], url: &Url, sources: &Value) -> Option<Value> {
    if bytes.len() > MAX_BYTES {
        return None;
    }
    let mut value: Value = serde_json::from_slice(bytes).ok()?;
    (value["version"] == 2
        && value["route"] == route(url)
        && value["sources"]["credentialSource"] == sources["credentialSource"]
        && value["sources"]["files"]["models"] == sources["files"]["models"]
        && (sources["credentialSource"] != "auth"
            || value["sources"]["files"]["auth"] == sources["files"]["auth"])
        && value["models"].is_object())
    .then(|| value["models"].take())
}

// Record file generations, independent of the contents of the credentials.
// On Unix, file identity also detects replacement with a copied mtime.
fn file_version(path: &Path) -> Result<Value> {
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Value::Null),
        Err(error) => return Err(error.into()),
    };
    let modified = filetime::FileTime::from_last_modification_time(&metadata);
    let modified = json!([modified.unix_seconds(), modified.nanoseconds()]);
    #[cfg(unix)]
    let version = {
        use std::os::unix::fs::MetadataExt;
        json!([
            modified,
            metadata.dev(),
            metadata.ino(),
            metadata.ctime(),
            metadata.ctime_nsec()
        ])
    };
    #[cfg(not(unix))]
    let version = json!([
        modified,
        filetime::FileTime::from_creation_time(&metadata)
            .map(|time| [time.unix_seconds(), i64::from(time.nanoseconds())])
    ]);
    Ok(version)
}

fn file_versions(directory: &Path) -> Result<Value> {
    Ok(json!({
        "auth": file_version(&directory.join("auth.json"))?,
        "models": file_version(&directory.join("models.json"))?,
    }))
}

// An auth writer can carry an existing snapshot across its own replacement
// while the shared auth lock still excludes login and catalog publication.
pub(super) struct AuthCatalog {
    auth_path: PathBuf,
    path: PathBuf,
    document: Value,
}

impl AuthCatalog {
    pub(super) fn load(auth_path: &Path) -> Option<Self> {
        let path = auth_path.with_file_name("openrouter-models.json");
        if !std::fs::metadata(&path).ok()?.is_file() {
            return None;
        }
        let bytes = read_cache(&path).ok()??;
        if bytes.len() > MAX_BYTES {
            return None;
        }
        let document: Value = serde_json::from_slice(&bytes).ok()?;
        (document["version"] == 2
            && document["sources"]["credentialSource"] == "auth"
            && document["sources"]["files"]["auth"].is_array()
            && document["models"].is_object())
        .then(|| Self {
            auth_path: auth_path.to_owned(),
            path,
            document,
        })
    }

    pub(super) fn matches_auth_file(&self) -> bool {
        file_version(&self.auth_path)
            .is_ok_and(|version| self.document["sources"]["files"]["auth"] == version)
    }

    pub(super) fn preserve(
        mut self,
        guard: &super::auth_lock::Guard,
        previous_login: [u8; 32],
    ) -> Result<()> {
        let version = file_version(&self.auth_path)?;
        let auth = config::read_auth_object_locked(guard)?;
        if model_auth::Keys::parse(&auth).openrouter_revision() == Some(previous_login)
            && version == file_version(&self.auth_path)?
        {
            self.document["sources"]["files"]["auth"] = version;
            guard.check()?;
            config::write_json(&self.path, &self.document)?;
        }
        Ok(())
    }
}

fn shared_sources(
    args: &Cli,
    profiles: &Profiles,
    provider: &super::Provider,
    account: &Account,
    directory: &Path,
) -> Result<Option<Value>> {
    let Some(literal) = account
        .credential
        .as_ref()
        .and_then(model_auth::Credential::literal)
    else {
        return Ok(None);
    };
    let endpoint = profiles.endpoint(provider);
    let from_auth = account.source == CredentialSource::Auth;
    let from_models = account.source == CredentialSource::Models
        && profiles
            .configured_api_key(provider, endpoint)
            .is_some_and(|raw| raw == literal && !raw.contains('$'));
    if !(from_auth || from_models) {
        // Environment variables and credential commands may change independently
        // of any file. A later process cannot verify their catalog.
        return Ok(None);
    }

    let versions = file_versions(directory)?;
    let auth = config::read_object(&directory.join("auth.json"))?;
    let keys = model_auth::Keys::parse(&auth);
    let data = config::read_object(&directory.join("models.json"))?;
    if args.model_keys.openrouter_revision() != keys.openrouter_revision()
        || profiles.base_revision() != Profiles::load_data(&keys, &data)?.base_revision()
        || versions != file_versions(directory)?
    {
        return Err(Error::Config(
            "OpenRouter configuration changed during refresh".into(),
        ));
    }

    if from_auth
        && !auth.as_object().is_some_and(|entries| {
            let mut entries = entries
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("openrouter"));
            let Some((_, entry)) = entries.next() else {
                return false;
            };
            entries.next().is_none()
                && (entry["type"] == "oauth" && entry["access"].as_str() == Some(literal)
                    || entry["type"] == "api_key"
                        && entry["key"].as_str() == Some(literal)
                        && (entry["literal"] == true || !literal.contains('$')))
        })
    {
        return Ok(None);
    }
    let mut versions = versions;
    if !from_auth {
        // The reader still verifies that the selected key comes from models.json.
        versions["auth"] = Value::Null;
    }
    Ok(Some(
        json!({"credentialSource": if from_auth { "auth" } else { "models" }, "files": versions}),
    ))
}

pub(super) fn cached(args: &Cli, profiles: Profiles) -> Profiles {
    cached_at(args, profiles, &cache_path())
}

fn cached_at(args: &Cli, profiles: Profiles, path: &Path) -> Profiles {
    if profiles.warning().is_none()
        && !overridden(args, &profiles)
        && (args.initial_connection.is_some()
            || (args.api_key.is_none() && std::env::var_os("PI_RS_MODEL_TOKEN").is_none()))
        && let Some(provider) = profiles.provider("openrouter")
        && let Some(url) = models_url(profiles.endpoint(&provider))
        && let Ok(Some(bytes)) = read_cache(path)
        && let Some(account) =
            authorization(args, &profiles, &provider, &url, CredentialScope::Session)
        && let Some(directory) = path.parent()
        && let Ok(Some(sources)) = shared_sources(args, &profiles, &provider, &account, directory)
        && let Some(catalog) = saved(&bytes, &url, &sources)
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

#[derive(Clone, Copy)]
enum CredentialScope {
    Session,
    Configured,
}

#[derive(Clone, Copy, PartialEq)]
enum CredentialSource {
    Inline,
    Auth,
    Models,
    Environment,
}

#[derive(Clone, PartialEq)]
pub(super) struct Account {
    url: Url,
    credential: Option<model_auth::Credential>,
    source: CredentialSource,
}

fn configured_credential(
    args: &Cli,
    profiles: &Profiles,
    provider: &super::Provider,
    endpoint: &str,
) -> (Option<model_auth::Credential>, CredentialSource) {
    let credential = args.configured_model_credential_for_profiles(profiles, provider, endpoint);
    let source = if args.model_keys.credential(provider, endpoint).is_some()
        || args
            .model_keys
            .custom_credential(provider, endpoint, profiles)
            .is_some()
    {
        CredentialSource::Auth
    } else if profiles.credential(provider, endpoint).is_some() {
        CredentialSource::Models
    } else {
        CredentialSource::Environment
    };
    (credential, source)
}

fn session_credential(
    args: &Cli,
    profiles: &Profiles,
    provider: &super::Provider,
    endpoint: &str,
) -> (Option<model_auth::Credential>, CredentialSource) {
    if let Some(key) = args.model_override_token(provider, endpoint) {
        return (
            Some(model_auth::Credential::Literal(key)),
            CredentialSource::Inline,
        );
    }
    configured_credential(args, profiles, provider, endpoint)
}

fn authorization(
    args: &Cli,
    profiles: &Profiles,
    provider: &super::Provider,
    url: &Url,
    scope: CredentialScope,
) -> Option<Account> {
    let endpoint = profiles.endpoint(provider);
    if profiles
        .header_settings(provider, endpoint, None)
        .overrides_catalog_authorization()
    {
        return None;
    }
    let configured = configured_credential(args, profiles, provider, endpoint);
    let selected = if matches!(scope, CredentialScope::Session) {
        let bound = args
            .initial_connection
            .as_ref()
            .filter(|(initial, _)| initial == provider)
            .map(|(_, endpoint)| args.initial_model_endpoint.as_deref().unwrap_or(endpoint));
        let bound = bound.map(|endpoint| {
            (endpoint, session_credential(args, profiles, provider, endpoint))
        });
        // The startup route binds CLI overrides. Configured credentials follow
        // the current provider route when models.json is reloaded.
        let selected = if let Some((bound, selected)) = bound
            && (selected.1 == CredentialSource::Inline
                || args.explicit_endpoint_for(provider).is_some())
        {
            // Both chat APIs can share a catalog if origin, base path and account agree.
            if models_url(bound).as_ref() != Some(url)
                || (selected.1 != CredentialSource::Inline && selected != configured)
            {
                return None;
            }
            selected
        } else {
            configured
        };

        if args.initial_connection.is_some() && args.provider == *provider && !args.model.is_empty()
        {
            let model = if args.model_is_literal {
                args.model.as_str()
            } else {
                let id = super::model_selection::qualified_model(&args.model, profiles)
                    .filter(|(named, _)| named == provider)
                    .map_or(args.model.as_str(), |(_, id)| id);
                super::model_selection::thinking_suffix(id)
                    .filter(|_| !profiles.has_model_definition(provider, id))
                    .map_or(id, |(model, _)| model)
            };
            let active_endpoint = args
                .explicit_endpoint_for(provider)
                .or_else(|| profiles.model_endpoint(provider, model))
                .unwrap_or(endpoint);
            if models_url(active_endpoint).as_ref() != Some(url)
                || profiles
                    .header_settings(provider, active_endpoint, Some(model))
                    .overrides_catalog_authorization()
                || session_credential(args, profiles, provider, active_endpoint) != selected
            {
                return None;
            }
        }
        selected
    } else {
        configured
    };
    Some(Account {
        url: url.clone(),
        credential: selected.0,
        source: selected.1,
    })
}

pub(super) fn account(args: &Cli, profiles: &Profiles) -> Option<Account> {
    let provider = profiles.provider("openrouter")?;
    let url = models_url(profiles.endpoint(&provider))?;
    authorization(args, profiles, &provider, &url, CredentialScope::Session)
}

#[derive(Clone)]
pub(super) struct SessionCatalog {
    account: Account,
    base_revision: String,
    key_revision: Option<[u8; 32]>,
    snapshot: std::sync::Arc<Value>,
}

impl SessionCatalog {
    pub(super) fn from_profiles(
        account: Account,
        profiles: &Profiles,
        key_revision: Option<[u8; 32]>,
    ) -> Option<Self> {
        Some(Self {
            account,
            base_revision: profiles.base_revision().to_owned(),
            key_revision,
            snapshot: std::sync::Arc::new(profiles.openrouter_snapshot()?.clone()),
        })
    }
}

pub(super) fn reuse(args: &Cli, profiles: Profiles) -> Profiles {
    if let Some(catalog) = &args.openrouter_session_catalog
        && profiles.warning().is_none()
        && !overridden(args, &profiles)
        && profiles.base_revision() == catalog.base_revision
        && args.model_keys.openrouter_revision() == catalog.key_revision
        && account(args, &profiles).as_ref() == Some(&catalog.account)
        && let Ok(updated) = profiles.with_openrouter_catalog(Some(catalog.snapshot.as_ref()))
    {
        return updated;
    }
    cached(args, profiles)
}

pub(super) fn filter_cycle_candidates(args: &Cli, choices: &mut Vec<ScopedChoice>) {
    if args.worker_settings_stdin
        || args.model_profiles.has_openrouter_catalog()
        || !choices
            .iter()
            .any(|choice| choice.provider.id() == "openrouter")
    {
        return;
    }

    // An alternate model can suspend the provider account's filter. Read its
    // snapshot once so cycling back still respects the candidate's own route.
    let mut target = args.clone();
    target.model.clear();
    let Some(catalog_account) = account(&target, &target.model_profiles) else {
        return;
    };
    if account(args, &args.model_profiles).as_ref() == Some(&catalog_account) {
        return;
    }
    target.model_profiles = reuse(&target, target.model_profiles.clone());
    filter_cycle_candidates_for_catalog(args, target, choices);
}

pub(super) fn filter_cycle_candidates_for_catalog(
    args: &Cli,
    mut target: Cli,
    choices: &mut Vec<ScopedChoice>,
) {
    use super::model_selection::{cached_catalogs, scoped_choices};

    if !target.model_profiles.has_openrouter_catalog() {
        return;
    }
    target.model.clear();
    let Some(catalog_account) = account(&target, &target.model_profiles) else {
        return;
    };
    let Some(provider) = target.model_profiles.provider("openrouter") else {
        return;
    };
    target.provider.clone_from(&provider);
    target.model_is_literal = true;
    let uses_catalog = |target: &mut Cli, model: &str| {
        target.model.clear();
        target.model.push_str(model);
        account(target, &target.model_profiles).as_ref() == Some(&catalog_account)
    };
    let excluded: Vec<_> = choices
        .iter()
        .map(|choice| {
            choice.provider == provider
                && !target
                    .model_profiles
                    .has_model_definition(&provider, &choice.model)
                && uses_catalog(&mut target, &choice.model)
        })
        .collect();
    if !excluded.iter().any(|&excluded| excluded) {
        return;
    }

    let original = std::mem::take(choices).into_iter();
    if args.model_scope_patterns.is_empty() {
        choices.extend(
            original
                .zip(excluded)
                .filter_map(|(choice, excluded)| (!excluded).then_some(choice)),
        );
        return;
    }

    let pinned = has_scoped_relay(args, &args.model_scope);
    let same_model = |left: &ScopedChoice, right: &ScopedChoice| {
        left.provider == right.provider && left.model == right.model
    };

    // Locate each pattern in the existing cycle before replacing its masked
    // matches. A later pattern may have matched the same ID before deduplication.
    let mut patterns_at = vec![Vec::new(); original.len() + 1];
    let mut cursor = 0;
    for pattern in &args.model_scope_patterns {
        let resolved = prior_matches(args, pattern);
        let mut slot = None;
        let mut end = cursor;
        for (index, choice) in original.as_slice().iter().enumerate() {
            if resolved.iter().any(|matched| same_model(choice, matched)) {
                end = end.max(index + 1);
                if excluded[index] {
                    slot.get_or_insert(index.max(cursor));
                }
            }
        }
        if let Some(slot) = slot {
            patterns_at[slot].push((pattern.as_str(), resolved));
        }
        cursor = end;
    }

    // Resolve replacements from the full destination catalog. A separate
    // relay pattern may have selected only a partial match for this one.
    let mut catalogs = cached_catalogs(args);
    let mut models = target.model_profiles.model_ids(&provider);
    models.retain(|model| uses_catalog(&mut target, model));
    let catalog = Catalog::static_models(&target, provider.clone(), models);
    if let Some(source) = catalogs
        .iter_mut()
        .find(|source| source.provider == provider)
    {
        *source = catalog;
    } else {
        catalogs.push(catalog);
    }

    let mut push_unique = |choice: ScopedChoice| {
        if !choices.iter().any(|prior| same_model(prior, &choice)) {
            choices.push(choice);
        }
    };
    let mut retained = original.zip(excluded);
    for patterns in patterns_at {
        for (pattern, source) in patterns {
            let (replacements, _) = scoped_choices([pattern], &catalogs);
            // The pattern owns its relay selection, even if a different relay
            // has since advertised a literal ID matching its thinking suffix.
            let selected_relay = pinned && has_scoped_relay(args, &source);
            for choice in replacements {
                if source.iter().any(|prior| same_model(prior, &choice)) {
                    continue;
                }
                // A replacement can also match a later relay slot. Leave its
                // position and thinking level to the pattern that selected it.
                if pinned
                    && keeps_relay_catalog(args, &choice.provider)
                    && (selected_relay || already_scoped_relay(args, &choice))
                {
                    continue;
                }
                push_unique(choice);
            }
        }
        if let Some((choice, false)) = retained.next() {
            push_unique(choice);
        }
    }
}

fn has_scoped_relay(args: &Cli, scope: &[ScopedChoice]) -> bool {
    scope
        .iter()
        .any(|choice| keeps_relay_catalog(args, &choice.provider))
}

fn already_scoped_relay(args: &Cli, choice: &ScopedChoice) -> bool {
    use super::model_selection::available_catalog_model;

    let advertised = available_catalog_model(args, &choice.provider, &choice.model);
    args.model_scope.iter().any(|prior| {
        prior.provider == choice.provider
            && (prior.model == choice.model
                || advertised.is_some()
                    && advertised == available_catalog_model(args, &prior.provider, &prior.model))
    })
}

pub(super) fn reconcile_route(args: &mut Cli, previous: Option<Account>) -> bool {
    let current = account(args, &args.model_profiles);
    if args.worker_settings_stdin
        || (previous == current
            && (current.is_some() || !args.model_profiles.has_openrouter_catalog()))
    {
        return false;
    }

    let profiles = reuse(args, args.model_profiles.without_openrouter_catalog());
    if profiles.revision() == args.model_profiles.revision() {
        return false;
    }
    args.model_profiles = profiles;
    args.thinking_profile = None;
    if !args.model_scope_patterns.is_empty() {
        let mut catalogs = super::model_selection::cached_catalogs(args);
        // Include retained defaults when matching the patterns that establish cycle order.
        for choice in &args.model_scope {
            if args.is_retired_qwen_relay_model(&choice.provider, &choice.model) {
                args.include_unconfirmed_qwen_default_in_scope(
                    &choice.provider,
                    &choice.model,
                    &mut catalogs,
                );
            }
        }
        refresh_model_scope(args, &mut catalogs);
    }
    true
}

fn prior_matches(args: &Cli, pattern: &str) -> Vec<ScopedChoice> {
    // A workspace or credential change can remove a previously resolved ID.
    args.model_scope_matches
        .get(pattern)
        .into_iter()
        .flatten()
        .filter(|prior| {
            args.model_scope.iter().any(|active| {
                active.provider == prior.provider && active.model == prior.model
            })
        })
        .cloned()
        .collect()
}

fn refreshed_choices(args: &mut Cli, catalogs: &mut [Catalog]) -> Vec<ScopedChoice> {
    use super::model_selection::scoped_choices;

    // Use the actual matches, not another lookup by display name. The new
    // account can change both the model metadata and the provider order.
    let mut next = std::collections::BTreeMap::new();
    let mut pinned = Vec::new();
    for pattern in &args.model_scope_patterns {
        let mut relays = prior_matches(args, pattern);
        relays.retain(|choice| keeps_relay_catalog(args, &choice.provider));
        if relays.is_empty() {
            next.insert(
                pattern.clone(),
                scoped_choices([pattern.as_str()], catalogs).0,
            );
        } else {
            pinned.push((pattern, relays));
        }
    }

    // Resolve unrelated patterns first, while all providers are available.
    // For a bound pattern only its own relay IDs may match a second time.
    for (pattern, relays) in pinned {
        for catalog in catalogs.iter_mut() {
            if keeps_relay_catalog(args, &catalog.provider) {
                let ids = relays
                    .iter()
                    .filter(|choice| choice.provider == catalog.provider)
                    .map(|choice| choice.model.clone())
                    .collect();
                *catalog = Catalog::static_models(args, catalog.provider.clone(), ids);
            }
        }
        let mut matches = scoped_choices([pattern.as_str()], catalogs).0;
        for choice in relays {
            if !matches.iter().any(|entry| {
                entry.provider == choice.provider && entry.model == choice.model
            }) {
                matches.push(choice);
            }
        }
        next.insert(pattern.clone(), matches);
    }
    args.model_scope_matches = next;
    args.model_scope_patterns
        .iter()
        .flat_map(|pattern| args.model_scope_matches[pattern].iter().cloned())
        .collect()
}

pub(super) fn refresh_model_scope(args: &mut Cli, catalogs: &mut [Catalog]) {
    let resolved = refreshed_choices(args, catalogs);
    let mut retained = args
        .model_scope
        .iter()
        .filter(|choice| choice.provider.id() != "openrouter");
    let mut scope = Vec::new();
    // A refreshed pattern can introduce a choice from any provider. Keep
    // unrelated choices in their existing order even if discovery omitted them.
    for choice in resolved {
        let same_model =
            |prior: &ScopedChoice| prior.provider == choice.provider && prior.model == choice.model;
        if let Some(index) = retained.clone().position(same_model) {
            scope.extend(retained.by_ref().take(index + 1).cloned());
        } else if !scope.iter().any(same_model) {
            scope.push(choice);
        }
    }
    scope.extend(retained.cloned());
    args.model_scope = scope;
}

pub(super) fn eligible(args: &Cli) -> bool {
    refresh_target(args)
        .and_then(|(provider, url)| {
            authorization(
                args,
                &args.model_profiles,
                &provider,
                &url,
                CredentialScope::Session,
            )
        })
        .is_some_and(|account| {
            account.credential.is_some() || args.model_profiles.has_openrouter_catalog()
        })
}

pub(super) fn can_refresh_at_startup(args: &Cli) -> bool {
    args.provider.id() == "openrouter"
        && refresh_target(args).is_some()
        && account(args, &args.model_profiles).is_some_and(|account| {
            account
                .credential
                .as_ref()
                .and_then(model_auth::Credential::literal)
                .is_some()
        })
}

fn needs_startup_refresh(args: &Cli, interactive_terminal: bool) -> bool {
    interactive_terminal
        && matches!(args.command, None | Some(super::Command::Interactive))
        && args.model.is_empty()
        && (!args.model_profiles.has_openrouter_catalog()
            || args.model_profiles.model_ids(&args.provider).is_empty())
        && can_refresh_at_startup(args)
}

pub(super) async fn refresh_startup_catalog(args: &mut Cli, interactive_terminal: bool) -> bool {
    // Choose the default from the current account whenever there is no usable snapshot.
    if !needs_startup_refresh(args, interactive_terminal) {
        return false;
    }
    publish_startup_catalog(args).await
}

pub(super) async fn refresh_automatic_startup_catalog(
    args: &mut Cli,
    choice: &ScopedChoice,
    interactive_terminal: bool,
    refresh: impl std::ops::AsyncFnOnce(&mut Cli) -> bool,
) -> bool {
    if !interactive_terminal
        || !matches!(args.command, None | Some(super::Command::Interactive))
        || args.model_explicit
        || args.continue_session
        || args.resume_session.is_some()
        || args.fork_session.is_some()
        || (!args.no_session && args.session.is_file())
        || choice.provider.id() != "openrouter"
        || args.model_profiles.has_openrouter_catalog()
    {
        return false;
    }

    // The provisional selection is needed to check model-specific URLs and headers.
    let mut candidate = args.clone();
    candidate.endpoint = args.endpoint_for(&choice.provider).to_owned();
    candidate.provider.clone_from(&choice.provider);
    candidate.model.clone_from(&choice.model);
    candidate.model_is_literal = true;
    if !can_refresh_at_startup(&candidate) {
        return false;
    }

    if refresh(&mut candidate).await {
        args.model_profiles = candidate.model_profiles;
        args.openrouter_session_catalog = candidate.openrouter_session_catalog;
        args.thinking_profile = None;
    }
    // A failed request keeps the existing catalog. Avoid retrying it on TUI entry.
    true
}

pub(super) async fn publish_startup_catalog(args: &mut Cli) -> bool {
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
#[derive(Clone)]
pub(super) struct Update {
    account: Option<Account>,
    profile_revision: String,
    key_revision: Option<[u8; 32]>,
    previous: Option<[u8; 32]>,
    session_only: bool,
    document: Value,
}

fn cache_fingerprint(bytes: Option<&[u8]>, update: &Value) -> Option<[u8; 32]> {
    let mut current: Value = serde_json::from_slice(bytes?).ok()?;
    // A previous models.json generation cannot block the current one, even
    // if an editor saved it while an old writer was inside its final rename.
    if current["version"] != update["version"]
        || current["route"] != update["route"]
        || current["sources"]["files"]["models"] != update["sources"]["files"]["models"]
    {
        return None;
    }
    // An unrelated auth write can carry the same catalog to a new file generation.
    current["sources"]["files"].as_object_mut()?.remove("auth");
    Some(Sha256::digest(current.to_string()).into())
}

impl Update {
    fn profiles(&self, args: &Cli) -> Result<Option<Profiles>> {
        if args.offline
            || overridden(args, &args.model_profiles)
            || args.model_profiles.revision() != self.profile_revision
            || args.model_keys.openrouter_revision() != self.key_revision
            || self.account.as_ref() != account(args, &args.model_profiles).as_ref()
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
        let auth_path = path.with_file_name("auth.json");
        let auth = super::auth_lock::acquire(&auth_path)?;
        let auth_version = file_version(&auth_path)?;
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
        let directory = path.parent().expect("catalog directory");
        let mut document = self.document.clone();
        let sources = document.get_mut("sources").ok_or_else(unavailable)?;
        let versions = file_versions(directory)?;
        if versions["auth"] != auth_version || versions["models"] != sources["files"]["models"] {
            return Ok(false);
        }
        // An unrelated auth.json edit can leave the OpenRouter login intact.
        if sources["credentialSource"] == "auth" {
            sources["files"]["auth"] = versions["auth"].clone();
        }
        let current = read_cache(path)?;
        if current
            .as_deref()
            .and_then(|b| serde_json::from_slice::<Value>(b).ok())
            .as_ref()
            == Some(&document)
        {
            return Ok(file_versions(directory)? == versions);
        }
        if cache_fingerprint(current.as_deref(), &document) != self.previous {
            return Ok(false);
        }
        if serde_json::to_vec_pretty(&document)?.len() >= MAX_BYTES {
            return Err(Error::Config("OpenRouter model list is too large".into()));
        }
        auth.check()?;
        write(path, &document)?;
        Ok(file_versions(directory)? == versions)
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
        args.openrouter_session_catalog =
            self.account
                .filter(|_| self.session_only)
                .and_then(|account| {
                    SessionCatalog::from_profiles(account, &profiles, self.key_revision)
                });
        args.model_profiles = profiles;
        args.thinking_profile = None;
        Ok(true)
    }
}

pub(super) async fn fetch(args: &Cli) -> Result<Option<Update>> {
    fetch_with_scope(args, CredentialScope::Session).await
}

async fn fetch_with_scope(args: &Cli, scope: CredentialScope) -> Result<Option<Update>> {
    let Some((mut update, url, credential)) = prepare_update(args, scope, &cache_path())? else {
        return Ok(None);
    };
    let catalog = match credential {
        Some(credential) => tokio::time::timeout(TIMEOUT, request(args, url, credential))
            .await
            .map_err(|_| unavailable())??,
        None => None,
    };
    // Transient or malformed responses must leave the previous snapshot available.
    args.model_profiles
        .with_openrouter_catalog(catalog.as_ref())?;
    update.document["models"] = json!(catalog);
    Ok(Some(update))
}

fn prepare_update(
    args: &Cli,
    scope: CredentialScope,
    path: &Path,
) -> Result<Option<(Update, Url, Option<model_auth::Credential>)>> {
    let Some((provider, url)) = refresh_target(args) else {
        return Ok(None);
    };
    let Some(selected) = authorization(args, &args.model_profiles, &provider, &url, scope) else {
        return Ok(None);
    };
    if selected.credential.is_none() && !args.model_profiles.has_openrouter_catalog() {
        return Ok(None);
    }
    let sources = shared_sources(
        args,
        &args.model_profiles,
        &provider,
        &selected,
        path.parent().expect("catalog directory"),
    )?;
    let credential = selected.credential.clone();
    let account = matches!(scope, CredentialScope::Session).then_some(selected);
    if matches!(scope, CredentialScope::Configured) && sources.is_none() && credential.is_some() {
        return Err(Error::Config(
            "OpenRouter catalog caching requires a file-backed API key or login".into(),
        ));
    }
    let session_only = sources.is_none();
    let mut document = json!({"version":2,"route":route(&url)});
    let previous = if let Some(sources) = sources {
        document["sources"] = sources;
        cache_fingerprint(read_cache(path)?.as_deref(), &document)
    } else {
        None
    };
    Ok(Some((
        Update {
            account,
            profile_revision: args.model_profiles.revision().to_owned(),
            key_revision: args.model_keys.openrouter_revision(),
            previous,
            session_only,
            document,
        },
        url,
        credential,
    )))
}

pub(super) async fn update(args: &Cli) -> Result<()> {
    if let Some(update) = fetch_with_scope(args, CredentialScope::Configured).await?
        && !update.session_only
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
        current.model_profiles = Profiles::load(&current.model_keys)?;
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
            let account = authorization(
                &args,
                &args.model_profiles,
                &provider,
                &url,
                CredentialScope::Session,
            )
            .unwrap();
            assert_eq!(
                account
                    .credential
                    .as_ref()
                    .and_then(model_auth::Credential::literal),
                Some("fixture-inline")
            );
            assert!(account.source == CredentialSource::Inline);
        }

        // Configured refreshes use the saved key independently of interactive CLI overrides.
        let args = fixture_args();
        let configured = authorization(
            &args,
            &args.model_profiles,
            &provider,
            &url,
            CredentialScope::Configured,
        )
        .unwrap();
        assert_eq!(
            configured
                .credential
                .as_ref()
                .and_then(model_auth::Credential::literal),
            Some("fixture-saved")
        );
        assert!(configured.source == CredentialSource::Auth);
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
            assert!(
                authorization(
                    &args,
                    &args.model_profiles,
                    &provider,
                    &url,
                    CredentialScope::Session
                )
                .is_none()
            );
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
        let account = authorization(
            &args,
            &args.model_profiles,
            &provider,
            &url,
            CredentialScope::Session,
        )
        .unwrap();
        assert_eq!(
            account
                .credential
                .as_ref()
                .and_then(model_auth::Credential::literal),
            Some("fixture-saved")
        );
        assert!(account.source == CredentialSource::Auth);
    }

    #[test]
    fn runtime_key_catalog_leaves_the_shared_cache_intact() {
        let mut args = fixture_args();
        let provider = args.provider.clone();
        args.model = "anthropic/claude-fable-5.2".into();
        args.bind_initial_model_endpoint();
        let url = models_url(&args.endpoint).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let saved = json!({"version":1,"route":route(&url),"models":{"openai/gpt-5.6-sol":{}}});
        config::write_json(&path, &saved).unwrap();
        let before = read_cache(&path).unwrap().unwrap();
        let (mut update, _, _) = prepare_update(&args, CredentialScope::Session, &path)
            .unwrap()
            .unwrap();
        assert!(update.session_only);
        update.document["models"] = json!({"openai/gpt-6.2-sol":{"maxTokens":8192}});

        assert!(update.publish_at(&mut args, &path).unwrap());
        assert!(args.openrouter_session_catalog.is_some());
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
    fn a_model_switch_reuses_the_session_catalog_only_on_its_original_route() {
        let mut args = fixture_args();
        let regular = args.model.clone();
        let provider = args.provider.clone();
        let alternate = "fixture/alternate";
        args.model_profiles = Profiles::parse(&json!({
            "providers": {"openrouter":{
                "apiKey":"fixture-saved",
                "models":[{
                    "id":alternate,
                    "baseUrl":"https://alternate.invalid/v1",
                    "headers":{"Authorization":"Bearer fixture-alternate"}
                }]
            }}
        }))
        .unwrap();
        args.model_is_literal = true;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("openrouter-models.json");
        let (mut update, _, _) = prepare_update(&args, CredentialScope::Session, &path)
            .unwrap()
            .unwrap();
        assert!(update.session_only);
        // An empty account result is still an active filter.
        update.document["models"] = json!({});
        assert!(update.publish_at(&mut args, &path).unwrap());
        assert_eq!(args.model_profiles.model_ids(&provider), [alternate]);
        args.offline = true;

        let away = args
            .prepare_model_change(
                provider.clone(),
                alternate.into(),
                None,
                pi_rs::ModelSelectSource::Set,
                super::super::ModelChangeMode::Live,
            )
            .unwrap();
        assert!(!away.model_profiles.has_openrouter_catalog());
        assert!(away.model_profiles.model_ids(&provider).contains(&regular));
        let back = away
            .prepare_model_change(
                provider.clone(),
                regular,
                None,
                pi_rs::ModelSelectSource::Set,
                super::super::ModelChangeMode::Live,
            )
            .unwrap();
        assert_eq!(back.model_profiles.openrouter_snapshot(), Some(&json!({})));
        assert_eq!(back.model_profiles.model_ids(&provider), [alternate]);
        assert!(!path.exists());
    }

    #[test]
    fn a_pending_catalog_requires_the_same_session_authorization_at_publication() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let mut args = fixture_args();
        args.model_profiles = Profiles::parse(&json!({
            "providers": {"openrouter": {
                "baseUrl": "https://relay.example/v1",
                "api": "openai-completions",
                "models": [
                    {"id": "fixture/initial"},
                    {"id": "fixture/same-account"},
                    {"id": "fixture/other-account", "headers": {
                        "Authorization": "Bearer fixture-other-key"
                    }}
                ]
            }}
        }))
        .unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model = "fixture/initial".into();
        args.model_is_literal = true;
        args.bind_initial_model_endpoint();

        let (mut update, _, credential) = prepare_update(&args, CredentialScope::Session, &path)
            .unwrap()
            .unwrap();
        assert_eq!(
            credential
                .as_ref()
                .and_then(model_auth::Credential::literal),
            Some("fixture-inline")
        );
        update.document["models"] = json!({"openai/gpt-6.2-sol":{}});

        args.model = "fixture/other-account".into();
        assert!(!eligible(&args));
        assert!(!update.clone().publish_at(&mut args, &path).unwrap());
        assert!(!args.model_profiles.has_openrouter_catalog());
        assert!(!path.exists());

        args.model = "fixture/same-account".into();
        args.api_key = Some("fixture-replaced-inline".into());
        assert!(!update.clone().publish_at(&mut args, &path).unwrap());
        assert!(!args.model_profiles.has_openrouter_catalog());

        args.api_key = Some("fixture-inline".into());
        assert!(update.publish_at(&mut args, &path).unwrap());
        assert!(args.model_profiles.has_openrouter_catalog());
    }

    #[test]
    fn an_empty_account_cache_can_refresh_before_default_model_selection() {
        let mut args = fixture_args();
        args.model.clear();
        args.api_key = None;
        args.initial_connection = Some((super::super::Provider::Anthropic, String::new()));
        args.model_profiles = Profiles::load_data(&args.model_keys, &json!({})).unwrap();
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
        let sources =
            json!({"credentialSource":"auth", "files":file_versions(dir.path()).unwrap()});
        config::write_json(
            &path,
            &json!({"version":2,"route":route(&url),"sources":sources,"models":empty}),
        )
        .unwrap();
        let bytes = read_cache(&path).unwrap().unwrap();
        let catalog = saved(&bytes, &url, &sources).unwrap();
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

        let (mut update, _, _) = prepare_update(&args, CredentialScope::Session, &path)
            .unwrap()
            .unwrap();
        assert!(!update.session_only);
        update.document["models"] = json!({"openai/gpt-6.2-sol":{}});
        assert!(update.publish_at(&mut args, &path).unwrap());
        assert_eq!(
            saved(&read_cache(&path).unwrap().unwrap(), &url, &sources),
            Some(json!({"openai/gpt-6.2-sol":{}}))
        );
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
        let path = dir.path().join("openrouter-models.json");
        let auth = dir.path().join("auth.json");
        let login = |key: &str| {
            let data = json!({"openrouter":{"type":"api_key","key":key}});
            config::write_json(&auth, &data).unwrap();
            Update {
                account: None,
                profile_revision: String::new(),
                key_revision: model_auth::Keys::parse(&data).openrouter_revision(),
                previous: None,
                session_only: false,
                document: json!({
                    "version":2, "route":"local", "models":{},
                    "sources":{"credentialSource":"auth", "files": file_versions(dir.path()).unwrap()}
                }),
            }
        };
        let stale = login("fixture-previous");
        let current = login("fixture-current");
        assert!(!stale.save(&path).unwrap());
        assert!(!path.exists());
        // Logging out of a different provider must not reject a fresh catalog.
        let mut credentials = super::config::read_object(&auth).unwrap();
        credentials["mistral"] = json!({"type":"api_key","key":"other-fixture"});
        config::write_json(&auth, &credentials).unwrap();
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
            account: None,
            profile_revision: String::new(),
            key_revision: model_auth::Keys::parse(&previous).openrouter_revision(),
            previous: None,
            session_only: false,
            document: json!({
                "version": 2, "route": route(&url), "models": {"openai/gpt-5.6-sol": {}},
                "sources":{"credentialSource":"auth", "files":file_versions(dir.path()).unwrap()}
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
        let sources =
            json!({"credentialSource":"auth", "files":file_versions(dir.path()).unwrap()});
        let fresh = Update {
            key_revision: model_auth::Keys::parse(&current).openrouter_revision(),
            previous: cache_fingerprint(Some(&bytes), &stale.document),
            document: json!({
                "version": 2, "route": route(&url), "sources":sources,
                "models": {"openai/gpt-6.2-sol": {}}
            }),
            ..stale.clone()
        };
        assert!(fresh.save(&path).unwrap());
        assert!(!stale.save(&path).unwrap());
        assert_eq!(
            saved(&read_cache(&path).unwrap().unwrap(), &url, &sources),
            Some(json!({"openai/gpt-6.2-sol": {}}))
        );
    }

    fn configure_fixture_models(directory: &Path, key: &str) -> Cli {
        use clap::Parser;

        let data = json!({
            "providers": {"openrouter":{"baseUrl":"https://relay.example/v1","apiKey":key}}
        });
        config::write_json(&directory.join("models.json"), &data).unwrap();
        let mut args = Cli::parse_from(["pi", "--provider", "openrouter"]);
        args.model_keys = model_auth::Keys::load_path(&directory.join("auth.json")).unwrap();
        args.model_profiles = Profiles::load_data(&args.model_keys, &data).unwrap();
        args.provider = args.model_profiles.provider("openrouter").unwrap();
        args.model.clear();
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        // Isolate configured-account assertions from any ambient inline override.
        args.initial_connection = Some((super::super::Provider::Anthropic, String::new()));
        args
    }

    #[test]
    fn inline_account_ignores_the_shared_snapshot_before_choosing_a_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let mut args = configure_fixture_models(dir.path(), "fixture-account-a");
        let (mut shared, _, _) = prepare_update(&args, CredentialScope::Configured, &path)
            .unwrap()
            .unwrap();
        shared.document["models"] = json!({"openai/gpt-5.6-sol":{}});
        assert!(shared.save(&path).unwrap());
        assert!(cached_at(&args, args.model_profiles.clone(), &path).has_openrouter_catalog());
        let before = read_cache(&path).unwrap().unwrap();

        args.api_key = Some("fixture-account-b".into());
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        args.model_profiles = cached_at(&args, args.model_profiles.clone(), &path);
        assert!(!args.model_profiles.has_openrouter_catalog());
        assert!(needs_startup_refresh(&args, true));
        let (mut session, _, credential) = prepare_update(&args, CredentialScope::Session, &path)
            .unwrap()
            .unwrap();
        assert!(session.session_only);
        assert_eq!(
            credential
                .as_ref()
                .and_then(model_auth::Credential::literal),
            Some("fixture-account-b")
        );
        session.document["models"] = json!({"openai/gpt-6.2-sol":{}});
        assert!(session.publish_at(&mut args, &path).unwrap());
        let available = args.model_profiles.model_ids(&args.provider);
        assert_eq!(
            super::super::model_selection::default_for_provider(&args.provider, &available)
                .map(String::as_str),
            Some("openai/gpt-6.2-sol")
        );
        assert_eq!(read_cache(&path).unwrap().unwrap(), before);
    }

    #[test]
    fn an_unrelated_auth_write_keeps_the_snapshot_and_the_pending_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let auth_path = dir.path().join("auth.json");
        let auth = json!({
            "openrouter": {
                "type": "api_key", "key": "fixture-stored",
                "endpoint": "https://relay.example/v1/chat/completions"
            },
            "anthropic": {"type": "api_key", "key": "fixture-unrelated"}
        });
        config::write_json(&auth_path, &auth).unwrap();
        let mut args = configure_fixture_models(dir.path(), "fixture-fallback");
        let (mut first, _, _) = prepare_update(&args, CredentialScope::Configured, &path)
            .unwrap()
            .unwrap();
        assert_eq!(first.document["sources"]["credentialSource"], "auth");
        first.document["models"] = json!({"openai/gpt-5.6-sol":{}});
        assert!(first.save(&path).unwrap());
        let (mut pending, _, _) = prepare_update(&args, CredentialScope::Configured, &path)
            .unwrap()
            .unwrap();
        assert!(pending.previous.is_some());

        config::update_object(&auth_path, |entries| {
            entries.remove("anthropic");
            Ok(())
        })
        .unwrap();
        args.model_keys = model_auth::Keys::load_path(&auth_path).unwrap();
        assert_eq!(
            cached_at(&args, args.model_profiles.clone(), &path).model_ids(&args.provider),
            ["openai/gpt-5.6-sol"]
        );
        pending.document["models"] = json!({"openai/gpt-6.2-sol":{}});
        assert!(pending.save(&path).unwrap());
        assert_eq!(
            cached_at(&args, args.model_profiles.clone(), &path).model_ids(&args.provider),
            ["openai/gpt-6.2-sol"]
        );
    }

    #[test]
    fn rotating_the_models_file_key_rejects_old_responses_and_cached_models() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let first = configure_fixture_models(dir.path(), "fixture-account-a");
        let (mut existing, _, _) = prepare_update(&first, CredentialScope::Configured, &path)
            .unwrap()
            .unwrap();
        existing.document["models"] = json!({"openai/gpt-5.6-sol":{}});
        assert!(existing.save(&path).unwrap());
        let (mut stale, _, _) = prepare_update(&first, CredentialScope::Configured, &path)
            .unwrap()
            .unwrap();

        let second = configure_fixture_models(dir.path(), "fixture-account-b");
        assert!(!cached_at(&second, second.model_profiles.clone(), &path).has_openrouter_catalog());
        assert!(!cached_at(&first, first.model_profiles.clone(), &path).has_openrouter_catalog());
        let (mut fresh, _, _) = prepare_update(&second, CredentialScope::Configured, &path)
            .unwrap()
            .unwrap();
        // Both requests began before either of these responses could publish.
        stale.document["models"] = json!({"openai/gpt-5.5":{}});
        assert!(!stale.save(&path).unwrap());
        fresh.document["models"] = json!({"openai/gpt-6.2-sol":{}});
        assert!(fresh.save(&path).unwrap());
        let applied = cached_at(&second, second.model_profiles.clone(), &path);
        assert_eq!(applied.model_ids(&second.provider), ["openai/gpt-6.2-sol"]);
        let wire = std::fs::read_to_string(path).unwrap();
        assert!(!wire.contains("fixture-account-"));
        assert!(!wire.contains(&format!("{:x}", Sha256::digest(b"fixture-account-b"))));
    }

    #[test]
    fn cache_distinguishes_empty_access_from_fallback_and_rejects_stale_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openrouter-models.json");
        let a = models_url("https://example.org/a/chat/completions").unwrap();
        let b = models_url("https://example.org/b/chat/completions").unwrap();
        let sources =
            json!({"credentialSource":"models", "files":file_versions(dir.path()).unwrap()});
        let mut update = Update {
            account: None,
            profile_revision: String::new(),
            key_revision: None,
            previous: None,
            session_only: false,
            document: json!({"version":2, "route":route(&a), "sources":sources, "models":{}}),
        };
        assert!(update.save(&path).unwrap());
        let bytes = read_cache(&path).unwrap().unwrap();
        assert_eq!(saved(&bytes, &a, &sources), Some(json!({})));
        assert!(saved(&bytes, &b, &sources).is_none());
        assert!(saved(b"{", &a, &sources).is_none());
        let legacy = json!({"version":1,"route":route(&a),"models":{}});
        assert!(saved(&serde_json::to_vec(&legacy).unwrap(), &a, &sources).is_none());
        assert!(update.save(&path).unwrap());
        update.document["models"] = Value::Null;
        assert!(!update.save(&path).unwrap());
        assert_eq!(read_cache(&path).unwrap().unwrap(), bytes);
        update.previous = cache_fingerprint(Some(&bytes), &update.document);
        assert!(update.save(&path).unwrap());
        assert!(saved(&read_cache(&path).unwrap().unwrap(), &a, &sources).is_none());
    }
}
