//! Workbench login and locked credential storage for the app's Google AI Ultra client.
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use pi_rs::google::{
    AI_ULTRA_PROVIDER_ID, DEFAULT_ENDPOINT,
    oauth::{CALLBACK_PATH, GoogleAiUltraClient, GoogleAiUltraCredential, LOGIN_TIMEOUT},
};
use pi_rs::{Error, Result};
use reqwest::Url;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use super::{auth_lock, config, meta_auth::LoginControl, model_auth};

const CLIENT_ID_ENV: &str = "PI_GOOGLE_AI_ULTRA_CLIENT_ID";
const CLIENT_SECRET_ENV: &str = "PI_GOOGLE_AI_ULTRA_CLIENT_SECRET";
pub(super) const SIGN_IN_TERMS: &str = "Google may log and review prompts and responses under its Unpaid Services terms: https://ai.google.dev/gemini-api/terms#unpaid-services";
pub(super) type ManualRedirect = oneshot::Sender<Result<String>>;

fn client_registration(env: impl Fn(&str) -> Option<String>) -> Option<(String, String)> {
    let id = env(CLIENT_ID_ENV).filter(|value| !value.trim().is_empty())?;
    let secret = env(CLIENT_SECRET_ENV).filter(|value| !value.trim().is_empty())?;
    Some((id, secret))
}

pub(super) fn enabled(env: impl Fn(&str) -> Option<String>) -> bool {
    client_registration(env).is_some()
}

pub(super) fn setup_error() -> Error {
    Error::Config(format!(
        "set {CLIENT_ID_ENV} and {CLIENT_SECRET_ENV} for an approved Google AI Ultra Desktop OAuth client"
    ))
}

fn configured_client() -> Result<GoogleAiUltraClient> {
    let (id, secret) =
        client_registration(|name| std::env::var(name).ok()).ok_or_else(setup_error)?;
    GoogleAiUltraClient::new(id, secret)
}

fn read_entry(entry: &Value) -> Option<GoogleAiUltraCredential> {
    if entry["type"] != "oauth"
        || entry
            .get("endpoint")
            .is_some_and(|endpoint| endpoint != DEFAULT_ENDPOINT)
    {
        return None;
    }
    serde_json::from_value(entry.clone()).ok()
}

pub(super) fn has_configured_credential(entry: &Value) -> bool {
    read_entry(entry).is_some_and(|credential| {
        client_registration(|name| std::env::var(name).ok()).is_some_and(|(id, _)| {
            entry["clientId"] == id && model_auth::valid_key(credential.access())
        })
    })
}

fn stored_value(credential: &GoogleAiUltraCredential) -> Result<Value> {
    let mut entry = serde_json::to_value(credential)?;
    entry["type"] = "oauth".into();
    Ok(entry)
}

pub(super) async fn login(
    control: LoginControl,
    open_browser: bool,
    announce: impl FnOnce(&Url) -> Option<oneshot::Receiver<Result<String>>>,
) -> Result<()> {
    let client = configured_client()?;
    let path = config::agent_dir().join("auth.json");
    let (previous, target) = {
        let guard = auth_lock::acquire_async(&path).await?;
        let previous = config::read_auth_object_locked(&guard)?
            .get(AI_ULTRA_PROVIDER_ID)
            .cloned();
        (previous, guard.auth_path()?.to_owned())
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let callback_url = Url::parse(&format!("http://{}{CALLBACK_PATH}", listener.local_addr()?))
        .expect("loopback Google AI Ultra callback URL");
    let login = client.start_login(&callback_url)?;
    let manual = announce(login.authorization_url());
    if open_browser {
        let url = login.authorization_url().clone();
        tokio::spawn(async move {
            let _ = pi_rs_coding_agent::oauth_callback::open_browser(url.as_str()).await;
        });
    }
    let (redirect, callback) = tokio::time::timeout(LOGIN_TIMEOUT, async {
        use pi_rs_coding_agent::oauth_callback::{manual_redirect, receive};
        let receive_callback = receive(&listener, &callback_url, login.state());
        tokio::pin!(receive_callback);
        if let Some(manual) = manual {
            tokio::select! {
                biased;
                callback = &mut receive_callback => {
                    let callback = callback?;
                    return Ok((callback.url.clone(), Some(callback)));
                }
                input = manual => {
                    if let Ok(input) = input {
                        let url = manual_redirect(&input?, &callback_url, login.state())
                            .ok_or_else(|| Error::Config("invalid Google AI Ultra redirect URL".into()))?;
                        return Ok((url, None));
                    }
                }
            }
        }
        let callback = receive_callback.await?;
        Ok::<_, Error>((callback.url.clone(), Some(callback)))
    })
    .await
    .map_err(|_| Error::Config("Google AI Ultra sign-in timed out".into()))??;
    let result = async {
        let credential = login.finish(&redirect).await?;
        let entry = stored_value(&credential)?;
        let guard = auth_lock::acquire_async(&path).await?;
        if guard.auth_path()? != target {
            return Err(credentials_changed());
        }
        control.begin_commit()?;
        config::update_object_locked(&path, Some(&guard), |data| {
            if data.get(AI_ULTRA_PROVIDER_ID) != previous.as_ref() {
                return Err(credentials_changed());
            }
            data.insert(AI_ULTRA_PROVIDER_ID.into(), entry);
            Ok(())
        })
    }
    .await;
    if let Some(callback) = callback {
        callback.reply(result.is_ok()).await;
    }
    result
}

fn credentials_changed() -> Error {
    Error::Config("Google AI Ultra credentials changed while signing in or refreshing".into())
}

fn load_credential(client: &GoogleAiUltraClient, entry: &Value) -> Result<GoogleAiUltraCredential> {
    read_entry(entry)
        .filter(|credential| client.matches_credential(credential))
        .ok_or_else(|| {
            Error::Config(
                "sign in with /login google-ai-ultra using the configured Google Desktop client"
                    .into(),
            )
        })
}

fn unexpired_access(credential: GoogleAiUltraCredential) -> Result<String> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    if u128::from(credential.expires_at()) <= now.as_millis() {
        return Err(Error::Config("Google AI Ultra access token expired".into()));
    }
    Ok(credential.access().to_owned())
}

pub(super) async fn access(path: &Path, no_refresh: bool) -> Result<String> {
    let client = configured_client()?;
    let guard = match auth_lock::acquire_async(path).await {
        Ok(guard) => guard,
        Err(error) => {
            let stored = config::read_readonly_auth(path, error)?;
            let credential = load_credential(&client, &stored[AI_ULTRA_PROVIDER_ID])?;
            return unexpired_access(credential);
        }
    };
    let previous = config::read_auth_object_locked(&guard)?[AI_ULTRA_PROVIDER_ID].clone();
    let credential = load_credential(&client, &previous)?;
    guard.check()?;
    if no_refresh || !credential.needs_refresh() {
        return unexpired_access(credential);
    }

    let path = path.to_owned();
    // Keep an admitted rotating refresh alive until its result is persisted.
    model_auth::await_admitted_oauth_refresh(Some(AI_ULTRA_PROVIDER_ID), move |admitted| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| Error::Config("could not start Google AI Ultra refresh runtime".into()))?;
        let barrier = super::process::refresh_barrier()?;
        let guard = super::process::guard_refresh_auth(barrier, guard);
        let _ = admitted.send(());
        let credential = runtime.block_on(client.refresh(&credential))?;
        let entry = stored_value(&credential)?;
        config::update_object_locked(&path, Some(&guard), |data| {
            if data.get(AI_ULTRA_PROVIDER_ID) != Some(&previous) {
                return Err(credentials_changed());
            }
            data.insert(AI_ULTRA_PROVIDER_ID.into(), entry);
            Ok(())
        })?;
        unexpired_access(credential)
    })
    .await
}
