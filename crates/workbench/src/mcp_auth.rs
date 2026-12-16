//! Persistent, generation-bound credentials for native MCP OAuth sessions.
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use pi_rs::{Error, Result};
use rmcp::transport::auth::{
    AuthClient, AuthError, AuthorizationManager, AuthorizationMetadata, CredentialRefreshGuard,
    CredentialStore, StoredCredentials,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::mcp::{HttpClientKind, HttpClients};

// Match rmcp's address policy, but never exempt an OAuth destination that is
// also a proxy host. A resolver cannot distinguish a proxy lookup from a
// NO_PROXY direct destination lookup with the same name.
#[derive(Clone)]
struct OAuthResolver {
    base_ip: Option<std::net::IpAddr>,
    base_class: Option<u8>,
    proxy_hosts: Vec<String>,
}
impl OAuthResolver {
    fn class(ip: std::net::IpAddr) -> u8 {
        use std::net::{IpAddr, Ipv4Addr};
        match ip {
            IpAddr::V4(v) => {
                let o = v.octets();
                if v.is_loopback() {
                    1
                } else if v.is_private() || (o[0] == 100 && (64..=127).contains(&o[1])) {
                    2
                } else if v.is_link_local()
                    || v.is_broadcast()
                    || v.is_unspecified()
                    || v.is_multicast()
                    || o[0] == 0
                    || (o[0] == 198 && matches!(o[1], 18 | 19))
                {
                    3
                } else {
                    0
                }
            }
            IpAddr::V6(v) => {
                let [a, b, c, d, e, f, g, h] = v.segments();
                let low = Ipv4Addr::from((u32::from(g) << 16) | u32::from(h));
                let embedded = match [a, b, c, d, e, f] {
                    [0, 0, 0, 0, 0, 0xffff] | [0x64, 0xff9b, 0, 0, 0, 0] => Some(low),
                    [0, 0, 0, 0, 0, 0] if !v.is_loopback() && !v.is_unspecified() => Some(low),
                    [0x2002, ..] => Some(Ipv4Addr::from((u32::from(b) << 16) | u32::from(c))),
                    _ => None,
                };
                if let Some(v) = embedded {
                    return Self::class(v.into());
                }
                if v.is_loopback() {
                    1
                } else if a & 0xfe00 == 0xfc00 {
                    2
                } else if v.is_unspecified()
                    || v.is_multicast()
                    || a & 0xffc0 == 0xfe80
                    || [a, b] == [0x2001, 0]
                    || [a, b, c] == [0x64, 0xff9b, 1]
                {
                    3
                } else {
                    0
                }
            }
        }
    }
    fn allowed(&self, ip: std::net::IpAddr) -> bool {
        let class = Self::class(ip);
        class == 0 || (class != 3 && self.base_class == Some(class))
    }
    fn allows_url(&self, url: &reqwest_mcp::Url) -> bool {
        let Some(host) = url.host_str() else {
            return false;
        };
        if let Ok(ip) = host.trim_matches(['[', ']']).parse() {
            return self.base_ip == Some(ip) || self.allowed(ip);
        }
        !self.proxy_hosts.iter().any(|proxy| {
            proxy
                .trim_end_matches('.')
                .eq_ignore_ascii_case(host.trim_end_matches('.'))
        })
    }
}
impl reqwest_mcp::dns::Resolve for OAuthResolver {
    fn resolve(&self, name: reqwest_mcp::dns::Name) -> reqwest_mcp::dns::Resolving {
        let this = self.clone();
        let host = name.as_str().to_owned();
        Box::pin(async move {
            use std::net::ToSocketAddrs;
            let lookup = host.clone();
            let addresses =
                tokio::task::spawn_blocking(move || (lookup.as_str(), 0).to_socket_addrs())
                    .await??;
            let exempt = this.proxy_hosts.iter().any(|proxy| {
                proxy
                    .trim_end_matches('.')
                    .eq_ignore_ascii_case(host.trim_end_matches('.'))
            });
            let allowed: Vec<_> = addresses
                .filter(|addr| exempt || this.allowed(addr.ip()))
                .collect();
            if allowed.is_empty() {
                return Err("MCP OAuth DNS address rejected".into());
            }
            Ok(Box::new(allowed.into_iter()) as reqwest_mcp::dns::Addrs)
        })
    }
}

// OAuth uses separate clients so token requests never follow redirects.
struct OAuthHttp {
    follow: reqwest_mcp::Client,
    stop: reqwest_mcp::Client,
    resolver: Arc<OAuthResolver>,
}

impl rmcp::transport::auth::OAuthHttpClient for OAuthHttp {
    fn execute(
        &self,
        operation: rmcp::transport::auth::OAuthHttpRequest,
    ) -> rmcp::transport::auth::OAuthHttpClientFuture<'_> {
        Box::pin(async move {
            let client = match operation.redirect_policy {
                rmcp::transport::auth::OAuthHttpRedirectPolicy::Follow => &self.follow,
                _ => &self.stop,
            };
            let request = reqwest_mcp::Request::try_from(operation.request)?;
            if !self.resolver.allows_url(request.url()) {
                return Err("MCP OAuth address rejected".into());
            }
            let mut response = client.execute(request).await?;
            let mut builder = http::Response::builder()
                .status(response.status())
                .version(response.version());
            *builder.headers_mut().expect("response builder") = response.headers().clone();
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if chunk.len() > 1024 * 1024 - body.len() {
                    return Err("MCP OAuth response exceeds 1 MiB".into());
                }
                body.extend_from_slice(&chunk);
            }
            Ok(builder.body(body)?)
        })
    }
}

fn oauth_http(url: &str, clients: &HttpClients) -> Result<OAuthHttp> {
    let options = clients.options.as_ref();
    let base =
        reqwest_mcp::Url::parse(url).map_err(|_| Error::Config("invalid MCP OAuth URL".into()))?;
    let base_ip = base
        .host_str()
        .and_then(|host| host.trim_matches(['[', ']']).parse().ok());
    let base_class = base_ip.map(OAuthResolver::class).or_else(|| {
        base.host_str()
            .filter(|host| *host == "localhost" || host.ends_with(".localhost"))
            .map(|_| 1)
    });
    let resolver = Arc::new(OAuthResolver {
        base_ip,
        base_class,
        proxy_hosts: options.map(|o| o.proxy_hosts.clone()).unwrap_or_else(|| {
            [
                "http_proxy",
                "HTTP_PROXY",
                "https_proxy",
                "HTTPS_PROXY",
                "all_proxy",
                "ALL_PROXY",
            ]
            .into_iter()
            .filter_map(|name| std::env::var(name).ok())
            .filter_map(|value| {
                let value = if value.contains("://") {
                    value
                } else {
                    format!("http://{value}")
                };
                reqwest_mcp::Url::parse(&value).ok()
            })
            .filter_map(|url| url.host_str().map(str::to_owned))
            .collect()
        }),
    });
    let build = |kind, redirect| {
        let mut builder = clients
            .builder(kind)
            .timeout(std::time::Duration::from_secs(30))
            .dns_resolver(resolver.clone())
            .redirect(redirect);
        if let Some(options) = options {
            builder = builder.no_proxy();
            for proxy in &options.proxies {
                builder = builder.proxy(proxy.clone());
            }
            if let Some(timeout) = options.idle_timeout {
                builder = builder.read_timeout(timeout);
            }
        }
        builder
            .build()
            .map_err(|_| Error::Config("could not build MCP OAuth HTTP client".into()))
    };
    Ok(OAuthHttp {
        follow: build(
            HttpClientKind::OAuthWithRedirects,
            reqwest_mcp::redirect::Policy::custom({
                let resolver = resolver.clone();
                move |attempt| {
                    if !resolver.allows_url(attempt.url()) || attempt.previous().len() > 10 {
                        attempt.error(std::io::Error::other("MCP OAuth redirect rejected"))
                    } else {
                        attempt.follow()
                    }
                }
            }),
        )?,
        stop: build(
            HttpClientKind::OAuthNoRedirect,
            reqwest_mcp::redirect::Policy::none(),
        )?,
        resolver,
    })
}

async fn oauth_manager(url: &str, clients: &HttpClients) -> Result<AuthorizationManager> {
    AuthorizationManager::new_with_oauth_http_client(url, Arc::new(oauth_http(url, clients)?))
        .await
        .map_err(auth_error)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum OAuthSetting {
    Enabled(bool),
    Client(OAuthClientSettings),
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct OAuthClientSettings {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub client_name: Option<String>,
    pub callback_port: Option<u16>,
    pub callback_url: Option<String>,
    pub scope: Option<String>,
    pub client_metadata_url: Option<String>,
    pub auth_server_metadata_url: Option<String>,
    pub client_registration: ClientRegistrationMode,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ClientRegistrationMode {
    #[default]
    Auto,
    Dcr,
    Cimd,
}

#[derive(Clone)]
pub(crate) struct FileCredentials {
    path: PathBuf,
    generation: Option<Uuid>,
    new_login: bool,
    upgrade: Option<Arc<UpgradeGuard>>,
    registration: Arc<Mutex<Option<ClientRegistration>>>,
    // Blocking writes retain this lock even if their async caller is cancelled.
    lease: Arc<Mutex<Weak<std::fs::File>>>,
}
#[derive(Clone, Serialize, Deserialize)]
struct ClientRegistration {
    client_secret: Option<String>,
    redirect_uri: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    requested_scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    auth_server_metadata_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    challenge: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct Envelope {
    generation: Uuid,
    credentials: StoredCredentials,
    #[serde(default)]
    registration: Option<ClientRegistration>,
}

struct UpgradeGuard {
    generation: Uuid,
    scopes: Vec<String>,
}

struct Upgrade {
    previous: Envelope,
    scopes: Vec<String>,
}

#[derive(Clone, Copy, Default)]
struct ClientOptions<'a> {
    client_id: Option<&'a str>,
    client_secret: Option<&'a str>,
    client_name: Option<&'a str>,
    metadata_url: Option<&'a str>,
    challenge: Option<&'a str>,
    callback_port: Option<u16>,
    callback_url: Option<&'a str>,
    auth_server_metadata_url: Option<&'a str>,
    registration: ClientRegistrationMode,
}

enum Registration<'a> {
    New(ClientOptions<'a>),
    Upgrade(Box<Upgrade>),
}
impl FileCredentials {
    fn new(name: &str, url: &str) -> Result<Self> {
        let url = reqwest_mcp::Url::parse(url)
            .map_err(|_| Error::Config("invalid MCP OAuth resource URL".into()))?;
        let digest = Sha256::digest(serde_json::to_vec(&(name, url.as_str()))?);
        Ok(Self {
            path: crate::agent_dir()
                .join("mcp-auth")
                .join(format!("{digest:x}.json")),
            generation: None,
            new_login: false,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        })
    }
    async fn lock_file(&self) -> std::result::Result<std::fs::File, AuthError> {
        let path = self.path.with_extension("lock");
        std::fs::create_dir_all(path.parent().ok_or_else(store_error)?)
            .map_err(|_| store_error())?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|_| store_error())?;
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await
                }
                Err(std::fs::TryLockError::Error(_)) => return Err(store_error()),
            }
        }
        Ok(file)
    }

    pub(crate) async fn dispatch_lease(&self) -> std::result::Result<std::fs::File, AuthError> {
        let lease = self.lock_file().await?;
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            store.read()?.ok_or(AuthError::AuthorizationRequired)?;
            Ok(lease)
        })
        .await
        .map_err(|_| store_error())?
    }

    fn read(&self) -> std::result::Result<Option<Envelope>, AuthError> {
        let file = match std::fs::File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(store_error()),
        };
        let mut bytes = Vec::new();
        file.take(128 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| store_error())?;
        if bytes.len() > 128 * 1024 {
            return Err(store_error());
        }
        let envelope: Envelope = serde_json::from_slice(&bytes).map_err(|_| store_error())?;
        if !self.new_login
            && self
                .generation
                .is_some_and(|generation| generation != envelope.generation)
        {
            return Err(AuthError::AuthorizationRequired);
        }
        Ok(Some(envelope))
    }
    fn write(&self, mut credentials: StoredCredentials) -> std::result::Result<(), AuthError> {
        let current = if self.new_login && self.upgrade.is_none() {
            None
        } else {
            self.read()?
        };
        if self.upgrade.as_ref().is_some_and(|upgrade| {
            current.as_ref().map(|envelope| envelope.generation) != Some(upgrade.generation)
        }) {
            return Err(AuthError::AuthorizationRequired);
        }
        if !self.new_login && self.generation.is_some() && current.is_none() {
            return Err(AuthError::AuthorizationRequired);
        }
        let registration = self
            .registration
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .or_else(|| {
                current
                    .as_ref()
                    .and_then(|envelope| envelope.registration.clone())
            });
        if self.new_login
            && credentials.granted_scopes.is_empty()
            && let Some(registration) = &registration
        {
            // OAuth omits scope when it grants exactly the requested set.
            credentials.granted_scopes = registration.requested_scopes.clone();
        }
        if self.upgrade.as_ref().is_some_and(|upgrade| {
            upgrade
                .scopes
                .iter()
                .any(|scope| !credentials.granted_scopes.contains(scope))
        }) {
            return Err(AuthError::AuthorizationRequired);
        }
        let generation = if self.new_login {
            self.generation.unwrap_or_else(Uuid::new_v4)
        } else {
            current
                .map(|envelope| envelope.generation)
                .unwrap_or_else(Uuid::new_v4)
        };
        let parent = self.path.parent().ok_or_else(store_error)?;
        std::fs::create_dir_all(parent).map_err(|_| store_error())?;
        let mut file = tempfile::NamedTempFile::new_in(parent).map_err(|_| store_error())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.as_file()
                .set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(|_| store_error())?;
        }
        let bytes = serde_json::to_vec(&Envelope {
            generation,
            credentials,
            registration,
        })
        .map_err(|_| store_error())?;
        if bytes.len() >= 128 * 1024 {
            return Err(store_error());
        }
        file.write_all(&bytes).map_err(|_| store_error())?;
        file.write_all(b"\n").map_err(|_| store_error())?;
        file.as_file().sync_all().map_err(|_| store_error())?;
        #[cfg(test)]
        credential_crash_checkpoint("before-publish");
        file.persist(&self.path).map_err(|_| store_error())?;
        #[cfg(test)]
        credential_crash_checkpoint("after-publish");
        #[cfg(unix)]
        // Sync the envelope's name and the store directory's own name on first use.
        sync_store_directory(parent)
            .and_then(|()| sync_store_directory(parent.parent().ok_or_else(store_error)?))
            .map_err(|_| AuthError::CredentialStoreError(PUBLICATION_UNCERTAIN.into()))?;
        Ok(())
    }
}
const PUBLICATION_UNCERTAIN: &str =
    "MCP credential change is visible but could not be confirmed durable";

#[cfg(unix)]
fn sync_store_directory(path: &std::path::Path) -> std::result::Result<(), AuthError> {
    std::fs::File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|_| store_error())
}

#[cfg(test)]
fn credential_crash_checkpoint(stage: &str) {
    if std::env::var("PI_TEST_MCP_CREDENTIAL_CRASH").as_deref() == Ok(stage) {
        // Simulate a process exit without running cleanup or dropping the temp file.
        std::process::exit(70);
    }
}

fn store_error() -> AuthError {
    AuthError::CredentialStoreError("could not access the private MCP credential store".into())
}
fn auth_error(error: AuthError) -> Error {
    let message = match error {
        AuthError::AuthorizationRequired
        | AuthError::TokenExpired
        | AuthError::TokenRefreshRejected(_) => {
            return Error::AuthorizationRequired {
                message: "MCP OAuth login required; run pi mcp login for this server".into(),
                challenge: None,
            };
        }
        AuthError::RegistrationFailed(_) => {
            "MCP OAuth client registration failed; use --client-id for a pre-registered client"
        }
        AuthError::PkceUnsupported => "MCP authorization server does not support PKCE S256",
        AuthError::NoAuthorizationSupport => "MCP server does not advertise OAuth authorization",
        AuthError::CredentialStoreError(message) if message == PUBLICATION_UNCERTAIN => {
            PUBLICATION_UNCERTAIN
        }
        AuthError::CredentialStoreError(_) => "could not access the private MCP credential store",
        _ => "MCP OAuth operation failed",
    };
    Error::Config(message.into())
}

#[async_trait::async_trait]
impl CredentialStore for FileCredentials {
    async fn load(&self) -> std::result::Result<Option<StoredCredentials>, AuthError> {
        if self.new_login {
            return Ok(None);
        }
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            store
                .read()
                .map(|envelope| envelope.map(|value| value.credentials))
        })
        .await
        .map_err(|_| store_error())?
    }
    async fn save(&self, credentials: StoredCredentials) -> std::result::Result<(), AuthError> {
        let store = self.clone();
        let lease = self
            .lease
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .upgrade();
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            store.write(credentials)
        })
        .await
        .map_err(|_| store_error())?
    }
    async fn clear(&self) -> std::result::Result<(), AuthError> {
        let store = self.clone();
        let lease = self
            .lease
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .upgrade();
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            #[cfg(unix)]
            let parent = store.path.parent().ok_or_else(store_error)?;
            match std::fs::remove_file(&store.path) {
                Ok(()) => {
                    #[cfg(unix)]
                    sync_store_directory(parent).map_err(|_| {
                        AuthError::CredentialStoreError(PUBLICATION_UNCERTAIN.into())
                    })?;
                    Ok(())
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(_) => Err(store_error()),
            }
        })
        .await
        .map_err(|_| store_error())?
    }
    async fn acquire_refresh_guard(
        &self,
    ) -> std::result::Result<Option<CredentialRefreshGuard>, AuthError> {
        let file = self.lock_file().await?;
        let file = Arc::new(file);
        *self.lease.lock().unwrap_or_else(|error| error.into_inner()) = Arc::downgrade(&file);
        let guard = crate::mcp_refresh::guard(file).await?;
        Ok(Some(CredentialRefreshGuard::new(guard)))
    }
}

// Keep authorization results in memory until the caller has crossed the
// cancellation boundary. No credential file is touched during preparation.
#[derive(Clone)]
struct StagedCredentials {
    store: FileCredentials,
    staged: Staging,
}

#[async_trait::async_trait]
impl CredentialStore for StagedCredentials {
    async fn load(&self) -> std::result::Result<Option<StoredCredentials>, AuthError> {
        self.store.load().await
    }
    async fn save(&self, credentials: StoredCredentials) -> std::result::Result<(), AuthError> {
        *self
            .staged
            .credentials
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((self.store.clone(), credentials));
        Ok(())
    }
    async fn clear(&self) -> std::result::Result<(), AuthError> {
        *self
            .staged
            .credentials
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        Ok(())
    }
    async fn acquire_refresh_guard(
        &self,
    ) -> std::result::Result<Option<CredentialRefreshGuard>, AuthError> {
        self.store.acquire_refresh_guard().await
    }
}

#[derive(Default)]
struct StagingState {
    credentials: Mutex<Option<(FileCredentials, StoredCredentials)>>,
    callback: Mutex<Option<crate::oauth_callback::Callback>>,
    guard: Mutex<Option<CredentialRefreshGuard>>,
    manual_redirect: Mutex<Option<tokio::sync::oneshot::Receiver<reqwest_mcp::Url>>>,
}
type Staging = Arc<StagingState>;

async fn reply_staged(staged: &Staging, success: bool) {
    let callback = staged
        .callback
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();
    if let Some(callback) = callback {
        // The browser must not hold the login open indefinitely after the result.
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(1), callback.reply(success)).await;
    }
}

async fn deadline_login<F>(
    deadline: tokio::time::Instant,
    staged: Staging,
    cancellation: &pi_rs::CancellationToken,
    prepare: F,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    deadline_login_with_commit(
        deadline,
        staged,
        cancellation,
        prepare,
        |store, credentials| async move { store.save(credentials).await.map_err(auth_error) },
    )
    .await
}

async fn deadline_login_with_commit<F, C, Fut>(
    deadline: tokio::time::Instant,
    staged: Staging,
    cancellation: &pi_rs::CancellationToken,
    prepare: F,
    commit: C,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
    C: FnOnce(FileCredentials, StoredCredentials) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    deadline_login_with_precommit(
        deadline,
        staged,
        cancellation,
        prepare,
        |_| async { Ok(()) },
        |store, credentials, ()| commit(store, credentials),
    )
    .await
}

// Wait for all cancellable preparation, including a caller's configuration
// lock, before entering the non-interruptible commit section. The returned
// guard stays alive until the credential write has completed.
async fn deadline_login_with_precommit<F, P, PFut, G, C, Fut>(
    deadline: tokio::time::Instant,
    staged: Staging,
    cancellation: &pi_rs::CancellationToken,
    prepare: F,
    precommit: P,
    commit: C,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
    P: FnOnce(Arc<std::fs::File>) -> PFut,
    PFut: std::future::Future<Output = Result<G>>,
    C: FnOnce(FileCredentials, StoredCredentials, G) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    // Acquiring the lock is preparation too: expiry must never leave a queued
    // writer that can replace credentials later.
    let ready = async {
        prepare.await?;
        let (store, credentials) = staged
            .credentials
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| Error::Config("MCP OAuth produced no credentials".into()))?;
        let guard = staged
            .guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| Error::Config("MCP OAuth credential lock is missing".into()))?;
        let credential_file = store
            .lease
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
            .ok_or_else(|| Error::Config("MCP OAuth credential lock handle is missing".into()))?;
        let config_guard = precommit(credential_file).await?;
        Ok::<_, Error>((store, credentials, guard, config_guard))
    };
    let ready = tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        result = tokio::time::timeout_at(deadline, ready) =>
            result.map_err(|_| Error::Config("MCP login timed out".into())).and_then(|result| result),
    };
    let result = match ready {
        Ok((store, credentials, _guard, config_guard))
            if tokio::time::Instant::now() < deadline && !cancellation.is_cancelled() =>
        {
            // The blocking write retains the lease even if the caller is dropped.
            commit(store, credentials, config_guard).await
        }
        Ok(_) if cancellation.is_cancelled() => Err(Error::Cancelled),
        Ok(_) => Err(Error::Config("MCP login timed out".into())),
        Err(error) => Err(error),
    };
    // A failed or cancelled preparation can leave the guard in staging.
    drop(
        staged
            .guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take(),
    );
    reply_staged(&staged, result.is_ok()).await;
    result
}

/// Restore a previously authorized client. Each connection is bound to one login generation.
///
/// The supplied HTTP client must disable redirects to keep the authorization
/// header scoped to the configured resource.
pub async fn client(
    name: &str,
    url: &str,
    client: reqwest_mcp::Client,
) -> Result<(crate::mcp_oauth_client::SafeAuthClient, String)> {
    client_with_http_options(name, url, client, None).await
}

/// Restore a client with OAuth discovery and token exchange using the given HTTP options.
/// The supplied resource client must disable redirects, as in [client].
pub async fn client_with_http_options(
    name: &str,
    url: &str,
    client: reqwest_mcp::Client,
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
) -> Result<(crate::mcp_oauth_client::SafeAuthClient, String)> {
    client_with_http_clients(name, url, client, &HttpClients::from_options(options)).await
}

/// Restore an authorized resource client with host builders for OAuth traffic.
/// The supplied resource client must disable redirects, as in [client].
pub async fn client_with_http_clients(
    name: &str,
    url: &str,
    client: reqwest_mcp::Client,
    clients: &HttpClients,
) -> Result<(crate::mcp_oauth_client::SafeAuthClient, String)> {
    let mut store = FileCredentials::new(name, url)?;
    let guard = store.acquire_refresh_guard().await.map_err(auth_error)?;
    let envelope = store
        .read()
        .map_err(auth_error)?
        .ok_or_else(|| auth_error(AuthError::AuthorizationRequired))?;
    store.generation = Some(envelope.generation);
    let identity = envelope.generation.to_string();
    let mut manager = oauth_manager(url, clients).await?;
    manager.set_credential_store(store.clone());
    if let Some(registration) = &envelope.registration {
        if let Some(metadata_url) = registration.auth_server_metadata_url.as_deref() {
            manager.set_metadata(configured_metadata(metadata_url, url, clients).await?);
        } else if let Some(challenge) = registration.challenge.as_deref() {
            manager.set_metadata(discover_metadata(&manager, Some(challenge)).await?);
        }
    }
    if !manager.initialize_from_store().await.map_err(auth_error)? {
        return Err(auth_error(AuthError::AuthorizationRequired));
    }
    if let Some(registration) = envelope.registration {
        let mut config = rmcp::transport::auth::OAuthClientConfig::new(
            envelope.credentials.client_id,
            registration.redirect_uri,
        )
        .with_scopes(envelope.credentials.granted_scopes);
        if let Some(secret) = registration.client_secret {
            config = config.with_client_secret(secret);
        }
        manager.configure_client(config).map_err(auth_error)?;
    }
    drop(guard);
    Ok((
        crate::mcp_oauth_client::SafeAuthClient::new(AuthClient::new(client, manager), url, store)?,
        identity,
    ))
}

pub(crate) fn has_credentials(name: &str, url: &str) -> Result<bool> {
    Ok(FileCredentials::new(name, url)?
        .read()
        .map_err(auth_error)?
        .is_some())
}

pub async fn logout(name: &str, url: &str) -> Result<()> {
    let store = FileCredentials::new(name, url)?;
    let _guard = store.acquire_refresh_guard().await.map_err(auth_error)?;
    store.clear().await.map_err(auth_error)
}

/// Clear the signed-out connection's grant. Returns false if a newer login is saved.
pub async fn logout_generation(name: &str, url: &str, generation: Uuid) -> Result<bool> {
    let mut store = FileCredentials::new(name, url)?;
    store.generation = Some(generation);
    let _guard = store.acquire_refresh_guard().await.map_err(auth_error)?;
    match store.read() {
        Ok(Some(_)) => store.clear().await.map_err(auth_error)?,
        Ok(None) => (),
        Err(AuthError::AuthorizationRequired) => return Ok(false),
        Err(error) => return Err(auth_error(error)),
    }
    Ok(true)
}

/// Start an authorization-code flow with server-provided client registration.
pub async fn login(
    name: &str,
    url: &str,
    client_id: Option<&str>,
    scopes: &[String],
    announce: impl Fn(&str),
) -> Result<()> {
    login_with_secret(name, url, client_id, None, scopes, announce).await
}

/// Authorize a public or confidential client with an optional client secret.
pub async fn login_with_secret(
    name: &str,
    url: &str,
    client_id: Option<&str>,
    client_secret: Option<&str>,
    scopes: &[String],
    announce: impl Fn(&str),
) -> Result<()> {
    login_with_secret_with_http_options(name, url, client_id, client_secret, scopes, None, announce)
        .await
}

pub async fn login_with_secret_with_http_options(
    name: &str,
    url: &str,
    client_id: Option<&str>,
    client_secret: Option<&str>,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    announce: impl Fn(&str),
) -> Result<()> {
    authorize(
        name,
        url,
        Registration::New(ClientOptions {
            client_id,
            client_secret,
            ..ClientOptions::default()
        }),
        scopes,
        &HttpClients::from_options(options),
        announce,
        None,
    )
    .await
    .map(|_| ())
}

/// Use a hosted client metadata document, falling back to dynamic registration.
pub async fn login_with_metadata(
    name: &str,
    url: &str,
    client_metadata_url: &str,
    scopes: &[String],
    announce: impl Fn(&str),
) -> Result<()> {
    login_with_metadata_with_http_options(name, url, client_metadata_url, scopes, None, announce)
        .await
}

pub async fn login_with_metadata_with_http_options(
    name: &str,
    url: &str,
    client_metadata_url: &str,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    announce: impl Fn(&str),
) -> Result<()> {
    authorize(
        name,
        url,
        Registration::New(ClientOptions {
            metadata_url: Some(client_metadata_url),
            ..ClientOptions::default()
        }),
        scopes,
        &HttpClients::from_options(options),
        announce,
        None,
    )
    .await
    .map(|_| ())
}

pub async fn login_configured(
    name: &str,
    url: &str,
    settings: Option<&OAuthClientSettings>,
    challenge: Option<&str>,
    scopes: &[String],
    announce: impl Fn(&str),
) -> Result<()> {
    login_configured_with_http_options(name, url, settings, challenge, scopes, None, announce).await
}

pub async fn login_configured_with_http_options(
    name: &str,
    url: &str,
    settings: Option<&OAuthClientSettings>,
    challenge: Option<&str>,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    announce: impl Fn(&str),
) -> Result<()> {
    login_configured_with_http_clients(
        name,
        url,
        settings,
        challenge,
        scopes,
        &HttpClients::from_options(options),
        announce,
    )
    .await
}

/// Use the supplied builders for OAuth discovery, explicit metadata,
/// registration and code exchange. Pass the same [HttpClients] to
/// [crate::mcp::McpExtension::connect_with_http_clients] for refreshes.
pub async fn login_configured_with_http_clients(
    name: &str,
    url: &str,
    settings: Option<&OAuthClientSettings>,
    challenge: Option<&str>,
    scopes: &[String],
    clients: &HttpClients,
    announce: impl Fn(&str),
) -> Result<()> {
    login_configured_inner(
        name, url, settings, challenge, scopes, clients, announce, None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn login_configured_inner(
    name: &str,
    url: &str,
    settings: Option<&OAuthClientSettings>,
    challenge: Option<&str>,
    scopes: &[String],
    clients: &HttpClients,
    announce: impl Fn(&str),
    staging: Option<Staging>,
) -> Result<()> {
    let default = OAuthClientSettings::default();
    let settings = settings.unwrap_or(&default);
    validate_oauth_client_settings(settings)?;
    let client_secret = if let Some(secret) = &settings.client_secret {
        Some(crate::mcp::resolve_value(secret).await?)
    } else {
        None
    };
    let configured_scopes: Vec<_> = settings
        .scope
        .as_deref()
        .unwrap_or_default()
        .split_ascii_whitespace()
        .map(str::to_owned)
        .collect();
    let scopes = if scopes.is_empty() {
        &configured_scopes
    } else {
        scopes
    };
    authorize(
        name,
        url,
        Registration::New(ClientOptions {
            client_id: settings.client_id.as_deref(),
            client_secret: client_secret.as_deref(),
            client_name: settings.client_name.as_deref(),
            metadata_url: settings.client_metadata_url.as_deref(),
            challenge,
            callback_port: settings.callback_port,
            callback_url: settings.callback_url.as_deref(),
            auth_server_metadata_url: settings.auth_server_metadata_url.as_deref(),
            registration: settings.client_registration,
        }),
        scopes,
        clients,
        announce,
        staging,
    )
    .await
    .map(|_| ())
}

/// CLI login with an absolute deadline covering all preparation. Once the
/// credential commit begins it runs to completion, even after the deadline.
#[allow(clippy::too_many_arguments)]
pub async fn login_with_secret_with_http_options_and_deadline(
    name: &str,
    url: &str,
    client_id: Option<&str>,
    client_secret: Option<&str>,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    deadline: tokio::time::Instant,
    cancellation: &pi_rs::CancellationToken,
    announce: impl Fn(&str),
) -> Result<()> {
    let staged = Staging::default();
    deadline_login(deadline, staged.clone(), cancellation, async {
        authorize(
            name,
            url,
            Registration::New(ClientOptions {
                client_id,
                client_secret,
                ..ClientOptions::default()
            }),
            scopes,
            &HttpClients::from_options(options),
            announce,
            Some(staged.clone()),
        )
        .await
        .map(|_| ())
    })
    .await
}

/// Deadline-aware CLI login using a hosted client metadata document.
#[allow(clippy::too_many_arguments)]
pub async fn login_with_metadata_with_http_options_and_deadline(
    name: &str,
    url: &str,
    client_metadata_url: &str,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    deadline: tokio::time::Instant,
    cancellation: &pi_rs::CancellationToken,
    announce: impl Fn(&str),
) -> Result<()> {
    let staged = Staging::default();
    deadline_login(deadline, staged.clone(), cancellation, async {
        authorize(
            name,
            url,
            Registration::New(ClientOptions {
                metadata_url: Some(client_metadata_url),
                ..ClientOptions::default()
            }),
            scopes,
            &HttpClients::from_options(options),
            announce,
            Some(staged.clone()),
        )
        .await
        .map(|_| ())
    })
    .await
}

/// Deadline-aware CLI login using configured client settings.
#[allow(clippy::too_many_arguments)]
pub async fn login_configured_with_http_options_and_deadline(
    name: &str,
    url: &str,
    settings: Option<&OAuthClientSettings>,
    challenge: Option<&str>,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    deadline: tokio::time::Instant,
    cancellation: &pi_rs::CancellationToken,
    announce: impl Fn(&str),
) -> Result<()> {
    let staged = Staging::default();
    deadline_login(
        deadline,
        staged.clone(),
        cancellation,
        login_configured_inner(
            name,
            url,
            settings,
            challenge,
            scopes,
            &HttpClients::from_options(options),
            announce,
            Some(staged.clone()),
        ),
    )
    .await
}

/// OAuth client settings selected by the CLI.
pub enum CliLoginClient<'a> {
    Secret {
        client_id: Option<&'a str>,
        client_secret: Option<&'a str>,
    },
    Metadata(&'a str),
    Configured(Option<&'a OAuthClientSettings>),
    Interactive {
        settings: Option<&'a OAuthClientSettings>,
        challenge: Option<&'a str>,
        manual_redirect: tokio::sync::oneshot::Receiver<reqwest_mcp::Url>,
    },
}

/// Save one credential envelope after revalidating the effective MCP configuration.
#[allow(clippy::too_many_arguments)]
pub async fn login_cli_with_precommit<C>(
    name: &str,
    url: &str,
    client: CliLoginClient<'_>,
    scopes: &[String],
    options: Option<&crate::mcp::HttpOptionsWithProxyHosts>,
    deadline: tokio::time::Instant,
    cancellation: &pi_rs::CancellationToken,
    announce: impl Fn(&str),
    config_paths: Vec<PathBuf>,
    validate_config: C,
) -> Result<()>
where
    C: FnOnce() -> Result<()> + Send + 'static,
{
    let staged = Staging::default();
    let prepare = async {
        match client {
            CliLoginClient::Secret {
                client_id,
                client_secret,
            } => authorize(
                name,
                url,
                Registration::New(ClientOptions {
                    client_id,
                    client_secret,
                    ..ClientOptions::default()
                }),
                scopes,
                &HttpClients::from_options(options),
                announce,
                Some(staged.clone()),
            )
            .await
            .map(|_| ()),
            CliLoginClient::Metadata(metadata_url) => authorize(
                name,
                url,
                Registration::New(ClientOptions {
                    metadata_url: Some(metadata_url),
                    ..ClientOptions::default()
                }),
                scopes,
                &HttpClients::from_options(options),
                announce,
                Some(staged.clone()),
            )
            .await
            .map(|_| ()),
            CliLoginClient::Configured(settings) => {
                login_configured_inner(
                    name,
                    url,
                    settings,
                    None,
                    scopes,
                    &HttpClients::from_options(options),
                    announce,
                    Some(staged.clone()),
                )
                .await
            }
            CliLoginClient::Interactive {
                settings,
                challenge,
                manual_redirect,
            } => {
                *staged
                    .manual_redirect
                    .lock()
                    .expect("manual OAuth redirect") = Some(manual_redirect);
                login_configured_inner(
                    name,
                    url,
                    settings,
                    challenge,
                    scopes,
                    &HttpClients::from_options(options),
                    announce,
                    Some(staged.clone()),
                )
                .await
            }
        }
    };
    let commit_cancellation = cancellation.clone();
    deadline_login_with_precommit(
        deadline,
        staged.clone(),
        cancellation,
        prepare,
        move |credential_lock| crate::mcp_login_config_lock::lock(config_paths, credential_lock),
        move |store, credentials, locks| async move {
            let lease = store
                .lease
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .upgrade()
                .ok_or_else(|| {
                    Error::Config("MCP OAuth credential lock handle is missing".into())
                })?;
            tokio::task::spawn_blocking(move || {
                let _locks = locks;
                let _lease = lease;
                validate_config()?;
                if commit_cancellation.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(Error::Config("MCP login timed out".into()));
                }
                store.write(credentials).map_err(auth_error)
            })
            .await
            .map_err(|_| Error::Config("MCP login finalization failed".into()))?
        },
    )
    .await
}

pub(crate) async fn upgrade(
    name: &str,
    url: &str,
    previous: Uuid,
    requested: &[String],
    clients: &HttpClients,
    announce: impl Fn(&str),
) -> Result<Uuid> {
    let store = FileCredentials::new(name, url)?;
    let guard = store.acquire_refresh_guard().await.map_err(auth_error)?;
    let envelope = store
        .read()
        .map_err(auth_error)?
        .filter(|envelope| envelope.generation == previous)
        .ok_or_else(|| auth_error(AuthError::AuthorizationRequired))?;
    drop(guard);
    let mut scopes = envelope.credentials.granted_scopes.clone();
    for scope in requested {
        if !scopes.contains(scope) {
            scopes.push(scope.clone());
        }
    }
    if scopes.len() == envelope.credentials.granted_scopes.len() {
        return Err(Error::Config(
            "MCP server rejected credentials that already have the requested scopes".into(),
        ));
    }
    let upgrade = Upgrade {
        previous: envelope,
        scopes: scopes.clone(),
    };
    authorize(
        name,
        url,
        Registration::Upgrade(Box::new(upgrade)),
        &scopes,
        clients,
        announce,
        None,
    )
    .await
}

fn safe_http_url(value: &str) -> Result<reqwest_mcp::Url> {
    let url = reqwest_mcp::Url::parse(value)
        .map_err(|_| Error::Config("invalid MCP OAuth URL".into()))?;
    let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::Config(
            "MCP OAuth requires HTTPS or loopback HTTP without embedded credentials or fragments"
                .into(),
        ));
    }
    Ok(url)
}

fn client_metadata_base() -> Result<Option<reqwest_mcp::Url>> {
    let path = crate::agent_dir().join("settings.json");
    let settings: serde_json::Value = match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|_| Error::Config("invalid MCP client metadata settings".into()))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let Some(value) = settings.get("mcpClientMetadataBaseUrl") else {
        return Ok(None);
    };
    let invalid =
        || Error::Config("mcpClientMetadataBaseUrl requires an HTTPS directory URL".into());
    let base = value.as_str().ok_or_else(invalid).and_then(safe_http_url)?;
    if base.scheme() != "https" || base.query().is_some() {
        return Err(invalid());
    }
    Ok(Some(base))
}

fn advertised(metadata: &AuthorizationMetadata, key: &str) -> bool {
    metadata
        .additional_fields
        .get(key)
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

fn supports_public_metadata(metadata: &AuthorizationMetadata) -> bool {
    advertised(metadata, "client_id_metadata_document_supported")
        && metadata
            .additional_fields
            .get("token_endpoint_auth_methods_supported")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|methods| methods.iter().any(|method| method == "none"))
}

fn metadata_callback(callback: &reqwest_mcp::Url) -> bool {
    callback.path() == "/callback" && matches!(callback.host_str(), Some("localhost" | "127.0.0.1"))
}

fn metadata_document(
    mut base: reqwest_mcp::Url,
    resource: &str,
    callback: &mut reqwest_mcp::Url,
    metadata: &AuthorizationMetadata,
) -> Result<reqwest_mcp::Url> {
    {
        let mut path = base
            .path_segments_mut()
            .map_err(|()| Error::Config("invalid MCP client metadata directory".into()))?;
        path.pop_if_empty();
        if metadata.issuer.is_none()
            || !advertised(metadata, "authorization_response_iss_parameter_supported")
        {
            let resource = safe_http_url(resource)?;
            let hash = Sha256::digest(resource.as_str().as_bytes());
            let id = URL_SAFE_NO_PAD.encode(&hash[..9]);
            path.push(&id);
            callback.set_path(&format!("/callback/{id}"));
        }
        path.push("client.json");
    }
    Ok(base)
}

fn validate_callback(
    url: Option<&str>,
    port: Option<u16>,
) -> Result<(std::net::IpAddr, reqwest_mcp::Url, Option<u16>)> {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    let callback = safe_http_url(url.unwrap_or("http://127.0.0.1/callback"))?;
    let address = match callback.host_str() {
        Some("127.0.0.1" | "localhost") => IpAddr::V4(Ipv4Addr::LOCALHOST),
        Some("[::1]") => IpAddr::V6(Ipv6Addr::LOCALHOST),
        _ => {
            return Err(Error::Config(
                "MCP callbackUrl requires a loopback host".into(),
            ));
        }
    };
    if callback.scheme() != "http"
        || callback.query().is_some()
        || callback.path().starts_with("//")
        || port == Some(0)
    {
        return Err(Error::Config(
            "invalid MCP callbackUrl or callbackPort".into(),
        ));
    }
    // Url normalizes an explicit default :80 away. Inspect the original
    // authority so it remains distinct from an unspecified callback port.
    let explicit_port = if let Some(raw) = url {
        let (_, rest) = raw
            .trim()
            .split_once("://")
            .ok_or_else(|| Error::Config("invalid MCP callbackUrl".into()))?;
        let authority = rest.split(['/', '?', '#', '\\']).next().unwrap_or("");
        let suffix = if authority.starts_with('[') {
            authority
                .split_once(']')
                .map(|(_, suffix)| suffix)
                .ok_or_else(|| Error::Config("invalid MCP callbackUrl".into()))?
        } else {
            authority.find(':').map_or("", |index| &authority[index..])
        };
        if suffix.is_empty() {
            None
        } else {
            let digits = suffix
                .strip_prefix(':')
                .ok_or_else(|| Error::Config("invalid MCP callbackUrl port".into()))?;
            let value = digits
                .parse::<u16>()
                .map_err(|_| Error::Config("invalid MCP callbackUrl port".into()))?;
            if value == 0 {
                return Err(Error::Config("invalid MCP callbackUrl port".into()));
            }
            Some(value)
        }
    } else {
        None
    };
    if let (Some(url_port), Some(port)) = (explicit_port, port)
        && url_port != port
    {
        return Err(Error::Config(
            "MCP callbackUrl and callbackPort disagree".into(),
        ));
    }
    Ok((address, callback, explicit_port))
}

async fn callback_listener(
    url: Option<&str>,
    port: Option<u16>,
) -> Result<(tokio::net::TcpListener, reqwest_mcp::Url)> {
    let (address, mut callback, explicit_port) = validate_callback(url, port)?;
    let listener =
        tokio::net::TcpListener::bind((address, explicit_port.or(port).unwrap_or_default()))
            .await?;
    callback
        .set_port(Some(listener.local_addr()?.port()))
        .map_err(|()| Error::Config("invalid MCP callback port".into()))?;
    Ok((listener, callback))
}

/// Validate configured OAuth client settings without network or filesystem effects.
pub fn validate_oauth_client_settings(client: &OAuthClientSettings) -> Result<()> {
    if client.client_secret.is_some() && client.client_id.is_none() {
        return Err(Error::Config(
            "OAuth client secret requires a client ID".into(),
        ));
    }
    if client
        .client_id
        .as_deref()
        .is_some_and(|id| id.trim().is_empty())
        || client
            .client_name
            .as_deref()
            .is_some_and(|name| name.trim().is_empty())
    {
        return Err(Error::Config(
            "OAuth client ID and name must be non-empty".into(),
        ));
    }
    if client.client_registration == ClientRegistrationMode::Cimd
        && (client.client_id.is_some() || client.client_name.is_some())
    {
        return Err(Error::Config(
            "OAuth cimd registration requires a metadata document without clientId or clientName"
                .into(),
        ));
    }
    validate_callback(client.callback_url.as_deref(), client.callback_port)?;
    if let Some(url) = client.client_metadata_url.as_deref()
        && client.client_registration != ClientRegistrationMode::Dcr
        && safe_http_url(url)?.scheme() != "https"
    {
        return Err(Error::Config(
            "OAuth clientMetadataUrl requires HTTPS".into(),
        ));
    }
    if let Some(url) = client.auth_server_metadata_url.as_deref() {
        safe_http_url(url)?;
    }
    Ok(())
}

async fn configured_metadata(
    value: &str,
    resource: &str,
    clients: &HttpClients,
) -> Result<AuthorizationMetadata> {
    let http = oauth_http(resource, clients)?;
    let target = safe_http_url(value)?;
    if !http.resolver.allows_url(&target) {
        return Err(Error::Config("MCP OAuth metadata address rejected".into()));
    }
    configured_metadata_with_client(value, &http.stop).await
}

async fn configured_metadata_with_client(
    value: &str,
    client: &reqwest_mcp::Client,
) -> Result<rmcp::transport::auth::AuthorizationMetadata> {
    const LIMIT: usize = 128 * 1024;
    let url = safe_http_url(value)?;
    let failure = |_| Error::Config("could not read configured MCP authorization metadata".into());
    let mut response = client.get(url).send().await.map_err(failure)?;
    if !response.status().is_success() {
        return Err(Error::Config(
            "configured MCP authorization metadata was rejected".into(),
        ));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(failure)? {
        if bytes.len() + chunk.len() > LIMIT {
            return Err(Error::Config(
                "MCP authorization metadata exceeds 128 KiB".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    let metadata: rmcp::transport::auth::AuthorizationMetadata = serde_json::from_slice(&bytes)
        .map_err(|_| Error::Config("invalid configured MCP authorization metadata".into()))?;
    let issuer = metadata.issuer.as_deref().ok_or_else(|| {
        Error::Config("configured MCP authorization metadata requires an issuer".into())
    })?;
    for endpoint in [
        Some(issuer),
        Some(metadata.authorization_endpoint.as_str()),
        Some(metadata.token_endpoint.as_str()),
        metadata.registration_endpoint.as_deref(),
        metadata.jwks_uri.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        safe_http_url(endpoint)?;
    }
    Ok(metadata)
}

async fn discover_metadata(
    manager: &AuthorizationManager,
    challenge: Option<&str>,
) -> Result<AuthorizationMetadata> {
    let resolved = manager
        .resolve_metadata_from_challenge(challenge)
        .await
        .map_err(auth_error)?;
    if challenge.is_some() && !resolved.source.is_discovered() {
        return Err(auth_error(AuthError::NoAuthorizationSupport));
    }
    Ok(resolved.metadata)
}

async fn authorize(
    name: &str,
    url: &str,
    registration: Registration<'_>,
    scopes: &[String],
    clients: &HttpClients,
    announce: impl Fn(&str),
    staging: Option<Staging>,
) -> Result<Uuid> {
    use rmcp::transport::auth::{AuthorizationRequest, AuthorizationSession};
    use std::time::Duration;

    safe_http_url(url)?;
    let (options, upgrade) = match &registration {
        Registration::New(options) => (*options, None),
        Registration::Upgrade(upgrade) => {
            let client = upgrade.previous.registration.as_ref().ok_or_else(|| {
                Error::Config("MCP registration is missing; sign in again before upgrading".into())
            })?;
            let redirect = reqwest_mcp::Url::parse(&client.redirect_uri)
                .map_err(|_| Error::Config("invalid saved MCP callback URL".into()))?;
            (
                ClientOptions {
                    client_id: Some(upgrade.previous.credentials.client_id.as_str()),
                    client_secret: client.client_secret.as_deref(),
                    callback_port: redirect.port_or_known_default(),
                    callback_url: Some(&client.redirect_uri),
                    auth_server_metadata_url: client.auth_server_metadata_url.as_deref(),
                    challenge: client.challenge.as_deref(),
                    ..ClientOptions::default()
                },
                Some(upgrade),
            )
        }
    };
    if options.client_secret.is_some() && options.client_id.is_none() {
        return Err(Error::Config(
            "OAuth client secret requires a client ID".into(),
        ));
    }
    if options.client_id.is_some_and(|id| id.trim().is_empty())
        || options
            .client_name
            .is_some_and(|name| name.trim().is_empty())
    {
        return Err(Error::Config(
            "OAuth client ID and name must be non-empty".into(),
        ));
    }
    if options.registration == ClientRegistrationMode::Cimd
        && (options.client_id.is_some() || options.client_name.is_some())
    {
        return Err(Error::Config(
            "OAuth cimd registration requires a metadata document without clientId or clientName"
                .into(),
        ));
    }
    let (listener, mut callback) =
        callback_listener(options.callback_url, options.callback_port).await?;
    let explicit_metadata = options
        .metadata_url
        .filter(|_| options.registration != ClientRegistrationMode::Dcr);
    if let Some(url) = explicit_metadata
        && safe_http_url(url)?.scheme() != "https"
    {
        return Err(Error::Config(
            "OAuth clientMetadataUrl requires HTTPS".into(),
        ));
    }
    let mut store = FileCredentials::new(name, url)?;
    store.new_login = true;
    let generation = Uuid::new_v4();
    store.generation = Some(generation);
    if let Some(upgrade) = upgrade {
        store.upgrade = Some(Arc::new(UpgradeGuard {
            generation: upgrade.previous.generation,
            scopes: upgrade.scopes.clone(),
        }));
    }
    let mut manager = oauth_manager(url, clients).await?;
    if let Some(staged) = staging.as_ref() {
        manager.set_credential_store(StagedCredentials {
            store: store.clone(),
            staged: staged.clone(),
        });
    } else {
        manager.set_credential_store(store.clone());
    }
    let metadata = if let Some(metadata_url) = options.auth_server_metadata_url {
        configured_metadata(metadata_url, url, clients).await?
    } else {
        discover_metadata(&manager, options.challenge).await?
    };
    if let Some(upgrade) = upgrade
        && (metadata.issuer.is_none() || metadata.issuer != upgrade.previous.credentials.issuer)
    {
        return Err(Error::Config(
            "MCP authorization issuer changed; sign in again before upgrading".into(),
        ));
    }
    let supports_client_metadata = advertised(&metadata, "client_id_metadata_document_supported");
    let generated_metadata = if explicit_metadata.is_none()
        && options.registration != ClientRegistrationMode::Dcr
        && options.client_id.is_none()
        && options.client_name.is_none()
        && supports_public_metadata(&metadata)
        && metadata_callback(&callback)
        && let Some(base) = client_metadata_base()?
    {
        Some(metadata_document(base, url, &mut callback, &metadata)?)
    } else {
        None
    };
    let client_metadata_url =
        explicit_metadata.or_else(|| generated_metadata.as_ref().map(reqwest_mcp::Url::as_str));
    if options.registration == ClientRegistrationMode::Cimd
        && (!supports_client_metadata || client_metadata_url.is_none())
    {
        return Err(Error::Config(
            "OAuth cimd registration requires a supported client metadata document".into(),
        ));
    }
    manager.set_metadata(metadata);
    let client_name = options.client_name.unwrap_or("pi-rs");
    let scopes = if scopes.is_empty() {
        manager.select_initial_scopes(&[]).await
    } else {
        scopes.to_vec()
    };
    let (client_id, secret) = if let Some(client_id) = options.client_id {
        (
            Some(client_id.to_owned()),
            options.client_secret.map(str::to_owned),
        )
    } else if client_metadata_url.is_some() && supports_client_metadata {
        (None, None)
    } else {
        let refs: Vec<_> = scopes.iter().map(String::as_str).collect();
        let registration = manager
            .register_client(client_name, callback.as_str(), &refs)
            .await
            .map_err(auth_error)?;
        (Some(registration.client_id), registration.client_secret)
    };
    *store
        .registration
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = Some(ClientRegistration {
        client_secret: secret.clone(),
        redirect_uri: callback.to_string(),
        requested_scopes: scopes.clone(),
        auth_server_metadata_url: options.auth_server_metadata_url.map(str::to_owned),
        challenge: options.challenge.map(str::to_owned),
    });
    let mut request = AuthorizationRequest::new(callback.as_str())
        .with_client_name(client_name)
        .with_initial_scope_selection()
        .with_scopes(scopes);
    if let Some(client_id) = client_id {
        request = request.with_preregistered_client(client_id);
    } else if let Some(url) = client_metadata_url {
        request = request.with_client_metadata_url(url);
    }
    if let Some(secret) = secret {
        request = request.with_client_secret(secret);
    }
    let session = AuthorizationSession::new(manager, request)
        .await
        .map_err(|(_, error)| auth_error(error))?;
    let authorization = reqwest_mcp::Url::parse(session.get_authorization_url())
        .map_err(|_| Error::Config("invalid MCP authorization URL".into()))?;
    if let Some((_, requested)) = authorization
        .query_pairs()
        .find(|(name, _)| name == "scope")
        && let Some(registration) = store
            .registration
            .lock()
            .expect("MCP client registration")
            .as_mut()
    {
        registration.requested_scopes = requested.split_whitespace().map(str::to_owned).collect();
    }
    let expected_state = authorization
        .query_pairs()
        .find(|(name, _)| name == "state")
        .map(|(_, state)| state.into_owned())
        .ok_or_else(|| Error::Config("OAuth state is missing".into()))?;
    announce(session.get_authorization_url());
    let manual = staging.as_ref().and_then(|staged| {
        staged
            .manual_redirect
            .lock()
            .expect("manual OAuth redirect")
            .take()
    });
    let browser = crate::oauth_callback::open_browser(session.get_authorization_url()).await;
    if manual.is_none() {
        browser?;
    }
    let receive = async {
        let from_browser = crate::oauth_callback::receive(&listener, &callback, &expected_state);
        let (redirect, incoming) = if let Some(manual) = manual {
            tokio::select! {
                incoming = from_browser => {
                    let incoming = incoming?;
                    (incoming.url.clone(), Some(incoming))
                }
                redirect = manual => {
                    let redirect = redirect.map_err(|_| Error::Cancelled)?;
                    let redirect = crate::oauth_callback::manual_redirect(redirect.as_str(), &callback, &expected_state)
                        .ok_or_else(|| Error::Config("Invalid MCP authorization redirect".into()))?;
                    (redirect, None)
                }
            }
        } else {
            let incoming = from_browser.await?;
            (incoming.url.clone(), Some(incoming))
        };
        if !redirect.query_pairs().any(|(key, _)| key == "code") {
            if let Some(incoming) = incoming {
                incoming.reply(false).await;
            }
            return Err(Error::Config("MCP OAuth authorization was declined".into()));
        }
        if let Some(staged) = &staging {
            *staged.callback.lock().unwrap_or_else(|e| e.into_inner()) = incoming;
            let guard = store
                .acquire_refresh_guard()
                .await
                .map_err(auth_error)?
                .ok_or_else(|| Error::Config("MCP OAuth credential lock is missing".into()))?;
            session
                .handle_callback_url(redirect.as_str())
                .await
                .map_err(auth_error)?;
            *staged.guard.lock().unwrap_or_else(|e| e.into_inner()) = Some(guard);
            Ok(())
        } else {
            let _guard = store.acquire_refresh_guard().await.map_err(auth_error)?;
            let result = session.handle_callback_url(redirect.as_str()).await;
            if let Some(incoming) = incoming {
                incoming.reply(result.is_ok()).await;
            }
            result.map(|_| ()).map_err(auth_error)
        }
    };
    if staging.is_some() {
        receive.await?;
    } else {
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(600), receive) => result.map_err(|_| Error::Config("MCP login timed out".into()))?,
            _ = tokio::signal::ctrl_c() => Err(Error::Cancelled),
        }?;
    }
    Ok(generation)
}

#[cfg(test)]
pub(crate) async fn test_oauth_client(
    path: PathBuf,
    resource: &str,
    token_url: &str,
) -> crate::mcp_oauth_client::SafeAuthClient {
    let store = FileCredentials {
        path,
        generation: Some(Uuid::new_v4()),
        new_login: true,
        upgrade: None,
        registration: Arc::default(),
        lease: Arc::default(),
    };
    let creds: StoredCredentials = serde_json::from_value(serde_json::json!({
        "client_id":"fixture", "token_response":{"access_token":"old", "token_type":"Bearer", "refresh_token":"old-refresh"}
    })).unwrap();
    store.write(creds).unwrap();
    let store = FileCredentials {
        new_login: false,
        ..store
    };
    let mut manager = oauth_manager(resource, &HttpClients::default())
        .await
        .unwrap();
    manager.set_metadata(serde_json::from_value(serde_json::json!({
        "issuer":resource, "authorization_endpoint":resource, "token_endpoint":token_url, "response_types_supported":["code"]
    })).unwrap());
    manager.configure_client_id("fixture").unwrap();
    manager.set_credential_store(store.clone());
    crate::mcp_oauth_client::SafeAuthClient::new(
        AuthClient::new(reqwest_mcp::Client::new(), manager),
        resource,
        store,
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn staged_fixture(path: PathBuf) -> (StagedCredentials, Staging) {
        let staged = Staging::default();
        let store = FileCredentials {
            path,
            generation: Some(Uuid::new_v4()),
            new_login: true,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        (
            StagedCredentials {
                store,
                staged: staged.clone(),
            },
            staged,
        )
    }

    fn fixture_credentials() -> StoredCredentials {
        serde_json::from_value(serde_json::json!({
            "client_id":"fixture", "token_response":{"access_token":"new", "token_type":"Bearer"}
        }))
        .unwrap()
    }

    #[test]
    fn credential_publication_recovers_after_writer_exit() {
        let store_path = "PI_TEST_MCP_CREDENTIAL_CRASH_PATH";
        if let Some(path) = std::env::var_os(store_path) {
            let (writer, _) = staged_fixture(path.into());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let _guard = writer.store.acquire_refresh_guard().await.unwrap().unwrap();
                    writer.store.save(fixture_credentials()).await.unwrap();
                });
            panic!("fixture missed the process-exit checkpoint");
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp-auth").join("credentials.json");
        let (writer, _) = staged_fixture(path.clone());
        let old = serde_json::from_value(serde_json::json!({
            "client_id": "fixture", "token_response": {"access_token":"old","token_type":"Bearer"}
        }))
        .unwrap();
        writer.store.write(old).unwrap();
        let mut reader = writer.store;
        reader.new_login = false;
        reader.generation = None;
        let original = reader.read().unwrap().unwrap().generation;

        for (checkpoint, token) in [("before-publish", "old"), ("after-publish", "new")] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "mcp_auth::tests::credential_publication_recovers_after_writer_exit",
                ])
                .env(store_path, &path)
                .env("PI_TEST_MCP_CREDENTIAL_CRASH", checkpoint)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(70), "{checkpoint}");
            let lock = std::fs::File::options()
                .read(true)
                .write(true)
                .open(path.with_extension("lock"))
                .unwrap();
            lock.try_lock().unwrap();
            let envelope = reader.read().unwrap().unwrap();
            assert_eq!(envelope.generation == original, token == "old");
            use oauth2::TokenResponse;
            assert_eq!(
                envelope
                    .credentials
                    .token_response
                    .unwrap()
                    .access_token()
                    .secret(),
                token
            );
        }
    }

    #[tokio::test]
    async fn dispatch_lease_rejects_superseded_and_removed_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let (writer, _) = staged_fixture(path.clone());
        writer.store.write(fixture_credentials()).unwrap();
        let mut reader = writer.store;
        reader.new_login = false;
        let lease = reader.dispatch_lease().await.unwrap();
        let other = std::fs::File::options()
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))
            .unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(lease);
        let (writer, _) = staged_fixture(path.clone());
        writer.store.write(fixture_credentials()).unwrap();
        assert!(matches!(
            reader.dispatch_lease().await,
            Err(AuthError::AuthorizationRequired)
        ));
        std::fs::remove_file(path).unwrap();
        assert!(matches!(
            reader.dispatch_lease().await,
            Err(AuthError::AuthorizationRequired)
        ));
    }

    async fn stage_fixture(store: &StagedCredentials) -> Result<()> {
        let guard = store
            .store
            .acquire_refresh_guard()
            .await
            .map_err(auth_error)?
            .expect("fixture credential guard");
        store
            .save(fixture_credentials())
            .await
            .map_err(auth_error)?;
        *store.staged.guard.lock().unwrap() = Some(guard);
        Ok(())
    }

    #[tokio::test]
    async fn deadline_login_stages_then_commits_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        std::fs::write(&path, "old").unwrap();
        let (store, staged) = staged_fixture(path.clone());
        deadline_login(
            tokio::time::Instant::now() + std::time::Duration::from_secs(2),
            staged,
            &pi_rs::CancellationToken::new(),
            async {
                stage_fixture(&store).await?;
                assert_eq!(std::fs::read_to_string(&path).unwrap(), "old");
                Ok(())
            },
        )
        .await
        .unwrap();
        let saved: Envelope = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(saved.credentials.client_id, "fixture");
    }

    #[tokio::test]
    async fn deadline_login_timeout_never_commits_staged_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        std::fs::write(&path, "old").unwrap();
        let (store, staged) = staged_fixture(path.clone());
        let result = deadline_login(
            tokio::time::Instant::now() + std::time::Duration::from_millis(30),
            staged,
            &pi_rs::CancellationToken::new(),
            async {
                stage_fixture(&store).await?;
                std::future::pending::<()>().await;
                Ok(())
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(std::fs::read_to_string(path).unwrap(), "old");
    }

    #[tokio::test]
    async fn cancellation_and_deadline_do_not_interrupt_started_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let (store, staged) = staged_fixture(path.clone());
        let cancellation = pi_rs::CancellationToken::new();
        let child_cancellation = cancellation.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let mut login = tokio::spawn(async move {
            deadline_login_with_commit(
                tokio::time::Instant::now() + std::time::Duration::from_secs(60),
                staged,
                &child_cancellation,
                async move { stage_fixture(&store).await },
                |store, credentials| async move {
                    started_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    store.save(credentials).await.map_err(auth_error)
                },
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), started_rx)
            .await
            .expect("commit did not start")
            .unwrap();
        cancellation.cancel();
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), &mut login)
                .await
                .is_err()
        );
        assert!(!path.exists());
        tokio::time::resume();
        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), login)
            .await
            .expect("commit did not complete")
            .unwrap()
            .unwrap();
        let saved: Envelope = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(saved.credentials.client_id, "fixture");
    }

    #[tokio::test]
    async fn deadline_login_bounds_waiting_for_commit_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        std::fs::write(&path, "old").unwrap();
        let (store, staged) = staged_fixture(path.clone());
        let guard = store.store.acquire_refresh_guard().await.unwrap();
        let result = deadline_login(
            tokio::time::Instant::now() + std::time::Duration::from_millis(30),
            staged,
            &pi_rs::CancellationToken::new(),
            async { stage_fixture(&store).await },
        )
        .await;
        assert!(result.is_err());
        drop(guard);
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert_eq!(std::fs::read_to_string(path).unwrap(), "old");
    }

    #[tokio::test]
    async fn staged_exchange_holds_guard_until_commit_before_logout() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let (store, staged) = staged_fixture(path.clone());
        let competitor = FileCredentials {
            lease: Arc::default(),
            ..store.store.clone()
        };
        let (staged_tx, staged_rx) = tokio::sync::oneshot::channel();
        let (continue_tx, continue_rx) = tokio::sync::oneshot::channel();
        let login = tokio::spawn(async move {
            deadline_login(
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                staged,
                &pi_rs::CancellationToken::new(),
                async move {
                    stage_fixture(&store).await?;
                    staged_tx.send(()).unwrap();
                    continue_rx.await.unwrap();
                    Ok(())
                },
            )
            .await
        });
        staged_rx.await.unwrap();
        // Inspect the same OS lock that login, logout, and refresh use.
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))
            .unwrap();
        assert!(matches!(
            lock.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        let (attempt_tx, attempt_rx) = tokio::sync::oneshot::channel();
        let logout = tokio::spawn(async move {
            attempt_tx.send(()).unwrap();
            let _guard = competitor.acquire_refresh_guard().await.unwrap();
            // Logout may proceed only after the login has made its write visible.
            assert!(competitor.read().unwrap().is_some());
            competitor.clear().await.unwrap();
        });
        attempt_rx.await.unwrap();
        continue_tx.send(()).unwrap();
        login.await.unwrap().unwrap();
        logout.await.unwrap();
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn cancellation_token_aborts_preparation_and_releases_guard() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let (store, staged) = staged_fixture(path.clone());
        let cancellation = pi_rs::CancellationToken::new();
        let trigger = cancellation.clone();
        let result = deadline_login(
            tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            staged,
            &cancellation,
            async move {
                stage_fixture(&store).await?;
                trigger.cancel();
                std::future::pending::<Result<()>>().await
            },
        )
        .await;
        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(!path.exists());
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))
            .unwrap();
        assert!(lock.try_lock().is_ok());
    }

    async fn fixture_callback() -> (crate::oauth_callback::Callback, tokio::net::TcpStream) {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = reqwest_mcp::Url::parse(&format!(
            "http://{}/callback",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let mut browser = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        browser
            .write_all(
                b"GET /callback?code=fixture&state=expected HTTP/1.1\r\nHost: localhost\r\n\r\n",
            )
            .await
            .unwrap();
        let callback = crate::oauth_callback::receive(&listener, &url, "expected")
            .await
            .unwrap();
        (callback, browser)
    }

    #[tokio::test]
    async fn staged_callback_reports_actual_commit_result() {
        use tokio::io::AsyncReadExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let (store, staged) = staged_fixture(path.clone());
        let guard = store.store.acquire_refresh_guard().await.unwrap();
        let (callback, mut browser) = fixture_callback().await;
        *staged.callback.lock().unwrap() = Some(callback);
        let run = tokio::spawn(async move {
            deadline_login(
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                staged,
                &pi_rs::CancellationToken::new(),
                async move { stage_fixture(&store).await },
            )
            .await
        });
        let mut byte = [0; 1];
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(80),
                browser.read(&mut byte)
            )
            .await
            .is_err()
        );
        assert!(!path.exists());
        drop(guard);
        let mut response = String::new();
        browser.read_to_string(&mut response).await.unwrap();
        run.await.unwrap().unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(path.is_file());

        // Persisting over a directory fails after staging succeeds.
        let bad_path = dir.path().join("directory");
        std::fs::create_dir(&bad_path).unwrap();
        let (store, staged) = staged_fixture(bad_path);
        let (callback, mut browser) = fixture_callback().await;
        *staged.callback.lock().unwrap() = Some(callback);
        let result = deadline_login(
            tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            staged,
            &pi_rs::CancellationToken::new(),
            async move { stage_fixture(&store).await },
        )
        .await;
        let mut response = String::new();
        browser.read_to_string(&mut response).await.unwrap();
        assert!(result.is_err());
        assert!(response.starts_with("HTTP/1.1 400 Bad Request"));
    }

    // Drain the complete HTTP request before replying. Closing a socket with
    // unread request bytes can reset the connection and discard the response.
    fn read_refresh_request(socket: &mut std::net::TcpStream, mut on_partial: impl FnMut(usize)) {
        use std::io::Read as _;
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut data = Vec::new();
        let mut chunk = [0; 1024];
        let header_end = loop {
            let count = socket.read(&mut chunk).expect("read refresh headers");
            assert!(count > 0, "refresh request ended before its headers");
            data.extend_from_slice(&chunk[..count]);
            assert!(data.len() <= 64 * 1024, "refresh request too large");
            if let Some(index) = data.windows(4).position(|part| part == b"\r\n\r\n") {
                break index + 4;
            }
        };
        let headers = std::str::from_utf8(&data[..header_end]).unwrap();
        assert!(
            headers.starts_with("POST /token "),
            "unexpected request line"
        );
        let length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .expect("refresh request content length");
        assert!(length <= 64 * 1024 - header_end, "refresh body too large");
        if data.len() > header_end && data.len() < header_end + length {
            on_partial(data.len() - header_end);
        }
        while data.len() < header_end + length {
            let count = socket.read(&mut chunk).expect("read refresh body");
            assert!(count > 0, "refresh request ended before its body");
            data.extend_from_slice(&chunk[..count]);
            assert!(data.len() <= 64 * 1024, "refresh request too large");
            if data.len() < header_end + length {
                on_partial(data.len() - header_end);
            }
        }
        let body = std::str::from_utf8(&data[header_end..header_end + length]).unwrap();
        assert!(body.contains("grant_type=refresh_token"));
        assert!(body.contains("refresh_token=old-refresh"));
    }

    fn direct_fixture_options() -> crate::mcp::HttpOptionsWithProxyHosts {
        crate::mcp::HttpOptionsWithProxyHosts {
            http: crate::mcp::HttpOptions {
                proxies: Vec::new(),
                idle_timeout: None,
            },
            proxy_hosts: Vec::new(),
        }
    }

    #[test]
    fn refresh_fixture_waits_for_the_complete_request_body() {
        use std::io::Write as _;
        use std::time::Duration;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (partial_tx, partial_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            read_refresh_request(&mut socket, |received| {
                partial_tx.send(received).unwrap();
            });
            done_tx.send(()).unwrap();
        });
        let mut client = std::net::TcpStream::connect(address).unwrap();
        let body = "grant_type=refresh_token&refresh_token=old-refresh";
        write!(
            client,
            "POST /token HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .unwrap();
        client.write_all(&body.as_bytes()[..10]).unwrap();
        let received = partial_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(received > 0 && received <= 10);
        assert!(matches!(
            done_rx.recv_timeout(Duration::from_millis(30)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        client.write_all(&body.as_bytes()[10..]).unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        server.join().unwrap();
    }

    async fn fixture_headers<R: tokio::io::AsyncBufRead + Unpin>(
        reader: &mut R,
        deadline: std::time::Duration,
    ) -> std::io::Result<(String, Vec<String>, usize)> {
        use tokio::io::AsyncBufReadExt;
        tokio::time::timeout(deadline, async {
            let mut lines = Vec::new();
            let mut bytes = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await? == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "incomplete fixture headers",
                    ));
                }
                bytes += line.len();
                if bytes > 64 * 1024 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "fixture headers too large",
                    ));
                }
                if line == "\r\n" {
                    break;
                }
                lines.push(line);
            }
            if lines.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "missing fixture request line",
                ));
            }
            let first = lines.remove(0);
            let mut length = 0;
            for line in &lines {
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "invalid fixture content length",
                        )
                    })?;
                }
            }
            if length > 64 * 1024 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "fixture body too large",
                ));
            }
            Ok((first, lines, length))
        })
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "fixture headers timed out")
        })?
    }

    async fn fixture_body<R: tokio::io::AsyncRead + Unpin>(
        reader: &mut R,
        length: usize,
        deadline: std::time::Duration,
    ) -> std::io::Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut body = vec![0; length];
        tokio::time::timeout(deadline, reader.read_exact(&mut body))
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "fixture body timed out")
            })??;
        Ok(body)
    }

    #[tokio::test]
    async fn oauth_fixture_rejects_incomplete_headers_and_bounds_idle_reads() {
        use tokio::io::{AsyncWriteExt, BufReader};
        let (mut sender, receiver) = tokio::io::duplex(256);
        sender
            .write_all(b"CONNECT example.test:443 HTTP/1.1\r\nHost: example.test\r\n")
            .await
            .unwrap();
        drop(sender);
        let error = fixture_headers(
            &mut BufReader::new(receiver),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        let (_sender, receiver) = tokio::io::duplex(256);
        let error = fixture_headers(
            &mut BufReader::new(receiver),
            std::time::Duration::from_millis(30),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        let (mut sender, receiver) = tokio::io::duplex(256);
        sender.write_all(b"x").await.unwrap();
        drop(sender);
        let error = fixture_body(
            &mut BufReader::new(receiver),
            2,
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        let (_sender, receiver) = tokio::io::duplex(256);
        let error = fixture_body(
            &mut BufReader::new(receiver),
            1,
            std::time::Duration::from_millis(30),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    }

    #[test]
    fn callback_validation_preserves_explicit_default_port() {
        for url in [
            "http://127.0.0.1:80/callback",
            "http://localhost:80/callback",
            "http://[::1]:80/callback",
        ] {
            assert!(validate_callback(Some(url), Some(9001)).is_err());
            assert_eq!(validate_callback(Some(url), Some(80)).unwrap().2, Some(80));
            assert_eq!(validate_callback(Some(url), None).unwrap().2, Some(80));
        }
        assert_eq!(
            validate_callback(Some("http://127.0.0.1/callback"), Some(9001))
                .unwrap()
                .2,
            None
        );
        assert_eq!(
            validate_callback(Some("http://127.0.0.1:9001/callback"), Some(9001))
                .unwrap()
                .2,
            Some(9001)
        );
        assert!(validate_callback(Some("http://127.0.0.1:0/callback"), None).is_err());
    }

    #[test]
    fn refresh_saves_token_and_only_dispatches_for_live_callers() {
        use rmcp::transport::streamable_http_client::{AuthRequiredError, StreamableHttpError};
        use std::io::Write as _;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        for (reactive, cancel) in [(false, true), (true, true), (false, false), (true, false)] {
            let dir = tempfile::tempdir().unwrap();
            let store = FileCredentials {
                path: dir.path().join("credentials.json"),
                generation: Some(Uuid::new_v4()),
                new_login: true,
                upgrade: None,
                registration: Arc::default(),
                lease: Arc::default(),
            };
            let creds: StoredCredentials = serde_json::from_value(serde_json::json!({
                "client_id":"fixture", "token_received_at":0,
                "token_response":{"access_token":"old", "token_type":"Bearer", "refresh_token":"old-refresh", "expires_in":1}
            })).unwrap();
            store.write(creds).unwrap();
            let store = FileCredentials {
                new_login: false,
                ..store
            };
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let server = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                read_refresh_request(&mut socket, |_| {});
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                let body =
                    r#"{"access_token":"new","token_type":"Bearer","refresh_token":"rotated"}"#;
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            });
            let mut runtime = Some(
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap(),
            );
            let task_store = store.clone();
            let calls = Arc::new(AtomicUsize::new(0));
            let task_calls = calls.clone();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let task = runtime.as_ref().unwrap().block_on(async move {
                let url = format!("http://{address}");
                let options = direct_fixture_options();
                let mut manager = oauth_manager(&format!("{url}/mcp"), &HttpClients::from_options(Some(&options))).await.unwrap();
                manager.set_metadata(serde_json::from_value(serde_json::json!({
                    "issuer":url, "authorization_endpoint":format!("http://{address}/authorize"),
                    "token_endpoint":format!("http://{address}/token"), "response_types_supported":["code"]
                })).unwrap());
                manager.configure_client_id("fixture").unwrap();
                manager.set_credential_store(task_store.clone());
                let client = crate::mcp_oauth_client::SafeAuthClient::new(
                    AuthClient::new(reqwest_mcp::Client::new(), manager),
                    &format!("{url}/mcp"),
                    task_store,
                ).unwrap();
                let manager = client.client.auth_manager.clone();
                let task = tokio::spawn(async move {
                    let result = client.call(reactive.then(|| "old".to_owned()), |_| {
                        let index = task_calls.fetch_add(1, Ordering::SeqCst);
                        async move {
                            if reactive && index == 0 {
                                Err(StreamableHttpError::AuthRequired(AuthRequiredError::new("Bearer".into())))
                            } else { Ok(()) }
                        }
                    }).await;
                    let _ = done_tx.send(result.is_ok());
                });
                tokio::time::timeout(Duration::from_secs(5), async {
                    while started_rx.try_recv().is_err() { tokio::time::sleep(Duration::from_millis(10)).await; }
                }).await.unwrap();
                (task.abort_handle(), manager)
            });
            let (task, manager) = task;
            if cancel {
                task.abort();
                drop(runtime.take());
            }
            release_tx.send(()).unwrap();
            server.join().unwrap();
            if !cancel {
                runtime.as_ref().unwrap().block_on(async {
                    tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            if let Ok(result) = done_rx.try_recv() {
                                assert!(result);
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .unwrap();
                });
            }
            drop(runtime);
            let observer = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            observer.block_on(async {
                // Both proactive and reactive refreshes hold this mutex until
                // their HTTP response and credential save have completed.
                let _manager = tokio::time::timeout(Duration::from_secs(5), manager.lock())
                    .await
                    .expect("refresh worker did not finish");
                assert!(
                    String::from_utf8_lossy(&std::fs::read(&store.path).unwrap())
                        .contains("rotated"),
                    "refresh worker finished without saving the rotated token (reactive={reactive}, cancel={cancel})"
                );
            });
            assert_eq!(
                calls.load(Ordering::SeqCst),
                usize::from(reactive) + usize::from(!cancel),
                "incorrect request or retry dispatch count"
            );
        }
    }

    #[test]
    fn cancelled_runtime_persists_rotated_mcp_refresh_token() {
        use std::io::Write as _;
        use std::time::Duration;
        let directory = tempfile::tempdir().unwrap();
        let store = FileCredentials {
            path: directory.path().join("credentials.json"),
            generation: Some(Uuid::new_v4()),
            new_login: true,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        let creds: StoredCredentials = serde_json::from_value(serde_json::json!({
            "client_id":"fixture", "token_response":{"access_token":"old", "token_type":"Bearer", "refresh_token":"old-refresh"}
        })).unwrap();
        store.write(creds).unwrap();
        let store = FileCredentials {
            new_login: false,
            ..store
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            read_refresh_request(&mut socket, |_| {});
            started_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let body = r#"{"access_token":"new","token_type":"Bearer","refresh_token":"rotated"}"#;
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let task_store = store.clone();
        let (worker_tx, worker_rx) = std::sync::mpsc::channel();
        let task = runtime.block_on(async move {
            let url = format!("http://{address}");
            let options = direct_fixture_options();
            let mut manager = oauth_manager(&format!("{url}/mcp"), &HttpClients::from_options(Some(&options))).await.unwrap();
            manager.set_metadata(serde_json::from_value(serde_json::json!({
                "issuer":url, "authorization_endpoint":format!("http://{address}/authorize"),
                "token_endpoint":format!("http://{address}/token"), "response_types_supported":["code"]
            })).unwrap());
            manager.configure_client_id("fixture").unwrap();
            manager.set_credential_store(task_store);
            let task = tokio::spawn(async move { crate::mcp_refresh::run(async move {
                let result = manager.refresh_token().await;
                let _ = worker_tx.send(result.as_ref().map(|_| ()).map_err(ToString::to_string));
                result
            }).await });
            tokio::time::timeout(Duration::from_secs(5), async {
                while started_rx.try_recv().is_err() { tokio::time::sleep(Duration::from_millis(10)).await; }
            }).await.unwrap();
            task.abort_handle()
        });
        task.abort();
        drop(runtime);
        release_tx.send(()).unwrap();
        server.join().unwrap();
        worker_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("refresh worker did not finish")
            .expect("refresh worker failed");
        let bytes = std::fs::read(&store.path).unwrap();
        assert!(
            String::from_utf8_lossy(&bytes).contains("rotated"),
            "refresh worker finished without persisting the rotated token"
        );
    }

    #[test]
    fn cancelled_mcp_request_waiting_for_refresh_lock_does_not_commit() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;
        use std::time::Duration;
        let directory = tempfile::tempdir().unwrap();
        let store = FileCredentials {
            path: directory.path().join("credentials.json"),
            generation: None,
            new_login: false,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        let held = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(store.path.with_extension("lock"))
            .unwrap();
        held.lock().unwrap();
        let (waiting_tx, waiting_rx) = tokio::sync::oneshot::channel();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let task = tokio::spawn(async move {
                crate::mcp_refresh::run(async move {
                    let mut acquire = std::pin::pin!(store.acquire_refresh_guard());
                    poll_fn(|cx| {
                        assert!(
                            acquire.as_mut().poll(cx).is_pending(),
                            "refresh must be waiting for the held lock"
                        );
                        Poll::Ready(())
                    })
                    .await;
                    waiting_tx.send(()).unwrap();
                    let outcome = acquire.await;
                    let _ = completed_tx.send(outcome.is_ok());
                })
                .await
            });
            tokio::time::timeout(Duration::from_secs(3), waiting_rx)
                .await
                .expect("refresh did not reach the held lock")
                .expect("refresh ended before waiting");
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        });
        drop(runtime);
        assert_eq!(
            completed_rx.recv_timeout(Duration::from_secs(3)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            "the cancelled refresh must exit while the lock is still held"
        );
        held.unlock().unwrap();
    }

    #[tokio::test]
    async fn oauth_manager_uses_proxy_for_registration_code_exchange_and_refresh() {
        use tokio::io::{AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = crate::mcp::HttpOptionsWithProxyHosts {
            http: crate::mcp::HttpOptions {
                proxies: vec![
                    reqwest_mcp::Proxy::all(format!(
                        "http://localhost:{}",
                        listener.local_addr().unwrap().port()
                    ))
                    .unwrap()
                    .tunnel_http(true),
                ],
                idle_timeout: None,
            },
            proxy_hosts: vec!["localhost".into()],
        };
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for body in [
                r#"{"client_id":"fixture","redirect_uris":["http://127.0.0.1/callback"]}"#,
                r#"{"access_token":"new","token_type":"Bearer","refresh_token":"next"}"#,
                r#"{"access_token":"newer","token_type":"Bearer","refresh_token":"next2"}"#,
            ] {
                let (socket, _) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                        .await
                        .unwrap()
                        .unwrap();
                let mut socket = BufReader::new(socket);
                let (first, _, _) = fixture_headers(&mut socket, std::time::Duration::from_secs(5))
                    .await
                    .unwrap();
                assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
                socket
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await
                    .unwrap();
                let (first, headers, length) =
                    fixture_headers(&mut socket, std::time::Duration::from_secs(5))
                        .await
                        .unwrap();
                assert!(headers.iter().all(|line| {
                    !line
                        .to_ascii_lowercase()
                        .starts_with("proxy-authorization:")
                }));
                let data = fixture_body(&mut socket, length, std::time::Duration::from_secs(5))
                    .await
                    .unwrap();
                requests.push((first, String::from_utf8(data).unwrap()));
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
            requests
        });
        let mut manager = oauth_manager(
            "http://127.0.0.1:1/mcp",
            &HttpClients::from_options(Some(&options)),
        )
        .await
        .unwrap();
        let metadata: AuthorizationMetadata = serde_json::from_value(serde_json::json!({
            "issuer":"http://127.0.0.1:1", "authorization_endpoint":"http://127.0.0.1:1/authorize", "token_endpoint":"http://127.0.0.1:1/token", "registration_endpoint":"http://127.0.0.1:1/register", "response_types_supported":["code"]
        })).unwrap();
        manager.set_metadata(metadata);
        let config = manager
            .register_client("fixture", "http://127.0.0.1/callback", &[])
            .await
            .unwrap();
        manager.configure_client(config).unwrap();
        manager.set_credential_store(rmcp::transport::auth::InMemoryCredentialStore::new());
        let authorization = manager.get_authorization_url(&[]).await.unwrap();
        let state = reqwest_mcp::Url::parse(&authorization)
            .unwrap()
            .query_pairs()
            .find(|(key, _)| key == "state")
            .unwrap()
            .1
            .into_owned();
        manager
            .exchange_code_for_token("fixture-code", &state)
            .await
            .unwrap();
        manager.refresh_token().await.unwrap();
        let requests = server.await.unwrap();
        assert!(requests[0].0.starts_with("POST /register "));
        assert!(requests[1].0.starts_with("POST /token "));
        assert!(requests[1].1.contains("grant_type=authorization_code"));
        assert!(requests[1].1.contains("code=fixture-code"));
        assert!(requests[2].0.starts_with("POST /token "));
        assert!(requests[2].1.contains("refresh_token=next"));
    }

    #[tokio::test]
    async fn no_proxy_routes_oauth_discovery_metadata_registration_code_exchange_and_refresh_directly()
     {
        check_oauth_clients(false, true).await;
    }

    #[tokio::test]
    async fn host_http_builders_reach_oauth_discovery_metadata_registration_exchange_and_refresh() {
        check_oauth_clients(true, true).await;
    }

    #[tokio::test]
    async fn host_http_builders_work_without_explicit_proxy_options() {
        check_oauth_clients(true, false).await;
    }

    async fn check_oauth_clients(custom: bool, explicit_options: bool) {
        use std::time::Duration;
        use tokio::io::{AsyncWriteExt, BufReader};

        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", origin.local_addr().unwrap());
        let options = crate::mcp::HttpOptionsWithProxyHosts {
            http: crate::mcp::HttpOptions {
                proxies: vec![
                    reqwest_mcp::Proxy::all(format!(
                        "http://localhost:{}",
                        proxy.local_addr().unwrap().port()
                    ))
                    .unwrap()
                    .no_proxy(reqwest_mcp::NoProxy::from_string("127.0.0.1"))
                    .tunnel_http(true),
                ],
                idle_timeout: None,
            },
            proxy_hosts: vec!["localhost".into()],
        };
        let mut clients = HttpClients::from_options(explicit_options.then_some(&options));
        if custom {
            clients.factory = Some(Arc::new(|kind| {
                let name = match kind {
                    HttpClientKind::Resource => panic!("unexpected resource request"),
                    HttpClientKind::OAuthWithRedirects => "fixture-follow",
                    HttpClientKind::OAuthNoRedirect => "fixture-direct",
                };
                // Keep the local fixture independent of ambient proxy settings.
                reqwest_mcp::Client::builder().no_proxy().user_agent(name)
            }));
        }
        let server_base = base.clone();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            let mut token_requests = 0;
            loop {
                let (socket, _) = tokio::time::timeout(Duration::from_secs(5), origin.accept())
                    .await
                    .unwrap()
                    .unwrap();
                let mut socket = BufReader::new(socket);
                let (first, headers, length) = fixture_headers(&mut socket, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(headers.iter().all(|line| {
                    !line
                        .to_ascii_lowercase()
                        .starts_with("proxy-authorization:")
                }));
                let agent = headers.iter().find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("user-agent").then(|| value.trim())
                });
                if custom {
                    // rmcp follows checked redirects for registration. Discovery,
                    // explicit metadata, code exchange and refresh must stop.
                    if first.starts_with("POST /register ") {
                        assert_eq!(agent, Some("fixture-follow"));
                    } else {
                        assert_eq!(agent, Some("fixture-direct"));
                    }
                } else {
                    assert!(!agent.is_some_and(|name| name.starts_with("fixture-")));
                }
                let body = fixture_body(&mut socket, length, Duration::from_secs(5))
                    .await
                    .unwrap();
                requests.push((first.clone(), String::from_utf8(body).unwrap()));
                let (status, response) = if first.starts_with("GET /metadata ") {
                    ("200 OK", serde_json::json!({"issuer":server_base,"authorization_endpoint":format!("{server_base}/authorize"),"token_endpoint":format!("{server_base}/token"),"registration_endpoint":format!("{server_base}/register"),"response_types_supported":["code"]}).to_string())
                } else if first.starts_with("POST /register ") {
                    (
                        "200 OK",
                        r#"{"client_id":"fixture","redirect_uris":["http://127.0.0.1/callback"]}"#
                            .to_owned(),
                    )
                } else if first.starts_with("POST /token ") {
                    (
                        "200 OK",
                        r#"{"access_token":"new","token_type":"Bearer","refresh_token":"next"}"#
                            .to_owned(),
                    )
                } else {
                    ("404 Not Found", String::new())
                };
                socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).as_bytes()).await.unwrap();
                if first.starts_with("POST /token ") {
                    token_requests += 1;
                    if token_requests == 2 {
                        return requests;
                    }
                }
            }
        });
        let resource = format!("{base}/mcp");
        let mut manager = oauth_manager(&resource, &clients).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), manager.resolve_metadata())
            .await
            .unwrap();
        let metadata = configured_metadata(&format!("{base}/metadata"), &resource, &clients)
            .await
            .unwrap();
        manager.set_metadata(metadata);
        let config = manager
            .register_client("fixture", "http://127.0.0.1/callback", &[])
            .await
            .unwrap();
        manager.configure_client(config).unwrap();
        manager.set_credential_store(rmcp::transport::auth::InMemoryCredentialStore::new());
        let authorization = manager.get_authorization_url(&[]).await.unwrap();
        let state = reqwest_mcp::Url::parse(&authorization)
            .unwrap()
            .query_pairs()
            .find(|(key, _)| key == "state")
            .unwrap()
            .1
            .into_owned();
        manager
            .exchange_code_for_token("fixture-code", &state)
            .await
            .unwrap();
        manager.refresh_token().await.unwrap();
        let requests = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert!(
            requests
                .iter()
                .any(|(line, _)| line.starts_with("GET /.well-known/"))
        );
        assert!(
            requests
                .iter()
                .any(|(line, _)| line.starts_with("GET /metadata "))
        );
        assert!(
            requests
                .iter()
                .any(|(line, _)| line.starts_with("POST /register "))
        );
        assert!(
            requests
                .iter()
                .any(|(line, body)| line.starts_with("POST /token ")
                    && body.contains("refresh_token=next"))
        );
        assert!(
            requests
                .iter()
                .any(|(line, body)| line.starts_with("POST /token ")
                    && body.contains("grant_type=authorization_code")
                    && body.contains("code=fixture-code"))
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), proxy.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn oauth_discovery_uses_configured_proxy() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = crate::mcp::HttpOptionsWithProxyHosts {
            http: crate::mcp::HttpOptions {
                proxies: vec![
                    reqwest_mcp::Proxy::all(format!("http://{}", listener.local_addr().unwrap()))
                        .unwrap(),
                ],
                idle_timeout: None,
            },
            proxy_hosts: vec!["127.0.0.1".into()],
        };
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let mut socket = BufReader::new(socket);
                let mut first = String::new();
                socket.read_line(&mut first).await.unwrap();
                let _ = sender.send(first);
                loop {
                    let mut line = String::new();
                    socket.read_line(&mut line).await.unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
        });
        let manager = oauth_manager(
            "http://127.0.0.1:1/mcp",
            &HttpClients::from_options(Some(&options)),
        )
        .await
        .unwrap();
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            manager.resolve_metadata(),
        )
        .await
        .unwrap();
        let first = receiver.recv().await.unwrap();
        assert!(first.starts_with("GET http://127.0.0.1:1/"), "{first}");
        server.abort();
    }

    #[tokio::test]
    async fn no_proxy_cannot_use_proxy_name_as_direct_metadata_destination() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = crate::mcp::HttpOptionsWithProxyHosts {
            http: crate::mcp::HttpOptions {
                // Simulate NO_PROXY choosing direct access for every request.
                proxies: vec![reqwest_mcp::Proxy::custom(|_| None::<reqwest_mcp::Url>)],
                idle_timeout: None,
            },
            proxy_hosts: vec!["LOCALHOST.".into()],
        };
        let target = format!(
            "http://localhost:{}/metadata",
            listener.local_addr().unwrap().port()
        );
        assert!(
            configured_metadata(
                &target,
                "https://public.example/mcp",
                &HttpClients::from_options(Some(&options))
            )
            .await
            .is_err()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn registration_redirect_to_proxy_hostname_is_rejected() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = origin.local_addr().unwrap().port();
        let target_port = destination.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (socket, _) = origin.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut first = String::new();
            socket.read_line(&mut first).await.unwrap();
            assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
            loop {
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            socket
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let mut length = 0;
            loop {
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            socket.read_exact(&mut vec![0; length]).await.unwrap();
            socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://localhost:{target_port}/register\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        });
        let options = crate::mcp::HttpOptionsWithProxyHosts {
            http: crate::mcp::HttpOptions {
                proxies: vec![
                    reqwest_mcp::Proxy::all(format!("http://localhost:{port}"))
                        .unwrap()
                        .tunnel_http(true),
                ],
                idle_timeout: None,
            },
            proxy_hosts: vec!["localhost".into()],
        };
        let base = "http://127.0.0.1:1".to_owned();
        let mut manager = oauth_manager(&base, &HttpClients::from_options(Some(&options)))
            .await
            .unwrap();
        manager.set_metadata(serde_json::from_value(serde_json::json!({
            "issuer":base, "authorization_endpoint":format!("{base}/authorize"),
            "token_endpoint":format!("{base}/token"), "registration_endpoint":format!("{base}/register"),
            "response_types_supported":["code"]
        })).unwrap());
        assert!(
            manager
                .register_client("fixture", "http://127.0.0.1/callback", &[])
                .await
                .is_err()
        );
        server.await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), destination.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn resolver_filters_direct_dns_and_only_exempts_proxy_lookup() {
        use reqwest_mcp::dns::Resolve;
        let mut resolver = OAuthResolver {
            base_ip: None,
            base_class: None,
            proxy_hosts: vec![],
        };
        assert!(
            resolver
                .resolve("localhost".parse().unwrap())
                .await
                .is_err()
        );
        resolver.proxy_hosts.push("LOCALHOST.".into());
        let addresses: Vec<_> = resolver
            .resolve("localhost".parse().unwrap())
            .await
            .unwrap()
            .collect();
        assert!(!addresses.is_empty());
        assert!(!resolver.allows_url(&reqwest_mcp::Url::parse("http://localhost/").unwrap()));
    }

    #[test]
    fn http_options_original_struct_literal_remains_valid() {
        let _ = crate::mcp::HttpOptions {
            proxies: Vec::new(),
            idle_timeout: None,
        };
    }

    #[test]
    fn oauth_address_policy_rejects_rebinding_and_metadata_addresses() {
        let resolver = OAuthResolver {
            base_ip: None,
            base_class: None,
            proxy_hosts: vec![],
        };
        assert!(resolver.allowed("8.8.8.8".parse().unwrap()));
        assert!(!resolver.allowed("127.0.0.1".parse().unwrap()));
        assert!(!resolver.allowed("169.254.169.254".parse().unwrap()));
        assert!(!resolver.allowed("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!resolver.allows_url(&reqwest_mcp::Url::parse("http://127.0.0.1/").unwrap()));
    }

    #[tokio::test]
    async fn configured_metadata_uses_the_supplied_http_client() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy =
            reqwest_mcp::Proxy::all(format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let client = reqwest_mcp::Client::builder()
            .no_proxy()
            .proxy(proxy)
            .build()
            .unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) =
                tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
            let mut socket = BufReader::new(socket);
            let mut first = String::new();
            socket.read_line(&mut first).await.unwrap();
            loop {
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            let body = r#"{"issuer":"https://example.com","authorization_endpoint":"https://example.com/authorize","token_endpoint":"https://example.com/token","response_types_supported":["code"]}"#;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            first
        });
        let metadata = configured_metadata_with_client("http://127.0.0.1:1/metadata", &client)
            .await
            .unwrap();
        assert_eq!(metadata.issuer.as_deref(), Some("https://example.com"));
        assert!(
            server
                .await
                .unwrap()
                .starts_with("GET http://127.0.0.1:1/metadata ")
        );
    }

    #[tokio::test]
    async fn scope_upgrade_preserves_prior_credentials_without_all_scopes() {
        let directory = tempfile::tempdir().unwrap();
        let first = Uuid::new_v4();
        let login = FileCredentials {
            path: directory.path().join("credentials.json"),
            generation: Some(first),
            new_login: true,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        let credential = |scopes: &[&str]| {
            StoredCredentials::new(
                "client".into(),
                None,
                scopes.iter().map(|scope| (*scope).to_owned()).collect(),
                None,
            )
        };
        login.save(credential(&["read"])).await.unwrap();
        let upgraded_generation = Uuid::new_v4();
        let upgrade = FileCredentials {
            generation: Some(upgraded_generation),
            upgrade: Some(Arc::new(UpgradeGuard {
                generation: first,
                scopes: vec!["read".into(), "extra".into()],
            })),
            ..login.clone()
        };
        assert!(upgrade.save(credential(&["extra"])).await.is_err());
        assert_eq!(login.read().unwrap().unwrap().generation, first);
        upgrade.save(credential(&["read", "extra"])).await.unwrap();
        assert_eq!(
            login.read().unwrap().unwrap().generation,
            upgraded_generation
        );
        assert!(upgrade.save(credential(&["read", "extra"])).await.is_err());
    }

    #[tokio::test]
    async fn generations_survive_refresh_and_reject_replaced_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let first = Uuid::new_v4();
        let login = FileCredentials {
            path: directory.path().join("credentials.json"),
            generation: Some(first),
            new_login: true,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        *login.registration.lock().unwrap() = Some(ClientRegistration {
            client_secret: Some("fixture-client-secret".into()),
            redirect_uri: "http://127.0.0.1:12345/callback".into(),
            requested_scopes: Vec::new(),
            auth_server_metadata_url: None,
            challenge: None,
        });
        login
            .save(StoredCredentials::new("first".into(), None, vec![], None))
            .await
            .unwrap();
        let client = FileCredentials {
            generation: Some(first),
            new_login: false,
            upgrade: None,
            registration: Arc::default(),
            ..login.clone()
        };
        client
            .save(StoredCredentials::new(
                "first-refreshed".into(),
                None,
                vec![],
                None,
            ))
            .await
            .unwrap();
        assert_eq!(
            client.load().await.unwrap().unwrap().client_id,
            "first-refreshed"
        );
        assert_eq!(client.read().unwrap().unwrap().generation, first);
        let registered = client.read().unwrap().unwrap().registration.unwrap();
        assert_eq!(
            registered.client_secret.as_deref(),
            Some("fixture-client-secret")
        );
        assert_eq!(registered.redirect_uri, "http://127.0.0.1:12345/callback");
        assert!(
            client
                .save(StoredCredentials::new(
                    "x".repeat(128 * 1024),
                    None,
                    vec![],
                    None
                ))
                .await
                .is_err()
        );
        assert_eq!(
            client.load().await.unwrap().unwrap().client_id,
            "first-refreshed"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&client.path)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let second = FileCredentials {
            generation: Some(Uuid::new_v4()),
            ..login
        };
        second
            .save(StoredCredentials::new("second".into(), None, vec![], None))
            .await
            .unwrap();
        assert!(matches!(
            client.load().await,
            Err(AuthError::AuthorizationRequired)
        ));
        assert!(matches!(
            client
                .save(StoredCredentials::new("stale".into(), None, vec![], None))
                .await,
            Err(AuthError::AuthorizationRequired)
        ));
        second.clear().await.unwrap();
        assert!(second.load().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn successful_login_can_replace_a_damaged_store() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("credentials.json");
        std::fs::write(&path, "damaged").unwrap();
        let login = FileCredentials {
            path,
            generation: Some(Uuid::new_v4()),
            new_login: true,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        assert!(login.load().await.unwrap().is_none());
        login
            .save(StoredCredentials::new(
                "recovered".into(),
                None,
                vec![],
                None,
            ))
            .await
            .unwrap();
        let client = FileCredentials {
            new_login: false,
            ..login
        };
        assert_eq!(client.load().await.unwrap().unwrap().client_id, "recovered");
        let mut legacy: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&client.path).unwrap()).unwrap();
        legacy.as_object_mut().unwrap().remove("registration");
        std::fs::write(&client.path, serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert!(client.read().unwrap().unwrap().registration.is_none());
        assert_eq!(client.load().await.unwrap().unwrap().client_id, "recovered");
    }

    #[test]
    fn cancelled_refresh_guard_wait_does_not_delay_runtime_shutdown() {
        use std::time::{Duration, Instant};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("credentials.json");
        std::fs::write(&path, b"unchanged").unwrap();
        let held = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))
            .unwrap();
        held.lock().unwrap();
        let store = FileCredentials {
            path: path.clone(),
            generation: None,
            new_login: false,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let waiting = tokio::spawn(async move { store.acquire_refresh_guard().await });
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(!waiting.is_finished());
            waiting.abort();
            let _ = waiting.await;
        });
        let started = Instant::now();
        drop(runtime);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(std::fs::read(path).unwrap(), b"unchanged");
        held.unlock().unwrap();
    }

    #[tokio::test]
    async fn refresh_guard_serializes_process_store_access() {
        let directory = tempfile::tempdir().unwrap();
        let store = FileCredentials {
            path: directory.path().join("credentials.json"),
            generation: None,
            new_login: false,
            upgrade: None,
            registration: Arc::default(),
            lease: Arc::default(),
        };
        let first = store.acquire_refresh_guard().await.unwrap();
        let lease = store.lease.lock().unwrap().upgrade();
        let mut second = tokio::spawn(async move { store.acquire_refresh_guard().await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut second)
                .await
                .is_err()
        );
        drop(first);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut second)
                .await
                .is_err()
        );
        drop(lease);
        assert!(second.await.unwrap().unwrap().is_some());
    }
}
