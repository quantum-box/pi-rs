//! Native MCP client connections exposed through the shared tool contract.
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use pi_rs::{
    Error, Extension, Outcome, Result, Tool, ToolContext, ToolSpec, is_mcp_input_schema_declarable,
};
#[cfg(test)]
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{
    RoleClient,
    model::{
        CallToolResponse, ErrorData, PaginatedRequestParams, ProtocolVersion, SubscriptionFilter,
    },
    service::{
        ClientInitializeError, ClientServiceExt, NotificationContext, Peer, RunningService,
        ServiceError,
    },
    transport::{
        Transport,
        async_rw::AsyncRwTransport,
        streamable_http_client::{
            InsufficientScopeError, StreamableHttpClient, StreamableHttpClientTransportConfig,
            StreamableHttpError,
        },
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::mcp_lifecycle::{
    DiscoveryTransport, HttpStartupClient, HttpStartupClose, HttpTransport, InitializeObservation,
    InitializeTransport, Protocol, Rejection, STARTUP_LIMIT, ServerRequestCancellation,
};
use crate::mcp_progress::{self, ProgressTransport, ToolProgress};
use crate::mcp_provider_auth::ProviderClient;
pub use crate::mcp_provider_auth::TokenResolver;
use crate::mcp_resource_compat::ResourceCompatibility;
use crate::process_cleanup::{Children, Process};

pub mod apps;
mod server_summary;

/// Validate the URL before storing or connecting to a streamable HTTP server.
pub fn validate_server_url(url: &str) -> Result<()> {
    let parsed = reqwest_mcp::Url::parse(url)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https"))
        .ok_or_else(|| Error::Config("MCP URL must be an HTTP or HTTPS URL".into()))?;
    let loopback = matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if (parsed.scheme() == "http" && !loopback)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err(Error::Config(
            "MCP URL requires HTTPS or loopback HTTP and no embedded credentials".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServerConfig {
    #[serde(rename = "type")]
    pub transport: Option<String>,
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub url: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Per-request timeout. JSON configuration expresses it in seconds.
    #[serde(default, deserialize_with = "deserialize_server_timeout")]
    pub timeout: Option<Duration>,
    pub protocol_version: Option<String>,
    #[serde(default, deserialize_with = "deserialize_protocol_field")]
    pub protocol: Option<Value>,
    pub description: Option<String>,
    pub enabled: Option<bool>,
    pub exposure: Option<String>,
    pub oauth: Option<crate::mcp_auth::OAuthSetting>,
    pub auth: Option<ProviderAuth>,
    #[serde(default)]
    pub tool_exposure: ToolExposure,
}

/// Tool exposure overrides in configuration order.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(transparent)]
pub struct ToolExposure(indexmap::IndexMap<String, String>);

impl std::ops::Deref for ToolExposure {
    type Target = indexmap::IndexMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ToolExposure {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl PartialEq for ToolExposure {
    fn eq(&self, other: &Self) -> bool {
        self.0.iter().eq(other.0.iter())
    }
}

impl Eq for ToolExposure {}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct ProviderAuth {
    pub provider: String,
}

fn deserialize_protocol_field<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    // A missing field selects implicit negotiation. Explicit null is invalid.
    Value::deserialize(deserializer).map(Some)
}

impl ServerConfig {
    fn protocol(&self, name: &str) -> Result<Protocol> {
        if let Some(version) = self.protocol_version.as_deref() {
            return match version {
                "2026-07-28" => Ok(Protocol::Stateless),
                _ => Err(Error::Config(format!(
                    "MCP {name} has unsupported protocolVersion {version}"
                ))),
            };
        }
        match self.protocol.as_ref() {
            None => Ok(Protocol::Implicit),
            Some(value) => match value.as_str() {
                Some("2026-07-28") => Ok(Protocol::Stateless),
                Some("auto") => Ok(Protocol::Auto),
                _ => Err(Error::Config(format!(
                    "MCP {name} has unsupported protocol"
                ))),
            },
        }
    }

    pub fn oauth_client(&self) -> Option<&crate::mcp_auth::OAuthClientSettings> {
        match &self.oauth {
            Some(crate::mcp_auth::OAuthSetting::Client(client)) => Some(client),
            _ => None,
        }
    }

    fn oauth_required(&self) -> bool {
        use crate::mcp_auth::OAuthSetting;
        matches!(
            self.oauth,
            Some(OAuthSetting::Enabled(true) | OAuthSetting::Client(_))
        )
    }

    fn oauth_allowed(&self) -> bool {
        !matches!(
            self.oauth,
            Some(crate::mcp_auth::OAuthSetting::Enabled(false))
        )
    }
}

#[derive(Clone, Default)]
struct NativeClient {
    stdio_process: Option<Process>,
    server_name: Option<Arc<str>>,
    workspace_root: Option<WorkspaceRoot>,
    interaction: Arc<std::sync::Mutex<Option<Interaction>>>,
    catalog: Arc<CatalogSignal>,
    progress: Arc<ToolProgress>,
    dispatch_closed: Arc<std::sync::Mutex<crate::mcp_oauth_client::DispatchState>>,
}

#[derive(Clone)]
struct WorkspaceRoot {
    uri: String,
    name: String,
}

impl NativeClient {
    fn progress_transport<T>(&self, transport: T) -> ProgressTransport<T> {
        ProgressTransport::new(transport, self.progress.clone())
    }

    async fn for_server(name: &str, workspace: &Path) -> Self {
        let workspace_root = tokio::fs::canonicalize(workspace)
            .await
            .ok()
            .and_then(|path| {
                let uri = reqwest_mcp::Url::from_file_path(&path).ok()?.to_string();
                let name = path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                Some(WorkspaceRoot { uri, name })
            });
        Self {
            server_name: Some(Arc::from(name)),
            workspace_root,
            ..Self::default()
        }
    }
}

struct AbandonedCall {
    closed: Arc<std::sync::Mutex<crate::mcp_oauth_client::DispatchState>>,
    service: Option<rmcp::service::RunningServiceCancellationToken>,
}
impl Drop for AbandonedCall {
    fn drop(&mut self) {
        if let Some(service) = self.service.take() {
            // Close the gate before stopping rmcp: its best-effort cancellation
            // notification can be lost when the peer queue is full. A POST
            // already started remains ambiguous and is reported as such.
            self.closed
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .closed = true;
            service.cancel();
        }
    }
}

#[derive(Default)]
struct CatalogSignal {
    revision: AtomicU64,
    listening: AtomicBool,
}

impl CatalogSignal {
    fn changed(&self) {
        self.revision.fetch_add(1, Ordering::SeqCst);
    }
}

struct CatalogSnapshot {
    signal: Arc<CatalogSignal>,
    revision: u64,
    checked_at: Instant,
    definitions: Vec<rmcp::model::Tool>,
    has_resources: bool,
    has_prompts: bool,
    instructions: Option<String>,
}

const CATALOG_FALLBACK: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct Interaction {
    host: Arc<dyn pi_rs::ToolHost>,
    cancellation: pi_rs::CancellationToken,
}
struct InteractionGuard(Arc<std::sync::Mutex<Option<Interaction>>>);
impl Drop for InteractionGuard {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(|error| error.into_inner()) = None;
    }
}
impl rmcp::ClientHandler for NativeClient {
    fn get_info(&self) -> rmcp::model::ClientConfig {
        let mut info = rmcp::model::ClientConfig::default()
            .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE);
        info.capabilities.roots = self.workspace_root.as_ref().map(|_| Default::default());
        info.capabilities.elicitation = Some(
            rmcp::model::ElicitationCapability::new()
                .with_form(rmcp::model::FormElicitationCapability::default())
                .with_url(rmcp::model::UrlElicitationCapability::default()),
        );
        info.capabilities.extensions = Some(
            [(
                rmcp::model::TASKS_EXTENSION_ID.to_owned(),
                Default::default(),
            )]
            .into(),
        );
        if apps::shown() {
            info.capabilities
                .extensions
                .get_or_insert_default()
                .insert(apps::EXTENSION_ID.to_owned(), apps::client_settings());
        }
        info
    }

    #[allow(deprecated)]
    async fn list_roots(
        &self,
        _context: rmcp::service::RequestContext<RoleClient>,
    ) -> std::result::Result<rmcp::model::ListRootsResult, rmcp::model::ErrorData> {
        let roots = self
            .workspace_root
            .iter()
            .map(|root| rmcp::model::Root::new(&root.uri).with_name(&root.name))
            .collect();
        Ok(rmcp::model::ListRootsResult::new(roots))
    }

    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.catalog.changed();
    }

    async fn create_elicitation(
        &self,
        request: rmcp::model::ElicitRequestParams,
        context: rmcp::service::RequestContext<RoleClient>,
    ) -> std::result::Result<rmcp::model::ElicitResult, rmcp::model::ErrorData> {
        use rmcp::model::{ElicitRequestParams, ElicitResult, ElicitationAction};
        let interaction = self
            .interaction
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let Some(interaction) = interaction.filter(|interaction| interaction.host.has_ui()) else {
            return Ok(ElicitResult::new(ElicitationAction::Decline));
        };
        let peer_cancellation = async {
            match context.extensions.get::<ServerRequestCancellation>() {
                Some(cancellation) => cancellation.0.cancelled().await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(peer_cancellation);
        let (message, requested_schema) = match request {
            ElicitRequestParams::FormElicitationParams {
                message,
                requested_schema,
                ..
            } => (message, requested_schema),
            ElicitRequestParams::UrlElicitationParams { message, url, .. } => {
                return tokio::select! {
                    biased;
                    _ = interaction.cancellation.cancelled() => Ok(ElicitResult::new(ElicitationAction::Cancel)),
                    _ = context.ct.cancelled() => Ok(ElicitResult::new(ElicitationAction::Cancel)),
                    _ = &mut peer_cancellation => Ok(ElicitResult::new(ElicitationAction::Cancel)),
                    result = elicit_url(&interaction, message, url) => result,
                };
            }
            _ => return Ok(ElicitResult::new(ElicitationAction::Decline)),
        };
        let schema = serde_json::to_value(requested_schema).map_err(|_| {
            rmcp::model::ErrorData::invalid_params("invalid elicitation schema", None)
        })?;
        let validator = jsonschema::validator_for(&schema).map_err(|_| {
            rmcp::model::ErrorData::invalid_params("invalid elicitation schema", None)
        })?;
        let defaults: serde_json::Map<String, Value> = schema["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(name, property)| {
                property
                    .get("default")
                    .map(|value| (name.clone(), value.clone()))
            })
            .collect();
        let mut text = serde_json::to_string_pretty(&defaults).unwrap_or_default();
        let mut title = format!("{message}\nEnter values matching this schema:\n{schema}");
        loop {
            let response = tokio::select! {
                biased;
                _ = interaction.cancellation.cancelled() => return Ok(ElicitResult::new(ElicitationAction::Cancel)),
                _ = context.ct.cancelled() => return Ok(ElicitResult::new(ElicitationAction::Cancel)),
                _ = &mut peer_cancellation => return Ok(ElicitResult::new(ElicitationAction::Cancel)),
                response = interaction.host.ui(pi_rs::UiRequest::Editor {
                    title: title.clone(), initial_value: Some(text.clone()), timeout: None,
                }) => response,
            };
            let Ok(pi_rs::UiResponse::Text(value)) = response else {
                return Ok(ElicitResult::new(ElicitationAction::Cancel));
            };
            text = value;
            match serde_json::from_str::<Value>(&text) {
                Ok(value) => match validator.validate(&value) {
                    Ok(()) => {
                        return Ok(ElicitResult::new(ElicitationAction::Accept).with_content(value));
                    }
                    Err(error) => {
                        title = format!("{message}\nInvalid values: {error}\nSchema: {schema}")
                    }
                },
                Err(error) => title = format!("{message}\nInvalid JSON: {error}\nSchema: {schema}"),
            }
        }
    }
}
async fn elicit_url(
    interaction: &Interaction,
    message: String,
    url: String,
) -> std::result::Result<rmcp::model::ElicitResult, rmcp::model::ErrorData> {
    use rmcp::model::{ElicitResult, ElicitationAction, ErrorData};
    let parsed = reqwest_mcp::Url::parse(&url)
        .map_err(|_| ErrorData::invalid_params("invalid elicitation URL", None))?;
    let loopback = matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if url.len() > 8192
        || !(parsed.scheme() == "https" || (parsed.scheme() == "http" && loopback))
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err(ErrorData::invalid_params(
            "elicitation requires HTTPS or loopback HTTP without embedded credentials",
            None,
        ));
    }
    let url = parsed.to_string();
    let answer = interaction
        .host
        .ui(pi_rs::UiRequest::Confirm {
            title: message.clone(),
            message: format!("Open this page in your browser?\n{url}"),
            timeout: None,
        })
        .await;
    match answer {
        Ok(pi_rs::UiResponse::Confirmed(true)) => {}
        Ok(pi_rs::UiResponse::Confirmed(false)) => {
            return Ok(ElicitResult::new(ElicitationAction::Decline));
        }
        _ => return Ok(ElicitResult::new(ElicitationAction::Cancel)),
    }
    crate::oauth_callback::open_browser(&url)
        .await
        .map_err(|_| ErrorData::internal_error("could not launch browser", None))?;
    let answer = interaction
        .host
        .ui(pi_rs::UiRequest::Confirm {
            title: message,
            message: "Finish the browser step, then confirm completion here.".into(),
            timeout: None,
        })
        .await;
    Ok(ElicitResult::new(match answer {
        Ok(pi_rs::UiResponse::Confirmed(true)) => ElicitationAction::Accept,
        _ => ElicitationAction::Cancel,
    }))
}

#[derive(Serialize, Deserialize)]
struct TaskReference {
    connection: String,
    task_id: String,
}
enum CallResult {
    Data(Value),
    Task(String),
}
#[derive(Clone, PartialEq, Eq)]
struct ConnectionIdentity {
    digest: String,
    oauth_generation: Option<Uuid>,
}

struct Connection {
    identity: RwLock<ConnectionIdentity>,
    service: tokio::sync::Mutex<RunningService<RoleClient, NativeClient>>,
    timeout: Duration,
    name: String,
    config: ServerConfig,
    workspace: PathBuf,
    provider_token: Option<TokenResolver>,
    clients: HttpClients,
    closed: AtomicBool,
    page_outputs: PageOutputs,
}
impl Connection {
    fn tool_namespace(&self) -> String {
        tool_namespace(&self.name)
    }

    fn identity(&self) -> ConnectionIdentity {
        self.identity
            .read()
            .expect("MCP connection identity")
            .clone()
    }

    async fn active_service(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, RunningService<RoleClient, NativeClient>>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(Error::Config("MCP connection is closed".into()));
        }
        let mut service = self.service.lock().await;
        if self.closed.load(Ordering::SeqCst) {
            return Err(Error::Config("MCP connection is closed".into()));
        }
        if service.is_closed() || service.peer().is_transport_closed() {
            if self.config.command.is_some() {
                close_stdio_service(&mut service).await?;
            }
            let replacement = McpExtension::connect_with_http_clients(
                &self.name,
                &self.config,
                &self.workspace,
                self.provider_token.clone(),
                self.clients.clone(),
            )
            .await?;
            if replacement.connection.identity() != self.identity()
                || self.closed.load(Ordering::SeqCst)
            {
                replacement.close().await;
                return Err(Error::Config(
                    "MCP credentials or connection identity changed; reload the configuration"
                        .into(),
                ));
            }
            let mut incoming = replacement.connection.service.lock().await;
            std::mem::swap(&mut *service, &mut *incoming);
            drop(incoming);
        }
        Ok(service)
    }

    async fn rebind_after_upgrade(&self, previous: Uuid, generation: Uuid) -> Result<()> {
        let mut service = self.service.lock().await;
        if self.closed.load(Ordering::SeqCst) || self.identity().oauth_generation != Some(previous)
        {
            return Err(Error::Config(
                "MCP connection changed during reauthorization".into(),
            ));
        }
        let replacement = McpExtension::connect_with_http_clients(
            &self.name,
            &self.config,
            &self.workspace,
            None,
            self.clients.clone(),
        )
        .await?;
        let identity = replacement.connection.identity();
        if self.closed.load(Ordering::SeqCst) || identity.oauth_generation != Some(generation) {
            replacement.close().await;
            return Err(Error::Config(
                "MCP credentials changed during reauthorization".into(),
            ));
        }
        let mut incoming = replacement.connection.service.lock().await;
        std::mem::swap(&mut *service, &mut *incoming);
        *self.identity.write().expect("MCP connection identity") = identity;
        drop(incoming);
        drop(service);
        replacement.close().await;
        Ok(())
    }

    async fn close_transport(&self) {
        let mut service = self.service.lock().await;
        if self.config.command.is_some() {
            if let Err(error) = close_stdio_service(&mut service).await {
                eprintln!("MCP {} subprocess cleanup failed: {error}", self.name);
            }
        } else {
            // The HTTP transport drains its worker and joins its bounded session cleanup.
            let _ = service.close().await;
        }
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.service.get_mut().cancellation_token().cancel();
    }
}

async fn listen_for_tool_changes(service: &RunningService<RoleClient, NativeClient>, stdio: bool) {
    let Some(info) = service.peer_info() else {
        return;
    };
    if info
        .capabilities
        .tools
        .as_ref()
        .is_none_or(|tools| tools.list_changed != Some(true))
    {
        return;
    }
    let signal = service.service().catalog.clone();
    if info.protocol_version < ProtocolVersion::V_2026_07_28 {
        // A legacy HTTP server can advertise notifications but reject its GET stream.
        signal.listening.store(stdio, Ordering::SeqCst);
        return;
    }
    let filter = SubscriptionFilter::builder().tools_list_changed().build();
    let Ok(Ok(mut subscription)) =
        tokio::time::timeout(Duration::from_secs(2), service.listen(filter)).await
    else {
        return;
    };
    if subscription.acknowledged().tools_list_changed != Some(true) {
        return;
    }
    signal.listening.store(true, Ordering::SeqCst);
    tokio::spawn(async move {
        while let Ok(Some(_)) = subscription.next().await {
            signal.changed();
        }
        signal.listening.store(false, Ordering::SeqCst);
        signal.changed();
    });
}

/// Holds an initialized connection until discovery succeeds or startup cleanup finishes.
#[doc(hidden)]
pub struct McpStartupConnection {
    cancel: pi_rs::CancellationToken,
    initializing_http: AtomicBool,
    processes: Children,
    connection: Mutex<Option<Arc<Connection>>>,
}

impl McpStartupConnection {
    pub fn new(cancel: pi_rs::CancellationToken) -> Self {
        Self {
            cancel,
            initializing_http: AtomicBool::new(false),
            processes: Children::default(),
            connection: Mutex::new(None),
        }
    }

    #[doc(hidden)]
    pub fn initializing_http(&self) -> bool {
        self.initializing_http.load(Ordering::Relaxed)
    }

    pub async fn close(&self) {
        let connection = self
            .connection
            .lock()
            .expect("MCP startup connection")
            .take();
        if let Some(connection) = connection {
            connection.close_transport().await;
        }
        // A cancelled handshake may never have installed a RunningService.
        if let Err(error) = self.processes.clone().finish().await {
            eprintln!("MCP startup subprocess cleanup failed: {error}");
        }
    }
}

#[derive(Clone)]
pub struct McpExtension {
    id: String,
    startup_namespace: Option<pi_rs::PendingToolNamespace>,
    tools: Vec<Arc<McpTool>>,
    server_tool_names: Vec<String>,
    deferred: BTreeSet<String>,
    has_codemode: bool,
    demoted_direct_tools: BTreeSet<String>,
    has_deferred: bool,
    pub server_name: String,
    pub description: String,
    connection: Arc<Connection>,
    catalog: Arc<CatalogSnapshot>,
    exposure: Option<String>,
}

/// HTTP transport settings supplied by an embedding host.
#[derive(Clone)]
pub struct HttpOptions {
    pub proxies: Vec<reqwest_mcp::Proxy>,
    pub idle_timeout: Option<Duration>,
}

/// HTTP settings with proxy host names for OAuth DNS validation.
#[derive(Clone)]
pub struct HttpOptionsWithProxyHosts {
    pub http: HttpOptions,
    pub proxy_hosts: Vec<String>,
}

impl std::ops::Deref for HttpOptionsWithProxyHosts {
    type Target = HttpOptions;
    fn deref(&self) -> &HttpOptions {
        &self.http
    }
}

/// Transport role for a host-supplied MCP HTTP client builder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum HttpClientKind {
    /// The MCP server itself, including connections restored after sign-in.
    Resource,
    /// OAuth operations for which the protocol permits checked redirects.
    OAuthWithRedirects,
    /// OAuth operations that must not follow redirects, including token requests.
    OAuthNoRedirect,
}

/// Constructs a fresh builder each time a transport is created or reconnected.
pub type HttpClientFactory =
    Arc<dyn Fn(HttpClientKind) -> reqwest_mcp::ClientBuilder + Send + Sync>;

/// Per-connection HTTP customization for trusted embedding hosts.
///
/// Use the factory for transport defaults such as a user agent or extra root
/// certificates. Do not attach credentials or per-host DNS overrides to these
/// builders. Discovery can contact origins other than the configured server.
/// Supply proxies and their host names in [HttpClients::options], never in
/// the factory. A builder does not expose its proxy host names to the OAuth
/// resolver. With no options, the resolver uses the environment proxy names.
/// MCP applies its redirect, timeout, OAuth resolver and explicit proxy settings
/// after invoking the factory. Without a factory it uses the standard builder.
#[derive(Clone, Default)]
pub struct HttpClients {
    pub options: Option<HttpOptionsWithProxyHosts>,
    pub factory: Option<HttpClientFactory>,
}

impl HttpClients {
    pub(crate) fn from_options(options: Option<&HttpOptionsWithProxyHosts>) -> Self {
        Self {
            options: options.cloned(),
            factory: None,
        }
    }

    pub(crate) fn builder(&self, kind: HttpClientKind) -> reqwest_mcp::ClientBuilder {
        match &self.factory {
            Some(factory) => factory(kind),
            None => reqwest_mcp::Client::builder(),
        }
    }
}

impl McpExtension {
    pub async fn connect(name: &str, config: &ServerConfig, workspace: &Path) -> Result<Self> {
        Self::connect_with_provider_token(name, config, workspace, None).await
    }

    pub async fn connect_with_provider_token(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
    ) -> Result<Self> {
        Self::connect_with_http_options(name, config, workspace, provider_token, None).await
    }

    pub async fn connect_with_http_options(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
        http_options: Option<HttpOptions>,
    ) -> Result<Self> {
        Self::connect_with_proxy_hosts(
            name,
            config,
            workspace,
            provider_token,
            http_options.map(|http| HttpOptionsWithProxyHosts {
                http,
                proxy_hosts: Vec::new(),
            }),
        )
        .await
    }

    pub async fn connect_with_proxy_hosts(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
        http_options: Option<HttpOptionsWithProxyHosts>,
    ) -> Result<Self> {
        Self::connect_with_http_clients(
            name,
            config,
            workspace,
            provider_token,
            HttpClients {
                options: http_options,
                factory: None,
            },
        )
        .await
    }

    /// Connect with host HTTP builders for both the resource and OAuth.
    /// The same factory is retained for reconnects and scope upgrades.
    pub async fn connect_with_http_clients(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
        clients: HttpClients,
    ) -> Result<Self> {
        Self::connect_inner(name, config, workspace, provider_token, clients, None, None).await
    }

    #[doc(hidden)]
    pub async fn connect_with_owned_stdio(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
        http_options: Option<HttpOptionsWithProxyHosts>,
        owned_stdio: Option<&Children>,
    ) -> Result<Self> {
        Self::connect_with_startup_tracking(
            name,
            config,
            workspace,
            provider_token,
            http_options,
            owned_stdio,
            None,
        )
        .await
    }

    #[doc(hidden)]
    pub async fn connect_with_startup_tracking(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
        http_options: Option<HttpOptionsWithProxyHosts>,
        owned_stdio: Option<&Children>,
        startup: Option<Arc<McpStartupConnection>>,
    ) -> Result<Self> {
        Self::connect_inner(
            name,
            config,
            workspace,
            provider_token,
            HttpClients {
                options: http_options,
                factory: None,
            },
            owned_stdio,
            startup,
        )
        .await
    }

    async fn connect_inner(
        name: &str,
        config: &ServerConfig,
        workspace: &Path,
        provider_token: Option<TokenResolver>,
        clients: HttpClients,
        owned_stdio: Option<&Children>,
        startup: Option<Arc<McpStartupConnection>>,
    ) -> Result<Self> {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        {
            return Err(Error::Config(
                "MCP server names use letters, digits, underscore or hyphen".into(),
            ));
        }
        if config
            .exposure
            .iter()
            .chain(config.tool_exposure.values())
            .any(|value| {
                !matches!(
                    value.as_str(),
                    "direct" | "deferred" | "codemode" | "codemode-deferred" | "hidden" | "off"
                )
            })
        {
            return Err(Error::Config(
                "MCP exposure must be direct, deferred, codemode, or hidden".into(),
            ));
        }
        if config.oauth_required() && config.command.is_some() {
            return Err(Error::Config("MCP OAuth requires an HTTP server".into()));
        }
        let provider_token = if let Some(auth) = &config.auth {
            if auth.provider.trim().is_empty() || config.command.is_some() || config.url.is_none() {
                return Err(Error::Config(
                    "MCP auth.provider requires a provider name and HTTP server".into(),
                ));
            }
            if config.oauth_required()
                || config
                    .headers
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("authorization"))
            {
                return Err(Error::Config(
                    "MCP auth.provider cannot be combined with OAuth or an Authorization header"
                        .into(),
                ));
            }
            Some(provider_token.ok_or_else(|| {
                Error::Config("MCP provider authentication is unavailable".into())
            })?)
        } else {
            None
        };
        let timeout = match config.timeout {
            None => Duration::from_secs(60),
            Some(Duration::ZERO) => Duration::from_secs(1),
            Some(timeout) => timeout.clamp(MIN_MCP_TIMEOUT, MAX_MCP_TIMEOUT),
        };
        let protocol = config.protocol(name)?;
        let mut identity = connection_identity(name, config, workspace)?;
        let mut oauth_generation = None;
        let process_owner =
            owned_stdio.or_else(|| startup.as_ref().map(|startup| &startup.processes));
        let service = if let Some(command) = &config.command {
            if config.url.is_some()
                || config
                    .transport
                    .as_deref()
                    .is_some_and(|kind| kind != "stdio")
            {
                return Err(Error::Config(
                    "MCP command requires the stdio transport".into(),
                ));
            }
            let command = expand_home(command);
            let arguments: Vec<_> = config.args.iter().map(|arg| expand_home(arg)).collect();
            for (key, value) in std::env::vars_os().collect::<BTreeMap<_, _>>() {
                identity.update(key.as_encoded_bytes());
                identity.update([0]);
                identity.update(value.as_encoded_bytes());
                identity.update([0]);
            }
            let mut environment = BTreeMap::new();
            for (key, value) in &config.env {
                let value = resolve_value_with_cleanup(value, process_owner).await?;
                identity.update(json!([key, value]).to_string());
                environment.insert(key, value);
            }
            let directory = config
                .cwd
                .as_ref()
                .map(|path| workspace.join(expand_home(&path.to_string_lossy())))
                .unwrap_or_else(|| workspace.into());
            let spawn_command = || {
                let mut process = tokio::process::Command::new(&command);
                process
                    .args(&arguments)
                    .envs(&environment)
                    .current_dir(&directory);
                process.kill_on_drop(true);
                wrap_process(process)
            };
            let native = NativeClient::for_server(name, workspace).await;
            let local = Children::default();
            let owner = process_owner.unwrap_or(&local);
            let stderr = Mutex::new(None);
            let result = start_stdio_service(native, protocol, timeout, || {
                let (transport, tail) = OwnedStdio::spawn(spawn_command(), owner)?;
                // A restarted server replaces the output of the rejected one.
                *stderr.lock().expect("MCP stderr") = Some(tail);
                let process = transport.process.clone();
                Ok((transport, Some(process)))
            })
            .await;
            if result.is_err() && process_owner.is_none() {
                // No startup coordinator will join a failed local handshake.
                local.finish().await?;
            }
            if result.is_err() {
                let tail = stderr.lock().expect("MCP stderr").take();
                if let Some(tail) = tail {
                    let text = tail.finish().await;
                    if !text.is_empty() {
                        crate::mcp_log::record(
                            name.into(),
                            "error".into(),
                            Some("stderr".into()),
                            text.into(),
                        )
                        .await;
                    }
                }
            }
            result?
        } else if let Some(url) = &config.url {
            if config
                .transport
                .as_deref()
                .is_some_and(|kind| !matches!(kind, "http" | "streamable-http"))
            {
                return Err(Error::Config("MCP URL requires streamable HTTP".into()));
            }
            validate_server_url(url)?;
            let mut headers = HashMap::new();
            for (name, value) in &config.headers {
                let name: reqwest_mcp::header::HeaderName = name
                    .parse()
                    .map_err(|_| Error::Config("invalid MCP header name".into()))?;
                let resolved = resolve_value_with_cleanup(value, process_owner).await?;
                identity.update(json!([name.as_str(), resolved]).to_string());
                let value = resolved
                    .parse()
                    .map_err(|_| Error::Config("invalid MCP header value".into()))?;
                headers.insert(name, value);
            }
            let manual_auth = headers.contains_key(&reqwest_mcp::header::AUTHORIZATION);
            let may_authorize = config.oauth_allowed() && !manual_auth && provider_token.is_none();
            let use_oauth = config.oauth_required()
                || (may_authorize && crate::mcp_auth::has_credentials(name, url)?);
            // rmcp can turn a non-success HTTP response into a JSON-RPC error.
            // Keep the actual status so only HTTP 400 can select discovery.
            let status = Arc::new(AtomicU16::new(0));
            let observer = Arc::clone(&status);
            let endpoint = reqwest_mcp::Url::parse(url)
                .map_err(|_| Error::Config("invalid MCP resource URL".into()))?;
            let client = clients
                .builder(HttpClientKind::Resource)
                .observe_post_status(move |status| {
                    observer.store(status.as_u16(), Ordering::Relaxed)
                })
                .observe_initialize_session(endpoint, |id| {
                    crate::mcp_lifecycle::observe_initialize_session(id);
                })
                .redirect(reqwest_mcp::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10));
            let client = if let Some(options) = &clients.options {
                let mut client = client.no_proxy();
                for proxy in &options.proxies {
                    client = client.proxy(proxy.clone());
                }
                if let Some(timeout) = options.idle_timeout {
                    client = client.read_timeout(timeout);
                }
                client
            } else if provider_token.is_some() {
                client.no_proxy()
            } else {
                client
            };
            let client = client
                .build()
                .map_err(|error| Error::Config(error.to_string()))?;
            let mut close_startup = None;
            let initialize = async {
                let close_startup = &mut close_startup;
                let transport_config = StreamableHttpClientTransportConfig::with_uri(url.clone())
                    .custom_headers(headers);
                if use_oauth {
                    if manual_auth {
                        return Err(Error::Config(
                            "MCP OAuth cannot be combined with an Authorization header".into(),
                        ));
                    }
                    let (client, generation) =
                        crate::mcp_auth::client_with_http_clients(name, url, client, &clients)
                            .await?;
                    identity.update(generation.as_bytes());
                    oauth_generation =
                        Some(Uuid::parse_str(&generation).map_err(|_| {
                            Error::Config("invalid MCP credential generation".into())
                        })?);
                    let native = NativeClient {
                        dispatch_closed: client.dispatch_state.clone(),
                        ..NativeClient::for_server(name, workspace).await
                    };
                    start_http_service(
                        native,
                        client,
                        transport_config,
                        protocol,
                        &status,
                        close_startup,
                    )
                    .await
                } else if let Some(resolver) = provider_token.clone() {
                    let client = ProviderClient {
                        client,
                        endpoint: Arc::from(url.as_str()),
                        resolver,
                    };
                    start_http_service(
                        NativeClient::for_server(name, workspace).await,
                        client,
                        transport_config,
                        protocol,
                        &status,
                        close_startup,
                    )
                    .await
                } else {
                    start_http_service(
                        NativeClient::for_server(name, workspace).await,
                        client,
                        transport_config,
                        protocol,
                        &status,
                        close_startup,
                    )
                    .await
                }
                .map_err(|error| {
                    let challenge = error.auth_challenge().filter(|challenge| {
                        challenge
                            .split_ascii_whitespace()
                            .next()
                            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("Bearer"))
                    });
                    if may_authorize
                        && (challenge.is_some() || (use_oauth && error.is_authorization_required()))
                    {
                        Error::AuthorizationRequired {
                            message: format!(
                                "MCP {name} needs OAuth sign-in; run pi mcp login {name}"
                            ),
                            challenge: challenge.map(str::to_owned),
                        }
                    } else if use_oauth {
                        Error::Config(format!("MCP {name} OAuth connection failed"))
                    } else if provider_token.is_some() {
                        Error::Config(format!("MCP {name} provider authentication failed"))
                    } else {
                        Error::Config(format!("MCP {name} initialization failed: {error}"))
                    }
                })
            };
            if let Some(startup) = &startup {
                startup.initializing_http.store(true, Ordering::Relaxed);
            }
            let result = {
                let initialize = tokio::time::timeout(timeout.min(STARTUP_LIMIT), initialize);
                let cancel = async {
                    match &startup {
                        Some(startup) => startup.cancel.cancelled().await,
                        None => std::future::pending().await,
                    }
                };
                let mut initialize = std::pin::pin!(initialize);
                tokio::select! {
                    biased;
                    _ = cancel => None,
                    result = &mut initialize => Some(result),
                }
            };
            // Abort the pending HTTP exchange and wait for the tracked session's
            // DELETE within the transport close budget, even on cancellation.
            if let Some(close) = close_startup {
                close.await;
            }
            if let Some(startup) = &startup {
                startup.initializing_http.store(false, Ordering::Relaxed);
            }
            result
                .ok_or(Error::Cancelled)?
                .map_err(|_| Error::Config(format!("MCP {name} initialization timed out")))??
        } else {
            return Err(Error::Config(format!("MCP {name} needs command or url")));
        };
        let connection = Arc::new(Connection {
            identity: RwLock::new(ConnectionIdentity {
                digest: format!("{:x}", identity.finalize()),
                oauth_generation,
            }),
            service: tokio::sync::Mutex::new(service),
            timeout,
            name: name.into(),
            config: config.clone(),
            workspace: workspace.to_owned(),
            provider_token,
            clients,
            closed: AtomicBool::new(false),
            page_outputs: std::sync::Mutex::new(VecDeque::new()),
        });
        if let Some(startup) = &startup {
            *startup.connection.lock().expect("MCP startup connection") = Some(connection.clone());
            if startup.cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
        }
        listen_for_tool_changes(&*connection.service.lock().await, config.command.is_some()).await;
        let result = Self::discover(connection.clone(), config.exposure.clone()).await;
        if result.is_err() && startup.is_none() {
            connection.close_transport().await;
        }
        result
    }

    /// Reload definitions while keeping the established transport and remote state.
    pub async fn refresh(&self) -> Result<Self> {
        drop(self.connection.active_service().await?);
        Self::discover(self.connection.clone(), self.exposure.clone())
            .await
            .map(|mut server| {
                server.startup_namespace = self.startup_namespace.clone();
                server
            })
    }

    /// Keep a notified catalog between turns and poll when notifications are unavailable.
    /// A failed listing keeps the last successful snapshot eligible for another recheck.
    pub async fn refresh_if_changed(&self) -> Result<Option<Self>> {
        match self.catalog_recheck() {
            Some(recheck) => Ok(recheck.await),
            None => Ok(None),
        }
    }

    /// Prepare a bounded read from the live peer without waiting for a tool or reconnecting.
    #[doc(hidden)]
    pub fn catalog_recheck(
        &self,
    ) -> Option<impl std::future::Future<Output = Option<Self>> + Send + use<>> {
        let service = self.connection.service.try_lock().ok()?;
        if self.is_retired() || service.is_closed() || service.peer().is_transport_closed() {
            return None;
        }
        let signal = service.service().catalog.clone();
        let revision = signal.revision.load(Ordering::SeqCst);
        if Arc::ptr_eq(&signal, &self.catalog.signal) {
            let no_tools = service
                .peer_info()
                .is_some_and(|info| info.capabilities.tools.is_none());
            let unchanged = signal.listening.load(Ordering::SeqCst)
                && revision == self.catalog.revision
                && self.catalog.checked_at.elapsed() < CATALOG_FALLBACK;
            if no_tools || unchanged {
                return None;
            }
        }
        let peer = service.peer().clone();
        drop(service);
        let connection = self.connection.clone();
        let exposure = self.exposure.clone();
        let startup_namespace = self.startup_namespace.clone();
        let timeout = connection.timeout.min(STARTUP_LIMIT);
        Some(async move {
            match Self::list_catalog(
                connection.clone(),
                exposure,
                peer,
                signal,
                revision,
                timeout,
            )
            .await
            {
                Ok(mut refreshed) => {
                    refreshed.startup_namespace = startup_namespace;
                    Some(refreshed)
                }
                Err(_) => {
                    eprintln!(
                        "MCP {}: tool catalog refresh failed. Keeping the previous catalog.",
                        connection.name
                    );
                    None
                }
            }
        })
    }

    /// Check whether a background refresh still describes the current service.
    pub async fn catalog_is_current(&self) -> bool {
        self.matches_live_service(&*self.connection.service.lock().await)
    }

    /// Check a finished recheck against the current service when its lock is available.
    #[doc(hidden)]
    pub fn try_catalog_is_current(&self) -> Option<bool> {
        let service = self.connection.service.try_lock().ok()?;
        Some(self.matches_live_service(&service))
    }

    fn matches_live_service(&self, service: &McpService) -> bool {
        !self.is_retired()
            && !service.is_closed()
            && !service.peer().is_transport_closed()
            && Arc::ptr_eq(&self.catalog.signal, &service.service().catalog)
    }

    /// Rebuild the local declarations from the last catalog without restarting the server.
    pub fn with_exposure(&self, exposure: String) -> Self {
        let mut server = Self::from_catalog(
            self.connection.clone(),
            self.catalog.clone(),
            Some(exposure),
        );
        server.startup_namespace = self.startup_namespace.clone();
        server
    }

    #[doc(hidden)]
    pub fn with_startup_namespace(mut self, namespace: pi_rs::PendingToolNamespace) -> Self {
        self.startup_namespace = Some(namespace);
        self
    }

    #[doc(hidden)]
    pub fn startup_namespace(&self) -> Option<&pi_rs::PendingToolNamespace> {
        self.startup_namespace.as_ref()
    }

    async fn discover(connection: Arc<Connection>, exposure: Option<String>) -> Result<Self> {
        let timeout = connection.timeout;
        let service = connection.service.lock().await;
        let peer = service.peer().clone();
        let signal = service.service().catalog.clone();
        let revision = signal.revision.load(Ordering::SeqCst);
        drop(service);
        Self::list_catalog(connection, exposure, peer, signal, revision, timeout).await
    }

    async fn list_catalog(
        connection: Arc<Connection>,
        exposure: Option<String>,
        peer: Peer<RoleClient>,
        signal: Arc<CatalogSignal>,
        revision: u64,
        timeout: Duration,
    ) -> Result<Self> {
        let name = &connection.name;
        let info = peer.peer_info();
        let definitions = if info
            .as_ref()
            .is_some_and(|info| info.capabilities.tools.is_some())
        {
            let peer = &peer;
            let listing = all_pages("tools/list", |params| async move {
                let result = peer.list_tools(Some(params)).await?;
                Ok((result.tools, result.next_cursor))
            });
            tokio::time::timeout(timeout, listing)
                .await
                .map_err(|_| Error::Config(format!("MCP {name} tool discovery timed out")))?
                .map_err(|error| {
                    Error::Config(format!("MCP {name} tool discovery failed: {error}"))
                })?
        } else {
            Vec::new()
        };
        let catalog = Arc::new(CatalogSnapshot {
            signal,
            // A notification received during discovery leaves this snapshot dirty.
            revision,
            checked_at: Instant::now(),
            definitions,
            has_resources: info
                .as_ref()
                .is_some_and(|info| info.capabilities.resources.is_some()),
            has_prompts: info
                .as_ref()
                .is_some_and(|info| info.capabilities.prompts.is_some()),
            instructions: info.and_then(|info| info.instructions.clone()),
        });
        Ok(Self::from_catalog(connection, catalog, exposure))
    }

    fn from_catalog(
        connection: Arc<Connection>,
        catalog: Arc<CatalogSnapshot>,
        exposure: Option<String>,
    ) -> Self {
        let name = connection.name.clone();
        let mut config = connection.config.clone();
        config.exposure = exposure.clone();
        let server_tool_names = catalog
            .definitions
            .iter()
            .map(|tool| tool.name.to_string())
            .collect();
        let prefix = format!("{}__", connection.tool_namespace());
        let names = mcp_tool_names(&name, &prefix, &catalog.definitions);
        let mut tools = Vec::new();
        let mut deferred = BTreeSet::new();
        let mut has_codemode = false;
        let mut demoted_direct_tools = BTreeSet::new();
        let mut has_deferred = false;
        for definition in &catalog.definitions {
            if !tool_enabled(&config, &definition.name) || !apps::is_for_model(definition) {
                continue;
            }
            let name = &names[definition.name.as_ref()];
            let spec = ToolSpec {
                name: name.published.clone(),
                description: definition
                    .description
                    .as_deref()
                    .map(str::to_owned)
                    .unwrap_or_else(|| definition.name.to_string()),
                parameters: Value::Object((*definition.input_schema).clone()),
            };
            let exposure = tool_exposure(&config, &definition.name);
            let model_declarable = is_mcp_input_schema_declarable(&spec.parameters);
            has_deferred |= exposure == "deferred";
            has_codemode |= matches!(exposure, "codemode" | "codemode-deferred");
            if exposure == "direct" && !model_declarable {
                demoted_direct_tools.insert(definition.name.to_string());
            }
            if model_declarable && matches!(exposure, "deferred" | "codemode" | "codemode-deferred")
            {
                deferred.insert(spec.name.clone());
            }
            tools.push(Arc::new(McpTool {
                connection: connection.clone(),
                remote_name: definition.name.to_string(),
                logical_name: name.logical.clone(),
                legacy_name: name.legacy.clone(),
                exclusions: McpToolExclusions::new(
                    &name.logical,
                    name.legacy.as_deref(),
                    name.shared_exclusion_name.clone(),
                ),
                spec,
                pre_registration_name: None,
                script_output_schema: Some(Arc::new(mcp_script_output_schema(
                    definition.output_schema.as_deref(),
                ))),
                model_declarable,
                resource: false,
                app: apps::shown()
                    .then(|| apps::resource_uri(definition))
                    .flatten(),
            }));
        }
        if catalog.has_resources {
            for (name, policy, description, parameters) in [
                (
                    "list_resources",
                    "list_resources",
                    "List this MCP server's available resources",
                    json!({"type":"object","properties":{},"additionalProperties":false}),
                ),
                (
                    "list_resource_templates",
                    "list_resource_templates",
                    "List parameterized resource URI templates from this MCP server",
                    json!({"type":"object","properties":{},"additionalProperties":false}),
                ),
                (
                    "list_resources_page",
                    "list_resources",
                    "List one page of this MCP server's resources; pass nextCursor as cursor to continue. For saved oversized pages, pass outputId and offset to read chunks",
                    json!({"type":"object","properties":{"cursor":{"type":"string"},"outputId":{"type":"string"},"offset":{"type":"integer","minimum":0}},"additionalProperties":false}),
                ),
                (
                    "list_resource_templates_page",
                    "list_resource_templates",
                    "List one page of this MCP server's resource templates; pass nextCursor as cursor to continue. For saved oversized pages, pass outputId and offset to read chunks",
                    json!({"type":"object","properties":{"cursor":{"type":"string"},"outputId":{"type":"string"},"offset":{"type":"integer","minimum":0}},"additionalProperties":false}),
                ),
                (
                    "read_resource",
                    "read_resource",
                    READ_RESOURCE_DESCRIPTION,
                    json!({"type":"object","properties":{"uri":{"type":"string"}},"required":["uri"],"additionalProperties":false}),
                ),
            ] {
                if !tool_enabled(&config, policy) {
                    continue;
                }
                let McpToolName {
                    logical,
                    published,
                    legacy,
                    shared_exclusion_name,
                } = mcp_auxiliary_tool_name(&connection.name, &prefix, name, "_resource", &tools);
                if is_deferred(&config, policy) {
                    has_deferred |= tool_exposure(&config, policy) == "deferred";
                    has_codemode |= matches!(
                        tool_exposure(&config, policy),
                        "codemode" | "codemode-deferred"
                    );
                    deferred.insert(published.clone());
                }
                tools.push(Arc::new(McpTool {
                    connection: connection.clone(),
                    remote_name: name.into(),
                    exclusions: McpToolExclusions::new(
                        &logical,
                        legacy.as_deref(),
                        shared_exclusion_name,
                    ),
                    logical_name: logical,
                    legacy_name: legacy,
                    spec: ToolSpec {
                        name: published,
                        description: description.into(),
                        parameters,
                    },
                    pre_registration_name: None,
                    script_output_schema: None,
                    model_declarable: true,
                    resource: true,
                    app: None,
                }));
            }
        }
        if catalog.has_prompts {
            for (name, description, parameters) in [
                (
                    "list_prompts",
                    "List prompts provided by this MCP server",
                    json!({"type":"object","properties":{},"additionalProperties":false}),
                ),
                (
                    "get_prompt",
                    "Expand a named MCP prompt with string arguments",
                    json!({"type":"object","properties":{"name":{"type":"string"},"arguments":{"type":"object","additionalProperties":{"type":"string"}}},"required":["name"],"additionalProperties":false}),
                ),
            ] {
                if !tool_enabled(&config, name) {
                    continue;
                }
                let McpToolName {
                    logical,
                    published,
                    legacy,
                    shared_exclusion_name,
                } = mcp_auxiliary_tool_name(&connection.name, &prefix, name, "_prompt", &tools);
                if is_deferred(&config, name) {
                    has_deferred |= tool_exposure(&config, name) == "deferred";
                    has_codemode |= matches!(
                        tool_exposure(&config, name),
                        "codemode" | "codemode-deferred"
                    );
                    deferred.insert(published.clone());
                }
                tools.push(Arc::new(McpTool {
                    connection: connection.clone(),
                    remote_name: name.into(),
                    exclusions: McpToolExclusions::new(
                        &logical,
                        legacy.as_deref(),
                        shared_exclusion_name,
                    ),
                    logical_name: logical,
                    legacy_name: legacy,
                    spec: ToolSpec {
                        name: published,
                        description: description.into(),
                        parameters,
                    },
                    pre_registration_name: None,
                    script_output_schema: None,
                    model_declarable: true,
                    resource: true,
                    app: None,
                }));
            }
        }
        let description = server_summary::summarize(
            config.description.as_deref(),
            catalog.instructions.as_deref(),
        )
        .to_owned();
        Self {
            id: format!("mcp-{}", normalize(&name)),
            startup_namespace: None,
            tools,
            server_tool_names,
            deferred,
            has_codemode: has_codemode || !demoted_direct_tools.is_empty(),
            demoted_direct_tools,
            has_deferred,
            server_name: name,
            description,
            connection,
            catalog,
            exposure,
        }
    }

    /// Original server tool names from this discovery snapshot, including hidden tools.
    pub fn remote_tool_names(&self) -> &[String] {
        &self.server_tool_names
    }

    pub fn remote_tool_exposure(&self, name: &str) -> &str {
        tool_exposure_with_default(&self.connection.config, name, self.exposure.as_deref())
    }

    /// Whether the running HTTP connection uses saved MCP OAuth credentials.
    pub fn uses_oauth(&self) -> bool {
        self.oauth_generation().is_some()
    }

    /// The saved OAuth login generation bound to this connection.
    pub fn oauth_generation(&self) -> Option<Uuid> {
        self.connection.identity().oauth_generation
    }

    /// Registered tool names and their original members for model result projection.
    #[doc(hidden)]
    pub fn model_content_tools(&self) -> impl Iterator<Item = (&str, &str, bool)> + '_ {
        self.tools.iter().map(|tool| {
            (
                tool.spec.name.as_str(),
                tool.remote_name.as_str(),
                tool.resource && tool.remote_name == "read_resource",
            )
        })
    }

    /// Only overlength names have a unique unshortened selection key.
    /// A shorter logical name can belong to another server or an extension.
    #[doc(hidden)]
    pub fn tool_selection_aliases(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.tools
            .iter()
            .filter(|tool| tool.logical_name.len() > MAX_MCP_TOOL_NAME_LENGTH)
            .map(|tool| (tool.spec.name.as_str(), tool.logical_name.as_str()))
    }

    /// Current and historical `--exclude-tools` aliases for each owner.
    #[doc(hidden)]
    pub fn tool_exclusion_aliases(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.tools.iter().flat_map(|tool| {
            let published = tool.spec.name.as_str();
            tool.exclusions
                .aliases
                .iter()
                .map(String::as_str)
                .filter(move |&alias| alias != published)
                .map(move |alias| (published, alias))
        })
    }

    /// Names for all MCP search documents, using the published name for unshortened tools.
    #[doc(hidden)]
    pub fn tool_search_original_names(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.tools.iter().map(|tool| {
            let published = tool.spec.name.as_str();
            (
                published,
                tool.unshortened_search_name().unwrap_or(published),
            )
        })
    }

    /// Whether the server advertised the resources capability at discovery.
    pub fn offers_resources(&self) -> bool {
        self.catalog.has_resources
    }

    pub fn has_deferred(&self) -> bool {
        self.has_deferred
    }
    pub fn has_codemode(&self) -> bool {
        self.has_codemode
    }
    /// Remote tool names configured for direct exposure that require Codemode.
    pub fn demoted_direct_tools(&self) -> &BTreeSet<String> {
        &self.demoted_direct_tools
    }
    pub fn deferred_tools(&self) -> Vec<ToolSpec> {
        self.tools
            .iter()
            .map(|tool| tool.spec())
            .filter(|tool| self.deferred.contains(&tool.name))
            .collect()
    }
    /// Whether two catalog snapshots use the same transport.
    pub fn shares_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.connection, &other.connection)
    }

    /// Immediately prevent further requests to an obsolete catalog connection.
    pub fn retire(&self) -> bool {
        let was_closed = self.connection.closed.swap(true, Ordering::SeqCst);
        self.connection
            .page_outputs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        !was_closed
    }

    pub fn is_retired(&self) -> bool {
        self.connection.closed.load(Ordering::SeqCst)
    }

    pub async fn close(&self) {
        self.retire();
        self.connection.close_transport().await;
    }

    #[doc(hidden)]
    pub async fn close_unpublished(&self) {
        self.close().await;
    }
    pub fn tool_count(&self) -> usize {
        self.tools.len()
    }
}
#[async_trait::async_trait]
impl Extension for McpExtension {
    fn id(&self) -> &str {
        &self.id
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        self.tools
            .iter()
            .cloned()
            .map(|tool| -> Arc<dyn Tool> { tool })
            .collect()
    }
    async fn shutdown(&self) -> pi_rs::ExtensionResult<()> {
        self.close().await;
        Ok(())
    }
    fn context(
        &self,
        request: &mut pi_rs::ContextRequest<'_>,
        _: Option<&pi_rs::ExtensionState>,
    ) -> pi_rs::ExtensionResult<pi_rs::ContextChange> {
        if !self.description.is_empty()
            && request.append_system_content(&format!(
                "\n\nMCP server {}: {}",
                self.server_name, self.description
            ))
        {
            return Ok(pi_rs::ContextChange::Changed);
        }
        Ok(pi_rs::ContextChange::Unchanged)
    }
}
#[derive(Clone)]
struct McpTool {
    connection: Arc<Connection>,
    remote_name: String,
    logical_name: String,
    legacy_name: Option<String>,
    exclusions: McpToolExclusions,
    spec: ToolSpec,
    pre_registration_name: Option<String>,
    script_output_schema: Option<Arc<Value>>,
    model_declarable: bool,
    resource: bool,
    /// The page that shows the tool's results, where pages are shown.
    app: Option<String>,
}
enum PreparedPage {
    Inline(Value),
    Saved {
        file: tempfile::NamedTempFile,
        bytes: usize,
        cursor: Option<String>,
    },
}

type PageOutputs = std::sync::Mutex<VecDeque<(Uuid, String, tempfile::NamedTempFile)>>;

async fn run_page_preparation<F>(
    cancellation: &pi_rs::CancellationToken,
    work: F,
) -> Result<PreparedPage>
where
    F: FnOnce(pi_rs::CancellationToken) -> Result<PreparedPage> + Send + 'static,
{
    let worker_cancel = cancellation.child_token();
    let _cancel_on_drop = worker_cancel.clone().drop_guard();
    let task = tokio::task::spawn_blocking(move || work(worker_cancel));
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        result = task => result.map_err(|e| Error::Config(format!("MCP page preparation failed: {e}")))?,
    }
}

// Serde may pass an entire large string to Write at once. Split those writes
// so a dropped or cancelled invocation stops serialization cooperatively.
struct CancellableWriter<W> {
    inner: W,
    cancellation: pi_rs::CancellationToken,
}
impl<W: Write> Write for CancellableWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.cancellation.is_cancelled() {
            return Err(std::io::Error::other("MCP page preparation cancelled"));
        }
        self.inner.write(&bytes[..bytes.len().min(64 * 1024)])
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn publish_page_output(
    outputs: &PageOutputs,
    closed: &AtomicBool,
    cancellation: &pi_rs::CancellationToken,
    id: Uuid,
    kind: String,
    file: tempfile::NamedTempFile,
) -> Result<()> {
    let mut outputs = outputs.lock().unwrap_or_else(|e| e.into_inner());
    if cancellation.is_cancelled() {
        return Err(Error::Cancelled);
    }
    if closed.load(Ordering::SeqCst) {
        return Err(Error::Config("MCP connection is closed".into()));
    }
    if outputs.len() >= 8 {
        outputs.pop_front();
    }
    outputs.push_back((id, kind, file));
    // Cancellation can arrive from another thread while this lock is held.
    if cancellation.is_cancelled() {
        outputs.pop_back();
        return Err(Error::Cancelled);
    }
    Ok(())
}

fn mcp_script_output_schema(structured_content: Option<&serde_json::Map<String, Value>>) -> Value {
    let mut structured_content = structured_content
        .cloned()
        .map_or_else(|| json!({}), Value::Object);
    relocate_mcp_output_refs(&mut structured_content);
    json!({
        "type": "object",
        "properties": {
            "content": {
                "type": "array",
                "items": {
                    "title": "McpContent",
                    "type": "object",
                    "properties": {
                        "type": {"enum": ["text", "image", "audio", "resource_link", "resource"]},
                        "text": {"type": "string"},
                        "data": {"type": "string"},
                        "mimeType": {"type": "string"}
                    },
                    "required": ["type"],
                    "additionalProperties": true
                }
            },
            "structuredContent": structured_content,
            "isError": {"type": "boolean"}
        },
        "required": ["content"],
        "additionalProperties": true
    })
}

fn relocate_mcp_output_refs(schema: &mut Value) {
    match schema {
        Value::Array(items) => items.iter_mut().for_each(relocate_mcp_output_refs),
        Value::Object(fields) => {
            for (key, value) in fields {
                match key.as_str() {
                    "$ref" => {
                        if let Some(fragment) = value.as_str().and_then(|r| r.strip_prefix('#')) {
                            let prefix = "#/properties/structuredContent";
                            if fragment.is_empty() || fragment.starts_with('/') {
                                *value = Value::String(format!("{prefix}{fragment}"));
                            } else if let Some(rest) = fragment
                                .strip_prefix("%2F")
                                .or_else(|| fragment.strip_prefix("%2f"))
                            {
                                *value = Value::String(format!("{prefix}/{rest}"));
                            }
                        }
                    }
                    "const" | "enum" | "default" | "examples" => {}
                    "properties" | "patternProperties" | "dependentSchemas" | "dependencies"
                    | "$defs" | "definitions"
                        if value.is_object() =>
                    {
                        value
                            .as_object_mut()
                            .unwrap()
                            .values_mut()
                            .for_each(relocate_mcp_output_refs);
                    }
                    _ => relocate_mcp_output_refs(value),
                }
            }
        }
        _ => {}
    }
}

fn resource_read_outcome(mut data: Value) -> Outcome {
    if let Some(fields) = data.as_object_mut() {
        fields.shift_remove("piRsLinkSource");
        fields.shift_remove("piRsResourceReader");
    }
    Outcome::Structured {
        data,
        attachments: vec![],
    }
}

fn mcp_tool_outcome(mut data: Value, server: &str, member: &str) -> Outcome {
    if let Some(fields) = data.as_object_mut() {
        fields.shift_remove("_meta");
        // The public tool name may describe a different server on replay.
        // Only the local connection can supply the origin used for link hints.
        fields.shift_remove("piRsLinkSource");
        fields.shift_remove("piRsResourceReader");
        if fields
            .get("content")
            .and_then(Value::as_array)
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "resource_link"))
        {
            fields.insert("piRsLinkSource".to_owned(), json!([server, member]));
        }
    }
    mcp_projection_outcome(data, "piRsLinkSource")
}

fn mcp_projection_outcome(data: Value, field: &str) -> Outcome {
    if data.get(field).is_some() {
        Outcome::StructuredWithDetails {
            data,
            attachments: vec![],
            details: json!({"piRsMcpProjection": field}),
        }
    } else {
        Outcome::Structured {
            data,
            attachments: vec![],
        }
    }
}

enum CallError {
    /// The request may have taken effect: no response to it was received.
    Other(String),
    /// The request ended with a JSON-RPC error, so its outcome is known.
    Rejected(String),
    TransientHttp(String),
    Scope(Option<String>),
}

impl From<Error> for CallError {
    fn from(error: Error) -> Self {
        Self::Other(error.to_string())
    }
}

impl From<serde_json::Error> for CallError {
    fn from(error: serde_json::Error) -> Self {
        Error::from(error).into()
    }
}

fn transient_http_status(error: &StreamableHttpError<reqwest_mcp::Error>) -> Option<u16> {
    let status = match error {
        StreamableHttpError::HttpStatus(error) => Some(error.status),
        StreamableHttpError::Client(error) => error.status().map(|status| status.as_u16()),
        // rmcp 3.9 only preserves typed status metadata for 429 and 5xx.
        StreamableHttpError::UnexpectedServerResponse(detail)
            if detail.starts_with("HTTP 408 Request Timeout: ") =>
        {
            Some(408)
        }
        _ => None,
    };
    status.filter(|status| matches!(status, 408 | 429 | 500 | 502..=599))
}

fn transient_http_initialization(error: &ClientInitializeError) -> bool {
    let transport = match error {
        ClientInitializeError::TransportError { error, .. } => error,
        ClientInitializeError::LegacyFallbackFailed { fallback, .. } => {
            return transient_http_initialization(fallback);
        }
        _ => return false,
    };
    let mut cause = Some(transport.error.as_ref() as &dyn std::error::Error);
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<StreamableHttpError<reqwest_mcp::Error>>() {
            return transient_http_status(error).is_some()
                || matches!(error, StreamableHttpError::Client(error) if error.is_connect() || error.is_timeout() || error.is_request());
        }
        cause = error.source();
    }
    false
}

type McpService = RunningService<RoleClient, NativeClient>;

async fn close_stdio_service(service: &mut McpService) -> std::io::Result<()> {
    // The transport bounds its graceful shutdown before killing and reaping.
    let _ = service.close().await;
    // Keep a process handle even if the task panicked or a previous close
    // future was dropped after taking rmcp's join handle.
    if let Some(process) = &service.service().stdio_process {
        process.terminate().await?;
    }
    Ok(())
}

async fn discover_once<T: Transport<RoleClient> + 'static>(
    native: NativeClient,
    transport: T,
    after_initialize: bool,
) -> std::result::Result<McpService, ClientInitializeError> {
    let rejection = Arc::new(Mutex::new(None));
    let transport = DiscoveryTransport::new(transport, after_initialize, rejection.clone());
    native
        .serve_with_lifecycle(transport, Protocol::Stateless.lifecycle())
        .await
        .map_err(|error| {
            rejection
                .lock()
                .expect("MCP discovery error")
                .take()
                .map_or(error, ClientInitializeError::JsonRpcError)
        })
}

async fn start_stdio_service<T: Transport<RoleClient> + 'static>(
    native: NativeClient,
    protocol: Protocol,
    timeout: Duration,
    spawn: impl Fn() -> Result<(T, Option<Process>)>,
) -> Result<McpService> {
    let name = native.server_name.clone().unwrap_or_default();
    let failure = |error| Error::Config(format!("MCP {name} initialization failed: {error}"));
    let timed_out = || Error::Config(format!("MCP {name} initialization timed out"));
    let timeout = timeout.min(STARTUP_LIMIT);
    let transport = |native: &NativeClient, transport| {
        let logging = crate::mcp_log::LoggingTransport::new(transport, native.server_name.clone());
        native.progress_transport(ResourceCompatibility(logging))
    };
    let (first, child) = spawn()?;
    let mut native = native;
    native.stdio_process = child.clone();
    let first = transport(&native, first);
    if protocol == Protocol::Stateless {
        return tokio::time::timeout(timeout, discover_once(native, first, false))
            .await
            .map_err(|_| timed_out())?
            .map_err(failure);
    }
    let returned = Arc::new(Mutex::new(None));
    let observation = Arc::new(Mutex::new(InitializeObservation::default()));
    let first = InitializeTransport::new(first, returned.clone(), observation.clone());
    let result = tokio::time::timeout(
        timeout,
        native
            .clone()
            .serve_with_lifecycle(first, protocol.lifecycle()),
    )
    .await
    .map_err(|_| timed_out())?;
    let initial_error = match result {
        Ok(service) => return Ok(service),
        Err(error) => error,
    };
    let rejection = Rejection::classify(
        &initial_error,
        &observation.lock().expect("MCP initialize response"),
        None,
    );
    let Some(rejection) = rejection else {
        return Err(failure(initial_error));
    };
    let mut first = returned
        .lock()
        .expect("MCP startup transport")
        .take()
        .expect("failed MCP startup returned transport");
    let returned = Arc::new(Mutex::new(None));
    // Keep the failed discovery transport available for cleanup before respawn.
    let wrapped = InitializeTransport::new(first, returned.clone(), Arc::new(Mutex::default()));
    let result = tokio::time::timeout(timeout, discover_once(native.clone(), wrapped, true)).await;
    let error = match result {
        Ok(Ok(service)) => return Ok(service),
        Ok(Err(error)) => error,
        Err(_) => {
            return Err(match rejection {
                Rejection::Unknown => failure(initial_error),
                Rejection::Stateless => timed_out(),
            });
        }
    };
    if protocol == Protocol::Auto || !rejection.allows_stdio_restart(&error) {
        return Err(failure(rejection.discovery_error(initial_error, error)));
    }
    first = returned
        .lock()
        .expect("MCP startup transport")
        .take()
        .expect("failed MCP discovery returned transport");
    // Close stdin before respawning. OwnedStdio bounds the grace period
    // and terminates the process group or job before returning.
    let _ = first.close().await;
    if let Some(child) = child {
        // Retry termination and reaping if the transport close failed.
        child.terminate().await?;
    }
    drop(first);
    let (next, child) = spawn()?;
    native.stdio_process = child;
    let next = transport(&native, next);
    match tokio::time::timeout(timeout, discover_once(native, next, false)).await {
        Ok(Ok(service)) => Ok(service),
        _ => Err(failure(initial_error)),
    }
}

async fn start_http_service<C: StreamableHttpClient + Sync>(
    native: NativeClient,
    client: C,
    config: StreamableHttpClientTransportConfig,
    protocol: Protocol,
    status: &AtomicU16,
    close_startup: &mut Option<HttpStartupClose>,
) -> std::result::Result<McpService, ClientInitializeError> {
    let transport = || http_transport(&native, client.clone(), config.clone());
    for delay in [Some(250), Some(1000), None] {
        status.store(0, Ordering::Relaxed);
        let result = if protocol == Protocol::Stateless {
            discover_once(native.clone(), transport(), false).await
        } else {
            let observation = Arc::new(Mutex::new(InitializeObservation::default()));
            let (tracked, close) =
                HttpStartupClient::track(client.clone(), config.clone(), observation.clone());
            *close_startup = Some(close);
            let first = InitializeTransport::new(
                http_transport(&native, tracked.clone(), config.clone()),
                Arc::new(Mutex::default()),
                observation.clone(),
            );
            match native
                .clone()
                .serve_with_lifecycle(first, protocol.lifecycle())
                .await
            {
                Ok(service) => {
                    tracked.hand_off();
                    *close_startup = None;
                    Ok(service)
                }
                Err(error) => {
                    close_startup.as_mut().expect("HTTP startup cleanup").await;
                    *close_startup = None;
                    let status = status.load(Ordering::Relaxed);
                    let rejection = Rejection::classify(
                        &error,
                        &observation.lock().expect("MCP initialize response"),
                        (status != 0).then_some(status),
                    );
                    if let Some(rejection) = rejection {
                        // The legacy HTTP worker waits for notifications/initialized.
                        // Start a worker with no session, reusing the same HTTP client.
                        discover_once(native.clone(), transport(), true)
                            .await
                            .map_err(|failure| rejection.discovery_error(error, failure))
                    } else {
                        Err(error)
                    }
                }
            }
        };
        match (result, delay) {
            (Err(error), Some(delay)) if transient_http_initialization(&error) => {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            (result, _) => return result,
        }
    }
    unreachable!("last initialization attempt has no retry")
}

fn http_transport<C: StreamableHttpClient>(
    native: &NativeClient,
    client: C,
    config: StreamableHttpClientTransportConfig,
) -> impl Transport<RoleClient, Error = StreamableHttpError<C::Error>> + use<C> {
    let transport = crate::mcp_log::LoggingTransport::new(
        HttpTransport::new(client, config),
        native.server_name.clone(),
    );
    native.progress_transport(ResourceCompatibility(transport))
}

// rmcp reports a response lost to HTTP session recovery as a server error.
// The request may have run, so it must not be mistaken for a rejection.
fn response_lost(error: &ErrorData) -> bool {
    error.code == rmcp::model::ErrorCode::INTERNAL_ERROR
        && error.message == "streamable HTTP session was re-initialized before the response arrived"
}

fn call_error(error: ServiceError) -> CallError {
    if let ServiceError::McpError(response) = &error
        && !response_lost(response)
    {
        return CallError::Rejected(error.to_string());
    }
    if let ServiceError::TransportSend(transport) = &error {
        let mut cause = Some(transport.error.as_ref() as &dyn std::error::Error);
        while let Some(error) = cause {
            if let Some(scope) = error.downcast_ref::<InsufficientScopeError>() {
                return CallError::Scope(scope.get_required_scope().map(str::to_owned));
            }
            if let Some(status) = error
                .downcast_ref::<StreamableHttpError<reqwest_mcp::Error>>()
                .and_then(transient_http_status)
            {
                return CallError::TransientHttp(format!("MCP request returned HTTP {status}"));
            }
            cause = error.source();
        }
    }
    Error::Config(error.to_string()).into()
}

fn scope_tokens(required: &str) -> Option<Vec<String>> {
    if required.len() > 2048 {
        return None;
    }
    let scopes: Vec<_> = required
        .split(' ')
        .filter(|scope| !scope.is_empty())
        .collect();
    if scopes.is_empty()
        || scopes.len() > 32
        || scopes.iter().any(|scope| {
            !scope
                .bytes()
                .all(|byte| matches!(byte, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
        })
    {
        return None;
    }
    Some(scopes.into_iter().map(str::to_owned).collect())
}

impl McpTool {
    /// What the model reads of a completed call, and what a page gets.
    fn completed(&self, data: Value) -> Outcome {
        let (server, tool) = (&self.connection.name, &self.remote_name);
        let Some(uri) = &self.app else {
            return mcp_tool_outcome(data, server, tool);
        };
        let meta = data.get("_meta").cloned();
        apps::named(
            mcp_tool_outcome(data, server, tool),
            server,
            tool,
            uri,
            meta,
        )
    }

    fn unshortened_search_name(&self) -> Option<&str> {
        let name = self
            .exclusions
            .shared
            .as_deref()
            .unwrap_or(&self.logical_name);
        (name != self.spec.name).then_some(name)
    }

    async fn invoke_call(
        &self,
        arguments: Value,
        context: ToolContext,
        host: Option<Arc<dyn pi_rs::ToolHost>>,
    ) -> Outcome {
        let page_tool = self.resource
            && matches!(
                self.remote_name.as_str(),
                "list_resources_page" | "list_resource_templates_page"
            );
        if page_tool && arguments.get("outputId").is_some() {
            if context.cancellation.is_cancelled() || self.connection.closed.load(Ordering::SeqCst)
            {
                return Outcome::Failed("MCP page retrieval cancelled or connection closed".into());
            }
            return match self.read_page_output(&arguments) {
                Ok(data) => Outcome::Structured {
                    data,
                    attachments: vec![],
                },
                Err(error) => Outcome::Failed(error.to_string()),
            };
        }
        if page_tool && let Err(error) = resource_page_params(&arguments) {
            return Outcome::Failed(error.to_string());
        }
        let attempt = || async {
            let dispatch_cancel = context.cancellation.child_token();
            let (progress, updates) = mcp_progress::channel(self.connection.timeout);
            // Keep the idle deadline independent of a slow or unavailable UI.
            let report = async {
                if let Some(host) = host.as_ref().filter(|host| host.supports_progress()) {
                    mcp_progress::report(
                        host.as_ref(),
                        &self.connection.name,
                        &self.remote_name,
                        updates.clone(),
                    )
                    .await;
                }
                std::future::pending::<()>().await;
            };
            tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => {
                    Err(CallError::Other("MCP request cancelled after dispatch".into()))
                }
                _ = async {
                    mcp_progress::wait_for_idle(updates.clone()).await;
                    dispatch_cancel.cancel();
                } => {
                    Err(CallError::Other("MCP request timed out after dispatch".into()))
                }
                _ = report => unreachable!("tool progress reporter is pending until the request ends"),
                result = self.call_once(&arguments, &context, host.as_ref(), &dispatch_cancel, progress) => result,
            }
        };
        let mut may_retry_read = self.resource
            && matches!(
                self.remote_name.as_str(),
                "list_resources"
                    | "list_resource_templates"
                    | "list_resources_page"
                    | "list_resource_templates_page"
                    | "read_resource"
            );
        let mut may_upgrade_scope = true;
        let result = loop {
            match attempt().await {
                Err(CallError::TransientHttp(_)) if may_retry_read => {
                    may_retry_read = false;
                    tokio::select! {
                        biased;
                        _ = context.cancellation.cancelled() => {
                            return Outcome::Failed("MCP resource retry cancelled".into());
                        }
                        _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                    }
                }
                Err(CallError::Scope(required)) if may_upgrade_scope => {
                    may_upgrade_scope = false;
                    let Some(scopes) = required.as_deref().and_then(scope_tokens) else {
                        return Outcome::Failed("MCP server requires additional OAuth scopes but did not supply a valid scope list".into());
                    };
                    let authorized = tokio::select! {
                        _ = context.cancellation.cancelled() => Err(Error::Cancelled),
                        result = self.authorize_scopes(&scopes, host.as_deref()) => result,
                    };
                    if let Err(error) = authorized {
                        return Outcome::Failed(error.to_string());
                    }
                    // The 403 rejected dispatch. Keep the original operation ID.
                }
                result => break result,
            }
        };
        match result {
            Ok(CallResult::Data(data)) if !self.resource => self.completed(data),
            Ok(CallResult::Data(data)) if data["isError"] == true => {
                Outcome::Failed(data.to_string())
            }
            Ok(CallResult::Data(data)) => {
                let data = if page_tool {
                    match self.save_large_page(data, &context.cancellation).await {
                        Ok(data) => data,
                        Err(error) => return Outcome::Failed(error.to_string()),
                    }
                } else if self.remote_name == "read_resource" {
                    return resource_read_outcome(data);
                } else {
                    data
                };
                Outcome::Structured {
                    data,
                    attachments: vec![],
                }
            }
            Ok(CallResult::Task(reference)) => Outcome::Pending { reference },
            Err(CallError::Scope(_)) => Outcome::Failed(
                "MCP server still requires additional OAuth scopes after reauthorization".into(),
            ),
            Err(CallError::Rejected(error)) => Outcome::Failed(error),
            Err(CallError::Other(error) | CallError::TransientHttp(error)) => {
                Outcome::Unknown(error)
            }
        }
    }

    // Preparation can serialize and write arbitrarily large pages. Run it off
    // the async runtime and publish only after cancellation and close checks.
    async fn save_large_page(
        &self,
        data: Value,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<Value> {
        let prepared = run_page_preparation(cancellation, move |worker_cancel| {
            let mut writer = CancellableWriter {
                inner: Vec::new(),
                cancellation: worker_cancel.clone(),
            };
            if let Err(error) = serde_json::to_writer(&mut writer, &data) {
                return if worker_cancel.is_cancelled() {
                    Err(Error::Cancelled)
                } else {
                    Err(error.into())
                };
            }
            let text = writer.inner;
            if worker_cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if text.len() <= 512 * 1024 {
                return Ok(PreparedPage::Inline(data));
            }
            let mut file = tempfile::NamedTempFile::new()
                .map_err(|e| Error::Config(format!("cannot save MCP page: {e}")))?;
            for chunk in text.chunks(64 * 1024) {
                if worker_cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                file.write_all(chunk)
                    .map_err(|e| Error::Config(format!("cannot save MCP page: {e}")))?;
            }
            if worker_cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let cursor = data
                .get("nextCursor")
                .and_then(Value::as_str)
                .filter(|c| c.len() <= 16 * 1024)
                .map(str::to_owned);
            Ok(PreparedPage::Saved {
                file,
                bytes: text.len(),
                cursor,
            })
        })
        .await?;
        match prepared {
            PreparedPage::Inline(data) => {
                if cancellation.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if self.connection.closed.load(Ordering::SeqCst) {
                    return Err(Error::Config("MCP connection is closed".into()));
                }
                Ok(data)
            }
            PreparedPage::Saved {
                file,
                bytes,
                cursor,
            } => {
                let id = Uuid::new_v4();
                publish_page_output(
                    &self.connection.page_outputs,
                    &self.connection.closed,
                    cancellation,
                    id,
                    self.remote_name.clone(),
                    file,
                )?;
                let mut result = json!({"server": self.connection.name, "outputId": id.to_string(),
                    "outputBytes": bytes, "readTool": self.spec.name,
                    "message": "Full page saved; call this tool with outputId and byte offset to retrieve JSON chunks."});
                if let Some(cursor) = cursor {
                    result["nextCursor"] = json!(cursor);
                }
                Ok(result)
            }
        }
    }

    fn read_page_output(&self, arguments: &Value) -> Result<Value> {
        if arguments.get("cursor").is_some() {
            return Err(Error::Config(
                "cursor cannot be combined with outputId".into(),
            ));
        }
        let id = arguments
            .get("outputId")
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or_else(|| Error::Config("invalid outputId".into()))?;
        let offset = match arguments.get("offset") {
            None => 0,
            Some(value) => value
                .as_u64()
                .ok_or_else(|| Error::Config("offset must be a non-negative integer".into()))?,
        };
        let mut outputs = self
            .connection
            .page_outputs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (_, _, file) = outputs
            .iter_mut()
            .find(|(key, kind, _)| *key == id && *kind == self.remote_name)
            .ok_or_else(|| Error::Config("MCP page output expired or unknown".into()))?;
        let size = file
            .as_file()
            .metadata()
            .map_err(|e| Error::Config(e.to_string()))?
            .len();
        if offset > size {
            return Err(Error::Config("offset exceeds page output".into()));
        }
        let file = file.as_file_mut();
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| Error::Config(e.to_string()))?;
        let mut bytes = vec![0; (size - offset).min(16 * 1024) as usize];
        file.read_exact(&mut bytes)
            .map_err(|e| Error::Config(e.to_string()))?;
        let valid = match std::str::from_utf8(&bytes) {
            Ok(_) => bytes.len(),
            Err(e) if e.error_len().is_none() => e.valid_up_to(),
            Err(_) => return Err(Error::Config("offset is not a UTF-8 boundary".into())),
        };
        let chunk = std::str::from_utf8(&bytes[..valid]).expect("valid UTF-8");
        let next = offset + valid as u64;
        let mut result = json!({"outputId": id.to_string(), "offset": offset, "text": chunk});
        if next < size {
            result["nextOffset"] = json!(next);
        }
        Ok(result)
    }

    async fn authorize_scopes(
        &self,
        scopes: &[String],
        host: Option<&dyn pi_rs::ToolHost>,
    ) -> Result<()> {
        let connection = &self.connection;
        let Some(previous) = connection.identity().oauth_generation else {
            return Err(Error::Config(
                "MCP server requires additional scopes for its configured credentials".into(),
            ));
        };
        let url = connection
            .config
            .url
            .as_deref()
            .expect("OAuth requires HTTP");
        let scope_text = scopes.join(" ");
        let host = host.filter(|host| host.has_ui()).ok_or_else(|| {
            Error::Config(format!(
                "MCP {} requires OAuth scopes {scope_text}; sign in with these scopes",
                connection.name
            ))
        })?;
        let confirmation = host.ui(pi_rs::UiRequest::Confirm {
            title: format!("MCP permissions for {}", connection.name),
            message: format!("Allow additional OAuth scopes: {scope_text}? The browser will open to authorize them."),
            timeout: Some(120_000),
        }).await.map_err(|_| Error::Config("MCP scope confirmation failed".into()))?;
        if confirmation != pi_rs::UiResponse::Confirmed(true) {
            return Err(Error::Config("MCP scope upgrade declined".into()));
        }
        let generation = crate::mcp_auth::upgrade(
            &connection.name,
            url,
            previous,
            scopes,
            &connection.clients,
            |_| {},
        )
        .await?;
        connection.rebind_after_upgrade(previous, generation).await
    }

    async fn call_once(
        &self,
        arguments: &Value,
        context: &ToolContext,
        host: Option<&Arc<dyn pi_rs::ToolHost>>,
        dispatch_cancel: &pi_rs::CancellationToken,
        progress: mcp_progress::UpdatesSender,
    ) -> std::result::Result<CallResult, CallError> {
        if self.resource {
            return self.invoke_resource(arguments).await.map(CallResult::Data);
        }
        let params = serde_json::from_value(
            json!({"name":self.remote_name,"arguments":arguments,"_meta":{"operationId":context.operation_id.to_string()}}),
        )?;
        let service = self.connection.active_service().await?;
        let _progress = service.service().progress.register(
            context.operation_id,
            self.connection.timeout,
            progress,
        );
        let interaction = service.service().interaction.clone();
        *interaction
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = host.map(|host| Interaction {
            host: host.clone(),
            cancellation: context.cancellation.clone(),
        });
        let _interaction = InteractionGuard(interaction);
        service
            .service()
            .dispatch_closed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .cancellation = Some(dispatch_cancel.clone());
        let mut abandoned = AbandonedCall {
            closed: service.service().dispatch_closed.clone(),
            service: Some(service.cancellation_token()),
        };
        let result = service.call_tool_once(params).await;
        service
            .service()
            .dispatch_closed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .cancellation = None;
        abandoned.service = None;
        let result = result.map_err(call_error)?;
        match result {
            CallToolResponse::Complete(result) => {
                Ok(CallResult::Data(serde_json::to_value(result)?))
            }
            CallToolResponse::Task(task) => {
                Ok(CallResult::Task(serde_json::to_string(&TaskReference {
                    connection: self.connection.identity().digest,
                    task_id: task.task.task_id,
                })?))
            }
            _ => Err(Error::Config("MCP tool requires additional client input".into()).into()),
        }
    }
    async fn invoke_resource(&self, arguments: &Value) -> std::result::Result<Value, CallError> {
        let service = self.connection.active_service().await?;
        let service = &*service;
        match self.remote_name.as_str() {
            "list_resources" => {
                let resources = all_pages("resources/list", |params| async move {
                    let result = service.list_resources(Some(params)).await?;
                    Ok((result.resources, result.next_cursor))
                })
                .await
                .map_err(call_error)?;
                Ok(json!({"resources": visible_resource_listing(serde_json::to_value(resources)?)}))
            }
            "list_resource_templates" => {
                let templates = templates_or_empty(
                    all_pages("resources/templates/list", |params| async move {
                        let result = service.list_resource_templates(Some(params)).await?;
                        Ok((result.resource_templates, result.next_cursor))
                    })
                    .await,
                )?;
                Ok(
                    json!({"resourceTemplates": visible_resource_listing(serde_json::to_value(templates)?)}),
                )
            }
            "list_resources_page" => {
                let result = service
                    .list_resources(Some(resource_page_params(arguments)?))
                    .await
                    .map_err(call_error)?;
                Ok(resource_page(
                    &self.connection.name,
                    "resources",
                    serde_json::to_value(result.resources)?,
                    result.next_cursor,
                ))
            }
            "list_resource_templates_page" => {
                let result = templates_or_empty(
                    service
                        .list_resource_templates(Some(resource_page_params(arguments)?))
                        .await,
                )?;
                Ok(resource_page(
                    &self.connection.name,
                    "resourceTemplates",
                    serde_json::to_value(result.resource_templates)?,
                    result.next_cursor,
                ))
            }
            "list_prompts" => {
                let prompts = all_pages("prompts/list", |params| async move {
                    let result = service.list_prompts(Some(params)).await?;
                    Ok((result.prompts, result.next_cursor))
                })
                .await
                .map_err(call_error)?;
                Ok(json!({"prompts":prompts}))
            }
            "get_prompt" => {
                let prompt = service
                    .get_prompt(serde_json::from_value(arguments.clone())?)
                    .await
                    .map_err(call_error)?;
                Ok(serde_json::to_value(prompt)?)
            }
            "read_resource" => {
                let result = service
                    .read_resource_once(serde_json::from_value(json!({"uri":arguments["uri"]}))?)
                    .await
                    .map_err(call_error)?;
                match result {
                    rmcp::model::ReadResourceResponse::Complete(result) => {
                        Ok(serde_json::to_value(result)?)
                    }
                    _ => Err(
                        Error::Config("MCP resource requires additional client input".into())
                            .into(),
                    ),
                }
            }
            _ => Err(Error::Config("unknown MCP resource operation".into()).into()),
        }
    }
}

const MAX_LIST_PAGES: usize = 1_000;

async fn all_pages<T, F>(
    method: &str,
    mut list: impl FnMut(PaginatedRequestParams) -> F,
) -> std::result::Result<Vec<T>, ServiceError>
where
    F: std::future::Future<Output = std::result::Result<(Vec<T>, Option<String>), ServiceError>>,
{
    let invalid = |message| ServiceError::McpError(ErrorData::invalid_request(message, None));
    let mut items = Vec::new();
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    for _ in 0..MAX_LIST_PAGES {
        let mut params = PaginatedRequestParams::default();
        params.cursor = cursor;
        let (page, next) = list(params).await?;
        items.extend(page);
        let Some(next) = nonempty_cursor(next) else {
            return Ok(items);
        };
        if !seen.insert(next.clone()) {
            // Cursors are opaque server-provided data and can contain secrets.
            return Err(invalid(format!("MCP {method} returned a duplicate cursor")));
        }
        cursor = Some(next);
    }
    Err(invalid(format!(
        "MCP {method} exceeded {MAX_LIST_PAGES} pages"
    )))
}

fn nonempty_cursor(cursor: Option<String>) -> Option<String> {
    cursor.filter(|value| !value.is_empty())
}

// Servers can provide resources without implementing resource templates.
fn templates_or_empty<T: Default>(
    result: std::result::Result<T, ServiceError>,
) -> std::result::Result<T, CallError> {
    match result {
        Err(ServiceError::McpError(error))
            if error.code == rmcp::model::ErrorCode::METHOD_NOT_FOUND =>
        {
            Ok(T::default())
        }
        other => other.map_err(call_error),
    }
}

fn resource_page_params(arguments: &Value) -> Result<rmcp::model::PaginatedRequestParams> {
    let cursor = match arguments.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => Some(value.clone()),
        Some(_) => return Err(Error::Config("cursor must be a string".into())),
    };
    let mut params = rmcp::model::PaginatedRequestParams::default();
    params.cursor = cursor;
    Ok(params)
}

fn resource_page(server: &str, key: &str, items: Value, cursor: Option<String>) -> Value {
    let items: Vec<_> = visible_resource_listing(items)
        .into_iter()
        .map(|mut item| {
            item["server"] = json!(server);
            item
        })
        .collect();
    let mut result = json!({"server": server});
    result[key] = json!(items);
    if let Some(cursor) = nonempty_cursor(cursor) {
        result["nextCursor"] = json!(cursor);
    }
    result
}

/// Match Pi's MCP App listing filter, including its MIME-profile prefix matching.
fn visible_resource_listing(value: Value) -> Vec<Value> {
    static APP_PROFILE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r#"(?i);\s*profile\s*=\s*"?mcp-app"?"#).expect("MCP App MIME profile")
    });
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let mut entry = entry.as_object()?.clone();
            let uri = entry
                .get("uri")
                .or_else(|| entry.get("uriTemplate"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let mime = entry.get("mimeType").and_then(Value::as_str).unwrap_or("");
            if uri.starts_with("ui://") || APP_PROFILE.is_match(mime) {
                return None;
            }
            entry.remove("_meta");
            entry.remove("icons");
            Some(Value::Object(entry))
        })
        .collect()
}
fn connection_identity(name: &str, config: &ServerConfig, workspace: &Path) -> Result<Sha256> {
    let workspace = workspace.canonicalize()?;
    let mut identity = Sha256::new();
    identity.update(json!({"name":name,"command":config.command,"args":config.args,"url":config.url,"cwd":config.cwd,"workspace":workspace}).to_string());
    if let Some(version) = &config.protocol_version {
        identity.update(version.as_bytes());
    } else if let Some(protocol) = &config.protocol {
        identity.update(json!(["protocol", protocol]).to_string());
    }
    if let Some(auth) = &config.auth {
        identity.update(json!(["provider", auth.provider]).to_string());
    }
    Ok(identity)
}

/// Returns the effective configured exposure for a remote tool name.
pub fn tool_exposure<'a>(config: &'a ServerConfig, name: &str) -> &'a str {
    tool_exposure_with_default(config, name, config.exposure.as_deref())
}

fn tool_exposure_with_default<'a>(
    config: &'a ServerConfig,
    name: &str,
    default: Option<&'a str>,
) -> &'a str {
    config
        .tool_exposure
        .get(name)
        .or_else(|| {
            config
                .tool_exposure
                .iter()
                .find(|(pattern, _)| {
                    pattern.contains('*')
                        && regex::Regex::new(&format!(
                            "^{}$",
                            regex::escape(pattern).replace("\\*", ".*")
                        ))
                        .is_ok_and(|matcher| matcher.is_match(name))
                })
                .map(|(_, value)| value)
        })
        .map(String::as_str)
        .or(default)
        .unwrap_or("codemode")
}
fn tool_enabled(config: &ServerConfig, name: &str) -> bool {
    !matches!(tool_exposure(config, name), "hidden" | "off")
}
fn is_deferred(config: &ServerConfig, name: &str) -> bool {
    matches!(
        tool_exposure(config, name),
        "deferred" | "codemode" | "codemode-deferred"
    )
}

#[async_trait::async_trait]
impl Tool for McpTool {
    fn can_poll(&self) -> bool {
        !self.resource
    }
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }
    fn script_output_schema(&self) -> Option<Arc<Value>> {
        self.script_output_schema.clone()
    }

    fn script_tool_namespace(&self) -> Option<String> {
        Some(self.connection.tool_namespace())
    }

    fn script_pre_registration_name(&self) -> Option<&str> {
        self.pre_registration_name.as_deref()
    }
    fn script_tool_original_name(&self) -> Option<String> {
        self.unshortened_search_name().map(str::to_owned)
    }

    fn is_model_declarable(&self) -> bool {
        self.model_declarable
    }
    fn is_mcp_tool(&self) -> bool {
        !self.resource
    }
    fn is_mcp_resource_reader(&self) -> bool {
        self.resource && self.remote_name == "read_resource"
    }
    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        self.invoke_call(arguments, context, None).await
    }
    async fn invoke_with_host(
        &self,
        arguments: Value,
        context: ToolContext,
        _state: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn pi_rs::ToolHost>,
    ) -> Outcome {
        self.invoke_call(arguments, context, Some(host)).await
    }
    async fn poll(&self, reference: &str, context: ToolContext) -> Option<Outcome> {
        let task: TaskReference = serde_json::from_str(reference).ok()?;
        loop {
            let params = serde_json::from_value(json!({"taskId":task.task_id})).ok()?;
            let response = match self.connection.active_service().await {
                Ok(service) => {
                    if task.connection != self.connection.identity().digest {
                        return None;
                    }
                    service.get_task(params).await
                }
                Err(_) => {
                    return Some(Outcome::Pending {
                        reference: reference.into(),
                    });
                }
            };
            let Ok(response) = response else {
                return Some(Outcome::Pending {
                    reference: reference.into(),
                });
            };
            match response.task.payload {
                rmcp::model::TaskPayload::Completed { result } => {
                    return Some(self.completed(Value::Object(result)));
                }
                rmcp::model::TaskPayload::Failed { error } => {
                    return Some(Outcome::Failed(Value::Object(error).to_string()));
                }
                rmcp::model::TaskPayload::Cancelled => {
                    return Some(Outcome::Failed("Remote MCP task was cancelled".into()));
                }
                rmcp::model::TaskPayload::Working => {}
                _ => {
                    return Some(Outcome::Pending {
                        reference: reference.into(),
                    });
                }
            }
            let interval = Duration::from_millis(
                response
                    .task
                    .task
                    .poll_interval_ms
                    .unwrap_or(1000)
                    .clamp(100, 10_000),
            );
            tokio::select! {
                _ = context.cancellation.cancelled() => return Some(Outcome::Pending { reference: reference.into() }),
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }
}
struct OwnedStdio {
    pipe: AsyncRwTransport<RoleClient, StdioOutput, tokio::process::ChildStdin>,
    stdout: StdioOutput,
    process: Process,
}

// Share the read half with the raw shutdown drain. The transport reads it
// during normal operation and only the drain reads it after closing stdin.
#[derive(Clone)]
struct StdioOutput(Arc<Mutex<tokio::process::ChildStdout>>);

impl tokio::io::AsyncRead for StdioOutput {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut stdout = self.0.lock().expect("MCP stdout");
        tokio::io::AsyncRead::poll_read(std::pin::Pin::new(&mut *stdout), cx, buf)
    }
}

/// End of a server's stderr, kept to explain a failed connection. Inheriting
/// stderr would mix server logs into the worker's own error output.
struct StderrTail {
    bytes: Arc<Mutex<VecDeque<u8>>>,
    reader: tokio::task::JoinHandle<()>,
}

impl StderrTail {
    /// Characters kept from a failed server, as in Pi.
    const CHARS: usize = 2_000;

    fn read(mut stderr: impl tokio::io::AsyncRead + Unpin + Send + 'static) -> Self {
        use tokio::io::AsyncReadExt;
        let bytes = Arc::new(Mutex::new(VecDeque::new()));
        let tail = Arc::clone(&bytes);
        // Dropping the handle detaches the task, so a connected server can
        // keep logging without filling the pipe.
        let reader = tokio::spawn(async move {
            let mut chunk = [0; 4096];
            while let Ok(count @ 1..) = stderr.read(&mut chunk).await {
                let mut tail = tail.lock().expect("MCP stderr");
                tail.extend(&chunk[..count]);
                // A UTF-8 character takes at most four bytes.
                let excess = tail.len().saturating_sub(Self::CHARS * 4);
                tail.drain(..excess);
            }
        });
        Self { bytes, reader }
    }

    /// Return the collected text. A descendant can hold the pipe open, so the
    /// wait for remaining output is bounded.
    async fn finish(self) -> String {
        let _ = tokio::time::timeout(Duration::from_millis(250), self.reader).await;
        let bytes: Vec<u8> = self
            .bytes
            .lock()
            .expect("MCP stderr")
            .iter()
            .copied()
            .collect();
        let text = String::from_utf8_lossy(&bytes);
        let text = text.trim();
        let skip = text.chars().count().saturating_sub(Self::CHARS);
        text.chars().skip(skip).collect()
    }
}

impl OwnedStdio {
    fn spawn(
        mut command: process_wrap::tokio::CommandWrap,
        owner: &Children,
    ) -> Result<(Self, StderrTail)> {
        use std::process::Stdio;
        command
            .command_mut()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (process, (stdout, stdin, stderr)) = owner.spawn(command, |child| {
            (
                child.stdout().take().expect("piped MCP stdout"),
                child.stdin().take().expect("piped MCP stdin"),
                child.stderr().take().expect("piped MCP stderr"),
            )
        })?;
        let stdout = StdioOutput(Arc::new(Mutex::new(stdout)));
        let transport = Self {
            pipe: AsyncRwTransport::new(stdout.clone(), stdin),
            stdout,
            process,
        };
        Ok((transport, StderrTail::read(stderr)))
    }
}

impl Transport<RoleClient> for OwnedStdio {
    type Error = std::io::Error;

    fn send(
        &mut self,
        message: rmcp::service::TxJsonRpcMessage<RoleClient>,
    ) -> impl std::future::Future<Output = std::io::Result<()>> + Send + 'static {
        self.pipe.send(message)
    }

    async fn receive(&mut self) -> Option<rmcp::service::RxJsonRpcMessage<RoleClient>> {
        self.pipe.receive().await
    }

    async fn close(&mut self) -> std::io::Result<()> {
        // A blocked write can hold rmcp's stdin lock after its response drain.
        if !matches!(
            tokio::time::timeout(Duration::from_secs(1), self.pipe.close()).await,
            Ok(Ok(()))
        ) {
            return self.process.terminate().await;
        }

        // A server can write before exiting on EOF. Read without decoding,
        // and let process cleanup win even if a descendant holds stdout open.
        let close = self.process.close_stdio();
        tokio::pin!(close);
        let mut sink = tokio::io::sink();
        tokio::select! {
            biased;
            result = &mut close => result,
            _ = tokio::io::copy(&mut self.stdout, &mut sink) => close.await,
        }
    }
}

impl Drop for OwnedStdio {
    fn drop(&mut self) {
        self.process.signal_on_drop();
    }
}

fn wrap_process(process: tokio::process::Command) -> process_wrap::tokio::CommandWrap {
    let mut wrapped = process_wrap::tokio::CommandWrap::from(process);
    #[cfg(unix)]
    wrapped.wrap(process_wrap::tokio::ProcessGroup::leader());
    #[cfg(windows)]
    wrapped.wrap(process_wrap::tokio::JobObject);
    wrapped.wrap(process_wrap::tokio::KillOnDrop);
    wrapped
}

#[doc(hidden)]
pub fn tool_namespace(server: &str) -> String {
    format!("mcp__{}", normalize(server))
}

fn normalize(name: &str) -> String {
    // Pi replaces each UTF-16 code unit outside [A-Za-z0-9_] with an underscore.
    name.encode_utf16()
        .map(|unit| {
            char::from_u32(u32::from(unit))
                .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
                .unwrap_or('_')
        })
        .collect()
}

fn legacy_normalize(name: &str) -> String {
    name.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

const MAX_MCP_TOOL_NAME_LENGTH: usize = 64;
const MCP_TOOL_HASH_LENGTH: usize = 8;

#[derive(Clone, Default, PartialEq, Eq)]
struct McpToolExclusions {
    aliases: BTreeSet<String>,
    // Search uses the normalized spelling without a disambiguating hash.
    shared: Option<String>,
}

impl McpToolExclusions {
    fn new(logical: &str, legacy: Option<&str>, shared: Option<String>) -> Self {
        let overlength = (logical.len() > MAX_MCP_TOOL_NAME_LENGTH).then_some(logical);
        let aliases = [overlength, legacy, shared.as_deref()]
            .into_iter()
            .flatten()
            .map(str::to_owned)
            .collect();
        Self { aliases, shared }
    }
}

impl McpToolNameOwners {
    /// Resolve an exact published name, including aliases and removed members.
    #[doc(hidden)]
    pub fn model_content_owner(&self, name: &str) -> Option<(&str, &str, bool)> {
        let owner = self.reserved.get(name)?;
        Some((
            &owner.server,
            &owner.remote_name,
            owner.auxiliary && owner.remote_name == "read_resource",
        ))
    }

    fn assign(&mut self, owner: McpToolOwner, name: String) {
        self.names.insert(owner.clone(), name.clone());
        self.reserved.insert(name, owner);
    }

    /// Reserve literal names before assigning aliases within an unpublished batch.
    /// The first server wins when two owners have the same literal name.
    #[doc(hidden)]
    pub fn reserve_startup_short_names<'a>(
        &mut self,
        servers: impl IntoIterator<Item = &'a McpExtension>,
        occupied: impl Fn(&str) -> bool,
    ) {
        for server in servers {
            let prefix = server.connection.tool_namespace();
            for tool in &server.tools {
                let literal = format!("{prefix}__{}", normalize(&tool.remote_name));
                if tool.spec.name == literal
                    && !occupied(&literal)
                    && !self.reserved.contains_key(&literal)
                {
                    let owner = McpToolOwner::new(&server.server_name, tool);
                    if !self.names.contains_key(&owner) {
                        self.assign(owner, literal);
                    }
                }
            }
        }
    }
}

struct McpToolName {
    logical: String,
    published: String,
    // Previous published spelling, when it differs from the unshortened name.
    legacy: Option<String>,
    shared_exclusion_name: Option<String>,
}

fn logical_mcp_tool_name(prefix: &str, raw: &str, normalized: &str, count: usize) -> String {
    let mut name = format!("{prefix}{normalized}");
    if count > 1 {
        let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
        name.push('_');
        name.push_str(&hash[..MCP_TOOL_HASH_LENGTH]);
    }
    name
}

fn mcp_tool_names<'a>(
    server: &str,
    prefix: &str,
    definitions: &'a [rmcp::model::Tool],
) -> BTreeMap<&'a str, McpToolName> {
    let mut counts = BTreeMap::<String, usize>::new();
    let mut legacy_counts = BTreeMap::<String, usize>::new();
    for definition in definitions {
        *counts.entry(normalize(&definition.name)).or_default() += 1;
        *legacy_counts
            .entry(legacy_normalize(&definition.name))
            .or_default() += 1;
    }
    let legacy_prefix = format!("mcp__{}__", legacy_normalize(server));
    let mut names: BTreeMap<_, _> = definitions
        .iter()
        .map(|definition| {
            let raw: &str = definition.name.as_ref();
            let normalized = normalize(raw);
            let count = counts[&normalized];
            let logical = logical_mcp_tool_name(prefix, raw, &normalized, count);
            // The collision suffix distinguishes owners for selection. An
            // exclusion of the shared name must still match every owner.
            let shared_exclusion_name = (count > 1 && logical.len() > MAX_MCP_TOOL_NAME_LENGTH)
                .then(|| format!("{prefix}{normalized}"));
            let legacy_normalized = legacy_normalize(raw);
            let legacy = logical_mcp_tool_name(
                &legacy_prefix,
                raw,
                &legacy_normalized,
                legacy_counts[&legacy_normalized],
            );
            (
                raw,
                McpToolName {
                    published: logical.clone(),
                    legacy: (legacy != logical).then_some(legacy),
                    shared_exclusion_name,
                    logical,
                },
            )
        })
        .collect();
    // Give literal short names priority over generated aliases, independently
    // of discovery order. Even a hash suffix can be part of another raw name.
    let literal = |raw: &str, name: &str| {
        name.len() <= MAX_MCP_TOOL_NAME_LENGTH && counts[&normalize(raw)] == 1
    };
    let mut used: BTreeSet<_> = names
        .iter()
        .filter(|(raw, name)| literal(raw, &name.published))
        .map(|(_, name)| name.published.clone())
        .collect();
    // Reserve every usable legacy alias before any long name is shortened.
    // Otherwise a new tool could acquire a name that existing scripts call.
    let mut needs_alias = Vec::new();
    for (&raw, name) in &mut names {
        let published = &mut name.published;
        if !literal(raw, published)
            && (published.len() > MAX_MCP_TOOL_NAME_LENGTH || !used.insert(published.clone()))
        {
            needs_alias.push((raw, published));
        }
    }
    // A short alias may already be taken by a literal spelling. Resolve
    // those clashes before allocating names for overlong tools.
    needs_alias.sort_by_key(|(_, name)| name.len() > MAX_MCP_TOOL_NAME_LENGTH);
    for (raw, name) in needs_alias {
        *name = shortened_mcp_tool_name(server, raw, |candidate| used.contains(candidate));
        used.insert(name.clone());
    }
    names
}

fn available_auxiliary_name(
    prefix: &str,
    member: &str,
    suffix: &str,
    is_taken: impl Fn(&str) -> bool,
) -> String {
    let mut name = format!("{prefix}{member}");
    while is_taken(&name) {
        name.push_str(suffix);
    }
    name
}

fn mcp_auxiliary_tool_name(
    server: &str,
    prefix: &str,
    tool: &str,
    suffix: &str,
    tools: &[Arc<McpTool>],
) -> McpToolName {
    // Resolve the logical collision the same way as before names were shortened.
    let logical = available_auxiliary_name(prefix, tool, suffix, |name| {
        tools.iter().any(|tool| tool.logical_name == name)
    });
    let legacy_prefix = format!("mcp__{}__", legacy_normalize(server));
    let legacy = available_auxiliary_name(&legacy_prefix, tool, suffix, |name| {
        tools
            .iter()
            .any(|tool| tool.legacy_name.as_deref().unwrap_or(&tool.logical_name) == name)
    });
    let is_taken = |name: &str| tools.iter().any(|tool| tool.spec.name == name);
    let mut member = tool.to_owned();
    let published = loop {
        let name = format!("{prefix}{member}");
        if name.len() > MAX_MCP_TOOL_NAME_LENGTH {
            break shortened_mcp_tool_name(server, &member, is_taken);
        }
        if !is_taken(&name) {
            break name;
        }
        member.push_str(suffix);
    };
    McpToolName {
        legacy: (legacy != logical).then_some(legacy),
        shared_exclusion_name: None,
        logical,
        published,
    }
}

/// Published names remain reserved during this runtime, including after withdrawal.
#[derive(Clone, Default)]
pub struct McpToolNameOwners {
    names: BTreeMap<McpToolOwner, String>,
    reserved: BTreeMap<String, McpToolOwner>,
    exclusions: BTreeMap<McpToolOwner, McpToolExclusions>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct McpToolOwner {
    server: String,
    remote_name: String,
    // A server can offer a real tool named just like a resource or prompt helper.
    auxiliary: bool,
}

impl McpToolOwner {
    fn new(server: &str, tool: &McpTool) -> Self {
        Self {
            server: server.to_owned(),
            remote_name: tool.remote_name.clone(),
            auxiliary: tool.resource,
        }
    }
}

impl McpToolNameOwners {
    /// Keep each remote tool's published name when a later catalog adds a literal collision.
    pub fn resolve(&self, server: Arc<McpExtension>) -> Arc<McpExtension> {
        self.resolve_with_occupied(server, |_| false)
    }

    /// Resolve against both the published MCP names and other registered tools.
    #[doc(hidden)]
    pub fn resolve_with_occupied(
        &self,
        mut server: Arc<McpExtension>,
        occupied: impl Fn(&str) -> bool,
    ) -> Arc<McpExtension> {
        let mut changes = Vec::new();
        let mut restore = Vec::new();
        let mut used = None;
        for (index, tool) in server.tools.iter().enumerate() {
            let owner = McpToolOwner::new(&server.server_name, tool);
            // Rediscovery may change aliases even if the published name is stable.
            if let Some(previous) = self.exclusions.get(&owner)
                && (!previous.aliases.is_subset(&tool.exclusions.aliases)
                    || (previous.shared.is_some() && tool.exclusions.shared.is_none()))
            {
                restore.push((index, previous));
            }
            let name = if let Some(previous) = self.names.get(&owner).filter(|name| !occupied(name))
            {
                if previous == &tool.spec.name {
                    continue;
                }
                previous.clone()
            } else if self.reserved.contains_key(&tool.spec.name) || occupied(&tool.spec.name) {
                let used = used.get_or_insert_with(|| {
                    let prefix = format!("{}__", server.connection.tool_namespace());
                    let mut names: BTreeSet<_> =
                        mcp_tool_names(&server.server_name, &prefix, &server.catalog.definitions)
                            .into_values()
                            .map(|name| name.published)
                            .collect();
                    names.extend(server.tools.iter().map(|tool| tool.spec.name.clone()));
                    names
                });
                let name =
                    shortened_mcp_tool_name(&server.server_name, &tool.remote_name, |candidate| {
                        self.reserved.contains_key(candidate)
                            || used.contains(candidate)
                            || occupied(candidate)
                    });
                used.insert(name.clone());
                name
            } else {
                continue;
            };
            changes.push((index, name));
        }
        if !changes.is_empty() || !restore.is_empty() {
            let extension = Arc::make_mut(&mut server);
            for (index, previous) in restore {
                let tool = Arc::make_mut(&mut extension.tools[index]);
                tool.exclusions
                    .aliases
                    .extend(previous.aliases.iter().cloned());
                if tool.exclusions.shared.is_none() {
                    tool.exclusions.shared.clone_from(&previous.shared);
                }
            }
            // Check deferred membership against the old names before assigning any new names.
            let mut deferred = Vec::new();
            for (index, name) in changes {
                let tool = Arc::make_mut(&mut extension.tools[index]);
                if extension.deferred.remove(&tool.spec.name) {
                    deferred.push(name.clone());
                }
                let declared_name = std::mem::replace(&mut tool.spec.name, name);
                tool.pre_registration_name.get_or_insert(declared_name);
            }
            extension.deferred.extend(deferred);
        }
        server
    }

    /// Record names only after the registry accepts the complete update.
    pub fn remember(&mut self, server: &McpExtension) {
        for tool in &server.tools {
            let owner = McpToolOwner::new(&server.server_name, tool);
            if !tool.exclusions.aliases.is_empty() || tool.exclusions.shared.is_some() {
                let history = self.exclusions.entry(owner.clone()).or_default();
                history
                    .aliases
                    .extend(tool.exclusions.aliases.iter().cloned());
                if tool.exclusions.shared.is_some() {
                    history.shared.clone_from(&tool.exclusions.shared);
                }
            }
            self.assign(owner, tool.spec.name.clone());
        }
    }
}

fn shortened_mcp_tool_name(server: &str, tool: &str, is_taken: impl Fn(&str) -> bool) -> String {
    let mut stem = normalize(&format!("mcp__{server}__{tool}"));
    stem.truncate(MAX_MCP_TOOL_NAME_LENGTH - MCP_TOOL_HASH_LENGTH - 1);
    let hash = Sha256::new()
        .chain_update(server)
        .chain_update(b"\0")
        .chain_update(tool);
    let mut attempt = 0_u64;
    loop {
        let digest = if attempt == 0 {
            hash.clone().finalize()
        } else {
            hash.clone()
                .chain_update(b"\0")
                .chain_update(attempt.to_be_bytes())
                .finalize()
        };
        let digest = format!("{digest:x}");
        let name = format!("{stem}_{}", &digest[..MCP_TOOL_HASH_LENGTH]);
        if !is_taken(&name) {
            return name;
        }
        attempt += 1;
    }
}

#[doc(hidden)]
pub const READ_RESOURCE_DESCRIPTION: &str = "Read a resource URI from this MCP server";

const MIN_MCP_TIMEOUT: Duration = Duration::from_millis(1);
const MAX_MCP_TIMEOUT: Duration = Duration::from_secs(3600);

fn deserialize_server_timeout<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Duration>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<f64>::deserialize(deserializer)?
        .map(|seconds| {
            if !seconds.is_finite() || seconds < 0.0 {
                return Err(serde::de::Error::custom(
                    "MCP timeout must be a finite, non-negative number of seconds",
                ));
            }
            let seconds = if seconds == 0.0 {
                0.0
            } else {
                seconds.clamp(MIN_MCP_TIMEOUT.as_secs_f64(), MAX_MCP_TIMEOUT.as_secs_f64())
            };
            Ok(Duration::from_secs_f64(seconds))
        })
        .transpose()
}

fn expand_home(value: &str) -> String {
    value
        .strip_prefix("~/")
        .and_then(|path| {
            std::env::var_os("HOME")
                .or_else(|| std::env::var_os("USERPROFILE"))
                .map(|home| {
                    PathBuf::from(home)
                        .join(path)
                        .to_string_lossy()
                        .into_owned()
                })
        })
        .unwrap_or_else(|| value.into())
}
pub async fn resolve_value(value: &str) -> Result<String> {
    resolve_value_with_cleanup(value, None).await
}

#[doc(hidden)]
pub fn credential_command(value: &str) -> Option<&str> {
    value.strip_prefix('!')
}

#[doc(hidden)]
pub async fn resolve_value_with_cleanup(value: &str, cleanup: Option<&Children>) -> Result<String> {
    if let Some(command) = credential_command(value) {
        let mut process = if cfg!(windows) {
            let mut command = tokio::process::Command::new("cmd");
            command.arg("/C");
            command
        } else {
            let mut command = tokio::process::Command::new("sh");
            command.arg("-c");
            command
        };
        use tokio::io::AsyncReadExt;
        process
            .arg(command)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());
        let local = Children::default();
        let owner = cleanup.unwrap_or(&local);
        let (process, stdout) = owner.spawn(wrap_process(process), |child| {
            child.stdout().take().expect("piped credential output")
        })?;
        let operation = async {
            let limit = 64 * 1024;
            let mut output = Vec::new();
            stdout.take(limit + 1).read_to_end(&mut output).await?;
            if output.len() as u64 > limit {
                return Err(Error::Config(
                    "credential command output exceeds limit".into(),
                ));
            }
            if !process.wait().await?.success() {
                return Err(Error::Config("credential command failed".into()));
            }
            String::from_utf8(output)
                .map(|value| value.trim().into())
                .map_err(|_| Error::Config("credential command returned non-UTF-8".into()))
        };
        let result = tokio::time::timeout(Duration::from_secs(10), operation)
            .await
            .unwrap_or_else(|_| Err(Error::Config("credential command timed out".into())));
        let reaped = local.finish().await;
        let output = result?;
        reaped?;
        return Ok(output);
    }

    let expression =
        regex::Regex::new(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}").expect("environment interpolation");
    let mut failure = None;
    let result = expression
        .replace_all(
            value,
            |captures: &regex::Captures<'_>| match std::env::var(&captures[1]) {
                Ok(value) => value,
                Err(_) => {
                    failure = Some(Error::Config(format!(
                        "missing environment variable {}",
                        &captures[1]
                    )));
                    String::new()
                }
            },
        )
        .into_owned();
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::service::ClientLifecycleMode;

    const STATIC_TOOL_SERVER: &str = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if request["method"] == "initialize":
        reply["result"] = {
            "protocolVersion": request["params"]["protocolVersion"],
            "serverInfo": {"name": "fixture", "version": "1"},
            "capabilities": {"tools": {}},
        }
    elif request["method"] == "tools/list":
        reply["result"] = {"tools": json.loads(sys.argv[1])}
    elif request["method"] == "tools/call":
        reply["result"] = {"content": [{"type": "text", "text": request["params"]["name"]}]}
    else:
        reply["error"] = {"code": -32601, "message": "Method unavailable"}
    print(json.dumps(reply), flush=True)
"#;

    #[tokio::test]
    async fn stderr_tail_keeps_the_end_and_drains_long_output() {
        use tokio::io::AsyncWriteExt;
        let (mut writer, reader) = tokio::io::duplex(1024);
        let tail = StderrTail::read(reader);
        writer.write_all(&vec![b'x'; 100_000]).await.unwrap();
        writer
            .write_all("文".repeat(StderrTail::CHARS).as_bytes())
            .await
            .unwrap();
        writer.write_all(b"last\n").await.unwrap();
        drop(writer);
        let text = tail.finish().await;
        assert_eq!(text.chars().count(), StderrTail::CHARS);
        assert!(text.starts_with('文') && text.ends_with("文last"));
    }

    #[tokio::test]
    async fn notified_catalog_retries_failed_listing_and_allows_manual_refresh() {
        let script = r#"
import json, sys

lists = iter(["old", None, "updated", None, "manual"])
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if request["method"] == "initialize":
        reply["result"] = {
            "protocolVersion": "2025-11-25",
            "serverInfo": {"name": "fixture", "version": "1"},
            "capabilities": {"tools": {"listChanged": True}},
        }
    elif request["method"] == "tools/list":
        name = next(lists)
        if name is None:
            reply["error"] = {"code": -32603, "message": "listing failed"}
        else:
            reply["result"] = {"tools": [{"name": name, "inputSchema": {"type": "object"}}]}
    elif request["method"] == "tools/call":
        print(json.dumps({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}), flush=True)
        reply["result"] = {"content": []}
    else:
        reply["error"] = {"code": -32601, "message": "Method unavailable"}
    print(json.dumps(reply), flush=True)
"#;
        let command = if cfg!(windows) { "python" } else { "python3" };
        let workspace = tempfile::tempdir().unwrap();
        let config = serde_json::from_value(json!({
            "command": command, "args": ["-c", script], "timeout": 5,
        }))
        .unwrap();
        let server = McpExtension::connect("fixture", &config, workspace.path())
            .await
            .unwrap();
        assert_eq!(server.remote_tool_names(), ["old"]);
        assert!(server.refresh_if_changed().await.unwrap().is_none());

        server
            .connection
            .service
            .lock()
            .await
            .call_tool_once(serde_json::from_value(json!({"name": "old"})).unwrap())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while server.catalog.signal.revision.load(Ordering::SeqCst) == server.catalog.revision {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("tool list change notification");

        assert!(server.refresh_if_changed().await.unwrap().is_none());
        assert_eq!(server.remote_tool_names(), ["old"]);
        let updated = server.refresh_if_changed().await.unwrap().unwrap();
        assert_eq!(updated.remote_tool_names(), ["updated"]);
        assert!(updated.refresh_if_changed().await.unwrap().is_none());

        assert!(updated.refresh().await.is_err());
        assert_eq!(updated.remote_tool_names(), ["updated"]);
        let refreshed = updated.refresh().await.unwrap();
        assert_eq!(refreshed.remote_tool_names(), ["manual"]);
        assert!(refreshed.refresh_if_changed().await.unwrap().is_none());
        refreshed.close().await;
    }

    #[tokio::test]
    async fn catalog_recheck_leaves_reconnect_to_the_next_tool_call() {
        let script = r#"
import json, pathlib, sys

with pathlib.Path(sys.argv[1]).open("a") as starts:
    starts.write("started\n")

for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    if request["method"] == "initialize":
        result = {
            "protocolVersion": "2025-11-25",
            "serverInfo": {"name": "fixture", "version": "1"},
            "capabilities": {"tools": {}},
        }
    elif request["method"] == "tools/list":
        result = {"tools": [{"name": "hello", "inputSchema": {"type": "object"}}]}
    elif request["method"] == "tools/call":
        assert request["params"]["name"] == "hello"
        result = {"content": [{"type": "text", "text": "welcome back"}]}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
"#;
        let workspace = tempfile::tempdir().unwrap();
        let starts = workspace.path().join("starts");
        let command = if cfg!(windows) { "python" } else { "python3" };
        let config = serde_json::from_value(json!({
            "command": command, "args": ["-c", script, starts], "timeout": 5,
        }))
        .unwrap();
        let server = McpExtension::connect("fixture", &config, workspace.path())
            .await
            .unwrap();
        let tool = server.tools().pop().unwrap();
        server
            .connection
            .service
            .lock()
            .await
            .close()
            .await
            .unwrap();

        assert!(server.refresh_if_changed().await.unwrap().is_none());
        assert_eq!(std::fs::read_to_string(&starts).unwrap().lines().count(), 1);
        assert_eq!(server.remote_tool_names(), ["hello"]);

        let result = tool
            .invoke(
                json!({}),
                ToolContext {
                    operation_id: Uuid::new_v4(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(!result.is_error(), "{result:?}");
        assert!(result.tool_content().contains("welcome back"), "{result:?}");
        assert_eq!(std::fs::read_to_string(&starts).unwrap().lines().count(), 2);
        server.close().await;
    }

    #[tokio::test]
    async fn codemode_names_mcp_output_types() {
        use pi_rs::{Message, ModelEvent, ModelRequest, ModelStream, SessionBuilder, ToolCall};

        struct RequestApi;
        #[async_trait::async_trait]
        impl pi_rs::Model for RequestApi {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let events = if let Some(output) = request.messages.iter().find_map(|message| {
                    if let Message::Tool { content, .. } = message {
                        Some(content)
                    } else {
                        None
                    }
                }) {
                    assert!(output.contains("Script completed"), "{output}");
                    assert_eq!(output.matches("type McpContent = ").count(), 1, "{output}");
                    assert_eq!(
                        output.matches("content: McpContent[]").count(),
                        3,
                        "{output}"
                    );
                    assert_eq!(
                        output.matches("type Entry = { value: string };").count(),
                        1,
                        "{output}"
                    );
                    assert!(output.contains("entries?: Entry[]"), "{output}");
                    assert!(
                        output.contains("entries?: { count?: number }[]"),
                        "{output}"
                    );
                    assert!(
                        output.contains("entries?: { valid?: boolean }[]"),
                        "{output}"
                    );
                    assert!(output.contains("tools.mcp__fixture__read("), "{output}");
                    assert!(!output.contains("type Bad title"), "{output}");
                    assert!(!output.contains("_meta"), "{output}");
                    assert!(output.contains("legacy renders inline"), "{output}");
                    vec![
                        Ok(ModelEvent::Text("done".into())),
                        Ok(ModelEvent::Complete {
                            calls: vec![],
                            usage: None,
                        }),
                    ]
                } else {
                    vec![Ok(ModelEvent::Complete {
                        calls: vec![ToolCall {
                            id: "lookup".into(),
                            name: "codemode".into(),
                            arguments: json!({"code": r#"
                                text(await api("Fixture"));
                                const legacy = (await describeTool("mcp__fixture__read")).declaration;
                                if (legacy.includes("type McpContent") || !legacy.includes("structuredContent?")) {
                                    throw new Error(legacy);
                                }
                                text("legacy renders inline");
                            "#}).to_string(),
                        }],
                        usage: None,
                    })]
                };
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        let output_schema = |title: &str, properties: Value, required: Value, reference: &str| {
            json!({
                "type": "object",
                "properties": {"entries": {"type": "array", "items": {"$ref": reference}}},
                "$defs": {"Entry": {"title": title, "type": "object", "properties": properties, "required": required}},
            })
        };
        let definitions: Vec<_> = [
            ("read", output_schema("Entry", json!({"value":{"type":"string"}}), json!(["value"]), "#%2F$defs%2FEntry")),
            ("scan", output_schema("Entry", json!({"count":{"type":"integer"}}), json!([]), "#%2f$defs/Entry")),
            ("verify", output_schema("Bad title", json!({"valid":{"type":"boolean"}}), json!([]), "#/$defs/Entry")),
        ]
        .into_iter()
        .map(|(name, output)| json!({"name": name, "inputSchema": {"type":"object"}, "outputSchema": output}))
        .collect();
        let command = if cfg!(windows) { "python" } else { "python3" };
        let workspace = tempfile::tempdir().unwrap();
        let config = serde_json::from_value(json!({
            "command": command,
            "args": ["-c", STATIC_TOOL_SERVER, json!(definitions).to_string()]
        }))
        .unwrap();
        let mcp = Arc::new(
            McpExtension::connect("fixture", &config, workspace.path())
                .await
                .unwrap(),
        );
        let mut session = SessionBuilder::new(Arc::new(RequestApi), "fixture")
            .extension(Arc::new(pi_rs_extensions::codemode::Codemode::default()))
            .unwrap()
            .extension(mcp.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        assert_eq!(
            session.prompt("Look up the MCP types").await.unwrap(),
            "done"
        );
        mcp.close().await;
    }

    #[tokio::test]
    async fn nested_host_preserves_registered_mcp_server_namespaces() {
        use pi_rs::{
            ExtensionState, Message, ModelEvent, ModelRequest, ModelStream, SessionBuilder,
            ToolCall, ToolHost,
        };

        const PROBE: &str = "mcp__namespace_probe";
        const LONG_SERVER: &str = "ssssssssssssssssssssssssssssssssssssssssssssssssssssss";
        const SHORTENED: &str = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5a07568f";

        struct RequestProbe;

        #[async_trait::async_trait]
        impl pi_rs::Model for RequestProbe {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let mut events = Vec::new();
                let calls = if let Some(Message::Tool { content, .. }) = request.messages.last() {
                    assert!(content.contains("received namespaces"), "{content}");
                    events.push(Ok(ModelEvent::Text("done".into())));
                    vec![]
                } else {
                    vec![ToolCall {
                        id: "inspect-namespaces".into(),
                        name: PROBE.into(),
                        arguments: "{}".into(),
                    }]
                };
                events.push(Ok(ModelEvent::Complete { calls, usage: None }));
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        struct NamespaceProbe;

        impl Extension for NamespaceProbe {
            fn id(&self) -> &str {
                "namespace-probe"
            }

            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                vec![Arc::new(Self)]
            }
        }

        #[async_trait::async_trait]
        impl Tool for NamespaceProbe {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: PROBE.into(),
                    description: "Read the script tool namespaces".into(),
                    parameters: json!({"type":"object"}),
                }
            }

            async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
                unreachable!("namespace probe requires a tool host");
            }

            async fn invoke_with_host(
                &self,
                _: Value,
                _: ToolContext,
                _: Option<&ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> Outcome {
                let mut expected = BTreeMap::from(
                    [
                        ("mcp__docs__lookup__item", "mcp__docs"),
                        ("mcp__docs__v2__lookup__item", "mcp__docs__v2"),
                        ("mcp___lab__lookup__item", "mcp___lab"),
                        ("mcp__lab___lookup__item", "mcp__lab_"),
                        ("mcp__docs_search__lookup__item", "mcp__docs_search"),
                    ]
                    .map(|(name, namespace)| (name.to_owned(), namespace.to_owned())),
                );
                expected.insert(SHORTENED.into(), format!("mcp__{LONG_SERVER}"));
                assert_eq!(host.script_tool_namespaces(), expected);
                let result = host.call(SHORTENED, json!({})).await;
                assert!(matches!(
                    result,
                    Outcome::Structured { data, .. } if data["content"][0]["text"] == "lookup"
                ));
                Outcome::Succeeded("received namespaces".into())
            }
        }

        let workspace = tempfile::tempdir().unwrap();
        let command = if cfg!(windows) { "python" } else { "python3" };
        let mut builder = SessionBuilder::new(Arc::new(RequestProbe), "fixture")
            .extension(Arc::new(NamespaceProbe))
            .unwrap();
        let mut servers = Vec::new();
        for (name, remote) in [
            ("docs", "lookup__item"),
            ("docs__v2", "lookup__item"),
            ("_lab", "lookup__item"),
            ("lab_", "lookup__item"),
            ("docs-search", "lookup__item"),
            (LONG_SERVER, "lookup"),
        ] {
            let definitions = json!([
                {"name": remote, "inputSchema": {"type": "object"}},
                {"name": "secret-file", "inputSchema": {"type": "object"}},
            ]);
            let config = serde_json::from_value(json!({
                "command": command,
                "args": ["-c", STATIC_TOOL_SERVER, definitions.to_string()],
                "toolExposure": {"secret-file": "hidden", (remote): "deferred"},
            }))
            .unwrap();
            let server = Arc::new(
                McpExtension::connect(name, &config, workspace.path())
                    .await
                    .unwrap(),
            );
            assert!(
                server
                    .remote_tool_names()
                    .iter()
                    .map(String::as_str)
                    .eq([remote, "secret-file"])
            );
            assert_eq!(server.deferred_tools().len(), 1);
            if name == LONG_SERVER {
                assert_eq!(server.deferred_tools()[0].name, SHORTENED);
            }
            builder = builder.extension(server.clone()).unwrap();
            servers.push(server);
        }
        let mut session = builder.in_memory().unwrap();
        session.set_active_tools([PROBE.into()]).unwrap();
        assert_eq!(
            session.prompt("Inspect the namespaces").await.unwrap(),
            "done"
        );
        for server in servers {
            server.close().await;
        }
    }

    #[test]
    fn schema_declaration_checks_property_names_but_skips_literal_data() {
        for (name, expected) in [
            ("a_.-09".into(), true),
            ("a".repeat(64), true),
            ("a".repeat(65), false),
            (String::new(), false),
            ("$vectorSearch".into(), false),
            ("StartTime<".into(), false),
            ("名前".into(), false),
            ("end\n".into(), false),
        ] {
            let schema = json!({"properties": {(name): {"type": "string"}}});
            assert_eq!(
                is_mcp_input_schema_declarable(&schema),
                expected,
                "{schema}"
            );
        }
        let invalid = json!({"properties": {"$field": {"type": "string"}}});
        assert!(!is_mcp_input_schema_declarable(&json!({
            "items": {"anyOf": [true, {"$defs": {"nested": invalid}}]}
        })));
        assert!(!is_mcp_input_schema_declarable(
            &json!({"properties": [invalid]})
        ));
        assert!(!is_mcp_input_schema_declarable(
            &json!({"properties": {"default": invalid}})
        ));
        assert!(is_mcp_input_schema_declarable(&json!({
            "const": invalid, "enum": [invalid], "default": invalid, "examples": [invalid]
        })));
        assert!(is_mcp_input_schema_declarable(&json!({"properties": null})));
    }

    #[derive(Default)]
    struct ProgressHost(std::sync::Mutex<Vec<Value>>);

    #[async_trait::async_trait]
    impl pi_rs::ToolHost for ProgressHost {
        fn tools(&self) -> Vec<ToolSpec> {
            Vec::new()
        }

        fn supports_progress(&self) -> bool {
            true
        }

        async fn report_progress(&self, value: Value) -> pi_rs::ExtensionResult<()> {
            self.0.lock().unwrap().push(value);
            Ok(())
        }

        async fn call(&self, _name: &str, _arguments: Value) -> Outcome {
            panic!("fixture does not call nested tools")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn matching_tool_progress_renews_idle_timeout_and_reports_updates() {
        assert_tool_progress("matching").await;
    }

    #[tokio::test(start_paused = true)]
    async fn stringified_tool_progress_renews_idle_timeout() {
        assert_tool_progress("stringified").await;
    }

    #[tokio::test(start_paused = true)]
    async fn unmatched_tool_progress_does_not_renew_idle_timeout() {
        assert_tool_progress("unmatched").await;
    }

    #[tokio::test(start_paused = true)]
    async fn tool_progress_does_not_prevent_cancellation() {
        assert_tool_progress("cancelled").await;
    }

    #[tokio::test(start_paused = true)]
    async fn server_error_response_is_a_known_failure() {
        assert_tool_progress("rejected").await;
    }

    #[tokio::test(start_paused = true)]
    async fn response_lost_to_session_recovery_stays_unknown() {
        assert_tool_progress("response-lost").await;
    }

    async fn assert_tool_progress(case: &str) {
        use rmcp::transport::async_rw::AsyncRwTransport;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let (client, server) = tokio::io::duplex(8192);
        let (server_rx, mut server_tx) = tokio::io::split(server);
        let cancellation = pi_rs::CancellationToken::new();
        let cancel_fixture = cancellation.clone();
        let case = case.to_owned();
        let fixture_case = case.clone();
        let fixture = tokio::spawn(async move {
            let mut lines = BufReader::new(server_rx).lines();
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(init["method"], "initialize");
            let reply = json!({
                "jsonrpc": "2.0",
                "id": init["id"],
                "result": {
                    "protocolVersion": init["params"]["protocolVersion"],
                    "capabilities": {"tools":{}},
                    "serverInfo": {"name":"fixture", "version":"1"}
                }
            });
            server_tx
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
            let notification: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(notification["method"], "notifications/initialized");
            let call: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(call["method"], "tools/call");
            let token = &call["params"]["_meta"]["progressToken"];
            assert!(!token.is_null());
            let numeric = token.as_i64().unwrap();
            let token = match fixture_case.as_str() {
                "unmatched" => json!(format!("0{numeric}")),
                "stringified" => json!(numeric.to_string()),
                _ => token.clone(),
            };
            for params in [
                json!({"progressToken":token,"progress":1,"total":3}),
                json!({"progressToken":token,"progress":2,"message":"working"}),
            ] {
                tokio::time::sleep(Duration::from_millis(70)).await;
                let update =
                    json!({"jsonrpc":"2.0","method":"notifications/progress","params":params});
                let _ = server_tx.write_all(format!("{update}\n").as_bytes()).await;
            }
            tokio::time::sleep(Duration::from_millis(70)).await;
            if fixture_case == "cancelled" {
                cancel_fixture.cancel();
            } else {
                let mut reply = json!({"jsonrpc":"2.0","id":call["id"]});
                match fixture_case.as_str() {
                    "rejected" => {
                        reply["error"] =
                            json!({"code":-32000,"message":"NotFoundError: organization"});
                    }
                    // The error rmcp synthesizes when HTTP session recovery drops a response.
                    "response-lost" => {
                        reply["error"] = json!({"code":-32603,"message":"streamable HTTP session was re-initialized before the response arrived"});
                    }
                    _ => reply["result"] = json!({"content":[{"type":"text","text":"done"}]}),
                }
                let _ = server_tx.write_all(format!("{reply}\n").as_bytes()).await;
            }
            // Keep the connection open until the client receives the last message.
            let _ = lines.next_line().await;
        });
        let (client_rx, client_tx) = tokio::io::split(client);
        let native = NativeClient::default();
        let dispatch = native.dispatch_closed.clone();
        let transport = native.progress_transport(AsyncRwTransport::new(client_rx, client_tx));
        let service = native
            .serve_with_lifecycle(transport, ClientLifecycleMode::Initialize)
            .await
            .unwrap();
        let tool = McpTool {
            connection: Arc::new(Connection {
                identity: RwLock::new(ConnectionIdentity {
                    digest: "fixture".into(),
                    oauth_generation: None,
                }),
                service: tokio::sync::Mutex::new(service),
                timeout: Duration::from_millis(120),
                name: "fixture".into(),
                config: serde_json::from_value(json!({"command":"fixture"})).unwrap(),
                workspace: PathBuf::new(),
                provider_token: None,
                clients: HttpClients::default(),
                closed: AtomicBool::new(false),
                page_outputs: std::sync::Mutex::new(VecDeque::new()),
            }),
            remote_name: "work".into(),
            logical_name: "mcp__fixture__work".into(),
            legacy_name: None,
            exclusions: Default::default(),
            spec: ToolSpec {
                name: "work".into(),
                description: "fixture".into(),
                parameters: json!({"type":"object"}),
            },
            pre_registration_name: None,
            script_output_schema: None,
            model_declarable: true,
            resource: false,
            app: None,
        };
        let host = Arc::new(ProgressHost::default());
        let result = tool
            .invoke_with_host(
                json!({}),
                ToolContext {
                    operation_id: Uuid::new_v4(),
                    cancellation,
                },
                None,
                host.clone(),
            )
            .await;
        let updates = host.0.lock().unwrap();
        if case == "unmatched" {
            assert!(updates.is_empty());
            assert!(matches!(result, Outcome::Unknown(error) if error.contains("timed out")));
            assert!(dispatch.lock().unwrap().closed);
        } else {
            assert_eq!(
                updates.as_slice(),
                [
                    json!({"content":[{"type":"text","text":"Progress 1/3"}],"details":{"server":"fixture","tool":"work"}}),
                    json!({"content":[{"type":"text","text":"working"}],"details":{"server":"fixture","tool":"work"}}),
                ]
            );
            if case == "cancelled" {
                assert!(matches!(result, Outcome::Unknown(error) if error.contains("cancelled")));
                assert!(dispatch.lock().unwrap().closed);
            } else if case == "rejected" {
                assert!(
                    matches!(&result, Outcome::Failed(error) if error.contains("NotFoundError: organization")),
                    "{result:?}"
                );
                assert!(!dispatch.lock().unwrap().closed);
            } else if case == "response-lost" {
                assert!(matches!(result, Outcome::Unknown(_)), "{result:?}");
            } else {
                assert!(
                    matches!(result, Outcome::Structured { data, .. } if data["content"][0]["text"] == "done")
                );
                assert!(!dispatch.lock().unwrap().closed);
            }
        }
        fixture.abort();
    }

    #[tokio::test]
    async fn pagination_preserves_items_and_treats_empty_cursors_as_terminal() {
        let mut calls = 0;
        let items = all_pages("resources/list", |params| {
            calls += 1;
            let page = if calls == 1 {
                assert!(params.cursor.is_none());
                (vec!["first"], Some(" through ".into()))
            } else {
                assert_eq!(params.cursor.as_deref(), Some(" through "));
                (vec!["last"], Some(String::new()))
            };
            std::future::ready(Ok(page))
        })
        .await
        .unwrap();
        assert_eq!(items, ["first", "last"]);
        assert_eq!(calls, 2);
        assert!(
            resource_page("fixture", "resources", json!([]), Some(String::new()))
                .get("nextCursor")
                .is_none()
        );
    }

    #[tokio::test]
    async fn mcp_client_lists_only_its_workspace_root() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace café #1");
        std::fs::create_dir(&workspace).unwrap();
        let (server_transport, client_transport) = tokio::io::duplex(4096);
        let server = async move {
            let mut transport = BufReader::new(server_transport);
            let mut line = String::new();
            transport.read_line(&mut line).await.unwrap();
            let init: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(init["method"], "initialize");
            assert_eq!(init["params"]["protocolVersion"], "2025-11-25");
            assert!(init["params"]["capabilities"]["roots"].is_object());
            let reply = json!({
                "jsonrpc":"2.0", "id": init["id"],
                "result":{
                    "protocolVersion":init["params"]["protocolVersion"],
                    "capabilities":{},
                    "serverInfo":{"name":"fixture","version":"1"}
                }
            });
            transport
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
            line.clear();
            transport.read_line(&mut line).await.unwrap();
            let initialized: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(initialized["method"], "notifications/initialized");
            transport
                .write_all(
                    b"{\"jsonrpc\":\"2.0\",\"id\":\"roots-fixture\",\"method\":\"roots/list\"}\n",
                )
                .await
                .unwrap();
            line.clear();
            transport.read_line(&mut line).await.unwrap();
            serde_json::from_str::<Value>(&line).unwrap()
        };
        let native = NativeClient::for_server("fixture", &workspace).await;
        let (response, client) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                server,
                native.serve_with_lifecycle(client_transport, ClientLifecycleMode::Initialize),
            )
        })
        .await
        .expect("MCP roots fixture timed out");
        let _client = client.unwrap();
        assert_eq!(response["id"], "roots-fixture");
        let roots = response["result"]["roots"].as_array().unwrap();
        assert_eq!(roots.len(), 1);
        let root = &roots[0];
        assert_eq!(root["name"], "workspace café #1");
        let uri = root["uri"].as_str().unwrap();
        assert!(uri.ends_with("/workspace%20caf%C3%A9%20%231"), "{uri}");
        assert_eq!(
            reqwest_mcp::Url::parse(uri)
                .unwrap()
                .to_file_path()
                .unwrap()
                .canonicalize()
                .unwrap(),
            workspace.canonicalize().unwrap()
        );
    }

    #[tokio::test]
    async fn stateless_stdio_roots_require_a_pending_client_request() {
        use rmcp::transport::async_rw::AsyncRwTransport;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let directory = tempfile::tempdir().unwrap();
        let native = NativeClient::for_server("fixture", directory.path()).await;
        let (server, client) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(client);
        let (idle_checked, ready) = tokio::sync::oneshot::channel();
        let server = async move {
            let (reader, mut writer) = tokio::io::split(server);
            let mut lines = BufReader::new(reader).lines();
            let discover: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(discover["method"], "server/discover");
            assert_eq!(discover["id"], 1);
            let result = json!({"jsonrpc":"2.0","id":discover["id"],"result":{
                "resultType":"complete","ttlMs":0,"cacheScope":"private",
                "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}
            }});
            writer
                .write_all(format!("{result}\n").as_bytes())
                .await
                .unwrap();
            writer
                .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"idle\",\"method\":\"roots/list\"}\n")
                .await
                .unwrap();
            let reply: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(reply["id"], "idle");
            assert_eq!(reply["error"]["code"], -32602);
            idle_checked.send(()).unwrap();

            let list: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(list["method"], "tools/list");
            assert_eq!(list["id"], 2);
            writer
                .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"pending\",\"method\":\"roots/list\"}\n")
                .await
                .unwrap();
            let reply: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(reply["id"], "pending");
            assert_eq!(reply["result"]["roots"].as_array().unwrap().len(), 1);
            let result = json!({"jsonrpc":"2.0","id":list["id"],"result":{"tools":[]}});
            writer
                .write_all(format!("{result}\n").as_bytes())
                .await
                .unwrap();
        };
        let client = async {
            let client = discover_once(native, AsyncRwTransport::new(reader, writer), true)
                .await
                .unwrap();
            ready.await.unwrap();
            assert!(client.list_tools(None).await.unwrap().tools.is_empty());
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(server, client);
        })
        .await
        .expect("stateless stdio roots fixture timed out");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_workspace_root_resolves_symlinks_before_parent_components() {
        let directory = tempfile::tempdir().unwrap();
        let physical = directory.path().join("physical");
        let child = physical.join("child");
        std::fs::create_dir_all(&child).unwrap();
        let alias = directory.path().join("alias");
        std::os::unix::fs::symlink(&child, &alias).unwrap();
        let native = NativeClient::for_server("fixture", &alias.join("..")).await;
        let root = native.workspace_root.unwrap();
        assert_eq!(root.name, "physical");
        assert_eq!(
            reqwest_mcp::Url::parse(&root.uri)
                .unwrap()
                .to_file_path()
                .unwrap(),
            physical.canonicalize().unwrap()
        );
    }

    #[tokio::test]
    async fn pagination_rejects_cycles_and_limits_pages() {
        let mut calls = 0;
        let error = all_pages("tools/list", |params| {
            calls += 1;
            let next = match params.cursor.as_deref() {
                None | Some("another") => "opaque-secret",
                Some("opaque-secret") => "another",
                value => panic!("unexpected cursor {value:?}"),
            };
            std::future::ready(Ok((Vec::<()>::new(), Some(next.into()))))
        })
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(calls, 3);
        assert!(error.contains("duplicate cursor") && !error.contains("opaque-secret"));

        for terminal_at_limit in [false, true] {
            let mut calls = 0;
            let results = all_pages("resources/templates/list", |_| {
                calls += 1;
                let next =
                    (!(terminal_at_limit && calls == MAX_LIST_PAGES)).then(|| calls.to_string());
                std::future::ready(Ok((vec![calls], next)))
            })
            .await;
            assert_eq!(calls, MAX_LIST_PAGES);
            if terminal_at_limit {
                assert_eq!(results.unwrap().len(), MAX_LIST_PAGES);
            } else {
                assert!(
                    results
                        .unwrap_err()
                        .to_string()
                        .contains("exceeded 1000 pages")
                );
            }
        }
    }

    #[tokio::test]
    async fn cancelled_page_preparation_does_not_block_or_leak_file() {
        let cancellation = pi_rs::CancellationToken::new();
        let worker_token = cancellation.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            run_page_preparation(&worker_token, move |_worker_cancel| {
                let file = tempfile::NamedTempFile::new().unwrap();
                started_tx.send(file.path().to_owned()).unwrap();
                release_rx.recv().unwrap();
                let _ = finished_tx.send(());
                Ok(PreparedPage::Saved {
                    file,
                    bytes: 1,
                    cursor: None,
                })
            })
            .await
        });
        let path = tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(path.exists());
        cancellation.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        release_tx.send(()).unwrap();
        finished_rx.await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while path.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn dropping_preparation_cancels_worker_without_cancelling_parent() {
        let parent = pi_rs::CancellationToken::new();
        let caller_parent = parent.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            run_page_preparation(&caller_parent, move |worker_cancel| {
                let file = tempfile::NamedTempFile::new().unwrap();
                started_tx.send(file.path().to_owned()).unwrap();
                while !worker_cancel.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                drop(file);
                let _ = stopped_tx.send(());
                Err(Error::Cancelled)
            })
            .await
        });
        let path = tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        tokio::time::timeout(Duration::from_secs(5), stopped_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(!parent.is_cancelled());
        assert!(!path.exists());
    }

    #[test]
    fn serialization_checks_cancellation_during_large_string() {
        struct CancellingSink {
            token: pi_rs::CancellationToken,
            bytes: usize,
        }
        impl Write for CancellingSink {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.bytes += bytes.len();
                if self.bytes >= 64 * 1024 {
                    self.token.cancel();
                }
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let token = pi_rs::CancellationToken::new();
        let sink = CancellingSink {
            token: token.clone(),
            bytes: 0,
        };
        let mut writer = CancellableWriter {
            inner: sink,
            cancellation: token,
        };
        assert!(
            serde_json::to_writer(&mut writer, &json!({"large": "x".repeat(1024 * 1024)})).is_err()
        );
        assert!(writer.inner.bytes < 128 * 1024);
    }

    #[test]
    fn closing_while_page_waits_to_publish_discards_file() {
        let outputs = Arc::new(PageOutputs::default());
        let closed = Arc::new(AtomicBool::new(false));
        let guard = outputs.lock().unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_owned();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let other_outputs = outputs.clone();
        let other_closed = closed.clone();
        let worker = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            publish_page_output(
                &other_outputs,
                &other_closed,
                &pi_rs::CancellationToken::new(),
                Uuid::new_v4(),
                "list_resources_page".into(),
                file,
            )
        });
        started_rx.recv().unwrap();
        // close sets the flag before taking the same cache lock and clearing it.
        closed.store(true, Ordering::SeqCst);
        drop(guard);
        assert!(worker.join().unwrap().is_err());
        assert!(outputs.lock().unwrap().is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn cancelled_page_is_not_published() {
        let outputs = PageOutputs::default();
        let token = pi_rs::CancellationToken::new();
        token.cancel();
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_owned();
        assert!(matches!(
            publish_page_output(
                &outputs,
                &AtomicBool::new(false),
                &token,
                Uuid::new_v4(),
                "list_resources_page".into(),
                file
            ),
            Err(Error::Cancelled)
        ));
        assert!(outputs.lock().unwrap().is_empty());
        assert!(!path.exists());
    }

    struct ReleaseTestLatch(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
    impl Drop for ReleaseTestLatch {
        fn drop(&mut self) {
            let (lock, wake) = &*self.0;
            *lock.lock().unwrap_or_else(|error| error.into_inner()) = true;
            wake.notify_all();
        }
    }

    #[test]
    fn frozen_transport_is_released_during_panic_unwind() {
        let latch = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        // Install the cleanup guard before any fallible handshake so a failed
        // assertion also releases the worker.
        let release = ReleaseTestLatch(latch.clone());
        let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn({
            let latch = latch.clone();
            move || {
                let (lock, wake) = &*latch;
                let held = lock.lock().unwrap();
                waiting_tx.send(()).unwrap();
                let guard = wake.wait_while(held, |released| !*released).unwrap();
                finished_tx.send(*guard).unwrap();
            }
        });
        waiting_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let result = std::panic::catch_unwind(move || {
            let _release = release;
            // Reproduce slow work (such as a panic hook or delayed scheduling)
            // before unwind without expiring the worker before it is released.
            std::thread::sleep(Duration::from_millis(100));
            panic!("fixture early failure");
        });
        assert!(result.is_err());
        assert!(finished_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        worker.join().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_tool_refresh_never_dispatches_with_full_notification_queue() {
        use rmcp::{
            model::{ClientJsonRpcMessage, ClientNotification, ServerJsonRpcMessage},
            transport::Transport,
        };
        use std::sync::{Condvar, Mutex, atomic::AtomicUsize};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        struct Freeze<T> {
            inner: T,
            armed: Arc<AtomicBool>,
            blocked: std::sync::mpsc::Sender<()>,
            latch: Arc<(Mutex<bool>, Condvar)>,
            latch_expired: Arc<AtomicBool>,
        }
        impl<T: Transport<RoleClient>> Transport<RoleClient> for Freeze<T> {
            type Error = T::Error;
            fn send(
                &mut self,
                message: ClientJsonRpcMessage,
            ) -> impl std::future::Future<Output = std::result::Result<(), Self::Error>> + Send + 'static
            {
                if matches!(message, ClientJsonRpcMessage::Notification(_))
                    && self.armed.swap(false, Ordering::SeqCst)
                {
                    self.blocked.send(()).unwrap();
                    let (lock, wake) = &*self.latch;
                    let release = lock.lock().unwrap();
                    let (_guard, timeout) = wake
                        .wait_timeout_while(release, Duration::from_secs(30), |release| !*release)
                        .unwrap();
                    self.latch_expired
                        .store(timeout.timed_out(), Ordering::SeqCst);
                }
                self.inner.send(message)
            }
            fn receive(
                &mut self,
            ) -> impl std::future::Future<Output = Option<ServerJsonRpcMessage>> + Send
            {
                self.inner.receive()
            }
            fn close(
                &mut self,
            ) -> impl std::future::Future<Output = std::result::Result<(), Self::Error>> + Send
            {
                self.inner.close()
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let resource = format!("{base}/mcp");
        let (refresh_tx, mut refresh_rx) = tokio::sync::mpsc::channel(1);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let release = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        let calls = Arc::new(AtomicUsize::new(0));
        let call_count = calls.clone();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let refresh_tx = refresh_tx.clone();
                let release = release.clone();
                let count = call_count.clone();
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    let mut first = String::new();
                    if socket.read_line(&mut first).await.is_err() {
                        return;
                    }
                    let mut length = 0;
                    loop {
                        let mut line = String::new();
                        if socket.read_line(&mut line).await.is_err()
                            || line == "\r\n"
                            || line.is_empty()
                        {
                            break;
                        }
                        if let Some(value) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    let mut bytes = vec![0; length];
                    if socket.read_exact(&mut bytes).await.is_err() {
                        return;
                    }
                    let body = if first.starts_with("POST /token ") {
                        let _ = refresh_tx.send(()).await;
                        if let Some(receiver) = release.lock().await.take() {
                            let _ = receiver.await;
                        }
                        r#"{"access_token":"new","token_type":"Bearer","refresh_token":"rotated"}"#
                            .to_owned()
                    } else {
                        let request: Value = serde_json::from_slice(&bytes).unwrap_or_default();
                        match request["method"].as_str() {
                            Some("initialize") => json!({"jsonrpc":"2.0","id":request["id"],"result":{"protocolVersion":request["params"]["protocolVersion"],"capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}).to_string(),
                            Some("tools/call") => { count.fetch_add(1, Ordering::SeqCst); json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[]}}).to_string() },
                            _ => String::new(),
                        }
                    };
                    let status = if body.is_empty() {
                        "202 Accepted"
                    } else {
                        "200 OK"
                    };
                    let _ = socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
                });
            }
        });
        let client =
            crate::mcp_auth::test_oauth_client(path.clone(), &resource, &format!("{base}/token"))
                .await;
        let native = NativeClient {
            dispatch_closed: client.dispatch_state.clone(),
            ..Default::default()
        };
        let transport = StreamableHttpClientTransport::with_client(
            client,
            StreamableHttpClientTransportConfig::with_uri(resource.clone()),
        );
        let armed = Arc::new(AtomicBool::new(false));
        let latch = Arc::new((Mutex::new(false), Condvar::new()));
        let _release_on_drop = ReleaseTestLatch(latch.clone());
        let latch_expired = Arc::new(AtomicBool::new(false));
        let (blocked_tx, blocked_rx) = std::sync::mpsc::channel();
        let service = native
            .serve_with_lifecycle(
                Freeze {
                    inner: transport,
                    armed: armed.clone(),
                    blocked: blocked_tx,
                    latch: latch.clone(),
                    latch_expired: latch_expired.clone(),
                },
                ClientLifecycleMode::Initialize,
            )
            .await
            .unwrap();
        let mut envelope: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        envelope["credentials"]["token_response"]["expires_in"] = json!(1);
        envelope["credentials"]["token_received_at"] = json!(0);
        std::fs::write(&path, envelope.to_string()).unwrap();
        let config: ServerConfig = serde_json::from_value(json!({"url":resource})).unwrap();
        let connection = Arc::new(Connection {
            identity: RwLock::new(ConnectionIdentity {
                digest: "fixture".into(),
                oauth_generation: None,
            }),
            service: tokio::sync::Mutex::new(service),
            timeout: Duration::from_secs(30),
            name: "fixture".into(),
            config,
            workspace: dir.path().to_owned(),
            provider_token: None,
            clients: HttpClients::default(),
            closed: AtomicBool::new(false),
            page_outputs: std::sync::Mutex::new(VecDeque::new()),
        });
        let peer = connection.service.lock().await.peer().clone();
        let tool = McpTool {
            connection,
            remote_name: "mutate".into(),
            logical_name: "mcp__fixture__mutate".into(),
            legacy_name: None,
            exclusions: Default::default(),
            spec: ToolSpec {
                name: "mutate".into(),
                description: "fixture".into(),
                parameters: json!({"type":"object"}),
            },
            pre_registration_name: None,
            script_output_schema: None,
            model_declarable: true,
            resource: false,
            app: None,
        };
        let cancellation = pi_rs::CancellationToken::new();
        let context = ToolContext {
            operation_id: Uuid::new_v4(),
            cancellation: cancellation.clone(),
        };
        let call = tokio::spawn(async move { tool.invoke_call(json!({}), context, None).await });
        tokio::time::timeout(Duration::from_secs(5), refresh_rx.recv())
            .await
            .unwrap()
            .unwrap();
        armed.store(true, Ordering::SeqCst);
        let notification: ClientNotification = serde_json::from_value(json!({"method":"notifications/progress","params":{"progressToken":"fixture","progress":1}})).unwrap();
        let first = {
            let peer = peer.clone();
            let notification = notification.clone();
            tokio::spawn(async move { peer.send_notification(notification).await })
        };
        tokio::task::spawn_blocking(move || {
            blocked_rx.recv_timeout(Duration::from_secs(5)).unwrap()
        })
        .await
        .unwrap();
        let submitted = Arc::new(AtomicUsize::new(0));
        let mut flood = Vec::new();
        // The service loop is held in send(), so these exceed rmcp's
        // 1,024-entry peer queue before the tool's drop guard runs.
        for _ in 0..1200 {
            let peer = peer.clone();
            let notification = notification.clone();
            let submitted = submitted.clone();
            flood.push(tokio::spawn(async move {
                submitted.fetch_add(1, Ordering::SeqCst);
                peer.send_notification(notification).await
            }));
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while submitted.load(Ordering::SeqCst) < 1200 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        cancellation.cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), call)
                .await
                .unwrap()
                .unwrap(),
            Outcome::Unknown(_)
        ));
        {
            let (lock, wake) = &*latch;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
        let _ = release_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !String::from_utf8_lossy(&std::fs::read(&path).unwrap()).contains("rotated") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            !latch_expired.load(Ordering::SeqCst),
            "transport latch expired before release"
        );
        first.abort();
        for task in flood {
            task.abort();
        }
        server.abort();
    }
    #[tokio::test]
    async fn http_proxy_is_preserved_when_transport_reconnects() {
        check_http_reconnect(false).await;
    }

    #[tokio::test]
    async fn host_http_builder_is_preserved_when_transport_reconnects() {
        check_http_reconnect(true).await;
    }

    async fn check_http_reconnect(custom: bool) {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = reqwest_mcp::Proxy::all(format!(
            "http://user:pass@{}",
            listener.local_addr().unwrap()
        ))
        .unwrap()
        .tunnel_http(true);
        let initialized = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = initialized.clone();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let count = count.clone();
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    let mut first = String::new();
                    if socket.read_line(&mut first).await.is_err() {
                        return;
                    }
                    let mut length = 0;
                    loop {
                        let mut line = String::new();
                        if socket.read_line(&mut line).await.is_err()
                            || line == "\r\n"
                            || line.is_empty()
                        {
                            break;
                        }
                        if let Some(value) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
                    if socket
                        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    first.clear();
                    if socket.read_line(&mut first).await.is_err() {
                        return;
                    }
                    let mut custom_agent = false;
                    loop {
                        let mut line = String::new();
                        if socket.read_line(&mut line).await.is_err()
                            || line == "\r\n"
                            || line.is_empty()
                        {
                            break;
                        }
                        custom_agent |= line
                            .trim()
                            .eq_ignore_ascii_case("user-agent: fixture-resource");
                        assert!(
                            !line
                                .to_ascii_lowercase()
                                .starts_with("proxy-authorization:")
                        );
                        if let Some(value) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; length];
                    if socket.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let request: Value = serde_json::from_slice(&body).unwrap_or_default();
                    let response = if request["method"] == "initialize" {
                        assert_eq!(custom_agent, custom);
                        assert!(first.starts_with("POST /mcp "));
                        count.fetch_add(1, Ordering::SeqCst);
                        Some(json!({"jsonrpc":"2.0","id":request["id"],"result":{"protocolVersion":request["params"]["protocolVersion"],"capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}).to_string())
                    } else {
                        None
                    };
                    let response = response.unwrap_or_default();
                    let status = if response.is_empty() {
                        "202 Accepted"
                    } else {
                        "200 OK"
                    };
                    let _ = socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).as_bytes()).await;
                });
            }
        });
        let config: ServerConfig =
            serde_json::from_value(json!({"url":"http://127.0.0.1:1/mcp","oauth":false})).unwrap();
        let root = tempfile::tempdir().unwrap();
        let options = HttpOptions {
            proxies: vec![proxy],
            idle_timeout: None,
        };
        let extension = if custom {
            let clients = HttpClients {
                options: Some(HttpOptionsWithProxyHosts {
                    http: options,
                    proxy_hosts: vec![],
                }),
                factory: Some(Arc::new(|kind| {
                    assert_eq!(kind, HttpClientKind::Resource);
                    reqwest_mcp::Client::builder().user_agent("fixture-resource")
                })),
            };
            McpExtension::connect_with_http_clients("fixture", &config, root.path(), None, clients)
                .await
        } else {
            McpExtension::connect_with_http_options(
                "fixture",
                &config,
                root.path(),
                None,
                Some(options),
            )
            .await
        }
        .unwrap();
        assert!(extension.remote_tool_names().is_empty());
        assert!(!extension.offers_resources());
        extension
            .connection
            .service
            .lock()
            .await
            .close()
            .await
            .unwrap();
        drop(extension.connection.active_service().await.unwrap());
        assert_eq!(initialized.load(Ordering::SeqCst), 2);
        extension.close().await;
        server.abort();
    }
    #[test]
    fn exact_exposure_overrides_wildcard_selection() {
        let config: ServerConfig = serde_json::from_value(json!({"url":"http://127.0.0.1/mcp","exposure":"hidden","toolExposure":{"read*":"deferred","read_one":"direct"}})).unwrap();
        assert_eq!(tool_exposure(&config, "read_one"), "direct");
        assert!(is_deferred(&config, "read_many"));
        assert!(!tool_enabled(&config, "write"));
    }
    #[test]
    fn tool_exposure_prefers_exact_names_then_the_first_matching_pattern() {
        let config: ServerConfig = serde_json::from_value(json!({
            "command":"server",
            "toolExposure":{"read*":"direct","*":"deferred","read_secret":"hidden"}
        }))
        .unwrap();
        assert_eq!(tool_exposure(&config, "read_secret"), "hidden");
        assert_eq!(tool_exposure(&config, "read_public"), "direct");
        assert_eq!(tool_exposure(&config, "write"), "deferred");

        let reordered: ServerConfig = serde_json::from_value(json!({
            "command":"server",
            "toolExposure":{"*":"deferred","read*":"direct","read_secret":"hidden"}
        }))
        .unwrap();
        assert_eq!(tool_exposure(&reordered, "read_public"), "deferred");
        assert_ne!(config, reordered);
    }
    #[test]
    fn task_identity_uses_canonical_workspace_across_resume() {
        let config: ServerConfig =
            serde_json::from_value(json!({"url":"http://127.0.0.1:8000/mcp"})).unwrap();
        let relative = connection_identity("jobs", &config, Path::new("."))
            .unwrap()
            .finalize();
        let absolute = connection_identity("jobs", &config, &std::env::current_dir().unwrap())
            .unwrap()
            .finalize();
        assert_eq!(relative, absolute);
    }
    #[test]
    fn mcp_resource_read_keeps_origin_out_of_the_server_payload() {
        let body =
            json!({"contents":[{"uri":"mock://image","mimeType":"image/png","blob":"YQ=="}]});
        let mut supplied = body.clone();
        supplied["piRsResourceReader"] = json!({"piRsMcpProjectionOrigin":"other"});
        supplied["piRsLinkSource"] = json!(["other", "member"]);
        assert_eq!(
            resource_read_outcome(supplied),
            Outcome::Structured {
                data: body,
                attachments: vec![],
            }
        );
    }

    #[test]
    fn mcp_link_source_always_comes_from_the_connection() {
        let block = json!({"type":"resource_link", "uri":"mock://notes", "name":"Notes"});
        let result = mcp_tool_outcome(
            json!({
                "content":[block.clone()],
                "piRsLinkSource":["docs__v2","lookup"],
                "piRsResourceReader":{"piRsMcpProjectionOrigin":"mcp__docs__read_resource"},
                "structuredContent":{"piRsLinkSource":"ordinary tool data"},
                "_meta":{"server":"docs__v2"}
            }),
            "docs",
            "v2__lookup",
        );
        assert_eq!(result.mcp_projection_field(), Some("piRsLinkSource"));
        let Outcome::StructuredWithDetails { data, .. } = result else {
            unreachable!()
        };
        assert!(data.get("piRsResourceReader").is_none());
        assert_eq!(data["piRsLinkSource"], json!(["docs", "v2__lookup"]));
        assert_eq!(data["content"][0], block);
        assert_eq!(
            data["structuredContent"]["piRsLinkSource"],
            "ordinary tool data"
        );
        assert!(data.get("_meta").is_none());
    }

    #[test]
    fn mcp_tool_results_keep_structured_errors_and_drop_private_metadata() {
        let result = json!({
            "isError":true,
            "content":[{"type":"text","text":"not available"}],
            "structuredContent":{"reason":"not_ready","_meta":"tool data"},
            "_meta":{"secret":"private server metadata"}
        });
        let outcome = mcp_tool_outcome(result.clone(), "docs", "lookup");
        assert!(outcome.is_error());
        assert!(outcome.tool_content().contains("not available"));
        assert!(!outcome.tool_content().contains("private server metadata"));
        let Outcome::Structured { data, .. } = outcome else {
            panic!("MCP error result was discarded");
        };
        assert_eq!(data["structuredContent"], result["structuredContent"]);
        assert!(data.get("_meta").is_none());
        assert_eq!(data["isError"], true);

        let success = mcp_tool_outcome(
            json!({"content":[],"_meta":{"secret":"private"},"piRsLinkSource":["fake","owner"]}),
            "docs",
            "lookup",
        );
        assert!(!success.is_error());
        assert!(
            matches!(success, Outcome::Structured { data, .. } if data == json!({"content":[]}))
        );
    }

    #[test]
    fn resource_and_prompt_exposure_respects_server_and_tool_overrides() {
        let config: ServerConfig = serde_json::from_value(
            json!({"command":"server","exposure":"hidden","toolExposure":{"get_prompt":"direct"}}),
        )
        .unwrap();
        assert!(!tool_enabled(&config, "list_resources"));
        assert!(!tool_enabled(&config, "list_prompts"));
        assert!(tool_enabled(&config, "get_prompt"));
    }
    #[test]
    fn mcp_server_timeout_accepts_fractional_seconds() {
        let parse = |timeout: Value| {
            serde_json::from_value::<ServerConfig>(json!({"command":"server","timeout":timeout}))
                .map(|config| config.timeout)
        };
        for (seconds, duration) in [
            (json!(0.25), Duration::from_millis(250)),
            (json!(1.5), Duration::from_millis(1500)),
            (json!(30), Duration::from_secs(30)),
            (json!(0), Duration::ZERO),
            (json!(0.00001), MIN_MCP_TIMEOUT),
            (json!(1e100), MAX_MCP_TIMEOUT),
        ] {
            assert_eq!(parse(seconds).unwrap(), Some(duration));
        }
        assert_eq!(parse(Value::Null).unwrap(), None);
        for invalid in [json!(-0.25), json!("0.25"), json!(true)] {
            assert!(parse(invalid).is_err());
        }
    }
    fn published_mcp_tool_names<'a>(
        server: &str,
        prefix: &str,
        definitions: &'a [rmcp::model::Tool],
    ) -> BTreeMap<&'a str, String> {
        mcp_tool_names(server, prefix, definitions)
            .into_iter()
            .map(|(raw, name)| (raw, name.published))
            .collect()
    }

    #[test]
    fn long_mcp_names_keep_short_names_and_legacy_collision_suffixes() {
        let server = "docs-search";
        let prefix = "mcp__docs_search__";
        let long = "a".repeat(75);
        let other_long = format!("{}b", "a".repeat(74));
        let boundary = "b".repeat(64 - prefix.len());
        let colliding_short = format!("{}_7393ff07", "a".repeat(37));
        let definitions: Vec<rmcp::model::Tool> = [
            long.as_str(),
            other_long.as_str(),
            boundary.as_str(),
            colliding_short.as_str(),
            "read-file",
            "read_file",
        ]
        .map(|name| {
            serde_json::from_value(json!({"name": name, "inputSchema": {"type": "object"}}))
                .unwrap()
        })
        .into();
        let names = published_mcp_tool_names(server, prefix, &definitions);
        assert_eq!(names["read-file"], "mcp__docs_search__read_file_a00b4bbe");
        assert_eq!(names["read_file"], "mcp__docs_search__read_file_c9f8123b");
        assert_eq!(names[boundary.as_str()], format!("{prefix}{boundary}"));
        assert_eq!(
            names[colliding_short.as_str()],
            format!("{prefix}{colliding_short}")
        );
        assert_eq!(
            names[other_long.as_str()],
            "mcp__docs_search__aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_421dffa7"
        );
        assert_eq!(names[long.as_str()].len(), 64);
        assert_eq!(names.values().collect::<BTreeSet<_>>().len(), names.len());
        let unicode = format!("é😀{}", "b".repeat(70));
        assert_eq!(
            shortened_mcp_tool_name(server, &unicode, |_| false),
            "mcp__docs_search_____bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb_cde3186a"
        );
        let mut reversed = definitions.clone();
        reversed.reverse();
        assert_eq!(published_mcp_tool_names(server, prefix, &reversed), names);
    }

    #[tokio::test]
    async fn provider_names_stay_with_the_first_mcp_server() {
        let workspace = tempfile::tempdir().unwrap();
        let long_server = format!("docs__{}", "s".repeat(54));
        let literal = format!("{}_b92fef78", "s".repeat(44));
        let shared = format!("mcp__docs__{literal}");

        let config = |remote: &str| {
            let definitions = json!([{"name":remote,"inputSchema":{"type":"object"}}]);
            let command = if cfg!(windows) { "python" } else { "python3" };
            serde_json::from_value(json!({
                "command":command,
                "args":["-c", STATIC_TOOL_SERVER, definitions.to_string()],
                "exposure":"direct",
            }))
            .unwrap()
        };
        let long_config = config("lookup");
        let docs_config = config(&literal);
        let long = Arc::new(
            McpExtension::connect(&long_server, &long_config, workspace.path())
                .await
                .unwrap(),
        );
        let docs = Arc::new(
            McpExtension::connect("docs", &docs_config, workspace.path())
                .await
                .unwrap(),
        );
        assert_eq!(long.tools[0].spec.name, shared);
        assert_eq!(docs.tools[0].spec.name, shared);

        for (first, second, remote, second_config) in [
            (&long, &docs, literal.as_str(), &docs_config),
            (&docs, &long, "lookup", &long_config),
        ] {
            let mut registry = pi_rs::Registry::default();
            let mut owners = McpToolNameOwners::default();
            let first = owners.resolve(first.clone());
            registry.register(first.clone()).unwrap();
            owners.remember(&first);

            let renamed = owners.resolve(second.clone());
            assert!(second.shares_connection(&renamed));
            assert!(!Arc::ptr_eq(second, &renamed));
            let fallback = &renamed.tools[0].spec.name;
            assert_eq!(
                fallback,
                &shortened_mcp_tool_name(&second.server_name, remote, |name| name
                    == shared.as_str())
            );
            assert_ne!(fallback, &shared);
            assert_eq!(renamed.tools[0].remote_name, remote);
            assert_eq!(
                renamed.tools[0].script_pre_registration_name(),
                Some(shared.as_str())
            );
            registry.register(renamed.clone()).unwrap();
            owners.remember(&renamed);
            assert_eq!(
                registry.registered_tool(&shared).unwrap().extension_id,
                first.id()
            );

            let refreshed = owners.resolve(Arc::new(second.refresh().await.unwrap()));
            assert_eq!(&refreshed.tools[0].spec.name, fallback);
            assert_eq!(
                refreshed.tools[0].script_pre_registration_name(),
                Some(shared.as_str())
            );
            assert!(registry.replace(refreshed.clone()).unwrap());

            let deferred = owners.resolve(Arc::new(refreshed.with_exposure("deferred".into())));
            assert_eq!(&deferred.deferred_tools()[0].name, fallback);
            assert!(deferred.shares_connection(&renamed));
            assert!(registry.replace(deferred).unwrap());

            // Neither withdrawal nor a new transport releases the first server's name.
            registry.try_unregister(first.id()).unwrap();
            let reconnected = Arc::new(
                McpExtension::connect(&second.server_name, second_config, workspace.path())
                    .await
                    .unwrap(),
            );
            let reconnected = owners.resolve(reconnected);
            assert!(!reconnected.shares_connection(&renamed));
            assert_eq!(&reconnected.tools[0].spec.name, fallback);
            registry.try_unregister(second.id()).unwrap();
            registry.register(reconnected.clone()).unwrap();
            assert!(registry.registered_tool(&shared).is_none());
            assert_eq!(
                registry.registered_tool(fallback).unwrap().extension_id,
                second.id()
            );
            reconnected.close().await;
        }
        long.close().await;
        docs.close().await;
    }

    #[tokio::test]
    async fn published_alias_calls_the_same_remote_tool_after_catalog_changes() {
        let workspace = tempfile::tempdir().unwrap();
        let command = if cfg!(windows) { "python" } else { "python3" };
        let config = |script: &str, tools: Value| -> ServerConfig {
            serde_json::from_value(json!({
                "command":command,
                "args":["-c", script, tools.to_string()],
                "exposure":"deferred",
            }))
            .unwrap()
        };
        let spec = |name: &str| json!({"name":name,"inputSchema":{"type":"object"}});
        let first_config = config(STATIC_TOOL_SERVER, json!([spec("lookup")]));
        let first = McpExtension::connect("docs__api", &first_config, workspace.path())
            .await
            .unwrap();
        let mut owners = McpToolNameOwners::default();
        owners.remember(&first);
        let remote = "api__lookup";
        let literal = "api__lookup_e582f920";
        let alias = format!("mcp__docs__{literal}");
        let lists = json!([
            [spec(remote)],
            [spec(literal), spec(remote)],
            [spec(literal)],
            [spec(remote), spec(literal)]
        ]);
        let script = STATIC_TOOL_SERVER
            .replace(
                "for line in sys.stdin:",
                "lists = iter(json.loads(sys.argv[1]))\nfor line in sys.stdin:",
            )
            .replace(
                "\"tools\": json.loads(sys.argv[1])",
                "\"tools\": next(lists)",
            );
        let mut docs = owners.resolve(Arc::new(
            McpExtension::connect("docs", &config(&script, lists), workspace.path())
                .await
                .unwrap(),
        ));
        owners.remember(&docs);
        assert_eq!(docs.tools[0].spec.name, alias);
        assert_eq!(
            docs.tools[0].script_pre_registration_name(),
            Some("mcp__docs__api__lookup")
        );
        let mut added = None;
        for present in [true, false, true] {
            docs = owners.resolve(Arc::new(docs.refresh().await.unwrap()));
            owners.remember(&docs);
            let mut dispatched = BTreeSet::new();
            for tool in &docs.tools {
                let exposed = &tool.spec.name;
                assert!(docs.deferred.contains(exposed));
                assert!(dispatched.insert(exposed.clone()));
                let expected = if exposed == &alias {
                    remote
                } else {
                    assert_eq!(added.get_or_insert_with(|| exposed.clone()), exposed);
                    literal
                };
                let result = tool
                    .invoke(
                        json!({}),
                        ToolContext {
                            operation_id: Uuid::new_v4(),
                            cancellation: pi_rs::CancellationToken::new(),
                        },
                    )
                    .await;
                assert!(
                    matches!(result, Outcome::Structured { data, .. } if data["content"][0]["text"] == expected)
                );
            }
            assert_eq!(dispatched.contains(&alias), present);
            assert_eq!(dispatched.len(), 1 + usize::from(present));
        }
        docs.close().await;
        first.close().await;
    }

    #[test]
    fn long_names_cannot_displace_existing_short_aliases() {
        // The prefix takes 11 bytes, leaving 44 for the stem and 9 for the hash.
        let legacy = format!("{}---___-__-__-____", "_".repeat(27));
        let other = "_".repeat(44);
        let long = format!("{}long00036668", "-".repeat(44));
        let definitions = [&long, &legacy, &other].map(|name| {
            serde_json::from_value(json!({"name":name,"inputSchema":{"type":"object"}})).unwrap()
        });
        let previous = published_mcp_tool_names("docs", "mcp__docs__", &definitions[1..]);
        let names = published_mcp_tool_names("docs", "mcp__docs__", &definitions);
        let alias = format!("mcp__docs__{other}_2b8d5986");
        assert_eq!(previous[legacy.as_str()], alias);
        assert_eq!(shortened_mcp_tool_name("docs", &long, |_| false), alias);
        assert_eq!(names[legacy.as_str()], alias);
        assert_eq!(names[other.as_str()], previous[other.as_str()]);
        assert_ne!(names[long.as_str()], alias);
        assert_eq!(names.values().collect::<BTreeSet<_>>().len(), names.len());
    }

    #[test]
    fn long_names_preserve_short_aliases_that_needed_a_fallback() {
        let short = format!("{}___-___--___--__-", "_".repeat(27));
        let other = "_".repeat(44);
        let literal = format!("{other}_71c32d18");
        let long = format!("{}long00161436", "-".repeat(44));
        let definitions = [&long, &short, &other, &literal].map(|name| {
            serde_json::from_value(json!({"name":name,"inputSchema":{"type":"object"}})).unwrap()
        });
        let previous = published_mcp_tool_names("docs", "mcp__docs__", &definitions[1..]);
        let alias = format!("mcp__docs__{other}_0fc288a0");
        assert_eq!(previous[short.as_str()], alias);
        assert_eq!(shortened_mcp_tool_name("docs", &long, |_| false), alias);
        let names = published_mcp_tool_names("docs", "mcp__docs__", &definitions);
        for (raw, name) in previous {
            assert_eq!(names[raw], name);
        }
        assert_ne!(names[long.as_str()], alias);
        assert_eq!(names.values().collect::<BTreeSet<_>>().len(), names.len());
    }

    #[test]
    fn generated_mcp_aliases_cannot_displace_literal_short_names() {
        let server = "docs";
        let prefix = "mcp__docs__";
        let fallback = shortened_mcp_tool_name(server, "A😀B", |_| false);
        let second_literal = fallback.strip_prefix(prefix).unwrap();
        let mut definitions: Vec<rmcp::model::Tool> =
            ["A😀B", "A__B", "A__B_aacfb663", second_literal]
                .map(|name| {
                    serde_json::from_value(json!({"name":name,"inputSchema":{"type":"object"}}))
                        .unwrap()
                })
                .into();
        let assigned = |definitions: &[rmcp::model::Tool]| {
            published_mcp_tool_names(server, prefix, definitions)
                .into_iter()
                .map(|(raw, name)| (raw.to_owned(), name))
                .collect::<BTreeMap<_, _>>()
        };
        let names = assigned(&definitions);
        assert_eq!(names.len(), 4);
        assert_eq!(names.values().collect::<BTreeSet<_>>().len(), names.len());
        assert!(
            names
                .values()
                .all(|name| name.len() <= MAX_MCP_TOOL_NAME_LENGTH)
        );
        assert_eq!(names["A__B_aacfb663"], "mcp__docs__A__B_aacfb663");
        assert_eq!(names[second_literal], fallback);
        definitions.reverse();
        assert_eq!(assigned(&definitions), names);
    }

    #[test]
    fn legacy_exclusion_names_preserve_the_previous_collision_suffixes() {
        let definitions = ["A😀B", "A_B"].map(|name| {
            serde_json::from_value(json!({"name":name,"inputSchema":{"type":"object"}})).unwrap()
        });
        let names = mcp_tool_names("docs", "mcp__docs__", &definitions);
        assert_eq!(names["A😀B"].published, "mcp__docs__A__B");
        assert_eq!(names["A_B"].published, "mcp__docs__A_B");
        assert_eq!(
            names["A😀B"].legacy.as_deref(),
            Some("mcp__docs__A_B_aacfb663")
        );
        assert_eq!(
            names["A_B"].legacy.as_deref(),
            Some("mcp__docs__A_B_6c1908f9")
        );
    }

    #[test]
    fn mcp_tool_name_limit_counts_utf16_units_before_shortening() {
        let at_limit = format!("{}a", "😀".repeat(26));
        let over_limit = "😀".repeat(27);
        let definitions: [rmcp::model::Tool; 2] = [&at_limit, &over_limit].map(|name| {
            serde_json::from_value(json!({"name": name, "inputSchema": {"type": "object"}}))
                .unwrap()
        });

        let names = published_mcp_tool_names("docs", "mcp__docs__", &definitions);
        assert_eq!(
            names[at_limit.as_str()],
            format!("mcp__docs__{}a", "_".repeat(52))
        );
        assert_eq!(
            names[over_limit.as_str()],
            format!("mcp__docs__{}_133608df", "_".repeat(44))
        );
    }

    #[test]
    fn mcp_auxiliary_names_fit_the_registry_limit() {
        let server = "s".repeat(54);
        let prefix = format!("mcp__{server}__");
        let reader = mcp_auxiliary_tool_name(&server, &prefix, "read_resource", "_resource", &[]);
        assert_eq!(reader.logical, format!("{prefix}read_resource"));
        assert_eq!(
            reader.published,
            "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5ef8d296"
        );
        let prompt = mcp_auxiliary_tool_name("docs", "mcp__docs__", "get_prompt", "_prompt", &[]);
        assert_eq!(prompt.logical, "mcp__docs__get_prompt");
        assert_eq!(prompt.published, prompt.logical);
    }

    #[test]
    fn normalizes_mcp_names_and_preserves_configuration_defaults() {
        assert_eq!(normalize("docs-search/read.file"), "docs_search_read_file");
        let config: ServerConfig =
            serde_json::from_value(json!({"command":"server","args":["--stdio"]})).unwrap();
        assert_eq!(config.command.as_deref(), Some("server"));
        assert_eq!(config.enabled, None);
        assert!(config.tool_exposure.is_empty());
    }
    #[tokio::test]
    async fn resolves_environment_and_bounded_credential_commands() {
        assert!(!resolve_value("${PATH}").await.unwrap().is_empty());
        assert!(
            resolve_value("${PI_RS_MISSING_FIXTURE_ENVIRONMENT}")
                .await
                .is_err()
        );
        #[cfg(unix)]
        assert_eq!(resolve_value("!printf fixture").await.unwrap(), "fixture");
    }
}

#[cfg(test)]
#[path = "mcp_http_startup_tests.rs"]
mod http_startup_tests;

#[cfg(test)]
#[path = "mcp_cancellation_tests.rs"]
mod cancellation_tests;
