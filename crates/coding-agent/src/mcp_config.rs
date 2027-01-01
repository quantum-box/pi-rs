//! MCP configuration overlay and command-line management.
use super::{Cli, config, output};
use clap::Subcommand;
use pi_rs::{
    CancellationToken, Error, ExtensionUi, Result, UiComponentAction, UiComponentSpan, UiRequest,
    UiResponse,
};
use pi_rs_coding_agent::mcp::{McpExtension, McpStartupConnection, ServerConfig};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Subcommand)]
pub enum McpCommand {
    List {
        /// Print server reports as a single JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Sign in to an HTTP MCP server using OAuth and a browser.
    Login {
        name: String,
        #[arg(short = 'l', long)]
        local: bool,
        /// Maximum time in seconds for OAuth sign-in.
        #[arg(long, default_value = "300")]
        timeout: f64,
        /// Pre-registered client ID. Omit for dynamic registration.
        #[arg(long)]
        client_id: Option<String>,
        /// Environment variable containing the confidential client secret.
        #[arg(long, requires = "client_id")]
        client_secret_env: Option<String>,
        /// HTTPS client metadata document used when the server supports URL-based client IDs.
        #[arg(long, conflicts_with_all = ["client_id", "client_secret_env"])]
        client_metadata_url: Option<String>,
        /// Requested OAuth scope. May be specified more than once.
        #[arg(long = "scope")]
        scopes: Vec<String>,
    },
    Logout {
        name: String,
        #[arg(short = 'l', long)]
        local: bool,
    },
    Add {
        name: String,
        #[arg(short = 'l', long)]
        local: bool,
        #[arg(long)]
        url: Option<String>,
        #[arg(long)]
        cwd: Option<PathBuf>,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        bearer_token_env_var: Option<String>,
        /// Authenticate with credentials saved by mcp login.
        #[arg(long)]
        oauth: bool,
        #[command(flatten)]
        oauth_client: Box<McpOAuthAddOptions>,
        #[arg(long, value_parser = ["direct", "deferred", "codemode", "hidden"])]
        exposure: Option<String>,
        #[arg(long = "env")]
        environment: Vec<String>,
        /// Stdio command and arguments. Options after the command are passed through.
        #[arg(trailing_var_arg = true)]
        command: Vec<String>,
    },
    Remove {
        name: String,
        #[arg(short = 'l', long)]
        local: bool,
    },
    /// Answer an MCP App's page: one JSON request on stdin, one JSON answer on stdout.
    #[command(hide = true)]
    App { name: String },
}

#[derive(Clone, clap::Args)]
pub struct McpOAuthAddOptions {
    /// Pre-registered OAuth client ID.
    #[arg(long)]
    oauth_client_id: Option<String>,
    /// OAuth client secret or reference such as '${CLIENT_SECRET}' or '!command'.
    #[arg(long)]
    oauth_client_secret: Option<String>,
    /// Fixed loopback OAuth callback port.
    #[arg(long)]
    oauth_callback_port: Option<u16>,
    /// Client name sent during dynamic registration.
    #[arg(long)]
    oauth_client_name: Option<String>,
    /// OAuth client registration mode.
    #[arg(long, value_parser = ["auto", "cimd", "dcr"])]
    oauth_client_registration: Option<String>,
}

pub fn configurations(args: &Cli) -> Result<BTreeMap<String, Value>> {
    Ok(configurations_with_project_scope(args, ConfigurationRead::Runtime)?.0)
}

type ScopedConfigurations = (
    BTreeMap<String, Value>,
    BTreeSet<String>,
    BTreeSet<String>,
    Vec<String>,
    Vec<String>,
);

fn valid_server_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConfigurationRead {
    Runtime,
    Share,
    Report,
    TextReport,
}

impl ConfigurationRead {
    fn validates_file_shape(self) -> bool {
        self != Self::Runtime
    }
}

fn validate_mcp_file_fields(
    file: &Value,
    path: &std::path::Path,
    mode: ConfigurationRead,
    errors: &mut Vec<String>,
) {
    if mode.validates_file_shape()
        && file
            .get("mcpServers")
            .is_some_and(|value| !value.is_object())
    {
        errors.push(format!("{}: mcpServers must be an object", path.display()));
    }
    if matches!(
        mode,
        ConfigurationRead::Report | ConfigurationRead::TextReport
    ) && file
        .get("autoEnableCodemode")
        .is_some_and(|value| !value.is_boolean())
    {
        errors.push(format!(
            "{}: autoEnableCodemode must be a boolean",
            path.display()
        ));
    }
}

pub(super) fn mcp_enabled(args: &Cli) -> Result<bool> {
    Ok(!args.no_mcp && super::resource_paths::builtin_enabled(args, "builtin:mcp")?)
}

fn configurations_with_project_scope(
    args: &Cli,
    mode: ConfigurationRead,
) -> Result<ScopedConfigurations> {
    configurations_with_project_scope_at(args, mode, &config::agent_dir())
}

fn configurations_with_project_scope_at(
    args: &Cli,
    mode: ConfigurationRead,
    user_dir: &Path,
) -> Result<ScopedConfigurations> {
    let validate_shape = mode.validates_file_shape();
    if !mcp_enabled(args)? {
        return Ok((
            BTreeMap::new(),
            BTreeSet::new(),
            BTreeSet::new(),
            Vec::new(),
            Vec::new(),
        ));
    }
    let mut configuration_errors = Vec::new();
    let user_path = user_dir.join("mcp.json");
    let user = match config::read_object(&user_path) {
        Ok(user) => user,
        Err(_) if validate_shape => {
            configuration_errors.push(format!(
                "{}: could not read or parse MCP configuration",
                user_path.display()
            ));
            Default::default()
        }
        Err(error) => return Err(error),
    };
    validate_mcp_file_fields(&user, &user_path, mode, &mut configuration_errors);
    let mut servers = user
        .get("mcpServers")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if mode == ConfigurationRead::Report {
        servers.retain(|name, value| {
            if !valid_server_name(name) || report_server_config(value).is_none() {
                configuration_errors.push(format!(
                    "{}: invalid MCP server configuration for {name}",
                    user_path.display()
                ));
                false
            } else {
                true
            }
        });
    }
    let mut order: Vec<_> = servers.keys().cloned().collect();
    let mut project_definitions = BTreeSet::new();
    let mut project_overrides = BTreeSet::new();
    if args.trusted {
        let project_path = args.project_directory().join(".pi/mcp.json");
        let project = match config::read_project_mcp(args) {
            Ok(project) => project,
            Err(_) if validate_shape => {
                configuration_errors.push(format!(
                    "{}: could not read or parse MCP configuration",
                    project_path.display()
                ));
                Default::default()
            }
            Err(error) => return Err(error),
        };
        validate_mcp_file_fields(&project, &project_path, mode, &mut configuration_errors);
        if let Some(entries) = project.get("mcpServers").and_then(Value::as_object) {
            let mut entries = entries.clone();
            if mode == ConfigurationRead::Report {
                entries.retain(|name, entry| {
                    let full = ["command", "url", "type"]
                        .iter()
                        .any(|key| entry.get(*key).is_some());
                    if !valid_server_name(name)
                        || !entry.is_object()
                        || (full && report_server_config(entry).is_none())
                    {
                        configuration_errors.push(format!(
                            "{}: invalid MCP server configuration for {name}",
                            project_path.display()
                        ));
                        false
                    } else {
                        true
                    }
                });
            }
            order.extend(
                entries
                    .keys()
                    .filter(|name| !servers.contains_key(*name))
                    .cloned(),
            );
            project_definitions.extend(
                entries
                    .iter()
                    .filter(|(_, entry)| defines_project_server(entry))
                    .map(|(name, _)| name.clone()),
            );
            project_overrides.extend(
                entries
                    .keys()
                    .filter(|name| !project_definitions.contains(*name))
                    .cloned(),
            );
            merge_project_servers(&mut servers, &entries)?;
        }
    }
    Ok((
        servers.into_iter().collect(),
        project_definitions,
        project_overrides,
        order,
        configuration_errors,
    ))
}

fn defines_project_server(entry: &Value) -> bool {
    ["command", "url", "type"]
        .iter()
        .any(|key| entry.get(*key).is_some())
}

#[cfg(unix)]
pub(super) fn project_mcp_requires_approval(
    args: &Cli,
    workspace: &Path,
    user_dir: &Path,
) -> Result<bool> {
    let user_settings = user_dir.join("settings.json");
    let mut prospective = args.clone();
    prospective.workspace = workspace.to_owned();
    prospective.settings = config::Settings::load_from_paths(workspace, false, &user_settings)?;
    let enabled_without_project = mcp_enabled(&prospective)?;
    prospective.settings = config::Settings::load_from_paths(workspace, true, &user_settings)?;
    prospective.trusted = true;
    let (servers, definitions, overrides, _, _) =
        configurations_with_project_scope_at(&prospective, ConfigurationRead::Runtime, user_dir)?;

    for (name, value) in servers {
        // Project settings can enable MCP as a whole, including user servers
        // that have no entry or override in the project MCP configuration.
        if enabled_without_project && !definitions.contains(&name) && !overrides.contains(&name) {
            continue;
        }
        let server: ServerConfig = serde_json::from_value(value)?;
        if server.enabled != Some(false)
            && (server.command.is_some()
                || server.transport.as_deref() == Some("stdio")
                || (server.url.is_some()
                    && server
                        .headers
                        .values()
                        .any(|value| pi_rs_coding_agent::mcp::credential_command(value).is_some())))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn merge_project_servers(
    servers: &mut serde_json::Map<String, Value>,
    entries: &serde_json::Map<String, Value>,
) -> Result<()> {
    const OVERRIDE_KEYS: &[&str] = &["enabled", "exposure", "toolExposure", "oauth"];
    for (name, entry) in entries {
        if entry.get("auth").is_some() {
            return Err(Error::Config(format!(
                "project MCP server {name} cannot use auth.provider"
            )));
        }
        if !defines_project_server(entry)
            && let (Some(base), Some(overlay)) = (
                servers.get_mut(name).and_then(Value::as_object_mut),
                entry.as_object(),
            )
        {
            if let Some(key) = overlay
                .keys()
                .find(|key| !OVERRIDE_KEYS.contains(&key.as_str()))
            {
                return Err(Error::Config(format!(
                    "project MCP server {name} override has unsupported field {key}"
                )));
            }
            for (key, value) in overlay {
                if !valid_override_value(key, value) {
                    return Err(Error::Config(format!(
                        "project MCP server {name} override has invalid field {key}"
                    )));
                }
            }
            let mut candidate = base.clone();
            candidate.extend(overlay.clone());
            for key in OVERRIDE_KEYS {
                if !overlay.contains_key(*key) {
                    // Preserve serde's existing global Option semantics while
                    // validating non-null inherited values before enabling.
                    if *key == "oauth"
                        || (matches!(*key, "enabled" | "exposure")
                            && candidate.get(*key).is_some_and(Value::is_null))
                    {
                        continue;
                    }
                }
                if candidate
                    .get(*key)
                    .is_some_and(|value| !valid_override_value(key, value))
                {
                    return Err(Error::Config(format!(
                        "project MCP server {name} merged configuration has invalid field {key}"
                    )));
                }
            }
            let config: ServerConfig =
                serde_json::from_value(Value::Object(candidate)).map_err(|_| {
                    Error::Config(format!("project MCP server {name} override is invalid"))
                })?;
            if let Some(pi_rs_coding_agent::mcp_auth::OAuthSetting::Client(client)) = &config.oauth {
                pi_rs_coding_agent::mcp_auth::validate_oauth_client_settings(client).map_err(
                    |_| {
                        Error::Config(format!(
                            "project MCP server {name} override has invalid OAuth settings"
                        ))
                    },
                )?;
            }
            if matches!(
                config.oauth,
                Some(pi_rs_coding_agent::mcp_auth::OAuthSetting::Client(_))
                    | Some(pi_rs_coding_agent::mcp_auth::OAuthSetting::Enabled(true))
            ) && config.command.is_some()
            {
                return Err(Error::Config(format!(
                    "project MCP server {name} OAuth requires an HTTP server"
                )));
            }
            for (key, value) in overlay {
                base.insert(key.clone(), value.clone());
            }
            continue;
        }
        servers.insert(name.clone(), entry.clone());
    }
    Ok(())
}

#[derive(Clone)]
struct LoginSnapshot {
    server: ServerConfig,
    project_definition: bool,
    project_oauth_override: bool,
}

fn login_snapshot(
    user: &Value,
    project: Option<&Value>,
    name: &str,
    local: bool,
) -> Result<LoginSnapshot> {
    let mut servers = user
        .get("mcpServers")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut project_definition = false;
    let mut project_oauth_override = false;
    if let Some(entries) = project
        .and_then(|value| value.get("mcpServers"))
        .and_then(Value::as_object)
    {
        if let Some(entry) = entries.get(name) {
            project_definition = ["command", "url", "type"]
                .iter()
                .any(|key| entry.get(*key).is_some());
            project_oauth_override = !project_definition && entry.get("oauth").is_some();
        }
        merge_project_servers(&mut servers, entries)?;
    }
    if local && !project_definition {
        return Err(Error::Config(format!(
            "MCP server {name} is not configured in the trusted project"
        )));
    }
    let value = servers
        .get(name)
        .ok_or_else(|| Error::Config("MCP server is not configured".into()))?;
    Ok(LoginSnapshot {
        server: serde_json::from_value(value.clone())?,
        project_definition,
        project_oauth_override,
    })
}

fn same_login_auth(before: &LoginSnapshot, after: &LoginSnapshot) -> bool {
    let a = &before.server;
    let b = &after.server;
    let auth_header = |server: &ServerConfig| {
        server
            .headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    before.project_definition == after.project_definition
        && before.project_oauth_override == after.project_oauth_override
        && a.url == b.url
        && a.command == b.command
        && a.transport == b.transport
        && a.enabled == b.enabled
        && a.oauth == b.oauth
        && a.auth == b.auth
        && auth_header(a) == auth_header(b)
}

fn valid_override_value(key: &str, value: &Value) -> bool {
    match key {
        "enabled" => value.is_boolean(),
        "exposure" => valid_exposure(value),
        "toolExposure" => value
            .as_object()
            .is_some_and(|tools| tools.values().all(valid_exposure)),
        "oauth" => valid_oauth(value),
        _ => false,
    }
}

fn valid_exposure(value: &Value) -> bool {
    value.as_str().is_some_and(|value| {
        matches!(
            value,
            "direct" | "deferred" | "codemode" | "codemode-deferred" | "hidden" | "off"
        )
    })
}

fn valid_oauth(value: &Value) -> bool {
    // Serde treats null in an optional member as absent, but Pi validates
    // explicitly supplied OAuth fields and rejects null values.
    if value
        .as_object()
        .is_some_and(|fields| fields.values().any(Value::is_null))
    {
        return false;
    }
    valid_inherited_oauth(value)
}

fn valid_inherited_oauth(value: &Value) -> bool {
    use pi_rs_coding_agent::mcp_auth::{OAuthSetting, validate_oauth_client_settings};
    match serde_json::from_value::<OAuthSetting>(value.clone()) {
        Ok(OAuthSetting::Enabled(_)) => true,
        Ok(OAuthSetting::Client(client)) => validate_oauth_client_settings(&client).is_ok(),
        Err(_) => false,
    }
}

pub fn auto_enable_codemode(args: &Cli) -> Result<bool> {
    let mut value = true;
    let user = config::read_object(&config::agent_dir().join("mcp.json"))?;
    let project = args.trusted.then(|| config::read_project_mcp(args)).transpose()?;
    for document in std::iter::once(user).chain(project) {
        if let Some(setting) = document.get("autoEnableCodemode") {
            value = setting
                .as_bool()
                .ok_or_else(|| Error::Config("autoEnableCodemode must be a boolean".into()))?;
        }
    }
    Ok(value)
}

#[derive(Default)]
pub(super) struct Discovery {
    pub connected: Vec<Arc<McpExtension>>,
    pub background: BTreeMap<String, BackgroundDiscovery>,
    pub sign_in: Vec<PendingSignIn>,
    pub skipped_disabled: BTreeSet<String>,
    pub inspection: Vec<Inspection>,
    pub configured_namespaces: BTreeSet<String>,
    failed: bool,
}

pub(super) const STARTUP_WAIT_LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Default)]
pub(super) struct StartupExposure {
    pub direct: bool,
    pub codemode: bool,
    pub deferred: bool,
}

impl StartupExposure {
    pub fn from_config(config: &ServerConfig) -> Self {
        let mut exposure = Self::default();
        for value in std::iter::once(config.exposure.as_deref().unwrap_or("codemode"))
            .chain(config.tool_exposure.values().map(String::as_str))
        {
            match value {
                "codemode" | "codemode-deferred" => exposure.codemode = true,
                "deferred" => exposure.deferred = true,
                "hidden" | "off" => {}
                _ => exposure.direct = true,
            }
        }
        exposure
    }
}

pub(super) type BackgroundResult = std::result::Result<Arc<McpExtension>, Arc<Error>>;

pub(super) struct BackgroundDiscovery {
    pub namespace: pi_rs::PendingToolNamespace,
    pub config: ServerConfig,
    // A declared server can be replaced while this attempt is still running.
    pub(super) declaration: Option<Value>,
    pub(super) reconnecting: bool,
    exposure_override: Option<String>,
    outcome: tokio::sync::watch::Receiver<Option<BackgroundResult>>,
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl BackgroundDiscovery {
    fn start(
        args: Cli,
        name: String,
        config: ServerConfig,
        interactive: bool,
        wait_for_close: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Self {
        let task_config = config.clone();
        Self::spawn(name.clone(), config, false, move |startup| async move {
            let result = async {
                wait_for_close.await?;
                connect_for_discovery(&args, &name, &task_config, None, Some(startup)).await
            }
            .await;
            if let Err(error) = &result
                && !matches!(error, Error::Cancelled)
                && !(interactive && matches!(error, Error::AuthorizationRequired { .. }))
            {
                eprintln!("MCP {name}: {}", startup_diagnostic(&name, error));
            }
            result
        })
    }

    pub(super) fn reconnect(
        args: Cli,
        name: String,
        config: ServerConfig,
        wait_for_close: impl std::future::Future<Output = Result<()>> + Send + 'static,
    ) -> Self {
        let task_config = config.clone();
        Self::spawn(name.clone(), config, true, |startup| async move {
            wait_for_close.await?;
            connect_for_discovery(&args, &name, &task_config, None, Some(startup)).await
        })
    }

    pub(super) fn spawn<F>(
        name: String,
        config: ServerConfig,
        reconnecting: bool,
        connect: impl FnOnce(Arc<McpStartupConnection>) -> F + Send + 'static,
    ) -> Self
    where
        F: std::future::Future<Output = Result<McpExtension>> + Send + 'static,
    {
        let namespace = pi_rs::PendingToolNamespace::new(
            pi_rs_coding_agent::mcp::tool_namespace(&name),
            vec![name],
        );
        let task_namespace = namespace.clone();
        let (sender, outcome) = tokio::sync::watch::channel(None);
        let cancel = CancellationToken::new();
        let cancelled = cancel.clone();
        let task = tokio::spawn(async move {
            if let Some(result) = connect_until_cancelled(&cancelled, connect).await {
                let result =
                    result.map(|server| Arc::new(server.with_startup_namespace(task_namespace)));
                sender.send_replace(Some(result.map_err(Arc::new)));
            }
        });
        Self {
            namespace,
            config,
            declaration: None,
            reconnecting,
            exposure_override: None,
            outcome,
            cancel,
            task: Some(task),
        }
    }

    pub fn set_exposure(&mut self, exposure: &str) {
        self.config.exposure = Some(exposure.into());
        self.exposure_override = Some(exposure.into());
    }

    pub fn result(&self) -> Option<BackgroundResult> {
        let result = self.outcome.borrow().clone();
        let result = result.or_else(|| {
            if self.outcome.has_changed().is_ok() {
                return None;
            }
            Some(self.outcome.borrow().clone().unwrap_or_else(|| {
                Err(Arc::new(Error::Config(
                    "MCP startup task ended unexpectedly".into(),
                )))
            }))
        });
        result.map(|result| {
            result.map(|server| match &self.exposure_override {
                Some(exposure) => Arc::new(server.with_exposure(exposure.clone())),
                None => server,
            })
        })
    }

    pub fn readiness(&self) -> impl std::future::Future<Output = ()> + Send + use<> {
        let mut outcome = self.outcome.clone();
        async move {
            let _ = outcome.wait_for(Option::is_some).await;
        }
    }

    pub fn direct_readiness(&self) -> Option<impl std::future::Future<Output = ()> + Send + use<>> {
        StartupExposure::from_config(&self.config)
            .direct
            .then(|| self.readiness())
    }

    pub(super) fn close(mut self) -> impl Future<Output = ()> + Send {
        self.cancel.cancel();
        let task = self.task.take().expect("MCP startup task");
        async move {
            let _ = task.await;
            if let Some(Ok(server)) = self.result() {
                server.close_unpublished().await;
            }
        }
    }
}

impl Drop for BackgroundDiscovery {
    fn drop(&mut self) {
        if self.task.is_some() {
            // Let the startup task run its cleanup even when its observer is
            // dropped. Explicit shutdown still joins it in close().
            self.cancel.cancel();
        }
    }
}

// Keep transport URLs, credential values and server-supplied errors out of the manager.
pub(super) fn startup_diagnostic(name: &str, error: &Error) -> &'static str {
    match error {
        Error::AuthorizationRequired { .. } => "MCP server requires sign-in.",
        Error::Io(error) => match error.kind() {
            std::io::ErrorKind::NotFound => {
                "The MCP executable or working directory was not found."
            }
            std::io::ErrorKind::PermissionDenied => {
                "Permission denied while starting the MCP server."
            }
            _ => "An I/O error occurred while connecting to the MCP server.",
        },
        Error::Config(message) => {
            let prefix = format!("MCP {name} ");
            let stage = message.strip_prefix(&prefix).unwrap_or(message);
            if stage == "Previous MCP connection did not close in time." {
                "Previous MCP connection did not close in time."
            } else if stage.starts_with("initialization timed out") {
                "MCP initialization timed out."
            } else if stage.starts_with("initialization failed") {
                "The MCP server could not complete initialization."
            } else if stage.starts_with("tool discovery timed out") {
                "MCP tool discovery timed out."
            } else if stage.starts_with("tool discovery failed") {
                "The MCP server did not return its tool list."
            } else if stage.starts_with("OAuth connection failed")
                || stage.starts_with("provider authentication failed")
            {
                "Authentication failed while connecting to the MCP server."
            } else {
                "MCP connection setup failed. Check the server configuration."
            }
        }
        _ => "MCP server connection failed.",
    }
}

#[derive(Clone)]
pub(super) struct PendingSignIn {
    pub name: String,
    pub config: ServerConfig,
    pub challenge: Option<String>,
}

fn add_registered_servers(
    servers: &mut BTreeMap<String, Value>,
    registered: &[pi_rs::RegisteredMcpServer],
) {
    let mut namespaces: BTreeSet<_> = servers.keys().map(|name| name.replace('-', "_")).collect();
    for entry in registered {
        if namespaces.insert(entry.server.name.replace('-', "_")) {
            servers.insert(entry.server.name.clone(), entry.server.config.clone());
        }
    }
}

pub(super) fn registered_configurations(
    args: &Cli,
    registered: &[pi_rs::RegisteredMcpServer],
) -> Result<BTreeMap<String, Value>> {
    let mut servers = configurations(args)?;
    if mcp_enabled(args)? {
        add_registered_servers(&mut servers, registered);
    }
    Ok(servers)
}

pub(super) async fn discover(
    args: &Cli,
    report: bool,
    interactive: bool,
    share_services: Option<&super::runtime::ShareServices<'_>>,
    foreground_extensions: &BTreeSet<&str>,
) -> Result<Discovery> {
    if !mcp_enabled(args)? {
        return Ok(Discovery::default());
    }
    let require_complete = share_services.is_some();
    let mode = if require_complete {
        ConfigurationRead::Share
    } else if report {
        ConfigurationRead::TextReport
    } else {
        ConfigurationRead::Runtime
    };
    let (servers, project, overrides, _, configuration_errors) =
        configurations_with_project_scope(args, mode)?;
    let inspection = inspection_entries(&servers, &project, &overrides);
    let configured_namespaces: BTreeSet<_> =
        servers.keys().map(|name| name.replace('-', "_")).collect();
    let mut discovery = discover_servers(
        args,
        servers,
        share_services,
        configuration_errors,
        DiscoveryOptions {
            report,
            interactive,
            declared: false,
            allow_background: !report && !require_complete,
            foreground_extensions,
        },
        |_| std::future::ready(Ok(())),
    )
    .await?;
    discovery.configured_namespaces = configured_namespaces;
    discovery.inspection = inspection;
    Ok(discovery)
}

pub(super) async fn discover_registered<F>(
    args: &Cli,
    registered: &[pi_rs::RegisteredMcpServer],
    configured_namespaces: &BTreeSet<String>,
    interactive: bool,
    share_services: Option<&super::runtime::ShareServices<'_>>,
    allow_background: bool,
    wait_for_close: impl Fn(&str) -> F,
) -> Result<Discovery>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    if !mcp_enabled(args)? {
        return Ok(Discovery::default());
    }
    let servers = effective_registered_configs(registered, configured_namespaces);
    discover_servers(
        args,
        servers,
        share_services,
        Vec::new(),
        DiscoveryOptions {
            report: false,
            interactive,
            declared: true,
            allow_background: allow_background && share_services.is_none(),
            foreground_extensions: &BTreeSet::new(),
        },
        wait_for_close,
    )
    .await
}

pub(super) fn effective_registered_configs(
    registered: &[pi_rs::RegisteredMcpServer],
    configured_namespaces: &BTreeSet<String>,
) -> BTreeMap<String, Value> {
    registered
        .iter()
        .filter(|entry| !configured_namespaces.contains(&entry.server.name.replace('-', "_")))
        .map(|entry| (entry.server.name.clone(), entry.server.config.clone()))
        .collect()
}

pub(super) fn registered_inspection(
    args: &Cli,
    registered: &[pi_rs::RegisteredMcpServer],
    configured_namespaces: &BTreeSet<String>,
) -> Result<Vec<Inspection>> {
    if !mcp_enabled(args)? {
        return Ok(Vec::new());
    }
    let servers = effective_registered_configs(registered, configured_namespaces);
    let mut inspection = inspection_entries(&servers, &BTreeSet::new(), &BTreeSet::new());
    for entry in &mut inspection {
        entry.scope = InspectionScope::Extension;
        if entry.status == "disconnected"
            && (args
                .disable_extension
                .contains(&format!("mcp-{}", entry.name.replace('-', "_")))
                || uses_host_mcp_credentials(&servers[&entry.name]))
        {
            entry.status = "disabled";
        }
    }
    Ok(inspection)
}

fn uses_host_mcp_credentials(config: &Value) -> bool {
    let reference = |value: &Value| {
        value
            .as_str()
            .is_some_and(|value| value.starts_with('!') || value.contains("${"))
    };
    config.get("auth").is_some()
        || ["headers", "env"].iter().any(|field| {
            config[*field]
                .as_object()
                .is_some_and(|values| values.values().any(reference))
        })
        || reference(&config["oauth"]["clientSecret"])
}

struct DiscoveryOptions<'a> {
    report: bool,
    interactive: bool,
    declared: bool,
    allow_background: bool,
    foreground_extensions: &'a BTreeSet<&'a str>,
}

async fn discover_servers<F>(
    args: &Cli,
    servers: BTreeMap<String, Value>,
    share_services: Option<&super::runtime::ShareServices<'_>>,
    configuration_errors: Vec<String>,
    DiscoveryOptions {
        report,
        interactive,
        declared,
        allow_background,
        foreground_extensions,
    }: DiscoveryOptions<'_>,
    wait_for_close: impl Fn(&str) -> F,
) -> Result<Discovery>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let require_complete = share_services.is_some();
    if !configuration_errors.is_empty() && require_complete {
        return Err(Error::Config(format!(
            "Invalid MCP configuration for Radius share: {}",
            configuration_errors.join("\n"),
        )));
    }
    let mut discovery = Discovery::default();
    let mut failed = report && !configuration_errors.is_empty();
    if report {
        for error in configuration_errors {
            eprintln!("config error: {error}");
        }
    }
    let mut normalized = BTreeSet::new();
    let mut pending = Vec::new();
    for (name, value) in servers {
        let normalized_name = name.replace('-', "_");
        if require_complete || declared {
            let id = format!("mcp-{normalized_name}");
            if args.disable_extension.contains(&id) {
                discovery.skipped_disabled.insert(id);
                continue;
            }
            if value["enabled"] == false {
                continue;
            }
            if !valid_server_name(&name) || report_server_config(&value).is_none() {
                failed = true;
                eprintln!("MCP {name}: invalid configuration");
                continue;
            }
        }
        if declared && uses_host_mcp_credentials(&value) {
            failed = true;
            eprintln!(
                "MCP {name}: host credential references require an explicit MCP configuration"
            );
            continue;
        }
        if !normalized.insert(normalized_name.clone()) {
            failed = true;
            if report {
                output(
                    json!({"type":"mcp_server","name":name,"status":"invalid","error":"server name collides after normalization"}),
                );
            } else {
                eprintln!("MCP {name}: server name collides after normalization");
            }
            continue;
        }
        let declaration = (declared && allow_background).then(|| value.clone());
        let config = match serde_json::from_value::<ServerConfig>(value) {
            Ok(config) => config,
            Err(error) => {
                failed = true;
                if report {
                    output(
                        json!({"type":"mcp_server","name":name,"status":"invalid","error":error.to_string()}),
                    );
                } else {
                    eprintln!("MCP {name}: invalid configuration");
                }
                continue;
            }
        };
        if config.enabled == Some(false) {
            if report {
                output(json!({"type":"mcp_server","name":name,"status":"disabled"}));
            }
            continue;
        }
        let wait_for_close = wait_for_close(&name);
        if allow_background {
            let id = format!("mcp-{normalized_name}");
            if args.disable_extension.contains(&id) {
                discovery.skipped_disabled.insert(id);
                continue;
            }
            if !foreground_extensions.contains(id.as_str()) {
                let mut attempt = BackgroundDiscovery::start(
                    args.clone(),
                    name.clone(),
                    config,
                    interactive,
                    wait_for_close,
                );
                attempt.declaration = declaration;
                discovery.background.insert(name, attempt);
                continue;
            }
        }
        let args = args.clone();
        pending.push(async move {
            let result = async {
                wait_for_close.await?;
                connect_for_discovery(&args, &name, &config, share_services, None).await
            }
            .await;
            (name, config, result)
        });
    }
    for (name, config, result) in futures_util::future::join_all(pending).await {
        match result {
            Ok(extension) => {
                if report {
                    output(
                        json!({"type":"mcp_server","name":name,"status":"connected","tools":extension.tool_count(),"description":extension.description}),
                    );
                }
                discovery.connected.push(Arc::new(extension));
            }
            Err(Error::AuthorizationRequired { challenge, .. }) if interactive => {
                discovery.sign_in.push(PendingSignIn {
                    name,
                    config,
                    challenge,
                });
            }
            Err(error) => {
                failed = true;
                if report {
                    output(
                        json!({"type":"mcp_server","name":name,"status":"error","error":error.to_string()}),
                    );
                } else {
                    eprintln!("MCP {name}: {error}");
                }
            }
        }
    }
    if require_complete && failed {
        futures_util::future::join_all(discovery.connected.iter().map(|server| server.close()))
            .await;
        return Err(Error::Config(
            "MCP discovery failed while preparing Radius share".into(),
        ));
    }
    discovery.failed = failed;
    Ok(discovery)
}

pub(super) async fn connect(
    args: &Cli,
    name: &str,
    server: &ServerConfig,
    cancel: &CancellationToken,
) -> Result<McpExtension> {
    connect_until_cancelled(cancel, |startup| {
        connect_for_discovery(args, name, server, None, Some(startup))
    })
    .await
    .unwrap_or(Err(Error::Cancelled))
}

async fn connect_until_cancelled<F>(
    cancel: &CancellationToken,
    connect: impl FnOnce(Arc<McpStartupConnection>) -> F,
) -> Option<Result<McpExtension>>
where
    F: Future<Output = Result<McpExtension>>,
{
    let startup = Arc::new(McpStartupConnection::new(cancel.clone()));
    let result = {
        let mut connect = std::pin::pin!(connect(startup.clone()));
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                // HTTP startup handles cancellation and closes any session before returning.
                if startup.initializing_http() {
                    let _ = connect.await;
                }
                None
            }
            result = &mut connect => Some(result),
        }
    };
    if !matches!(&result, Some(Ok(_))) {
        startup.close().await;
    }
    result
}

async fn connect_for_discovery(
    args: &Cli,
    name: &str,
    server: &ServerConfig,
    share_services: Option<&super::runtime::ShareServices<'_>>,
    startup: Option<Arc<McpStartupConnection>>,
) -> Result<McpExtension> {
    use pi_rs_coding_agent::mcp::TokenResolver;
    let resolver: Option<TokenResolver> = server.auth.as_ref().map(|auth| {
        let args = args.clone();
        let provider = auth.provider.clone();
        let share_refresh = share_services.map(|services| services.refresh.clone());
        let cleanup = share_services.map(|services| services.processes.clone());
        Arc::new(move || {
            let mut args = args.clone();
            let provider = provider.clone();
            let share_refresh = share_refresh.clone();
            let cleanup = cleanup.clone();
            Box::pin(async move {
                args.model_keys = super::model_auth::Keys::load_async().await?;
                args.model_profiles = super::model_profiles::Profiles::load(&args.model_keys)?;
                let provider = args.model_profiles.provider(&provider).ok_or_else(|| {
                    Error::Config("MCP auth.provider does not name an installed provider".into())
                })?;
                let endpoint = if args.endpoint_explicit {
                    args.endpoint_for(&provider)
                } else {
                    args.model_profiles.endpoint(&provider)
                };
                let token = match args.model_credential_for(&provider, endpoint) {
                    Some(source) => Some(source.resolve_with_cleanup(cleanup.as_ref()).await?),
                    None => None,
                };
                if token.is_some() || provider != super::Provider::Radius {
                    return Ok(token);
                }
                let gateway =
                    super::radius_auth::Gateway::configured_with_settings(&args.settings)?;
                if gateway.model_endpoint().as_str() != endpoint {
                    return Ok(None);
                }
                let min_validity = std::time::Duration::from_secs(60);
                match share_refresh {
                    Some(refresh) => refresh.access(gateway, min_validity).await,
                    None => gateway.access(min_validity).await,
                }
            }) as futures_util::future::BoxFuture<'static, Result<Option<String>>>
        }) as TokenResolver
    });
    McpExtension::connect_with_startup_tracking(
        name,
        server,
        &args.workspace,
        resolver,
        Some(super::http_proxy::configured_mcp(&args.settings)?),
        share_services.map(|services| &services.processes),
        startup,
    )
    .await
}

fn report_exposure(value: &str) -> &str {
    match value {
        "codemode-deferred" => "codemode",
        "off" => "hidden",
        other => other,
    }
}

fn report_server_config(value: &Value) -> Option<ServerConfig> {
    let config: ServerConfig = serde_json::from_value(value.clone()).ok()?;
    if config.command.is_some() == config.url.is_some()
        || config
            .exposure
            .iter()
            .chain(config.tool_exposure.values())
            .any(|value| !valid_exposure(&json!(value)))
        || config.oauth_client().is_some_and(|client| {
            pi_rs_coding_agent::mcp_auth::validate_oauth_client_settings(client).is_err()
        })
        || config.command.is_some()
            && matches!(
                &config.oauth,
                Some(
                    pi_rs_coding_agent::mcp_auth::OAuthSetting::Enabled(true)
                        | pi_rs_coding_agent::mcp_auth::OAuthSetting::Client(_)
                )
            )
        || config.command.is_some()
            && config
                .transport
                .as_deref()
                .is_some_and(|kind| kind != "stdio")
        || config.command.is_none()
            && config.url.is_some()
            && config
                .transport
                .as_deref()
                .is_some_and(|kind| !matches!(kind, "http" | "streamable-http"))
        || config.url.as_ref().is_some_and(|url| {
            reqwest_mcp::Url::parse(url)
                .ok()
                .is_none_or(|url| !matches!(url.scheme(), "http" | "https"))
        })
    {
        return None;
    }
    Some(config)
}

async fn list_json(args: &Cli) -> Result<()> {
    use std::io::Write;

    let mut errors = Vec::new();
    let (servers, project_definitions, project_overrides, order, config_errors) =
        match configurations_with_project_scope(args, ConfigurationRead::Report) {
            Ok(configurations) => configurations,
            Err(error) => {
                errors.push(error.to_string());
                (
                    BTreeMap::new(),
                    BTreeSet::new(),
                    BTreeSet::new(),
                    Vec::new(),
                    Vec::new(),
                )
            }
        };
    errors.extend(config_errors);
    let global_path = config::agent_dir().join("mcp.json");
    let project_path = std::fs::canonicalize(&args.workspace)
        .unwrap_or_else(|_| args.workspace.clone())
        .join(".pi/mcp.json");
    let mut normalized = BTreeSet::new();
    let mut pending = Vec::new();
    let mut servers = servers;
    for name in order {
        let Some(value) = servers.remove(&name) else {
            continue;
        };
        let project = project_definitions.contains(&name);
        let source = if project { &project_path } else { &global_path };
        if !valid_server_name(&name) {
            errors.push(format!(
                "{}: invalid MCP server name {name}",
                source.display()
            ));
            continue;
        }
        let config = match report_server_config(&value) {
            Some(config) => config,
            None => {
                errors.push(format!(
                    "{}: invalid MCP server configuration for {name}",
                    source.display()
                ));
                continue;
            }
        };
        let transport = if let Some(command) = &config.command {
            if config.args.is_empty() {
                command.clone()
            } else {
                format!("{command} [arguments omitted]")
            }
        } else if let Some(url) = &config.url {
            let Ok(mut parsed) = reqwest_mcp::Url::parse(url) else {
                errors.push(format!("invalid MCP URL for {name}"));
                continue;
            };
            if !matches!(parsed.scheme(), "http" | "https") {
                errors.push(format!("invalid MCP URL for {name}"));
                continue;
            }
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);
            format!("{}/[path omitted]", parsed.origin().ascii_serialization())
        } else {
            errors.push(format!("MCP server {name} requires a command or URL"));
            continue;
        };
        if !normalized.insert(name.replace('-', "_")) {
            errors.push(format!(
                "{}: MCP server {name} collides after normalization",
                source.display()
            ));
            continue;
        }
        let enabled = config.enabled != Some(false);
        let base_exposure =
            report_exposure(config.exposure.as_deref().unwrap_or("codemode")).to_owned();
        let mut report = json!({"name":name,"scope":if project {"project"} else {"global"},"source":source.to_string_lossy(),"enabled":enabled,"exposure":base_exposure,"transport":transport,"state":"disabled","tools":[]});
        if project_overrides.contains(&name) {
            report["override"] = json!(project_path.to_string_lossy());
        }
        let args = args.clone();
        pending.push(async move {
            if !enabled {
                return (report, false);
            }
            match connect(&args, &name, &config, &CancellationToken::new()).await {
                Ok(connection) => {
                    let tools = connection.remote_tool_names();
                    report["state"] = json!("connected");
                    report["tools"] = json!(tools);
                    let changes: serde_json::Map<String, Value> = tools
                        .iter()
                        .filter(|tool| {
                            report_exposure(pi_rs_coding_agent::mcp::tool_exposure(&config, tool))
                                != base_exposure
                        })
                        .map(|tool| {
                            let exposure =
                                report_exposure(pi_rs_coding_agent::mcp::tool_exposure(&config, tool));
                            (tool.clone(), json!(exposure))
                        })
                        .collect();
                    if !changes.is_empty() {
                        report["toolExposure"] = Value::Object(changes);
                    }
                    if connection.offers_resources() {
                        report["resources"] = json!(true);
                    }
                    connection.close().await;
                    (report, false)
                }
                Err(error) => {
                    report["state"] =
                        json!(if matches!(&error, Error::AuthorizationRequired { .. }) {
                            "needs-auth"
                        } else {
                            "failed"
                        });
                    // Transport errors can include URLs or server-supplied text.
                    // Avoid exposing configured credentials in machine-readable output.
                    report["error"] =
                        json!(if matches!(&error, Error::AuthorizationRequired { .. }) {
                            "MCP server requires sign-in"
                        } else {
                            "MCP server connection failed"
                        });
                    (report, true)
                }
            }
        });
    }
    let reports = futures_util::future::join_all(pending).await;
    let failed = !errors.is_empty() || reports.iter().any(|(_, failed)| *failed);
    let mut result = json!({"servers":reports.into_iter().map(|(report, _)| report).collect::<Vec<_>>(),"errors":errors});
    if !args.trusted && project_path.exists() {
        result["note"] = json!(format!(
            "{} is ignored because the project is not trusted.",
            project_path.display()
        ));
    }
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, &result)?;
    writeln!(stdout)?;
    if failed {
        return Err(Error::Config(
            "MCP configuration or connection check failed".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InspectionScope {
    Global,
    Project,
    Override,
    Extension,
}

impl InspectionScope {
    fn label(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Project => "project",
            Self::Override => "global · project override",
            Self::Extension => "extension",
        }
    }
}

#[derive(Clone)]
pub(super) struct Inspection {
    pub name: String,
    status: &'static str,
    exposure: String,
    scope: InspectionScope,
    description: String,
    tools: Vec<String>,
    pub config: Option<ServerConfig>,
    oauth: Option<ManagerAction>,
}

impl Inspection {
    pub(super) fn is_extension(&self) -> bool {
        self.scope == InspectionScope::Extension
    }

    pub(super) fn show_startup_status(&mut self, status: &'static str, diagnostic: Option<&str>) {
        if self.status == "disconnected" {
            self.status = status;
            if let Some(diagnostic) = diagnostic {
                if !self.description.is_empty() {
                    self.description.push('\n');
                }
                self.description.push_str(diagnostic);
            }
        }
    }
}

fn inspection_entries(
    servers: &BTreeMap<String, Value>,
    project: &BTreeSet<String>,
    overrides: &BTreeSet<String>,
) -> Vec<Inspection> {
    servers
        .iter()
        .map(|(name, config)| {
            let parsed = report_server_config(config);
            let status = if parsed.is_none() {
                "invalid"
            } else if config["enabled"] == false {
                "disabled"
            } else {
                "disconnected"
            };
            let scope = if project.contains(name) {
                InspectionScope::Project
            } else if overrides.contains(name) {
                InspectionScope::Override
            } else {
                InspectionScope::Global
            };
            Inspection {
                name: name.clone(),
                status,
                exposure: report_exposure(config["exposure"].as_str().unwrap_or("codemode")).into(),
                scope,
                description: inspection_description(
                    config["description"].as_str().unwrap_or_default(),
                ),
                tools: Vec::new(),
                config: parsed,
                oauth: None,
            }
        })
        .collect()
}

fn inspection_description(description: &str) -> String {
    description
        .lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(512)
        .collect()
}

#[derive(Clone, Copy)]
pub(super) enum ManagerAction {
    Reconnect,
    SetEnabled { enabled: bool, project: bool },
    SetExposure(&'static str),
    SignIn,
    SignOut,
}

pub(super) struct ManagerRequest {
    pub name: String,
    pub config: ServerConfig,
    pub action: ManagerAction,
    scope: InspectionScope,
}

pub(super) fn check_manager_connection(
    args: &Cli,
    registered: &[pi_rs::RegisteredMcpServer],
    name: &str,
    expected: &ServerConfig,
) -> Result<()> {
    let current = if mcp_enabled(args)? {
        manager_server_configuration(configurations(args)?, registered, name)?
    } else {
        None
    };
    if current.as_ref() != Some(expected)
        || args
            .disable_extension
            .contains(&format!("mcp-{}", name.replace('-', "_")))
        || expected.enabled == Some(false)
    {
        return Err(Error::Config(
            "MCP configuration changed. Reload before connecting.".into(),
        ));
    }
    Ok(())
}

fn manager_server_configuration(
    mut configured: BTreeMap<String, Value>,
    registered: &[pi_rs::RegisteredMcpServer],
    name: &str,
) -> Result<Option<ServerConfig>> {
    let current = if let Some(config) = configured.get(name) {
        Some(config.clone())
    } else {
        add_registered_servers(&mut configured, registered);
        let declared = configured.remove(name);
        if declared.as_ref().is_some_and(uses_host_mcp_credentials) {
            return Err(Error::Config(
                "MCP host credential references require an explicit MCP configuration".into(),
            ));
        }
        declared
    };
    Ok(current.map(serde_json::from_value).transpose()?)
}

pub(super) async fn manager_login(
    args: &Cli,
    registered: &[pi_rs::RegisteredMcpServer],
    pending: &PendingSignIn,
    ui: &dyn ExtensionUi,
    cancel: &CancellationToken,
) -> Result<()> {
    use pi_rs_coding_agent::mcp_auth::{CliLoginClient, login_cli_with_precommit};
    check_manager_connection(args, registered, &pending.name, &pending.config)?;
    let url = pending
        .config
        .url
        .as_deref()
        .ok_or_else(|| Error::Config("MCP OAuth requires HTTP".into()))?;
    let (announce, announcement) = tokio::sync::oneshot::channel();
    let announce = std::sync::Mutex::new(Some(announce));
    let (redirect, manual_redirect) = tokio::sync::oneshot::channel();
    let client = CliLoginClient::Interactive {
        settings: pending.config.oauth_client(),
        challenge: pending.challenge.as_deref(),
        manual_redirect,
    };
    let paths = std::iter::once(path(args, false))
        .chain(args.trusted.then(|| path(args, true)))
        .collect();
    let validate_args = args.clone();
    let validate_registered = registered.to_vec();
    let validate = pending.clone();
    let options = super::http_proxy::configured_mcp(&args.settings)?;
    let login_cancel = cancel.child_token();
    let login = login_cli_with_precommit(
        &pending.name,
        url,
        client,
        &[],
        Some(&options),
        tokio::time::Instant::now() + std::time::Duration::from_secs(300),
        &login_cancel,
        |url| {
            if let Some(send) = announce.lock().expect("MCP authorization URL").take() {
                let _ = send.send(url.to_owned());
            }
        },
        paths,
        move || {
            check_manager_connection(
                &validate_args,
                &validate_registered,
                &validate.name,
                &validate.config,
            )
        },
    );
    let present = present_mcp_login(&pending.name, announcement, redirect, ui, &login_cancel);
    tokio::pin!(login, present);
    tokio::select! {
        biased;
        result = &mut login => result,
        delivered = &mut present => {
            if let Err(error) = delivered {
                login_cancel.cancel();
                let result = login.await;
                if matches!(result, Err(Error::Cancelled)) {
                    return Err(error);
                }
                return result;
            }
            login.await
        }
    }
}

async fn present_mcp_login(
    name: &str,
    announcement: tokio::sync::oneshot::Receiver<String>,
    redirect: tokio::sync::oneshot::Sender<reqwest_mcp::Url>,
    ui: &dyn ExtensionUi,
    cancel: &CancellationToken,
) -> Result<()> {
    let authorization = announcement.await.map_err(|_| Error::Cancelled)?;
    let parsed = reqwest_mcp::Url::parse(&authorization)
        .map_err(|_| Error::Config("Invalid MCP authorization URL".into()))?;
    let parameter = |expected| {
        parsed
            .query_pairs()
            .find_map(|(key, value)| (key == expected).then(|| value.into_owned()))
    };
    let state = parameter("state")
        .ok_or_else(|| Error::Config("MCP authorization state is missing".into()))?;
    let callback = parameter("redirect_uri")
        .and_then(|url| reqwest_mcp::Url::parse(&url).ok())
        .ok_or_else(|| Error::Config("MCP authorization callback is missing".into()))?;
    let mut notes = vec!["Open this authorization URL in your browser.".to_owned()];
    notes.extend(
        authorization
            .as_bytes()
            .chunks(64)
            .map(|part| String::from_utf8_lossy(part).into_owned()),
    );
    let displayed = ui
        .request(
            UiRequest::Custom {
                title: format!("Sign in to MCP {name}"),
                lines: notes
                    .into_iter()
                    .map(|text| {
                        vec![UiComponentSpan {
                            text,
                            ..Default::default()
                        }]
                    })
                    .collect(),
                actions: vec![UiComponentAction {
                    key: "enter".into(),
                    value: "paste".into(),
                    label: Some("Paste redirect URL".into()),
                }],
                timeout: None,
            },
            cancel.clone(),
        )
        .await;
    if displayed != Ok(UiResponse::Text("paste".into())) {
        return Err(Error::Cancelled);
    }
    let mut title = "Paste the browser redirect URL";
    loop {
        let answer = ui
            .request(
                UiRequest::Input {
                    title: title.into(),
                    initial_value: None,
                    placeholder: None,
                    timeout: None,
                },
                cancel.clone(),
            )
            .await;
        let Ok(UiResponse::Text(value)) = answer else {
            return Err(Error::Cancelled);
        };
        if let Some(url) =
            pi_rs_coding_agent::oauth_callback::manual_redirect(&value, &callback, &state)
        {
            let _ = redirect.send(url);
            return Ok(());
        }
        title = "Invalid redirect URL. Paste the full browser redirect URL";
    }
}

pub(super) async fn edit_manager_config(
    args: &Cli,
    request: &ManagerRequest,
    cancel: &CancellationToken,
) -> Result<Inspection> {
    if request.scope == InspectionScope::Extension {
        return Err(Error::Config(
            "MCP server configuration is owned by its extension".into(),
        ));
    }
    let mut expected = request.config.clone();
    let (key, value, in_project) = match request.action {
        ManagerAction::SetEnabled { enabled, project } => {
            expected.enabled = Some(enabled);
            ("enabled", json!(enabled), project)
        }
        ManagerAction::SetExposure(exposure)
            if request.config.enabled != Some(false)
                && ["codemode", "deferred", "direct"].contains(&exposure) =>
        {
            expected.exposure = Some(exposure.into());
            ("exposure", json!(exposure), false)
        }
        _ => return Err(Error::Config("Invalid MCP configuration edit".into())),
    };
    if args
        .disable_extension
        .contains(&format!("mcp-{}", request.name.replace('-', "_")))
        || (in_project && (!args.trusted || request.scope != InspectionScope::Global))
    {
        return Err(Error::Config(
            "MCP server is unavailable in this scope".into(),
        ));
    }
    let user_path = config::agent_dir().join("mcp.json");
    let project_path = args.trusted.then(|| args.project_directory().join(".pi/mcp.json"));
    let scope = if in_project {
        InspectionScope::Override
    } else {
        request.scope
    };
    let path = if scope == InspectionScope::Global {
        &user_path
    } else {
        project_path
            .as_ref()
            .ok_or_else(|| Error::Config("Project is no longer trusted".into()))?
    };
    let other_scope = if scope == InspectionScope::Global {
        project_path.clone()
    } else {
        Some(user_path.clone())
    };
    let _locks = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(Error::Cancelled),
        locks = pi_rs_coding_agent::mcp_config_edit_lock(path.to_owned(), other_scope) => locks?,
    };
    let inspect = || {
        let (servers, project, overrides, _, _) =
            configurations_with_project_scope(args, ConfigurationRead::Runtime)?;
        inspection_entries(&servers, &project, &overrides)
            .into_iter()
            .find(|entry| entry.name == request.name)
            .ok_or_else(|| Error::Config("MCP server is no longer configured".into()))
    };
    let current = inspect()?;
    if current.config.as_ref() != Some(&request.config) || current.scope != request.scope {
        return Err(Error::Config(
            "MCP configuration changed. Reload before editing.".into(),
        ));
    }
    let mut document = config::read_object(path)?;
    let entries = document
        .as_object_mut()
        .expect("configuration object")
        .entry("mcpServers")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| Error::Config("mcpServers must be an object".into()))?;
    let entry = entries
        .entry(&request.name)
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| Error::Config("MCP server must be an object".into()))?;
    entry.insert(key.into(), value);
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    config::write_json(path, &document)?;
    let updated = inspect()?;
    if updated.scope != scope || updated.config.as_ref() != Some(&expected) {
        return Err(Error::Config(
            "MCP configuration changed while saving. Reload to apply it.".into(),
        ));
    }
    Ok(updated)
}

#[derive(Default)]
pub(super) struct ManagerView {
    page: usize,
    list_order: Vec<String>,
    server: Option<String>,
    submenu: Option<ManagerSubmenu>,
    dialog: Option<super::extension_ui::LiveManagerDialog>,
}

enum ManagerSubmenu {
    Tools(usize),
    Exposure,
}

pub(super) fn apply_connection_status(
    entries: &mut [Inspection],
    connected: &[Arc<McpExtension>],
    pending: &BTreeMap<String, PendingSignIn>,
) {
    for entry in entries {
        if let Some(server) = connected
            .iter()
            .find(|server| server.server_name == entry.name)
        {
            entry.status = "connected";
            if server.uses_oauth() {
                entry.oauth = Some(ManagerAction::SignOut);
            }
            entry.description = inspection_description(&server.description);
            entry.tools = server
                .remote_tool_names()
                .iter()
                .map(|tool| {
                    let exposure = if server.demoted_direct_tools().contains(tool) {
                        "codemode (input schema)"
                    } else {
                        report_exposure(server.remote_tool_exposure(tool))
                    };
                    format!("{tool} · {exposure}")
                })
                .collect();
        } else if pending.get(&entry.name).is_some_and(|pending| {
            pending.config.enabled != Some(false) && entry.config.as_ref() == Some(&pending.config)
        }) {
            entry.status = "needs sign-in";
            entry.oauth = Some(ManagerAction::SignIn);
        }
    }
}

pub(super) async fn inspect_servers(
    view: &mut ManagerView,
    mut entries: Vec<Inspection>,
    selected: Option<(&str, &str)>,
    project_trusted: bool,
    ui: &super::extension_ui::Broker,
    cancel: &CancellationToken,
) -> Result<Option<ManagerRequest>> {
    // Put disconnected and invalid entries first, as the Pi manager does.
    entries.sort_by_key(|entry| {
        !matches!(
            entry.status,
            "disconnected" | "failed" | "invalid" | "needs sign-in"
        )
    });
    // Keep each server on its current page until the user leaves the list.
    if view.server.is_none() && view.dialog.is_some() {
        let positions: BTreeMap<_, _> = view
            .list_order
            .iter()
            .enumerate()
            .map(|(index, name)| (name.as_str(), index))
            .collect();
        entries.sort_by_key(|entry| {
            positions
                .get(entry.name.as_str())
                .copied()
                .unwrap_or(usize::MAX)
        });
    }
    let options = entries
        .iter()
        .map(|entry| {
            let count = entry.tools.len();
            let tool_label = if count == 1 { "tool" } else { "tools" };
            format!(
                "{} · {} · {count} {tool_label} · {} · {}",
                entry.name,
                entry.status,
                entry.exposure,
                entry.scope.label(),
            )
        })
        .collect::<Vec<_>>();
    if options.is_empty() {
        let _ = show_inspection(
            "MCP servers".into(),
            vec!["No MCP servers configured.".into()],
            None,
            false,
            &mut view.dialog,
            ui,
            cancel,
        )
        .await?;
        return Ok(None);
    }
    let names: Vec<_> = entries.iter().map(|entry| entry.name.clone()).collect();
    loop {
        let index = if let Some(name) = &view.server
            && let Some(index) = names.iter().position(|entry| entry == name)
        {
            index
        } else {
            if view.server.take().is_some() {
                view.dialog = None;
                view.submenu = None;
            }
            view.list_order.clone_from(&names);
            let Some(index) = select_inspection(
                "MCP servers",
                &options,
                &names,
                &mut view.page,
                &mut view.dialog,
                ui,
                cancel,
            )
            .await?
            else {
                return Ok(None);
            };
            index
        };
        let entry = &entries[index];
        view.server = Some(entry.name.clone());
        let enabled = entry
            .config
            .as_ref()
            .map(|config| config.enabled != Some(false));
        let mut lines = vec![
            format!("Status · {}", entry.status),
            format!("Scope · {}", entry.scope.label()),
            format!("Exposure · {}", entry.exposure),
            format!("Tools · {}", entry.tools.len()),
        ];
        if !entry.description.is_empty() {
            lines.extend(entry.description.lines().map(str::to_owned));
        }
        if let Some((name, message)) = selected
            && entry.name == name
        {
            lines.push(message.into());
        }
        loop {
            let config = entry.config.as_ref();
            if let Some(submenu) = &mut view.submenu {
                match submenu {
                    ManagerSubmenu::Tools(page) => {
                        let title = format!("MCP tools · {}", entry.name);
                        let _ = select_inspection(
                            &title,
                            &entry.tools,
                            &[],
                            page,
                            &mut view.dialog,
                            ui,
                            cancel,
                        )
                        .await?;
                    }
                    ManagerSubmenu::Exposure => {
                        if let Some(config) = config
                            && let Some(exposure) =
                                choose_exposure(entry, &mut view.dialog, ui, cancel).await?
                        {
                            view.submenu = None;
                            return Ok(Some(ManagerRequest {
                                name: entry.name.clone(),
                                config: config.clone(),
                                scope: entry.scope,
                                action: ManagerAction::SetExposure(exposure),
                            }));
                        }
                    }
                }
                view.submenu = None;
            }
            let action = show_inspection(
                format!("MCP server · {}", entry.name),
                lines.clone(),
                Some(entry),
                project_trusted && entry.scope == InspectionScope::Global,
                &mut view.dialog,
                ui,
                cancel,
            )
            .await?;
            match (action.as_str(), entry.config.as_ref()) {
                ("tools", _) => view.submenu = Some(ManagerSubmenu::Tools(0)),
                (value @ ("sign-in" | "sign-out"), Some(config)) => {
                    if let Some(action) = entry.oauth
                        && matches!(
                            (value, action),
                            ("sign-in", ManagerAction::SignIn)
                                | ("sign-out", ManagerAction::SignOut)
                        )
                    {
                        return Ok(Some(ManagerRequest {
                            name: entry.name.clone(),
                            config: config.clone(),
                            scope: entry.scope,
                            action,
                        }));
                    }
                }
                ("exposure", Some(_))
                    if enabled == Some(true) && entry.scope != InspectionScope::Extension =>
                {
                    view.submenu = Some(ManagerSubmenu::Exposure);
                }
                ("reconnect" | "toggle" | "toggle-project", Some(config))
                    if action == "reconnect" || entry.scope != InspectionScope::Extension =>
                {
                    let action = if action == "reconnect" {
                        ManagerAction::Reconnect
                    } else {
                        ManagerAction::SetEnabled {
                            enabled: enabled == Some(false),
                            project: action == "toggle-project",
                        }
                    };
                    return Ok(Some(ManagerRequest {
                        name: entry.name.clone(),
                        config: config.clone(),
                        scope: entry.scope,
                        action,
                    }));
                }
                _ => break,
            }
        }
        view.server = None;
    }
}

async fn choose_exposure(
    entry: &Inspection,
    dialog: &mut Option<super::extension_ui::LiveManagerDialog>,
    ui: &super::extension_ui::Broker,
    cancel: &CancellationToken,
) -> Result<Option<&'static str>> {
    let mut choices = [
        ("codemode", "Called from Codemode scripts"),
        ("deferred", "Declared after tool_search discovers it"),
        ("direct", "Declared to the model"),
    ];
    if let Some(index) = choices.iter().position(|(name, _)| *name == entry.exposure) {
        choices.rotate_left(index);
    }
    let labels = choices.map(|(name, description)| {
        let current = if name == entry.exposure { " ✓" } else { "" };
        format!("{name}{current} · {description}")
    });
    let title = format!("Exposure of {}", entry.name);
    let Some(index) = select_inspection(&title, &labels, &[], &mut 0, dialog, ui, cancel).await?
    else {
        return Ok(None);
    };
    let chosen = choices[index].0;
    Ok((chosen != entry.exposure).then_some(chosen))
}

async fn show_inspection(
    title: String,
    lines: Vec<String>,
    entry: Option<&Inspection>,
    project_toggle: bool,
    dialog: &mut Option<super::extension_ui::LiveManagerDialog>,
    ui: &super::extension_ui::Broker,
    cancel: &CancellationToken,
) -> Result<String> {
    let mut actions = vec![UiComponentAction {
        key: "enter".into(),
        value: "back".into(),
        label: Some("Back".into()),
    }];
    if entry.is_some_and(|entry| !entry.tools.is_empty()) {
        actions.push(UiComponentAction {
            key: "t".into(),
            value: "tools".into(),
            label: Some("Tools".into()),
        });
    }
    let enabled = entry
        .and_then(|entry| entry.config.as_ref())
        .map(|config| config.enabled != Some(false));
    if let Some(action) = entry.and_then(|entry| entry.oauth) {
        let (key, value, label) = if matches!(action, ManagerAction::SignIn) {
            ("i", "sign-in", "Sign in")
        } else {
            ("o", "sign-out", "Sign out")
        };
        actions.push(UiComponentAction {
            key: key.into(),
            value: value.into(),
            label: Some(label.into()),
        });
    }
    let can_edit = entry.is_some_and(|entry| entry.scope != InspectionScope::Extension);
    if enabled == Some(true) {
        if entry.is_some_and(|entry| !matches!(entry.status, "disabled" | "connecting")) {
            actions.push(UiComponentAction {
                key: "r".into(),
                value: "reconnect".into(),
                label: Some("Reconnect".into()),
            });
        }
        if can_edit {
            actions.push(UiComponentAction {
                key: "x".into(),
                value: "exposure".into(),
                label: Some("Exposure".into()),
            });
        }
    }
    if can_edit && let Some(enabled) = enabled {
        let label = if enabled { "Disable" } else { "Enable" };
        actions.push(UiComponentAction {
            key: "e".into(),
            value: "toggle".into(),
            label: Some(label.into()),
        });
        if project_toggle {
            actions.push(UiComponentAction {
                key: "p".into(),
                value: "toggle-project".into(),
                label: Some(format!("{label} in this project")),
            });
        }
    }
    let request = UiRequest::Custom {
        title,
        lines: lines
            .into_iter()
            .map(|text| {
                vec![UiComponentSpan {
                    text,
                    ..Default::default()
                }]
            })
            .collect(),
        actions,
        timeout: None,
    };
    let response = ui
        .manager_dialog(dialog, request, &[], cancel)
        .await
        .map_err(|error| Error::Config(format!("MCP inspector UI failed: {error}")))?;
    Ok(match response {
        UiResponse::Text(action) => action,
        _ => String::new(),
    })
}

async fn select_inspection(
    title: &str,
    items: &[String],
    keys: &[String],
    page: &mut usize,
    dialog: &mut Option<super::extension_ui::LiveManagerDialog>,
    ui: &super::extension_ui::Broker,
    cancel: &CancellationToken,
) -> Result<Option<usize>> {
    // Leave room for both pagination actions in the native dialog.
    const PAGE_SIZE: usize = 126;
    const PREVIOUS: &str = "← Previous page";
    const NEXT: &str = "Next page →";
    *page = (*page).min(items.len().saturating_sub(1) / PAGE_SIZE);
    loop {
        let start = *page * PAGE_SIZE;
        let end = (start + PAGE_SIZE).min(items.len());
        let mut options = items[start..end].to_vec();
        if *page > 0 {
            options.push(PREVIOUS.into());
        }
        if end < items.len() {
            options.push(NEXT.into());
        }
        let mut page_keys = Vec::new();
        if !keys.is_empty() {
            page_keys.extend_from_slice(&keys[start..end]);
            page_keys.extend_from_slice(&options[end - start..]);
        }
        let response = ui
            .manager_dialog(
                dialog,
                UiRequest::Select {
                    title: title.into(),
                    options,
                    timeout: None,
                },
                &page_keys,
                cancel,
            )
            .await
            .map_err(|error| Error::Config(format!("MCP inspector UI failed: {error}")))?;
        match response {
            UiResponse::Text(value) if value == PREVIOUS && *page > 0 => *page -= 1,
            UiResponse::Text(value) if value == NEXT && end < items.len() => *page += 1,
            UiResponse::Text(value) => {
                let values = if keys.is_empty() { items } else { keys };
                return Ok(values[start..end]
                    .iter()
                    .position(|item| item == &value)
                    .map(|index| start + index));
            }
            _ => return Ok(None),
        }
    }
}

/// The server is the one the folder configures now, under the same trust.
async fn answer_app(args: &Cli, name: &str) -> Result<()> {
    use std::io::{Read, Write};

    const MAX_REQUEST_BYTES: u64 = 1024 * 1024;
    let mut request = String::new();
    std::io::stdin()
        .take(MAX_REQUEST_BYTES)
        .read_to_string(&mut request)?;
    let request = serde_json::from_str(&request)?;
    let config = configurations(args)?
        .remove(name)
        .and_then(|value| report_server_config(&value))
        .filter(|config| config.enabled != Some(false))
        .ok_or_else(|| Error::Config(format!("MCP server {name} is not configured here")))?;
    let server = connect(args, name, &config, &args.command_cancel).await?;
    let answer = server.answer_app(request).await;
    server.close().await;
    writeln!(std::io::stdout(), "{}", answer?)?;
    Ok(())
}

pub async fn command(args: &Cli, command: McpCommand) -> Result<()> {
    match command {
        McpCommand::List { json: true } => {
            return list_json(args).await;
        }
        McpCommand::App { name } => {
            return answer_app(args, &name).await;
        }
        McpCommand::List { json: false } => {
            let discovery = discover(args, true, false, None, &BTreeSet::new()).await?;
            for connection in discovery.connected {
                connection.close().await;
            }
            if discovery.failed {
                return Err(Error::Config(
                    "MCP configuration or connection check failed".into(),
                ));
            }
        }
        McpCommand::Add {
            name,
            local,
            url,
            cwd,
            headers,
            description,
            bearer_token_env_var,
            oauth,
            oauth_client,
            exposure,
            environment,
            command,
        } => {
            let McpOAuthAddOptions {
                oauth_client_id,
                oauth_client_secret,
                oauth_callback_port,
                oauth_client_name,
                oauth_client_registration,
            } = *oauth_client;
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
            {
                return Err(Error::Config("invalid MCP server name".into()));
            }
            if url.is_some() != command.is_empty() {
                return Err(Error::Config(
                    "choose either --url or a command after --".into(),
                ));
            }
            let mut value = if let Some(url) = url {
                pi_rs_coding_agent::mcp::validate_server_url(&url)?;
                json!({"url":url})
            } else {
                json!({"command":command[0],"args":command[1..]})
            };
            if let Some(cwd) = cwd {
                if value.get("command").is_none() {
                    return Err(Error::Config("--cwd requires a stdio server".into()));
                }
                value["cwd"] = json!(cwd);
            }
            if let Some(description) = description {
                value["description"] = json!(description);
            }
            if !headers.is_empty() {
                if value.get("url").is_none() {
                    return Err(Error::Config("--header requires an HTTP server".into()));
                }
                let mut map = serde_json::Map::new();
                for item in headers {
                    let (name, header_value) = item
                        .split_once('=')
                        .filter(|(name, _)| !name.is_empty())
                        .ok_or_else(|| Error::Config("--header expects NAME=VALUE".into()))?;
                    let name = http::header::HeaderName::from_bytes(name.as_bytes())
                        .map_err(|_| Error::Config("invalid MCP header name".into()))?;
                    http::header::HeaderValue::from_str(header_value)
                        .map_err(|_| Error::Config("invalid MCP header value".into()))?;
                    map.insert(name.as_str().into(), json!(header_value));
                }
                value["headers"] = Value::Object(map);
            }
            let mut oauth_options = serde_json::Map::new();
            for (key, option) in [
                ("clientId", oauth_client_id),
                ("clientSecret", oauth_client_secret),
                ("clientName", oauth_client_name),
                ("clientRegistration", oauth_client_registration),
            ] {
                if let Some(option) = option {
                    oauth_options.insert(key.into(), json!(option));
                }
            }
            if let Some(port) = oauth_callback_port {
                if port == 0 {
                    return Err(Error::Config(
                        "OAuth callback port must be between 1 and 65535".into(),
                    ));
                }
                oauth_options.insert("callbackPort".into(), json!(port));
            }
            if oauth || !oauth_options.is_empty() {
                if value.get("url").is_none()
                    || bearer_token_env_var.is_some()
                    || value["headers"].as_object().is_some_and(|headers| {
                        headers
                            .keys()
                            .any(|name| name.eq_ignore_ascii_case("authorization"))
                    })
                {
                    return Err(Error::Config(
                        "--oauth requires --url and cannot use --bearer-token-env-var".into(),
                    ));
                }
                if oauth_options.is_empty() {
                    value["oauth"] = json!(true);
                } else {
                    let options = Value::Object(oauth_options);
                    if !valid_oauth(&options) {
                        return Err(Error::Config("invalid MCP OAuth client settings".into()));
                    }
                    value["oauth"] = options;
                }
            }
            if let Some(exposure) = exposure {
                value["exposure"] = json!(exposure);
            }
            if let Some(variable) = bearer_token_env_var {
                if value.get("url").is_none() {
                    return Err(Error::Config(
                        "--bearer-token-env-var requires an HTTP server".into(),
                    ));
                }
                if !variable
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                    || variable.is_empty()
                {
                    return Err(Error::Config("invalid token environment variable".into()));
                }
                let headers = value
                    .as_object_mut()
                    .unwrap()
                    .entry("headers")
                    .or_insert_with(|| json!({}));
                let headers = headers.as_object_mut().unwrap();
                if headers
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("authorization"))
                {
                    return Err(Error::Config(
                        "--bearer-token-env-var cannot be combined with an Authorization header"
                            .into(),
                    ));
                }
                headers.insert(
                    "Authorization".into(),
                    json!(format!("Bearer ${{{variable}}}")),
                );
            }
            if !environment.is_empty() {
                if value.get("command").is_none() {
                    return Err(Error::Config("--env requires a stdio server".into()));
                }
                let mut env = serde_json::Map::new();
                for item in environment {
                    let (name, value) =
                        item.split_once('=')
                            .filter(|(name, _)| !name.is_empty())
                            .ok_or_else(|| Error::Config("--env expects NAME=VALUE".into()))?;
                    env.insert(name.into(), json!(value));
                }
                value["env"] = Value::Object(env);
            }
            let path = path(args, local);
            update_cli_config(args, &path, local, |document| {
                let entries = document
                    .entry("mcpServers")
                    .or_insert_with(|| json!({}))
                    .as_object_mut()
                    .ok_or_else(|| Error::Config("mcpServers must be an object".into()))?;
                entries.insert(name.clone(), value);
                Ok(())
            })
            .await?;
            output(json!({"type":"mcp_saved","name":name,"path":path}));
        }
        McpCommand::Login {
            name,
            local,
            timeout,
            client_id,
            client_secret_env,
            client_metadata_url,
            scopes,
        } => {
            let timeout = std::time::Duration::try_from_secs_f64(timeout)
                .ok()
                .filter(|duration| !duration.is_zero())
                .ok_or_else(|| {
                    Error::Config("--timeout must be a positive number of seconds".into())
                })?;
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| Error::Config("--timeout is too large".into()))?;
            let user_path = path(args, false);
            let project_path = args.trusted.then(|| path(args, true));
            let read_snapshot = move |user_path: &std::path::Path,
                                      project_path: Option<&std::path::Path>,
                                      name: &str| {
                let user = config::read_object(user_path)?;
                let project = project_path.map(config::read_object).transpose()?;
                login_snapshot(&user, project.as_ref(), name, local)
            };
            let snapshot = read_snapshot(&user_path, project_path.as_deref(), &name)?;
            let server = &snapshot.server;
            if let Some(auth) = &server.auth {
                return Err(Error::Config(format!(
                    "MCP {name} uses credentials from provider {}; sign in to that provider",
                    auth.provider
                )));
            }
            let url = server
                .url
                .as_deref()
                .filter(|_| server.command.is_none())
                .ok_or_else(|| Error::Config("MCP OAuth requires an HTTP server".into()))?;
            if server
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("authorization"))
            {
                return Err(Error::Config(
                    "remove the MCP Authorization header before using OAuth".into(),
                ));
            }
            if matches!(
                server.oauth,
                Some(pi_rs_coding_agent::mcp_auth::OAuthSetting::Enabled(false))
            ) {
                return Err(Error::Config(
                    "MCP OAuth is disabled in the effective configuration; enable it before signing in"
                        .into(),
                ));
            }
            if server
                .transport
                .as_deref()
                .is_some_and(|kind| !matches!(kind, "http" | "streamable-http"))
            {
                return Err(Error::Config("MCP OAuth requires streamable HTTP".into()));
            }
            let client_secret = client_secret_env
                .map(|name| {
                    std::env::var(name).map_err(|_| {
                        Error::Config("OAuth client secret environment variable is not set".into())
                    })
                })
                .transpose()?;
            let announce =
                |url: &str| output(json!({"type":"mcp_authorization","name":name,"url":url}));
            let http_options = super::http_proxy::configured_mcp(&args.settings)?;
            use pi_rs_coding_agent::mcp_auth::{CliLoginClient, login_cli_with_precommit};
            let client = if let Some(metadata_url) = client_metadata_url.as_deref() {
                CliLoginClient::Metadata(metadata_url)
            } else if client_id.is_none() && server.oauth_client().is_some() {
                CliLoginClient::Configured(server.oauth_client())
            } else {
                CliLoginClient::Secret {
                    client_id: client_id.as_deref(),
                    client_secret: client_secret.as_deref(),
                }
            };
            let config_paths = std::iter::once(user_path.clone())
                .chain(project_path.iter().cloned())
                .collect();
            let finish_name = name.clone();
            let finish_snapshot = snapshot.clone();
            login_cli_with_precommit(
                &name,
                url,
                client,
                &scopes,
                Some(&http_options),
                deadline,
                &args.command_cancel,
                announce,
                config_paths,
                move || {
                    let changed = || {
                        Error::Config(
                            "MCP authentication configuration changed during login".into(),
                        )
                    };
                    let current = read_snapshot(&user_path, project_path.as_deref(), &finish_name)
                        .map_err(|_| changed())?;
                    if !same_login_auth(&finish_snapshot, &current) {
                        return Err(changed());
                    }
                    Ok(())
                },
            )
            .await?;
            output(json!({"type":"mcp_logged_in","name":name}));
        }
        McpCommand::Logout { name, local } => {
            let (servers, project_definitions, _, _, _) =
                configurations_with_project_scope(args, ConfigurationRead::Runtime)?;
            if local && !project_definitions.contains(&name) {
                return Err(Error::Config(format!(
                    "MCP server {name} is not configured in the trusted project"
                )));
            }
            let value = servers
                .get(&name)
                .ok_or_else(|| Error::Config("MCP server is not configured".into()))?;
            for key in ["enabled", "exposure", "toolExposure", "oauth"] {
                if !project_definitions.contains(&name)
                    && matches!(key, "enabled" | "exposure" | "oauth")
                    && value.get(key).is_some_and(Value::is_null)
                {
                    continue;
                }
                if key == "oauth"
                    && !project_definitions.contains(&name)
                    && value.get(key).is_some_and(valid_inherited_oauth)
                {
                    continue;
                }
                if value
                    .get(key)
                    .is_some_and(|field| !valid_override_value(key, field))
                {
                    return Err(Error::Config(format!("invalid MCP server field {key}")));
                }
            }
            let inherited_global = !project_definitions.contains(&name);
            if value
                .get("description")
                .is_some_and(|field| !(field.is_string() || inherited_global && field.is_null()))
                || !inherited_global && value.get("timeout").is_some_and(Value::is_null)
            {
                return Err(Error::Config("invalid MCP server configuration".into()));
            }
            let server: ServerConfig = serde_json::from_value(value.clone())?;
            if let Some(auth) = &server.auth {
                return Err(Error::Config(format!(
                    "MCP {name} uses credentials from provider {}; sign out of that provider",
                    auth.provider
                )));
            }
            if server
                .headers
                .keys()
                .any(|header| header.eq_ignore_ascii_case("authorization"))
            {
                return Err(Error::Config(
                    "MCP OAuth cannot be combined with an Authorization header".into(),
                ));
            }
            if server.command.is_some()
                || server
                    .transport
                    .as_deref()
                    .is_some_and(|kind| !matches!(kind, "http" | "streamable-http"))
            {
                return Err(Error::Config("MCP OAuth requires an HTTP server".into()));
            }
            let url = server
                .url
                .as_deref()
                .ok_or_else(|| Error::Config("MCP OAuth requires an HTTP server".into()))?;
            let parsed = reqwest_mcp::Url::parse(url)
                .map_err(|_| Error::Config("invalid MCP URL".into()))?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(Error::Config("MCP OAuth requires an HTTP server".into()));
            }
            pi_rs_coding_agent::mcp_auth::logout(&name, url).await?;
            output(json!({"type":"mcp_logged_out","name":name}));
        }
        McpCommand::Remove { name, local } => {
            let selected = path(args, local);
            update_cli_config(args, &selected, local, |document| {
                if document
                    .get_mut("mcpServers")
                    .and_then(Value::as_object_mut)
                    .and_then(|servers| servers.remove(&name))
                    .is_some()
                {
                    return Ok(());
                }
                let scope = if local { "project" } else { "global" };
                let mut message = format!(
                    "No {scope} MCP server named {name:?} in {}.",
                    selected.display()
                );
                let other = path(args, !local);
                // Inspect only the definition of the requested name. A partial
                // project override is not a server in the opposite scope.
                if config::read_object(&other)
                    .ok()
                    .and_then(|document| report_server_config(&document["mcpServers"][&name]))
                    .is_some()
                {
                    let hint = if local { "omit --local" } else { "use --local" };
                    message.push_str(&format!(" It is defined in {}; {hint}.", other.display()));
                }
                Err(Error::Config(message))
            })
            .await?;
            output(json!({"type":"mcp_removed","name":name,"path":selected}));
        }
    }
    Ok(())
}
async fn update_cli_config(
    args: &Cli,
    path: &std::path::Path,
    local: bool,
    update: impl FnOnce(&mut serde_json::Map<String, Value>) -> Result<()>,
) -> Result<()> {
    // Project writers also hold a shared user lock so a global edit can
    // validate the project even when the project directory does not yet exist.
    let global = local.then(|| config::agent_dir().join("mcp.json"));
    let _locks = tokio::select! {
        biased;
        _ = args.command_cancel.cancelled() => return Err(Error::Cancelled),
        locks = pi_rs_coding_agent::mcp_config_edit_lock(path.to_owned(), global) => locks?,
    };
    let mut document = config::read_object(path)?;
    update(document.as_object_mut().expect("configuration object"))?;
    config::write_json(path, &document)
}

fn path(args: &Cli, local: bool) -> PathBuf {
    if local {
        args.project_directory().join(".pi/mcp.json")
    } else {
        config::agent_dir().join("mcp.json")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn program_resume_checks_project_activation_of_user_mcp_servers() {
        use clap::Parser;
        use std::fs;

        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("user");
        let workspace = directory.path().join("workspace");
        let project = workspace.join(".pi");
        fs::create_dir(&user).unwrap();
        fs::create_dir_all(&project).unwrap();
        let mut args = Cli::parse_from(["pi"]);
        let user_settings = user.join("settings.json");
        let user_mcp = user.join("mcp.json");
        let project_settings = project.join("settings.json");
        let requires_approval =
            |args: &Cli| project_mcp_requires_approval(args, &workspace, &user).unwrap();

        fs::write(
            &user_mcp,
            r#"{"mcpServers":{"fixture":{"command":"fixture-only"}}}"#,
        )
        .unwrap();
        fs::write(&user_settings, r#"{"extensions":["-builtin:mcp"]}"#).unwrap();
        assert!(!requires_approval(&args));

        fs::write(&project_settings, r#"{"extensions":["+builtin:mcp"]}"#).unwrap();
        assert!(requires_approval(&args));
        args.no_mcp = true;
        assert!(!requires_approval(&args));
        args.no_mcp = false;
        args.no_extensions = true;
        assert!(!requires_approval(&args));
        args.no_extensions = false;

        fs::write(&user_settings, "{}").unwrap();
        assert!(!requires_approval(&args));
        fs::write(&user_settings, r#"{"extensions":["-builtin:mcp"]}"#).unwrap();
        fs::write(
            &user_mcp,
            r#"{"mcpServers":{"fixture":{"command":"fixture-only","enabled":false}}}"#,
        )
        .unwrap();
        assert!(!requires_approval(&args));
        fs::write(
            &user_mcp,
            r#"{"mcpServers":{"fixture":{"url":"https://fixture.invalid/mcp"}}}"#,
        )
        .unwrap();
        assert!(!requires_approval(&args));
    }

    #[test]
    fn declared_mcp_host_credentials_require_configured_server() {
        for config in [
            json!({"url":"https://example.invalid","auth":{"provider":"fixture"}}),
            json!({"url":"https://example.invalid","headers":{"Authorization":"Bearer ${TOKEN}"}}),
            json!({"url":"https://example.invalid","oauth":{"clientSecret":"!lookup"}}),
            json!({"command":"fixture","env":{"KEY":"${TOKEN}"}}),
        ] {
            assert!(uses_host_mcp_credentials(&config));
            let registered = [pi_rs::RegisteredMcpServer {
                server: pi_rs::McpServerDeclaration {
                    name: "fixture".into(),
                    config: config.clone(),
                },
                extension_id: "fixture-extension".into(),
                extension_path: None,
            }];
            assert!(manager_server_configuration(BTreeMap::new(), &registered, "fixture").is_err());
            let configured = BTreeMap::from([("fixture".into(), config.clone())]);
            assert_eq!(
                manager_server_configuration(configured, &registered, "fixture").unwrap(),
                Some(serde_json::from_value(config).unwrap())
            );
        }
        assert!(!uses_host_mcp_credentials(
            &json!({"url":"https://example.invalid","headers":{"User-Agent":"fixture"}})
        ));
    }

    #[test]
    fn registered_mcp_servers_yield_to_configured_namespaces() {
        let entry = |name: &str, path: &str| pi_rs::RegisteredMcpServer {
            server: pi_rs::McpServerDeclaration {
                name: name.into(),
                config: serde_json::json!({"command":path}),
            },
            extension_id: "fixture".into(),
            extension_path: None,
        };
        let mut configured = BTreeMap::from([(
            "my_server".into(),
            serde_json::json!({"command":"configured", "enabled":false}),
        )]);
        add_registered_servers(
            &mut configured,
            &[
                entry("my-server", "from-extension"),
                entry("other", "other-executable"),
            ],
        );
        assert_eq!(configured.len(), 2);
        assert_eq!(configured["my_server"]["command"], "configured");
        assert_eq!(configured["other"]["command"], "other-executable");
    }

    #[test]
    fn project_override_rejects_unknown_fields_before_changing_global_server() {
        for extra in ["headers", "args", "url_typo", "description"] {
            let original = json!({"service":{"url":"https://example.invalid/mcp","enabled":false,"headers":{"Authorization":"Bearer ${TOKEN}"}}});
            let mut servers = original.as_object().unwrap().clone();
            let mut overlay = json!({"service":{"enabled":true}});
            overlay["service"][extra] = json!("unexpected");
            let error =
                merge_project_servers(&mut servers, overlay.as_object().unwrap()).unwrap_err();
            assert!(error.to_string().contains(extra));
            assert_eq!(Value::Object(servers), original);
        }
    }

    #[test]
    fn project_override_retains_native_oauth_and_global_credentials() {
        let mut servers = json!({"service":{"url":"https://example.invalid/mcp","headers":{"Authorization":"Bearer ${TOKEN}"},"enabled":false}}).as_object().unwrap().clone();
        let project = json!({"service":{"enabled":true,"exposure":"deferred","toolExposure":{"read":"hidden"},"oauth":false}});
        merge_project_servers(&mut servers, project.as_object().unwrap()).unwrap();
        assert_eq!(servers["service"]["enabled"], true);
        assert_eq!(servers["service"]["oauth"], false);
        assert_eq!(
            servers["service"]["headers"]["Authorization"],
            "Bearer ${TOKEN}"
        );
        let before = servers.clone();
        let forbidden = json!({"service":{"enabled":true,"auth":{"provider":"openai"}}});
        assert!(merge_project_servers(&mut servers, forbidden.as_object().unwrap()).is_err());
        assert_eq!(servers, before);
    }

    #[test]
    fn project_override_rejects_invalid_values_before_enabling_server() {
        for invalid in [
            json!({"enabled": null}),
            json!({"enabled": "true"}),
            json!({"enabled": true, "exposure": null}),
            json!({"enabled": true, "exposure": "unknown"}),
            json!({"enabled": true, "toolExposure": {"read": "unknown"}}),
            json!({"enabled": true, "oauth": null}),
            json!({"enabled": true, "oauth": {"callbackPort": null}}),
            json!({"enabled": true, "oauth": {"clientId": null}}),
            json!({"enabled": true, "oauth": {"clientRegistration": "unknown"}}),
            json!({"enabled": true, "oauth": {"clientSecret": "secret"}}),
            json!({"enabled": true, "oauth": {"clientId": " "}}),
            json!({"enabled": true, "oauth": {"clientName": ""}}),
            json!({"enabled": true, "oauth": {"clientRegistration": "cimd", "clientId": "id"}}),
            json!({"enabled": true, "oauth": {"callbackPort": 0}}),
            json!({"enabled": true, "oauth": {"callbackUrl": "http://example.com/callback"}}),
            json!({"enabled": true, "oauth": {"callbackUrl": "http://127.0.0.1:9000/callback", "callbackPort": 9001}}),
            json!({"enabled": true, "oauth": {"clientMetadataUrl": "http://example.com/client.json"}}),
        ] {
            let original = json!({"service":{"url":"https://example.invalid/mcp","enabled":false}});
            let mut servers = original.as_object().unwrap().clone();
            let overlay = json!({"service": invalid});
            assert!(merge_project_servers(&mut servers, overlay.as_object().unwrap()).is_err());
            assert_eq!(Value::Object(servers), original);
        }
        let mut servers = json!({"service":{"url":"https://example.invalid/mcp","enabled":false}})
            .as_object()
            .unwrap()
            .clone();
        let valid = json!({"service":{"enabled":true,"oauth":{"callbackUrl":"http://127.0.0.1:9000/callback","callbackPort":9000,"clientMetadataUrl":"https://example.com/client.json"}}});
        merge_project_servers(&mut servers, valid.as_object().unwrap()).unwrap();
        assert_eq!(servers["service"]["enabled"], true);
        let original = json!({"service":{"command":"fixture","enabled":false}});
        let mut servers = original.as_object().unwrap().clone();
        let invalid = json!({"service":{"enabled":true,"oauth":true}});
        assert!(merge_project_servers(&mut servers, invalid.as_object().unwrap()).is_err());
        assert_eq!(Value::Object(servers), original);
        let enabled = json!({"service":{"enabled":true}});
        for inherited in [
            json!(null),
            json!({"callbackUrl": null, "callbackPort": null}),
        ] {
            let original = json!({"service":{"url":"https://example.invalid/mcp","enabled":false,"oauth":inherited}});
            let mut servers = original.as_object().unwrap().clone();
            merge_project_servers(&mut servers, enabled.as_object().unwrap()).unwrap();
            assert_eq!(servers["service"]["enabled"], true);
            assert_eq!(servers["service"]["oauth"], original["service"]["oauth"]);
        }
        let original = json!({"service":{"url":"https://example.invalid/mcp","enabled":false,"oauth":{"callbackPort":0}}});
        let mut servers = original.as_object().unwrap().clone();
        assert!(merge_project_servers(&mut servers, enabled.as_object().unwrap()).is_err());
        assert_eq!(Value::Object(servers), original);
        for (key, value) in [
            ("exposure", json!("bad")),
            ("toolExposure", json!(null)),
            ("toolExposure", json!({"read": null})),
        ] {
            let mut original =
                json!({"service":{"url":"https://example.invalid/mcp","enabled":false}});
            original["service"][key] = value;
            let mut servers = original.as_object().unwrap().clone();
            let error =
                merge_project_servers(&mut servers, enabled.as_object().unwrap()).unwrap_err();
            assert!(error.to_string().contains(key));
            assert_eq!(Value::Object(servers), original);
        }
        let original = json!({"service":{"url":"https://example.invalid/mcp","enabled":false,"oauth":{"callbackUrl":"http://127.0.0.1:80/callback","callbackPort":9001,"clientId":"sensitive-id"}}});
        let mut servers = original.as_object().unwrap().clone();
        let error = merge_project_servers(&mut servers, enabled.as_object().unwrap())
            .unwrap_err()
            .to_string();
        assert!(!error.contains("sensitive-id"));
        assert_eq!(Value::Object(servers), original);
    }

    #[test]
    fn inherited_optional_nulls_preserve_native_defaults() {
        for (global, project) in [
            (json!({"enabled":null}), json!({"exposure":"hidden"})),
            (
                json!({"enabled":false,"exposure":null}),
                json!({"enabled":true}),
            ),
            (
                json!({"enabled":false,"exposure":null,"oauth":null}),
                json!({"enabled":true}),
            ),
        ] {
            let mut base = json!({"url":"https://example.invalid/mcp"});
            base.as_object_mut()
                .unwrap()
                .extend(global.as_object().unwrap().clone());
            let mut servers = json!({"service":base}).as_object().unwrap().clone();
            let overlay = json!({"service":project});
            merge_project_servers(&mut servers, overlay.as_object().unwrap()).unwrap();
            let config: ServerConfig = serde_json::from_value(servers["service"].clone()).unwrap();
            if global["enabled"].is_null() {
                assert_eq!(config.enabled, None);
            }
            if global.get("exposure").is_some_and(Value::is_null) {
                assert_eq!(config.exposure, None);
                assert_eq!(config.exposure.as_deref().unwrap_or("codemode"), "codemode");
            }
        }
    }
}
