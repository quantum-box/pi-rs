//! Shared local runtime construction for print, RPC and terminal sessions.
use super::{Cli, DEFAULT_SYSTEM_PROMPT, mcp_config, output, resources};
use futures_util::FutureExt;
use pi_rs::{
    Agent, CancellationToken, Extension, ExtensionResult, ExtensionUi, Limits,
    PendingToolNamespace, ProjectResources, Registry, ResolvedToolNamespace, Result, Session,
    UiRequest, UiResponse,
};
use pi_rs_coding_agent::coding::{
    CodingTools, LocalEditPreview, ReadImageModel, ShellConfig, ShellContext,
};
use pi_rs_coding_agent::mcp::{McpExtension, McpToolNameOwners};
use pi_rs_coding_agent::{CommandPolicy, ProjectInstructions, Tools, WorkbenchContext};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use uuid::Uuid;

pub struct Runtime {
    pub auto_compaction: pi_rs::AutoCompactionControl,
    pub retry: pi_rs::RetryControl,
    pub(super) provider: super::image_policy::WorkbenchModel,
    operation_models: Option<super::operation_models::Operations>,
    pub registry: Registry,
    pub(super) coding_workspace: std::path::PathBuf,
    pub extension_sources: std::collections::BTreeMap<String, std::path::PathBuf>,
    pub session_services: Vec<pi_rs_extensions::SessionServiceCommand>,
    pub(super) loaded_extension_packages: Vec<super::packages::ExtensionPackage>,
    shell: ShellConfig,
    read_image_model: ReadImageModel,
    system_prompt: String,
    pub resources: resources::Resources,
    resource_origins: ResourceOrigins,
    catalog: Arc<LiveMcpCatalog>,
    mcp_sign_in: std::collections::VecDeque<String>,
    mcp_auth_required: std::collections::BTreeMap<String, mcp_config::PendingSignIn>,
    mcp_inspection: Vec<mcp_config::Inspection>,
}

#[derive(Clone, Debug)]
struct ResourceOrigin {
    root: std::path::PathBuf,
    source: String,
    base_dir: Option<std::path::PathBuf>,
}

#[derive(Default)]
struct ResourceOrigins {
    skills: Vec<ResourceOrigin>,
    prompts: Vec<ResourceOrigin>,
    themes: Vec<ResourceOrigin>,
}

impl ResourceOrigin {
    fn source_info(path: &std::path::Path, origins: &[Self]) -> Option<serde_json::Value> {
        let canonical = path.canonicalize().unwrap_or_else(|_| path.to_owned());
        let origin = origins
            .iter()
            .find(|origin| canonical.starts_with(&origin.root))?;
        let mut result =
            json!({"path":path,"source":origin.source,"scope":"temporary","origin":"top-level"});
        if let Some(base) = &origin.base_dir {
            result["baseDir"] = json!(base);
        }
        Some(result)
    }
}

fn synthetic_command_source(command: &pi_rs::RegisteredCommand) -> serde_json::Value {
    match command.source_kind {
        pi_rs::ExtensionCommandSourceKind::Builtin => json!({
            "path": format!("builtin:{}", command.extension_id),
            "source": "builtin",
            "scope": "user",
            "origin": "top-level",
        }),
        _ => json!({
            "path": format!("<inline:{}>", command.extension_id),
            "source": "inline",
            "scope": "temporary",
            "origin": "top-level",
        }),
    }
}

fn discovered_resource_source(item: &pi_rs::ExtensionResources, registry: &Registry) -> String {
    if let Some(name) = item.source.as_ref().and_then(|path| path.file_name()) {
        let name = name.to_string_lossy();
        let name = name
            .strip_suffix(".ts")
            .or_else(|| name.strip_suffix(".js"))
            .unwrap_or(&name);
        format!("extension:{name}")
    } else if registry.extension_source_is_builtin(&item.extension_id) {
        format!("extension:builtin:{}", item.extension_id)
    } else {
        format!("extension:inline:{}", item.extension_id)
    }
}

impl Runtime {
    pub fn share_base(&self) -> super::sessions::ShareContext {
        super::sessions::ShareContext {
            system_prompt: self.system_prompt.clone(),
            tools: self.registry.active_tool_specs(),
        }
    }

    pub(super) async fn discover_resources_observed(
        &mut self,
        args: &Cli,
        session: &mut Session,
        reason: pi_rs::ResourceDiscoveryReason,
        observer: &mut pi_rs::Observer<'_>,
    ) -> Result<pi_rs::DiscoveredResources> {
        self.discover_resources_checked(args, session, reason, false, Some(observer))
            .await
    }

    async fn discover_resources_checked(
        &mut self,
        args: &Cli,
        session: &mut Session,
        reason: pi_rs::ResourceDiscoveryReason,
        require_complete: bool,
        mut observer: Option<&mut pi_rs::Observer<'_>>,
    ) -> Result<pi_rs::DiscoveredResources> {
        if !self.registry.has_resource_discovery_hooks() {
            return Ok(pi_rs::DiscoveredResources::default());
        }
        let event = pi_rs::ResourceDiscoveryEvent {
            cwd: args
                .workspace
                .canonicalize()
                .unwrap_or_else(|_| args.workspace.clone()),
            reason,
        };
        let mut failed = false;
        let mut on_error = |extension: &str, message: &str| {
            failed = true;
            super::observe(
                pi_rs::Notification::ExtensionLifecycleError {
                    extension,
                    event: "resources_discover",
                    message,
                },
                args.trace,
            );
        };
        let results = if session.host_binding().is_some() {
            self.registry
                .discover_resources(
                    &event,
                    &session.extension_states(),
                    args.tool_timeout(),
                    &mut on_error,
                )
                .await
        } else {
            self.registry
                .discover_resources_in_session(
                    &event,
                    session,
                    args.tool_timeout(),
                    &mut |event| {
                        if let Some(observer) = &mut observer {
                            observer(event);
                        } else if !matches!(
                            event,
                            pi_rs::Notification::Committed(record)
                                if matches!(record.event, pi_rs::Event::UsageRecorded { .. })
                        ) {
                            // Share preparation records usage only in its in-memory copy.
                            super::observe(event, args.trace);
                        }
                    },
                    &mut on_error,
                )
                .await?
        };
        let mut discovered = pi_rs::DiscoveredResources::default();
        let mut origins = ResourceOrigins::default();
        for item in results {
            let source = discovered_resource_source(&item, &self.registry);
            let base_dir = item
                .source
                .as_deref()
                .and_then(std::path::Path::parent)
                .map(std::path::Path::to_path_buf);
            let mut resolve = |path: std::path::PathBuf| {
                let path = match resolve_discovered_path(&path, &event.cwd) {
                    Ok(path) => path,
                    Err(error) => {
                        failed = true;
                        report_resource_warning(
                            args,
                            &format!("Extension {}: {error}", item.extension_id),
                        );
                        return None;
                    }
                };
                if path.exists() {
                    Some(path)
                } else {
                    failed = true;
                    report_resource_warning(
                        args,
                        &format!(
                            "Extension {}: resource {} was not found",
                            item.extension_id,
                            path.display()
                        ),
                    );
                    None
                }
            };
            let mut add = |paths: Vec<std::path::PathBuf>,
                           target: &mut Vec<std::path::PathBuf>,
                           records: &mut Vec<ResourceOrigin>| {
                for path in paths.into_iter().filter_map(&mut resolve) {
                    let root = path.canonicalize().unwrap_or_else(|_| path.clone());
                    let origin = ResourceOrigin {
                        root: root.clone(),
                        source: source.clone(),
                        base_dir: base_dir.clone(),
                    };
                    if let Some(existing) = records.iter_mut().find(|entry| entry.root == root) {
                        *existing = origin;
                    } else {
                        records.push(origin);
                    }
                    target.push(path);
                }
            };
            add(
                item.resources.skill_paths,
                &mut discovered.skill_paths,
                &mut origins.skills,
            );
            add(
                item.resources.prompt_paths,
                &mut discovered.prompt_paths,
                &mut origins.prompts,
            );
            add(
                item.resources.theme_paths,
                &mut discovered.theme_paths,
                &mut origins.themes,
            );
        }
        if require_complete && failed {
            return Err(pi_rs::Error::Config(
                "Extension resource discovery failed while preparing Radius share".into(),
            ));
        }
        let resources = resources::Resources::load_with_discovered(args, &discovered)?;
        for warning in &resources.warnings {
            if !self.resources.warnings.contains(warning) {
                report_resource_warning(args, warning);
            }
        }
        let servers = self.catalog.servers();
        let startup = self.catalog.startup_rows();
        let (selection, _, hidden) = tool_discovery(args, &self.registry, &servers, &startup)?;
        self.system_prompt = select_tools(
            &mut self.registry,
            &selection,
            &hidden,
            &resources,
            args,
            &servers,
            &startup,
        )?;
        *self.catalog.resources.lock().expect("resource catalog") = resources.clone();
        self.resources = resources;
        self.resource_origins = origins;
        Ok(discovered)
    }

    pub fn command_catalog(&self, args: &Cli) -> serde_json::Value {
        let user_root = super::config::agent_dir();
        let user_root = user_root.canonicalize().unwrap_or(user_root);
        let workspace = args
            .workspace
            .canonicalize()
            .unwrap_or_else(|_| args.workspace.clone());
        let source_info = |path: &std::path::Path, packages: &[std::path::PathBuf]| {
            let scope = if path.starts_with(&user_root) {
                "user"
            } else if path.starts_with(&workspace) {
                "project"
            } else {
                "temporary"
            };
            let origin = if packages.iter().any(|root| path.starts_with(root)) {
                "package"
            } else {
                "top-level"
            };
            json!({"path":path,"source":"local","scope":scope,"origin":origin})
        };
        let mut commands = Vec::new();
        for command in self.registry.registered_commands() {
            let source = if let Some(info) =
                self.registry.command_source_info(&command.extension_id)
            {
                json!(info)
            } else {
                match command.source_path.as_deref() {
                    Some(path) => self
                        .resources
                        .top_level_extension_origins
                        .get(path)
                        .map(|origin| {
                            json!({
                                "path": path,
                                "source": origin.source,
                                "scope": origin.scope,
                                "origin": "top-level",
                            })
                        })
                        .unwrap_or_else(|| source_info(path, &self.resources.packages.extensions)),
                    None => synthetic_command_source(&command),
                }
            };
            let mut entry =
                json!({"name":command.invocation_name,"source":"extension","sourceInfo":source});
            if let Some(description) = command.description {
                entry["description"] = json!(description);
            }
            commands.push(entry);
        }
        let mut prompt_surrogates = Vec::new();
        for (name, prompt) in &self.resources.prompts {
            if let Some(unit) = prompt.fallback_surrogate {
                prompt_surrogates.push(json!([commands.len(), unit]));
            }
            commands.push(json!({
                "name": name,
                "description": prompt.description,
                "source": "prompt",
                "sourceInfo": ResourceOrigin::source_info(&prompt.path, &self.resource_origins.prompts).unwrap_or_else(|| source_info(&prompt.path, &self.resources.packages.prompts)),
            }));
        }
        for (name, skill) in &self.resources.skills {
            commands.push(json!({
                "name": format!("skill:{name}"),
                "description": skill.description,
                "source": "skill",
                "sourceInfo": ResourceOrigin::source_info(&skill.path, &self.resource_origins.skills).unwrap_or_else(|| source_info(&skill.path, &self.resources.packages.skills)),
            }));
        }
        let mut catalog = json!({"commands":commands});
        if !prompt_surrogates.is_empty() {
            catalog["_pi_rs_prompt_surrogates"] = json!(prompt_surrogates);
        }
        catalog
    }

    pub fn agent<'a>(&'a self, args: &'a Cli, session: &Session) -> Agent<'a> {
        self.shell.set_context_with_external_id(
            shell_session_context(args, session),
            session.external_session_id(),
        );
        self.agent_with_current_shell_context(args, session)
    }

    pub(super) fn agent_with_current_shell_context<'a>(
        &'a self,
        args: &'a Cli,
        session: &Session,
    ) -> Agent<'a> {
        let session_id = session.session_id();
        self.registry.remove_session_branch_models(session_id);
        // Resolve every recorded identity through its own configured provider.
        // The journal id scopes the cache so credentials cannot cross sessions.
        for record in session.records() {
            let (provider, model) = match &record.event {
                pi_rs::Event::ModelSelected {
                    provider: Some(provider),
                    model,
                    ..
                }
                | pi_rs::Event::BranchModelSelected {
                    provider, model, ..
                } => (provider, model),
                pi_rs::Event::BranchSummary {
                    fallback_model: Some(selection),
                    ..
                } => (&selection.provider, &selection.model),
                _ => continue,
            };
            let Some(selected) = args.model_profiles.provider(provider) else {
                continue;
            };
            let mut branch_args = args.clone();
            if branch_args
                .activate_provider(selected, Some(model))
                .is_err()
            {
                continue;
            }
            branch_args.model = model.clone();
            if let Ok(mut client) = model_client(
                &branch_args,
                super::thinking::reported(&branch_args).is_some(),
                true,
            ) {
                client.mcp_catalog = Some(self.catalog.clone());
                let _ = self.registry.register_session_provider_model_with_limits(
                    session_id,
                    provider,
                    model,
                    Arc::new(client),
                    Some(Limits {
                        compaction_tokens: Some(args.settings.compaction_tokens(provider, model)),
                        ..effective_limits(&branch_args)
                    }),
                );
            }
        }
        self.auto_compaction.set_token_settings(
            args.settings
                .compaction_tokens(args.provider.id(), &args.model),
        );
        Agent {
            model: &self.provider,
            model_name: &args.model,
            registry: &self.registry,
            system_prompt: &self.system_prompt,
            limits: effective_limits(args),
        }
    }
    pub(super) fn adopt_model(&mut self, args: &Cli, provider: super::image_policy::WorkbenchModel) {
        self.provider = provider;
        set_read_image_policy(&self.read_image_model, args, &args.provider, &args.model);
        if let Some(operations) = &self.operation_models {
            operations.update_chat_model(args, &args.provider, &args.model);
        }
    }

    pub(super) fn model_operations(&self) -> Option<&super::operation_models::Operations> {
        self.operation_models.as_ref()
    }

    pub(super) fn live_tool_model_context(
        &self,
        args: &Cli,
        session: &Session,
    ) -> impl FnMut(&Cli, &str, &str, Option<&str>, bool) + use<> {
        let shell = self.shell.clone();
        let policy = self.read_image_model.clone();
        let operations = self.operation_models.clone();
        let mut context = shell_session_context(args, session);
        let external_id = session.external_session_id();
        move |args, provider, model, thinking, update_chat_catalog| {
            if let Some(provider) = args.model_profiles.provider(provider) {
                set_read_image_policy(&policy, args, &provider, model);
                if update_chat_catalog && let Some(operations) = &operations {
                    operations.update_chat_model(args, &provider, model);
                }
            }
            context.provider = provider.into();
            context.model = model.into();
            context.reasoning_level = Some(thinking.unwrap_or("off").into());
            shell.set_context_with_external_id(context.clone(), external_id.clone());
        }
    }

    async fn sync_mcp_startups(&mut self) -> Result<()> {
        if let Some(update) = self.catalog.publish_startups(&self.registry, false).await? {
            self.registry = update.registry;
            if let Some(prompt) = update.system_prompt {
                self.system_prompt = prompt;
            }
        }
        let startups = self.catalog.startups.lock().expect("MCP startups");
        for pending in startups
            .failed
            .values()
            .filter_map(|failure| failure.sign_in.as_ref())
        {
            if self
                .mcp_auth_required
                .get(&pending.name)
                .is_none_or(|known| known.config != pending.config)
            {
                if !self.mcp_sign_in.contains(&pending.name) {
                    self.mcp_sign_in.push_back(pending.name.clone());
                }
                self.mcp_auth_required
                    .insert(pending.name.clone(), pending.clone());
            }
        }
        Ok(())
    }

    pub(super) fn mcp_startup_auth_notice(
        &self,
    ) -> impl std::future::Future<Output = Option<String>> + Send + use<> {
        self.catalog.startup_auth_notice()
    }

    pub async fn mcp_status(&mut self, args: &Cli) -> Result<()> {
        self.sync_mcp_startups().await?;
        let servers = self.catalog.current_servers(&self.registry);
        for (name, value) in
            mcp_config::registered_configurations(args, &self.registry.registered_mcp_servers())?
        {
            if let Some(server) = servers.iter().find(|server| server.server_name == name) {
                output(
                    json!({"type":"mcp_server","name":name,"status":"connected","tools":server.tool_count(),"description":server.description}),
                );
            } else {
                let status = if value["enabled"] == false {
                    "disabled"
                } else {
                    self.catalog
                        .startups
                        .lock()
                        .expect("MCP startups")
                        .status(&name)
                        .unwrap_or("disconnected")
                };
                output(json!({"type":"mcp_server","name":name,"status":status}));
            }
        }
        Ok(())
    }
    pub async fn manage_mcp(
        &mut self,
        args: &Cli,
        ui: &super::extension_ui::Broker,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let mut status: Option<(String, &str)> = None;
        let mut view = mcp_config::ManagerView::default();
        loop {
            self.sync_mcp_startups().await?;
            let servers = self.catalog.current_servers(&self.registry);
            let mut inspection = self.mcp_inspection.clone();
            let declared = mcp_config::registered_inspection(
                args,
                &self.registry.registered_mcp_servers(),
                &self.catalog.configured_namespaces,
            )?;
            inspection.retain(|entry| !entry.is_extension());
            inspection.extend(declared);
            {
                let startups = self.catalog.startups.lock().expect("MCP startups");
                for entry in &mut inspection {
                    if let Some(status) = startups.status(&entry.name) {
                        let diagnostic = startups
                            .failed
                            .get(&entry.name)
                            .and_then(|failure| failure.diagnostic);
                        entry.show_startup_status(status, diagnostic);
                    }
                }
            }
            mcp_config::apply_connection_status(&mut inspection, &servers, &self.mcp_auth_required);
            let selected = status.as_ref().and_then(|(name, message)| {
                if *message == "Reconnecting" {
                    servers
                        .iter()
                        .any(|server| server.server_name == *name)
                        .then_some((name.as_str(), "Reconnected"))
                } else {
                    Some((name.as_str(), *message))
                }
            });
            let Some(mut request) = (tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(pi_rs::Error::Cancelled),
                request = mcp_config::inspect_servers(
                    &mut view,
                    inspection,
                    selected,
                    args.trusted,
                    ui,
                    cancel,
                ) => request?,
                _ = self.catalog.next_startup() => continue,
            }) else {
                return Ok(());
            };
            let result = match request.action {
                mcp_config::ManagerAction::Reconnect => self
                    .start_mcp_reconnect(args, &request.name, &request.config, cancel)
                    .await
                    .map(|()| "Reconnecting"),
                mcp_config::ManagerAction::SetEnabled { enabled, .. } => {
                    self.set_mcp_enabled(args, &mut request, enabled, cancel)
                        .await
                }
                mcp_config::ManagerAction::SetExposure(exposure) => self
                    .set_mcp_exposure(args, &request, exposure, cancel)
                    .await
                    .map(|()| "Exposure updated"),
                mcp_config::ManagerAction::SignIn => {
                    self.mcp_sign_in.retain(|name| name != &request.name);
                    self.sign_in_mcp(args, &request.name, &request.config, ui, cancel)
                        .await
                        .map(|()| "Signed in")
                }
                mcp_config::ManagerAction::SignOut => self
                    .sign_out_mcp(args, &request.name, &request.config, cancel)
                    .await
                    .map(|()| "Signed out"),
            };
            let message = match result {
                Ok(message) => message,
                Err(pi_rs::Error::Cancelled) => return Err(pi_rs::Error::Cancelled),
                Err(pi_rs::Error::AuthorizationRequired { .. }) => "Sign-in required",
                Err(_) => "MCP update failed. Check the configuration or reload if it changed.",
            };
            status = Some((request.name, message));
        }
    }

    async fn set_mcp_enabled(
        &mut self,
        args: &Cli,
        request: &mut mcp_config::ManagerRequest,
        enabled: bool,
        cancel: &CancellationToken,
    ) -> Result<&'static str> {
        if enabled {
            let updated = mcp_config::edit_manager_config(args, request, cancel).await?;
            request.config = updated.config.clone().expect("validated MCP configuration");
            self.update_mcp_inspection(updated);
            self.start_mcp_reconnect(args, &request.name, &request.config, cancel)
                .await?;
            Ok("Enabled")
        } else {
            let catalog = self.catalog.clone();
            let _mutation = catalog.refresh.lock().await;
            let disconnect = self.prepare_mcp_disconnect(&catalog, &request.name)?;
            let updated = mcp_config::edit_manager_config(args, request, cancel).await?;
            request.config = updated.config.clone().expect("validated MCP configuration");
            catalog.stop_startup(&request.name);
            self.mcp_sign_in.retain(|name| name != &request.name);
            self.mcp_auth_required.remove(&request.name);
            self.update_mcp_inspection(updated);
            if let Some(disconnect) = disconnect {
                self.apply_mcp_disconnect(&catalog, disconnect);
            }
            Ok("Disabled")
        }
    }

    async fn set_mcp_exposure(
        &mut self,
        args: &Cli,
        request: &mcp_config::ManagerRequest,
        exposure: &str,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let catalog = self.catalog.clone();
        let _mutation = catalog.refresh.lock().await;
        let mut servers = catalog.servers();
        let mut tool_name_owners = catalog.tool_name_owners();
        let staged = if let Some(index) = servers
            .iter()
            .position(|server| server.server_name == request.name)
        {
            let updated = assign_mcp_tool_names(
                &self.registry,
                &tool_name_owners,
                Arc::new(servers[index].with_exposure(exposure.into())),
            );
            let mut registry = self.registry.clone();
            registry.replace(updated.clone())?;
            tool_name_owners.remember(&updated);
            servers[index] = updated;
            let system_prompt = catalog.select_mcp_tools(&mut registry, &servers, None)?;
            Some((registry, system_prompt))
        } else {
            None
        };
        let updated = mcp_config::edit_manager_config(args, request, cancel).await?;
        {
            let mut startups = catalog.startups.lock().expect("MCP startups");
            if let Some(attempt) = startups.pending.get_mut(&request.name) {
                attempt.set_exposure(exposure);
            }
            if let Some(failure) = startups.failed.get_mut(&request.name)
                && let Some(config) = &updated.config
            {
                failure.exposure = mcp_config::StartupExposure::from_config(config);
                if let Some(pending) = &mut failure.sign_in {
                    pending.config = config.clone();
                }
            }
        }
        if let Some((registry, system_prompt)) = staged {
            catalog
                .startups
                .lock()
                .expect("MCP startups")
                .catalog_polls
                .remove(&request.name);
            catalog.record_publication(tool_name_owners);
            self.registry = registry;
            self.system_prompt = system_prompt;
            catalog.state.lock().expect("MCP catalog").servers = servers;
        }
        self.update_mcp_inspection(updated);
        Ok(())
    }

    fn update_mcp_inspection(&mut self, updated: mcp_config::Inspection) {
        if let Some(pending) = self.mcp_auth_required.get_mut(&updated.name)
            && let Some(config) = &updated.config
        {
            pending.config = config.clone();
        }
        if let Some(entry) = self
            .mcp_inspection
            .iter_mut()
            .find(|entry| entry.name == updated.name)
        {
            *entry = updated;
        }
    }

    fn prepare_mcp_disconnect(
        &self,
        catalog: &LiveMcpCatalog,
        name: &str,
    ) -> Result<Option<McpDisconnect>> {
        let mut servers = catalog.servers();
        let index = servers.iter().position(|server| server.server_name == name);
        let old = index.map(|index| servers.remove(index));
        if old.is_none()
            && catalog
                .startups
                .lock()
                .expect("MCP startups")
                .status(name)
                .is_none()
        {
            return Ok(None);
        }
        let mut registry = self.registry.clone();
        if let Some(old) = &old {
            registry.try_unregister(old.id())?;
        }
        let system_prompt = catalog.select_mcp_tools(&mut registry, &servers, Some(name))?;
        Ok(Some(McpDisconnect {
            index,
            old,
            servers,
            registry,
            system_prompt,
        }))
    }

    fn apply_mcp_disconnect(&mut self, catalog: &LiveMcpCatalog, disconnect: McpDisconnect) {
        self.registry = disconnect.registry;
        self.system_prompt = disconnect.system_prompt;
        catalog.state.lock().expect("MCP catalog").servers = disconnect.servers;
        if let Some(old) = disconnect.old {
            catalog.close_in_background(old);
        }
    }

    async fn start_mcp_reconnect(
        &mut self,
        args: &Cli,
        name: &str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let catalog = self.catalog.clone();
        let _mutation = catalog.refresh.lock().await;
        let registrations = self.registry.registered_mcp_servers();
        mcp_config::check_manager_connection(args, &registrations, name, config)?;
        if cancel.is_cancelled() {
            return Err(pi_rs::Error::Cancelled);
        }
        let disconnect = self.prepare_mcp_disconnect(&catalog, name)?;
        catalog.stop_startup(name);
        if let Some(disconnect) = disconnect {
            self.apply_mcp_disconnect(&catalog, disconnect);
        }
        self.mcp_sign_in.retain(|pending| pending != name);
        self.mcp_auth_required.remove(name);
        catalog.queue_manager_reconnect(args, name, config, &registrations);
        Ok(())
    }

    async fn reconnect_mcp(
        &mut self,
        args: &Cli,
        name: &str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let registrations = self.registry.clone();
        let check_config = || {
            mcp_config::check_manager_connection(
                args,
                &registrations.registered_mcp_servers(),
                name,
                config,
            )
        };
        let catalog = self.catalog.clone();
        let _mutation = catalog.refresh.lock().await;
        check_config()?;
        if cancel.is_cancelled() {
            return Err(pi_rs::Error::Cancelled);
        }
        let disconnect = self.prepare_mcp_disconnect(&catalog, name)?;
        catalog.stop_startup(name);
        let index = disconnect.and_then(|disconnect| {
            let index = disconnect.index;
            self.apply_mcp_disconnect(&catalog, disconnect);
            index
        });
        let mut servers = catalog.servers();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(pi_rs::Error::Cancelled),
            ready = catalog.wait_for_close(name) => ready?,
        }
        check_config()?;
        let result = McpSignInConnection::start(&catalog, args, name, config, cancel)
            .finish()
            .await;
        let mut tool_name_owners = catalog.tool_name_owners();
        let replacement = match result {
            Ok(server) => {
                assign_mcp_tool_names(&self.registry, &tool_name_owners, Arc::new(server))
            }
            Err(pi_rs::Error::Cancelled) => return Err(pi_rs::Error::Cancelled),
            Err(error) => {
                check_config()?;
                let declaration = catalog.declared_configs(&registrations).remove(name);
                let failure = FailedMcpStartup::new(name, config, &error, None, true, declaration);
                if let Some(pending) = &failure.sign_in {
                    self.mcp_auth_required.insert(name.into(), pending.clone());
                } else {
                    self.mcp_sign_in.retain(|pending| pending != name);
                    self.mcp_auth_required.remove(name);
                }
                catalog
                    .startups
                    .lock()
                    .expect("MCP startups")
                    .failed
                    .insert(name.into(), failure);
                let mut registry = self.registry.clone();
                self.system_prompt = catalog.select_mcp_tools(&mut registry, &servers, None)?;
                self.registry = registry;
                return Err(error);
            }
        };
        servers.insert(index.unwrap_or(servers.len()), replacement.clone());
        let apply = (|| {
            check_config()?;
            let mut registry = self.registry.clone();
            registry.register(replacement.clone())?;
            let prompt = catalog.select_mcp_tools(&mut registry, &servers, None)?;
            tool_name_owners.remember(&replacement);
            catalog.record_publication(tool_name_owners);
            self.registry = registry;
            self.system_prompt = prompt;
            let declaration = catalog.declared_configs(&self.registry).remove(name);
            let mut state = catalog.state.lock().expect("MCP catalog");
            if let Some(declaration) = declaration {
                state.declarations.insert(name.to_owned(), declaration);
            }
            state.installed_ids.insert(replacement.id().to_owned());
            state.servers = servers;
            Ok(())
        })();
        if apply.is_err() {
            catalog
                .spawn_close_task(name.to_owned(), async move { replacement.close().await })
                .cancelled()
                .await;
        } else {
            self.mcp_sign_in.retain(|pending| pending != name);
            self.mcp_auth_required.remove(name);
        }
        apply
    }

    pub(super) async fn prepare_mcp(
        &mut self,
        args: &Cli,
        ui: &dyn ExtensionUi,
        cancel: &CancellationToken,
        first_prompt: bool,
    ) -> Result<()> {
        let mut started = BTreeMap::new();
        if first_prompt {
            let deadline = self
                .catalog
                .first_model_wait_deadline(effective_limits(args).model_timeout);
            if tokio::time::Instant::now() < deadline {
                self.refresh_mcp(McpRefresh::FirstPrompt(&mut started))
                    .await?;
            }
        }
        self.authorize_pending_mcp(args, ui, cancel).await?;
        self.refresh_mcp(McpRefresh::RetryMissing(&started)).await
    }

    async fn refresh_mcp(&mut self, mode: McpRefresh<'_>) -> Result<()> {
        if let Some(update) = self.catalog.reconcile(&self.registry, mode).await? {
            self.registry = update.registry;
            if let Some(prompt) = update.system_prompt {
                self.system_prompt = prompt;
            }
        }
        Ok(())
    }

    async fn sign_in_mcp(
        &mut self,
        args: &Cli,
        name: &str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        ui: &dyn ExtensionUi,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let mut pending = self
            .mcp_auth_required
            .get(name)
            .filter(|pending| &pending.config == config)
            .cloned()
            .ok_or_else(|| pi_rs::Error::Config("MCP server no longer needs sign-in".into()))?;
        mcp_config::check_manager_connection(
            args,
            &self.registry.registered_mcp_servers(),
            name,
            config,
        )?;
        if pending.challenge.is_none() {
            // Explicit OAuth can report missing credentials before making an
            // HTTP request. Ask the server directly for its challenge when no
            // earlier handshake discovered one, including after sign-out.
            let mut probe = config.clone();
            probe.oauth = None;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(pi_rs::Error::Cancelled),
                ready = self.catalog.wait_for_close(name) => ready?,
            }
            match McpSignInConnection::start(&self.catalog, args, name, &probe, cancel)
                .finish()
                .await
            {
                Err(pi_rs::Error::Cancelled) => return Err(pi_rs::Error::Cancelled),
                Err(pi_rs::Error::AuthorizationRequired { challenge, .. }) => {
                    pending.challenge = challenge;
                }
                Ok(connection) => {
                    self.catalog
                        .spawn_close_task(name.to_owned(), async move { connection.close().await })
                        .cancelled()
                        .await;
                }
                Err(_) => {}
            }
        }
        mcp_config::manager_login(
            args,
            &self.registry.registered_mcp_servers(),
            &pending,
            ui,
            cancel,
        )
        .await?;
        self.mcp_auth_required.remove(name);
        self.reconnect_mcp(args, name, config, cancel).await
    }

    async fn sign_out_mcp(
        &mut self,
        args: &Cli,
        name: &str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        cancel: &CancellationToken,
    ) -> Result<()> {
        mcp_config::check_manager_connection(
            args,
            &self.registry.registered_mcp_servers(),
            name,
            config,
        )?;
        let catalog = self.catalog.clone();
        let _mutation = catalog.refresh.lock().await;
        let generation = catalog
            .current_servers(&self.registry)
            .iter()
            .find(|server| server.server_name == name)
            .and_then(|server| server.oauth_generation());
        let (url, generation) = config.url.as_deref().zip(generation).ok_or_else(|| {
            pi_rs::Error::Config("MCP server has no active OAuth connection".into())
        })?;
        if cancel.is_cancelled() {
            return Err(pi_rs::Error::Cancelled);
        }
        let disconnect = self.prepare_mcp_disconnect(&catalog, name)?;
        catalog.stop_startup(name);
        self.mcp_sign_in.retain(|pending| pending != name);
        let pending = self.mcp_auth_required.remove(name);
        if let Some(mut disconnect) = disconnect {
            let server = disconnect.old.take();
            self.apply_mcp_disconnect(&catalog, disconnect);
            if let Some(server) = server {
                server.close().await;
            }
        }
        if pi_rs_coding_agent::mcp_auth::logout_generation(name, url, generation).await? {
            self.mcp_auth_required.insert(
                name.into(),
                pending.unwrap_or_else(|| mcp_config::PendingSignIn {
                    name: name.into(),
                    config: config.clone(),
                    challenge: None,
                }),
            );
        }
        Ok(())
    }

    pub async fn authorize_pending_mcp(
        &mut self,
        args: &Cli,
        ui: &dyn ExtensionUi,
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.sync_mcp_startups().await?;
        while let Some(name) = self.mcp_sign_in.front().cloned() {
            let Some(pending) = self.mcp_auth_required.get(&name).cloned() else {
                self.mcp_sign_in.pop_front();
                continue;
            };
            if mcp_config::check_manager_connection(
                args,
                &self.registry.registered_mcp_servers(),
                &name,
                &pending.config,
            )
            .is_err()
            {
                self.mcp_sign_in.pop_front();
                continue;
            }
            let confirmation = ui
                .request(
                    UiRequest::Confirm {
                        title: format!("Sign in to MCP {name}"),
                        message: "Open the browser to connect this MCP server?".into(),
                        timeout: Some(120_000),
                    },
                    cancel.clone(),
                )
                .await;
            if cancel.is_cancelled() {
                return Err(pi_rs::Error::Cancelled);
            }
            self.mcp_sign_in.pop_front();
            if confirmation == Ok(UiResponse::Confirmed(true))
                && let Err(error) = self
                    .sign_in_mcp(args, &name, &pending.config, ui, cancel)
                    .await
            {
                if matches!(error, pi_rs::Error::Cancelled) {
                    return Err(error);
                }
                eprintln!("MCP {name}: {error}");
            }
        }
        Ok(())
    }

    pub fn update_codex_transport(&mut self, settings: &super::config::Settings) {
        self.provider.client.update_codex_transport(settings);
    }

    pub fn update_http_idle_timeout(&mut self, args: &Cli, reported: bool) -> Result<()> {
        let mut provider = model_client(args, reported, true)?;
        provider.mcp_catalog = Some(self.catalog.clone());
        if let Some(operations) = &self.operation_models {
            operations.update_http_client(args)?;
        }
        self.provider = provider;
        Ok(())
    }

    pub fn configure_model_options(&mut self, args: &Cli, reported: bool) -> Result<()> {
        let mut provider = model_client(args, reported, true)?;
        provider.mcp_catalog = Some(self.catalog.clone());
        self.adopt_model(args, provider);
        Ok(())
    }
    async fn session_lifecycle_failed(
        &self,
        args: &Cli,
        session: &Session,
        event: pi_rs::LifecycleEvent,
        include: impl FnMut(&str) -> bool + Send,
    ) -> bool {
        let mut failed = false;
        if self.registry.has_session_lifecycle_hooks() && session.host_binding().is_none() {
            let mut observer = |notification: pi_rs::Notification<'_>| {
                failed |= matches!(
                    notification,
                    pi_rs::Notification::ExtensionLifecycleError { .. }
                );
                super::observe(notification, args.trace);
            };
            let states = session.extension_states();
            let timeout = args.tool_timeout();
            if args.terminal_managed_worker
                && !matches!(event, pi_rs::LifecycleEvent::SessionShutdown { .. })
            {
                pi_rs::notify_extension_lifecycle_filtered_with_ui(
                    &self.registry,
                    event,
                    &states,
                    timeout,
                    &mut observer,
                    include,
                )
                .await;
            } else {
                pi_rs::notify_extension_lifecycle_filtered(
                    &self.registry,
                    event,
                    &states,
                    timeout,
                    &mut observer,
                    include,
                )
                .await;
            }
        }
        failed
    }

    pub async fn session_lifecycle_owned(
        &self,
        args: &Cli,
        session: &mut Session,
        event: pi_rs::LifecycleEvent,
        json_session: bool,
    ) -> Result<()> {
        if self.registry.has_session_lifecycle_hooks() && session.host_binding().is_none() {
            let mut observer = |notification: pi_rs::Notification<'_>| {
                if !json_session {
                    super::observe(notification, args.trace);
                } else if let pi_rs::Notification::ExtensionLifecycleError {
                    extension,
                    message,
                    ..
                } = notification
                {
                    eprintln!("Extension error ({extension}): {message}");
                }
            };
            if json_session
                && let pi_rs::LifecycleEvent::SessionStart {
                    reason,
                    previous_session_file,
                } = event
            {
                // Only the entry stream needs to validate the entire history.
                let mut projection = None;
                let startup = pi_rs::notify_session_start_with_entries(
                    &self.registry,
                    session,
                    reason,
                    previous_session_file,
                    args.tool_timeout(),
                    &mut observer,
                    |session, record| {
                        let projection = projection.get_or_insert_with(|| {
                            session.validated_pi_conversion_counts().map(|counts| {
                                let mut cursor = super::rpc_entries::Cursor::default();
                                cursor.set_verified_counts(&counts);
                                cursor
                            })
                        });
                        if let Ok(cursor) = projection {
                            for entry in cursor.committed_in_session(session, record) {
                                super::output(
                                    serde_json::json!({"type":"entry_appended","entry":entry}),
                                );
                            }
                        }
                    },
                )
                .await;
                if let Some(Err(error)) = projection {
                    return Err(error);
                }
                startup?;
            } else {
                let mut usage_entries = super::backend::JsonUsageEntries::new(args);
                pi_rs::notify_extension_lifecycle_in_session(
                    &self.registry,
                    session,
                    event,
                    args.tool_timeout(),
                    &mut |notification| {
                        usage_entries.observe(args, &notification);
                        observer(notification);
                    },
                )
                .await?;
            }
        }
        Ok(())
    }
    pub async fn close(&self) -> Result<()> {
        self.catalog.close().await;
        self.registry.shutdown().await
    }
}

pub(super) struct ShareServices<'a> {
    pub refresh: &'a super::share_refresh::Broker,
    pub processes: pi_rs_coding_agent::process_cleanup::Children,
}

/// Prepare an idle context on an in-memory copy. A cancellation or deadline
/// stops preparation; a configured runtime still receives its shutdown hooks.
pub(super) async fn standalone_share_snapshot(
    args: &Cli,
    source: &Session,
    refresh: &super::share_refresh::Broker,
) -> Result<super::sessions::ShareSnapshot> {
    standalone_share_snapshot_after(args, source, refresh, std::future::ready(())).await
}

async fn standalone_share_snapshot_after(
    args: &Cli,
    source: &Session,
    refresh: &super::share_refresh::Broker,
    before_configure: impl std::future::Future<Output = ()>,
) -> Result<super::sessions::ShareSnapshot> {
    if args.trust_pending {
        return Err(pi_rs::Error::Config("project trust is pending".into()));
    }
    let mut args = args.clone();
    args.restore_session_model(source)?;
    super::thinking::adjust(&mut args);
    let session = standalone_share_session_copy(source)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let services = ShareServices {
        refresh,
        processes: pi_rs_coding_agent::process_cleanup::Children::default(),
    };
    let result = async {
        let runtime = share_preparation_step(
            &args,
            deadline,
            refresh,
            configure_after(&args, false, before_configure, Some(&services)),
        )
        .await?;
        standalone_share_snapshot_with_runtime(&args, source, session, runtime, deadline, refresh)
            .await
    }
    .await;
    if let Err(cleanup) = services.processes.finish().await {
        if let Err(error) = result {
            eprintln!("{error}");
        }
        return Err(cleanup);
    }
    let snapshot = result?;
    if args.command_cancel.is_cancelled() {
        return Err(pi_rs::Error::Cancelled);
    }
    if tokio::time::Instant::now() >= deadline {
        return Err(pi_rs::Error::Config(
            "Radius share preparation timed out".into(),
        ));
    }
    Ok(snapshot)
}

async fn share_preparation_step<T>(
    args: &Cli,
    deadline: tokio::time::Instant,
    refresh: &super::share_refresh::Broker,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let error = tokio::select! {
        biased;
        _ = args.command_cancel.cancelled() => pi_rs::Error::Cancelled,
        _ = tokio::time::sleep_until(deadline) =>
            pi_rs::Error::Config("Radius share preparation timed out".into()),
        result = work => return result,
    };
    refresh.seal();
    Err(error)
}

fn standalone_share_session_copy(source: &Session) -> Result<Session> {
    let metadata = source
        .records()
        .iter()
        .filter_map(|record| {
            source
                .record_metadata(record.id)
                .map(|value| (record.id, value.clone()))
        })
        .collect();
    Session::from_records_with_metadata(source.records().to_vec(), metadata)
}

async fn standalone_share_snapshot_with_runtime(
    args: &Cli,
    source: &Session,
    mut session: Session,
    mut runtime: Runtime,
    deadline: tokio::time::Instant,
    refresh: &super::share_refresh::Broker,
) -> Result<super::sessions::ShareSnapshot> {
    let mut started = std::collections::BTreeSet::new();
    let result = share_preparation_step(args, deadline, refresh, async {
        if runtime
            .session_lifecycle_failed(
                args,
                &session,
                pi_rs::LifecycleEvent::SessionStart {
                    reason: pi_rs::SessionStartReason::Startup,
                    previous_session_file: None,
                },
                |extension| started.insert(extension.to_owned()),
            )
            .await
        {
            return Err(pi_rs::Error::Config(
                "Extension session start failed while preparing Radius share".into(),
            ));
        }
        runtime
            .discover_resources_checked(
                args,
                &mut session,
                pi_rs::ResourceDiscoveryReason::Startup,
                true,
                None,
            )
            .await?;
        let base = runtime.share_base();
        let (system_prompt, _) =
            source.effective_system_context(&base.system_prompt, base.tools.clone());
        Ok(super::sessions::ShareSnapshot {
            session_id: source.session_id(),
            head: source.head(),
            context: super::sessions::ShareContext {
                system_prompt,
                tools: base.tools,
            },
        })
    })
    .await;
    let shutdown_failed = runtime
        .session_lifecycle_failed(
            args,
            &session,
            pi_rs::LifecycleEvent::SessionShutdown {
                reason: pi_rs::SessionShutdownReason::Quit,
                target_session_file: None,
            },
            |extension| started.contains(extension),
        )
        .await;
    let closed = runtime.close().await;
    let snapshot = result?;
    if shutdown_failed {
        return Err(pi_rs::Error::Config(
            "Extension session shutdown failed while preparing Radius share".into(),
        ));
    }
    closed.map(|()| snapshot)
}

fn resolve_discovered_path(
    path: &std::path::Path,
    cwd: &std::path::Path,
) -> Result<std::path::PathBuf> {
    let text = path.to_str().map(pi_rs::trim_ecmascript_whitespace);
    // Extension resource URLs are restricted to the local machine on Windows too.
    #[cfg(windows)]
    if let Some(url) = text.filter(|text| text.starts_with("file://")) {
        let url = reqwest::Url::parse(url)
            .map_err(|error| pi_rs::Error::Config(format!("invalid resource URL: {error}")))?;
        if url
            .host_str()
            .is_some_and(|host| !host.is_empty() && host != "localhost")
        {
            return Err(pi_rs::Error::Config("invalid local resource URL".into()));
        }
    }
    super::resource_paths::resolve_literal_path(cwd, text.map_or(path, std::path::Path::new))
}

pub(super) struct LiveMcpCatalog {
    args: Cli,
    builtin_tool_search: bool,
    resources: std::sync::Mutex<resources::Resources>,
    configured_namespaces: std::collections::BTreeSet<String>,
    state: std::sync::Mutex<McpCatalogState>,
    startups: std::sync::Mutex<McpStartups>,
    allow_background: bool,
    refresh: tokio::sync::Mutex<()>,
    closing: std::sync::Mutex<Vec<McpCloseTask>>,
}

fn mcp_namespace_key(name: &str) -> String {
    name.replace('-', "_")
}

struct McpCloseTask {
    namespace: String,
    task: tokio::task::JoinHandle<()>,
    finished: CancellationToken,
}

struct McpSignInConnection<'a> {
    catalog: &'a LiveMcpCatalog,
    name: &'a str,
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<Result<McpExtension>>>,
}

impl<'a> McpSignInConnection<'a> {
    fn start(
        catalog: &'a LiveMcpCatalog,
        args: &Cli,
        name: &'a str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        cancel: &CancellationToken,
    ) -> Self {
        let args = args.clone();
        let server_name = name.to_owned();
        let config = config.clone();
        let cancel = cancel.child_token();
        let connection_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            mcp_config::connect(&args, &server_name, &config, &connection_cancel).await
        });
        Self {
            catalog,
            name,
            cancel,
            task: Some(task),
        }
    }

    async fn finish(mut self) -> Result<McpExtension> {
        let result = self
            .task
            .as_mut()
            .expect("MCP sign-in connection task")
            .await;
        self.task = None;
        result.map_err(|error| {
            pi_rs::Error::Config(format!("MCP sign-in connection task failed: {error}"))
        })?
    }
}

impl Drop for McpSignInConnection<'_> {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            self.cancel.cancel();
            // Preflight can stop waiting while discovery is closing an HTTP session.
            // Join it in the catalog and close any connection that won the cancellation race.
            self.catalog
                .spawn_close_task(self.name.to_owned(), async move {
                    if let Ok(Ok(server)) = task.await {
                        server.close().await;
                    }
                });
        }
    }
}

#[derive(Default)]
struct McpStartups {
    pending: std::collections::BTreeMap<String, mcp_config::BackgroundDiscovery>,
    failed: std::collections::BTreeMap<String, FailedMcpStartup>,
    first_model_deadline: Option<tokio::time::Instant>,
    catalog_polls: std::collections::BTreeMap<String, McpCatalogPoll>,
    published_tool_names: McpToolNameOwners,
    earlier_catalogs: Vec<std::sync::Weak<McpExtension>>,
}

struct McpCatalogPoll {
    server: Arc<McpExtension>,
    task: tokio::task::JoinHandle<Option<McpExtension>>,
    ready: Option<Arc<McpExtension>>,
}

impl Drop for McpCatalogPoll {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct FailedMcpStartup {
    namespace: Option<PendingToolNamespace>,
    declaration: Option<serde_json::Value>,
    reconnecting: bool,
    exposure: mcp_config::StartupExposure,
    sign_in: Option<mcp_config::PendingSignIn>,
    diagnostic: Option<&'static str>,
}

impl FailedMcpStartup {
    fn new(
        name: &str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        error: &pi_rs::Error,
        namespace: Option<PendingToolNamespace>,
        reconnecting: bool,
        declaration: Option<serde_json::Value>,
    ) -> Self {
        let sign_in = match error {
            pi_rs::Error::AuthorizationRequired { challenge, .. } => {
                Some(mcp_config::PendingSignIn {
                    name: name.into(),
                    config: config.clone(),
                    challenge: challenge.clone(),
                })
            }
            _ => None,
        };
        Self {
            namespace,
            declaration,
            reconnecting,
            diagnostic: sign_in
                .is_none()
                .then(|| mcp_config::startup_diagnostic(name, error)),
            exposure: mcp_config::StartupExposure::from_config(config),
            sign_in,
        }
    }
}

struct McpStartupRow {
    name: String,
    status: &'static str,
    exposure: mcp_config::StartupExposure,
}

struct ReadyMcpStartup {
    name: String,
    attempt: mcp_config::BackgroundDiscovery,
    server: Arc<McpExtension>,
}

impl McpStartups {
    fn status(&self, name: &str) -> Option<&'static str> {
        if self.pending.contains_key(name) {
            Some("connecting")
        } else {
            self.failed.get(name).map(|failure| {
                if failure.sign_in.is_some() {
                    "needs sign-in"
                } else {
                    "failed"
                }
            })
        }
    }

    fn rows(&self) -> Vec<McpStartupRow> {
        self.pending
            .iter()
            .map(|(name, attempt)| {
                (
                    name,
                    mcp_config::StartupExposure::from_config(&attempt.config),
                )
            })
            .chain(
                self.failed
                    .iter()
                    .map(|(name, failure)| (name, failure.exposure)),
            )
            .map(|(name, exposure)| McpStartupRow {
                name: name.clone(),
                status: self.status(name).expect("MCP startup status"),
                exposure,
            })
            .collect()
    }

    fn first_model_readiness(
        &self,
        added: &std::collections::BTreeMap<String, mcp_config::BackgroundDiscovery>,
    ) -> impl std::future::Future<Output = ()> + Send + use<> {
        let ready = self
            .pending
            .values()
            .chain(added.values())
            .filter_map(mcp_config::BackgroundDiscovery::direct_readiness)
            .collect::<Vec<_>>();
        async move {
            futures_util::future::join_all(ready).await;
        }
    }

    fn take_ready(
        &mut self,
        namespace: Option<&PendingToolNamespace>,
        finish: impl Fn(
            &str,
            &mcp_config::BackgroundDiscovery,
            mcp_config::BackgroundResult,
        ) -> mcp_config::BackgroundResult,
    ) -> Vec<ReadyMcpStartup> {
        let ready = self
            .pending
            .iter()
            .filter(|(_, attempt)| {
                namespace.is_none_or(|namespace| attempt.namespace == *namespace)
            })
            .filter_map(|(name, attempt)| attempt.result().map(|result| (name.clone(), result)))
            .collect::<Vec<_>>();
        let mut connected = Vec::new();
        for (name, result) in ready {
            let attempt = self.pending.remove(&name).expect("MCP startup attempt");
            match finish(&name, &attempt, result) {
                Ok(server) => connected.push(ReadyMcpStartup {
                    name,
                    attempt,
                    server,
                }),
                Err(error) => {
                    let failure = FailedMcpStartup::new(
                        &name,
                        &attempt.config,
                        &error,
                        Some(attempt.namespace.clone()),
                        attempt.reconnecting,
                        attempt.declaration.clone(),
                    );
                    self.failed.insert(name, failure);
                }
            }
        }
        connected
    }
}

struct McpDisconnect {
    index: Option<usize>,
    old: Option<Arc<pi_rs_coding_agent::mcp::McpExtension>>,
    servers: Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>>,
    registry: Registry,
    system_prompt: String,
}

#[derive(Clone)]
struct McpCatalogState {
    servers: Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>>,
    declarations: std::collections::BTreeMap<String, serde_json::Value>,
    // A later turn can start with a registry captured before the previous refresh.
    // Keep ownership of removed IDs so stale snapshots cannot restore their tools.
    installed_ids: std::collections::BTreeSet<String>,
}

impl McpCatalogState {
    fn script_servers<'a>(
        &'a self,
        declarations: &'a BTreeMap<String, serde_json::Value>,
    ) -> impl Iterator<Item = &'a Arc<McpExtension>> + Clone {
        self.servers.iter().filter(move |server| {
            !server.is_retired()
                && self.declarations.get(&server.server_name)
                    == declarations.get(&server.server_name)
        })
    }

    fn has_newer_startup_catalog(&self, current: &Registry) -> bool {
        self.servers.iter().any(|server| {
            let extension: Arc<dyn Extension> = server.clone();
            server.startup_namespace().is_some()
                && !server.is_retired()
                && !current.contains_extension_instance(&extension)
        })
    }
}

struct PreparedMcpRefresh {
    servers: Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>>,
    tool_name_owners: McpToolNameOwners,
    installed_ids: std::collections::BTreeSet<String>,
    update: pi_rs::RegistryUpdate,
}

struct PendingMcpConnections<'a> {
    catalog: &'a LiveMcpCatalog,
    servers: Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>>,
    startups: std::collections::BTreeMap<String, mcp_config::BackgroundDiscovery>,
}

impl PendingMcpConnections<'_> {
    fn retain_unadopted(&mut self, servers: &[Arc<pi_rs_coding_agent::mcp::McpExtension>]) {
        // Resolving a name collision can wrap an adopted transport in a new extension.
        self.servers.retain(|pending| {
            !servers
                .iter()
                .any(|adopted| pending.shares_connection(adopted))
        });
    }
}

impl Drop for PendingMcpConnections<'_> {
    fn drop(&mut self) {
        for (name, attempt) in std::mem::take(&mut self.startups) {
            self.catalog.close_startup_in_background(name, attempt);
        }
        for server in self.servers.drain(..) {
            self.catalog.close_in_background(server);
        }
    }
}

impl LiveMcpCatalog {
    fn select_mcp_tools(
        &self,
        registry: &mut Registry,
        servers: &[Arc<pi_rs_coding_agent::mcp::McpExtension>],
        omit_startup: Option<&str>,
    ) -> Result<String> {
        let mut startup = self.startup_rows();
        startup.retain(|row| Some(row.name.as_str()) != omit_startup);
        let (selection, documents, hidden) =
            tool_discovery(&self.args, registry, servers, &startup)?;
        if self.builtin_tool_search {
            let search = mcp_tool_search(documents, registry, servers);
            registry.replace(Arc::new(search))?;
        }
        let resources = self.resources.lock().expect("resource catalog");
        select_tools(
            registry, &selection, &hidden, &resources, &self.args, servers, &startup,
        )
    }

    fn startup_rows(&self) -> Vec<McpStartupRow> {
        self.startups.lock().expect("MCP startups").rows()
    }

    fn startup_auth_notice(
        self: &Arc<Self>,
    ) -> impl std::future::Future<Output = Option<String>> + Send + use<> {
        let catalog = self.clone();
        let (names, ready) = {
            let startups = catalog.startups.lock().expect("MCP startups");
            let names = startups
                .pending
                .keys()
                .chain(startups.failed.keys())
                .cloned()
                .collect::<std::collections::BTreeSet<_>>();
            let ready = startups
                .pending
                .values()
                .map(mcp_config::BackgroundDiscovery::readiness)
                .collect::<Vec<_>>();
            (names, ready)
        };
        async move {
            futures_util::future::join_all(ready).await;
            let startups = catalog.startups.lock().expect("MCP startups");
            // A manager reconnect can replace a startup by name while other servers
            // are still connecting. Its sign-in requirement belongs to the manager.
            let needs_sign_in = names
                .into_iter()
                .filter(|name| {
                    startups.failed.get(name).is_some_and(|failure| {
                        !failure.reconnecting && failure.sign_in.is_some()
                    }) || matches!(
                        startups.pending.get(name)
                            .filter(|attempt| !attempt.reconnecting)
                            .and_then(mcp_config::BackgroundDiscovery::result),
                        Some(Err(error)) if matches!(error.as_ref(), pi_rs::Error::AuthorizationRequired { .. })
                    )
                })
                .map(|name| format!("  {name}: needs sign-in"))
                .collect::<Vec<_>>();
            (!needs_sign_in.is_empty()).then(|| {
                format!(
                    "MCP servers need attention:\n{}\nRun /mcp to fix.",
                    needs_sign_in.join("\n")
                )
            })
        }
    }

    fn next_startup(&self) -> impl std::future::Future<Output = ()> + Send + use<> {
        let ready = self
            .startups
            .lock()
            .expect("MCP startups")
            .pending
            .values()
            .map(|attempt| Box::pin(attempt.readiness()))
            .collect::<Vec<_>>();
        async move {
            if ready.is_empty() {
                std::future::pending().await
            } else {
                futures_util::future::select_all(ready).await;
            }
        }
    }

    fn queue_manager_reconnect(
        &self,
        args: &Cli,
        name: &str,
        config: &pi_rs_coding_agent::mcp::ServerConfig,
        registrations: &[pi_rs::RegisteredMcpServer],
    ) {
        let mut attempt = mcp_config::BackgroundDiscovery::reconnect(
            args.clone(),
            name.into(),
            config.clone(),
            self.wait_for_close(name),
        );
        attempt.declaration =
            mcp_config::effective_registered_configs(registrations, &self.configured_namespaces)
                .remove(name);
        self.startups
            .lock()
            .expect("MCP startups")
            .pending
            .insert(name.into(), attempt);
    }

    fn stop_startup(&self, name: &str) {
        let namespace = mcp_namespace_key(name);
        let mut startups = self.startups.lock().expect("MCP startups");
        startups
            .failed
            .retain(|name, _| mcp_namespace_key(name) != namespace);
        startups
            .catalog_polls
            .retain(|name, _| mcp_namespace_key(name) != namespace);
        let pending = startups
            .pending
            .keys()
            .find(|name| mcp_namespace_key(name) == namespace)
            .cloned();
        if let Some(name) = pending {
            let attempt = startups.pending.remove(&name).expect("MCP startup attempt");
            self.close_startup_in_background(name, attempt);
        }
    }

    fn close_startup_in_background(&self, name: String, attempt: mcp_config::BackgroundDiscovery) {
        self.spawn_close_task(name, attempt.close());
    }

    fn first_model_wait_deadline(&self, budget: Duration) -> tokio::time::Instant {
        let mut startups = self.startups.lock().expect("MCP startups");
        // Worker preflight and model refresh share the first prompt's deadline.
        *startups.first_model_deadline.get_or_insert_with(|| {
            tokio::time::Instant::now() + budget.min(mcp_config::STARTUP_WAIT_LIMIT)
        })
    }

    async fn wait_for_startups(&self, current: &Registry, budget: Duration) {
        let declarations = self.declared_configs(current);
        let ready = self
            .startups
            .lock()
            .expect("MCP startups")
            .pending
            .iter()
            .filter(|(name, attempt)| {
                attempt
                    .declaration
                    .as_ref()
                    .is_none_or(|started| declarations.get(*name) == Some(started))
            })
            .map(|(_, attempt)| attempt.readiness())
            .collect::<Vec<_>>();
        let _ = tokio::time::timeout(budget, futures_util::future::join_all(ready)).await;
    }

    fn take_ready_startups(
        &self,
        current: &Registry,
        namespace: Option<&PendingToolNamespace>,
    ) -> Vec<ReadyMcpStartup> {
        self.startups.lock().expect("MCP startups").take_ready(
            namespace,
            |name, attempt, result| {
                // Check while holding the catalog mutation lock. An exposure edit
                // updates the pending config and tool list before publication.
                if attempt.reconnecting
                    && let Err(error) = mcp_config::check_manager_connection(
                        &self.args,
                        &current.registered_mcp_servers(),
                        name,
                        &attempt.config,
                    )
                {
                    if let Ok(server) = result {
                        self.close_in_background(server);
                    }
                    return Err(Arc::new(error));
                }
                result
            },
        )
    }

    async fn publish_startups(
        &self,
        current: &Registry,
        include_published: bool,
    ) -> Result<Option<pi_rs::RegistryUpdate>> {
        let _refresh = self.refresh.lock().await;
        let previous = self.snapshot();
        self.retire_changed_servers(&previous, &self.declared_configs(current));
        self.publish_ready_startups(current, &previous, None, include_published)
    }

    // The caller holds the refresh mutex. Only completed attempts are adopted.
    fn publish_ready_startups(
        &self,
        current: &Registry,
        previous: &McpCatalogState,
        namespace: Option<&PendingToolNamespace>,
        include_published: bool,
    ) -> Result<Option<pi_rs::RegistryUpdate>> {
        let mut ready = PendingMcpConnections {
            catalog: self,
            servers: self
                .take_ready_startups(current, namespace)
                .into_iter()
                .map(|ready| ready.server)
                .collect(),
            startups: Default::default(),
        };
        // Codemode can adopt an attempt without updating the turn's dispatch registry.
        let newer_startup_catalog =
            include_published && previous.has_newer_startup_catalog(current);
        if ready.servers.is_empty() && !newer_startup_catalog {
            return Ok(None);
        }
        let servers = previous
            .servers
            .iter()
            .filter(|server| !server.is_retired())
            .cloned()
            .collect();
        let declarations = self.declared_configs(current);
        let prepared = self.prepare_refresh(current, previous, servers, &ready.servers)?;
        ready.retain_unadopted(&prepared.servers);
        self.record_publication(prepared.tool_name_owners);
        report_mcp_demotions(&previous.servers, &prepared.servers);
        let mut state = self.state.lock().expect("MCP catalog");
        for server in &prepared.servers {
            if let Some(declaration) = declarations.get(&server.server_name) {
                state
                    .declarations
                    .insert(server.server_name.clone(), declaration.clone());
            }
        }
        state.servers = prepared.servers;
        state.installed_ids = prepared.installed_ids;
        Ok(Some(prepared.update))
    }

    // Called under the refresh mutex. Check both the exact attempt and the
    // declaration before using the normal catalog publication path.
    fn publish_tool_namespace(
        &self,
        current: &Registry,
        namespace: &PendingToolNamespace,
    ) -> ExtensionResult<Option<ResolvedToolNamespace>> {
        let previous = self.snapshot();
        let declarations = self.declared_configs(current);
        let publish = self
            .startups
            .lock()
            .expect("MCP startups")
            .pending
            .iter()
            .any(|(name, attempt)| {
                attempt.namespace == *namespace
                    && previous.declarations.get(name) == declarations.get(name)
            });
        if publish {
            self.publish_ready_startups(current, &previous, Some(namespace), false)
                .map_err(|error| error.to_string())?;
        }
        self.published_tool_namespace(current, namespace)
    }

    fn published_tool_namespace(
        &self,
        current: &Registry,
        namespace: &PendingToolNamespace,
    ) -> ExtensionResult<Option<ResolvedToolNamespace>> {
        let declarations = self.declared_configs(current);
        let catalog = self.snapshot();
        let servers = catalog.script_servers(&declarations);
        if let Some(server) = servers
            .clone()
            .find(|server| server.startup_namespace() == Some(namespace))
        {
            let selection = self
                .script_tool_selection(servers.map(Arc::as_ref))
                .map_err(|error| error.to_string())?;
            let mut registry = current.clone();
            // Late tools are added to this child registry for programmatic use.
            registry
                .set_active_tools(
                    current
                        .active_tool_specs()
                        .into_iter()
                        .map(|tool| tool.name),
                )
                .map_err(|error| error.to_string())?;
            if !registry
                .replace(server.clone())
                .map_err(|error| error.to_string())?
            {
                registry
                    .register(server.clone())
                    .map_err(|error| error.to_string())?;
            }
            registry.retain_tools(|tool| {
                current.has_tool(&tool.name) || selection.callable(&tool.name)
            });
            return Ok(Some(ResolvedToolNamespace {
                registry,
                extension_id: server.id().to_owned(),
            }));
        }
        if let Some(failure) = self
            .startups
            .lock()
            .expect("MCP startups")
            .failed
            .values()
            .find(|failure| failure.namespace.as_ref() == Some(namespace))
        {
            let status = if failure.sign_in.is_some() {
                "needs a sign-in"
            } else {
                "failed to connect"
            };
            return Err(format!("{} {status}", namespace.name));
        }
        Ok(None)
    }

    fn script_tool_selection<'a>(
        &self,
        servers: impl Iterator<Item = &'a McpExtension>,
    ) -> Result<super::tool_selection::Selection> {
        let mut selection = super::tool_selection::Selection::new(&self.args)?;
        // A logical name can have owners outside the turn's registry.
        for server in servers {
            selection.register_mcp_aliases(server.tool_selection_aliases());
            selection.register_mcp_exclusion_aliases(server.tool_exclusion_aliases());
        }
        Ok(selection)
    }

    fn tool_name_owners(&self) -> McpToolNameOwners {
        self.startups
            .lock()
            .expect("MCP startups")
            .published_tool_names
            .clone()
    }

    fn record_publication(&self, owners: McpToolNameOwners) {
        let previous = self.servers();
        let mut startups = self.startups.lock().expect("MCP startups");
        startups.published_tool_names = owners;
        // An in-flight request can still hold a prior snapshot of this transport.
        startups
            .earlier_catalogs
            .retain(|catalog| catalog.upgrade().is_some_and(|server| !server.is_retired()));
        for server in previous.iter().filter(|server| !server.is_retired()) {
            let earlier = Arc::downgrade(server);
            if !startups
                .earlier_catalogs
                .iter()
                .any(|known| known.ptr_eq(&earlier))
            {
                startups.earlier_catalogs.push(earlier);
            }
        }
    }

    fn snapshot(&self) -> McpCatalogState {
        self.state.lock().expect("MCP catalog").clone()
    }

    fn servers(&self) -> Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>> {
        self.state.lock().expect("MCP catalog").servers.clone()
    }

    pub(super) fn project_model_results(&self, request: &mut pi_rs::ModelRequest) {
        let servers = self.servers();
        let names = self.tool_name_owners();
        let tools = servers.iter().flat_map(|server| {
            server
                .model_content_tools()
                .map(move |(name, member, resource_read)| {
                    (name, server.server_name.as_str(), member, resource_read)
                })
        });
        super::mcp_model_content::project_tool_results(request, tools, &names);
    }

    // Cleanup keeps ownership after a model deadline or refresh cancellation.
    fn close_in_background(&self, server: Arc<pi_rs_coding_agent::mcp::McpExtension>) {
        if server.retire() {
            self.spawn_close_task(server.server_name.clone(), async move {
                server.close().await;
            });
        }
    }

    fn spawn_close_task(
        &self,
        name: String,
        close: impl Future<Output = ()> + Send + 'static,
    ) -> CancellationToken {
        let finished = CancellationToken::new();
        let signal = finished.clone().drop_guard();
        let mut closing = self.closing.lock().expect("MCP shutdown tasks");
        closing.retain(|entry| !entry.task.is_finished());
        closing.push(McpCloseTask {
            namespace: mcp_namespace_key(&name),
            task: tokio::spawn(async move {
                let _signal = signal;
                close.await;
            }),
            finished: finished.clone(),
        });
        finished
    }

    fn wait_for_close(&self, name: &str) -> impl Future<Output = Result<()>> + Send + use<> {
        // Keep cleanup owned by the catalog if the reconnect is disabled or superseded.
        let namespace = mcp_namespace_key(name);
        let pending = self
            .closing
            .lock()
            .expect("MCP shutdown tasks")
            .iter()
            .filter(|entry| entry.namespace == namespace)
            .map(|entry| entry.finished.clone().cancelled_owned())
            .collect::<Vec<_>>();
        async move {
            // The close can wait for an in-flight request to release the service lock
            // before the transport's own shutdown deadline starts.
            tokio::time::timeout(
                Duration::from_secs(10),
                futures_util::future::join_all(pending),
            )
            .await
            .map_err(|_| {
                pi_rs::Error::Config("Previous MCP connection did not close in time.".into())
            })?;
            Ok(())
        }
    }

    async fn close(&self) {
        let _refresh = self.refresh.lock().await;
        self.startups
            .lock()
            .expect("MCP startups")
            .catalog_polls
            .clear();
        for row in self.startup_rows() {
            self.stop_startup(&row.name);
        }
        for server in self.servers() {
            self.close_in_background(server);
        }
        let closing = std::mem::take(&mut *self.closing.lock().expect("MCP shutdown tasks"));
        futures_util::future::join_all(closing.into_iter().map(|entry| entry.task)).await;
    }

    fn current_servers(&self, registry: &Registry) -> Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>> {
        let declarations = self.declared_configs(registry);
        let snapshot = self.snapshot();
        snapshot
            .servers
            .into_iter()
            .filter(|server| {
                let name = &server.server_name;
                !server.is_retired()
                    && snapshot
                        .declarations
                        .get(name)
                        .is_none_or(|old| declarations.get(name) == Some(old))
            })
            .collect()
    }

    fn declared_configs(
        &self,
        registry: &Registry,
    ) -> std::collections::BTreeMap<String, serde_json::Value> {
        mcp_config::effective_registered_configs(
            &registry.registered_mcp_servers(),
            &self.configured_namespaces,
        )
    }
}

enum McpRefresh<'a> {
    Catalog,
    FirstPrompt(&'a mut BTreeMap<String, serde_json::Value>),
    RetryMissing(&'a BTreeMap<String, serde_json::Value>),
}

#[async_trait::async_trait]
impl pi_rs::RegistryRefresher for LiveMcpCatalog {
    async fn refresh(&self, current: &Registry) -> Result<Option<pi_rs::RegistryUpdate>> {
        self.reconcile(current, McpRefresh::Catalog).await
    }

    async fn refresh_for_dispatch(
        &self,
        current: &Registry,
    ) -> Result<Option<pi_rs::RegistryUpdate>> {
        self.refresh_dispatch(current).await
    }

    fn pending_tool_namespaces(
        &self,
        current: &Registry,
        caller: &str,
    ) -> Vec<PendingToolNamespace> {
        if caller != "codemode" || !current.tool_resolves_pending_namespaces(caller) {
            return Vec::new();
        }
        let declarations = self.declared_configs(current);
        let startups = self.startups.lock().expect("MCP startups");
        let catalog = self.snapshot();
        let pending = startups.pending.iter().filter_map(|(name, attempt)| {
            let exposure = mcp_config::StartupExposure::from_config(&attempt.config);
            // A successful direct startup can supply tools before the next model request.
            ((exposure.codemode
                || exposure.deferred
                || (exposure.direct && matches!(attempt.result(), Some(Ok(_)))))
                && catalog.declarations.get(name) == declarations.get(name))
            .then(|| attempt.namespace.clone())
        });
        // A failed Code Mode or deferred attempt still owns its namespace.
        // Its readiness check returns the connection failure immediately.
        let failed = startups.failed.iter().filter_map(|(name, failure)| {
            let exposure = failure.exposure;
            if (exposure.codemode || exposure.deferred)
                && catalog.declarations.get(name) == declarations.get(name)
            {
                failure.namespace.clone()
            } else {
                None
            }
        });
        let published = catalog.script_servers(&declarations).filter_map(|server| {
            let namespace = server.startup_namespace()?;
            let extension: Arc<dyn Extension> = server.clone();
            (!current.contains_extension_instance(&extension)).then(|| namespace.clone())
        });
        // A previous script in this reply may have published tools after the
        // dispatch registry was captured. Keep the exact attempt callable.
        pending.chain(failed).chain(published).collect()
    }

    fn published_script_tools(&self, current: &Registry) -> Vec<pi_rs::PublishedScriptTool> {
        self.published_script_loadout(current)
            .tools
            .into_values()
            .collect()
    }

    fn published_script_loadout(&self, current: &Registry) -> pi_rs::PublishedScriptLoadout {
        if !current.tool_resolves_pending_namespaces("codemode") {
            return Default::default();
        }
        let declarations = self.declared_configs(current);
        let catalog = self.snapshot();
        if !catalog.has_newer_startup_catalog(current) {
            return Default::default();
        }
        let servers = catalog.script_servers(&declarations);
        let Ok(selection) = self.script_tool_selection(servers.clone().map(Arc::as_ref)) else {
            return Default::default();
        };

        let filters_requests = self.builtin_tool_search
            && current
                .registered_tool("tool_search")
                .is_some_and(|tool| tool.extension_id == "tool-search");
        let mut published = pi_rs::PublishedScriptLoadout::default();
        for server in servers {
            let extension: Arc<dyn Extension> = server.clone();
            if server.startup_namespace().is_none()
                || current.contains_extension_instance(&extension)
            {
                continue;
            }
            let searchable: std::collections::BTreeSet<_> = mcp_search_tools(&selection, server)
                .into_iter()
                .map(|tool| tool.name)
                .collect();
            for tool in server.tools() {
                let spec = tool.spec();
                if !selection.callable(&spec.name) {
                    continue;
                }
                let model_declarable = tool.is_model_declarable();
                let deferred = searchable.contains(&spec.name);
                let model_selected = model_declarable
                    && selection.includes(&spec.name)
                    && (filters_requests || !deferred);
                if self.builtin_tool_search && deferred {
                    published.searchable.push(spec.name.clone());
                }
                published.tools.insert(
                    spec.name.clone(),
                    pi_rs::PublishedScriptTool {
                        spec,
                        model_declarable,
                        model_selected,
                    },
                );
            }
        }
        published
    }

    fn withdrawn_script_mcp_tools(&self, current: &Registry) -> std::collections::BTreeSet<String> {
        let servers = self.current_servers(current);
        // The arguments were validated when the registry was configured.
        let Ok(selection) = self.script_tool_selection(servers.iter().map(Arc::as_ref)) else {
            return Default::default();
        };
        servers
            .iter()
            .flat_map(|server| {
                server
                    .tool_selection_aliases()
                    .map(move |(name, _)| (server.id(), name))
            })
            .filter(|(owner, name)| {
                !selection.callable(name)
                    && current
                        .registered_tool(name)
                        .is_none_or(|tool| tool.extension_id == *owner)
            })
            .map(|(_, name)| name.to_owned())
            .collect()
    }

    fn ready_tool_namespace(
        &self,
        current: &Registry,
        namespace: &PendingToolNamespace,
    ) -> ExtensionResult<Option<ResolvedToolNamespace>> {
        // A catalog lookup must never wait for a connection or a refresh.
        if let Ok(_refresh) = self.refresh.try_lock() {
            self.publish_tool_namespace(current, namespace)
        } else {
            self.published_tool_namespace(current, namespace)
        }
    }

    async fn wait_for_tool_namespace(
        &self,
        current: &Registry,
        namespace: &PendingToolNamespace,
    ) -> ExtensionResult<ResolvedToolNamespace> {
        if let Some(resolved) = self.ready_tool_namespace(current, namespace)? {
            return Ok(resolved);
        }
        let readiness = {
            let declarations = self.declared_configs(current);
            let startups = self.startups.lock().expect("MCP startups");
            let previous = self.snapshot();
            startups
                .pending
                .iter()
                .find(|(name, attempt)| {
                    attempt.namespace == *namespace
                        && previous.declarations.get(*name) == declarations.get(*name)
                })
                .map(|(_, attempt)| attempt.readiness())
        };
        if let Some(readiness) = readiness {
            readiness.await;
        }
        let _refresh = self.refresh.lock().await;
        self.publish_tool_namespace(current, namespace)?
            .ok_or_else(|| format!("{} is no longer available for this attempt", namespace.name))
    }

    async fn wait_for_model(&self, budget: Duration) {
        self.first_model_wait_deadline(budget);
    }

    fn refreshes_before_call(&self, current: &Registry, name: &str) -> bool {
        let startup_pending = || {
            !self
                .startups
                .lock()
                .expect("MCP startups")
                .pending
                .is_empty()
        };
        match name {
            "codemode" => {
                current.tool_reaches_tools(name)
                    && !current.tool_resolves_pending_namespaces(name)
                    && startup_pending()
            }
            // An earlier call in the same reply may publish a pending startup.
            "tool_search" => {
                self.builtin_tool_search
                    && current
                        .registered_tool(name)
                        .is_some_and(|tool| tool.extension_id == "tool-search")
                    && (startup_pending()
                        || self
                            .state
                            .lock()
                            .expect("MCP catalog")
                            .has_newer_startup_catalog(current))
            }
            _ => false,
        }
    }

    async fn refresh_before_call(
        &self,
        current: &Registry,
        name: &str,
        arguments: &serde_json::Value,
        budget: Duration,
    ) -> Result<Option<pi_rs::RegistryUpdate>> {
        if name == "tool_search"
            && arguments["query"]
                .as_str()
                .is_none_or(|query| query.trim().is_empty())
        {
            return Ok(None);
        }
        self.wait_for_startups(current, budget.min(mcp_config::STARTUP_WAIT_LIMIT))
            .await;
        self.publish_startups(current, name == "tool_search").await
    }
}

impl LiveMcpCatalog {
    // Model and dispatch boundaries share one bounded recheck per live server.
    fn poll_server(&self, server: &Arc<McpExtension>) -> Arc<McpExtension> {
        let mut startups = self.startups.lock().expect("MCP startups");
        let name = &server.server_name;
        if let Some(poll) = startups.catalog_polls.get_mut(name)
            && poll.server.shares_connection(server)
        {
            if poll.ready.is_none() {
                let Some(result) = (&mut poll.task).now_or_never() else {
                    return server.clone();
                };
                poll.ready = result.ok().flatten().map(Arc::new);
            }
            let refreshed = if let Some(ready) = &poll.ready {
                // A tool call can rebind the service. Keep a finished result
                // until it can be checked without taking a busy service lock.
                let Some(current) = ready.try_catalog_is_current() else {
                    return server.clone();
                };
                current.then(|| ready.clone())
            } else {
                None
            };
            startups.catalog_polls.remove(name);
            return refreshed.unwrap_or_else(|| server.clone());
        }

        startups.catalog_polls.remove(name);
        if let Some(recheck) = server.catalog_recheck() {
            startups.catalog_polls.insert(
                name.clone(),
                McpCatalogPoll {
                    server: server.clone(),
                    task: tokio::spawn(recheck),
                    ready: None,
                },
            );
        }
        server.clone()
    }

    async fn refresh_dispatch(&self, current: &Registry) -> Result<Option<pi_rs::RegistryUpdate>> {
        let _refresh = self.refresh.lock().await;
        let previous = self.snapshot();
        self.retire_changed_servers(&previous, &self.declared_configs(current));
        let request_catalogs: Vec<_> = self
            .startups
            .lock()
            .expect("MCP startups")
            .earlier_catalogs
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .filter(|server| {
                let registered: Arc<dyn Extension> = (*server).clone();
                current.contains_extension_instance(&registered)
            })
            .collect();
        let mut refreshed = Vec::with_capacity(previous.servers.len());
        let mut catalog = Vec::with_capacity(previous.servers.len());
        for server in &previous.servers {
            let registered: Arc<dyn Extension> = server.clone();
            if !server.is_retired()
                && (current.contains_extension_instance(&registered)
                    || request_catalogs
                        .iter()
                        .any(|saved| server.shares_connection(saved)))
            {
                let refreshed_server = self.poll_server(server);
                refreshed.push(refreshed_server.clone());
                catalog.push(refreshed_server);
            } else {
                catalog.push(server.clone());
            }
        }
        self.retire_changed_servers(&previous, &self.declared_configs(current));
        refreshed.retain(|server| !server.is_retired());
        if previous.installed_ids.is_empty() {
            return Ok(None);
        }
        // Keep the request's transports for dispatch. Same-name replacements
        // become callable only at a new model request.
        let prepared = self.prepare_refresh(current, &previous, refreshed, &[])?;
        // The state must keep the same extension instances as the dispatch registry.
        for server in &mut catalog {
            if let Some(registered) = prepared
                .servers
                .iter()
                .find(|registered| server.shares_connection(registered))
            {
                *server = registered.clone();
            }
        }
        self.record_publication(prepared.tool_name_owners);
        report_mcp_demotions(&previous.servers, &catalog);
        let mut state = self.state.lock().expect("MCP catalog");
        state.servers = catalog;
        state.installed_ids = prepared.installed_ids;
        Ok(Some(prepared.update))
    }

    fn retire_changed_servers(
        &self,
        previous: &McpCatalogState,
        declarations: &std::collections::BTreeMap<String, serde_json::Value>,
    ) {
        for server in &previous.servers {
            let name = &server.server_name;
            if previous
                .declarations
                .get(name)
                .is_some_and(|old| declarations.get(name) != Some(old))
            {
                self.startups
                    .lock()
                    .expect("MCP startups")
                    .catalog_polls
                    .remove(name);
                self.close_in_background(server.clone());
            }
        }
        self.retire_changed_startups(declarations);
    }

    fn retire_changed_startups(
        &self,
        declarations: &std::collections::BTreeMap<String, serde_json::Value>,
    ) {
        let mut startups = self.startups.lock().expect("MCP startups");
        // A replacement can already be connecting while the published catalog
        // still describes the old registration.
        let stale = |name: &str, declaration: &Option<serde_json::Value>| {
            declaration
                .as_ref()
                .is_some_and(|started| declarations.get(name) != Some(started))
        };
        startups
            .failed
            .retain(|name, failure| !stale(name, &failure.declaration));
        let removed: Vec<_> = startups
            .pending
            .iter()
            .filter(|(name, attempt)| stale(name, &attempt.declaration))
            .map(|(name, _)| name.clone())
            .collect();
        for name in removed {
            let attempt = startups.pending.remove(&name).expect("MCP startup attempt");
            self.close_startup_in_background(name, attempt);
        }
    }

    async fn reconcile(
        &self,
        current: &Registry,
        mut mode: McpRefresh<'_>,
    ) -> Result<Option<pi_rs::RegistryUpdate>> {
        let _refresh = self.refresh.lock().await;
        let previous = self.snapshot();
        // Subscribe before reading the declarations so discovery cannot miss a change.
        let mut registration_changes = current.subscribe_mcp_registration_changes();
        let mut started_here = BTreeMap::new();
        loop {
            let registrations = current.registered_mcp_servers();
            let declarations = mcp_config::effective_registered_configs(
                &registrations,
                &self.configured_namespaces,
            );
            if previous.servers.is_empty()
                && previous.installed_ids.is_empty()
                && !current.dynamic_tools_changed_since_prompt()
                && declarations == previous.declarations
                && self.startup_rows().is_empty()
                && (!matches!(mode, McpRefresh::RetryMissing(_)) || declarations.is_empty())
            {
                return Ok(None);
            }
            self.retire_changed_servers(&previous, &declarations);
            let mut servers = Vec::with_capacity(previous.servers.len());
            for server in previous
                .servers
                .iter()
                .filter(|server| !server.is_retired())
            {
                servers.push(self.poll_server(server));
            }

            let changed = {
                let startups = self.startups.lock().expect("MCP startups");
                let connecting = startups
                    .pending
                    .keys()
                    .map(|name| mcp_namespace_key(name))
                    .collect::<std::collections::BTreeSet<_>>();
                registrations
                    .into_iter()
                    .filter(|entry| {
                        let name = &entry.server.name;
                        let Some(config) = declarations.get(name) else {
                            return false;
                        };
                        let started_in_preflight = matches!(&mode, McpRefresh::RetryMissing(started)
                            if started.get(name) == Some(config));
                        // Publication still describes the old declaration on an interrupted pass.
                        let failed_this_prompt = (started_in_preflight
                            || started_here.get(name) == Some(config))
                            && startups.failed.get(name).is_some_and(|failure| {
                                failure.declaration.as_ref() == Some(config)
                            });
                        !failed_this_prompt
                            && !connecting.contains(&mcp_namespace_key(name))
                            && (previous.declarations.get(name) != Some(config)
                                || previous.servers.iter().any(|server| {
                                    server.server_name == *name && server.is_retired()
                                })
                                || (matches!(&mode, McpRefresh::RetryMissing(_))
                                    && !started_in_preflight
                                    && !servers.iter().any(|server| server.server_name == *name)))
                    })
                    .collect::<Vec<_>>()
            };
            let added = mcp_config::discover_registered(
                &self.args,
                &changed,
                &self.configured_namespaces,
                false,
                None,
                self.allow_background,
                |name| self.wait_for_close(name),
            )
            .await?;
            let mut pending = PendingMcpConnections {
                catalog: self,
                servers: added.connected,
                // A cancelled refresh can drop these attempts during the first-model wait.
                startups: added.background,
            };
            // Reconcile registrations before waiting so superseded attempts
            // cannot consume the time available for their replacements.
            let readiness = {
                let startups = self.startups.lock().expect("MCP startups");
                startups
                    .first_model_deadline
                    .map(|deadline| (deadline, startups.first_model_readiness(&pending.startups)))
            };
            let retry_registrations = if let Some((deadline, ready)) = readiness {
                let changed = async {
                    while registration_changes.changed().await {
                        if self.declared_configs(current) != declarations {
                            break;
                        }
                    }
                };
                tokio::time::timeout_at(deadline, async {
                    tokio::select! {
                        () = ready => false,
                        () = changed => true,
                    }
                })
                .await
                .unwrap_or(false)
            } else {
                false
            };
            {
                let mut startups = self.startups.lock().expect("MCP startups");
                for (name, attempt) in std::mem::take(&mut pending.startups) {
                    if let Some(declaration) = &attempt.declaration {
                        started_here.insert(name.clone(), declaration.clone());
                        if let McpRefresh::FirstPrompt(started) = &mut mode {
                            started.insert(name.clone(), declaration.clone());
                        }
                    }
                    startups.failed.remove(&name);
                    startups.pending.insert(name, attempt);
                }
            }
            let ready = self.take_ready_startups(current, None);
            let foreground_count = pending.servers.len();
            pending
                .servers
                .extend(ready.iter().map(|ready| ready.server.clone()));
            let prepared = self.prepare_refresh(current, &previous, servers, &pending.servers)?;
            let latest = self.declared_configs(current);
            if retry_registrations || latest != declarations {
                // Restore completed background attempts so the next pass
                // can publish those whose declarations are still current.
                pending.servers.truncate(foreground_count);
                self.startups
                    .lock()
                    .expect("MCP startups")
                    .pending
                    .extend(ready.into_iter().map(|ready| (ready.name, ready.attempt)));
                self.retire_changed_startups(&latest);
                drop(pending);
                tokio::task::yield_now().await;
                continue;
            }
            pending.retain_unadopted(&prepared.servers);
            self.record_publication(prepared.tool_name_owners);
            report_mcp_demotions(&previous.servers, &prepared.servers);
            *self.state.lock().expect("MCP catalog") = McpCatalogState {
                declarations,
                servers: prepared.servers,
                installed_ids: prepared.installed_ids,
            };
            return Ok(Some(prepared.update));
        }
    }
}

impl LiveMcpCatalog {
    fn prepare_refresh(
        &self,
        current: &Registry,
        previous: &McpCatalogState,
        mut servers: Vec<Arc<pi_rs_coding_agent::mcp::McpExtension>>,
        added: &[Arc<pi_rs_coding_agent::mcp::McpExtension>],
    ) -> Result<PreparedMcpRefresh> {
        let mut registry = current.clone();
        let retained_ids: std::collections::BTreeSet<_> =
            servers.iter().map(|server| server.id()).collect();
        for removed in previous
            .installed_ids
            .iter()
            .filter(|id| !retained_ids.contains(id.as_str()))
        {
            registry.try_unregister(removed)?;
        }
        let mut tool_name_owners = self.tool_name_owners();
        let mut batch_names = tool_name_owners.clone();
        batch_names
            .reserve_startup_short_names(servers.iter().chain(added).map(Arc::as_ref), |name| {
                registry.registered_tool(name).is_some()
            });
        for server in &mut servers {
            *server = assign_mcp_tool_names(&registry, &batch_names, server.clone());
            if !registry.replace(server.clone())? {
                registry.register(server.clone())?;
            }
            batch_names.remember(server);
            tool_name_owners.remember(server);
        }
        for server in added {
            let candidate = assign_mcp_tool_names(&registry, &batch_names, server.clone());
            match registry.register(candidate.clone()) {
                Ok(()) => {
                    batch_names.remember(&candidate);
                    tool_name_owners.remember(&candidate);
                    servers.push(candidate);
                }
                Err(error) => {
                    eprintln!("MCP {}: {error}", server.server_name);
                }
            }
        }
        let system_prompt = self.select_mcp_tools(&mut registry, &servers, None)?;
        let mut installed_ids = previous.installed_ids.clone();
        installed_ids.extend(servers.iter().map(|server| server.id().to_owned()));
        Ok(PreparedMcpRefresh {
            servers,
            tool_name_owners,
            installed_ids,
            update: pi_rs::RegistryUpdate {
                registry,
                system_prompt: Some(system_prompt),
            },
        })
    }
}

fn assign_mcp_tool_names(
    registry: &Registry,
    owners: &McpToolNameOwners,
    server: Arc<McpExtension>,
) -> Arc<McpExtension> {
    let id = server.id().to_owned();
    owners.resolve_with_occupied(server, |name| {
        registry
            .registered_tool(name)
            .is_some_and(|tool| tool.extension_id != id)
    })
}

fn compose_startup_extensions(
    mut extensions: Vec<Arc<dyn Extension>>,
    disabled: &std::collections::BTreeSet<String>,
    mcp_enabled: bool,
    configured: &mut [Arc<McpExtension>],
    declared: &mut [Arc<McpExtension>],
) -> Result<(Registry, McpToolNameOwners)> {
    let mut names = McpToolNameOwners::default();
    if !configured.is_empty() || !declared.is_empty() {
        let occupied: std::collections::BTreeSet<_> = extensions
            .iter()
            .filter(|extension| !disabled.contains(extension.id()))
            .flat_map(|extension| extension.tools())
            .map(|tool| tool.spec().name)
            .collect();
        let enabled = |server: &McpExtension| !disabled.contains(server.id());
        let is_registered = |name: &str| occupied.contains(name);
        names.reserve_startup_short_names(
            configured
                .iter()
                .chain(declared.iter())
                .map(Arc::as_ref)
                .filter(|server| enabled(server)),
            is_registered,
        );
        for connection in configured.iter_mut().chain(declared.iter_mut()) {
            if enabled(connection) {
                *connection = names.resolve_with_occupied(connection.clone(), is_registered);
                names.remember(connection);
            }
        }
    }
    // Configured servers participate in dependency ordering. Servers declared
    // by extensions are installed after composition, once their owners exist.
    extensions.extend(
        configured
            .iter()
            .cloned()
            .map(|server| -> Arc<dyn Extension> { server }),
    );
    let registry = Registry::compose_with_mcp_declarations(extensions, disabled, mcp_enabled)?;
    Ok((registry, names))
}

pub(super) fn shell_config(args: &Cli) -> ShellConfig {
    ShellConfig::new(
        args.settings.string("shellPath"),
        args.settings.string("shellCommandPrefix"),
    )
}

pub async fn configure(args: &Cli, interactive_mcp: bool) -> Result<Runtime> {
    configure_after(args, interactive_mcp, std::future::ready(()), None).await
}

/// What a pack extension needs to know, given the `selected` extension names.
fn extension_pack_host(args: &Cli, selected: &[String]) -> pi_rs_extension_pack::Host {
    let mut arguments = Vec::new();
    if let Some(thinking) = &args.thinking {
        arguments.extend(["--thinking".to_owned(), thinking.clone()]);
    }
    // A child is held to the same limits as this session.
    for (set, flag) in [
        (args.allow_commands, "--allow-commands"),
        (args.coding_tools, "--coding-tools"),
        (args.no_tools, "--no-tools"),
        (args.no_builtin_tools, "--no-builtin-tools"),
        (args.no_extensions, "--no-extensions"),
        (args.no_mcp, "--no-mcp"),
    ] {
        if set {
            arguments.push(flag.into());
        }
    }
    if let Some(excluded) = &args.exclude_tools {
        arguments.extend(["--exclude-tools".to_owned(), excluded.clone()]);
    }
    for name in args
        .disable_extension
        .iter()
        .filter(|name| pi_rs_extension_pack::contains(name))
    {
        arguments.extend(["--disable-extension".to_owned(), name.clone()]);
    }
    // The checks chosen by flag or by settings. A child in another directory
    // would not read this project's settings, so name them.
    for name in selected
        .iter()
        .filter(|name| pi_rs_extension_pack::is_gate(name))
        .filter(|name| !args.disable_extension.contains(name))
    {
        arguments.extend(["--extension".to_owned(), name.clone()]);
    }
    pi_rs_extension_pack::Host {
        program: std::env::current_exe().unwrap_or_else(|_| "pi".into()),
        workspace: args.workspace.clone(),
        agent_dir: super::config::agent_dir(),
        provider: args.provider.id().to_owned(),
        model: args.model.clone(),
        endpoint: args
            .explicit_endpoint_for(&args.provider)
            .map(str::to_owned),
        trusted: args.trusted,
        tools: args.tools.clone(),
        arguments,
    }
}

async fn load_configured_extensions(
    args: &Cli,
    resources: &resources::Resources,
) -> Result<(
    Vec<Arc<dyn pi_rs::Extension>>,
    Vec<pi_rs_extensions::SessionServiceCommand>,
)> {
    let mut extensions: Vec<Arc<dyn pi_rs::Extension>> = Vec::new();
    let mut services = Vec::new();
    let mut extension_names: Vec<_> = args
        .extensions
        .iter()
        .filter(|entry| super::resource_paths::named_extension(entry))
        .cloned()
        .collect();
    if !args.no_extensions {
        extension_names.extend(
            args.settings
                .strings("extensions")
                .into_iter()
                .filter(|entry| super::resource_paths::named_extension(entry)),
        );
    }
    extension_names.extend(
        resources
            .extensions
            .iter()
            .map(|path| path.to_string_lossy().into_owned()),
    );
    let mut seen = std::collections::BTreeSet::new();
    let mut flags = args.extension_flags.clone();
    let mut flag_names = super::cli_compat::reserved_flag_names();
    for name in extension_names
        .iter()
        .filter(|name| seen.insert((*name).clone()))
    {
        match name.as_str() {
            "builtin:mcp" | "builtin:codemode" | "builtin:tool-search" => {}
            "notes" => extensions.push(Arc::new(pi_rs_extensions::Notes)),
            "todo" => extensions.push(Arc::new(pi_rs_extensions::TodoList)),
            name if pi_rs_extension_pack::contains(name) => {
                let host = extension_pack_host(args, &extension_names);
                extensions.extend(pi_rs_extension_pack::load(name, &host));
            }
            name if name.starts_with("builtin:") => {
                return Err(pi_rs::Error::Config(format!(
                    "unsupported native built-in extension {name}"
                )));
            }
            _ => {
                args.verify_project_workspace()?;
                let mut extension = match args.trust_registrations.load(
                    Path::new(name),
                    args.trusted.then_some(args.workspace.as_path()),
                ) {
                    Some(Ok(Some(extension))) => extension,
                    Some(Ok(None)) => continue,
                    Some(Err(error)) => {
                        eprintln!("Warning: could not reuse project_trust registration: {error}");
                        continue;
                    }
                    None => pi_rs_extensions::ExecutableExtension::load_async(name).await?,
                };
                if let Some(origin) = resources
                    .extension_command_origins
                    .get(std::path::Path::new(name))
                {
                    extension.set_package_origin(origin.clone());
                }
                extension.set_session_file((!args.no_session).then(|| args.session.clone()));
                if !args.disable_extension.iter().any(|id| id == extension.id()) {
                    for flag in extension.cli_flags() {
                        if !flag_names.insert(flag.name.clone()) {
                            return Err(pi_rs::Error::Config(format!(
                                "extension flag --{} is already registered",
                                flag.name
                            )));
                        }
                    }
                    extension.apply_flags(&mut flags)?;
                    services.extend(extension.session_service());
                }
                extensions.push(Arc::new(extension));
            }
        }
    }
    let unknown: Vec<_> = args
        .ordered_extension_flags()
        .filter(|(name, _)| flags.contains_key(*name))
        .map(|(name, _)| name.as_str())
        .collect();
    if !unknown.is_empty() {
        return Err(pi_rs::Error::Config(
            super::cli_compat::unknown_extension_options(&unknown),
        ));
    }
    Ok((extensions, services))
}

const EDIT_RENDER_CACHE_BYTES: usize = 8 * 1024 * 1024;
const EDIT_RENDER_CACHE_ENTRIES: usize = 64;

#[derive(Default)]
struct EditRenderCache {
    // Encoded arguments give the retained payload a measurable byte limit.
    entries: std::collections::VecDeque<(Uuid, Arc<[u8]>)>,
    bytes: usize,
}

impl EditRenderCache {
    fn insert(&mut self, operation: Uuid, args: Vec<u8>) {
        if let Some(index) = self.entries.iter().position(|(id, _)| *id == operation) {
            let (_, previous) = self.entries.remove(index).expect("located edit arguments");
            self.bytes -= previous.len();
        }
        if args.len() > EDIT_RENDER_CACHE_BYTES {
            return;
        }
        while self.bytes + args.len() > EDIT_RENDER_CACHE_BYTES
            || self.entries.len() >= EDIT_RENDER_CACHE_ENTRIES
        {
            let (_, oldest) = self.entries.pop_front().expect("edit cache over limit");
            self.bytes -= oldest.len();
        }
        self.bytes += args.len();
        self.entries.push_back((operation, args.into()));
    }
}

#[derive(Default)]
pub(super) struct EditPreviewState {
    pending: Mutex<BTreeMap<Uuid, oneshot::Sender<()>>>,
    authorized_arguments: Option<Mutex<EditRenderCache>>,
    shell: Option<pi_rs::ToolRenderShell>,
}

impl EditPreviewState {
    pub(super) fn new(shell: Option<pi_rs::ToolRenderShell>, has_edit_callbacks: bool) -> Self {
        Self {
            authorized_arguments: has_edit_callbacks.then(Mutex::default),
            shell,
            ..Self::default()
        }
    }

    pub(super) fn shell(&self) -> Option<pi_rs::ToolRenderShell> {
        self.shell
    }

    fn remember_arguments(&self, operation: Uuid, args: &serde_json::Value) {
        let Some(cache) = &self.authorized_arguments else {
            return;
        };
        if let Ok(args) = serde_json::to_vec(args) {
            cache
                .lock()
                .expect("authorized edit arguments")
                .insert(operation, args);
        }
    }

    pub(super) fn arguments(&self, operation: Uuid) -> Option<Arc<[u8]>> {
        self.authorized_arguments
            .as_ref()?
            .lock()
            .expect("authorized edit arguments")
            .entries
            .iter()
            .find(|(id, _)| *id == operation)
            .map(|(_, args)| Arc::clone(args))
    }

    pub(super) fn release(&self, operation: Uuid) {
        if let Some(sender) = self
            .pending
            .lock()
            .expect("edit preview frames")
            .remove(&operation)
        {
            let _ = sender.send(());
        }
    }

    async fn wait_for_frame(
        &self,
        operation: Uuid,
        cancellation: &CancellationToken,
        emit: impl FnOnce(),
    ) -> bool {
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .expect("edit preview frames")
            .insert(operation, sender);
        let _pending = PendingEditPreviewFrame {
            frames: self,
            operation,
        };
        emit();
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => false,
            result = tokio::time::timeout(Duration::from_secs(2), receiver) => matches!(result, Ok(Ok(()))),
        }
    }
}

struct PendingEditPreviewFrame<'a> {
    frames: &'a EditPreviewState,
    operation: Uuid,
}

impl Drop for PendingEditPreviewFrame<'_> {
    fn drop(&mut self) {
        self.frames
            .pending
            .lock()
            .expect("edit preview frames")
            .remove(&self.operation);
    }
}

pub(super) struct EditPreview {
    workspace: std::path::PathBuf,
    slot: Arc<tokio::sync::Semaphore>,
    frames: Arc<EditPreviewState>,
}

impl EditPreview {
    pub(super) fn new(workspace: std::path::PathBuf, frames: Arc<EditPreviewState>) -> Self {
        Self {
            workspace,
            slot: Arc::new(tokio::sync::Semaphore::new(1)),
            frames,
        }
    }

    fn handles(owner: &str, name: &str, context: &pi_rs::ToolContext) -> bool {
        name == "edit"
            && owner == pi_rs_coding_agent::coding::LOCAL_CODING_TOOLS_ID
            && !context.cancellation.is_cancelled()
    }
}

#[derive(Debug, PartialEq)]
enum PreviewResult {
    Computed(Option<std::result::Result<LocalEditPreview, String>>),
    Omitted(&'static str),
    Cancelled,
}

#[cfg(windows)]
mod preview_job {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOB_OBJECT_LIMIT_PROCESS_MEMORY, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JobObjectExtendedLimitInformation, SetInformationJobObject,
    };

    pub fn attach(child: &tokio::process::Child) -> std::io::Result<OwnedHandle> {
        let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if raw.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        let job = unsafe { OwnedHandle::from_raw_handle(raw) };
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        limits.BasicLimitInformation.LimitFlags =
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_PROCESS_MEMORY;
        limits.ProcessMemoryLimit = 256 * 1024 * 1024;
        let configured = unsafe {
            SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                std::mem::size_of_val(&limits) as u32,
            )
        };
        if configured == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let process = child
            .raw_handle()
            .ok_or_else(|| std::io::Error::other("preview process exited"))?;
        if unsafe { AssignProcessToJobObject(job.as_raw_handle(), process) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(job)
    }
}

struct CancelPreviewOnDrop(CancellationToken);

impl Drop for CancelPreviewOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

async fn run_edit_preview(
    slot: Arc<tokio::sync::Semaphore>,
    cancellation: &CancellationToken,
    executable: &std::path::Path,
    workspace: &std::path::Path,
    args: &serde_json::Value,
    deadline: Duration,
) -> PreviewResult {
    let Ok(permit) = slot.try_acquire_owned() else {
        return PreviewResult::Omitted("another preview is still running");
    };
    if cancellation.is_cancelled() {
        return PreviewResult::Cancelled;
    }
    let input = match serde_json::to_vec(&(workspace, args)) {
        Ok(input) => input,
        Err(_) => return PreviewResult::Omitted("could not encode arguments"),
    };
    let dropped = CancellationToken::new();
    let _guard = CancelPreviewOnDrop(dropped.clone());
    let (reply, result) = oneshot::channel();
    tokio::spawn(run_edit_preview_owned(
        permit,
        cancellation.clone(),
        dropped,
        executable.to_owned(),
        input,
        deadline,
        reply,
    ));
    result
        .await
        .unwrap_or(PreviewResult::Omitted("preview supervisor failed"))
}

async fn run_edit_preview_owned(
    permit: tokio::sync::OwnedSemaphorePermit,
    cancellation: CancellationToken,
    dropped: CancellationToken,
    executable: std::path::PathBuf,
    input: Vec<u8>,
    deadline: Duration,
    reply: oneshot::Sender<PreviewResult>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    if cancellation.is_cancelled() || dropped.is_cancelled() {
        drop(permit);
        let _ = reply.send(PreviewResult::Cancelled);
        return;
    }
    let mut command = tokio::process::Command::new(executable);
    command
        .arg("--internal-edit-preview")
        .env_remove("PI_RS_MODEL_TOKEN")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    #[cfg(target_os = "linux")]
    unsafe {
        command.pre_exec(|| {
            let mut limit = std::mem::MaybeUninit::<libc::rlimit>::uninit();
            if libc::getrlimit(libc::RLIMIT_AS, limit.as_mut_ptr()) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut limit = limit.assume_init();
            limit.rlim_cur = limit.rlim_cur.min(2 * 1024 * 1024 * 1024);
            if libc::setrlimit(libc::RLIMIT_AS, &limit) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => {
            drop(permit);
            let _ = reply.send(PreviewResult::Omitted("could not start preview process"));
            return;
        }
    };
    #[cfg(windows)]
    let _job = match preview_job::attach(&child) {
        Ok(job) => job,
        Err(_) => {
            let _ = child.start_kill();
            report_edit_preview_failure(
                reply,
                PreviewResult::Omitted("could not limit preview process"),
                permit,
                async { child.wait().await.map(|_| ()) },
            )
            .await;
            return;
        }
    };
    let mut stdin = child.stdin.take().expect("piped preview stdin");
    let stdout = child.stdout.take().expect("piped preview stdout");
    let exchange = async {
        stdin.write_all(&input).await?;
        stdin.write_all(b"\n").await?;
        stdin.flush().await?;
        let mut bytes = Vec::new();
        let mut limited_stdout = stdout.take(1024 * 1024);
        let (read, status) = tokio::join!(limited_stdout.read_to_end(&mut bytes), child.wait());
        read?;
        let status = status?;
        if !status.success() {
            return Err(std::io::Error::other("preview process failed"));
        }
        serde_json::from_slice(&bytes).map_err(std::io::Error::other)
    };
    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => PreviewResult::Cancelled,
        _ = dropped.cancelled() => PreviewResult::Cancelled,
        result = tokio::time::timeout(deadline, exchange) => match result {
            Ok(Ok(result)) => PreviewResult::Computed(result),
            Ok(Err(_)) => PreviewResult::Omitted("preview process failed"),
            Err(_) => PreviewResult::Omitted("preview exceeded the time limit"),
        }
    };
    if matches!(result, PreviewResult::Computed(_)) {
        drop(permit);
        let _ = reply.send(result);
    } else {
        let _ = child.start_kill();
        report_edit_preview_failure(reply, result, permit, async {
            child.wait().await.map(|_| ())
        })
        .await;
    }
}

async fn report_edit_preview_failure(
    reply: oneshot::Sender<PreviewResult>,
    result: PreviewResult,
    permit: tokio::sync::OwnedSemaphorePermit,
    reap: impl Future<Output = std::io::Result<()>>,
) {
    // A killed child can stay blocked in kernel I/O. The supervisor still owns
    // the child and the slot while the caller proceeds with the omission.
    let _ = reply.send(result);
    if reap.await.is_err() {
        // Keep the slot unavailable if we could not confirm reaping.
        permit.forget();
    }
}

fn report_edit_execution_diff(
    operation: Uuid,
    full_diff: &str,
    display_diff: &str,
    equivalent_patch: Option<&str>,
) {
    output(json!({
        "type": "internal_edit_execution_diff", "operationId": operation,
        "diffSha256": full_diff, "displayDiffSha256": display_diff,
        "equivalentPatchSha256": equivalent_patch,
    }));
}

#[async_trait::async_trait]
impl pi_rs::AuthorizedToolPreview for EditPreview {
    async fn preview(
        &self,
        owner: &str,
        name: &str,
        args: &serde_json::Value,
        context: &pi_rs::ToolContext,
    ) {
        if !Self::handles(owner, name, context) {
            return;
        }
        let path = args["path"].as_str();
        let result = match std::env::current_exe() {
            Ok(executable) => {
                run_edit_preview(
                    self.slot.clone(),
                    &context.cancellation,
                    &executable,
                    &self.workspace,
                    args,
                    Duration::from_secs(5),
                )
                .await
            }
            Err(_) => PreviewResult::Omitted("could not locate preview process"),
        };
        if context.cancellation.is_cancelled() {
            return;
        }
        let (text, is_error, omitted, digest) = match result {
            PreviewResult::Computed(Some(Ok(diff))) => {
                (diff.text, false, false, Some(diff.diff_sha256))
            }
            PreviewResult::Computed(Some(Err(error))) => (error, true, false, None),
            PreviewResult::Computed(None) => (
                "Edit preview omitted: arguments could not be rendered.".into(),
                false,
                true,
                None,
            ),
            PreviewResult::Omitted(reason) => (
                format!("Edit preview omitted: {reason}."),
                false,
                true,
                None,
            ),
            PreviewResult::Cancelled => return,
        };
        self.frames.remember_arguments(context.operation_id, args);
        let released = self
            .frames
            .wait_for_frame(context.operation_id, &context.cancellation, || {
                output(json!({
                    "type": "internal_edit_preview", "operationId": context.operation_id,
                    "authorizedArgs": true, "path": path, "shell": self.frames.shell(), "text": text,
                    "isError": is_error, "omitted": omitted, "diffSha256": digest,
                    "awaitFrame": true,
                }));
            })
            .await;
        if !released && !context.cancellation.is_cancelled() && !omitted {
            output(json!({
                "type": "internal_edit_preview", "operationId": context.operation_id,
                "text": "Edit preview omitted: terminal did not display it before the deadline.",
                "omitted": true,
            }));
        }
    }

    async fn preview_nested(
        &self,
        owner: &str,
        name: &str,
        args: &serde_json::Value,
        context: &pi_rs::ToolContext,
    ) {
        // The result supplies the diff without spending the script's deadline on preview work.
        if Self::handles(owner, name, context) {
            self.frames.remember_arguments(context.operation_id, args);
            output(json!({
                "type": "internal_edit_preview", "operationId": context.operation_id,
                "authorizedArgs": true, "path": args["path"].as_str(),
                "shell": self.frames.shell(),
            }));
        }
    }
}

fn report_resource_warning(args: &Cli, warning: &str) {
    if args.stdin_control && args.mode == Some(super::OutputMode::Rpc) {
        // Worker stderr is forwarded as an RPC error. Send diagnostics on the
        // ordered event stream so the RPC host writes them to its own stderr.
        output(json!({"type":"warning","message":warning}));
    } else {
        eprintln!("{warning}");
    }
}

async fn configure_after(
    args: &Cli,
    interactive_mcp: bool,
    before_preparation: impl std::future::Future<Output = ()>,
    share_services: Option<&ShareServices<'_>>,
) -> Result<Runtime> {
    before_preparation.await;
    super::packages::prepare_with_cleanup(args, share_services.map(|services| &services.processes))
        .await?;
    let local_resources = resources::Resources::load(args)?;
    for warning in &local_resources.warnings {
        report_resource_warning(args, warning);
    }
    let (configured_extensions, session_services) =
        load_configured_extensions(args, &local_resources).await?;
    let mcp_enabled = mcp_config::mcp_enabled(args)?;
    let mut discovered = {
        // Extension composition needs its declared dependencies before session hooks run.
        let foreground_extensions = configured_extensions
            .iter()
            .filter(|extension| !args.disable_extension.iter().any(|id| id == extension.id()))
            .flat_map(|extension| extension.dependency_ids())
            .collect();
        mcp_config::discover(
            args,
            false,
            interactive_mcp,
            share_services,
            &foreground_extensions,
        )
        .await?
    };
    let mut mcp_connections = std::mem::take(&mut discovered.connected);
    // Keep pending attempts available for cleanup until the runtime is ready.
    let mut startups = McpStartups {
        pending: std::mem::take(&mut discovered.background),
        ..McpStartups::default()
    };
    let result = async {
        let only_code = match args.settings.value()["codemode"]["mode"]
            .as_str()
            .unwrap_or("on")
        {
            "only" => true,
            "on" => false,
            _ => {
                return Err(pi_rs::Error::Config(
                    "codemode.mode must be on or only".into(),
                ));
            }
        };
        let enabled = |name: &str| super::resource_paths::builtin_enabled(args, name);
        let mut extensions: Vec<Arc<dyn pi_rs::Extension>> = Vec::new();
        let builtin_tool_search = enabled("builtin:tool-search")?;
        if builtin_tool_search {
            extensions.push(Arc::new(pi_rs_extensions::tool_search::ToolSearch::new(
                Vec::new(),
            )));
        }
        let codemode_enabled = enabled("builtin:codemode")?;
        let operation_models = if codemode_enabled || !args.no_extensions {
            let mut operations = super::operation_models::Operations::new(args)?;
            operations.discover_llama().await;
            if codemode_enabled {
                extensions.push(Arc::new(operations.clone()));
            }
            Some(operations)
        } else {
            None
        };
        if codemode_enabled {
            extensions.push(Arc::new(pi_rs_extensions::codemode::Codemode {
                only: only_code,
                inline_budget: args.settings.value()["codemode"]["inlineBudget"]
                    .as_u64()
                    .unwrap_or(3000)
                    .min(100_000) as usize,
                timeout: Duration::MAX,
            }));
        }
        if let Some(project) = &args.project
            && !args.no_context_files
        {
            extensions.push(Arc::new(ProjectInstructions {
                resources: ProjectResources::open(&args.workspace, args.workspace.join(project))?,
                skills: args
                    .skill
                    .iter()
                    .filter(|value| super::resource_paths::skill_path(args, value).is_none())
                    .cloned()
                    .collect(),
            }));
        }
        if !args.no_extensions {
            extensions.push(Arc::new(WorkbenchContext {
                instruction: args.instruction.clone(),
            }));
            extensions.push(Arc::new(pi_rs_plan_mode::PlanMode::new(
                ["read_text", "lookup_order", "read", "grep", "find", "ls"].map(str::to_owned),
            )));
            extensions.push(Arc::new(pi_rs_review::ReviewContext));
        }
        extensions.extend(configured_extensions);
        #[cfg(feature = "evaluation-fixtures")]
        if let Some(endpoint) = args.fixtures.as_deref() {
            extensions.push(Arc::new(pi_rs_fixture_tools::Fixtures::new(endpoint)?));
        }
        // The pack's checks vet the arguments as the other extensions left them.
        extensions.sort_by_key(|extension| pi_rs_extension_pack::is_gate(extension.id()));
        // After other pre-tool hooks, so the user sees the final arguments.
        if args.acp_permissions {
            extensions.push(Arc::new(super::acp::permission::Permissions));
        }
        let extension_sources: std::collections::BTreeMap<_, _> = extensions
            .iter()
            .filter_map(|extension| {
                extension
                    .command_source()
                    .map(|path| (extension.id().to_owned(), path.to_owned()))
            })
            .collect();
        let mut disabled_servers = discovered.skipped_disabled.clone();
        if mcp_enabled {
            for extension in extensions
                .iter()
                .filter(|extension| !args.disable_extension.iter().any(|id| id == extension.id()))
            {
                for server in extension.mcp_server_declarations() {
                    disabled_servers.insert(format!("mcp-{}", server.name.replace('-', "_")));
                }
            }
        }
        let disabled: std::collections::BTreeSet<_> = args
            .disable_extension
            .iter()
            .filter(|id| {
                // Disabling a pack entry that was never selected is not an
                // error: a child agent cannot know what its settings select.
                !(disabled_servers.contains(*id) || pi_rs_extension_pack::contains(id))
                    || extensions
                        .iter()
                        .any(|extension| extension.id() == id.as_str())
                    || mcp_connections
                        .iter()
                        .any(|connection| connection.id() == id.as_str())
            })
            .cloned()
            .collect();
        let mut configured = mcp_connections.clone();
        let (mut registry, mut tool_name_owners) = compose_startup_extensions(
            extensions.clone(),
            &disabled,
            mcp_enabled,
            &mut configured,
            &mut [],
        )?;
        let extra = mcp_config::discover_registered(
            args,
            &registry.registered_mcp_servers(),
            &discovered.configured_namespaces,
            interactive_mcp,
            share_services,
            share_services.is_none(),
            |_| std::future::ready(Ok(())),
        )
        .await?;
        discovered.sign_in.extend(extra.sign_in);
        startups.pending.extend(extra.background);

        let configured_count = mcp_connections.len();
        let mut added = extra.connected;
        added.extend(
            startups
                .take_ready(None, |_, _, result| result)
                .into_iter()
                .map(|ready| ready.server),
        );
        if added.is_empty() {
            mcp_connections = configured;
        } else {
            // The first composition validates and collects extension declarations.
            // None of its MCP names have been published. Assign names again using
            // the original snapshots and every catalog ready for initial publication.
            mcp_connections.extend(added);
            let (configured, declared) = mcp_connections.split_at_mut(configured_count);
            (registry, tool_name_owners) = compose_startup_extensions(
                extensions,
                &disabled,
                mcp_enabled,
                configured,
                declared,
            )?;
        }
        if let Some(operations) = &operation_models {
            registry.set_classifier(Arc::new(operations.clone()));
        }
        let loaded_extension_packages = if args.terminal_managed_worker {
            let loaded_paths = extension_sources
                .iter()
                .filter(|(id, _)| !disabled.contains(*id))
                .map(|(_, path)| path)
                .collect::<std::collections::BTreeSet<_>>();
            local_resources
                .packages
                .extension_packages
                .iter()
                .filter(|(paths, _)| {
                    paths.iter().any(|path| {
                        local_resources.extensions.contains(path)
                            && path
                                .canonicalize()
                                .is_ok_and(|path| loaded_paths.contains(&path))
                    })
                })
                .map(|(_, package)| package.clone())
                .collect()
        } else {
            Vec::new()
        };
        registry.omit_default_tool_timeout(args.tool_timeout_secs.is_none());
        registry.publish_tool_attempts(
            args.terminal_managed_worker
                || matches!(
                    args.mode,
                    Some(super::OutputMode::Json | super::OutputMode::Rpc)
                ),
        );
        registry.register(Arc::new(LocalCommandPolicy(CommandPolicy {
            allow_commands: args.allow_commands,
        })))?;
        let order_config = args
            .orders
            .as_deref()
            .map(|url| (url, std::env::var("PI_RS_ORDERS_TOKEN").ok()));
        registry.register(Arc::new(Tools::new(&args.workspace, order_config)?))?;
        let shell = shell_config(args);
        let read_image_model = ReadImageModel::default();
        let coding_tools = CodingTools::local(&args.workspace)?
            .with_shell_config(shell.clone())
            .with_image_resize(args.settings.resize_model_images())
            .with_read_image_model(read_image_model.clone());
        let coding_tools = if interactive_mcp
            && args.terminal_managed_worker
            && args.stdin_control
            && args.mode.is_none()
        {
            coding_tools.with_edit_diff_observer(report_edit_execution_diff)
        } else {
            coding_tools
        };
        let coding_workspace = coding_tools.workspace_root().to_owned();
        registry.register(Arc::new(coding_tools))?;
        for connection in &mcp_connections[configured_count..] {
            registry.register(connection.clone())?;
        }
        let declarations = mcp_config::effective_registered_configs(
            &registry.registered_mcp_servers(),
            &discovered.configured_namespaces,
        );
        for pending in &discovered.sign_in {
            startups.failed.insert(
                pending.name.clone(),
                FailedMcpStartup {
                    namespace: None,
                    declaration: declarations.get(&pending.name).cloned(),
                    reconnecting: false,
                    exposure: mcp_config::StartupExposure::from_config(&pending.config),
                    sign_in: Some(pending.clone()),
                    diagnostic: None,
                },
            );
        }
        let startup = startups.rows();
        startups.published_tool_names = tool_name_owners;
        let (selection, documents, hidden) =
            tool_discovery(args, &registry, &mcp_connections, &startup)?;
        if builtin_tool_search {
            let search = mcp_tool_search(documents, &registry, &mcp_connections);
            registry.replace(Arc::new(search))?;
        }
        let system_prompt = select_tools(
            &mut registry,
            &selection,
            &hidden,
            &local_resources,
            args,
            &mcp_connections,
            &startup,
        )?;
        report_mcp_demotions(&[], &mcp_connections);
        let mut provider = model_client(args, super::thinking::reported(args).is_some(), true)?;
        set_read_image_policy(&read_image_model, args, &args.provider, &args.model);

        // Subprocesses must inherit the frontend's live controls rather than
        // re-resolving them from project settings when a worker is replaced.
        let live_controls = if args.stdin_control {
            std::env::var(super::process::LIVE_CONTROLS_ENV)
                .ok()
                .map(|value| serde_json::from_str::<(Option<bool>, Option<bool>)>(&value))
                .transpose()
                .map_err(|error| {
                    pi_rs::Error::Config(format!("invalid worker live controls: {error}"))
                })?
        } else {
            None
        };
        let mut retry_settings = args.settings.retry_settings();
        if let Some((_, Some(enabled))) = live_controls {
            retry_settings.enabled = enabled;
        }
        let catalog = Arc::new(LiveMcpCatalog {
            args: args.clone(),
            builtin_tool_search,
            resources: std::sync::Mutex::new(local_resources.clone()),
            configured_namespaces: discovered.configured_namespaces.clone(),
            state: std::sync::Mutex::new(McpCatalogState {
                servers: mcp_connections.clone(),
                declarations,
                installed_ids: mcp_connections
                    .iter()
                    .map(|server| server.id().to_owned())
                    .collect(),
            }),
            startups: std::sync::Mutex::new(std::mem::take(&mut startups)),
            allow_background: share_services.is_none(),
            refresh: tokio::sync::Mutex::new(()),
            closing: Default::default(),
        });
        registry.set_refresher(catalog.clone());
        provider.mcp_catalog = Some(catalog.clone());
        Ok(Runtime {
            retry: pi_rs::RetryControl::new(retry_settings),
            auto_compaction: pi_rs::AutoCompactionControl::new(
                live_controls
                    .and_then(|(enabled, _)| enabled)
                    .unwrap_or_else(|| args.settings.auto_compaction_enabled()),
            ),
            provider,
            operation_models,
            read_image_model,
            registry,
            coding_workspace,
            extension_sources,
            session_services,
            loaded_extension_packages,
            shell,
            system_prompt,
            resources: local_resources,
            resource_origins: ResourceOrigins::default(),
            catalog,
            mcp_sign_in: discovered
                .sign_in
                .iter()
                .map(|pending| pending.name.clone())
                .collect(),
            mcp_auth_required: discovered
                .sign_in
                .into_iter()
                .map(|pending| (pending.name.clone(), pending))
                .collect(),
            mcp_inspection: discovered.inspection,
        })
    }
    .await;
    if result.is_err() {
        let pending = startups
            .pending
            .into_values()
            .map(mcp_config::BackgroundDiscovery::close);
        tokio::join!(
            futures_util::future::join_all(pending),
            futures_util::future::join_all(
                mcp_connections
                    .iter()
                    .map(|connection| connection.close_unpublished()),
            ),
        );
    }
    result
}

fn set_read_image_policy(
    policy: &ReadImageModel,
    args: &Cli,
    provider: &super::providers::Provider,
    model: &str,
) {
    let profile = args.model_metadata(provider, model);
    policy.set_profile(
        model,
        profile.as_ref().and_then(|model| model.supports_images()),
        profile.as_ref().and_then(|model| model.image_resize()),
    );
}

fn shell_session_context(args: &Cli, session: &Session) -> ShellContext {
    ShellContext {
        id: session.session_id(),
        path: (!args.no_session && !args.ephemeral_worker_session).then(|| args.session.clone()),
        provider: args.provider.id().into(),
        model: args.model.clone(),
        reasoning_level: Some(args.thinking.clone().unwrap_or_else(|| "off".into())),
    }
}

pub(super) fn effective_limits(args: &Cli) -> Limits {
    Limits {
        model_requests: args.max_requests,
        output_tokens_per_request: args.effective_max_output_tokens(),
        output_tokens_per_run: args.output_budget,
        model_timeout: Duration::from_secs(args.model_timeout_secs),
        tool_timeout: args.tool_timeout(),
        context_window: args.effective_context_window(),
        compaction_tokens: None,
    }
}

pub(super) fn model_client(
    args: &Cli,
    reported: bool,
    observe: bool,
) -> Result<super::image_policy::WorkbenchModel> {
    let client = args
        .connect_provider(&args.provider, Some(&args.model))?
        .with_context_probes(args.allow_model_probes())
        .with_model_options(args, reported)?;
    let strict_policy = client.uses_final_strict_policy().then(|| {
        Arc::new(super::image_policy::FinalStrictPolicy {
            profiles: args.model_profiles.clone(),
            provider: args.provider.clone(),
            selected_model: args.model.clone(),
            explicit_endpoint: args
                .explicit_endpoint_for(&args.provider)
                .map(str::to_owned),
            bound_support: None,
        })
    });
    Ok(super::image_policy::WorkbenchModel {
        mcp_catalog: None,
        strict_policy,
        prompt_models: Some(Arc::new(super::image_policy::PromptModels {
            profiles: args.model_profiles.clone(),
            provider: args.provider.clone(),
            endpoint: args
                .model_endpoint_for(&args.provider, Some(&args.model))
                .to_owned(),
        })),
        client: if observe { client.observe() } else { client },
        block_images: args.settings.block_model_images(),
        supports_images: args
            .selected_model_metadata()
            .and_then(|model| model.supports_images())
            .or_else(|| args.llama_chat_model().map(|model| model.images)),
        price: args.selected_model_metadata().and_then(|model| model.cost),
        session_affinity: args.model_profiles.session_affinity(
            &args.provider,
            &args.model,
            args.model_endpoint_for(&args.provider, Some(&args.model)),
        ),
    })
}

fn report_mcp_demotions(
    previous: &[Arc<pi_rs_coding_agent::mcp::McpExtension>],
    current: &[Arc<pi_rs_coding_agent::mcp::McpExtension>],
) {
    for server in current {
        let old = previous
            .iter()
            .find(|old| old.server_name == server.server_name);
        let demoted = server
            .demoted_direct_tools()
            .iter()
            .filter(|name| old.is_none_or(|old| !old.demoted_direct_tools().contains(*name)))
            .map(|name| format!("{name:?}"))
            .collect::<Vec<_>>();
        if !demoted.is_empty() {
            eprintln!(
                "MCP {} requires Codemode for {} because model APIs reject names in the input schema.",
                server.server_name,
                demoted.join(", ")
            );
        }
    }
}

fn mcp_search_tools(
    selection: &super::tool_selection::Selection,
    server: &McpExtension,
) -> Vec<pi_rs::ToolSpec> {
    let tools = if selection.declares_mcp() {
        server.deferred_tools()
    } else {
        server
            .tools()
            .into_iter()
            .filter(|tool| tool.is_model_declarable())
            .map(|tool| tool.spec())
            .collect()
    };
    tools
        .into_iter()
        .filter(|tool| selection.includes(&tool.name))
        .collect()
}

fn tool_discovery(
    args: &Cli,
    registry: &Registry,
    mcp_connections: &[Arc<pi_rs_coding_agent::mcp::McpExtension>],
    startup: &[McpStartupRow],
) -> Result<(
    super::tool_selection::Selection,
    Vec<pi_rs_extensions::tool_search::SearchDocument>,
    std::collections::BTreeSet<String>,
)> {
    let mut selection = super::tool_selection::Selection::new(args)?;
    for connection in mcp_connections {
        let extension: Arc<dyn Extension> = connection.clone();
        if registry.contains_extension_instance(&extension) {
            selection.register_mcp_aliases(connection.tool_selection_aliases());
            selection.register_mcp_exclusion_aliases(connection.tool_exclusion_aliases());
        }
    }
    let documents: Vec<_> = mcp_connections
        .iter()
        .flat_map(|connection| {
            mcp_search_tools(&selection, connection)
                .into_iter()
                .map(|tool| pi_rs_extensions::tool_search::SearchDocument {
                    tool,
                    namespace: format!("{} {}", connection.server_name, connection.description),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let hidden: std::collections::BTreeSet<_> = documents
        .iter()
        .map(|document| document.tool.name.clone())
        .collect();
    if startup.iter().any(|row| row.exposure.deferred)
        || mcp_connections
            .iter()
            .any(|connection| connection.has_deferred())
    {
        selection.enable_automatic("tool_search");
    }
    if (startup.iter().any(|row| row.exposure.codemode)
        || mcp_connections
            .iter()
            .any(|connection| connection.has_codemode()))
        && registry.tool_reaches_tools("codemode")
        && mcp_config::auto_enable_codemode(args)?
    {
        selection.enable_automatic("codemode");
    }
    Ok((selection, documents, hidden))
}

fn mcp_tool_search(
    documents: Vec<pi_rs_extensions::tool_search::SearchDocument>,
    registry: &Registry,
    servers: &[Arc<McpExtension>],
) -> pi_rs_extensions::tool_search::ToolSearch {
    let original_names = servers
        .iter()
        .filter(|server| {
            let extension: Arc<dyn Extension> = (*server).clone();
            registry.contains_extension_instance(&extension)
        })
        .flat_map(|server| server.tool_search_original_names())
        .map(|(published, original)| (published.to_owned(), original.to_owned()))
        .collect();
    pi_rs_extensions::tool_search::ToolSearch::with_mcp_names(documents, original_names)
}

fn select_tools(
    registry: &mut Registry,
    selection: &super::tool_selection::Selection,
    hidden: &std::collections::BTreeSet<String>,
    resources: &resources::Resources,
    args: &Cli,
    mcp_connections: &[Arc<pi_rs_coding_agent::mcp::McpExtension>],
    startup: &[McpStartupRow],
) -> Result<String> {
    let only_code = args.settings.value()["codemode"]["mode"].as_str() == Some("only");
    registry.retain_tools(|tool| selection.callable(&tool.name));
    // The built-in search extension removes unloaded schemas before a
    // request. Without that hook, omit them here while retaining nested calls.
    let filters_requests = registry
        .registered_tool("tool_search")
        .is_some_and(|tool| tool.extension_id == "tool-search");
    let active: Vec<_> = registry
        .tool_specs()
        .into_iter()
        .filter(|tool| {
            tool.name != super::operation_models::TOOL
                && selection.includes(&tool.name)
                && (filters_requests || !hidden.contains(&tool.name))
        })
        .map(|tool| tool.name)
        .collect();
    registry.set_active_tools(active)?;
    let selection = selection.clone();
    registry.set_dynamic_tool_selection(move |tool| {
        selection
            .callable(&tool.name)
            .then(|| tool.name != super::operation_models::TOOL && selection.includes(&tool.name))
    });
    let visible_tools: Vec<_> = registry
        .active_tool_specs()
        .into_iter()
        .filter(|tool| {
            !hidden.contains(&tool.name)
                && (!only_code || matches!(tool.name.as_str(), "codemode" | "tool_search"))
        })
        .collect();
    let (preamble, mut sections) =
        resources.system_prompt_sections(DEFAULT_SYSTEM_PROMPT, &visible_tools, &args.workspace);
    if !hidden.is_empty() || !startup.is_empty() {
        let mut servers = if hidden.is_empty()
            && !startup
                .iter()
                .any(|row| row.exposure.codemode || row.exposure.deferred)
        {
            String::from("MCP server discovery status.")
        } else {
            String::from(
                "Use codemode searchTools() or tool_search to discover tools from these servers.",
            )
        };
        for connection in mcp_connections {
            servers.push_str(&format!(
                "\n- {}: {}",
                connection.server_name, connection.description
            ));
        }
        let show_pending_namespaces = visible_tools.iter().any(|tool| tool.name == "codemode")
            && registry.tool_resolves_pending_namespaces("codemode");
        for row in startup {
            servers.push_str(&format!("\n- {}: {}", row.name, row.status));
            if show_pending_namespaces
                && row.status == "connecting"
                && (row.exposure.codemode || row.exposure.deferred)
            {
                let namespace = pi_rs_coding_agent::mcp::tool_namespace(&row.name);
                servers.push_str(&format!(
                    " (`{namespace}`: `api({namespace:?})` or a Codemode call by name waits for this server)"
                ));
            }
        }
        sections.push(("mcp_servers".into(), servers));
    }
    Ok(registry.compose_system_prompt(preamble, sections))
}

struct LocalCommandPolicy(CommandPolicy);
#[async_trait::async_trait]
impl pi_rs::Extension for LocalCommandPolicy {
    fn id(&self) -> &str {
        self.0.id()
    }
    async fn before_tool(
        &self,
        name: &str,
        arguments: &serde_json::Value,
        context: &pi_rs::ToolContext,
        state: Option<&pi_rs::ExtensionState>,
    ) -> pi_rs::ExtensionResult<pi_rs::Decision> {
        if matches!(name, "bash" | "powershell") {
            Ok(pi_rs::Decision::Allow)
        } else {
            self.0.before_tool(name, arguments, context, state).await
        }
    }
}

#[cfg(test)]
mod live_mcp_catalog_tests;

#[cfg(test)]
mod session_lifecycle_tests {
    use super::*;
    use clap::Parser;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct StartupHook {
        ran: Arc<AtomicBool>,
        append: bool,
    }

    #[async_trait::async_trait]
    impl Extension for StartupHook {
        fn id(&self) -> &str {
            "startup-hook"
        }

        fn handles_lifecycle(&self) -> bool {
            true
        }

        fn handles_session_lifecycle(&self) -> bool {
            true
        }

        async fn lifecycle_with_host(
            &self,
            event: &pi_rs::LifecycleEvent,
            _: Option<&pi_rs::ExtensionState>,
            host: Arc<dyn pi_rs::ToolHost>,
        ) -> pi_rs::ExtensionResult<()> {
            assert!(matches!(event, pi_rs::LifecycleEvent::SessionStart { .. }));
            self.ran.store(true, Ordering::Relaxed);
            if self.append {
                host.append_entry(pi_rs::CustomEntry {
                    custom_type: "startup-test".into(),
                    data: None,
                })
                .await?;
            }
            Ok(())
        }
    }

    #[test]
    fn edit_preview_arguments_cache_is_optional_and_bounded() {
        let args = json!({"path":"authorized.txt","edits":[{"oldText":"a","newText":"b"}]});
        let operation = Uuid::new_v4();
        let disabled = EditPreviewState::new(Some(pi_rs::ToolRenderShell::SelfFramed), false);
        assert_eq!(disabled.shell(), Some(pi_rs::ToolRenderShell::SelfFramed));
        disabled.remember_arguments(operation, &args);
        assert!(disabled.authorized_arguments.is_none());
        assert!(disabled.arguments(operation).is_none());

        let enabled = EditPreviewState::new(Some(pi_rs::ToolRenderShell::Default), true);
        enabled.remember_arguments(operation, &args);
        let stored = enabled.arguments(operation).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&stored).unwrap(),
            args
        );
        for _ in 0..EDIT_RENDER_CACHE_ENTRIES {
            enabled.remember_arguments(Uuid::new_v4(), &args);
        }
        assert!(enabled.arguments(operation).is_none());
        let mut cache = enabled
            .authorized_arguments
            .as_ref()
            .unwrap()
            .lock()
            .unwrap();
        assert_eq!(cache.entries.len(), EDIT_RENDER_CACHE_ENTRIES);
        assert_eq!(cache.bytes, EDIT_RENDER_CACHE_ENTRIES * stored.len());

        let oldest = Uuid::new_v4();
        let newest = Uuid::new_v4();
        cache.insert(oldest, vec![0; EDIT_RENDER_CACHE_BYTES / 2]);
        cache.insert(newest, vec![0; EDIT_RENDER_CACHE_BYTES / 2 + 1]);
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.entries[0].0, newest);
        assert_eq!(cache.bytes, EDIT_RENDER_CACHE_BYTES / 2 + 1);

        cache.insert(newest, vec![0; EDIT_RENDER_CACHE_BYTES + 1]);
        assert!(cache.entries.is_empty());
        assert_eq!(cache.bytes, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn edit_preview_frame_wait_expires_and_cleans_up() {
        let frames = EditPreviewState::default();
        let cancellation = CancellationToken::new();
        let operation = Uuid::new_v4();
        assert!(
            !frames
                .wait_for_frame(operation, &cancellation, || {
                    frames.release(Uuid::new_v4());
                })
                .await
        );
        assert!(frames.pending.lock().unwrap().is_empty());

        let waiting = frames.wait_for_frame(operation, &cancellation, || cancellation.cancel());
        assert!(!waiting.await);
        assert!(frames.pending.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn preview_timeout_is_reported_while_reaping_holds_the_slot() {
        let slot = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = slot.clone().try_acquire_owned().unwrap();
        let (reply, result) = oneshot::channel();
        let (allow_reap, reaping) = oneshot::channel();
        let supervisor = tokio::spawn(report_edit_preview_failure(
            reply,
            PreviewResult::Omitted("preview exceeded the time limit"),
            permit,
            async move {
                reaping.await.unwrap();
                Ok(())
            },
        ));

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), result)
                .await
                .expect("the preview result must arrive while reaping is blocked")
                .unwrap(),
            PreviewResult::Omitted("preview exceeded the time limit")
        );
        assert!(slot.clone().try_acquire_owned().is_err());

        allow_reap.send(()).unwrap();
        supervisor.await.unwrap();
        assert_eq!(slot.available_permits(), 1);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn preview_process_is_killed_on_timeout_cancellation_and_future_drop() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let executable = root.path().join("slow-preview");
        std::fs::write(
            &executable,
            "#!/bin/sh\nprintf '%s' $$ > \"$(dirname \"$0\")/pid\"\nexec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let marker = root.path().join("pid");
        let slot = Arc::new(tokio::sync::Semaphore::new(1));

        for action in ["timeout", "cancel", "drop"] {
            let _ = std::fs::remove_file(&marker);
            let cancellation = CancellationToken::new();
            let task_cancel = cancellation.clone();
            let task_slot = slot.clone();
            let path = executable.clone();
            let workspace = root.path().to_owned();
            let task = tokio::spawn(async move {
                run_edit_preview(
                    task_slot,
                    &task_cancel,
                    &path,
                    &workspace,
                    &json!({}),
                    // Long enough for the script to record its pid on a busy
                    // machine; macOS can be slow to start a new executable.
                    if action == "timeout" {
                        Duration::from_secs(3)
                    } else {
                        Duration::from_secs(30)
                    },
                )
                .await
            });
            let pid: i32 = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(contents) = std::fs::read_to_string(&marker)
                        && let Ok(pid) = contents.parse()
                    {
                        break pid;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let busy = run_edit_preview(
                slot.clone(),
                &CancellationToken::new(),
                &executable,
                root.path(),
                &json!({}),
                Duration::from_secs(1),
            )
            .await;
            assert_eq!(
                busy,
                PreviewResult::Omitted("another preview is still running")
            );
            match action {
                "cancel" => cancellation.cancel(),
                "drop" => task.abort(),
                _ => {}
            }
            let result = tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .unwrap();
            match action {
                "cancel" => assert_eq!(result.unwrap(), PreviewResult::Cancelled),
                "timeout" => assert_eq!(
                    result.unwrap(),
                    PreviewResult::Omitted("preview exceeded the time limit")
                ),
                _ => assert!(result.unwrap_err().is_cancelled()),
            }
            tokio::time::timeout(Duration::from_secs(2), async {
                while unsafe { libc::kill(pid, 0) } == 0 {
                    assert_eq!(
                        slot.available_permits(),
                        0,
                        "slot released before child exit"
                    );
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                while slot.available_permits() == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("preview child must exit and release its slot");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn json_startup_validates_unused_imported_branch_only_when_emitting_entries() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.jsonl");
        std::fs::write(&path, concat!(
            "{\"type\":\"session\",\"version\":3}\n",
            "{\"type\":\"message\",\"id\":\"unused\",\"parentId\":null,\"message\":{\"role\":\"user\",\"content\":\"unused branch\"}}\n",
            "{\"type\":\"message\",\"id\":\"active\",\"parentId\":null,\"message\":{\"role\":\"user\",\"content\":\"active branch\"}}\n",
        )).unwrap();
        let imported = crate::session_import::read(&path).unwrap();
        imported.validated_pi_conversion_counts().unwrap();
        let mut records = imported.records().to_vec();
        let source = records
            .iter_mut()
            .find_map(|record| match &mut record.event {
                pi_rs::Event::SourceEntry { entry, .. } if entry["id"] == "unused" => Some(entry),
                _ => None,
            })
            .unwrap();
        source["message"]["content"] = json!("corrupt source");
        let metadata: std::collections::BTreeMap<_, _> = imported
            .records()
            .iter()
            .filter_map(|record| {
                imported
                    .record_metadata(record.id)
                    .map(|value| (record.id, value.clone()))
            })
            .collect();
        let mut args = Cli::try_parse_from([
            "pi",
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
        ])
        .unwrap();
        args.workspace = directory.path().to_owned();

        for append in [false, true] {
            let mut session =
                Session::from_records_with_metadata(records.clone(), metadata.clone()).unwrap();
            assert!(matches!(
                session.current_messages().last(),
                Some(pi_rs::Message::User { content }) if content == "active branch"
            ));
            let validation_error = session
                .validated_pi_conversion_counts()
                .unwrap_err()
                .to_string();
            assert!(validation_error.contains("invalid imported Pi conversion provenance"));

            let ran = Arc::new(AtomicBool::new(false));
            let mut runtime = configure(&args, false).await.unwrap();
            runtime
                .registry
                .register(Arc::new(StartupHook {
                    ran: ran.clone(),
                    append,
                }))
                .unwrap();
            let result = runtime
                .session_lifecycle_owned(
                    &args,
                    &mut session,
                    pi_rs::LifecycleEvent::SessionStart {
                        reason: pi_rs::SessionStartReason::Startup,
                        previous_session_file: None,
                    },
                    true,
                )
                .await;
            assert!(ran.load(Ordering::Relaxed), "{result:?}");
            if append {
                assert_eq!(result.unwrap_err().to_string(), validation_error);
            } else {
                result.unwrap();
            }
            assert_eq!(
                session.records().iter().any(|record| matches!(
                    &record.event,
                    pi_rs::Event::CustomEntry { entry } if entry.custom_type == "startup-test"
                )),
                append
            );
            runtime.close().await.unwrap();
        }
    }
}

#[cfg(test)]
mod standalone_share_tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn share_session_copy_preserves_imported_provenance_and_compaction_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.jsonl");
        std::fs::write(&path, concat!(
            "{\"type\":\"session\",\"version\":3}\n",
            "{\"type\":\"message\",\"id\":\"u\",\"parentId\":null,\"message\":{\"role\":\"user\",\"content\":\"question\"}}\n",
            "{\"type\":\"compaction\",\"id\":\"c\",\"parentId\":\"u\",\"firstKeptEntryId\":\"u\",\"summary\":\"summary\",\"tokensBefore\":42,\"fromHook\":true,\"details\":{\"source\":\"extension\"}}\n",
        )).unwrap();
        let source = crate::session_import::read(&path).unwrap();
        let expected_counts = source.validated_pi_conversion_counts().unwrap();
        let copy = standalone_share_session_copy(&source).unwrap();
        assert_eq!(copy.session_id(), source.session_id());
        assert_eq!(copy.head(), source.head());
        assert_eq!(
            copy.validated_pi_conversion_counts().unwrap(),
            expected_counts
        );
        let compacted = copy
            .records()
            .iter()
            .find(|record| matches!(record.event, pi_rs::Event::Compacted { .. }))
            .unwrap();
        assert_eq!(
            copy.record_metadata(compacted.id),
            Some(&serde_json::json!({"fromExtension":true,"details":{"source":"extension"}}))
        );
    }

    struct LifecycleRecorder {
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
        invalid_prompt: Option<std::path::PathBuf>,
    }

    #[async_trait::async_trait]
    impl pi_rs::Extension for LifecycleRecorder {
        fn id(&self) -> &str {
            "share-lifecycle-recorder"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        fn handles_resource_discovery(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &pi_rs::LifecycleEvent,
            _: Option<&pi_rs::ExtensionState>,
        ) -> pi_rs::ExtensionResult<()> {
            let event = match event {
                pi_rs::LifecycleEvent::SessionStart {
                    reason: pi_rs::SessionStartReason::Startup,
                    previous_session_file: None,
                } => "start",
                pi_rs::LifecycleEvent::SessionShutdown {
                    reason: pi_rs::SessionShutdownReason::Quit,
                    target_session_file: None,
                } => "shutdown",
                _ => "unexpected",
            };
            self.events.lock().unwrap().push(event);
            Ok(())
        }
        async fn discover_resources(
            &self,
            _: &pi_rs::ResourceDiscoveryEvent,
            _: Option<&pi_rs::ExtensionState>,
        ) -> pi_rs::ExtensionResult<pi_rs::DiscoveredResources> {
            self.events.lock().unwrap().push("discover");
            if let Some(path) = &self.invalid_prompt {
                std::fs::write(path, vec![b'x'; 64 * 1024 + 1]).unwrap();
            }
            Ok(pi_rs::DiscoveredResources::default())
        }
        async fn shutdown(&self) -> pi_rs::ExtensionResult<()> {
            self.events.lock().unwrap().push("close");
            Ok(())
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn standalone_share_pairs_session_start_and_shutdown_on_success_and_failure() {
        for fail in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let prompt = directory.path().join("prompt.md");
            std::fs::write(&prompt, "test prompt").unwrap();
            let source = Session::open(&path).unwrap();
            let original = std::fs::read(&path).unwrap();
            let mut args = Cli::try_parse_from([
                "pi",
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-skills",
                "--no-context-files",
                "--endpoint",
                "http://127.0.0.1:1/v1/chat/completions",
            ])
            .unwrap();
            args.workspace = directory.path().to_owned();
            args.session = path.clone();
            args.system_prompt = Some(prompt.clone());
            let mut runtime = configure(&args, false).await.unwrap();
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            runtime
                .registry
                .register(Arc::new(LifecycleRecorder {
                    events: events.clone(),
                    invalid_prompt: fail.then_some(prompt),
                }))
                .unwrap();
            let session = Session::from_records(source.records().to_vec()).unwrap();
            let result = standalone_share_snapshot_with_runtime(
                &args,
                &source,
                session,
                runtime,
                tokio::time::Instant::now() + Duration::from_secs(5),
                &super::super::share_refresh::Broker::new(),
            )
            .await;
            assert_eq!(result.is_err(), fail);
            assert_eq!(
                *events.lock().unwrap(),
                ["start", "discover", "shutdown", "close"]
            );
            assert_eq!(std::fs::read(path).unwrap(), original);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn standalone_share_keeps_active_tools_after_imported_system_checkpoint() {
        for checkpoint in [
            serde_json::json!({"type":"message","id":"s","parentId":null,"message":{"role":"system","content":[{"type":"text","text":"checkpoint prompt"}]}}),
            serde_json::json!({"type":"compaction","id":"c","parentId":null,"firstKeptEntryId":"c","summary":"prior","systemMessage":{"role":"system","content":[{"type":"text","text":"checkpoint prompt"}]}}),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("source.jsonl");
            let entries = [
                serde_json::json!({"type":"session","version":3}),
                checkpoint,
            ];
            std::fs::write(
                &path,
                entries
                    .iter()
                    .map(|entry| entry.to_string() + "\n")
                    .collect::<String>(),
            )
            .unwrap();
            let original = std::fs::read(&path).unwrap();
            let source = super::super::session_import::read(&path).unwrap();
            let mut args = Cli::try_parse_from([
                "pi",
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-skills",
                "--no-context-files",
                "--endpoint",
                "http://127.0.0.1:1/v1/chat/completions",
            ])
            .unwrap();
            args.workspace = directory.path().to_owned();
            args.session = path.clone();
            let runtime = configure(&args, false).await.unwrap();
            let expected = runtime.share_base().tools;
            assert!(!expected.is_empty());
            let session = Session::from_records(source.records().to_vec()).unwrap();
            let snapshot = standalone_share_snapshot_with_runtime(
                &args,
                &source,
                session,
                runtime,
                tokio::time::Instant::now() + Duration::from_secs(5),
                &super::super::share_refresh::Broker::new(),
            )
            .await
            .unwrap();
            assert_eq!(snapshot.context.system_prompt, "checkpoint prompt");
            assert_eq!(snapshot.context.tools, expected);
            assert_eq!(std::fs::read(path).unwrap(), original);
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn slow_preparation_waits_for_metadata_without_detaching() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let session = Session::open(&path).unwrap();
        let original = std::fs::read(&path).unwrap();
        let mut args = Cli::try_parse_from([
            "pi",
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-skills",
            "--no-context-files",
            "--endpoint",
            "http://127.0.0.1:1/v1/chat/completions",
        ])
        .unwrap();
        args.workspace = directory.path().to_owned();
        args.session = path.clone();
        let (release, gate) = tokio::sync::oneshot::channel();
        let refresh = super::super::share_refresh::Broker::new();
        let mut preparation = Box::pin(standalone_share_snapshot_after(
            &args,
            &session,
            &refresh,
            async {
                let _ = gate.await;
            },
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(11), &mut preparation)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        let snapshot = preparation.await.unwrap();
        assert_eq!(snapshot.session_id, session.session_id());
        assert_eq!(snapshot.head, session.head());
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn standalone_share_deadline_stops_preparation_before_configure() {
        let args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        let source = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let refresh = super::super::share_refresh::Broker::new();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let Err(error) = standalone_share_snapshot_after(&args, &source, &refresh, async {
            let _ = gate.await;
        })
        .await
        else {
            panic!("preparation should time out");
        };
        assert!(
            error
                .to_string()
                .contains("Radius share preparation timed out")
        );
        assert!(release.send(()).is_err());
        refresh.finish().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelling_preparation_drops_it_without_starting_configure() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let session = Session::open(&path).unwrap();
        let original = std::fs::read(&path).unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline", "--no-trust"]).unwrap();
        args.session = path.clone();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let refresh = super::super::share_refresh::Broker::new();
        let mut preparation = Box::pin(standalone_share_snapshot_after(
            &args,
            &session,
            &refresh,
            async {
                let _ = gate.await;
            },
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut preparation)
                .await
                .is_err()
        );
        drop(preparation);
        assert!(release.send(()).is_err());
        assert_eq!(std::fs::read(path).unwrap(), original);
    }
}

#[cfg(test)]
mod resource_origin_tests {
    use super::*;

    #[test]
    fn native_model_prompt_uses_the_catalog_name_on_the_bound_provider() {
        use clap::Parser;
        use pi_rs::Model;

        for (provider, api, path, name) in [
            ("first", "openai-responses", "v1", "Catalog name"),
            ("second", "anthropic-messages", "v1/messages", "Other name"),
        ] {
            let mut args = Cli::parse_from(["pi", "--offline"]);
            let endpoint = format!("http://127.0.0.1:1234/{path}");
            args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
                "providers": {(provider): {
                    "api": api,
                    "baseUrl": endpoint,
                    "models": [{"id": "same-id", "name": name}]
                }}
            }))
            .unwrap();
            args.provider = args.model_profiles.provider(provider).unwrap();
            args.model = "same-id".into();
            args.endpoint = endpoint;
            args.api_key = Some("fixture".into());
            let adapter = model_client(&args, false, false).unwrap();
            let known = adapter.system_prompt_identity("same-id").unwrap();
            assert_eq!(
                (known.provider.as_str(), known.name.as_str()),
                (provider, name)
            );
            let unknown = adapter.system_prompt_identity("unlisted").unwrap();
            assert_eq!(
                (unknown.provider.as_str(), unknown.name.as_str()),
                (provider, "unlisted")
            );
        }
    }

    #[test]
    fn runtime_final_strict_policy_tracks_adapter_support() {
        use clap::Parser;
        for (api, path, expected) in [
            ("openai-responses", "v1", true),
            ("openai-completions", "v1", true),
            ("anthropic-messages", "v1/messages", false),
            ("google-generative-ai", "v1", false),
        ] {
            let endpoint = format!("http://127.0.0.1:1234/{path}");
            let mut args = super::super::Cli::parse_from(["pi"]);
            args.model_profiles =
                super::super::model_profiles::Profiles::parse(&json!({"providers":{"fixture":{
                    "api":api, "baseUrl":endpoint, "models":[{"id":"a"}]
                }}}))
                .unwrap();
            args.provider = args.model_profiles.provider("fixture").unwrap();
            args.model = "a".into();
            args.endpoint = endpoint;
            args.api_key = Some("fixture".into());
            let model = model_client(&args, false, false).unwrap();
            assert_eq!(model.strict_policy.is_some(), expected, "{api}");
        }

        let mut args = super::super::Cli::parse_from(["pi"]);
        args.provider = args.model_profiles.provider("amazon-bedrock").unwrap();
        args.model = "anthropic.claude-fable-5-2".into();
        args.endpoint.clear();
        assert!(
            model_client(&args, false, false)
                .unwrap()
                .strict_policy
                .is_some()
        );
    }

    #[test]
    fn runtime_preserves_explicit_llama_image_capabilities() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi"]);
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&json!({"providers":{"llama.cpp":{
                "api":"openai-completions", "baseUrl":"http://127.0.0.1:1234/v1",
                "models":[{"id":"text","input":["text"]},
                          {"id":"vision","input":["text","image"]},
                          {"id":"unspecified"}]
            }}}))
            .unwrap();
        args.provider = args.model_profiles.provider("llama.cpp").unwrap();
        args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        args.api_key = Some("fixture-key".into());
        for (model, expected) in [
            ("text", Some(false)),
            ("vision", Some(true)),
            ("unspecified", Some(false)),
            ("unconfigured", None),
        ] {
            args.model = model.into();
            assert_eq!(
                model_client(&args, false, false).unwrap().supports_images,
                expected
            );
        }
    }

    struct InlineCommand;
    impl pi_rs::Extension for InlineCommand {
        fn id(&self) -> &str {
            "custom"
        }
        fn commands(&self) -> &[&str] {
            &["set"]
        }
    }

    #[test]
    fn command_provenance_distinguishes_inline_from_builtin() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(pi_rs_extensions::Notes))
            .unwrap();
        registry.register(Arc::new(InlineCommand)).unwrap();
        let commands = registry.registered_commands();
        let builtin = commands
            .iter()
            .find(|command| command.extension_id == "notes" && command.name == "set")
            .unwrap();
        let inline = commands
            .iter()
            .find(|command| command.extension_id == "custom")
            .unwrap();
        assert_eq!(builtin.invocation_name, "set:1");
        assert_eq!(inline.invocation_name, "set:2");
        assert_eq!(
            synthetic_command_source(builtin),
            json!({"path":"builtin:notes", "source":"builtin", "scope":"user", "origin":"top-level"})
        );
        assert_eq!(
            synthetic_command_source(inline),
            json!({"path":"<inline:custom>", "source":"inline", "scope":"temporary", "origin":"top-level"})
        );
    }

    #[test]
    fn discovered_resource_sources_distinguish_inline_builtin_and_files() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(pi_rs_extensions::Notes))
            .unwrap();
        registry.register(Arc::new(InlineCommand)).unwrap();
        let mut item = pi_rs::ExtensionResources {
            extension_id: "custom".into(),
            source: None,
            resources: Default::default(),
        };
        assert_eq!(
            discovered_resource_source(&item, &registry),
            "extension:inline:custom"
        );
        item.extension_id = "notes".into();
        assert_eq!(
            discovered_resource_source(&item, &registry),
            "extension:builtin:notes"
        );
        item.source = Some("/extensions/example.ts".into());
        assert_eq!(
            discovered_resource_source(&item, &registry),
            "extension:example"
        );
        item.source = Some("/extensions/example.js".into());
        assert_eq!(
            discovered_resource_source(&item, &registry),
            "extension:example"
        );
        item.source = Some("/extensions/native.exe".into());
        assert_eq!(
            discovered_resource_source(&item, &registry),
            "extension:native.exe"
        );
    }

    #[test]
    fn extension_paths_resolve_against_workspace_with_home_and_file_urls() {
        let directory = tempfile::tempdir().unwrap();
        let cwd = directory.path();
        assert_eq!(
            resolve_discovered_path(std::path::Path::new(" resources/skills "), cwd).unwrap(),
            cwd.join("resources/skills")
        );
        let target = cwd.join("a b.md");
        let url = reqwest::Url::from_file_path(&target).unwrap();
        assert_eq!(
            resolve_discovered_path(std::path::Path::new(url.as_str()), cwd).unwrap(),
            target
        );
        if let Some(home) = super::super::packages::filter_home_dir() {
            let home = pi_rs_coding_agent::package_filter::normalize_filter_home(&home, "example");
            let expected = pi_rs_coding_agent::package_filter::normalize_filter_path(&cwd.join(home));
            assert_eq!(
                resolve_discovered_path(std::path::Path::new("~/example"), cwd).unwrap(),
                expected
            );
        }
        assert!(
            resolve_discovered_path(std::path::Path::new("file://invalid-host/x"), cwd).is_err()
        );
    }

    #[test]
    fn discovered_paths_trim_only_ecmascript_whitespace() {
        let directory = tempfile::tempdir().unwrap();
        let cwd = directory.path();
        std::fs::write(cwd.join("review.md"), "plain").unwrap();
        let named = cwd.join("\u{0085}review.md");
        std::fs::write(&named, "with NEL").unwrap();

        for spelling in ["\u{0085}review.md", " \u{feff}\u{0085}review.md "] {
            let path = std::path::Path::new(spelling);
            let resolved = resolve_discovered_path(path, cwd).unwrap();
            assert_eq!(resolved, named);
            assert_eq!(std::fs::read_to_string(resolved).unwrap(), "with NEL");
        }
    }

    #[test]
    fn discovered_resource_origin_uses_real_path_and_extension_source() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let resource = base.join("skills/example/SKILL.md");
        std::fs::create_dir_all(resource.parent().unwrap()).unwrap();
        std::fs::write(&resource, "content").unwrap();
        let origins = vec![ResourceOrigin {
            root: base.join("skills"),
            source: "extension:fixture".into(),
            base_dir: Some(base.clone()),
        }];
        let source = ResourceOrigin::source_info(&resource, &origins).unwrap();
        assert_eq!(source["path"], json!(resource));
        assert_eq!(source["source"], "extension:fixture");
        assert_eq!(source["scope"], "temporary");
        assert_eq!(source["origin"], "top-level");
        assert_eq!(source["baseDir"], json!(base));
        assert!(ResourceOrigin::source_info(&base.join("skills-other/file"), &origins).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn discovered_resource_origin_matches_target_but_reports_selected_path() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let target = base.join("target/SKILL.md");
        let alias = base.join("alias/SKILL.md");
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::create_dir_all(alias.parent().unwrap()).unwrap();
        std::fs::write(&target, "content").unwrap();
        std::os::unix::fs::symlink(&target, &alias).unwrap();
        let origins = vec![ResourceOrigin {
            root: target,
            source: "extension:fixture".into(),
            base_dir: None,
        }];
        assert_eq!(
            ResourceOrigin::source_info(&alias, &origins).unwrap()["path"],
            json!(alias)
        );
    }
}
