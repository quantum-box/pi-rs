use std::io::{BufRead, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(crate) fn startup_timing_start() -> Option<std::time::Instant> {
    std::env::var("PI_TIMING")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|_| std::time::Instant::now())
}

pub(crate) fn startup_timing_elapsed(label: &str, start: Option<std::time::Instant>) {
    if let Some(start) = start {
        eprintln!("startup: {label}={:.1}ms", start.elapsed().as_millis());
    }
}

use clap::builder::{OsStringValueParser, TypedValueParser};
use clap::{FromArgMatches, Parser, Subcommand, ValueEnum};
use pi_rs::{
    CancellationToken, Compaction, Error, Event, InputKind, Notification, OperationState, Outcome,
    QueuedInput, Result, Session,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use uuid::Uuid;

mod acp;
mod agent_dir_arg;
mod anthropic_auth;
mod anthropic_federation;
mod attachments;
mod auth_cli;
mod auth_lock;
mod auth_login;
mod backend;
mod bug_report;
mod builtin_chat;
mod cache_stats;
mod cache_warming;
mod changelog;
mod chatgpt_auth;
mod cli_compat;
mod clipboard;
#[cfg(any(target_os = "linux", all(unix, test)))]
mod clipboard_wsl;
mod cloudflare_gateway;
mod codex_auth;
mod config;
mod copilot_auth;
mod extension_ui;
mod google_ai_ultra_auth;
mod http_proxy;
mod image_policy;
mod interactive;
mod kimi_auth;
mod locale;
mod mcp_config;
mod mcp_model_content;
mod meta_auth;
mod model_auth;
mod model_listing;
mod model_profiles;
mod model_sampling;
mod model_selection;
mod model_thinking_levels;
mod models_json;
mod openrouter_auth;
mod openrouter_catalog;
mod operation_models;
mod packages;
mod pi_messages;
mod process;
mod program_resume;
mod project_trust;
mod providers;
mod vertex_auth;
#[cfg(windows)]
mod windows_file_identity;
mod xai_auth;
use providers::Provider;
mod platform;
mod radius_auth;
mod radius_catalog;
mod resource_paths;
mod resources;
mod rpc;
mod rpc_entries;
mod rpc_events;
mod rpc_messages;
mod runtime;
mod session_html_output;
mod session_import;
mod session_services;
mod sessions;
mod share_refresh;
use pi_rs::StreamingJson;
mod thinking;
mod tool_selection;
mod ui;

static TEXT_OUTPUT: AtomicBool = AtomicBool::new(false);

const DEFAULT_SYSTEM_PROMPT: &str = "You are a coding assistant running inside pi, a coding agent harness. Help users inspect files, run commands, and modify code.";

type RpcModelImages = std::sync::Arc<std::sync::Mutex<rpc::ModelImageCache>>;

#[derive(Parser, Clone)]
#[command(
    name = "pi-rs",
    version = env!("PI_RS_CLI_VERSION"),
    about,
    args_override_self = true,
    after_help = "Pi aliases: -v (--version), -nt (--no-tools), -nbt (--no-builtin-tools), -xt (--exclude-tools), -ne (--no-extensions), -ns (--no-skills), -np (--no-prompt-templates), -nc (--no-context-files), -na (--no-approve).\nUse pi-rs --durable --help for the experimental Durable CLI, or pi-rs --durable --tui for its terminal interface."
)]
struct Cli {
    /// Config directory for settings, authentication, and resources.
    #[arg(long, global = true, value_name = "DIR")]
    agent_dir: Option<PathBuf>,
    #[arg(skip = Ok(None))]
    resume_agent_dir: std::result::Result<Option<PathBuf>, std::io::ErrorKind>,
    #[arg(skip)]
    initial_selection: Option<InitialSelection>,
    #[arg(skip)]
    cli_selection: Option<InitialSelection>,
    #[arg(skip)]
    cli_qwen_relay_model: Option<CliQwenRelayModel>,
    #[arg(skip)]
    cli_thinking: Option<String>,
    #[arg(skip)]
    selection_workspace: Option<PathBuf>,
    #[arg(skip)]
    selection_proxy_fingerprint: Option<String>,
    #[arg(skip)]
    selection_discovery_retry: SelectionDiscovery,
    #[arg(skip)]
    deferred_catalog_refresh: bool,
    #[arg(skip)]
    discovered_models: Vec<(String, String)>,
    #[arg(skip)]
    llama_chat_catalog: Option<std::sync::Arc<operation_models::LlamaChatCatalog>>,
    #[arg(skip)]
    rpc_model_images: RpcModelImages,
    #[arg(skip)]
    complete_catalogs: Vec<CompleteCatalog>,
    #[arg(skip)]
    verified_local_catalog: Option<VerifiedLocalCatalog>,
    #[arg(skip)]
    session_transition: Option<pi_rs::SessionStartReason>,
    #[arg(skip)]
    settings: config::Settings,
    #[arg(skip)]
    trust_registrations: project_trust::Registrations,
    #[arg(skip)]
    project_workspace: Option<project_trust::WorkspaceIdentity>,
    #[arg(skip)]
    model_profiles: model_profiles::Profiles,
    #[arg(skip)]
    openrouter_session_catalog: Option<openrouter_catalog::SessionCatalog>,
    #[arg(skip)]
    model_keys: model_auth::Keys,
    #[arg(skip)]
    copilot_listing_snapshot: model_auth::CopilotListingSnapshot,
    #[arg(skip)]
    extension_flags: cli_compat::ExtensionFlags,
    #[arg(skip)]
    extension_flag_order: Vec<String>,
    #[arg(skip)]
    initial_connection: Option<(Provider, String)>,
    #[arg(skip)]
    initial_model_endpoint: Option<String>,
    #[arg(skip)]
    connection_explicit: bool,
    #[arg(skip)]
    endpoint_explicit: bool,
    #[arg(skip)]
    model_explicit: bool,
    #[arg(skip)]
    model_is_literal: bool,
    #[arg(skip)]
    thinking_explicit: bool,
    #[arg(skip)]
    thinking_profile: Option<(String, Vec<String>, Option<bool>)>,
    #[arg(skip)]
    initial_images: Vec<pi_rs::ImageContent>,
    #[arg(skip)]
    initial_prompt: Option<String>,
    #[arg(skip)]
    theme_paths: Vec<PathBuf>,
    #[arg(skip)]
    model_scope: Vec<model_selection::ScopedChoice>,
    #[arg(skip)]
    model_scope_patterns: Vec<String>,
    // Before deduplication, several patterns can own the same cycle slot.
    #[arg(skip)]
    model_scope_matches: std::collections::BTreeMap<String, Vec<model_selection::ScopedChoice>>,
    #[arg(skip)]
    selection_events: Vec<pi_rs::LifecycleEvent>,
    #[arg(skip)]
    trusted: bool,
    #[arg(skip)]
    command_cancel: CancellationToken,
    #[arg(skip)]
    trust_pending: bool,
    /// Load this project's executable configuration.
    #[arg(
        short = 'a',
        long,
        visible_alias = "approve",
        global = true,
        conflicts_with = "no_trust"
    )]
    trust: bool,
    /// Ignore this project's executable configuration.
    #[arg(long, visible_alias = "no-approve", global = true)]
    no_trust: bool,
    /// Path to the private append-only session journal.
    // The argument scanner can build a command before the profile is set.
    // Compute this per command instead of using Clap's cached typed default.
    #[arg(long, default_value = interactive::new_session_path().into_os_string())]
    session: PathBuf,
    /// Internal OSC restore with an explicit journal and workspace binding.
    /// Answer one model request on stdio for a companion process.
    #[arg(long, hide = true)]
    internal_model_bridge: bool,
    #[arg(long, hide = true, requires_all = ["session", "workspace"])]
    terminal_resume: bool,
    #[arg(long, hide = true, requires = "terminal_resume")]
    terminal_resume_confirm_project: bool,
    #[arg(long, hide = true, requires_all = ["terminal_managed_worker", "session", "workspace"])]
    terminal_resume_worker: bool,
    #[arg(long, hide = true, requires = "terminal_resume_worker")]
    terminal_resume_approved: bool,
    #[arg(skip)]
    resume_existing_session: Option<(PathBuf, PathBuf)>,
    #[arg(skip)]
    resume_limits: program_resume::ExplicitLimits,
    #[arg(skip)]
    resume_explicit_extensions: bool,
    /// Open or create a named session in this workspace's session directory.
    #[arg(long, conflicts_with_all = ["session", "continue_session", "resume_session", "no_session"], value_parser = sessions::validate_id)]
    session_id: Option<String>,
    /// Fork a session file or ID into a new session for this workspace.
    #[arg(long = "fork", conflicts_with_all = ["session", "continue_session", "resume_session", "no_session"])]
    fork_session: Option<PathBuf>,
    /// Open the session selector, or resume a file with --resume=PATH.
    #[arg(short = 'r', long = "resume", num_args = 0..=1, default_missing_value = "", require_equals = true, conflicts_with_all = ["session", "continue_session", "no_session"])]
    resume_session: Option<std::ffi::OsString>,
    /// Name the current session.
    #[arg(short = 'n', long, global = true, value_parser = sessions::validate_name)]
    name: Option<String>,
    /// Override the directory in which sessions are stored.
    #[arg(long, global = true, value_parser = OsStringValueParser::new().map(PathBuf::from))]
    session_dir: Option<PathBuf>,
    /// Continue the latest session for this working directory.
    #[arg(short = 'c', long = "continue", conflicts_with = "session")]
    continue_session: bool,
    /// Keep the session only for this process.
    #[arg(long, conflicts_with_all = ["session", "continue_session"])]
    no_session: bool,
    #[arg(long, hide = true)]
    ephemeral_worker_session: bool,
    /// Ask the RPC client before tools run; set by the ACP frontend.
    #[arg(long, hide = true)]
    acp_permissions: bool,
    /// Internal frontend worker: terminal interrupts are handled by the parent.
    #[arg(long, hide = true)]
    terminal_managed_worker: bool,
    /// Print the final answer and exit.
    #[arg(short = 'p', long)]
    print: bool,
    #[arg(long, value_enum)]
    mode: Option<OutputMode>,
    /// Choose fullscreen or normal terminal scrollback rendering.
    #[arg(long, global = true, value_enum)]
    tui_mode: Option<TuiMode>,
    /// Include full requests, tool payloads and streamed text in stdout JSONL.
    #[arg(long, global = true)]
    trace: bool,
    /// Model provider used by this invocation.
    #[arg(long = "provider", global = true)]
    provider_argument: Option<String>,
    #[arg(skip)]
    provider: Provider,
    /// Model served by the selected provider.
    #[arg(long, default_value = "qwen2.5:7b", global = true)]
    model: String,
    /// Comma-separated model IDs or patterns used for startup and cycling.
    #[arg(long, global = true)]
    models: Option<String>,
    /// List available models, optionally filtered by fuzzy search, then exit.
    #[arg(long, num_args = 0..=1, default_missing_value = "")]
    list_models: Option<String>,
    /// Override the model API key for this process without saving it.
    #[arg(long, global = true)]
    api_key: Option<String>,
    /// Export a native or Pi session to HTML and exit. Output defaults beside input.
    #[arg(long = "export", num_args = 1..=2, value_names = ["INPUT", "OUTPUT"])]
    export_session: Option<Vec<PathBuf>>,
    /// Thinking effort: off, minimal, low, medium, high, xhigh, or max.
    #[arg(long = "thinking", global = true, allow_hyphen_values = true)]
    thinking_arguments: Vec<String>,
    #[arg(skip)]
    thinking: Option<String>,
    /// Full provider endpoint URL. Defaults to the provider's standard endpoint.
    #[arg(
        long,
        default_value = "http://127.0.0.1:11434/v1/chat/completions",
        global = true
    )]
    endpoint: String,
    /// Root directory exposed to file tools.
    #[arg(long, default_value = ".", global = true)]
    workspace: PathBuf,
    /// Load AGENTS.md from the workspace root through this workspace-relative directory.
    #[arg(long, global = true)]
    project: Option<PathBuf>,
    /// Load a skill file or directory, or a named skill with --project.
    #[arg(long, global = true)]
    skill: Vec<String>,
    #[arg(long, global = true)]
    allow_commands: bool,
    /// Disable automatic extensions, retaining explicit --extension entries.
    #[arg(long, global = true)]
    no_extensions: bool,
    /// Disable discovered themes, retaining explicit --theme paths.
    #[arg(long, global = true)]
    no_themes: bool,
    /// Disable discovered skills, retaining explicit --skill paths.
    #[arg(long, global = true)]
    no_skills: bool,
    /// Load a prompt-template file or directory. Repeatable.
    #[arg(long, global = true)]
    prompt_template: Vec<PathBuf>,
    /// Disable discovered prompt templates, retaining explicit paths.
    #[arg(long, global = true)]
    no_prompt_templates: bool,
    /// Disable AGENTS.md and CLAUDE.md discovery.
    #[arg(long, global = true)]
    no_context_files: bool,
    /// Disable MCP server connections for this run.
    #[arg(long, global = true)]
    no_mcp: bool,
    /// Skip automatic remote catalog and package downloads.
    #[arg(long, global = true)]
    offline: bool,
    /// Show startup information even when quietStartup is configured.
    #[arg(long, global = true)]
    verbose: bool,
    /// Enable local read, write, edit, bash, grep, find, and ls tools.
    #[arg(long, global = true)]
    coding_tools: bool,
    /// Disable all tools unless explicitly selected.
    #[arg(long, global = true)]
    no_tools: bool,
    /// Disable built-in tools while keeping extension tools.
    #[arg(long, global = true)]
    no_builtin_tools: bool,
    /// Comma-separated tool names/patterns, or +name/-name modifiers.
    #[arg(short = 't', long, global = true, allow_hyphen_values = true)]
    tools: Option<String>,
    /// Comma-separated tool names/patterns to remove from the selection.
    #[arg(long, global = true)]
    exclude_tools: Option<String>,
    /// Load a bundled extension, native executable or package for this invocation. Repeatable.
    #[arg(short = 'e', long = "extension", global = true)]
    extensions: Vec<String>,
    /// Theme name, or a light/dark theme pair for automatic appearance.
    #[arg(long, global = true)]
    use_theme: Option<String>,
    #[arg(skip)]
    extension_theme: Option<String>,
    /// Additional theme file or directory. Repeatable.
    #[arg(long = "theme", global = true)]
    themes: Vec<PathBuf>,
    /// Terminal presentation mode.
    /// Optional read-only order API collection URL.
    #[arg(long, global = true)]
    orders: Option<String>,
    /// Loopback fixture destination for evaluation-only mutating tools.
    #[cfg(feature = "evaluation-fixtures")]
    #[arg(long, global = true)]
    fixtures: Option<String>,
    /// System prompt text or a file containing it.
    #[arg(long, global = true)]
    system_prompt: Option<PathBuf>,
    /// Append system prompt text or an existing file. Repeatable.
    #[arg(long, global = true)]
    append_system_prompt: Vec<String>,
    /// Additional trusted instruction applied by the context extension.
    #[arg(long, global = true)]
    instruction: Option<String>,
    /// Cap model requests per run. Unlimited unless set, as in upstream pi.
    #[arg(long, default_value_t = usize::MAX, hide_default_value = true, global = true)]
    max_requests: usize,
    /// Cap output tokens per request. Defaults to the model's limit, up to 16384
    /// or a quarter of its context window.
    #[arg(long, global = true)]
    max_output_tokens: Option<u32>,
    /// Cap total output tokens per run. Unlimited unless set, as in upstream pi.
    #[arg(long, default_value_t = u32::MAX, hide_default_value = true, global = true)]
    output_budget: u32,
    /// Bound a complete model operation in seconds.
    #[arg(long, default_value_t = 2_147_483, global = true)]
    model_timeout_secs: u64,
    /// Bound tool calls in seconds. Unset permits long-running local operations.
    #[arg(long, global = true, value_parser = clap::value_parser!(u64).range(0..=2_147_483))]
    tool_timeout_secs: Option<u64>,
    /// Estimated model context window. Enables bounded automatic compaction.
    #[arg(long, global = true)]
    context_window: Option<u32>,
    /// Read follow-up and cancellation messages as JSON lines on stdin.
    #[arg(long, global = true)]
    stdin_control: bool,
    #[arg(long, global = true, hide = true)]
    worker_settings_stdin: bool,
    /// Correlation key for retrying or explicitly resuming a host run.
    #[arg(long, global = true)]
    run_id: Option<Uuid>,
    /// Disable an optional compiled extension by ID.
    #[arg(long, global = true)]
    disable_extension: Vec<String>,
    #[command(subcommand)]
    command: Option<Command>,
    /// Initial prompt when no explicit subcommand is used.
    #[arg(value_name = "PROMPT", num_args = 0.., trailing_var_arg = true)]
    prompt: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum SelectionDiscovery {
    #[default]
    Idle,
    Workspace,
    Ollama,
    Proxy,
}

enum SavedQwenRelayModel {
    Unchanged,
    Advertised(model_profiles::RelayModelOverride),
    Unavailable,
}

#[derive(Clone)]
struct InitialSelection {
    provider: Provider,
    endpoint: String,
    model: String,
    relay_model_override: Option<model_profiles::RelayModelOverride>,
}

#[derive(Clone, Debug)]
enum CliQwenRelayModel {
    Original(String),
    RetiredSpelling(String),
}

struct ExplicitQwenRelayChoice {
    choice: model_selection::Choice,
    relay_override: Option<model_profiles::RelayModelOverride>,
    retired_lookup: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
struct QwenCatalogConfiguration {
    profiles_revision: String,
    auth_revision: String,
    proxy_fingerprint: Option<String>,
}

#[derive(Clone)]
struct CompleteCatalog {
    provider: Provider,
    endpoint: String,
    ollama_scope: Option<rpc::ModelCacheScope>,
    qwen_configuration: Option<QwenCatalogConfiguration>,
    // None records a rejected discovery without treating it as an empty success.
    models: Option<Vec<String>>,
    generation: u64,
}

impl CompleteCatalog {
    fn matches_qwen_configuration(&self, configuration: &QwenCatalogConfiguration) -> bool {
        !model_selection::is_qwen_token_plan(&self.provider)
            || self.qwen_configuration.as_ref() == Some(configuration)
    }
}

#[derive(Clone)]
struct VerifiedLocalCatalog {
    provider: Provider,
    endpoint: String,
    models: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ModelChangeMode {
    Idle,
    IdleWithFreshCatalog,
    Live,
}

impl Cli {
    // Preserve the original session spelling for terminal links, but resolve
    // project-relative settings from the directory admitted by the host.
    fn project_directory(&self) -> &std::path::Path {
        self.project_workspace
            .as_ref()
            .map_or(self.workspace.as_path(), project_trust::WorkspaceIdentity::path)
    }

    fn verify_project_workspace(&self) -> Result<()> {
        if let Some(identity) = &self.project_workspace {
            identity.verify(&self.workspace)?;
        }
        Ok(())
    }

    fn explicit_project_trust(&self) -> Option<bool> {
        if self.no_trust {
            Some(false)
        } else if self.trust || self.project.is_some() {
            Some(true)
        } else {
            None
        }
    }

    fn resume_requires_existing(&self) -> bool {
        self.bound_resume_paths(&self.session).is_some()
    }

    fn bound_resume_paths(
        &self,
        path: &std::path::Path,
    ) -> Option<(&std::path::Path, &std::path::Path)> {
        use std::path::Path;

        let (journal, workspace) = self.resume_existing_session.as_ref()?;
        fn parent(path: &Path) -> &Path {
            path.parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
        }
        let matches_entry = |path: &Path| {
            path == journal
                || path.file_name().is_some_and(|name| {
                    parent(path)
                        .canonicalize()
                        .is_ok_and(|parent| parent.join(name) == *journal)
                })
        };
        // Resolve the parent independently so a directory alias still matches
        // when the protected journal has been removed. A direct file alias can
        // still identify that entry even when the symlink is dangling.
        (matches_entry(path)
            || path.canonicalize().as_ref().ok() == Some(journal)
            || std::fs::read_link(path)
                .is_ok_and(|target| matches_entry(&parent(path).join(target))))
        .then_some((journal, workspace))
    }

    fn canonical_resume_path(&self, path: PathBuf) -> PathBuf {
        match self.bound_resume_paths(&path) {
            Some((journal, _)) => journal.to_owned(),
            None => path,
        }
    }

    fn bind_existing_session(&mut self) {
        self.resume_existing_session = Some((self.session.clone(), self.workspace.clone()));
    }

    fn project_trust(&self) -> Result<Option<bool>> {
        let decision = config::project_trust(&self.workspace, self.explicit_project_trust())?;
        self.check_resume_project_approval(decision)
    }

    fn check_resume_project_approval(&self, decision: Option<bool>) -> Result<Option<bool>> {
        if decision == Some(true) && program_resume::needs_fresh_approval(self) {
            if self.terminal_resume_worker {
                return Err(Error::Config(
                    "terminal resume requires fresh project approval".into(),
                ));
            }
            return Ok(None);
        }
        Ok(decision)
    }

    fn open_session(&self) -> Result<Session> {
        if self.resume_requires_existing() {
            program_resume::open_bound_session(self)
        } else {
            Session::open(&self.session)
        }
    }

    fn theme_setting(&self) -> Option<&str> {
        self.extension_theme
            .as_deref()
            .or(self.use_theme.as_deref())
            .or_else(|| self.settings.string("theme"))
    }

    fn ordered_extension_flags(
        &self,
    ) -> impl Iterator<Item = (&String, &pi_rs::ExtensionFlagValue)> {
        self.extension_flag_order
            .iter()
            .filter_map(|name| self.extension_flags.get_key_value(name))
            .chain(
                self.extension_flags
                    .iter()
                    .filter(|_| self.extension_flag_order.is_empty()),
            )
    }

    fn llama_chat_model(&self) -> Option<&operation_models::LlamaChatModel> {
        self.llama_chat_model_for(&self.provider, &self.model)
    }

    fn llama_chat_model_for(
        &self,
        provider: &Provider,
        model: &str,
    ) -> Option<&operation_models::LlamaChatModel> {
        let catalog = self.llama_chat_catalog.as_ref()?;
        let endpoint = self.model_endpoint_for(provider, Some(model));
        if catalog.matches(self, provider, endpoint) {
            catalog.models.get(model)
        } else {
            None
        }
    }

    fn uses_llama_chat_router(&self) -> bool {
        self.provider.id() == "llama.cpp"
            && self
                .model_profiles
                .llama_router(self.model_endpoint_for(&self.provider, Some(&self.model)))
                .is_some()
    }

    async fn load_llama_chat_catalog(&mut self, cache_policy: operation_models::LlamaCachePolicy) {
        if self.llama_chat_model().is_none() {
            self.refresh_llama_chat_catalog(cache_policy).await;
        }
    }

    async fn refresh_llama_chat_catalog(
        &mut self,
        cache_policy: operation_models::LlamaCachePolicy,
    ) {
        let Some(provider) = self.model_profiles.provider("llama.cpp") else {
            return;
        };
        let selected = provider == self.provider && !self.model.is_empty();
        let endpoint = if selected {
            self.model_endpoint_for(&provider, Some(&self.model))
        } else {
            self.endpoint_for(&provider)
        };
        if !selected
            && self
                .llama_chat_catalog
                .as_ref()
                .is_some_and(|catalog| catalog.matches(self, &provider, endpoint))
        {
            return;
        }
        let probe = selected && self.allow_model_probes();
        if let Some(catalog) =
            operation_models::llama_chat_models(self, &provider, endpoint, probe, cache_policy)
                .await
        {
            self.llama_chat_catalog = Some(catalog);
        }
    }

    fn load_selected_llama_chat_catalog(
        &mut self,
        cache_policy: operation_models::LlamaCachePolicy,
    ) {
        if self.llama_chat_model().is_none() {
            self.refresh_selected_llama_chat_catalog(cache_policy);
        }
    }

    fn refresh_selected_llama_chat_catalog(
        &mut self,
        cache_policy: operation_models::LlamaCachePolicy,
    ) {
        if self.uses_llama_chat_router() {
            let mut selected = self.clone();
            if let Ok(catalog) = model_selection::discover_models(move || async move {
                selected.refresh_llama_chat_catalog(cache_policy).await;
                Ok(selected.llama_chat_catalog)
            }) {
                self.llama_chat_catalog = catalog;
            }
        }
    }

    fn model_metadata(
        &self,
        provider: &Provider,
        model: &str,
    ) -> Option<model_profiles::ModelMetadata> {
        self.model_profiles.model_for_endpoint(
            provider,
            model,
            self.model_endpoint_for(provider, Some(model)),
        )
    }

    fn selected_model_metadata(&self) -> Option<model_profiles::ModelMetadata> {
        self.model_metadata(&self.provider, &self.model)
    }

    fn effective_context_window(&self) -> Option<u32> {
        self.context_window
            .or_else(|| self.selected_model_metadata()?.context_window)
    }

    fn effective_max_output_tokens(&self) -> u32 {
        let llama_window = self.llama_chat_model().map(|model| model.context_window);
        let model_limit = self
            .selected_model_metadata()
            .and_then(|model| model.max_tokens)
            .or(llama_window);
        if let Some(requested) = self.max_output_tokens {
            return model_limit.map_or(requested, |max| requested.min(max));
        }
        // Room that automatic compaction reserves for the reply by default, so
        // a reasoning model can finish a compaction summary.
        let ceiling = self
            .effective_context_window()
            .or(llama_window)
            .map_or(16_384, |window| (window / 4).clamp(1, 16_384));
        model_limit.unwrap_or(2048).min(ceiling)
    }

    fn provider_thinking(&self) -> Option<&str> {
        if self
            .selected_model_metadata()
            .is_some_and(|model| model.reasoning == Some(false))
        {
            None
        } else {
            self.thinking.as_deref()
        }
    }

    fn model_image_resize(&self) -> Option<pi_rs_coding_agent::image_profile::ImageResizeProfile> {
        self.model_image_resize_for(&self.provider, &self.model)
    }

    fn model_image_resize_for(
        &self,
        provider: &Provider,
        model: &str,
    ) -> Option<pi_rs_coding_agent::image_profile::ImageResizeProfile> {
        if !self.settings.resize_model_images() {
            return None;
        }
        self.model_metadata(provider, model)?.image_resize()
    }

    fn allow_model_probes(&self) -> bool {
        self.model_profiles.warning().is_none()
            && self
                .allow_endpoint_probes(self.model_endpoint_for(&self.provider, Some(&self.model)))
    }

    fn allow_endpoint_probes(&self, endpoint: &str) -> bool {
        !self.offline || Self::is_loopback_endpoint(endpoint)
    }

    fn is_loopback_endpoint(endpoint: &str) -> bool {
        reqwest::Url::parse(endpoint)
            .ok()
            .is_some_and(|url| matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
    }

    fn tool_timeout(&self) -> Duration {
        Duration::from_secs(self.tool_timeout_secs.unwrap_or(2_147_483))
    }
    fn model_token(&self) -> Option<String> {
        self.model_credential_for(
            &self.provider,
            self.model_endpoint_for(&self.provider, Some(&self.model)),
        )?
        .literal()
        .map(str::to_owned)
    }

    fn model_override_token(&self, provider: &Provider, endpoint: &str) -> Option<String> {
        self.initial_connection
            .as_ref()
            .is_none_or(|(original, address)| {
                original == provider
                    && self.initial_model_endpoint.as_deref().unwrap_or(address) == endpoint
            })
            .then(|| {
                self.api_key
                    .clone()
                    .or_else(|| std::env::var("PI_RS_MODEL_TOKEN").ok())
            })
            .flatten()
    }

    fn bind_initial_model_endpoint(&mut self) {
        if self
            .initial_connection
            .as_ref()
            .is_some_and(|(provider, _)| provider == &self.provider)
        {
            let qualified = if self.model_is_literal {
                self.model.as_str()
            } else {
                model_selection::qualified_model(&self.model, &self.model_profiles)
                    .filter(|(provider, _)| provider == &self.provider)
                    .map_or(self.model.as_str(), |(_, model)| model)
            };
            self.initial_model_endpoint = Some(
                self.model_endpoint_for(&self.provider, Some(qualified))
                    .to_owned(),
            );
        }
    }

    fn model_credential_for(
        &self,
        provider: &Provider,
        endpoint: &str,
    ) -> Option<model_auth::Credential> {
        if provider.is_google_ai_ultra() {
            return self.configured_model_credential(provider, endpoint);
        }
        self.model_override_token(provider, endpoint)
            .map(model_auth::Credential::Literal)
            .or_else(|| self.configured_model_credential(provider, endpoint))
    }

    fn configured_model_credential(
        &self,
        provider: &Provider,
        endpoint: &str,
    ) -> Option<model_auth::Credential> {
        self.configured_model_credential_for_profiles(&self.model_profiles, provider, endpoint)
    }

    fn configured_model_credential_for_profiles(
        &self,
        profiles: &model_profiles::Profiles,
        provider: &Provider,
        endpoint: &str,
    ) -> Option<model_auth::Credential> {
        if provider.is_google_ai_ultra() {
            return (profiles.google_ai_ultra_enabled() && endpoint == provider.default_endpoint())
                .then(|| self.model_keys.credential(provider, endpoint))
                .flatten()
                .cloned();
        }
        if provider.is_extension() {
            return profiles
                .extension_provider(provider.id())
                .is_some()
                .then_some(model_auth::Credential::ExtensionProvider);
        }
        let saved = self.model_keys.credential(provider, endpoint);
        if provider.id() == "llama.cpp"
            && let Some(expected) = profiles.llama_router(endpoint)
        {
            // A generated route has no models.json authorization for an unbound key.
            return saved.cloned().or_else(|| {
                let (root, key) =
                    operation_models::configured_llama_chat_router(&self.model_keys, |name| {
                        std::env::var(name).ok()
                    })?;
                (root == *expected).then_some(key).flatten()
            });
        }
        saved
            .or_else(|| {
                self.model_keys
                    .custom_credential(provider, endpoint, profiles)
            })
            .cloned()
            .or_else(|| profiles.credential(provider, endpoint))
            .or_else(|| {
                if provider == &Provider::Radius {
                    let gateway = radius_auth::Gateway::configured_origin().ok()?;
                    if radius_auth::model_endpoint(&gateway).as_str() == endpoint {
                        return std::env::var("RADIUS_API_KEY")
                            .ok()
                            .filter(|key| !key.trim().is_empty())
                            .map(model_auth::Credential::Literal);
                    }
                    return None;
                }
                if provider.id() == "google-vertex" && endpoint == provider.default_endpoint() {
                    return std::env::var("GOOGLE_CLOUD_API_KEY")
                        .ok()
                        .filter(|key| !key.trim().is_empty())
                        .map(model_auth::Credential::Literal)
                        .or_else(|| {
                            vertex_auth::Adc::configured(
                                self.model_keys.environment(provider, endpoint, profiles),
                            )
                            .map(model_auth::Credential::VertexAdc)
                        });
                }
                if provider.id() == "cloudflare-ai-gateway" {
                    return cloudflare_gateway::Route::is_endpoint(endpoint)
                        .then(|| std::env::var("CLOUDFLARE_API_KEY").ok())
                        .flatten()
                        .filter(|key| !key.trim().is_empty())
                        .map(model_auth::Credential::Literal);
                }
                if provider.id() == "openai-codex" {
                    return None;
                }
                if let Some(builtin) = builtin_chat::find(provider.id()) {
                    let eligible = match provider.id() {
                        "azure" => {
                            !endpoint.is_empty()
                                && profiles.has_provider_endpoint(provider, endpoint)
                        }
                        "cloudflare-workers-ai" => {
                            model_profiles::cloudflare_workers_chat_account(endpoint).is_some()
                                && profiles.has_provider_endpoint(provider, endpoint)
                        }
                        _ => builtin.is_official_endpoint(endpoint),
                    };
                    return eligible
                        .then(|| {
                            builtin.env_names().find_map(|name| {
                                std::env::var(name)
                                    .ok()
                                    .filter(|key| !key.trim().is_empty())
                            })
                        })
                        .flatten()
                        .map(model_auth::Credential::Literal);
                }
                if endpoint != provider.default_endpoint() {
                    return None;
                }
                if provider == &Provider::Anthropic {
                    let env = |name: &str| std::env::var(name).ok();
                    return model_auth::anthropic_env_credential(env).or_else(|| {
                        anthropic_federation::Federation::from_env(env)
                            .map(model_auth::Credential::AnthropicFederation)
                    });
                }
                let variable = match provider {
                    Provider::Google => "GEMINI_API_KEY",
                    _ => return None,
                };
                std::env::var(variable)
                    .ok()
                    .filter(|key| !key.trim().is_empty())
                    .map(model_auth::Credential::Literal)
            })
    }

    fn model_request_authorization(
        &self,
        profiles: &model_profiles::Profiles,
        provider: &Provider,
        endpoint: &str,
        model: Option<&str>,
    ) -> (
        Option<model_auth::Credential>,
        model_profiles::RequestHeaders,
    ) {
        if provider.is_google_ai_ultra() {
            return (
                self.configured_model_credential_for_profiles(profiles, provider, endpoint),
                model_profiles::RequestHeaders::default(),
            );
        }
        let inline = self.model_override_token(provider, endpoint);
        let env = inline
            .is_none()
            .then(|| self.model_keys.environment(provider, endpoint, profiles))
            .flatten();
        let headers = profiles
            .header_settings(provider, endpoint, model)
            .with_environment(env);
        let credential = inline.map(model_auth::Credential::Literal).or_else(|| {
            self.configured_model_credential_for_profiles(profiles, provider, endpoint)
        });
        (credential, headers)
    }

    fn connect_provider(
        &self,
        provider: &Provider,
        model: Option<&str>,
    ) -> Result<providers::Client> {
        self.connect_provider_for_route(provider, model, false)
    }

    fn connect_workspace_relay_catalog(&self, provider: &Provider) -> Result<providers::Client> {
        let direct = self.offline && Self::is_loopback_endpoint(self.endpoint_for(provider));
        self.connect_provider_for_route(provider, None, direct)
    }

    fn connect_provider_for_route(
        &self,
        provider: &Provider,
        model: Option<&str>,
        direct: bool,
    ) -> Result<providers::Client> {
        if let Some(ext_provider) = self.model_profiles.extension_provider(provider.id()) {
            return Ok(providers::Client::Extension(
                providers::ExtensionClient::new(
                    ext_provider.clone(),
                    self.workspace.clone(),
                    self.trusted,
                ),
            ));
        }
        let endpoint = self.model_endpoint_for(provider, model);
        let llama_router = (provider.id() == "llama.cpp")
            .then(|| self.model_profiles.llama_router(endpoint))
            .flatten();
        let direct = direct || llama_router.is_some_and(operation_models::plain_http_loopback);
        let adapter = model.map_or_else(
            || provider.adapter(),
            |model| self.model_profiles.model_adapter(provider, model),
        );
        let direct = if provider.is_google_ai_ultra() {
            self.model_profiles.check_google_ai_ultra_configuration()?;
            provider.check_google_ai_ultra_route(adapter, endpoint)?;
            if self.model_override_token(provider, endpoint).is_some() {
                return Err(Error::Config(
                    "Google AI Ultra requires account sign-in. Omit the model key override.".into(),
                ));
            }
            if let Some(model) = model.filter(|model| !model.is_empty())
                && !self.model_profiles.has_model_definition(provider, model)
            {
                return Err(Error::Config("unknown Google AI Ultra model".into()));
            }
            true
        } else {
            direct
        };
        let (credential, settings) =
            self.model_request_authorization(&self.model_profiles, provider, endpoint, model);
        let client = if model.is_some_and(str::is_empty)
            || settings.has_command()
            || credential
                .as_ref()
                .is_some_and(model_auth::Credential::requires_resolution)
        {
            providers::Client::deferred(provider.clone(), adapter, endpoint, credential, settings)
                .with_http_settings_for_route(&self.settings, None, direct)?
        } else {
            let token = credential
                .as_ref()
                .and_then(model_auth::Credential::literal)
                .map(str::to_owned);
            let headers = settings.static_headers(provider, token.as_deref())?;
            provider
                .connect_for_credential(adapter, endpoint, token, credential.as_ref())?
                .with_headers(headers)
                .with_http_settings_for_route(&self.settings, settings.environment(), direct)?
        };
        // A llama.cpp router does not serve Ollama's native capability endpoints.
        Ok(if llama_router.is_some() {
            client.with_context_probes(false)
        } else {
            client
        })
    }

    fn activate_provider(&mut self, provider: Provider, model: Option<&str>) -> Result<()> {
        if provider == self.provider {
            return Ok(());
        }
        let endpoint = self.endpoint_for(&provider).to_owned();
        self.connect_provider(&provider, model)?;
        self.provider = provider;
        self.endpoint = endpoint;
        self.thinking_profile = None;
        self.thinking = self
            .settings
            .string("defaultThinkingLevel")
            .map(str::to_owned);
        Ok(())
    }

    fn explicit_endpoint_for(&self, provider: &Provider) -> Option<&str> {
        self.initial_connection
            .as_ref()
            .filter(|(original, _)| self.endpoint_explicit && original == provider)
            .map(|(_, endpoint)| endpoint.as_str())
    }

    fn model_endpoint_for(&self, provider: &Provider, model: Option<&str>) -> &str {
        self.explicit_endpoint_for(provider)
            .or_else(|| model.and_then(|model| self.model_profiles.model_endpoint(provider, model)))
            .unwrap_or_else(|| self.endpoint_for(provider))
    }

    fn verified_local_models(&self, provider: &Provider) -> Option<&[String]> {
        let catalog = self.verified_local_catalog.as_ref()?;
        (&catalog.provider == provider && catalog.endpoint == self.endpoint_for(provider))
            .then_some(catalog.models.as_slice())
    }

    fn saved_model_route_available(&self, provider: &Provider, model: &str) -> bool {
        self.model_profiles.warning().is_none()
            || self.explicit_endpoint_for(provider).is_some()
            || (!self.model_profiles.has_model_definition(provider, model)
                && self.verified_local_models(provider).is_some_and(|models| {
                    models.iter().any(|id| id == model)
                        && self.model_endpoint_for(provider, Some(model))
                            == self.endpoint_for(provider)
                }))
    }

    async fn confirm_local_catalog(&mut self, provider: &Provider) {
        if self.verified_local_models(provider).is_some() {
            return;
        }
        let endpoint = self.endpoint_for(provider).to_owned();
        let models = model_selection::anonymous_local_models(provider, &endpoint).await;
        self.verified_local_catalog = Some(VerifiedLocalCatalog {
            provider: provider.clone(),
            endpoint,
            models,
        });
    }

    async fn verify_saved_model_route(&mut self) -> Result<()> {
        let provider = self.provider.clone();
        if !self.saved_model_route_available(&provider, &self.model)
            && !self
                .model_profiles
                .has_model_definition(&provider, &self.model)
        {
            self.confirm_local_catalog(&provider).await;
        }
        if self.saved_model_route_available(&provider, &self.model) {
            return Ok(());
        }
        Err(Error::Config(
            "models.json error: saved model is unavailable on the selected route; select a built-in model with --model or confirm the custom route with --endpoint".into(),
        ))
    }

    fn verify_default_provider_route(&self) -> Result<()> {
        if self.model_profiles.warning().is_some()
            && self.explicit_endpoint_for(&self.provider).is_none()
            && self.saved_provider_is(&self.provider)
        {
            return Err(Error::Config(
                "models.json error: the saved provider route is unavailable; pass --model or --endpoint".into(),
            ));
        }
        Ok(())
    }

    fn saved_provider_is(&self, provider: &Provider) -> bool {
        self.settings
            .string("defaultProvider")
            .and_then(|name| self.model_profiles.provider(name))
            .as_ref()
            == Some(provider)
    }

    fn fallback_scope_catalog(
        &self,
        provider: &Provider,
        confirmed_model: Option<&str>,
    ) -> model_selection::Catalog {
        // A saved scope can include a bundled ID whose route came from the discarded file.
        let mut models = if self.explicit_endpoint_for(provider).is_some() {
            self.model_profiles.model_ids(provider)
        } else {
            Vec::new()
        };
        for model in self
            .verified_local_models(provider)
            .into_iter()
            .flatten()
            .map(String::as_str)
            .filter(|model| self.saved_model_route_available(provider, model))
            .chain(confirmed_model)
        {
            if !models.iter().any(|id| id == model) {
                models.push(model.to_owned());
            }
        }
        model_selection::Catalog::static_models(self, provider.clone(), models)
    }

    async fn discover_fallback_scope(
        &mut self,
        provider: &Provider,
        confirmed_model: Option<&str>,
        patterns: &[String],
    ) -> model_selection::Catalog {
        let mut catalog = self.fallback_scope_catalog(provider, confirmed_model);
        if !catalog.needs_scope_discovery(patterns) {
            return catalog;
        }
        if let Some(endpoint) = self.explicit_endpoint_for(provider) {
            if self.allow_endpoint_probes(endpoint)
                && let Ok(discovered) =
                    model_selection::connected_catalog(self, provider.clone(), true).await
            {
                for model in discovered.models {
                    if !catalog.models.contains(&model) {
                        catalog.models.push(model);
                    }
                }
                return model_selection::Catalog::static_models(
                    self,
                    provider.clone(),
                    catalog.models,
                );
            }
            return catalog;
        }
        self.confirm_local_catalog(provider).await;
        self.fallback_scope_catalog(provider, confirmed_model)
    }

    fn endpoint_for(&self, provider: &Provider) -> &str {
        if provider == &self.provider {
            return &self.endpoint;
        }
        self.explicit_endpoint_for(provider)
            .unwrap_or_else(|| self.model_profiles.endpoint(provider))
    }

    fn replace_model_keys(&mut self, keys: model_auth::Keys) -> Result<()> {
        let previous = openrouter_catalog::account(self, &self.model_profiles);
        if self.model_keys.openrouter_revision() != keys.openrouter_revision() {
            self.openrouter_session_catalog = None;
        }
        self.model_keys = keys;
        if previous != openrouter_catalog::account(self, &self.model_profiles) {
            self.model_profiles = self.model_profiles.without_openrouter_catalog();
            self.openrouter_session_catalog = None;
            self.thinking_profile = None;
        }
        if self.model_profiles.cloudflare_gateway_route()
            != self.model_keys.cloudflare_gateway_route().as_ref()
            || self.model_profiles.cloudflare_saved_account()
                != self.model_keys.cloudflare_chat_account()
        {
            self.apply_model_profiles(model_profiles::Profiles::load(&self.model_keys)?)
        } else {
            self.clear_stale_qwen_catalog_selections(&self.qwen_catalog_configuration());
            Ok(())
        }
    }

    fn discover_extension_providers(
        &self,
    ) -> Vec<std::sync::Arc<dyn pi_rs::ExtensionProvider>> {
        let mut names: Vec<String> = self
            .extensions
            .iter()
            .filter(|entry| resource_paths::named_extension(entry))
            .cloned()
            .collect();
        if !self.no_extensions {
            names.extend(
                self.settings
                    .strings("extensions")
                    .into_iter()
                    .filter(|entry| resource_paths::named_extension(entry)),
            );
        }
        if let Ok(resources) = resources::Resources::load(self) {
            names.extend(
                resources
                    .extensions
                    .iter()
                    .map(|path| path.to_string_lossy().into_owned()),
            );
        }
        let host = pi_rs_extension_pack::Host {
            program: std::env::current_exe().unwrap_or_else(|_| "pi".into()),
            workspace: self.workspace.clone(),
            agent_dir: config::agent_dir(),
            trusted: self.trusted,
            tools: self.tools.clone(),
            ..Default::default()
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut providers = Vec::new();
        for name in names {
            if !seen.insert(name.clone()) {
                continue;
            }
            if let Some(extension) = pi_rs_extension_pack::load(&name, &host) {
                if self.disable_extension.iter().any(|id| id == extension.id()) {
                    continue;
                }
                providers.extend(extension.providers());
            }
        }
        providers
    }

    fn reload_model_profiles(&mut self) -> Result<()> {
        self.apply_model_profiles(model_profiles::Profiles::load_for_cli(&self.model_keys)?)
    }

    fn apply_model_profiles(&mut self, profiles: model_profiles::Profiles) -> Result<()> {
        let profiles = profiles.with_extension_providers(self.discover_extension_providers());
        let mut profiles = openrouter_catalog::reuse(self, profiles);
        profiles.relay_model_override = self.model_profiles.relay_model_override.clone();
        let provider = profiles.provider(self.provider.id()).ok_or_else(|| {
            let message = format!(
                "model provider {} is no longer configured",
                self.provider.id()
            );
            Error::Config(if profiles.warning().is_some() {
                format!("models.json error: {message}")
            } else {
                message
            })
        })?;
        let explicit_current_endpoint = self.endpoint_explicit
            && self
                .initial_connection
                .as_ref()
                .is_some_and(|(initial, _)| initial.id() == provider.id());
        if profiles.warning().is_some() {
            let active_and_scoped = std::iter::once((&self.provider, self.model.as_str())).chain(
                self.model_scope
                    .iter()
                    .map(|choice| (&choice.provider, choice.model.as_str())),
            );
            let routes = active_and_scoped
                .map(|(provider, model)| (provider, model, self.endpoint_for(provider)))
                .chain(
                    self.initial_selection
                        .iter()
                        .chain(&self.cli_selection)
                        .map(|selection| {
                            (
                                &selection.provider,
                                selection.model.as_str(),
                                selection.endpoint.as_str(),
                            )
                        }),
                );
            for (provider, model, previous_base) in routes {
                let explicit_endpoint = self.explicit_endpoint_for(provider);
                let previous_endpoint = explicit_endpoint
                    .or_else(|| self.model_profiles.model_endpoint(provider, model))
                    .unwrap_or(previous_base);
                let endpoint = explicit_endpoint.unwrap_or_else(|| {
                    profiles
                        .model_endpoint(provider, model)
                        .unwrap_or_else(|| profiles.endpoint(provider))
                });
                if profiles.provider(provider.id()).as_ref() != Some(provider)
                    || endpoint != previous_endpoint
                    || profiles.model_adapter(provider, model)
                        != self.model_profiles.model_adapter(provider, model)
                    || self.model_request_authorization(&profiles, provider, endpoint, Some(model))
                        != self.model_request_authorization(
                            &self.model_profiles,
                            provider,
                            previous_endpoint,
                            Some(model),
                        )
                {
                    return Err(Error::Config(format!(
                        "models.json error: cannot replace model route {}/{model}",
                        provider.id()
                    )));
                }
            }
        }
        if !explicit_current_endpoint {
            self.endpoint = profiles.endpoint(&provider).to_owned();
        }
        self.provider = provider;
        self.model_profiles = profiles;
        self.thinking_profile = None;
        self.clear_stale_qwen_catalog_selections(&self.qwen_catalog_configuration());
        Ok(())
    }

    fn change_model(
        &mut self,
        provider: Provider,
        model: String,
        thinking: Option<String>,
        source: pi_rs::ModelSelectSource,
    ) -> Result<()> {
        self.change_model_in_mode(provider, model, thinking, source, ModelChangeMode::Idle)
    }

    fn change_model_in_mode(
        &mut self,
        provider: Provider,
        model: String,
        thinking: Option<String>,
        source: pi_rs::ModelSelectSource,
        mode: ModelChangeMode,
    ) -> Result<()> {
        let selected = self.prepare_model_change(provider, model, thinking, source, mode)?;
        selected.record_model_selection(&mut selected.open_session()?)?;
        *self = selected;
        Ok(())
    }

    fn prepare_model_change(
        &self,
        provider: Provider,
        model: String,
        thinking: Option<String>,
        source: pi_rs::ModelSelectSource,
        mode: ModelChangeMode,
    ) -> Result<Self> {
        self.prepare_model_change_with_relay_override(provider, model, thinking, source, mode, None)
    }

    fn prepare_model_change_with_relay_override(
        &self,
        provider: Provider,
        model: String,
        thinking: Option<String>,
        source: pi_rs::ModelSelectSource,
        mode: ModelChangeMode,
        relay_override: Option<model_profiles::RelayModelOverride>,
    ) -> Result<Self> {
        let previous_model = rpc::model_value(self, &self.provider, &self.model);
        let previous_level = self.thinking.as_deref().unwrap_or("off").to_owned();
        let explicit_selection = matches!(
            source,
            pi_rs::ModelSelectSource::Set | pi_rs::ModelSelectSource::Cycle
        );
        let mut selected = self.clone();
        if explicit_selection {
            selected.model_profiles.relay_model_override = relay_override;
        }
        selected.activate_provider(provider, Some(&model))?;
        selected.model = model;
        selected.model_is_literal = true;
        openrouter_catalog::reconcile_route(
            &mut selected,
            openrouter_catalog::account(self, &self.model_profiles),
        );
        selected.connect_provider(&selected.provider, Some(&selected.model))?;
        let cache = operation_models::LlamaCachePolicy::ReadWrite;
        match mode {
            ModelChangeMode::Idle => selected.refresh_selected_llama_chat_catalog(cache),
            ModelChangeMode::IdleWithFreshCatalog => {
                selected.load_selected_llama_chat_catalog(cache)
            }
            ModelChangeMode::Live => {}
        }
        if thinking.is_some() {
            selected.thinking = thinking;
        } else {
            if explicit_selection {
                selected.thinking = selected
                    .settings
                    .string("defaultThinkingLevel")
                    .map(str::to_owned)
                    .or_else(|| self.thinking.clone());
            }
            selected.apply_model_thinking_defaults();
        }
        // The live worker refreshes router capability on the selected route.
        if !(mode == ModelChangeMode::Live && selected.uses_llama_chat_router()) {
            thinking::adjust(&mut selected);
            let level = selected.thinking.as_deref().unwrap_or("off");
            if previous_level != level {
                selected
                    .selection_events
                    .push(pi_rs::LifecycleEvent::ThinkingLevelSelect {
                        level: level.to_owned(),
                        previous_level,
                    });
            }
        }
        if self.provider != selected.provider || self.model != selected.model {
            selected
                .selection_events
                .push(pi_rs::LifecycleEvent::ModelSelect {
                    model: rpc::model_value(&selected, &selected.provider, &selected.model),
                    previous_model: Some(previous_model),
                    source,
                });
        }
        Ok(selected)
    }
    fn configured_model_name(&self, model: &str) -> String {
        let provider = self.provider.id();
        let model = model_selection::display_model_id(provider, model);
        match &self.provider {
            Provider::Ollama => model.into(),
            provider => format!("{}/{model}", provider.id()),
        }
    }

    fn saved_relay_model(&self) -> Option<&str> {
        self.model_profiles.relay_override_source(
            &self.provider,
            &self.model,
            self.model_endpoint_for(&self.provider, Some(&self.model)),
        )
    }

    fn configured_model_thinking(&self) -> Option<String> {
        self.settings
            .thinking_for_model(self.provider.id(), &self.model, self.saved_relay_model())
            .map(str::to_owned)
    }

    fn resolve_model_scope(
        &mut self,
        patterns: Vec<String>,
        catalogs: &[model_selection::Catalog],
    ) -> Vec<String> {
        let warnings = self.set_scope_patterns(patterns, catalogs);
        self.model_scope.clear();
        for pattern in &self.model_scope_patterns {
            for choice in &self.model_scope_matches[pattern] {
                if !self.model_scope.iter().any(|prior| {
                    prior.provider == choice.provider && prior.model == choice.model
                }) {
                    self.model_scope.push(choice.clone());
                }
            }
        }
        warnings
    }

    fn set_scope_patterns(
        &mut self,
        mut patterns: Vec<String>,
        catalogs: &[model_selection::Catalog],
    ) -> Vec<String> {
        patterns.retain(|pattern| !pattern.trim().is_empty());
        let mut warnings = Vec::new();
        self.model_scope_matches.clear();
        for pattern in &patterns {
            let (choices, messages) = model_selection::scoped_choices([pattern.as_str()], catalogs);
            self.model_scope_matches.insert(pattern.clone(), choices);
            warnings.extend(messages);
        }
        self.model_scope_patterns = patterns;
        warnings
    }

    fn has_model_scope(&self) -> bool {
        !self.model_scope.is_empty() || !self.model_scope_patterns.is_empty()
    }

    fn scoped_model_thinking(&self) -> Option<String> {
        let mut scoped = self
            .model_scope
            .iter()
            .filter(|choice| choice.provider == self.provider);
        scoped
            .clone()
            .find(|choice| choice.model == self.model)
            .or_else(|| scoped.find(|choice| choice.model == self.recorded_model()))
            .and_then(|choice| choice.thinking.clone())
    }

    fn apply_model_thinking_defaults(&mut self) {
        self.thinking = self
            .scoped_model_thinking()
            .or_else(|| self.configured_model_thinking())
            .or_else(|| self.thinking.clone())
            .or_else(|| thinking::ant_ling_default(self));
    }
    fn recorded_provider(&self) -> Option<&str> {
        (self.provider != Provider::Ollama).then(|| self.provider.id())
    }

    fn recorded_model(&self) -> &str {
        self.saved_relay_model().unwrap_or(&self.model)
    }

    fn record_model_selection(&self, session: &mut Session) -> Result<()> {
        session.select_provider_model(
            self.recorded_provider(),
            self.recorded_model(),
            self.thinking.as_deref(),
        )
    }

    fn record_automatic_model_selection(&self, session: &mut Session) -> Result<()> {
        let has_context = rpc_entries::Entries::new(session).has_session_context()?;
        session.record_request_identity(self.provider.id(), &self.model)?;
        if !has_context {
            return self.record_model_selection(session);
        }
        // Keep the historical ID when a routed reply would otherwise replace it.
        if let Some(saved) = self.saved_relay_model()
            && matches!(
                session_import::branch_selection(session, |_, _| None),
                session_import::BranchSelection::Selected { provider, model, .. }
                    if provider == self.provider.id() && model == saved
            )
        {
            return session.select_provider_model_for_relay(
                self.provider.id(),
                saved,
                self.thinking.as_deref(),
            );
        }
        if !self.model_explicit
            && self.thinking_explicit
            && let Some(thinking) = self.thinking.as_deref()
        {
            return session.select_thinking_level(
                self.recorded_provider(),
                self.recorded_model(),
                thinking,
            );
        }
        if !self.model_explicit
            && !self.thinking_explicit
            && !matches!(
                session_import::branch_selection(session, |_, _| None),
                session_import::BranchSelection::Native
            )
        {
            return Ok(());
        }
        self.record_model_selection(session)
    }

    fn restore_model_selection(
        &mut self,
        model: String,
        thinking: Option<String>,
        provider: Option<&str>,
        continuing: bool,
    ) -> bool {
        let Some(provider) = self.model_profiles.provider(provider.unwrap_or("ollama")) else {
            return false;
        };
        let in_scope = continuing
            || self.model_scope.is_empty()
            || self
                .model_scope
                .iter()
                .any(|choice| choice.provider == provider && choice.model == model);
        if provider != self.provider
            && (self.model_explicit
                || self.connection_explicit
                || !in_scope
                || self.activate_provider(provider, Some(&model)).is_err())
        {
            return false;
        }
        if !in_scope && !self.model_explicit {
            if !self.thinking_explicit
                && let Some(thinking) = self
                    .model_scope
                    .iter()
                    .find(|choice| choice.provider == self.provider && choice.model == self.model)
                    .and_then(|choice| choice.thinking.clone())
            {
                self.thinking = Some(thinking);
            }
            return false;
        }
        if !self.model_explicit && in_scope {
            self.model = model.clone();
        }
        if !self.thinking_explicit {
            self.thinking = self
                .model_scope
                .iter()
                .find(|choice| choice.provider == self.provider && choice.model == self.model)
                .and_then(|choice| choice.thinking.clone())
                .or_else(|| (self.model == model).then_some(thinking).flatten())
                .or_else(|| self.configured_model_thinking())
                .or_else(|| Some(self.implicit_branch_thinking()));
        }
        true
    }

    fn activate_initial_selection(&mut self) {
        let Some(selection) = self
            .cli_selection
            .as_ref()
            .or(self.initial_selection.as_ref())
        else {
            return;
        };
        self.provider.clone_from(&selection.provider);
        self.endpoint.clone_from(&selection.endpoint);
        self.model.clone_from(&selection.model);
        self.model_profiles
            .relay_model_override
            .clone_from(&selection.relay_model_override);
        self.thinking_profile = None;
    }

    fn restore_initial_selection(&mut self, thinking: Option<String>) -> Result<()> {
        if !self.model_explicit {
            self.activate_initial_selection();
            let saved = self.recorded_model();
            match self.resolve_saved_qwen_relay_model(&self.provider, saved) {
                SavedQwenRelayModel::Advertised(alias) => {
                    self.model.clone_from(&alias.advertised);
                    self.model_profiles.relay_model_override = Some(alias);
                }
                SavedQwenRelayModel::Unavailable => {
                    let models = self
                        .relay_fallback_models(&self.provider, false, saved)
                        .unwrap_or_default();
                    self.model = self
                        .model_scope
                        .iter()
                        .find(|choice| {
                            choice.provider == self.provider && models.contains(&choice.model)
                        })
                        .map(|choice| &choice.model)
                        .or_else(|| model_selection::default_for_provider(&self.provider, &models))
                        .cloned()
                        .ok_or_else(|| {
                            Error::Config(format!(
                                "Saved model {}/{saved} is unavailable on the relay; pass --model",
                                self.provider.id(),
                            ))
                        })?;
                    self.model_profiles.relay_model_override = None;
                }
                SavedQwenRelayModel::Unchanged => {
                    if self.saved_relay_model().is_some()
                        && self
                            .advertised_models(&self.provider)
                            .is_some_and(|ids| ids.iter().any(|id| id == saved))
                    {
                        self.model = saved.to_owned();
                        self.model_profiles.relay_model_override = None;
                    }
                }
            }
        }
        if !self.thinking_explicit {
            self.thinking = Some(
                self.scoped_model_thinking()
                    .or(thinking)
                    .unwrap_or_else(|| self.default_branch_thinking()),
            );
        }
        Ok(())
    }

    fn default_branch_thinking(&self) -> String {
        self.scoped_model_thinking()
            .or_else(|| self.configured_model_thinking())
            .unwrap_or_else(|| self.implicit_branch_thinking())
    }

    fn implicit_branch_thinking(&self) -> String {
        thinking::ant_ling_default(self).unwrap_or_else(|| "medium".into())
    }

    fn retirement_requires_relay_catalog(&self, provider: &Provider) -> bool {
        (provider.id() == "together" || model_selection::is_qwen_token_plan(provider))
            && builtin_chat::find(provider.id())
                .is_some_and(|builtin| !builtin.is_default_endpoint(self.endpoint_for(provider)))
    }

    fn models_share_catalog_route(
        &self,
        provider: &Provider,
        left: Option<&str>,
        right: Option<&str>,
    ) -> bool {
        let endpoint = self.model_endpoint_for(provider, left);
        endpoint == self.model_endpoint_for(provider, right)
            && self.model_request_authorization(&self.model_profiles, provider, endpoint, left)
                == self.model_request_authorization(&self.model_profiles, provider, endpoint, right)
    }

    fn is_retired_qwen_relay_model(&self, provider: &Provider, model: &str) -> bool {
        model_selection::is_qwen_token_plan(provider)
            && model_selection::is_unconfigured_retired_builtin_model(
                &self.model_profiles,
                provider,
                model,
            )
            && self.model_profiles.has_model_definition_for_endpoint(
                provider,
                model,
                self.model_endpoint_for(provider, Some(model)),
            )
    }

    fn qwen_catalog_matches(&self, provider: &Provider, saved: &str, advertised: &str) -> bool {
        advertised.eq_ignore_ascii_case(saved)
            && self.models_share_catalog_route(provider, Some(saved), None)
            && self.models_share_catalog_route(provider, Some(advertised), None)
    }

    // Refine a bundled ID only when the provider-wide list confirms one
    // spelling on its own URL and authorization.
    fn explicit_qwen_relay_override(
        &self,
        provider: &Provider,
        model: &str,
        advertised: &[String],
    ) -> Option<model_profiles::RelayModelOverride> {
        if self
            .model_profiles
            .configured_model_ids(provider)
            .any(|id| id == model)
            || self.model_profiles.has_model_override(provider, model)
        {
            return None;
        }
        let spelling = self.unique_qwen_relay_spelling(provider, model, advertised)?;
        self.relay_model_override(provider, model, spelling)
    }

    fn unique_qwen_relay_spelling<'a>(
        &self,
        provider: &Provider,
        model: &str,
        advertised: &'a [String],
    ) -> Option<&'a str> {
        if advertised.iter().any(|id| id == model) {
            return None;
        }
        let mut matches = advertised.iter().filter(|id| {
            self.qwen_catalog_matches(provider, model, id)
                && self.model_profiles.model_adapter(provider, model)
                    == self.model_profiles.model_adapter(provider, id)
        });
        let first = matches.next()?;
        matches.all(|id| id == first).then_some(first.as_str())
    }

    fn explicit_qwen_relay_choice(
        &self,
        reference: &str,
        advertised: &[String],
    ) -> Result<ExplicitQwenRelayChoice> {
        use model_selection::{Choice, literal_choice, thinking_suffix, unqualified};

        let provider = &self.provider;
        let overrides_authorization = |model: &str| {
            let endpoint = self.model_endpoint_for(provider, Some(model));
            self.model_profiles
                .header_settings(provider, endpoint, Some(model))
                .overrides_catalog_authorization()
        };
        let advertised_on_route: Vec<_> = advertised
            .iter()
            .map(String::as_str)
            .filter(|id| self.models_share_catalog_route(provider, Some(id), None))
            .collect();
        let overrides =
            self.model_profiles
                .model_overrides(provider)
                .filter_map(|(id, metadata)| {
                    let known = self.model_profiles.has_model_definition(provider, id);
                    (known
                        || (metadata.supplies_authorization_header()
                            && overrides_authorization(id)))
                    .then_some(id)
                });
        let configured: Vec<_> = self
            .model_profiles
            .configured_model_ids(provider)
            .chain(overrides)
            .collect();
        let known = self.model_profiles.model_ids(provider);
        let mut searchable = known.clone();
        for &id in &advertised_on_route {
            if !searchable.iter().any(|model| model == id) {
                searchable.push(id.to_owned());
            }
        }
        let ambiguous = |ids: String| {
            Error::Config(format!(
                "Model {reference:?} is ambiguous for {}: {ids}. Specify the exact model ID.",
                provider.id(),
            ))
        };
        let unique = |mut ids: Vec<&str>| -> Result<Option<String>> {
            ids.sort_unstable();
            ids.dedup();
            match ids.as_slice() {
                [] => Ok(None),
                [id] => Ok(Some((*id).to_owned())),
                _ => Err(ambiguous(ids.join(", "))),
            }
        };
        let conflicting_route = |left: &str, right: &str| {
            let endpoint = self.model_endpoint_for(provider, Some(left));
            self.model_endpoint_for(provider, Some(right)) != endpoint
                || self.model_profiles.model_adapter(provider, left)
                    != self.model_profiles.model_adapter(provider, right)
                || ((overrides_authorization(left) || overrides_authorization(right))
                    && !self.models_share_catalog_route(provider, Some(left), Some(right)))
        };
        let exact = |id: &str| {
            configured.contains(&id) || searchable.iter().any(|candidate| candidate == id)
        };
        let folded = |id: &str| -> Result<Option<String>> {
            let matches = |candidate: &&str| candidate.eq_ignore_ascii_case(id);
            let configured = unique(configured.iter().copied().filter(matches).collect())?;
            let listed = unique(
                advertised_on_route
                    .iter()
                    .copied()
                    .filter(matches)
                    .collect(),
            )?;
            let catalog = known.iter().map(String::as_str).filter(matches);
            let preferred = match configured {
                Some(model) => Some(model),
                None => unique(catalog.clone().collect())?.or_else(|| listed.clone()),
            };
            if let Some(model) = preferred.as_deref()
                && let Some(other) = catalog
                    .chain(listed.as_deref())
                    .find(|other| conflicting_route(model, other))
            {
                let mut ids = [model, other];
                ids.sort_unstable();
                return Err(ambiguous(ids.join(", ")));
            }
            Ok(preferred)
        };

        let reference = reference.trim();
        let mut text = reference;
        let mut thinking = None;
        loop {
            let named = unqualified(text, provider.id());
            let ids = [named, text];
            let mut model = ids.into_iter().find(|id| exact(id)).map(str::to_owned);
            if model.is_none() {
                for id in ids {
                    model = folded(id)?;
                    if model.is_some() {
                        break;
                    }
                }
            }
            if model.is_none()
                && model_selection::retired_builtin_model_id(provider, named).is_some()
            {
                // Keep the input spelling after checking both literal IDs.
                model = Some(named.to_owned());
            }
            if model.is_none()
                && let Some(matched) = model_selection::fuzzy_profile_model(
                    text,
                    &searchable,
                    provider,
                    &self.model_profiles,
                )
            {
                model = folded(&matched)?;
            }
            if let Some(model) = model {
                // Keep the original short spelling for catalog refresh. Request settings
                // belong to the advertised ID and must not inherit from the CLI spelling.
                let retired_lookup = (model != named
                    && model.eq_ignore_ascii_case(named)
                    && advertised_on_route.contains(&model.as_str())
                    && !configured.contains(&model.as_str())
                    && self.is_retired_qwen_relay_model(provider, named)
                    && self.models_share_catalog_route(provider, Some(named), None))
                .then(|| named.to_owned());
                let relay_override =
                    self.explicit_qwen_relay_override(provider, &model, advertised);
                let model = relay_override
                    .as_ref()
                    .map_or(model, |alias| alias.advertised.clone());
                return Ok(ExplicitQwenRelayChoice {
                    choice: Choice { model, thinking },
                    relay_override,
                    retired_lookup,
                });
            }
            let Some((base, level)) = thinking_suffix(text) else {
                break;
            };
            thinking.get_or_insert_with(|| level.to_owned());
            text = base;
        }
        Ok(ExplicitQwenRelayChoice {
            choice: literal_choice(
                unqualified(reference, provider.id()),
                !self.thinking_explicit,
            )?,
            relay_override: None,
            retired_lookup: None,
        })
    }

    fn resolve_saved_qwen_relay_model(
        &self,
        provider: &Provider,
        model: &str,
    ) -> SavedQwenRelayModel {
        use SavedQwenRelayModel::*;

        if !self.saved_qwen_model_uses_catalog(provider, model) {
            return Unchanged;
        }
        let Some(advertised) = self.advertised_models(provider) else {
            return Unchanged;
        };
        if advertised.iter().any(|id| id == model) {
            return Unchanged;
        }
        self.unique_qwen_relay_spelling(provider, model, advertised)
            .and_then(|id| self.relay_model_override(provider, model, id))
            .map_or(Unavailable, Advertised)
    }

    fn qwen_relay_alias(
        &self,
        provider: &Provider,
        model: &str,
    ) -> Option<model_profiles::RelayModelOverride> {
        match self.resolve_saved_qwen_relay_model(provider, model) {
            SavedQwenRelayModel::Advertised(alias) => Some(alias),
            _ => None,
        }
    }

    fn saved_qwen_model_uses_catalog(&self, provider: &Provider, model: &str) -> bool {
        self.model_profiles.warning().is_none()
            && model_selection::is_qwen_token_plan(provider)
            && self.retirement_requires_relay_catalog(provider)
            && !self
                .model_profiles
                .configured_model_ids(provider)
                .any(|id| id == model)
            && (self.model_profiles.has_model_definition_for_endpoint(
                provider,
                model,
                self.endpoint_for(provider),
            ) || self
                .model_profiles
                .has_folded_bundled_model(provider, model))
            && self.models_share_catalog_route(provider, Some(model), None)
    }

    fn saved_qwen_model_needs_catalog(&self, provider: &Provider, model: &str) -> bool {
        self.saved_qwen_model_uses_catalog(provider, model)
            && self.allow_endpoint_probes(self.endpoint_for(provider))
            && self.advertised_models(provider).is_none()
    }

    fn relay_model_override(
        &self,
        provider: &Provider,
        saved: &str,
        advertised: &str,
    ) -> Option<model_profiles::RelayModelOverride> {
        let endpoint = self.model_endpoint_for(provider, Some(saved));
        (saved != advertised
            && self.models_share_catalog_route(provider, Some(saved), Some(advertised)))
        .then(|| model_profiles::RelayModelOverride {
            provider: provider.id().to_owned(),
            endpoint: endpoint.to_owned(),
            advertised: advertised.to_owned(),
            saved: saved.to_owned(),
        })
    }

    fn has_separate_qwen_relay_override(&self, provider: &Provider, model: &str) -> bool {
        self.is_retired_qwen_relay_model(provider, model)
            && self.model_profiles.has_model_override(provider, model)
            && !self.models_share_catalog_route(provider, Some(model), None)
    }

    fn include_unconfirmed_qwen_default_in_scope(
        &self,
        provider: &Provider,
        model: &str,
        catalogs: &mut [model_selection::Catalog],
    ) {
        if model_selection::is_qwen_token_plan(provider)
            && self.retirement_requires_relay_catalog(provider)
            && let Some(catalog) = catalogs
                .iter_mut()
                .find(|catalog| &catalog.provider == provider)
        {
            if self.has_separate_qwen_relay_override(provider, model)
                || self.qwen_relay_alias(provider, model).is_some()
            {
                // Keep the literal scope's identity and suffix when its request ID changes.
                Self::include_exact_qwen_scope_model(catalog, model);
            } else if self.models_share_catalog_route(provider, Some(model), None)
                && self.advertised_models(provider).is_none()
                && !catalog
                    .models
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case(model))
            {
                // Include the saved ID without treating it as discovered.
                catalog.models.push(model.to_owned());
            }
        }
    }

    fn include_exact_qwen_scope_model(catalog: &mut model_selection::Catalog, model: &str) {
        if !catalog.models.iter().any(|id| id == model) && !catalog.is_scope_only_model(model) {
            catalog.scope_exact_relay_models.push(model.to_owned());
        }
    }

    fn include_qwen_model_overrides_in_scope(
        &self,
        patterns: &[String],
        catalogs: &mut [model_selection::Catalog],
    ) {
        for catalog in catalogs {
            if !model_selection::is_qwen_token_plan(&catalog.provider)
                || !self.retirement_requires_relay_catalog(&catalog.provider)
            {
                continue;
            }
            for pattern in patterns {
                let reference = model_selection::unqualified(pattern, catalog.provider.id());
                let model = model_selection::thinking_suffix(reference)
                    .map_or(reference, |(model, _)| model);
                if self.has_separate_qwen_relay_override(&catalog.provider, model) {
                    Self::include_exact_qwen_scope_model(catalog, model);
                }
            }
        }
    }

    fn ollama_catalog_scope(&self) -> Option<rpc::ModelCacheScope> {
        if self.model_profiles.warning().is_some() {
            return None;
        }
        rpc::model_cache_scope(self, &Provider::Ollama, None)
    }

    fn advertised_models(&self, provider: &Provider) -> Option<&[String]> {
        self.stored_catalog(provider)?.models.as_deref()
    }

    fn qwen_catalog_configuration(&self) -> QwenCatalogConfiguration {
        QwenCatalogConfiguration {
            profiles_revision: self.model_profiles.base_revision().to_owned(),
            auth_revision: self.model_keys.revision().to_owned(),
            proxy_fingerprint: http_proxy::fingerprint(&self.settings),
        }
    }

    fn clear_stale_qwen_catalog_selections(
        &mut self,
        configuration: &QwenCatalogConfiguration,
    ) -> std::collections::BTreeSet<String> {
        // Keep stale entries until the next scope refresh can schedule discovery.
        // Catalog reads and publication already require the current configuration.
        let stale: std::collections::BTreeSet<_> = self
            .complete_catalogs
            .iter()
            .filter(|catalog| !catalog.matches_qwen_configuration(configuration))
            .map(|catalog| catalog.provider.id().to_owned())
            .collect();
        if stale.is_empty() {
            return stale;
        }

        self.discovered_models.retain(|(id, _)| !stale.contains(id));
        self.model_scope.retain(|choice| {
            !stale.contains(choice.provider.id())
                || self
                    .model_profiles
                    .has_model_definition(&choice.provider, &choice.model)
        });
        if let Some(alias) = self.model_profiles.relay_model_override.as_ref()
            && stale.contains(&alias.provider)
        {
            if self.provider.id() == alias.provider && self.model == alias.advertised {
                self.model.clone_from(&alias.saved);
                self.thinking_profile = None;
            }
            self.model_profiles.relay_model_override = None;
        }
        for selection in self
            .initial_selection
            .iter_mut()
            .chain(&mut self.cli_selection)
        {
            if let Some(alias) = selection.relay_model_override.as_ref()
                && stale.contains(&alias.provider)
            {
                selection.model.clone_from(&alias.saved);
                selection.relay_model_override = None;
            }
        }
        stale
    }

    fn stored_catalog(&self, provider: &Provider) -> Option<&CompleteCatalog> {
        let endpoint = self.endpoint_for(provider);
        let ollama_scope = if *provider == Provider::Ollama {
            Some(self.ollama_catalog_scope()?)
        } else {
            None
        };
        let qwen_configuration = self.qwen_catalog_configuration();
        self.complete_catalogs.iter().find(|catalog| {
            &catalog.provider == provider
                && catalog.endpoint == endpoint
                && catalog.ollama_scope == ollama_scope
                && catalog.matches_qwen_configuration(&qwen_configuration)
        })
    }

    fn complete_catalog(
        &self,
        catalog: &model_selection::Catalog,
        generation: u64,
    ) -> Option<CompleteCatalog> {
        Some(CompleteCatalog {
            provider: catalog.provider.clone(),
            endpoint: self.endpoint_for(&catalog.provider).to_owned(),
            ollama_scope: if catalog.provider == Provider::Ollama {
                Some(self.ollama_catalog_scope()?)
            } else {
                None
            },
            qwen_configuration: model_selection::is_qwen_token_plan(&catalog.provider)
                .then(|| self.qwen_catalog_configuration()),
            models: Some(catalog.advertised_models.clone()?),
            generation,
        })
    }

    fn remember_advertised_models(&mut self, catalog: CompleteCatalog) {
        if catalog.endpoint != self.endpoint_for(&catalog.provider)
            || (catalog.provider == Provider::Ollama
                && catalog.ollama_scope != self.ollama_catalog_scope())
            || !catalog.matches_qwen_configuration(&self.qwen_catalog_configuration())
        {
            return;
        }
        if let Some(previous) = self.complete_catalogs.iter_mut().find(|previous| {
            previous.provider == catalog.provider && previous.endpoint == catalog.endpoint
        }) {
            if previous.generation <= catalog.generation {
                *previous = catalog;
            }
        } else {
            self.complete_catalogs.push(catalog);
        }
    }

    fn saved_model_is_missing(&self, provider: &Provider, model: &str) -> bool {
        if model_selection::is_qwen_token_plan(provider)
            && self.retirement_requires_relay_catalog(provider)
        {
            return matches!(
                self.resolve_saved_qwen_relay_model(provider, model),
                SavedQwenRelayModel::Unavailable
            );
        }
        if !model_selection::is_unconfigured_retired_builtin_model(
            &self.model_profiles,
            provider,
            model,
        ) {
            return false;
        }
        if self.retirement_requires_relay_catalog(provider) {
            return self
                .advertised_models(provider)
                .is_some_and(|models| !models.iter().any(|id| id.eq_ignore_ascii_case(model)));
        }
        !self
            .discovered_models
            .iter()
            .any(|(id, discovered)| id == provider.id() && model.eq_ignore_ascii_case(discovered))
    }

    fn relay_fallback_models(
        &self,
        provider: &Provider,
        include_bundled: bool,
        unavailable_model: &str,
    ) -> Option<Vec<String>> {
        if !self.retirement_requires_relay_catalog(provider) {
            return None;
        }
        let advertised = self.advertised_models(provider)?;
        let endpoint = self.endpoint_for(provider);
        let on_catalog_route = |id| {
            if model_selection::is_qwen_token_plan(provider) {
                self.models_share_catalog_route(provider, Some(id), None)
            } else {
                self.model_endpoint_for(provider, Some(id)) == endpoint
            }
        };
        let mut models: Vec<String> = Vec::new();
        let bundled = if include_bundled {
            self.model_profiles.model_ids(provider)
        } else {
            Vec::new()
        };
        for id in self
            .model_profiles
            .configured_model_ids(provider)
            .chain(advertised.iter().map(String::as_str))
            .chain(bundled.iter().map(String::as_str))
        {
            if model_selection::is_qwen_token_plan(provider)
                && id.eq_ignore_ascii_case(unavailable_model)
            {
                continue;
            }
            // An advertised Qwen ID is distinct when the relay lists both spellings.
            // Otherwise the configured spelling owns the case variants for fallback.
            let distinct = model_selection::is_qwen_token_plan(provider)
                && model_selection::has_distinct_model_spelling(advertised, id);
            let same_id = |candidate: &str, id: &str| {
                if distinct {
                    candidate == id
                } else {
                    candidate.eq_ignore_ascii_case(id)
                }
            };
            let mut owners = self
                .model_profiles
                .configured_model_ids(provider)
                .filter(|configured| same_id(configured, id));
            let owner = owners.next();
            if owner.is_some_and(|owner| !on_catalog_route(owner))
                || owners.any(|owner| !on_catalog_route(owner))
            {
                continue;
            }
            let id = owner.unwrap_or(id);
            if on_catalog_route(id) && !models.iter().any(|model| same_id(model, id)) {
                models.push(id.to_owned());
            }
        }
        Some(models)
    }

    fn saved_model_fallbacks(
        &self,
        provider: &Provider,
        unavailable_model: &str,
        catalogs: &mut Vec<model_selection::Catalog>,
    ) -> (Option<Vec<String>>, Option<Vec<String>>) {
        let preferred = self.relay_fallback_models(provider, false, unavailable_model);
        if self.cli_selection.is_none()
            && model_selection::is_qwen_token_plan(provider)
            && let Some(models) = &preferred
        {
            let mut confirmed =
                model_selection::Catalog::static_models(self, provider.clone(), models.clone());
            let existing = catalogs
                .iter()
                .find(|catalog| &catalog.provider == provider);
            // Accept separately routed choices by literal ID without adding them to fallback.
            for id in self.model_profiles.configured_model_ids(provider).chain(
                existing.into_iter().flat_map(|catalog| {
                    catalog
                        .models
                        .iter()
                        .map(String::as_str)
                        .filter(|id| self.model_profiles.has_model_override(provider, id))
                }),
            ) {
                if !self.models_share_catalog_route(provider, Some(id), None)
                    && !confirmed
                        .scope_literal_models
                        .iter()
                        .any(|model| model == id)
                {
                    confirmed.scope_literal_models.push(id.to_owned());
                }
            }
            if let Some(advertised) = self.advertised_models(provider) {
                // A literal scope can name an advertised ID on an ambiguous
                // or separately routed folded match.
                confirmed.scope_exact_relay_models = advertised
                    .iter()
                    .filter(|id| {
                        !models.contains(id)
                            && self.models_share_catalog_route(provider, Some(id), None)
                            && (id.eq_ignore_ascii_case(unavailable_model)
                                || confirmed
                                    .scope_literal_models
                                    .iter()
                                    .any(|configured| configured.eq_ignore_ascii_case(id)))
                    })
                    .cloned()
                    .collect();
            }
            if let Some(catalog) = catalogs
                .iter_mut()
                .find(|catalog| &catalog.provider == provider)
            {
                *catalog = confirmed;
            } else {
                catalogs.push(confirmed);
            }
        }
        let available = if model_selection::is_qwen_token_plan(provider) {
            preferred.clone()
        } else {
            self.relay_fallback_models(provider, true, unavailable_model)
        };
        (available, preferred.filter(|models| !models.is_empty()))
    }

    fn scoped_relay_fallback_allowed(
        choice: &model_selection::ScopedChoice,
        provider: &Provider,
        fallback: Option<&[String]>,
        catalog: Option<&model_selection::Catalog>,
    ) -> bool {
        &choice.provider != provider
            || fallback.is_none_or(|ids| ids.contains(&choice.model))
            || catalog.is_some_and(|catalog| catalog.is_scope_only_model(&choice.model))
    }

    fn restore_branch_selection(
        &mut self,
        mut model: String,
        thinking: Option<String>,
        provider: Option<&str>,
    ) -> Result<bool> {
        let mut relay_model_override = None;
        let mut restored_qwen_relay = false;
        let unavailable = self
            .model_profiles
            .provider(provider.unwrap_or("ollama"))
            .is_none_or(|provider| {
                if !self.model_explicit || !model_selection::is_qwen_token_plan(&provider) {
                    model = self.saved_model_id(&provider, &model);
                }
                if !self.model_explicit && !self.saved_model_route_available(&provider, &model) {
                    return true;
                }
                let retired = model_selection::is_unconfigured_retired_builtin_model(
                    &self.model_profiles,
                    &provider,
                    &model,
                );
                let retired_on_relay = retired && self.retirement_requires_relay_catalog(&provider);
                if !self.model_explicit && model_selection::is_qwen_token_plan(&provider) {
                    match self.resolve_saved_qwen_relay_model(&provider, &model) {
                        SavedQwenRelayModel::Unavailable => return true,
                        SavedQwenRelayModel::Advertised(alias) => {
                            model.clone_from(&alias.advertised);
                            relay_model_override = Some(alias);
                            restored_qwen_relay = true;
                            return false;
                        }
                        SavedQwenRelayModel::Unchanged => {}
                    }
                } else if retired_on_relay && self.saved_model_is_missing(&provider, &model) {
                    return true;
                }
                if retired_on_relay {
                    restored_qwen_relay =
                        !self.model_explicit && self.is_retired_qwen_relay_model(&provider, &model);
                    return false;
                }
                restored_qwen_relay =
                    !self.model_explicit && self.saved_qwen_model_uses_catalog(&provider, &model);
                let endpoint = self.endpoint_for(&provider);
                let known = self
                    .model_profiles
                    .model_ids(&provider)
                    .iter()
                    .any(|id| id == &model)
                    || (restored_qwen_relay
                        && self
                            .advertised_models(&provider)
                            .is_some_and(|ids| ids.contains(&model)))
                    || self
                        .discovered_models
                        .iter()
                        .any(|(p, id)| p == provider.id() && id == &model)
                    || self
                        .model_scope
                        .iter()
                        .any(|choice| choice.provider == provider && choice.model == model)
                    || self.initial_selection.as_ref().is_some_and(|initial| {
                        initial.provider == provider && initial.model == model
                    });
                let official_catalog = !self.model_profiles.model_ids(&provider).is_empty()
                    && endpoint == provider.default_endpoint()
                    && matches!(provider, Provider::Anthropic | Provider::Google);
                !known
                    && (official_catalog || self.advertised_models(&provider).is_some() || retired)
            });
        if unavailable || !self.restore_model_selection(model, thinking.clone(), provider, true) {
            self.restore_initial_selection(thinking)?;
            return Ok(false);
        }
        if !self.model_explicit
            && (self.model_profiles.relay_model_override.is_some()
                || relay_model_override.is_some())
        {
            self.model_profiles.relay_model_override = relay_model_override;
            self.thinking_profile = None;
        }
        Ok(restored_qwen_relay)
    }

    fn saved_qwen_relay_provider(
        &self,
        saved_model: Option<(&str, &str)>,
        connection_provider: &Provider,
    ) -> Option<Provider> {
        let (id, model) = saved_model?;
        let provider = self.model_profiles.provider(id)?;
        (!self.model_explicit
            && (!self.connection_explicit || &provider == connection_provider)
            && self.saved_qwen_model_needs_catalog(&provider, model))
        .then_some(provider)
    }

    fn saved_qwen_default_needs_catalog(&self, provider: &Provider, saved: &str) -> bool {
        !self.model_explicit
            && model_selection::configured_retired_model_id(&self.model_profiles, provider, saved)
                .is_some_and(|configured| configured != saved)
            && self.saved_qwen_model_needs_catalog(provider, saved)
    }

    fn saved_model_id(&self, provider: &Provider, saved: &str) -> String {
        let configured =
            model_selection::configured_retired_model_id(&self.model_profiles, provider, saved)
                .unwrap_or(saved);
        if configured != saved
            && self.is_retired_qwen_relay_model(provider, saved)
            && (!self.models_share_catalog_route(provider, Some(saved), Some(configured))
                || (self.saved_qwen_model_uses_catalog(provider, saved)
                    && self.advertised_models(provider).is_some()))
        {
            return saved.to_owned();
        }
        configured.to_owned()
    }

    fn restore_session_model(&mut self, session: &Session) -> Result<()> {
        self.restore_session_model_with_refresh(session, false)
    }

    fn restore_workspace_session_model(&mut self, session: &Session) -> Result<()> {
        self.restore_session_model_with_refresh(session, true)
    }

    fn restore_session_model_with_refresh(
        &mut self,
        session: &Session,
        refresh_workspace: bool,
    ) -> Result<()> {
        let previous = openrouter_catalog::account(self, &self.model_profiles);
        self.restore_session_model_inner(session, refresh_workspace)?;
        if self.model.is_empty()
            && model_selection::is_qwen_token_plan(&self.provider)
            && self.advertised_models(&self.provider).is_some()
        {
            return Err(Error::Config(
                "no model is available for the selected provider; pass --model".into(),
            ));
        }
        openrouter_catalog::reconcile_route(self, previous);
        Ok(())
    }

    fn restore_session_model_inner(
        &mut self,
        session: &Session,
        refresh_workspace: bool,
    ) -> Result<()> {
        use session_import::BranchSelection;

        // Pi treats a journal with no projected messages as a new session,
        // even if it already contains model or thinking bookkeeping.
        // Extension-registered Pi virtual models are absent from this catalog.
        let selection = rpc_entries::Entries::new(session)
            .has_session_context()?
            .then(|| session_import::branch_selection(session, |_, _| None));
        let native_model = matches!(&selection, Some(BranchSelection::Native))
            .then(|| session.model_selection())
            .flatten();
        let saved_model = match &selection {
            Some(BranchSelection::Native) => native_model
                .as_ref()
                .map(|(model, _)| (session.model_provider().unwrap_or("ollama"), model.as_str())),
            Some(BranchSelection::Selected {
                provider, model, ..
            }) => Some((provider.as_str(), model.as_str())),
            _ => None,
        };
        // The journal selection can change before another request is sent.
        let timeout = Duration::from_secs(15);
        if refresh_workspace {
            self.refresh_workspace_selection_with_timeout(timeout, saved_model)?;
        } else if let Some(provider) = self.saved_qwen_relay_provider(saved_model, &self.provider) {
            let args = self.clone();
            let generation = rpc::next_model_generation(self);
            let catalog = model_selection::discover_models(move || async move {
                tokio::time::timeout(
                    timeout,
                    model_selection::workspace_relay_catalog(&args, provider),
                )
                .await
                .map_err(|_| Error::Config("model discovery timed out".into()))?
            });
            if let Ok(catalog) = catalog
                && let Some(complete) = self.complete_catalog(&catalog, generation)
            {
                self.remember_advertised_models(complete);
            }
        }

        let Some(selection) = selection else {
            if !self.model_explicit {
                self.activate_initial_selection();
            }
            if !self.thinking_explicit {
                self.thinking = Some(if self.model_explicit {
                    self.configured_model_thinking()
                        .unwrap_or_else(|| self.implicit_branch_thinking())
                } else {
                    self.default_branch_thinking()
                });
            }
            return Ok(());
        };
        if self.model_profiles.warning().is_some()
            && !self.connection_explicit
            && !self.model_explicit
        {
            let provider = match &selection {
                BranchSelection::Native => session.model_provider(),
                BranchSelection::Selected { provider, .. } => Some(provider.as_str()),
                BranchSelection::Unresolved { .. } => None,
            };
            if let Some(provider) = provider
                && self.model_profiles.provider(provider).is_none()
            {
                return Err(Error::Config(format!(
                    "unknown model provider {provider:?}"
                )));
            }
        }
        let branch_thinking = match &selection {
            BranchSelection::Native => native_model
                .as_ref()
                .and_then(|(_, thinking)| thinking.clone()),
            BranchSelection::Selected { thinking, .. }
            | BranchSelection::Unresolved { thinking } => thinking.clone(),
        };
        let restored_qwen_relay = match selection {
            BranchSelection::Native => {
                if let Some((model, thinking)) = native_model {
                    self.restore_branch_selection(model, thinking, session.model_provider())?
                } else {
                    false
                }
            }
            BranchSelection::Selected {
                provider,
                model,
                thinking,
            } => self.restore_branch_selection(model, thinking, Some(&provider))?,
            BranchSelection::Unresolved { thinking } => {
                self.restore_initial_selection(thinking)?;
                false
            }
        };
        if !self.thinking_explicit {
            self.thinking = Some(branch_thinking.unwrap_or_else(|| {
                if restored_qwen_relay {
                    return self.default_branch_thinking();
                }
                self.settings
                    .string("defaultThinkingLevel")
                    .map(str::to_owned)
                    .unwrap_or_else(|| self.implicit_branch_thinking())
            }));
        }
        Ok(())
    }

    fn remember_initial_selection(&mut self) {
        self.selection_workspace = Some(self.workspace.clone());
        self.selection_proxy_fingerprint = http_proxy::fingerprint(&self.settings);
        self.initial_selection = Some(InitialSelection {
            provider: self.provider.clone(),
            endpoint: self.endpoint.clone(),
            model: self.model.clone(),
            relay_model_override: self.model_profiles.relay_model_override.clone(),
        });
        self.cli_selection = self
            .model_explicit
            .then(|| self.initial_selection.clone())
            .flatten();
        self.cli_qwen_relay_model = self.cli_selection.as_ref().and_then(|selection| {
            let provider = &selection.provider;
            let model = &selection.model;
            self.saved_relay_model()
                .map(str::to_owned)
                .or_else(|| {
                    (self.saved_qwen_model_uses_catalog(provider, model)
                        && !self.model_profiles.has_model_override(provider, model))
                    .then(|| model.clone())
                })
                .map(CliQwenRelayModel::Original)
        });
        self.cli_thinking = self
            .thinking_explicit
            .then(|| self.thinking.clone())
            .flatten();
    }

    fn explicit_qwen_relay_selection(&self) -> Option<(&InitialSelection, &CliQwenRelayModel)> {
        let selection = self.cli_selection.as_ref()?;
        let model = self.cli_qwen_relay_model.as_ref()?;
        let provider = &selection.provider;
        (model_selection::keeps_relay_catalog(self, provider)
            && self.endpoint_for(provider) == selection.endpoint
            && self.initial_model_endpoint.as_deref() == Some(selection.endpoint.as_str()))
        .then_some((selection, model))
    }

    fn refresh_explicit_qwen_relay_selection(&mut self) {
        if self.model_scope_patterns.is_empty() {
            return;
        }
        let Some((selection, model)) = self.explicit_qwen_relay_selection() else {
            return;
        };
        let mut selection = selection.clone();
        let provider = &selection.provider;

        // The CLI reference already resolved to an ID at startup. Only refresh its relay spelling.
        let advertised = self.advertised_models(provider);
        match model {
            CliQwenRelayModel::Original(model) => {
                selection.relay_model_override = advertised
                    .and_then(|ids| self.explicit_qwen_relay_override(provider, model, ids));
                selection.model = selection
                    .relay_model_override
                    .as_ref()
                    .map_or(model.as_str(), |alias| alias.advertised.as_str())
                    .to_owned();
            }
            CliQwenRelayModel::RetiredSpelling(model) => {
                if !self.saved_qwen_model_uses_catalog(provider, model) {
                    return;
                }
                selection.model = advertised
                    .and_then(|ids| self.unique_qwen_relay_spelling(provider, model, ids))
                    .unwrap_or(model)
                    .to_owned();
            }
        }
        self.cli_selection = Some(selection);
    }

    /// Recreate the new-session defaults from the current workspace while
    /// retaining the original command-line overrides across session changes.
    fn refresh_workspace_selection(&mut self) -> Result<()> {
        self.refresh_workspace_selection_with_timeout(Duration::from_secs(15), None)
    }

    fn refresh_workspace_selection_with_timeout(
        &mut self,
        timeout: Duration,
        saved_model: Option<(&str, &str)>,
    ) -> Result<()> {
        let patterns: Vec<String> = self
            .models
            .as_deref()
            .map(|value| value.split(',').map(str::to_owned).collect())
            .unwrap_or_else(|| self.settings.strings("enabledModels"));
        let degraded = self.model_profiles.warning().is_some();
        let explicit_scope = degraded
            && self.models.is_some()
            && patterns.iter().any(|pattern| !pattern.trim().is_empty());
        let workspace_changed = self.selection_workspace.as_ref().is_some_and(|cwd| {
            cwd != &self.workspace
                && !matches!((cwd.canonicalize(), self.workspace.canonicalize()),
                    (Ok(previous), Ok(current)) if previous == current)
        });
        let qwen_configuration = self.qwen_catalog_configuration();
        let proxy_fingerprint = qwen_configuration.proxy_fingerprint.clone();
        let proxy_changed = self.selection_workspace.is_some()
            && self.selection_proxy_fingerprint != proxy_fingerprint;
        let discarded_qwen_catalogs = self.clear_stale_qwen_catalog_selections(&qwen_configuration);
        let ollama_scope = self.ollama_catalog_scope();
        let mut discarded_ollama_catalog = false;
        self.complete_catalogs.retain(|catalog| {
            if catalog.provider == Provider::Ollama {
                let keep = ollama_scope.is_some() && catalog.ollama_scope == ollama_scope;
                discarded_ollama_catalog |= !keep;
                keep
            } else {
                !degraded
                    && !workspace_changed
                    && catalog.matches_qwen_configuration(&qwen_configuration)
            }
        });
        if workspace_changed {
            self.discovered_models.clear();
            self.model_scope.clear();
            self.model_scope_matches.clear();
        } else if proxy_changed || discarded_ollama_catalog {
            let stale_provider = |provider: &Provider| {
                *provider == Provider::Ollama
                    || (proxy_changed && model_selection::is_qwen_token_plan(provider))
            };
            self.discovered_models.retain(|(id, _)| {
                Provider::named(id).is_none_or(|provider| !stale_provider(&provider))
            });
            self.model_scope
                .retain(|choice| !stale_provider(&choice.provider));
        }
        let mut catalogs = if degraded {
            Vec::new()
        } else {
            model_selection::cached_catalogs(self)
        };
        let fallback = self
            .initial_selection
            .clone()
            .unwrap_or_else(|| InitialSelection {
                provider: self.provider.clone(),
                endpoint: self.endpoint.clone(),
                model: self.model.clone(),
                relay_model_override: None,
            });
        let configured = self.settings.string("defaultModel");
        let provider_default = self.settings.string("defaultProvider").map(str::to_owned);
        let configured_provider = provider_default.as_deref();
        let qualified = configured
            .filter(|_| configured_provider.is_none())
            .and_then(|model| model_selection::qualified_model(model, &self.model_profiles));
        let provider = self
            .provider_argument
            .as_deref()
            .and_then(|name| self.model_profiles.provider(name))
            .or_else(|| {
                self.endpoint_explicit
                    .then(|| {
                        self.initial_connection
                            .as_ref()
                            .map(|(provider, _)| provider.clone())
                    })
                    .flatten()
            })
            .or_else(|| configured_provider.and_then(|name| self.model_profiles.provider(name)))
            .or_else(|| qualified.as_ref().map(|(provider, _)| provider.clone()))
            .unwrap_or_else(|| fallback.provider.clone());
        let configured_for_provider = configured.filter(|_| {
            (self.provider_argument.is_none() && !self.endpoint_explicit)
                || configured_provider
                    .and_then(|name| self.model_profiles.provider(name))
                    .or_else(|| qualified.as_ref().map(|(candidate, _)| candidate.clone()))
                    .unwrap_or_default()
                    == provider
        });
        let configured_model = configured_for_provider.map(|value| {
            let id = qualified
                .as_ref()
                .filter(|(candidate, _)| *candidate == provider)
                .map_or(value, |(_, id)| *id);
            if id != value
                && model_selection::is_unconfigured_retired_builtin_model(
                    &self.model_profiles,
                    &provider,
                    id,
                )
                && self.model_profiles.model(&provider, value).is_some()
            {
                value
            } else {
                id
            }
        });
        let configured_model = configured_model.map(str::to_owned);
        let configured_model = configured_model.as_deref();
        // The saved ID can only be retired on a relay once its catalog has
        // been checked, even if no scoped models need discovery.
        let retired_relay_default = self.cli_selection.is_none()
            && self.retirement_requires_relay_catalog(&provider)
            && configured_model.is_some_and(|model| {
                let model = self.saved_model_id(&provider, model);
                model_selection::is_unconfigured_retired_builtin_model(
                    &self.model_profiles,
                    &provider,
                    &model,
                ) && (!model_selection::is_qwen_token_plan(&provider)
                    || self.models_share_catalog_route(&provider, Some(&model), None))
            });
        // History can require a relay catalog even when the current default and
        // scope resolve locally. Reuse a complete catalog for the same route.
        let saved_relay_provider = self.saved_qwen_relay_provider(saved_model, &provider);
        let default_relay_provider = configured_model
            .is_some_and(|id| {
                self.saved_qwen_default_needs_catalog(&provider, id)
                    || (!self.model_explicit
                        && !self.is_retired_qwen_relay_model(&provider, id)
                        && self.saved_qwen_model_needs_catalog(&provider, id))
            })
            .then(|| provider.clone());
        let discovery = match self.selection_discovery_retry {
            _ if workspace_changed => SelectionDiscovery::Workspace,
            SelectionDiscovery::Idle | SelectionDiscovery::Ollama if proxy_changed => {
                SelectionDiscovery::Proxy
            }
            // Fresh discovery can use a route that has no cacheable identity.
            SelectionDiscovery::Idle if discarded_ollama_catalog => SelectionDiscovery::Ollama,
            retry => retry,
        };
        // The explicit model can use a separate provider from the cycling scope.
        let explicit_relay_provider =
            self.explicit_qwen_relay_selection()
                .and_then(|(selection, lookup)| {
                    let provider = &selection.provider;
                    let model = match lookup {
                        CliQwenRelayModel::Original(model)
                            if self.model_profiles.has_model_override(provider, model) =>
                        {
                            return None;
                        }
                        CliQwenRelayModel::Original(model)
                        | CliQwenRelayModel::RetiredSpelling(model) => model,
                    };
                    (patterns.iter().any(|pattern| !pattern.trim().is_empty())
                        && self.saved_qwen_model_needs_catalog(provider, model))
                    .then(|| provider.clone())
                });
        if !degraded
            && (discovery != SelectionDiscovery::Idle
                || saved_relay_provider.is_some()
                || default_relay_provider.is_some()
                || !discarded_qwen_catalogs.is_empty())
        {
            let generation = rpc::next_model_generation(self);
            let args = self.clone();
            let patterns = patterns.clone();
            let retired_relay_provider = retired_relay_default.then(|| provider.clone());
            let discovered = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    let providers = std::iter::once(args.provider.clone())
                        .chain(args.model_profiles.providers());
                    let mut selected = Vec::new();
                    for provider in providers {
                        let in_scope =
                            patterns
                                .iter()
                                .any(|pattern| match pattern.split_once('/') {
                                    Some((prefix, _))
                                        if args.model_profiles.provider(prefix).is_some() =>
                                    {
                                        prefix.eq_ignore_ascii_case(provider.id())
                                    }
                                    _ => true,
                                });
                        let needs_default = args.settings.string("defaultModel").is_none()
                            && args
                                .settings
                                .string("defaultProvider")
                                .is_some_and(|id| id.eq_ignore_ascii_case(provider.id()));
                        let retired_default = retired_relay_provider.as_ref() == Some(&provider);
                        let saved_relay = saved_relay_provider.as_ref() == Some(&provider)
                            || default_relay_provider.as_ref() == Some(&provider);
                        let refresh_qwen = model_selection::is_qwen_token_plan(&provider)
                            && (discovery == SelectionDiscovery::Proxy
                                || discarded_qwen_catalogs.contains(provider.id()))
                            && args.retirement_requires_relay_catalog(&provider)
                            && args.advertised_models(&provider).is_none();
                        let refresh = refresh_qwen
                            || match discovery {
                                SelectionDiscovery::Idle => false,
                                SelectionDiscovery::Workspace => true,
                                SelectionDiscovery::Ollama | SelectionDiscovery::Proxy => {
                                    provider == Provider::Ollama
                                }
                            };
                        let workspace_probe = refresh
                            && (in_scope
                                || needs_default
                                || retired_default
                                || explicit_relay_provider.as_ref() == Some(&provider));
                        if (workspace_probe || saved_relay)
                            && !selected
                                .iter()
                                .any(|(selected, _, _)| selected == &provider)
                            && args.allow_endpoint_probes(args.endpoint_for(&provider))
                        {
                            selected.push((
                                provider,
                                workspace_probe,
                                retired_default || saved_relay,
                            ));
                        }
                    }
                    Ok::<_, Error>(
                        futures_util::future::join_all(selected.into_iter().map(
                            |(provider, workspace_probe, refresh_relay)| {
                                let args = &args;
                                async move {
                                    let result = tokio::time::timeout(timeout, async {
                                        if refresh_relay {
                                            model_selection::workspace_relay_catalog(
                                                args,
                                                provider.clone(),
                                            )
                                            .await
                                        } else if provider == Provider::Ollama {
                                            model_selection::workspace_ollama_catalog(args).await
                                        } else {
                                            model_selection::catalog(args, provider.clone(), true)
                                                .await
                                        }
                                    })
                                    .await;
                                    (provider, workspace_probe, result)
                                }
                            },
                        ))
                        .await,
                    )
                })
            })
            .join()
            .unwrap_or_else(|_| Err(Error::Config("model discovery worker stopped".into())));
            if discovery != SelectionDiscovery::Idle {
                let retry = discovered.as_ref().map_or(true, |results| {
                    results.iter().any(|(_, workspace_probe, result)| {
                        *workspace_probe
                            && !matches!(result, Ok(Ok(catalog)) if catalog.advertised_models.is_some())
                    })
                });
                self.selection_discovery_retry = if retry {
                    discovery
                } else {
                    SelectionDiscovery::Idle
                };
            }
            if let Ok(results) = discovered {
                for (provider, _, result) in results {
                    if provider == Provider::Ollama {
                        catalogs.retain(|cached| cached.provider != provider);
                    }
                    let catalog = match result {
                        Ok(Ok(catalog)) => catalog,
                        failure if provider == Provider::Ollama => {
                            let mut models = self.model_profiles.model_ids(&provider);
                            if matches!(failure, Err(_) | Ok(Err(Error::RetryableModel(_)))) {
                                if let Some(advertised) = self.advertised_models(&provider) {
                                    for id in advertised {
                                        if !models.contains(id)
                                            && self.model_endpoint_for(&provider, Some(id))
                                                == self.endpoint_for(&provider)
                                        {
                                            models.push(id.clone());
                                        }
                                    }
                                }
                            } else if let Some(scope) = self.ollama_catalog_scope() {
                                // A late RPC success must not undo this rejection.
                                self.remember_advertised_models(CompleteCatalog {
                                    endpoint: self.endpoint_for(&provider).to_owned(),
                                    provider: provider.clone(),
                                    ollama_scope: Some(scope),
                                    qwen_configuration: None,
                                    models: None,
                                    generation,
                                });
                            }
                            if models.is_empty() {
                                continue;
                            }
                            model_selection::Catalog::static_models(self, provider, models)
                        }
                        _ => continue,
                    };
                    if let Some(complete) = self.complete_catalog(&catalog, generation) {
                        self.remember_advertised_models(complete);
                        catalogs.retain(|cached| cached.provider != catalog.provider);
                    } else if catalogs
                        .iter()
                        .any(|cached| cached.provider == catalog.provider)
                    {
                        continue;
                    }
                    catalogs.push(catalog);
                }
            }
        }
        let configured_model = configured_model.map(|id| self.saved_model_id(&provider, id));
        let configured_model = configured_model.as_deref();
        let saved_provider_matches = configured_provider
            .is_none_or(|name| self.model_profiles.provider(name).as_ref() == Some(&provider));
        if degraded {
            let confirmed = self
                .cli_selection
                .as_ref()
                .filter(|selection| {
                    selection.provider == provider
                        && selection.endpoint == self.endpoint_for(&provider)
                })
                .map(|selection| selection.model.as_str())
                .or_else(|| {
                    configured_model.filter(|model| {
                        (saved_provider_matches || self.explicit_endpoint_for(&provider).is_some())
                            && self.saved_model_route_available(&provider, model)
                    })
                });
            let needs_saved_confirmation = !explicit_scope
                && saved_provider_matches
                && configured_model.is_some_and(|model| {
                    !self.saved_model_route_available(&provider, model)
                        && !self.model_profiles.has_model_definition(&provider, model)
                });
            let mut args = self.clone();
            let selected = provider.clone();
            let literal = confirmed.map(str::to_owned);
            let scope = patterns.clone();
            let discovery = std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .ok()?
                    .block_on(async {
                        tokio::time::timeout(timeout, async {
                            if needs_saved_confirmation {
                                args.confirm_local_catalog(&selected).await;
                            }
                            let catalog = args
                                .discover_fallback_scope(&selected, literal.as_deref(), &scope)
                                .await;
                            (catalog, args.verified_local_catalog)
                        })
                        .await
                        .ok()
                    })
            })
            .join()
            .ok()
            .flatten();
            if let Some((catalog, verified)) = discovery {
                self.verified_local_catalog = verified;
                catalogs.push(catalog);
            } else {
                catalogs.push(self.fallback_scope_catalog(&provider, confirmed));
            }
        }
        self.selection_workspace = Some(self.workspace.clone());
        self.selection_proxy_fingerprint = proxy_fingerprint;
        if let Some(catalog) = catalogs
            .iter()
            .find_map(|catalog| catalog.llama_chat.clone())
        {
            self.llama_chat_catalog = Some(catalog);
        }
        self.discovered_models = catalogs
            .iter()
            .flat_map(|catalog| {
                catalog
                    .models
                    .iter()
                    .map(|model| (catalog.provider.id().to_owned(), model.clone()))
            })
            .collect();
        if !degraded
            && retired_relay_default
            && let Some(model) = configured_model
        {
            self.include_unconfirmed_qwen_default_in_scope(&provider, model, &mut catalogs);
        }
        // The confirmed list can replace an implicit startup model or change its request ID.
        let implicit_relay_default = (configured_model.is_none()
            && self.cli_selection.is_none()
            && fallback.provider == provider
            && fallback.endpoint == self.endpoint_for(&provider)
            && model_selection::keeps_relay_catalog(self, &provider)
            && self.advertised_models(&provider).is_some())
        .then(|| {
            fallback
                .relay_model_override
                .as_ref()
                .map_or(fallback.model.as_str(), |alias| alias.saved.as_str())
        });
        let available_implicit_model = implicit_relay_default
            .and_then(|model| model_selection::available_catalog_model(self, &provider, model));
        let unavailable_default = configured_model
            .filter(|model| !degraded && self.saved_model_is_missing(&provider, model))
            .or(implicit_relay_default.filter(|_| available_implicit_model.is_none()));
        let (custom_fallback, preferred_fallback) = unavailable_default
            .map_or((None, None), |id| {
                self.saved_model_fallbacks(&provider, id, &mut catalogs)
            });

        let requested_provider = &provider;
        let eligible = |provider: &Provider, model: &str| {
            provider != requested_provider
                || custom_fallback
                    .as_ref()
                    .is_none_or(|ids| ids.iter().any(|id| id == model))
        };
        // A fresh relay catalog can supply the new workspace's default even
        // when the launch workspace used a different provider.
        let workspace_relay_replacement =
            workspace_changed && custom_fallback.as_ref().is_some_and(|ids| !ids.is_empty());
        let provider = if unavailable_default.is_some()
            && !self.connection_explicit
            && !workspace_relay_replacement
        {
            fallback.provider.clone()
        } else {
            provider.clone()
        };
        let keep_fallback = provider == fallback.provider
            && eligible(&provider, &fallback.model)
            && (&provider != requested_provider
                || preferred_fallback
                    .as_ref()
                    .is_none_or(|models| models.contains(&fallback.model)))
            && !(unavailable_default.is_some()
                && model_selection::is_unconfigured_retired_builtin_model(
                    &self.model_profiles,
                    &provider,
                    &fallback.model,
                ));
        let verified_model = configured_model.filter(|model| {
            unavailable_default.is_none()
                && (!degraded
                    || saved_provider_matches
                    || self.explicit_endpoint_for(&provider).is_some())
                && self.saved_model_route_available(&provider, model)
        });
        let relay_model_override = verified_model
            .and_then(|saved| self.qwen_relay_alias(&provider, saved))
            .or_else(|| {
                self.relay_model_override(
                    &provider,
                    implicit_relay_default?,
                    available_implicit_model?,
                )
            });
        let advertised_model = relay_model_override
            .as_ref()
            .map(|alias| alias.advertised.as_str());
        let unverified_default = degraded && configured_model.is_some() && verified_model.is_none();
        let model = if unverified_default {
            None
        } else {
            verified_model
                .map(|model| advertised_model.unwrap_or(model).to_owned())
                .or_else(|| {
                    keep_fallback.then(|| {
                        available_implicit_model
                            .unwrap_or(&fallback.model)
                            .to_owned()
                    })
                })
                .or_else(|| {
                    let models = preferred_fallback
                        .as_deref()
                        .or(custom_fallback.as_deref())
                        .filter(|_| &provider == requested_provider)
                        .or_else(|| {
                            catalogs
                                .iter()
                                .find(|catalog| catalog.provider == provider)
                                .map(|catalog| catalog.models.as_slice())
                        })?;
                    model_selection::default_for_provider(&provider, models).cloned()
                })
        };
        let (provider, model) = model.map_or_else(
            || (fallback.provider.clone(), fallback.model.clone()),
            |model| (provider, model),
        );
        let use_configured_model = unverified_default
            || (degraded
                && verified_model.is_some()
                && self.explicit_endpoint_for(&provider).is_some());
        self.include_qwen_model_overrides_in_scope(&patterns, &mut catalogs);
        self.resolve_model_scope(patterns, &catalogs);
        let requested_catalog = catalogs
            .iter()
            .find(|catalog| &catalog.provider == requested_provider);
        let mut choices = self.model_scope.iter().filter(|choice| {
            Self::scoped_relay_fallback_allowed(
                choice,
                requested_provider,
                custom_fallback.as_deref(),
                requested_catalog,
            )
        });
        let chosen = if explicit_scope
            || (preferred_fallback.is_some()
                && model_selection::is_qwen_token_plan(requested_provider))
        {
            choices
                .clone()
                .find(|choice| !self.connection_explicit || choice.provider == provider)
        } else if use_configured_model {
            None
        } else {
            choices
                .clone()
                .find(|choice| choice.provider == provider && choice.model == model)
                .or_else(|| {
                    let alias = relay_model_override.as_ref()?;
                    choices
                        .clone()
                        .find(|choice| choice.provider == provider && choice.model == alias.saved)
                })
                .or_else(|| {
                    choices.find(|choice| !self.connection_explicit || choice.provider == provider)
                })
        };
        let (provider, mut model) = chosen.map_or_else(
            || (provider.clone(), model.clone()),
            |choice| {
                let model = relay_model_override
                    .as_ref()
                    .filter(|alias| {
                        alias.provider == choice.provider.id() && alias.saved == choice.model
                    })
                    .map_or(&choice.model, |alias| &alias.advertised);
                (choice.provider.clone(), model.clone())
            },
        );
        if self.cli_selection.is_none() && chosen.is_none() && !eligible(&provider, &model) {
            if saved_model.is_some()
                && model_selection::is_qwen_token_plan(requested_provider)
                && self.retirement_requires_relay_catalog(requested_provider)
            {
                // A session selection can be usable even when its default is ambiguous.
                model.clear();
            } else {
                return Err(Error::Config(
                    "no model is available for the selected provider; pass --model".into(),
                ));
            }
        }
        let endpoint = self
            .explicit_endpoint_for(&provider)
            .unwrap_or_else(|| self.model_profiles.endpoint(&provider))
            .to_owned();
        let relay_model_override = relay_model_override.filter(|alias| {
            self.cli_selection.is_none()
                && alias.provider == provider.id()
                && alias.endpoint == endpoint
                && alias.advertised == model
        });
        self.initial_selection = Some(InitialSelection {
            provider,
            model,
            endpoint,
            relay_model_override,
        });
        self.refresh_explicit_qwen_relay_selection();
        self.activate_initial_selection();
        if self.thinking_explicit {
            self.thinking = self.cli_thinking.clone();
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum TuiMode {
    Fullscreen,
    Regular,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum OutputMode {
    Text,
    Json,
    Rpc,
    /// Agent Client Protocol over stdio.
    Acp,
}

#[derive(Subcommand, Clone)]
enum Command {
    /// Open the interactive terminal interface.
    Interactive,
    #[command(hide = true)]
    Serve,
    #[command(flatten)]
    Package(packages::PackageCommand),
    /// Enable or disable resources from configured packages.
    Config {
        /// Open the project-local package settings.
        #[arg(short = 'l', long)]
        local: bool,
    },
    Mcp {
        #[command(subcommand)]
        command: Box<mcp_config::McpCommand>,
    },
    /// Manage configured provider credentials.
    Auth {
        #[command(subcommand)]
        command: auth_cli::AuthCommand,
    },
    /// Sign in with OAuth and save an endpoint-bound credential.
    Login {
        #[arg(value_parser = ["radius", "openrouter", "openai-chatgpt", "openai-codex", "github-copilot", "kimi-coding", "xai", "anthropic", pi_rs::google::AI_ULTRA_PROVIDER_ID])]
        provider: String,
        #[arg(long)]
        device_code: bool,
        /// Use Anthropic's headless copy-code authorization.
        #[arg(long, conflicts_with = "device_code")]
        copy_code: bool,
        /// GitHub Enterprise domain or HTTPS URL for Copilot.
        #[arg(long)]
        enterprise_url: Option<String>,
        /// Register a different ChatGPT account or workspace.
        #[arg(long, conflicts_with_all = ["account", "list_accounts"])]
        new_account: bool,
        /// Reauthorize an existing ChatGPT account by client ID.
        #[arg(long, conflicts_with = "list_accounts")]
        account: Option<String>,
        /// List saved ChatGPT account registrations.
        #[arg(long)]
        list_accounts: bool,
    },
    /// Remove a saved provider credential.
    Logout {
        #[arg(value_parser = ["radius", "openrouter", "openai-chatgpt", "openai-codex", "github-copilot", "kimi-coding", "xai", "anthropic", pi_rs::google::AI_ULTRA_PROVIDER_ID])]
        provider: String,
    },
    Run {
        prompt: String,
    },
    Resume,
    Compact {
        /// Supply a summary, or omit to request a tool-free model summary.
        #[arg(long)]
        summary: Option<String>,
        /// Additional focus for the model-generated summary.
        #[arg(long, conflicts_with = "summary")]
        instructions: Option<String>,
        /// Override token-based retention with an exact number of recent turns.
        #[arg(long)]
        keep_turns: Option<usize>,
    },
    Checkout {
        record_id: u64,
    },
    /// Replace one message in future model context, keeping its original history.
    ContextEdit {
        record_id: u64,
        /// Replacement text. Omit with --delete to remove it from model context.
        content: Option<String>,
        #[arg(long, conflicts_with = "content")]
        delete: bool,
    },
    Inspect,
    Name {
        #[arg(value_parser = sessions::validate_name)]
        name: String,
    },
    Label {
        record_id: u64,
        label: Option<String>,
    },
    Export {
        path: PathBuf,
    },
    Import {
        path: PathBuf,
    },
    #[command(name = "clone")]
    CloneSession {
        destination: Option<PathBuf>,
    },
    Fork {
        record_id: u64,
        destination: Option<PathBuf>,
    },
    Copy,
    Share,
    Review {
        #[arg(long)]
        child: PathBuf,
        #[arg(long)]
        from_record: Option<u64>,
        #[arg(long)]
        resume: bool,
        task: String,
    },
    Extension {
        extension_id: String,
        command: String,
        #[arg(default_value = "")]
        arguments: String,
    },
    Reconcile {
        operation_id: Uuid,
        resolution: Resolution,
        evidence: String,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Resolution {
    Succeeded,
    Failed,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Control {
    Followup { content: String, id: Option<Uuid> },
    Steer { content: String, id: Option<Uuid> },
    Cancel,
}

// Return only after Tokio has polled and registered the signal listener.
async fn install_ctrl_c(callback: impl FnOnce() + Send + 'static) {
    use std::future::Future;
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut signal = Box::pin(tokio::signal::ctrl_c());
        let mut ready = Some(ready_tx);
        let result = std::future::poll_fn(|context| {
            let result = signal.as_mut().poll(context);
            if let Some(sender) = ready.take() {
                let _ = sender.send(());
            }
            result
        })
        .await;
        if result.is_ok() {
            callback();
        }
    });
    let _ = ready_rx.await;
}

fn startup_ready(ready: &mut Option<tokio::sync::oneshot::Sender<()>>) {
    if let Some(sender) = ready.take() {
        let _ = sender.send(());
    }
}

/// The terminal interface talks to its companion over pipes, so `--resume`
/// asks which conversation before it starts.
fn choose_durable_conversation(
    companion: &std::path::Path,
    arguments: &mut Vec<std::ffi::OsString>,
) -> std::io::Result<()> {
    let Some(index) = arguments
        .iter()
        .take_while(|argument| *argument != "--")
        .position(|argument| argument == "--resume" || argument == "-r")
    else {
        return Ok(());
    };
    let id = interactive::pick_durable_conversation(companion, arguments)
        .map_err(std::io::Error::other)?
        .ok_or_else(|| std::io::Error::other("no conversation was resumed"))?;
    arguments.splice(index..=index, ["--conversation".into(), id.into()]);
    Ok(())
}

/// Serve the one request on stdin with what these flags and settings select.
async fn serve_model_bridge(mut args: Cli) -> Result<()> {
    use tokio::io::AsyncBufReadExt;
    let mut line = String::new();
    tokio::io::BufReader::new(tokio::io::stdin())
        .read_line(&mut line)
        .await?;
    use pi_rs_coding_agent::model_bridge::{self, Request};
    let mut output = tokio::io::stdout();
    let request = match serde_json::from_str(&line)? {
        Request::Prompt { tools } => {
            let text = resources::Resources::load(&args).map(|loaded| {
                let (preamble, sections) = loaded.system_prompt_sections(
                    DEFAULT_SYSTEM_PROMPT,
                    &tools,
                    &args.workspace,
                );
                pi_rs::Registry::default().compose_system_prompt(preamble, sections)
            });
            return model_bridge::answer(text, &mut output).await;
        }
        Request::Input { parts } => {
            let text = resources::Resources::load(&args).and_then(|loaded| {
                let (text, images) = attachments::expand(&parts, &args.workspace, false, None)?;
                if !images.is_empty() {
                    return Err(Error::Config(
                        "@ images are not supported with --durable; ask it to read the file".into(),
                    ));
                }
                Ok(loaded.expand(&text).unwrap_or(text))
            });
            return model_bridge::answer(text, &mut output).await;
        }
        Request::McpServers => {
            let text = mcp_config::configurations(&args)
                .and_then(|servers| Ok(serde_json::to_string(&servers)?));
            return model_bridge::answer(text, &mut output).await;
        }
        request => request,
    };
    args.load_llama_chat_catalog(operation_models::LlamaCachePolicy::ReadWrite)
        .await;
    thinking::adjust(&mut args);
    let model = runtime::model_client(&args, thinking::reported(&args).is_some(), false)?;
    let info = pi_rs_coding_agent::model_bridge::Info {
        provider: args.provider.id().to_owned(),
        model: args.model.clone(),
        context_window: args.effective_context_window(),
        max_output_tokens: args.effective_max_output_tokens(),
    };
    model_bridge::serve(&model, info, request, &mut output).await
}

fn run_durable_cli(argv: &[std::ffi::OsString]) -> Option<i32> {
    let mut arguments = argv.iter().skip(1).cloned().peekable();
    if arguments.next().as_deref() != Some(std::ffi::OsStr::new("--durable")) {
        return None;
    }
    let tui = arguments.next_if(|arg| arg == "--tui").is_some();
    let mut arguments: Vec<_> = arguments.collect();
    let help = arguments.iter().any(|arg| arg == "--help" || arg == "-h");
    let result = std::env::current_exe().and_then(|executable| {
        let companion =
            executable.with_file_name(format!("pi-rs-durable{}", std::env::consts::EXE_SUFFIX));
        // The companion asks this executable for models, settings and credentials.
        arguments.splice(0..0, ["--model-host".into(), executable.clone().into_os_string()]);
        if tui && !help {
            choose_durable_conversation(&companion, &mut arguments)?;
            return interactive::run_durable(&companion, &arguments)
                .map(|()| 0)
                .map_err(std::io::Error::other);
        }
        let mut command = std::process::Command::new(companion);
        command.args(arguments);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            Err::<i32, _>(command.exec())
        }
        #[cfg(not(unix))]
        {
            command.status().map(|status| status.code().unwrap_or(1))
        }
    });
    Some(match result {
        Ok(code) => code,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("Error: install pi-rs-durable with the text-cli feature beside pi-rs");
            1
        }
        Err(error) => {
            eprintln!("Error: could not start pi-rs-durable: {error}");
            1
        }
    })
}

const RPC_FILE_ARGUMENT_ERROR: &str = "Error: @file arguments are not supported in RPC mode";

#[tokio::main(flavor = "current_thread")]
async fn run_cli(
    resume_token: Option<String>,
    mut argv: Vec<std::ffi::OsString>,
    resume_agent_dir: std::result::Result<Option<PathBuf>, std::io::ErrorKind>,
) -> i32 {
    // Terminal-owned workers receive the same foreground-group SIGINT as the
    // frontend and editor. Their parent handles terminal interrupts and sends
    // explicit cancel/shutdown commands; do not independently stop the worker.
    // Worker::start places its internal flag first, before user arguments.
    let terminal_managed = argv
        .get(1)
        .is_some_and(|arg| arg == "--terminal-managed-worker");
    let (signal_tx, mut signal_rx) = tokio::sync::oneshot::channel();
    let command_cancel = CancellationToken::new();
    let signal_cancel = command_cancel.clone();
    tokio::spawn(async move {
        loop {
            if tokio::signal::ctrl_c().await.is_err() {
                break;
            }
            if !terminal_managed {
                signal_cancel.cancel();
                let _ = signal_tx.send(());
                break;
            }
        }
    });
    tokio::task::yield_now().await;
    let export_plan = cli_compat::export_plan(&argv);
    if let Some(plan) = &export_plan {
        argv = plan.validation_args.clone();
    }
    let mut literal_export = None;
    if let Some(metadata) = cli_compat::metadata(&argv) {
        for (error, message) in &metadata.diagnostics {
            eprintln!("{}: {message}", if *error { "Error" } else { "Warning" });
        }
        if metadata.diagnostics.iter().any(|(error, _)| *error) {
            return 1;
        }
        if (metadata.export || export_plan.is_some()) && !metadata.version {
            literal_export = metadata.literal_export;
            argv = metadata.args_without_help;
        } else {
            if !metadata.version && metadata.rpc_has_attachments {
                eprintln!("{RPC_FILE_ARGUMENT_ERROR}");
                return 1;
            }
            let flag = if metadata.version {
                "--version"
            } else if metadata.short_help {
                "-h"
            } else {
                "--help"
            };
            if let Err(error) = cli_compat::parse([std::ffi::OsString::from("pi"), flag.into()]) {
                let _ = error.print();
            }
            if !metadata.version
                && let Some(help) =
                    cli_compat::extension_help_from_args(&metadata.args_without_help)
            {
                print!("{help}");
            }
            return 0;
        }
    }
    // Export can write a file before extension flags are resolved. Require
    // complete built-in options on that path as part of parse validation.
    let defer_missing_pi_options = export_plan.is_none() && literal_export.is_none();
    let (matches, extension_flags, extension_flag_order) =
        match cli_compat::parse_ordered(argv.iter().cloned(), defer_missing_pi_options) {
            Ok(parsed) => parsed,
            Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => {
                let _ = error.print();
                if let Some(help) = cli_compat::extension_help(&argv) {
                    print!("{help}");
                }
                return 0;
            }
            Err(error) => error.exit(),
        };
    let mut output_truncated = false;
    let mut cli_exit_code = 0;
    let result = async {
        let mut args =
            Cli::from_arg_matches(&matches).map_err(|error| Error::Config(error.to_string()))?;
        args.resume_agent_dir = resume_agent_dir;
        program_resume::capture_cli_options(&mut args, &matches);
        if args.terminal_resume {
            program_resume::bind_startup(&mut args)?;
        } else if args.terminal_resume_worker {
            program_resume::bind_worker(&mut args)?;
        }
        if let Some(plan) = export_plan {
            if plan.input.as_os_str().is_empty() {
                return Err(Error::Config("export input is required".into()));
            }
            let mut paths = vec![plan.input];
            paths.extend(plan.output);
            return export_from_file(&paths, &plan.inputs);
        }
        if let Some(paths) = literal_export {
            return export_from_file(&paths, &paths[..1]);
        }
        args.command_cancel = command_cancel;
        args.extension_flags = extension_flags;
        args.extension_flag_order = extension_flag_order;
        if let Some(paths) = &args.export_session {
            return export_from_file(paths, &paths[..1]);
        }
        if let Some(flag) = args.extension_flags.keys().next()
            && !matches!(
                args.command,
                None | Some(
                    Command::Run { .. }
                        | Command::Resume
                        | Command::Interactive
                        | Command::Serve
                        | Command::Compact { .. }
                        | Command::Review { .. }
                )
            )
        {
            return Err(Error::Config(format!("unknown option --{flag}")));
        }
        args.offline |= std::env::var("PI_OFFLINE").ok().is_some_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        });
        args.model_explicit =
            matches.value_source("model") == Some(clap::parser::ValueSource::CommandLine);
        for level in &args.thinking_arguments {
            if thinking::LEVELS.contains(&level.as_str()) {
                args.thinking = Some(level.clone());
            } else {
                eprintln!(
                    "Warning: Invalid thinking level \"{level}\". Valid values: {}",
                    thinking::LEVELS.join(", ")
                );
            }
        }
        args.thinking_explicit = args.thinking.is_some();
        if args.mode == Some(OutputMode::Acp) {
            let selects_session = matches.value_source("session")
                == Some(clap::parser::ValueSource::CommandLine)
                || args.session_id.is_some()
                || args.fork_session.is_some()
                || args.resume_session.is_some()
                || args.continue_session
                || args.no_session;
            if selects_session || args.command.is_some() || !args.prompt.is_empty() {
                return Err(Error::Config(
                    "ACP mode takes sessions and prompts from its client".into(),
                ));
            }
            return acp::run(argv[1..].to_vec(), &mut signal_rx).await;
        }
        if args.command.is_none()
            && args.mode == Some(OutputMode::Rpc)
            && args.prompt.iter().any(|argument| argument.starts_with('@'))
        {
            eprintln!("{RPC_FILE_ARGUMENT_ERROR}");
            cli_exit_code = 1;
            return Ok(());
        }
        if let Some(Command::Auth { command }) = args.command.as_ref() {
            if matches.value_source("endpoint") == Some(clap::parser::ValueSource::CommandLine) {
                return Err(Error::Config(
                    "auth selects endpoints from provider and model configuration".into(),
                ));
            }
            let command = command.clone();
            return tokio::select! {
                result = auth_cli::run(args, command) => result.map(|code| { cli_exit_code = code; }),
                _ = &mut signal_rx => Err(Error::Cancelled),
            };
        }
        if let Some(Command::Config { local }) = args.command {
            return tokio::task::spawn_blocking(move || packages::package_config::run(args, local))
                .await
                .map_err(|_| Error::Config("package configuration picker stopped".into()))?;
        }
        let decision = if cfg!(target_os = "macos") && args.terminal_resume {
            project_trust::resolve_terminal(&mut args, false)?
        } else {
            args.project_trust()?
        };
        args.verify_project_workspace()?;
        args.trusted = decision.unwrap_or(false);
        args.trust_pending = decision.is_none();
        let mut worker_catalog = None;
        args.settings = if matches!(args.command, Some(Command::Serve))
            && args.stdin_control
            && args.worker_settings_stdin
        {
            let mut bootstrap = process::read_settings_bootstrap()?;
            if let Some(identity) = bootstrap.project_workspace {
                args.project_workspace = Some(identity.reopen(&args.workspace)?);
            } else if !bootstrap.trust_registrations.is_empty() {
                return Err(Error::Config("missing worker project workspace identity".into()));
            }
            bootstrap.settings.validate_worker_snapshot(args.project_directory(), args.trusted)?;
            args.trust_registrations = bootstrap.trust_registrations;
            worker_catalog = bootstrap.openrouter_catalog;
            bootstrap.settings
        } else {
            config::Settings::load_scoped(
                &args.workspace,
                args.trusted,
                args.project_workspace.as_ref(),
            )?
        };
        args.verify_project_workspace()?;
        if !matches!(args.command, Some(Command::Serve)) || !args.worker_settings_stdin {
            for warning in args.settings.diagnostics() {
                eprintln!("{warning}");
            }
        }
        if args.command.is_none() && !args.extension_flags.is_empty() {
            let reserved = cli_compat::reserved_flag_names();
            let deferred_builtin = args
                .extension_flags
                .keys()
                .any(|name| reserved.contains(name));
            if args.list_models.is_some() || deferred_builtin {
                let registered = cli_compat::discovered_extension_flags(&args);
                let unknown: Vec<_> = args
                    .ordered_extension_flags()
                    .filter(|(name, _)| {
                        registered.as_ref().map_or_else(
                            |_| reserved.contains(*name),
                            |flags| !flags.iter().any(|flag| flag.name == **name),
                        )
                    })
                    .map(|(name, _)| name.as_str())
                    .collect();
                if !unknown.is_empty() {
                    let message = cli_compat::unknown_extension_options(&unknown);
                    if args.list_models.is_none() {
                        return Err(Error::Config(message));
                    }
                    eprintln!("Error: {message}");
                }
                // Preserve the discovery error even when a malformed built-in flag
                // could be diagnosed without the registration list.
                if args.list_models.is_some() {
                    registered?;
                }
            }
        }
        args.model_keys = tokio::select! {
            result = model_auth::Keys::load_async() => result?,
            _ = &mut signal_rx => return Err(Error::Cancelled),
        };
        args.model_profiles = if matches!(
            args.command,
            Some(Command::Login { .. } | Command::Logout { .. })
        ) {
            model_profiles::Profiles::load(&args.model_keys)?
        } else {
            model_profiles::Profiles::load_for_cli(&args.model_keys)?
        }
        .with_extension_providers(args.discover_extension_providers());
        let inline = args.api_key.is_some() || std::env::var_os("PI_RS_MODEL_TOKEN").is_some();
        if args.worker_settings_stdin {
            args.model_profiles =
                args.model_profiles.with_openrouter_catalog(worker_catalog.as_ref())?;
        }
        if args.worker_settings_stdin
            && std::env::var_os(process::MODEL_PROFILE_REVISION_ENV)
                .is_some_and(|expected| expected != std::ffi::OsStr::new(args.model_profiles.revision()))
        {
            return Err(Error::Config(
                "models.json error: worker model configuration differs from its parent".into(),
            ));
        }
        if !args.worker_settings_stdin
            && let Some(warning) = args.model_profiles.warning()
        {
            eprintln!("{warning}");
        }
        if let Some(Command::Package(
            command @ packages::PackageCommand::Update {
                update_models: true,
                ..
            },
        )) = args.command.as_ref()
        {
            return tokio::select! {
                result = packages::command(&args, command.clone()) => result,
                _ = &mut signal_rx => Err(Error::Cancelled),
            };
        }
        let catalog_fallback = args.model_profiles.warning().is_some();
        let explicit_endpoint =
            matches.value_source("endpoint") == Some(clap::parser::ValueSource::CommandLine);
        let unscoped_listing = args.list_models.is_some()
            && args.provider_argument.is_none()
            && !args.model_explicit
            && !explicit_endpoint;
        let (saved_provider, configured_model) = if catalog_fallback && unscoped_listing {
            (None, None)
        } else {
            (
                args.settings.string("defaultProvider"),
                args.settings.string("defaultModel"),
            )
        };
        let provider_prefix = |args: &Cli, model: &str| {
            model
                .split_once('/')
                .and_then(|(prefix, _)| args.model_profiles.provider(prefix))
        };
        let explicit_default_provider =
            saved_provider.and_then(|name| args.model_profiles.provider(name));
        let configured_provider = explicit_default_provider
            .clone()
            .or_else(|| configured_model.and_then(|model| provider_prefix(&args, model)))
            .unwrap_or_default();
        let managed_worker = matches!(args.command, Some(Command::Serve));
        if !args.model_profiles.google_ai_ultra_enabled()
            && (args.provider_argument.as_deref().is_some_and(|name| {
                name.eq_ignore_ascii_case(pi_rs::google::AI_ULTRA_PROVIDER_ID)
            }) || (args.model_explicit
                && args.provider_argument.is_none()
                && args.model.split_once('/').is_some_and(|(name, _)| {
                    name.eq_ignore_ascii_case(pi_rs::google::AI_ULTRA_PROVIDER_ID)
                })))
        {
            return Err(google_ai_ultra_auth::setup_error());
        }
        if catalog_fallback && !managed_worker {
            if !explicit_endpoint && inline {
                return Err(Error::Config(
                    "models.json error: an inline model key requires an explicit endpoint".into(),
                ));
            }
            if args.model_explicit && args.provider_argument.is_none() && !explicit_endpoint {
                args.model_profiles.ensure_model_reference_available(&args.model)?;
            }
        }
        let explicit_model_provider = args
            .model_explicit
            .then(|| provider_prefix(&args, args.model.trim()))
            .flatten();
        let qualified_qwen_relay = explicit_model_provider.as_ref().is_some_and(|provider| {
            model_selection::is_qwen_token_plan(provider)
                && args.retirement_requires_relay_catalog(provider)
        });
        let resolved = if args.model_explicit
            && args.provider_argument.is_none()
            && !explicit_endpoint
            && !managed_worker
            && !qualified_qwen_relay
        {
            if !inline {
                args.model_profiles = openrouter_catalog::cached(&args, args.model_profiles.clone());
            }
            model_selection::cli_catalog_model(&args, &args.model, inline)?
        } else {
            None
        };
        if catalog_fallback
            && !managed_worker
            && !explicit_endpoint
            && args.provider_argument.is_none()
            && resolved.is_none()
            && explicit_model_provider.is_none()
            && explicit_default_provider.is_none()
            && let Some(name) = saved_provider
        {
            return Err(Error::Config(format!("unknown model provider {name:?}")));
        }
        args.provider = if let Some(name) = args.provider_argument.as_deref() {
            args.model_profiles
                .provider(name)
                .ok_or_else(|| Error::Config(format!("unknown model provider {name:?}")))?
        } else if let Some(model) = &resolved {
            model.provider.clone()
        } else if let Some(provider) = explicit_model_provider {
            provider
        } else {
            configured_provider.clone()
        };
        args.endpoint_explicit = explicit_endpoint;
        args.connection_explicit = explicit_endpoint || args.provider_argument.is_some();
        if !explicit_endpoint {
            args.endpoint = args.model_profiles.endpoint(&args.provider).into();
        }
        args.initial_connection = Some((args.provider.clone(), args.endpoint.clone()));
        let require_builtin =
            catalog_fallback && args.model_explicit && !explicit_endpoint && !managed_worker;
        let explicit_custom_endpoint = explicit_endpoint
            && args.endpoint != args.provider.default_endpoint()
            && !builtin_chat::find(args.provider.id())
                .is_some_and(|builtin| builtin.is_official_endpoint(&args.endpoint));
        let relay_model_reference = (args.model_explicit
            && !managed_worker
            && model_selection::is_qwen_token_plan(&args.provider)
            && args.retirement_requires_relay_catalog(&args.provider))
        .then(|| args.model.clone());
        let selected = if let Some(reference) = &relay_model_reference {
            // Resolve the same literal ID before discovery and before inference.
            // Discovery can still disambiguate an advertised exact spelling.
            args.explicit_qwen_relay_choice(reference, &[])
                .ok()
                .map(|resolved| resolved.choice)
        } else {
            match resolved {
                Some(model) => Some(model_selection::Choice {
                    model: model.model,
                    thinking: model.thinking,
                }),
                None if require_builtin => Some(model_selection::split_with_profiles(
                    &args.model,
                    &[],
                    &args.provider,
                    &args.model_profiles,
                )?),
                None if catalog_fallback
                    && args.model_explicit
                    && explicit_endpoint
                    && (args.provider_argument.is_some() || explicit_custom_endpoint)
                    && !managed_worker => {
                        let model = if args.provider_argument.is_some() {
                            &args.model
                        } else {
                            model_selection::unqualified(&args.model, args.provider.id())
                        };
                        Some(model_selection::literal_choice(model, !args.thinking_explicit)?)
                    }
                None => None,
            }
        };
        let mut saved_relay_default = None;
        if let Some(model) = selected {
            if require_builtin
                && !args.model_profiles.has_model_definition(&args.provider, &model.model)
            {
                return Err(Error::Config(
                    "models.json error: explicit model is unavailable in the built-in catalog; pass --endpoint to use a custom model".into(),
                ));
            }
            args.model = model.model;
            args.model_is_literal = true;
            if !args.thinking_explicit && relay_model_reference.is_none() && model.thinking.is_some() {
                args.thinking = model.thinking;
                args.thinking_explicit = true;
            }
        } else if !args.model_explicit {
            if let Some(model) = configured_model.filter(|_| args.provider == configured_provider) {
                if catalog_fallback && explicit_default_provider.is_none() && !managed_worker {
                    let saved = model_selection::literal_choice(
                        model_selection::unqualified(model, args.provider.id()),
                        true,
                    )?;
                    args.model = saved.model;
                    args.model_is_literal = true;
                    if !args.thinking_explicit && saved.thinking.is_some() {
                        args.thinking = saved.thinking;
                        args.thinking_explicit = true;
                    }
                } else {
                    args.model = model.into();
                    args.model_is_literal = explicit_default_provider.is_some();
                }
                let id = if args.model_is_literal {
                    args.model.as_str()
                } else {
                    model_selection::qualified_model(&args.model, &args.model_profiles)
                        .filter(|(provider, _)| *provider == args.provider)
                        .map_or(args.model.as_str(), |(_, id)| id)
                };
                if let Some(configured) = model_selection::configured_retired_model_id(
                    &args.model_profiles, &args.provider, id
                ) {
                    // Bind credentials to the configured route until discovery
                    // can distinguish the saved spelling from its alias.
                    if configured != id
                        && args.saved_qwen_default_needs_catalog(&args.provider, id)
                    {
                        saved_relay_default = Some(id.to_owned());
                    }
                    args.model = args.saved_model_id(&args.provider, id);
                    args.model_is_literal = true;
                }
            } else if args.provider != Provider::Ollama
                || (catalog_fallback && !explicit_endpoint && args.saved_provider_is(&args.provider) && !managed_worker)
            {
                args.model.clear();
            }
        }
        if relay_model_reference.is_some() && !args.model_is_literal && !args.endpoint_explicit {
            // A folded spelling can name several routes. Hold the inline key
            // until an exact selection establishes its endpoint.
            args.initial_model_endpoint = Some(String::new());
        } else {
            args.bind_initial_model_endpoint();
        }
        if !args.worker_settings_stdin {
            args.model_profiles = openrouter_catalog::cached(
                &args,
                args.model_profiles.with_openrouter_catalog(None)?,
            );
        }
        if args.tui_mode.is_none() {
            args.tui_mode = Some(if args.settings.string("tuiMode") == Some("regular") {
                TuiMode::Regular
            } else {
                TuiMode::Fullscreen
            });
        }
        if args.thinking.is_none() {
            args.thinking = args
                .settings
                .string("defaultThinkingLevel")
                .map(str::to_owned);
        }
        args.session_dir = args
            .session_dir
            .take()
            .filter(|path| !path.as_os_str().is_empty())
            .or_else(|| {
                std::env::var_os("PI_CODING_AGENT_SESSION_DIR")
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from)
            })
            .or_else(|| {
                args.settings
                    .string("sessionDir")
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from)
            })
            .map(|path| match path.to_str() {
                Some(value) => pi_rs_coding_agent::normalize_session_directory(value),
                None => Ok(path),
            })
            .transpose()?
            .filter(|path| !path.as_os_str().is_empty());
        if matches.value_source("session") != Some(clap::parser::ValueSource::CommandLine) {
            args.session = interactive::session_path(&args.workspace, args.session_dir.as_deref());
        }
        let managed = args.list_models.is_none() && matches!(&args.command,
            None | Some(Command::Interactive | Command::Serve | Command::Run { .. } | Command::Resume | Command::Compact { .. } | Command::Review { .. })
        );
        let mcp_login = args.list_models.is_none() && matches!(&args.command, Some(Command::Mcp { command }) if matches!(command.as_ref(), mcp_config::McpCommand::Login { .. }));
        let standalone_share = args.list_models.is_none() && matches!(&args.command, Some(Command::Share));
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let mut execution = Box::pin(execute(
            args,
            &mut output_truncated,
            Some(ready_tx),
            resume_token,
            relay_model_reference,
            saved_relay_default,
        ));
        if managed {
            tokio::select! {
                biased;
                _ = &mut signal_rx => Err(Error::Cancelled),
                result = &mut execution => result,
                _ = ready_rx => execution.await,
            }
        } else if mcp_login || standalone_share {
            // These commands own cancellation so an admitted credential commit
            // can finish and its result can be reported.
            execution.await
        } else {
            tokio::select! {
                result = &mut execution => result,
                _ = &mut signal_rx => Err(Error::Cancelled),
            }
        }
    }
    .await;
    if let Err(err) = result {
        match &err {
            Error::Config(message)
                if message.starts_with("Unknown option: --")
                    || message.starts_with("Unknown options: --") =>
            {
                eprintln!("Error: {message}");
            }
            _ => eprintln!("{err}"),
        }
        return if matches!(err, Error::Cancelled) {
            130
        } else {
            1
        };
    }
    if output_truncated {
        eprintln!("Response was truncated: the model reached its output token limit.");
        return 1;
    }
    cli_exit_code
}

fn export_from_file(paths: &[PathBuf], protected_inputs: &[PathBuf]) -> Result<()> {
    let normalize = |path: &Path| {
        path.to_str()
            .map_or_else(|| Ok(path.to_path_buf()), pi_rs_coding_agent::normalize_path)
    };
    let input = std::path::absolute(normalize(&paths[0])?)?;
    let output_path = paths
        .get(1)
        .map(PathBuf::as_path)
        .filter(|path| !path.as_os_str().is_empty())
        .map(normalize)
        .transpose()?
        .unwrap_or_else(|| sessions::default_html_destination(&input));
    if !input.exists() {
        return Err(Error::Config(format!(
            "File not found: {}",
            input.display()
        )));
    }
    // `persist` replaces an existing destination. Protect every supplied input,
    // including those superseded by a later --export, before writing anything.
    let resolved_output = match output_path.canonicalize() {
        Ok(path) => Some(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if let Some(output) = resolved_output {
        for path in protected_inputs {
            if path.as_os_str().is_empty() {
                continue;
            }
            let path = std::path::absolute(normalize(path)?)?;
            match path.canonicalize() {
                Ok(input) => {
                    if sessions::same_export_file(&input, &output)? {
                        return Err(Error::Config(
                            "Cannot export HTML over an input session file".into(),
                        ));
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    let session = session_import::read(&input)?;
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "managed sessions must be exported by their host".into(),
        ));
    }
    sessions::export_html(&session, &input, &output_path)?;
    let _ = writeln!(
        std::io::stdout().lock(),
        "Exported to: {}",
        output_path.display()
    );
    Ok(())
}

async fn read_piped_stdin() -> Result<Vec<u8>> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let result = std::io::stdin().read_to_end(&mut bytes).map(|_| bytes);
        let _ = sender.send(result);
    });
    receiver
        .await
        .map_err(|_| Error::Config("stdin reader stopped".into()))?
        .map_err(Error::Io)
}

struct RpcCancellation(std::sync::Arc<std::sync::atomic::AtomicBool>);
impl Drop for RpcCancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        process::RPC_INTERRUPTED.store(true, Ordering::SeqCst);
    }
}

/// Use the locally known model catalogs for interactive startup and refresh live
/// provider catalogs in the background after the terminal is ready, matching
/// upstream pi's post-TUI catalog refresh. Returns `None` when local data is
/// insufficient and the synchronous live lookup must be kept.
fn deferred_startup_catalogs(
    args: &Cli,
    interactive_terminal: bool,
    degraded: bool,
    retired_default: bool,
    qwen_default_needs_catalog: bool,
    patterns: &[String],
) -> Option<Vec<model_selection::Catalog>> {
    if !interactive_terminal
        || !matches!(args.command, None | Some(Command::Interactive))
        || degraded
        || retired_default
        || qwen_default_needs_catalog
        || model_selection::keeps_relay_catalog(args, &args.provider)
        || args
            .model_profiles
            .providers()
            .any(|provider| model_selection::keeps_relay_catalog(args, &provider))
    {
        return None;
    }
    let catalogs = model_selection::cached_catalogs(args);
    let (_, warnings) =
        model_selection::scoped_choices(patterns.iter().map(String::as_str), &catalogs);
    if !warnings.is_empty() {
        return None;
    }
    if !args.model.is_empty() && !args.model_is_literal {
        let named = model_selection::unqualified(&args.model, args.provider.id());
        let id = model_selection::thinking_suffix(named).map_or(named, |(id, _)| id);
        let known = catalogs
            .iter()
            .find(|catalog| catalog.provider == args.provider)
            .is_some_and(|catalog| catalog.models.iter().any(|model| model == id));
        if !known {
            return None;
        }
    }
    Some(catalogs)
}

async fn execute(
    mut args: Cli,
    output_truncated: &mut bool,
    mut ready: Option<tokio::sync::oneshot::Sender<()>>,
    resume_token: Option<String>,
    relay_model_reference: Option<String>,
    saved_relay_default: Option<String>,
) -> Result<()> {
    let timing = startup_timing_start();
    let pi_style_invocation = args.command.is_none();
    if let Some(search) = &args.list_models {
        return model_listing::list(&args, search).await;
    }
    let starts_model_session = matches!(
        args.command,
        None | Some(
            Command::Run { .. }
                | Command::Resume
                | Command::Interactive
                | Command::Compact { .. }
                | Command::Review { .. }
        )
    );
    let needs_default_model = starts_model_session && args.model.is_empty();
    let interactive_terminal = !args.print
        && matches!(args.mode, None | Some(OutputMode::Text))
        && std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal();
    let mut openrouter_startup_checked =
        openrouter_catalog::refresh_startup_catalog(&mut args, interactive_terminal).await;
    startup_timing_elapsed("execute-openrouter", timing);
    let degraded = args.model_profiles.warning().is_some();
    let can_select_automatically = starts_model_session
        && !args.connection_explicit
        && args.api_key.is_none()
        && std::env::var_os("PI_RS_MODEL_TOKEN").is_none();
    // A paired defaultProvider makes defaultModel a literal ID. Older settings
    // also accepted provider-qualified defaults when defaultProvider was absent.
    let saved_model = if args.model_is_literal {
        args.model.as_str()
    } else {
        model_selection::qualified_model(&args.model, &args.model_profiles)
            .filter(|(provider, _)| *provider == args.provider)
            .map_or(args.model.as_str(), |(_, id)| id)
    }
    .to_owned();
    let retired_default = starts_model_session
        && !degraded
        && !args.model_explicit
        && model_selection::is_unconfigured_retired_builtin_model(
            &args.model_profiles,
            &args.provider,
            &saved_model,
        )
        && (saved_model == args.model
            || args
                .model_profiles
                .model(&args.provider, &args.model)
                .is_none());
    let qwen_default_needs_catalog = starts_model_session
        && !args.model_explicit
        && args.saved_qwen_model_needs_catalog(
            &args.provider,
            saved_relay_default.as_deref().unwrap_or(&saved_model),
        );
    let mut retired_catalog_error = None;
    let patterns: Vec<String> = if let Some(patterns) = &args.models {
        patterns.split(',').map(str::to_owned).collect()
    } else if starts_model_session {
        args.settings.strings("enabledModels")
    } else {
        Vec::new()
    };
    let has_patterns = patterns.iter().any(|pattern| !pattern.trim().is_empty());
    let explicit_scope = degraded && args.models.is_some() && has_patterns;
    if starts_model_session
        && !explicit_scope
        && !args.model_explicit
        && args.model_is_literal
        && !args.model.is_empty()
    {
        args.verify_saved_model_route().await?;
    }
    let confirmed_saved = degraded
        && !args.model_explicit
        && args.model_is_literal
        && args.explicit_endpoint_for(&args.provider).is_some();
    let mut catalogs = if degraded && has_patterns {
        let provider = args.provider.clone();
        let confirmed = (args.model_is_literal
            && !args.model.is_empty()
            && (args.model_explicit || args.saved_model_route_available(&provider, &args.model)))
        .then(|| args.model.clone());
        vec![
            args.discover_fallback_scope(&provider, confirmed.as_deref(), &patterns)
                .await,
        ]
    } else if has_patterns {
        if matches!(&args.command, Some(Command::Mcp { command }) if matches!(command.as_ref(), mcp_config::McpCommand::Login { .. }))
        {
            tokio::select! {
                result = model_selection::catalogs(&args, true) => result?,
                _ = args.command_cancel.cancelled() => return Err(Error::Cancelled),
            }
        } else if let Some(catalogs) = deferred_startup_catalogs(
            &args,
            interactive_terminal,
            degraded,
            retired_default,
            qwen_default_needs_catalog,
            &patterns,
        ) {
            args.deferred_catalog_refresh = true;
            catalogs
        } else {
            model_selection::catalogs(&args, true).await?
        }
    } else if needs_default_model
        || (retired_default
            && (!args.is_retired_qwen_relay_model(&args.provider, &saved_model)
                || args.models_share_catalog_route(&args.provider, Some(&saved_model), None)))
        || qwen_default_needs_catalog
    {
        args.verify_default_provider_route()?;
        let probe = if degraded || qwen_default_needs_catalog {
            args.allow_endpoint_probes(args.endpoint_for(&args.provider))
        } else {
            args.allow_model_probes()
        };
        match model_selection::catalog(&args, args.provider.clone(), probe).await {
            Ok(catalog) => vec![catalog],
            Err(error)
                if retired_default
                    && can_select_automatically
                    && !args.retirement_requires_relay_catalog(&args.provider) =>
            {
                retired_catalog_error = Some(error);
                Vec::new()
            }
            Err(error) => return Err(error),
        }
    } else {
        Vec::new()
    };
    startup_timing_elapsed("execute-catalogs", timing);
    args.llama_chat_catalog = catalogs
        .iter()
        .find_map(|catalog| catalog.llama_chat.clone());
    args.discovered_models = catalogs
        .iter()
        .flat_map(|catalog| {
            catalog
                .models
                .iter()
                .map(|model| (catalog.provider.id().to_owned(), model.clone()))
        })
        .collect();
    args.complete_catalogs = catalogs
        .iter()
        .filter_map(|catalog| args.complete_catalog(catalog, 0))
        .collect();
    let saved_model = saved_relay_default.as_deref().unwrap_or(&saved_model);
    let implicit_relay_default = if needs_default_model
        && !args.model_explicit
        && model_selection::keeps_relay_catalog(&args, &args.provider)
        && args.advertised_models(&args.provider).is_some()
    {
        catalogs
            .iter()
            .find(|catalog| catalog.provider == args.provider)
            .and_then(|catalog| {
                model_selection::default_for_provider(&args.provider, &catalog.models)
            })
            .cloned()
    } else {
        None
    };
    let implicit_relay_default = implicit_relay_default.as_deref();
    let implicit_relay_model = implicit_relay_default
        .and_then(|model| model_selection::available_catalog_model(&args, &args.provider, model));
    let implicit_relay_alias =
        implicit_relay_default
            .zip(implicit_relay_model)
            .and_then(|(saved, advertised)| {
                args.relay_model_override(&args.provider, saved, advertised)
            });
    let unavailable_default = if implicit_relay_default.is_some() {
        implicit_relay_model.is_none()
    } else if retired_default {
        args.saved_model_is_missing(&args.provider, saved_model)
    } else {
        starts_model_session
            && !args.model_explicit
            && matches!(
                args.resolve_saved_qwen_relay_model(&args.provider, saved_model),
                SavedQwenRelayModel::Unavailable
            )
    };
    let (custom_fallback, preferred_fallback) = if unavailable_default {
        args.saved_model_fallbacks(
            &args.provider,
            implicit_relay_default.unwrap_or(saved_model),
            &mut catalogs,
        )
    } else {
        (None, None)
    };
    if saved_relay_default.is_some() {
        args.model = args.saved_model_id(&args.provider, saved_model);
    }
    if unavailable_default {
        args.model.clear();
    } else if !args.model_explicit {
        if retired_default && args.is_retired_qwen_relay_model(&args.provider, saved_model) {
            args.model = saved_model.to_owned();
            args.model_is_literal = true;
            if has_patterns {
                args.include_unconfirmed_qwen_default_in_scope(
                    &args.provider,
                    saved_model,
                    &mut catalogs,
                );
            }
        }
        let relay_default = if args.model_is_literal {
            args.model.as_str()
        } else {
            saved_model
        };
        if let Some(alias) = args.qwen_relay_alias(&args.provider, relay_default) {
            args.model.clone_from(&alias.advertised);
            args.model_is_literal = true;
            args.model_profiles.relay_model_override = Some(alias);
        }
    }
    args.include_qwen_model_overrides_in_scope(&patterns, &mut catalogs);
    let catalog = catalogs
        .iter()
        .find(|catalog| catalog.provider == args.provider);
    let available = catalog.map_or(&[][..], |catalog| catalog.models.as_slice());
    let retired_qwen_lookup = if let Some(reference) = relay_model_reference {
        let advertised = catalog
            .and_then(|catalog| catalog.advertised_models.as_deref())
            .unwrap_or_default();
        let resolved = args.explicit_qwen_relay_choice(&reference, advertised)?;
        args.model = resolved.choice.model;
        args.model_is_literal = true;
        args.model_profiles.relay_model_override = resolved.relay_override;
        if !args.thinking_explicit && resolved.choice.thinking.is_some() {
            args.thinking = resolved.choice.thinking;
            args.thinking_explicit = true;
        }
        resolved.retired_lookup
    } else {
        None
    };
    // The hidden worker command receives an already-resolved, literal model ID.
    if !args.model.is_empty()
        && !args.model_is_literal
        && !matches!(args.command, Some(Command::Serve))
    {
        let named = model_selection::unqualified(&args.model, args.provider.id());
        let id = model_selection::thinking_suffix(named).map_or(named, |(id, _)| id);
        let keep_relay_spelling = args.model_explicit
            && args.is_retired_qwen_relay_model(&args.provider, id)
            && (id == named
                || model_selection::exact(
                    &args.model,
                    available
                        .iter()
                        .map(String::as_str)
                        .chain(args.model_profiles.configured_model_ids(&args.provider)),
                    args.provider.id(),
                )
                .is_none());
        let selected = if keep_relay_spelling {
            model_selection::literal_choice(named, true)?
        } else {
            model_selection::split_with_profiles(
                &args.model,
                available,
                &args.provider,
                &args.model_profiles,
            )?
        };
        args.model = selected.model;
        if !args.thinking_explicit && selected.thinking.is_some() {
            args.thinking = selected.thinking;
            args.thinking_explicit = true;
        }
    }
    for warning in args.resolve_model_scope(patterns, &catalogs) {
        eprintln!("Warning: {warning}");
    }
    if has_patterns && args.model_scope.is_empty() && degraded {
        let explicit_selection = args.model_explicit
            && (args.endpoint_explicit
                || args
                    .model_profiles
                    .has_model_definition(&args.provider, &args.model));
        if args.models.is_some() || !(explicit_selection || confirmed_saved) {
            return Err(Error::Config(
                "models.json error: the requested model scope is unavailable on a confirmed route; pass --model or --endpoint".into(),
            ));
        }
    }
    if !args.model_explicit {
        let choices = args.model_scope.iter().filter(|choice| {
            Cli::scoped_relay_fallback_allowed(
                choice,
                &args.provider,
                custom_fallback.as_deref(),
                catalog,
            )
        });
        let first_in_scope = || {
            choices
                .clone()
                .find(|choice| !args.connection_explicit || choice.provider == args.provider)
        };
        let selected = if explicit_scope {
            first_in_scope()
        } else {
            choices
                .clone()
                .find(|choice| choice.provider == args.provider && choice.model == args.model)
                .or_else(|| {
                    choices.clone().find(|choice| {
                        choice.provider == args.provider && choice.model == args.recorded_model()
                    })
                })
                .or_else(|| first_in_scope().filter(|_| !confirmed_saved))
        }
        .cloned();
        let selected = if selected.is_none()
            && can_select_automatically
            && ((unavailable_default && !needs_default_model)
                || (args.settings.string("defaultProvider").is_none()
                    && args.settings.string("defaultModel").is_none()))
        {
            let (choice, checked) = model_selection::automatic_startup_model(
                &mut args,
                preferred_fallback.as_deref().or(custom_fallback.as_deref()),
                interactive_terminal && !openrouter_startup_checked,
            )
            .await;
            openrouter_startup_checked |= checked;
            choice
        } else {
            selected
        };
        if let Some(choice) = selected {
            let previous_thinking = args.thinking.clone();
            let model = if choice.provider == args.provider && choice.model == args.recorded_model()
            {
                args.model.clone()
            } else {
                choice.model
            };
            args.activate_provider(choice.provider, Some(&model))?;
            args.model = model;
            args.model_is_literal = true;
            if args.thinking_explicit {
                args.thinking = previous_thinking;
            } else if choice.thinking.is_some() {
                args.thinking = choice.thinking;
            }
        }
    }
    if starts_model_session && args.model.is_empty() {
        if let Some(error) = retired_catalog_error {
            return Err(error);
        }
        args.verify_default_provider_route()?;
        if let Some(model) = model_selection::default_for_provider(
            &args.provider,
            preferred_fallback
                .as_deref()
                .or(custom_fallback.as_deref())
                .unwrap_or(available),
        ) {
            args.model.clone_from(model);
        } else if !(unavailable_default
            && model_selection::is_qwen_token_plan(&args.provider)
            && args.retirement_requires_relay_catalog(&args.provider)
            // --resume resolves its journal below, after the initial catalog
            // lookup. Its saved selection may be exact even if the default is not.
            && (args.resume_requires_existing()
                || args.resume_session.is_some()
                || args.continue_session
                || (!args.no_session && args.session.is_file())))
        {
            return Err(Error::Config(
                "no model is available for the selected provider; pass --model".into(),
            ));
        }
    }

    if let Some(alias) = implicit_relay_alias
        && alias.provider == args.provider.id()
        && alias.saved == args.model
    {
        args.model.clone_from(&alias.advertised);
        args.model_is_literal = true;
        args.model_profiles.relay_model_override = Some(alias);
    }
    args.bind_initial_model_endpoint();
    if !args.thinking_explicit {
        args.apply_model_thinking_defaults();
    }
    args.remember_initial_selection();
    if let Some(model) = retired_qwen_lookup {
        args.cli_qwen_relay_model = Some(CliQwenRelayModel::RetiredSpelling(model));
    }

    if args.internal_model_bridge {
        return serve_model_bridge(args).await;
    }

    if let Some(Command::Package(command)) = args.command.as_ref() {
        return packages::command(&args, command.clone()).await;
    }
    if matches!(args.command, Some(Command::Serve)) {
        if let Ok(provenance) = std::env::var(process::SELECTION_PROVENANCE_ENV) {
            let (model_explicit, thinking_explicit, relay_model_override) =
                serde_json::from_str(&provenance)
                    .map_err(|_| Error::Config("invalid worker selection provenance".into()))?;
            args.model_explicit = model_explicit;
            args.thinking_explicit = thinking_explicit;
            args.model_profiles.relay_model_override = relay_model_override;
        }
        args.load_llama_chat_catalog(operation_models::LlamaCachePolicy::ReadWrite)
            .await;
        if args.uses_llama_chat_router() {
            thinking::adjust(&mut args);
        }
        return backend::run(args, ready).await;
    }
    if let Some(Command::Mcp { command }) = args.command.as_ref() {
        return mcp_config::command(&args, command.as_ref().clone()).await;
    }
    match args.command.as_ref() {
        Some(Command::Login {
            provider,
            device_code,
            copy_code,
            enterprise_url,
            new_account,
            account,
            list_accounts,
        }) => {
            if *list_accounts {
                if provider != "openai-chatgpt" {
                    return Err(Error::Config(
                        "--list-accounts requires openai-chatgpt".into(),
                    ));
                }
                for (client_id, label, active) in chatgpt_auth::list_accounts()? {
                    output(
                        json!({"type":"chatgpt_account", "clientId":client_id, "label":label, "active":active}),
                    );
                }
                return Ok(());
            }
            if provider != "openai-chatgpt" && (*new_account || account.is_some()) {
                return Err(Error::Config(
                    "--new-account and --account require openai-chatgpt".into(),
                ));
            }
            if *copy_code && provider != "anthropic" {
                return Err(Error::Config("--copy-code requires anthropic".into()));
            }
            if enterprise_url.is_some() && provider != "github-copilot" {
                return Err(Error::Config(
                    "--enterprise-url requires github-copilot".into(),
                ));
            }
            if provider == pi_rs::google::AI_ULTRA_PROVIDER_ID {
                args.model_profiles.check_google_ai_ultra_configuration()?;
            }
            let login = auth_login::oauth(
                &args.settings,
                provider,
                auth_login::OAuthOptions::legacy(
                    *device_code,
                    *copy_code,
                    *new_account,
                    account.as_deref(),
                    enterprise_url.as_deref(),
                ),
            );
            tokio::select! {
                biased;
                _ = tokio::signal::ctrl_c() => return Err(Error::Cancelled),
                result = login => result?,
            }
            output(json!({"type":"logged_in","provider":provider}));
            openrouter_catalog::after_login(&args, provider).await;
            return Ok(());
        }
        Some(Command::Logout { provider }) => {
            let removed = if provider == "openai-chatgpt" {
                chatgpt_auth::logout(&args.settings).await?
            } else if provider == "xai" {
                xai_auth::logout().await?
            } else if provider == "kimi-coding" {
                kimi_auth::logout().await?
            } else if provider == pi_rs::google::AI_ULTRA_PROVIDER_ID {
                model_auth::remove(&Provider::google_ai_ultra())?
            } else if matches!(
                provider.as_str(),
                "openrouter" | "anthropic" | "github-copilot" | "openai-codex"
            ) {
                model_auth::remove(&Provider::named(provider).expect("built-in login provider"))?
            } else {
                radius_auth::Gateway::configured_with_settings(&args.settings)?
                    .logout()
                    .await?
            };
            output(json!({"type":"logged_out","provider":provider,"removed":removed}));
            return Ok(());
        }
        _ => {}
    }

    let directory = interactive::session_path(&args.workspace, args.session_dir.as_deref())
        .parent()
        .expect("session directory")
        .to_path_buf();
    if let Some(id) = &args.session_id {
        args.session = directory.join(format!("{id}.jsonl"));
    } else if let Some(path) = args.resume_session.as_ref().filter(|path| !path.is_empty()) {
        args.session = sessions::resolve_reference(std::path::Path::new(path), &directory)?;
        if !args.session.is_file() {
            return Err(Error::Config("session file not found".into()));
        }
    } else if args.fork_session.is_none() && !args.terminal_resume {
        args.session = sessions::resolve_reference(&args.session, &directory)?;
    }
    if args
        .resume_session
        .as_ref()
        .is_some_and(|path| path.is_empty())
    {
        let Some(path) = interactive::select_startup_session(&mut args)? else {
            eprintln!("No session selected");
            return Ok(());
        };
        args.session = path;
        args.resume_session = None;
    }
    if let Some(source) = &args.fork_session {
        let source = sessions::resolve_reference(source, &directory)?;
        let source_session = session_import::read(&source)?;
        sessions::fork_full_history_when_inert(
            &source_session,
            &source,
            &args.session,
            &args.workspace,
        )?;
    }
    let temporary = args.no_session.then(tempfile::tempdir).transpose()?;
    if let Some(directory) = &temporary {
        args.session = directory.path().join("session.jsonl");
    } else if args.continue_session {
        args.session = interactive::latest_session(&args.session, &args.workspace)?;
    }
    if args.mode == Some(OutputMode::Rpc) {
        if args.prompt.iter().any(|argument| argument.starts_with('@')) {
            return Err(Error::Config(
                "RPC mode accepts images in prompt requests, not @file arguments".into(),
            ));
        }
        process::RPC_INTERRUPTED.store(false, Ordering::SeqCst);
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _guard = RpcCancellation(cancelled.clone());
        return tokio::task::spawn_blocking(move || rpc::run(args, cancelled))
            .await
            .map_err(|_| Error::Config("RPC worker stopped".into()))?;
    }
    let mut follow_up_prompts = Vec::new();
    let mut skip_initial_prompt = false;
    if args.command.is_none() {
        let mut arguments = std::mem::take(&mut args.prompt);
        let mut first_message = true;
        arguments.retain(|argument| {
            if argument.starts_with('@') {
                return true;
            }
            if std::mem::take(&mut first_message) {
                return true;
            }
            follow_up_prompts.push(argument.clone());
            false
        });
        let (mut prompt, images) = attachments::expand(
            &arguments,
            &args.workspace,
            args.settings.resize_model_images(),
            args.model_image_resize(),
        )?;
        args.initial_images = images;
        if !std::io::stdin().is_terminal() && !args.stdin_control {
            let input = read_piped_stdin().await?;
            let input = String::from_utf8_lossy(&input);
            let input = input
                .trim_matches(|c: char| (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}');
            if !input.is_empty() {
                prompt.insert_str(0, input);
            }
        }
        if interactive_terminal {
            if !prompt.is_empty()
                || !args.initial_images.is_empty()
                || !follow_up_prompts.is_empty()
            {
                if !prompt.is_empty() || !args.initial_images.is_empty() {
                    args.initial_prompt = Some(prompt);
                }
                args.command = Some(Command::Interactive);
            }
        } else {
            skip_initial_prompt = prompt.is_empty() && args.initial_images.is_empty();
            args.command = Some(Command::Run { prompt });
            args.mode.get_or_insert(OutputMode::Text);
        }
    }
    TEXT_OUTPUT.store(
        args.mode == Some(OutputMode::Text) || (args.print && args.mode != Some(OutputMode::Json)),
        Ordering::Relaxed,
    );
    let mut command = args.command.take().unwrap_or(Command::Interactive);
    if matches!(command, Command::Interactive) {
        return interactive::run(
            args,
            follow_up_prompts,
            openrouter_startup_checked,
            ready,
            resume_token,
        )
        .await;
    }
    if !matches!(&command, Command::Share)
        && let Some(parent) = args
            .session
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    if let Command::Import { path } = &command {
        sessions::import(path, &args.session)?;
        output(json!({"type":"imported","path":args.session}));
        return Ok(());
    }
    let mut session = if matches!(&command, Command::Share) {
        Session::open_for_share(&args.session)?
    } else {
        args.open_session()?
    };
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "a managed session must be opened by its host".into(),
        ));
    }
    if let Some(pending) = session.pending_before_agent_start_run() {
        if skip_initial_prompt {
            command = Command::Resume;
            skip_initial_prompt = false;
        } else if matches!(&command, Command::Run { .. } | Command::Extension { .. }) {
            return Err(Error::Session(
                "resume the pending run preflight before submitting a prompt".into(),
            ));
        }
        if matches!(&command, Command::Resume) && args.run_id.is_some_and(|id| id != pending) {
            return Err(Error::Session(
                "resume must use the pending run preflight's run ID".into(),
            ));
        }
    }
    if matches!(&command, Command::Run { .. }) && session.pending_extension_boundary_run().is_some()
    {
        return Err(Error::Session(
            "resume the pending extension boundary before submitting a prompt".into(),
        ));
    }
    let requested_workspace = args.workspace.clone();
    if let Some(cwd) = session.working_directory() {
        args.workspace = pi_rs_coding_agent::resolve_session_workspace(cwd)?;
    } else if !matches!(
        command,
        Command::Inspect
            | Command::Export { .. }
            | Command::CloneSession { .. }
            | Command::Fork { .. }
            | Command::Copy
            | Command::Share
    ) {
        session.set_working_directory(&args.workspace)?;
    }
    if args.workspace != requested_workspace {
        let decision = config::project_trust(
            &args.workspace,
            if args.no_trust {
                Some(false)
            } else if args.trust || args.project.is_some() {
                Some(true)
            } else {
                None
            },
        )?;
        args.trusted = decision.unwrap_or(false);
        args.trust_pending = decision.is_none();
        args.settings = config::Settings::load(&args.workspace, args.trusted)?;
        if !matches!(args.command, Some(Command::Serve)) || !args.worker_settings_stdin {
            for warning in args.settings.diagnostics() {
                eprintln!("{warning}");
            }
        }
    }
    if let Some(name) = &args.name {
        session.set_name(name)?;
    }
    if matches!(command, Command::Fork { .. }) {
        args.workspace = requested_workspace;
    }
    let fork_target = match &command {
        Command::Fork { record_id, .. } => *record_id,
        _ => session.head(),
    };
    match command {
        Command::Name { name } => {
            session.set_name(&name)?;
            output(json!({"type":"session_name","name":session.name()}));
            return Ok(());
        }
        Command::Label { record_id, label } => {
            session.set_label(record_id, label)?;
            output(json!({"type":"labels","labels":session.labels()}));
            return Ok(());
        }
        Command::Export { path } => {
            let path = if path.is_absolute() {
                path
            } else {
                args.workspace.join(path)
            };
            sessions::export(&session, &path)?;
            output(json!({"type":"exported","path":path}));
            return Ok(());
        }
        Command::CloneSession { destination } | Command::Fork { destination, .. } => {
            let target = fork_target;
            let destination = destination.unwrap_or_else(|| {
                interactive::session_path(&args.workspace, args.session_dir.as_deref())
            });
            sessions::fork(
                &session,
                &args.session,
                target,
                &destination,
                &args.workspace,
            )?;
            output(json!({"type":"forked","path":destination}));
            return Ok(());
        }
        Command::Copy => {
            sessions::copy_last(&session)?;
            output(json!({"type":"copied"}));
            return Ok(());
        }
        Command::Share => {
            let destination = sessions::ShareDestination::configured(&args.settings)?;
            let workspace = args.workspace.clone();
            let shared = if destination.is_radius() {
                let prepare = share_refresh::Broker::new();
                let snapshot = runtime::standalone_share_snapshot(&args, &session, &prepare).await;
                prepare.finish().await?;
                let snapshot = snapshot?;

                let upload = share_refresh::Broker::new();
                let shared = tokio::select! {
                    biased;
                    _ = args.command_cancel.cancelled() => Err(Error::Cancelled),
                    result = destination.share_with_broker(session, &workspace, Some(snapshot), Some(&upload)) => result,
                };
                upload.finish().await?;
                shared?
            } else {
                tokio::select! {
                    biased;
                    _ = args.command_cancel.cancelled() => Err(Error::Cancelled),
                    result = destination.share(session, &workspace, None) => result,
                }?
            };
            let mut event = serde_json::to_value(shared)?;
            event["type"] = json!("shared");
            output(event);
            return Ok(());
        }
        Command::ContextEdit {
            record_id,
            content,
            delete,
        } => {
            let replacement = match (content, delete) {
                (Some(content), false) => Some(pi_rs::ContextContent::Text(content)),
                (None, true) => None,
                _ => return Err(Error::Config("provide replacement text or --delete".into())),
            };
            session.edit_context(record_id, replacement)?;
            output(json!({"type":"context_edited","target":record_id}));
            return Ok(());
        }
        Command::Inspect => {
            for record in session.records() {
                output(if args.trace {
                    json!({"type": "record", "record": record})
                } else {
                    metadata(record)
                });
            }
            let operations: Vec<_> = session.operations().iter().map(|(inv, state)| {
                let status = match state {
                    OperationState::Planned => "planned",
                    OperationState::Started => "unconfirmed_dispatch",
                    OperationState::Finished(outcome) => outcome_status(outcome),
                };
                json!({"operation_id": inv.operation_id, "name": inv.call.name, "status": status})
            }).collect();
            output(json!({"type": "session", "head": session.head(), "operations": operations}));
            return Ok(());
        }
        Command::Checkout { record_id } => {
            session.checkout(record_id)?;
            output(json!({"type": "checkout", "head": session.head()}));
            return Ok(());
        }
        Command::Reconcile {
            operation_id,
            resolution,
            evidence,
        } => {
            if evidence.trim().is_empty() {
                return Err(Error::Config(
                    "reconciliation requires authoritative evidence".into(),
                ));
            }
            let outcome = match resolution {
                Resolution::Succeeded => Outcome::Succeeded(evidence),
                Resolution::Failed => Outcome::Failed(evidence),
            };
            session.reconcile(operation_id, outcome)?;
            output(json!({"type": "reconciled", "operation_id": operation_id}));
            return Ok(());
        }
        _ => {}
    }
    args.restore_session_model(&session)?;
    args.load_llama_chat_catalog(operation_models::LlamaCachePolicy::ReadWrite)
        .await;
    if !args.model.is_empty() {
        thinking::adjust(&mut args);
        args.record_automatic_model_selection(&mut session)?;
    }
    let json_session = args.mode == Some(OutputMode::Json)
        && matches!(
            command,
            Command::Run { .. } | Command::Resume | Command::Extension { .. }
        );
    if json_session {
        let mut header = rpc_entries::session_header(&session, &args.workspace);
        if let Some(parent) = session.parent_session() {
            header["parentSession"] = json!(parent);
        }
        output(header);
    }
    let mut runtime = runtime::configure(&args, false).await?;
    session.set_auto_compaction_control(runtime.auto_compaction.clone());
    session.set_retry_control(runtime.retry.clone());
    let result = async {
    runtime.session_lifecycle_owned(
            &args,
            &mut session,
            pi_rs::LifecycleEvent::SessionStart {
                reason: pi_rs::SessionStartReason::Startup,
                previous_session_file: None,
            },
            json_session,
        )
        .await?;
    let mut usage_entries = backend::JsonUsageEntries::new(&args);
    let mut observer = |event: Notification<'_>| {
        usage_entries.observe(&args, &event);
        observe(event, args.trace);
    };
    runtime
        .discover_resources_observed(
            &args, &mut session, pi_rs::ResourceDiscoveryReason::Startup, &mut observer,
        )
        .await?;
    if !matches!(command, Command::Run { .. } | Command::Resume) {
        run_pending_custom_trigger(&args, &runtime, &mut session, &mut observer).await?;
    }
        use pi_rs::ExtensionCommandSubmission as Submission;
        let mut extension_input = None;
        if let Command::Extension { extension_id, command: extension_command, arguments } = &command {
            if let Some(run_id) = args.run_id
                && cli_prompt_is_recorded(&session, run_id)
            {
                return Err(Error::DuplicateRun(run_id));
            }
            let agent = runtime.agent(&args, &session);
            let cancel = args.command_cancel.clone();
            let submission = match agent
                .conversation_command(
                    &mut session, extension_id, extension_command, arguments, false,
                    &cancel, &mut observer,
                )
                .await
                .map_err(pi_rs::CommandDispatchError::into_error)?
            {
                Some(submission) => submission,
                None => agent.extension_command_with_submission(
                    &mut session, extension_id, extension_command, arguments,
                    &mut observer,
                )?,
            };
            match submission {
                Submission::Handled => return Ok(()),
                Submission::TriggerCustomMessage => {}
                Submission::UserMessage(input) => extension_input = Some(input),
            }
            if !args.model_explicit && args.model_is_literal && !args.model.is_empty() {
                args.verify_saved_model_route().await?;
            }
            if args.model.is_empty() {
                args.verify_default_provider_route()?;
                let catalog = model_selection::catalog(&args, args.provider.clone(), args.allow_endpoint_probes(args.endpoint_for(&args.provider))).await?;
                args.model = model_selection::default_for_provider(&args.provider, &catalog.models).cloned().ok_or_else(|| Error::Config("no model is available for the selected provider; pass --model".into()))?;
                if let Some(catalog) = catalog.llama_chat {
                    args.llama_chat_catalog = Some(catalog);
                }
                args.bind_initial_model_endpoint();
                if !args.thinking_explicit { args.apply_model_thinking_defaults(); }
                thinking::adjust(&mut args);
                args.record_automatic_model_selection(&mut session)?;
                runtime.close().await?;
                runtime = runtime::configure(&args, false).await?;
                session.set_auto_compaction_control(runtime.auto_compaction.clone());
                session.set_retry_control(runtime.retry.clone());
                let mut observer = |event: Notification<'_>| {
                    usage_entries.observe(&args, &event);
                    observe(event, args.trace);
                };
                runtime.discover_resources_observed(
                    &args, &mut session, pi_rs::ResourceDiscoveryReason::Startup, &mut observer,
                ).await?;
                run_pending_custom_trigger(&args, &runtime, &mut session, &mut observer).await?;
            }
            command = Command::Resume;
        }
        let registry = &runtime.registry;
        let agent = runtime.agent(&args, &session);
        let mut observer = |event: Notification<'_>| {
            usage_entries.observe(&args, &event);
            observe(event, args.trace);
        };
    let cancel = CancellationToken::new();
    let signal = cancel.clone();
    install_ctrl_c(move || signal.cancel()).await;
    startup_ready(&mut ready);
    let (sender, mut receiver) = mpsc::channel(32);
    if args.stdin_control {
        read_controls(sender, cancel.clone());
    }
    let input = match command {
        Command::Review {
            child,
            from_record,
            resume,
            task,
        } => {
            let mut child = Session::open(child)?;
            child.set_auto_compaction_control(runtime.auto_compaction.clone());
            child.set_retry_control(runtime.retry.clone());
            let review = pi_rs_review::Review {
                task: &task,
                from_record,
                resume,
                timeout: Duration::from_secs(args.model_timeout_secs),
                output_budget: args.output_budget,
                allowed_tools: ["read_text", "lookup_order", "read", "grep", "find", "ls"]
                    .into_iter()
                    .filter(|name| registry.has_tool(name))
                    .map(str::to_owned)
                    .collect(),
            };
            let parent_id = session.session_id();
            let child_id = child.session_id();
            let mut child_observer = |event: Notification<'_>| {
                if let Notification::Committed(record) = event {
                    let mut event = if args.trace {
                        json!({"type":"record","record":record})
                    } else {
                        metadata(record)
                    };
                    event["review_parent_session"] = json!(parent_id);
                    event["review_child_session"] = json!(child_id);
                    output(event);
                }
            };
            let answer = review
                .run(
                    &agent,
                    &mut session,
                    &mut child,
                    &cancel,
                    &mut child_observer,
                )
                .await?;
            output(
                json!({"type":"review_answer","content":answer,"child_session":child_id,"parent_session":parent_id}),
            );
            return Ok(());
        }
        Command::Compact {
            summary: Some(summary),
            keep_turns,
            ..
        } => {
            let compacted = match keep_turns {
                Some(keep_turns) => agent.compact_with_host(
                    &mut session, Compaction { summary, keep_turns }, &cancel, &mut observer,
                ).await,
                None => agent.compact_configured_with_host(&mut session, summary, &cancel, &mut observer).await,
            };
            let triggered = run_pending_custom_trigger(&args, &runtime, &mut session, &mut observer).await;
            return compacted.and(triggered);
        }
        Command::Compact {
            summary: None, keep_turns, instructions,
        } => {
            let compacted = match keep_turns {
                Some(keep_turns) => agent.summarize_with_instructions::<pi_rs::AgentInput>(
                    &mut session, keep_turns, &cancel, &mut observer, None, instructions.as_deref(),
                ).await,
                None => agent.summarize_configured::<pi_rs::AgentInput>(
                    &mut session, &cancel, &mut observer, None, instructions.as_deref(),
                ).await,
            };
            let triggered = run_pending_custom_trigger(&args, &runtime, &mut session, &mut observer).await;
            return compacted.and(triggered);
        }
        Command::Run { prompt } => Some(prompt),
        Command::Resume => None,
        _ => unreachable!(),
    };
    let mut initial_images = args.initial_images.clone();
    let mut last_answer = None;
    let startup_trigger = if input.is_none() && args.run_id.is_some() {
        None
    } else {
        pending_cli_trigger(&args, &session)
    };
    let supersedes_resume = extension_input.is_none()
        && input.is_none()
        && startup_trigger.is_some_and(|id| session.tree_trigger_handoff_target(id).is_none());
    let (_startup_sender, mut startup_inputs) = mpsc::channel(1);
    let startup = startup_trigger.map(|id| (None, None, Some(id)));
    let prompts = std::iter::once(input).chain(follow_up_prompts.into_iter().map(Some))
        .enumerate()
        .filter(|(index, _)| !supersedes_resume || *index != 0)
        .map(|(index, prompt)| (Some(index), prompt, None));
    for (index, mut input, mut input_trigger) in startup.into_iter().chain(prompts) {
        let mut images = if index == Some(0) {
            std::mem::take(&mut initial_images)
        } else {
            Vec::new()
        };
        let mut stream = (args.mode == Some(OutputMode::Json)).then(|| {
            if pi_style_invocation && !args.trace {
                rpc_events::Stream::compact_json()
            } else {
                rpc_events::Stream::default()
            }
        });
        let mut truncated = false;
        let mut event_observer = |event: pi_rs::AgentEvent<'_>| {
            match event {
                pi_rs::AgentEvent::Notification(event) => {
                    usage_entries.observe(&args, &event);
                    if let Notification::Committed(record) = &event
                        && let Event::ModelFinished { metadata, .. } = &record.event
                    {
                        truncated = metadata.finish_reason.as_deref() == Some("length");
                    }
                    if let Some(stream) = &mut stream {
                        for event in stream.notify(&event, &args) { output(event); }
                    }
                    observe_with_stream(event, args.trace, stream.is_some());
                }
                event => {
                    let event = agent_stream_event_json(event);
                    if let Some(stream) = &mut stream {
                        let mut rpc_event = event.clone();
                        attach_redacted_reasoning(&mut rpc_event);
                        for output_event in stream.observe(&rpc_event, &args) { output(output_event); }
                    }
                    if args.trace || (stream.is_some() && matches!(event["type"].as_str(), Some("compaction_start" | "compaction_end"))) {
                        output(trace_agent_event_json(event));
                    }
                }
            }
        };
        let mut observer = |event: Notification<'_>| event_observer(pi_rs::AgentEvent::Notification(event));
        let mut command_input = if index == Some(0) { extension_input.take() } else { None };
        // As in upstream pi, a new prompt continues past an interrupted tool
        // call. A plain resume still asks for explicit reconciliation.
        if input.is_some() || command_input.is_some() {
            let closed = session.close_interrupted_tools()?;
            for record in &session.records()[session.records().len() - closed..] {
                observer(Notification::Committed(record));
            }
        }
        if let Some(prompt) = &mut input {
            if index == Some(0) && skip_initial_prompt {
                continue;
            }
            if index == Some(0)
                && let Some(run_id) = args.run_id
                && cli_prompt_is_recorded(&session, run_id)
            {
                return Err(Error::DuplicateRun(run_id));
            }
            let dispatched = if !images.is_empty() {
                None
            } else {
                match agent.try_conversation_command(&mut session, prompt, false, &cancel, &mut observer).await.map_err(pi_rs::CommandDispatchError::into_error)? {
                    Some(submission) => Some(submission),
                    None => agent.try_extension_command_with_submission(&mut session, prompt, false, &mut observer).map_err(pi_rs::CommandDispatchError::into_error)?,
                }
            };
            if let Some(submission) = dispatched {
                match submission {
                    Submission::Handled => continue,
                    Submission::TriggerCustomMessage => input = None,
                    Submission::UserMessage(event) => command_input = Some(event),
                }
            } else {
            if registry.has_input_hooks() {
                let event = pi_rs::InputEvent {
                    text: std::mem::take(prompt),
                    images,
                    source: pi_rs::InputSource::Interactive,
                    streaming_behavior: None,
                };
                let prepared = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(Error::Cancelled),
                    result = registry.prepare_input_in_session(event, &mut session, &mut observer) => result?,
                };
                if let Some(prepared) = prepared {
                    *prompt = prepared.text;
                    images = prepared.images;
                } else if let Some(run_id) = session.pending_custom_trigger() {
                    input_trigger = Some(run_id);
                    input = None;
                    images = Vec::new();
                } else {
                    continue;
                }
            }
            if let Some(prompt) = &mut input
                && let Some(expanded) = runtime.resources.expand(prompt)
            {
                *prompt = expanded;
            }
            }
        }
        let extension_input = command_input.is_some();
        if let Some(event) = command_input {
            if let Some(event) = agent.prepare_extension_user_input_in_session(&mut session, event, &cancel, &mut observer).await? {
                input = Some(event.text);
                images = event.images;
            } else if let Some(run_id) = session.pending_custom_trigger() {
                input_trigger = Some(run_id);
                input = None;
                images = Vec::new();
            } else {
                continue;
            }
        }
        let run_id = input_trigger
            .or_else(|| {
                if index == Some(0) {
                    args.run_id.or_else(|| {
                        input.is_none().then(|| {
                            session.pending_extension_boundary_run()
                                .or_else(|| session.pending_before_agent_start_run())
                        }).flatten()
                    })
                } else {
                    None
                }
            })
            .unwrap_or_else(Uuid::new_v4);
        if !images.is_empty()
            && cli_prompt_is_recorded(&session, run_id)
        {
            return Err(Error::DuplicateRun(run_id));
        }
        let image_record = if !extension_input && !images.is_empty() {
            agent
                .append_prompt_with_images(
                    &mut session,
                    input.take().unwrap_or_default(),
                    std::mem::take(&mut images),
                    run_id,
                    &cancel,
                    &mut observer,
                )
                .await?;
            session.records().last()
        } else {
            None
        };
        if args.mode == Some(OutputMode::Json) {
            output(json!({"type":"agent_start"}));
        }
        if let Some(record) = image_record {
            observer(Notification::Committed(record));
        }
        // Preliminary startup turns can run on another branch. Keep prompt
        // inputs buffered for the requested run while sharing cancellation.
        let run_inputs = if index.is_none() && !supersedes_resume {
            &mut startup_inputs
        } else {
            &mut receiver
        };
        let answer = with_cli_user_image_preparer(
            &args,
            Box::pin(agent.run_correlated_with_start_and_images(
                &mut session,
                run_id,
                input,
                images,
                run_inputs,
                &cancel,
                &mut |_| {},
                &mut event_observer,
            )),
        ).await;
        if let Some(stream) = &mut stream {
            let aborted = matches!(&answer, Err(Error::Cancelled));
            for event in stream.settle(aborted, answer.is_ok()) {
                output(event);
            }
            output(json!({"type":"agent_settled","aborted":stream.aborted()}));
        }
        let answer = answer?;
        if TEXT_OUTPUT.load(Ordering::Relaxed) {
            last_answer = Some((answer, truncated));
        } else if !pi_style_invocation || args.mode != Some(OutputMode::Json) {
            output(json!({"type":"answer","content":answer}));
        }
    }
    if let Some((answer, truncated)) = last_answer {
        output(json!({"type":"answer","content":answer}));
        *output_truncated = truncated;
    } else if skip_initial_prompt && TEXT_OUTPUT.load(Ordering::Relaxed) {
        let (messages, _) = rpc_messages::snapshot(&session);
        if let Some(message) = messages.last().filter(|message| message["role"] == "assistant") {
            let reason = message["stopReason"].as_str().unwrap_or_default();
            if matches!(reason, "error" | "aborted") {
                let detail = message["errorMessage"].as_str().filter(|text| !text.is_empty())
                    .map_or_else(|| format!("Request {reason}"), str::to_owned);
                return Err(Error::Model(detail));
            }
            if let Some(blocks) = message["content"].as_array() {
                for block in blocks.iter().filter(|block| block["type"] == "text") {
                    output(json!({"type":"answer","content":block["text"]}));
                }
            }
            *output_truncated = reason == "length";
        }
    }
    Ok(())
    }.await;
    finish_session_run(
        result,
        runtime.session_lifecycle_owned(
            &args,
            &mut session,
            pi_rs::LifecycleEvent::SessionShutdown {
                reason: pi_rs::SessionShutdownReason::Quit,
                target_session_file: None,
            },
            json_session,
        ),
        runtime.close(),
    )
    .await
}

async fn finish_session_run(
    result: Result<()>,
    lifecycle: impl std::future::Future<Output = Result<()>>,
    cleanup: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    let lifecycle = lifecycle.await;
    let cleanup = cleanup.await;
    result.and(lifecycle).and(cleanup)
}

fn trace_tool_progress(
    event: &pi_rs::LifecycleEvent,
    trace: bool,
    json_stream: bool,
) -> Option<Value> {
    if json_stream {
        return None;
    }
    if let Some(id) = pi_rs::tool_attempt_operation_id() {
        return Some(json!({"type":"internal_tool_attempt","operationId":id}));
    }
    trace.then(|| serde_json::to_value(event).expect("tool progress"))
}

fn observe(event: Notification<'_>, trace: bool) {
    observe_with_stream(event, trace, false);
}

fn agent_stream_event_json(event: pi_rs::AgentEvent<'_>) -> serde_json::Value {
    match event {
        pi_rs::AgentEvent::AutoCompaction { reason, update } => {
            rpc_events::auto_compaction_value(reason, update)
        }
        pi_rs::AgentEvent::TextStart { index } => json!({"type":"text_item_start","index":index}),
        pi_rs::AgentEvent::TextDelta { index, delta } => {
            json!({"type":"text_item_delta","index":index,"delta":delta})
        }
        pi_rs::AgentEvent::TextEnd { index, content } => {
            json!({"type":"text_item_end","index":index,"content":content})
        }
        pi_rs::AgentEvent::ReasoningStart { index } => {
            json!({"type":"reasoning_item_start","index":index})
        }
        pi_rs::AgentEvent::ReasoningDelta { index, delta } => {
            json!({"type":"reasoning_item_delta","index":index,"delta":delta})
        }
        pi_rs::AgentEvent::ReasoningEnd { index, content } => {
            json!({"type":"reasoning_item_end","index":index,"content":content})
        }
        pi_rs::AgentEvent::Notification(_) => unreachable!("expected an enriched agent event"),
    }
}

fn attach_redacted_reasoning(event: &mut serde_json::Value) {
    if event["type"] == "reasoning_item_start" && pi_rs::redacted_reasoning_start() {
        event["redacted"] = json!(true);
    }
}

// Trace is also the backend transport. rpc_events::Stream::observe must map
// text_delta.textIndex and reasoning_delta.reasoningIndex to indexed blocks.
fn trace_agent_event_json(mut event: serde_json::Value) -> serde_json::Value {
    match event["type"].as_str() {
        Some("text_item_delta") => {
            event["type"] = json!("text_delta");
            event["textIndex"] = event["index"].take();
            event.as_object_mut().expect("event object").remove("index");
        }
        Some("reasoning_item_delta") => {
            event["type"] = json!("reasoning_delta");
            event["reasoningIndex"] = event["index"].take();
            event.as_object_mut().expect("event object").remove("index");
        }
        _ => {}
    }
    event
}

fn observe_with_stream(event: Notification<'_>, trace: bool, json_stream: bool) {
    match event {
        Notification::Retry(event) if !json_stream => {
            output(serde_json::to_value(event).expect("retry event"))
        }
        Notification::SummaryRequest if trace => output(json!({"type":"summary_request_start"})),
        Notification::QueueUpdated {
            steering,
            follow_up,
        } if trace => {
            output(json!({"type":"queue_update","steering":steering,"followUp":follow_up}))
        }
        Notification::Committed(record) if trace => {
            if matches!(record.event, pi_rs::Event::ModelRequested { .. })
                && let Some(level) = pi_rs::observed_request_thinking()
            {
                output(json!({"type":"internal_request_thinking","level":level}));
            }
            output(json!({"type": "record", "record": record}))
        }
        Notification::Committed(record) => output(metadata(record)),
        Notification::Request(request) if trace => {
            output(json!({"type": "request", "request": request}))
        }
        Notification::Text(delta) if trace => output(json!({"type": "text_delta", "delta": delta})),
        Notification::Reasoning(delta) if trace => match pi_rs::reasoning_event_metadata() {
            Some(pi_rs::ReasoningEventMetadata::Start { index }) => {
                output(json!({"type":"reasoning_item_start","index":index}))
            }
            Some(pi_rs::ReasoningEventMetadata::Delta { index }) => {
                output(json!({"type":"reasoning_delta","reasoningIndex":index,"delta":delta}))
            }
            Some(pi_rs::ReasoningEventMetadata::End { index, content }) => {
                output(json!({"type":"reasoning_item_end","index":index,"content":content}))
            }
            None => output(json!({"type":"reasoning_delta","delta":delta})),
        },
        Notification::ToolProgress(event) => {
            if let Some(event) = trace_tool_progress(event, trace, json_stream) {
                output(event);
            }
        }
        Notification::ToolCallDelta(delta) if trace => {
            output(json!({"type":"tool_call_delta","toolCallDelta":delta}))
        }
        Notification::ExtensionLifecycleError {
            extension,
            event,
            message,
        } => {
            if TEXT_OUTPUT.load(Ordering::Relaxed) {
                eprintln!("Extension {extension} ({event}): {message}");
            } else {
                output(
                    json!({"type":"extension_error","extension":extension,"event":event,"message":message}),
                );
            }
        }
        _ => {}
    }
}

fn cli_prompt_is_recorded(session: &Session, run_id: Uuid) -> bool {
    session.records().iter().any(|record| {
        record.run_id == Some(run_id)
            || matches!(record.event, Event::UserWithImages { input_id: Some(id), .. } if id == run_id)
    })
}

fn pending_cli_trigger(args: &Cli, session: &Session) -> Option<Uuid> {
    if session.pending_extension_boundary_run().is_some()
        || session.pending_before_agent_start_run().is_some()
    {
        return None;
    }
    session
        .pending_custom_trigger()
        .filter(|id| args.run_id != Some(*id))
}

async fn with_cli_user_image_preparer<F: std::future::Future>(
    args: &Cli,
    operation: F,
) -> F::Output {
    let image_profile = args.model_image_resize();
    let auto_resize = args.settings.resize_model_images();
    pi_rs::with_user_image_preparer(
        move |mut text, mut images, _| async move {
            backend::resize_extension_images(&mut text, &mut images, image_profile, auto_resize)
                .await?;
            Ok((text, images))
        },
        operation,
    )
    .await
}

async fn run_pending_custom_trigger(
    args: &Cli,
    runtime: &runtime::Runtime,
    session: &mut Session,
    observer: &mut pi_rs::Observer<'_>,
) -> Result<()> {
    let Some(run_id) = pending_cli_trigger(args, session) else {
        return Ok(());
    };
    let agent = runtime.agent(args, session);
    let (_sender, mut inputs) = mpsc::channel::<pi_rs::AgentInput>(32);
    let answer = with_cli_user_image_preparer(
        args,
        Box::pin(agent.run_correlated(
            session,
            run_id,
            None,
            &mut inputs,
            &CancellationToken::new(),
            observer,
        )),
    )
    .await?;
    output(json!({"type":"answer", "content":answer}));
    Ok(())
}

fn read_controls(sender: mpsc::Sender<QueuedInput>, cancel: CancellationToken) {
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            match serde_json::from_str(&line) {
                Ok(Control::Cancel) => {
                    cancel.cancel();
                    return;
                }
                Ok(control @ (Control::Followup { .. } | Control::Steer { .. })) => {
                    let (kind, content, id) = match control {
                        Control::Followup { content, id } => (InputKind::FollowUp, content, id),
                        Control::Steer { content, id } => (InputKind::Steer, content, id),
                        Control::Cancel => unreachable!(),
                    };
                    let input = QueuedInput {
                        id: id.unwrap_or_else(Uuid::new_v4),
                        kind,
                        content,
                    };
                    if sender.try_send(input).is_err() {
                        output(
                            json!({"type": "input_rejected", "reason": "follow-up queue unavailable"}),
                        );
                    }
                }
                Err(_) => {
                    output(json!({"type": "input_rejected", "reason": "invalid control message"}))
                }
            }
        }
    });
}

fn output(event: Value) {
    // The journal remains authoritative if the output consumer closes the pipe.
    if TEXT_OUTPUT.load(Ordering::Relaxed) {
        if let Some(answer) = event.get("content").and_then(Value::as_str) {
            let _ = writeln!(std::io::stdout().lock(), "{answer}");
        }
    } else {
        let _ = writeln!(std::io::stdout().lock(), "{event}");
    }
}

fn metadata(record: &pi_rs::Record) -> Value {
    let mut value = match &record.event {
        Event::RequestCallbackStarted { id, purpose } => {
            json!({"event":"request_callback_started","invocation_id":id,"purpose":purpose})
        }
        Event::RequestCallbackAbandoned { id } => {
            json!({"event":"request_callback_abandoned","invocation_id":id})
        }
        Event::TurnEndCallbacksCompleted { assistant_record } => {
            json!({"event":"turn_end_callbacks_completed","assistant_record":assistant_record})
        }
        Event::TurnEndBoundaryApplied { assistant_record } => {
            json!({"event":"turn_end_boundary_applied","assistant_record":assistant_record})
        }
        Event::InputQueueCleared { ids } => json!({"event":"input_queue_cleared","ids":ids}),
        Event::QueueModeSelected { kind, mode } => {
            json!({"event":"queue_mode_selected","kind":kind,"mode":mode})
        }
        Event::BashExecution { execution } => {
            json!({"event":"bash_execution","exitCode":execution.exit_code,"cancelled":execution.cancelled,"truncated":execution.truncated})
        }
        Event::CustomMessageQueued { input } | Event::TreeMessageQueued { input } => {
            json!({"event":"custom_message_queued","id":input.id,"delivery":input.delivery})
        }
        Event::TreeTriggerHandoff { run_id, return_to } => {
            json!({"event":"tree_trigger_handoff","run_id":run_id,"return_to":return_to})
        }
        Event::CustomEntry { entry } => {
            json!({"event":"custom_entry","customType":entry.custom_type})
        }
        Event::CustomMessage { message } | Event::CustomMessageDelivered { message, .. } => {
            json!({"event":"custom_message","customType":message.custom_type,"display":message.display})
        }
        Event::Created { session_id } => json!({"event": "created", "session_id": session_id}),
        Event::ParentSession { .. } => json!({"event":"parent_session"}),
        Event::SessionInfo { name, cwd } => json!({"event":"session_info","name":name,"cwd":cwd}),
        Event::ModelSelected {
            model,
            thinking,
            provider,
        } => {
            let mut value = json!({"event":"model_selected","model":model,"thinking":thinking});
            if let Some(provider) = provider {
                value["provider"] = json!(provider);
            }
            value
        }
        Event::BranchModelSelected {
            target,
            provider,
            model,
        } => {
            json!({"event":"branch_model_selected", "target":target, "provider":provider, "model":model, "thinking":null})
        }
        Event::ContextEdited { target, .. } => json!({"event":"context_edited","target":target}),
        Event::Label { target, label } => json!({"event":"label","target":target,"label":label}),
        Event::HostBound { .. } => json!({"event": "host_bound"}),
        Event::HostRunBound { run_id, .. } => {
            json!({"event": "host_run_bound", "bound_run_id": run_id})
        }
        Event::Checkout { target } => json!({"event": "checkout", "target": target}),
        Event::Run { state, .. } => json!({"event": "run", "state": state}),
        Event::UserWithImages {
            input_id, images, ..
        } => json!({"event":"user","input_id":input_id,"images":images.len()}),
        Event::User { input_id, .. } => json!({"event": "user", "input_id": input_id}),
        Event::InputQueuedWithImages { input } => {
            json!({"event":"input_queued","input_id":input.input.id,"kind":input.input.kind,"images":input.images.len()})
        }
        Event::InputQueued { input } => {
            json!({"event": "input_queued", "input_id": input.id, "kind": input.kind})
        }
        Event::ModelRequested {
            model,
            messages,
            tools,
            max_output_tokens,
            request_id,
            context_head,
            context_sha256,
            ..
        } => {
            json!({"event": "model_requested", "request_id": request_id, "context_head": context_head, "context_sha256": context_sha256, "model": model, "messages": messages, "tools": tools, "max_output_tokens": max_output_tokens})
        }
        Event::ModelFinished {
            request_id,
            metadata,
            usage,
            failure,
            ..
        } => {
            let mut metadata = metadata.clone();
            metadata.reasoning = None;
            json!({"event": "model_finished", "request_id": request_id, "metadata": metadata, "usage": usage, "failure": failure})
        }
        Event::UsageRecorded { record } => json!({"event":"usage_recorded","record":record}),
        Event::CacheWarm {
            metadata,
            usage,
            note,
        } => {
            let mut value = json!({"event":"cache_warm","metadata":metadata,"usage":usage});
            if let Some(note) = note {
                value["note"] = json!(note);
            }
            value
        }
        Event::TurnFinished { assistant_record } => {
            json!({"event": "turn_finished", "assistant_record": assistant_record})
        }
        Event::Assistant {
            invocations, usage, ..
        } => {
            let tools: Vec<_> = invocations
                .iter()
                .map(|inv| json!({"operation_id": inv.operation_id, "name": inv.call.name}))
                .collect();
            json!({"event": "assistant", "tools": tools, "usage": usage})
        }
        Event::ToolPlanned {
            invocation,
            parent_operation,
        } => {
            json!({"event":"tool_planned","operation_id":invocation.operation_id,"name":invocation.call.name,"parent_operation":parent_operation})
        }
        Event::ToolStarted { operation_id, .. } => {
            json!({"event": "tool_started", "operation_id": operation_id})
        }
        Event::ToolFinished {
            operation_id,
            outcome,
            ..
        } => {
            json!({"event": "tool_finished", "operation_id": operation_id, "status": outcome_status(outcome)})
        }
        Event::ToolReconciled {
            operation_id,
            outcome,
        } => {
            json!({"event": "tool_reconciled", "operation_id": operation_id, "status": outcome_status(outcome)})
        }
        Event::Compacted {
            retain_from, usage, ..
        } => {
            json!({"event": "compacted", "retain_from": retain_from, "usage": usage})
        }
        Event::CompactionSummaryMessage { tokens_before, .. } => {
            json!({"event":"compaction_summary_message", "tokens_before":tokens_before})
        }
        Event::BranchSummary {
            from,
            target,
            usage,
            ..
        } => {
            json!({"event":"branch_summary", "from":from, "target":target, "usage":usage})
        }
        Event::UserImages { images } => json!({"event":"user_images","images":images.len()}),
        Event::ImportedUnattributedToolResult {
            call_id, tool_name, ..
        } => {
            json!({"event":"imported_unattributed_tool_result","call_id":call_id,"tool_name":tool_name})
        }
        Event::SourceEntry { format, .. } => json!({"event":"source_entry","format":format}),
        Event::SystemCheckpoint {
            sections,
            tools_added,
            tools_removed,
            ..
        } => {
            json!({"event":"system_checkpoint","sections":sections.len(),"tools_added":tools_added.len(),"tools_removed":tools_removed.len()})
        }
        Event::ExtensionStates { states } => {
            let versions: Vec<_> = states
                .iter()
                .map(|(id, state)| json!({"id": id, "version": state.version}))
                .collect();
            json!({"event": "extension_states", "versions": versions})
        }
    };
    value["type"] = json!("record");
    value["id"] = json!(record.id);
    value["parent"] = json!(record.parent);
    value["run_id"] = json!(record.run_id);
    value
}

fn outcome_status(outcome: &Outcome) -> &'static str {
    match outcome {
        Outcome::Succeeded(_) | Outcome::SucceededWithDetails { .. } => "succeeded",
        Outcome::Failed(_) => "failed",
        Outcome::TextResult { is_error, .. }
        | Outcome::TextResultWithStructuredContent { is_error, .. } => {
            if *is_error {
                "failed"
            } else {
                "succeeded"
            }
        }
        Outcome::Skipped(_) => "skipped",
        Outcome::Unknown(_) => "unknown",
        Outcome::Pending { .. } => "pending",
        Outcome::Truncated { .. } => "truncated",
        Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. } => {
            if data["isError"] == true {
                "failed"
            } else {
                "succeeded"
            }
        }
    }
}

#[cfg(test)]
mod cli_timeout_tests {
    use super::*;

    #[tokio::test]
    async fn startup_entry_failure_still_runs_shutdown_and_cleanup() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        struct FailingStore(pi_rs::MemoryStore);
        impl pi_rs::SessionStore for FailingStore {
            fn load(&mut self) -> Result<Vec<pi_rs::Record>> {
                self.0.load()
            }
            fn append(&mut self, record: &pi_rs::Record) -> Result<()> {
                if matches!(record.event, pi_rs::Event::CustomEntry { .. }) {
                    return Err(Error::Session("startup write failed".into()));
                }
                self.0.append(record)
            }
        }
        struct Hook(Arc<AtomicBool>, Arc<AtomicBool>);
        #[async_trait::async_trait]
        impl pi_rs::Extension for Hook {
            fn id(&self) -> &str {
                "lifecycle-fixture"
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
                match event {
                    pi_rs::LifecycleEvent::SessionStart { .. } => {
                        host.append_entry(pi_rs::CustomEntry {
                            custom_type: "failure".into(),
                            data: None,
                        })
                        .await
                    }
                    pi_rs::LifecycleEvent::SessionShutdown { .. } => {
                        self.0.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                    _ => Ok(()),
                }
            }
            async fn shutdown(&self) -> pi_rs::ExtensionResult<()> {
                self.1.store(true, Ordering::SeqCst);
                Err("cleanup failed".into())
            }
        }
        let shutdown_seen = Arc::new(AtomicBool::new(false));
        let cleanup_seen = Arc::new(AtomicBool::new(false));
        let mut registry = pi_rs::Registry::default();
        registry
            .register(Arc::new(Hook(shutdown_seen.clone(), cleanup_seen.clone())))
            .unwrap();
        let mut session =
            pi_rs::Session::with_store(FailingStore(pi_rs::MemoryStore::default())).unwrap();
        let start = pi_rs::notify_extension_lifecycle_in_session(
            &registry,
            &mut session,
            pi_rs::LifecycleEvent::SessionStart {
                reason: pi_rs::SessionStartReason::Startup,
                previous_session_file: None,
            },
            Duration::from_secs(2),
            &mut |_| {},
        )
        .await;
        let shutdown = async {
            pi_rs::notify_extension_lifecycle_in_session(
                &registry,
                &mut session,
                pi_rs::LifecycleEvent::SessionShutdown {
                    reason: pi_rs::SessionShutdownReason::Quit,
                    target_session_file: None,
                },
                Duration::from_secs(2),
                &mut |_| {},
            )
            .await?;
            Err(Error::Session("shutdown failed".into()))
        };
        let result = finish_session_run(start, shutdown, registry.shutdown()).await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("startup write failed")
        );
        assert!(shutdown_seen.load(Ordering::SeqCst));
        assert!(cleanup_seen.load(Ordering::SeqCst));
    }

    #[test]
    fn run_limits_are_unlimited_unless_set() {
        let args = Cli::try_parse_from(["pi"]).unwrap();
        assert_eq!(args.max_requests, usize::MAX);
        assert_eq!(args.output_budget, u32::MAX);

        let args =
            Cli::try_parse_from(["pi", "--max-requests", "3", "--output-budget", "64"]).unwrap();
        assert_eq!((args.max_requests, args.output_budget), (3, 64));
    }

    #[test]
    fn session_names_reject_empty_input_and_trim_surrounding_whitespace() {
        for name in ["", " ", "\t\r\n", "\u{3000}"] {
            assert!(Cli::try_parse_from(["pi", "--name", name]).is_err());
            assert!(Cli::try_parse_from(["pi", "name", name]).is_err());
        }
        let args = Cli::try_parse_from(["pi", "--name", "  設計メモ  "]).unwrap();
        assert_eq!(args.name.as_deref(), Some("設計メモ"));
        let args = Cli::try_parse_from(["pi", "name", "  notes  "]).unwrap();
        assert!(matches!(args.command, Some(Command::Name {name}) if name == "notes"));
    }

    #[test]
    fn local_tools_have_an_optional_explicit_deadline() {
        let args = Cli::try_parse_from(["pi"]).unwrap();
        assert!(args.tool_timeout_secs.is_none());
        assert!(args.tool_timeout() > Duration::from_secs(30));
        let args = Cli::try_parse_from(["pi", "--tool-timeout-secs", "1"]).unwrap();
        assert_eq!(args.tool_timeout(), Duration::from_secs(1));
        assert!(Cli::try_parse_from(["pi", "--tool-timeout-secs", "2147484"]).is_err());
    }
}
