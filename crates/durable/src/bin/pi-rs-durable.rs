use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::process::ExitCode;
use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    sync::{Arc, PoisonError, RwLock},
    time::{Duration, SystemTime},
};

use clap::{Parser, ValueEnum};
use pi_rs_coding_agent::mcp::{McpExtension, ServerConfig};
use pi_rs_coding_agent::model_bridge::{BridgeModel, Info, Request};
use pi_rs_coding_agent::model_factory::{ModelClientFactory, NativeModelApi};
use pi_rs_coding_agent::{
    coding::create_local_bash_operations, prompt_resources::ContextReadGrants,
};
use pi_rs_core::{
    Extension, HostAuthBuilder, HostCredential, HostCredentialKind, Model, ModelRequest,
    ModelStream, ToolSpec,
};
use pi_rs_durable::{
    anthropic_messages::AnthropicAdapter,
    coding_tools::DEFAULT_TOOLS,
    model::ProviderAdapter,
    openai_responses::OpenAiResponsesAdapter,
    progress,
    recovery::{ReplayPolicy, UncertainPolicy},
    runtime::{Config, Conversation, Options, RegisteredTool, Scheduler, Status},
    worker_activity::WorkerKind,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod text_rpc;

/// How many conversations --resume lists.
const RESUME_CHOICES: usize = 20;

/// The API an `--endpoint` speaks. A saved conversation keeps the one it started with.
#[derive(Clone, Copy, ValueEnum)]
enum Provider {
    Openai,
    Anthropic,
}

impl Provider {
    fn name(self) -> &'static str {
        match self {
            Self::Openai => "openai",
            Self::Anthropic => "anthropic",
        }
    }

    fn key_variable(self) -> &'static str {
        match self {
            Self::Openai => "OPENAI_API_KEY",
            Self::Anthropic => "ANTHROPIC_API_KEY",
        }
    }

    fn api(self) -> &'static str {
        match self {
            Self::Openai => "openai-responses",
            Self::Anthropic => "anthropic-messages",
        }
    }

    fn native_api(self) -> NativeModelApi {
        match self {
            Self::Openai => NativeModelApi::OpenAiResponses,
            Self::Anthropic => NativeModelApi::AnthropicMessages,
        }
    }
}

#[derive(Parser)]
#[command(about = "Run an experimental durable text conversation")]
struct Args {
    /// SQLite database for durable conversations. Without it, each conversation
    /// is saved under the agent directory for the current directory, and
    /// read, write, edit and bash are enabled there.
    #[arg(long)]
    db: Option<PathBuf>,
    /// A `pi` provider, as in `pi --provider`. With --endpoint: openai (default)
    /// or anthropic.
    #[arg(long)]
    provider: Option<String>,
    /// Call this exact Responses or Messages URL instead of using `pi`'s
    /// providers. The API key comes from OPENAI_API_KEY or ANTHROPIC_API_KEY,
    /// according to --provider. Pass it again when resuming.
    #[arg(long)]
    endpoint: Option<String>,
    /// Continue the conversation used last in this directory, or start one.
    #[arg(long = "continue", short = 'c', conflicts_with_all = ["db", "conversation", "session_id", "resume"])]
    continue_latest: bool,
    /// Choose a saved conversation of this directory to resume.
    #[arg(long, short = 'r', conflicts_with_all = ["db", "conversation", "session_id"])]
    resume: bool,
    /// Print the ID chosen by --resume and exit, for the terminal interface.
    #[arg(long, hide = true, requires = "resume")]
    print_selected_conversation: bool,
    /// Model, as in `pi --model`. Defaults to the one in your settings, or the
    /// saved one on resume. Without --endpoint, naming another switches a saved
    /// conversation to it.
    #[arg(long)]
    model: Option<String>,
    /// Thinking level, as in `pi --thinking`. Defaults to your settings.
    #[arg(long, conflicts_with = "endpoint")]
    thinking: Option<String>,
    /// The `pi` executable that resolves models and credentials.
    #[arg(long, hide = true)]
    model_host: Option<PathBuf>,
    /// Enable local read, write, edit and bash in this workspace. Use the same directory on resume.
    #[arg(long, value_name = "WORKSPACE")]
    coding_tools: Option<PathBuf>,
    /// Do not connect the MCP servers configured for `pi`.
    #[arg(long)]
    no_mcp: bool,
    /// Start without coding tools when --db is not given.
    #[arg(long, conflicts_with = "coding_tools")]
    no_tools: bool,
    /// Comma-separated coding tools to enable, replacing the default
    /// read,write,edit,bash. Use the same selection on resume.
    #[arg(
        long,
        short = 't',
        value_name = "TOOLS",
        value_delimiter = ',',
        value_parser = pi_rs_durable::coding_tools::TOOLS,
        conflicts_with = "no_tools"
    )]
    tools: Vec<String>,
    /// Conversation ID printed when the conversation was created.
    #[arg(long)]
    conversation: Option<Uuid>,
    /// Use this exact session ID, creating the conversation if it is missing.
    #[arg(long, conflicts_with = "conversation")]
    session_id: Option<String>,
    /// System prompt, as text or a file path.
    #[arg(long)]
    system_prompt: Option<String>,
    /// Text or a file to append to the system prompt; repeat for more.
    #[arg(long)]
    append_system_prompt: Vec<String>,
    /// Do not read AGENTS.md or CLAUDE.md.
    #[arg(long)]
    no_context_files: bool,
    /// Output token limit per model request (default: the model's, or 4096
    /// with --endpoint).
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_output_tokens: Option<u32>,
    /// Stop a run after this many model turns (default: no limit).
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_turns: Option<u32>,
    /// Reuse this ID when retrying the same submission.
    #[arg(long)]
    request_id: Option<String>,
    /// Emit newline-delimited conversation, progress and result objects.
    #[arg(long, conflicts_with = "rpc")]
    json: bool,
    /// Accept RPC commands over stdin and return session events on stdout.
    #[arg(long, conflicts_with_all = ["prompt", "request_id"])]
    rpc: bool,
    /// Enable foreground subagents using the conversation's model.
    #[arg(long)]
    foreground_subagent: bool,
    /// Allow this coding tool in foreground children; repeat for each tool.
    #[arg(long, value_parser = pi_rs_durable::coding_tools::TOOLS)]
    foreground_child_tool: Vec<String>,
    /// Run bash commands as `PROGRAM -c COMMAND` instead of the local shell.
    #[arg(long, value_name = "PROGRAM")]
    bash_executor: Option<PathBuf>,
    /// Allow the validated foreground RPC host to resume explicitly deferred inputs.
    #[cfg(feature = "experimental-compaction-deferred")]
    #[arg(long, requires = "rpc")]
    resume_deferred_compaction_inputs: bool,
    /// The message. `@file` includes a file, and `/name` runs a prompt
    /// template or `/skill:name` a skill, as in `pi`.
    #[arg(required_unless_present_any = ["rpc", "print_selected_conversation"])]
    prompt: Vec<String>,
}

/// Where model requests go.
#[derive(Clone)]
enum Route {
    Endpoint {
        provider: Provider,
        endpoint: String,
        key: String,
    },
    /// Through `pi`, which owns providers, settings and credentials.
    Pi { provider: String },
}

impl Route {
    fn name(&self) -> &str {
        match self {
            Self::Endpoint { provider, .. } => provider.name(),
            Self::Pi { provider } => provider,
        }
    }

    fn api(&self) -> &'static str {
        match self {
            Self::Endpoint { provider, .. } => provider.api(),
            Self::Pi { .. } => "pi",
        }
    }
}

#[cfg(test)]
const TEST_ROUTE: Route = Route::Endpoint {
    provider: Provider::Openai,
    endpoint: String::new(),
    key: String::new(),
};

/// The selected route, client and saved-model suffix. --rpc can replace them
/// while the conversation is idle.
#[derive(Clone)]
struct Target {
    route: Route,
    client: Arc<dyn Model>,
    suffix: String,
    /// The same `pi` as `client`, for prompts and resources.
    pi: Option<Arc<BridgeModel>>,
}

struct RoutedModel {
    target: RwLock<Target>,
    /// Present on `pi`'s routes.
    host: Option<Host>,
    has_image_adapter: bool,
    has_coding_tools: bool,
    #[cfg(feature = "experimental-compaction-deferred")]
    resume_deferred_compaction_inputs: bool,
}

/// How to reach `pi`, and what stays in the saved model when it changes.
struct Host {
    program: PathBuf,
    thinking: Vec<OsString>,
    tool_suffix: String,
}

impl Host {
    /// Resolve a model as `pi --provider --model` would.
    async fn resolve(
        &self,
        provider: Option<&str>,
        model: Option<&str>,
    ) -> pi_rs_core::Result<(Info, Target)> {
        let mut arguments = self.thinking.clone();
        if let Some(provider) = provider {
            arguments.extend(["--provider".into(), provider.into()]);
        }
        if let Some(model) = model {
            arguments.extend(["--model".into(), model.into()]);
        }
        let info = BridgeModel::new(self.program.clone(), arguments)
            .info()
            .await?;
        // Ask for exactly what was resolved from here on.
        let mut resolved = self.thinking.clone();
        resolved.extend([
            "--provider".into(),
            info.provider.clone().into(),
            "--model".into(),
            info.model.clone().into(),
        ]);
        let client = Arc::new(
            BridgeModel::new(self.program.clone(), resolved)
                .with_context_window(info.context_window),
        );
        let target = Target {
            route: Route::Pi {
                provider: info.provider.clone(),
            },
            pi: Some(client.clone()),
            client,
            suffix: format!("|pi:{}{}", info.provider, self.tool_suffix),
        };
        Ok((info, target))
    }
}

impl RoutedModel {
    fn target(&self) -> Target {
        self.target
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Use another model from the next request on. Returns what to save in the
    /// conversation, which the caller does before calling [`Self::select`].
    async fn switched(
        &self,
        provider: Option<&str>,
        model: &str,
    ) -> pi_rs_core::Result<(String, Target)> {
        let host = self.host.as_ref().ok_or_else(|| {
            pi_rs_core::Error::Config("an --endpoint conversation keeps its model".into())
        })?;
        let (info, target) = host.resolve(provider, Some(model)).await?;
        Ok((format!("{}{}", info.model, target.suffix), target))
    }

    fn select(&self, target: Target) {
        *self.target.write().unwrap_or_else(PoisonError::into_inner) = target;
    }

    fn provider_model<'a>(&self, configured: &'a str) -> pi_rs_core::Result<&'a str> {
        configured
            .strip_suffix(&self.target().suffix)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                pi_rs_core::Error::Config(
                    "durable conversation uses a different provider route or coding tools workspace".into(),
                )
            })
    }
}

#[async_trait::async_trait]
impl Model for RoutedModel {
    async fn context_window(&self, model: &str) -> Option<u32> {
        self.target()
            .client
            .context_window(self.provider_model(model).ok()?)
            .await
    }

    async fn stream(&self, mut request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        request.model = self.provider_model(&request.model)?.to_owned();
        self.target().client.stream(request).await
    }

    async fn stream_in_session(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        mut request: ModelRequest,
    ) -> pi_rs_core::Result<ModelStream> {
        request.model = self.provider_model(&request.model)?.to_owned();
        // An --endpoint route keeps sending requests as it always has.
        let target = self.target();
        match target.route {
            Route::Endpoint { .. } => target.client.stream(request).await,
            Route::Pi { .. } => {
                target
                    .client
                    .stream_in_session(request_id, session_id, request)
                    .await
            }
        }
    }
}

/// Exit status when running the same command again can finish the work.
const RETRY: u8 = 75;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match app().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:?}");
            ExitCode::from(exit_status(error.as_ref()))
        }
    }
}

/// An interrupted run, or a database another process holds or keeps busy, is
/// retryable. A settled failure or a rejected setup repeats on the next run.
fn exit_status(error: &(dyn std::error::Error + 'static)) -> u8 {
    use pi_rs_durable::runtime::Error;
    let retry = match error.downcast_ref::<Error>() {
        Some(Error::Owner(_) | Error::Storage(_) | Error::Interrupted | Error::WaitCancelled) => {
            true
        }
        _ => error.to_string() == "interrupted",
    };
    if retry { RETRY } else { 1 }
}

async fn app() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = Args::parse();
    let session = args.session_id.as_deref().map(session_uuid).transpose()?;
    // With no database named, behave like `pi`: one file per conversation for
    // this directory, with coding tools in it.
    let cwd = std::env::current_dir()?;
    let directory = conversation_directory(&pi_rs_coding_agent::agent_dir(), &cwd);
    if args.resume {
        let id = choose_conversation(&directory).await?;
        if args.print_selected_conversation {
            println!("{id}");
            return Ok(());
        }
        args.conversation = Some(id);
    } else if args.continue_latest {
        args.conversation = latest_conversation(&directory).await?;
    }
    let (db, new_id) = match &args.db {
        Some(db) => (db.clone(), session),
        None => {
            let id = args.conversation.or(session).unwrap_or_else(Uuid::new_v4);
            let db = conversation_database(&directory, id);
            if args.conversation.is_some() && !db.is_file() {
                return Err("no saved conversation with this ID for this directory".into());
            }
            create_private_directory(&directory)?;
            (db, Some(id))
        }
    };
    let saved_config = match args.conversation.or(new_id) {
        Some(id) if db.is_file() => saved_conversation(&db, id)
            .await?
            .map(|state| state.config.model),
        _ => None,
    };
    // A saved conversation without coding tools resumes without them.
    if args.db.is_none()
        && !args.no_tools
        && args.coding_tools.is_none()
        && saved_config
            .as_deref()
            .is_none_or(|model| model.contains("|coding-tools-v1:"))
    {
        args.coding_tools = Some(cwd.clone());
    }
    if args.coding_tools.is_none() {
        for (given, option) in [
            (!args.tools.is_empty(), "--tools"),
            (
                !args.foreground_child_tool.is_empty(),
                "--foreground-child-tool",
            ),
            (args.bash_executor.is_some(), "--bash-executor"),
        ] {
            if given {
                return Err(format!("{option} needs --coding-tools").into());
            }
        }
    }
    // --continue and --resume order conversations by when they were last used.
    // Reading a database changes its time, so this has a file of its own.
    if args.db.is_none() {
        std::fs::write(db.with_extension("used"), [])?;
    }
    let requested = args.model.clone().filter(|name| !name.trim().is_empty());
    let mut default_output_tokens = 4096;
    let mut host = None;
    // The model this run asks for, when that is not simply the saved one.
    let (target, requested): (Option<Target>, Option<String>) = match args.endpoint.clone() {
        Some(endpoint) => {
            let provider = match args.provider.as_deref() {
                None => Provider::Openai,
                Some(name) => Provider::from_str(name, true)
                    .map_err(|_| "--endpoint needs --provider openai or anthropic")?,
            };
            let key = std::env::var(provider.key_variable())
                .map_err(|_| format!("set {}", provider.key_variable()))?;
            let mut credentials = HostAuthBuilder::new();
            credentials.register(
                provider.name(),
                &endpoint,
                HostCredential::new(HostCredentialKind::ApiKey, key.clone())?,
            )?;
            let client = ModelClientFactory::new(credentials.build()).client(
                provider.native_api(),
                provider.name(),
                &endpoint,
            )?;
            // Persist only a route fingerprint in the model identifier.
            // Recovery checks it on every request before forwarding the
            // original model name.
            let suffix = format!(
                "|{}:{:x}",
                provider.api(),
                Sha256::digest(endpoint.as_bytes())
            );
            let target = Target {
                route: Route::Endpoint {
                    provider,
                    endpoint,
                    key,
                },
                client,
                suffix,
                pi: None,
            };
            (Some(target), requested)
        }
        None => {
            let program = match &args.model_host {
                Some(program) => program.clone(),
                None => default_model_host()?,
            };
            let saved = saved_config.as_deref().and_then(pi_route);
            if saved_config.is_some() && saved.is_none() {
                return Err(
                    "this conversation was created with --endpoint; pass the same one".into(),
                );
            }
            // A saved conversation keeps its provider and model unless
            // this run names others.
            let reuse = saved.filter(|(_, provider)| {
                requested.is_none()
                    && args
                        .provider
                        .as_deref()
                        .is_none_or(|name| name == *provider)
            });
            let provider = reuse
                .map(|(_, provider)| provider)
                .or(args.provider.as_deref());
            let model = reuse.map(|(model, _)| model).or(requested.as_deref());
            let mut thinking: Vec<OsString> = Vec::new();
            if let Some(level) = &args.thinking {
                thinking.extend(["--thinking".into(), level.into()]);
            }
            let resolver = Host {
                program,
                thinking,
                tool_suffix: String::new(),
            };
            let (info, resolved) = resolver.resolve(provider, model).await?;
            default_output_tokens = info.max_output_tokens;
            let requested = reuse.is_none().then(|| info.model.clone());
            host = Some(resolver);
            (Some(resolved), requested)
        }
    };
    let Target {
        route,
        client,
        mut suffix,
        pi,
    } = target.expect("every branch selects a target");
    // The part of the saved model that does not depend on the provider.
    let provider_suffix = suffix.len();
    let tools = if let Some(workspace) = &args.coding_tools {
        let workspace = workspace.canonicalize()?;
        if !workspace.is_dir() {
            return Err("coding tools workspace must be a directory".into());
        }
        // Include the execution profile in the saved route so recovery never
        // silently changes the working directory or enables tools.
        suffix.push_str(&format!(
            "|coding-tools-v1:{:x}",
            Sha256::digest(workspace.as_os_str().as_encoded_bytes())
        ));
        let defaults: BTreeSet<&str> = DEFAULT_TOOLS.into();
        let selected: BTreeSet<&str> = if args.tools.is_empty() {
            defaults.clone()
        } else {
            args.tools.iter().map(String::as_str).collect()
        };
        if let Some(name) = args
            .foreground_child_tool
            .iter()
            .find(|name| !selected.contains(name.as_str()))
        {
            return Err(format!("foreground child tool {name} is not enabled by --tools").into());
        }
        // The default selection keeps the route saved by earlier versions.
        if selected != defaults {
            suffix.push_str(&format!(
                "|tools-v1:{:x}",
                Sha256::digest(serde_json::to_vec(&selected)?)
            ));
        }
        let bash = match &args.bash_executor {
            Some(program) => {
                if !selected.contains("bash") {
                    return Err("--bash-executor needs the bash tool".into());
                }
                let program = program
                    .canonicalize()
                    .map_err(|error| format!("bash executor {}: {error}", program.display()))?;
                // Recovery must never move commands to another executor.
                suffix.push_str(&format!(
                    "|bash-executor-v1:{:x}",
                    Sha256::digest(program.as_os_str().as_encoded_bytes())
                ));
                let program = program.to_str().ok_or("bash executor path is not UTF-8")?;
                Some(create_local_bash_operations(Some(program)))
            }
            None => None,
        };
        let selected: Vec<&str> = selected.into_iter().collect();
        pi_rs_durable::coding_tools::local_selected_with_bash(&workspace, &selected, bash)?
    } else {
        Vec::new()
    };
    if !args.foreground_child_tool.is_empty() {
        suffix.push_str(&format!(
            "|foreground-child-tools-v1:{:x}",
            Sha256::digest(serde_json::to_vec(&args.foreground_child_tool)?)
        ));
    }
    let adapter: Option<Arc<dyn ProviderAdapter>> = match &route {
        Route::Endpoint {
            provider: Provider::Openai,
            endpoint,
            key,
        } => OpenAiResponsesAdapter::new(endpoint, key.clone())
            .ok()
            .map(|adapter| Arc::new(adapter.with_model_route_suffix(suffix.clone())) as _),
        Route::Endpoint {
            provider: Provider::Anthropic,
            endpoint,
            key,
        } => AnthropicAdapter::new(endpoint, key.clone())
            .ok()
            .map(|adapter| Arc::new(adapter.with_model_route_suffix(suffix.clone())) as _),
        Route::Pi { .. } => None,
    };
    if let Some(host) = &mut host {
        host.tool_suffix = suffix[provider_suffix..].to_owned();
    }
    let tool_suffix = suffix[provider_suffix..].to_owned();
    let model = Arc::new(RoutedModel {
        target: RwLock::new(Target {
            route,
            client,
            suffix,
            pi: pi.clone(),
        }),
        host,
        has_image_adapter: adapter.is_some(),
        has_coding_tools: !tools.is_empty(),
        #[cfg(feature = "experimental-compaction-deferred")]
        resume_deferred_compaction_inputs: args.resume_deferred_compaction_inputs,
    });
    // Instructions are read at creation, and again for a saved conversation
    // only when this run passes its own prompt.
    let base = match &args.coding_tools {
        Some(workspace) => workspace.canonicalize()?,
        None => std::env::current_dir()?,
    };
    // Without a database this is `pi` itself, with its MCP servers.
    let mut tools = tools;
    let mcp = match &pi {
        Some(pi) if args.db.is_none() && !args.no_mcp && !args.no_tools => {
            connect_mcp(pi, &std::env::current_dir()?).await
        }
        _ => Vec::new(),
    };
    add_mcp_tools(&mut tools, &mcp);
    let specs: Vec<ToolSpec> = tools
        .iter()
        .map(|registered| registered.tool.spec())
        .collect();
    let options = Options {
        model: model.clone(),
        tools,
        restart_limit: 3,
        max_turns: args.max_turns.unwrap_or(u32::MAX),
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let check = |state: &Conversation| {
        // Another of `pi`'s providers may take over, but not another endpoint
        // or workspace.
        let switchable = requested.is_some()
            && model.host.is_some()
            && pi_route(&state.config.model).is_some_and(|(name, provider)| {
                state.config.model[name.len() + "|pi:".len() + provider.len()..] == tool_suffix
            });
        if switchable {
            return Ok(());
        }
        model
            .provider_model(&state.config.model)
            .map(|_| ())
            .map_err(|error| pi_rs_durable::runtime::Error::Invalid(error.to_string()))
    };
    let mut scheduler = match (args.conversation, new_id, adapter) {
        (Some(id), _, adapter) => {
            Scheduler::open_paused_validating_conversation(&db, options, adapter, id, check)?
        }
        (None, Some(id), adapter) => {
            Scheduler::open_paused_validating_session(&db, options, adapter, id, check)?
        }
        (None, None, Some(adapter)) => {
            Scheduler::open_paused_with_provider_adapter(&db, options, adapter)?
        }
        (None, None, None) => Scheduler::open_paused(&db, options)?,
    };

    let saved = match (args.conversation, new_id) {
        (Some(id), _) => Some(id),
        (None, Some(id)) if scheduler.has_conversation(id)? => Some(id),
        _ => None,
    };
    let id = match saved {
        Some(id) => {
            if let Some(name) = &requested {
                let saved = format!("{name}{}", model.target().suffix);
                if model.host.is_none() && saved != scheduler.conversation(id)?.config.model {
                    return Err("a saved conversation keeps its model".into());
                }
                if !scheduler.set_model(id, saved)? {
                    return Err("a run is unfinished; resume it before changing the model".into());
                }
            }
            let prompt = if args.system_prompt.is_some() || !args.append_system_prompt.is_empty() {
                Some(system_prompt(&args, &base, &specs, pi.as_deref()).await?)
            } else {
                None
            };
            if !scheduler.set_instructions(id, prompt, args.max_output_tokens)? {
                eprintln!("Warning: a run is unfinished; keeping its saved instructions");
            }
            id
        }
        None => {
            let config = Config {
                model: format!(
                    "{}{}",
                    requested.as_deref().ok_or("a model is required")?,
                    model.target().suffix
                ),
                system_prompt: system_prompt(&args, &base, &specs, pi.as_deref()).await?,
                max_output_tokens: args.max_output_tokens.unwrap_or(default_output_tokens),
            };
            match new_id {
                Some(id) => scheduler.create_conversation_with_id(id, config)?,
                None => scheduler.create_conversation(config)?,
            }
        }
    };
    let state = scheduler.conversation(id)?;
    model.provider_model(&state.config.model)?;
    let foreground = pi_rs_durable::foreground_subagent::extension_name(id);
    let already_selected = state.extensions.contains(&foreground);
    let driver =
        if args.foreground_subagent || already_selected || !args.foreground_child_tool.is_empty() {
            let driver = scheduler.start_foreground_subagent(
                id,
                state.config,
                Some(args.foreground_child_tool.clone()),
            )?;
            if !already_selected {
                let mut extensions = state.extensions;
                extensions.push(foreground);
                scheduler.select_extensions(id, extensions)?;
            }
            Some(driver)
        } else {
            None
        };

    let result = run(&mut scheduler, id, &model, args).await;
    let shutdown = scheduler.shutdown().await;
    let driver_shutdown = match driver {
        Some(driver) => tokio::task::spawn_blocking(move || driver.shutdown()).await?,
        None => Ok(()),
    };
    for server in mcp {
        server.close().await;
    }
    result?;
    shutdown?;
    driver_shutdown?;
    Ok(())
}

/// Where conversations for `cwd` are saved, named like `pi`'s session folders.
fn conversation_directory(agent_dir: &Path, cwd: &Path) -> PathBuf {
    let name = cwd
        .to_string_lossy()
        .trim_start_matches(['/', '\\'])
        .replace(['/', '\\', ':'], "-");
    agent_dir.join("durable").join(format!("--{name}--"))
}

fn create_private_directory(directory: &Path) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(directory)
}

/// The `pi` installed beside this executable.
fn default_model_host() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let executable = std::env::current_exe()?;
    ["pi-rs", "pi"]
        .into_iter()
        .map(|name| executable.with_file_name(format!("{name}{}", std::env::consts::EXE_SUFFIX)))
        .find(|path| path.is_file())
        .ok_or_else(|| "install pi beside pi-rs-durable, or pass --endpoint".into())
}

/// The model and provider of a conversation saved without --endpoint.
fn pi_route(saved: &str) -> Option<(&str, &str)> {
    let (model, rest) = saved.split_once("|pi:")?;
    Some((model, rest.split('|').next()?))
}

/// The saved conversation `id`, read before anything recovers it.
async fn saved_conversation(
    db: &Path,
    id: Uuid,
) -> Result<Option<Conversation>, Box<dyn std::error::Error>> {
    let options = Options {
        model: Arc::new(BridgeModel::new(PathBuf::new(), Vec::new())),
        tools: Vec::new(),
        restart_limit: 1,
        max_turns: 1,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let mut saved = None;
    let opened = Scheduler::open_paused_validating_session(db, options, None, id, |state| {
        saved = Some(state.clone());
        // Stop here: the real open follows once the model route is known.
        Err(pi_rs_durable::runtime::Error::Invalid("read only".into()))
    });
    match opened {
        Ok(scheduler) => {
            scheduler.shutdown().await?;
            Ok(None)
        }
        Err(_) if saved.is_some() => Ok(saved),
        Err(error) => Err(error.into()),
    }
}

fn conversation_database(directory: &Path, id: Uuid) -> PathBuf {
    directory.join(format!("{id}.sqlite"))
}

/// The conversations saved in `directory`, last used first.
fn saved_ids(directory: &Path) -> io::Result<Vec<(Uuid, SystemTime)>> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut saved = Vec::new();
    for entry in entries {
        let path = entry?.path();
        let Some(id) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".sqlite"))
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        let used = path
            .with_extension("used")
            .metadata()
            .or_else(|_| path.metadata())
            .and_then(|data| data.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH);
        saved.push((id, used));
    }
    saved.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(saved)
}

async fn latest_conversation(directory: &Path) -> Result<Option<Uuid>, Box<dyn std::error::Error>> {
    for (id, _) in saved_ids(directory)? {
        if saved_conversation(&conversation_database(directory, id), id)
            .await?
            .is_some()
        {
            return Ok(Some(id));
        }
    }
    Ok(None)
}

/// One line of the --resume list: the session name, or else the first prompt.
fn summary(state: &Conversation) -> String {
    let title = state
        .session_name()
        .map(str::to_owned)
        .or_else(|| {
            state
                .submissions
                .iter()
                .find(|input| !input.content.trim().is_empty())
                .map(|input| input.content.clone())
        })
        .unwrap_or_default();
    let title: String = title
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .filter(|character| !character.is_control())
        .take(60)
        .collect();
    let model = state.config.model.split('|').next().unwrap_or_default();
    format!("{model}  {title}")
}

fn age(used: SystemTime) -> String {
    let seconds = used.elapsed().map_or(0, |elapsed| elapsed.as_secs());
    match seconds {
        0..60 => "just now".into(),
        60..3600 => format!("{}m ago", seconds / 60),
        3600..86400 => format!("{}h ago", seconds / 3600),
        _ => format!("{}d ago", seconds / 86400),
    }
}

/// Ask on the terminal which saved conversation to resume.
async fn choose_conversation(directory: &Path) -> Result<Uuid, Box<dyn std::error::Error>> {
    if !io::stdin().is_terminal() {
        return Err("--resume needs a terminal; use --continue or --conversation ID".into());
    }
    let mut choices = Vec::new();
    for (id, used) in saved_ids(directory)? {
        if choices.len() == RESUME_CHOICES {
            break;
        }
        // One that another process has open cannot be resumed now.
        let database = conversation_database(directory, id);
        if let Ok(Some(state)) = saved_conversation(&database, id).await {
            eprintln!(
                "{:>2}) {:>9}  {}",
                choices.len() + 1,
                age(used),
                summary(&state)
            );
            choices.push(id);
        }
    }
    if choices.is_empty() {
        return Err("no saved conversation to resume in this directory".into());
    }
    eprint!("Resume which conversation? [1] ");
    let mut answer = String::new();
    io::stdin().read_line(&mut answer)?;
    let number = match answer.trim() {
        "" => 1,
        text => text.parse::<usize>().unwrap_or(0),
    };
    number
        .checked_sub(1)
        .and_then(|index| choices.get(index))
        .copied()
        .ok_or_else(|| "no conversation chosen".into())
}

/// A UUID is used as is; other IDs that upstream pi accepts map to a fixed one.
fn session_uuid(id: &str) -> Result<Uuid, String> {
    let edge = |c: Option<char>| c.is_some_and(|c| c.is_ascii_alphanumeric());
    if !edge(id.chars().next())
        || !edge(id.chars().last())
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
    {
        return Err("Session id must be non-empty, contain only alphanumeric characters, '-', '_', and '.', and start and end with an alphanumeric character".into());
    }
    Ok(Uuid::parse_str(id).unwrap_or_else(|_| {
        let digest = Sha256::digest(format!("pi-rs-durable/session/{id}").as_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        uuid::Builder::from_random_bytes(bytes).into_uuid()
    }))
}

/// Connect every enabled server `pi` is configured with. A server that fails
/// is left out with a warning, as in `pi`.
async fn connect_mcp(pi: &BridgeModel, workspace: &Path) -> Vec<McpExtension> {
    let servers = match pi
        .prepare(&Request::McpServers, &[])
        .await
        .map(|text| serde_json::from_str::<BTreeMap<String, serde_json::Value>>(&text))
    {
        Ok(Ok(servers)) => servers,
        Ok(Err(error)) => {
            eprintln!("Warning: could not read the MCP servers: {error}");
            return Vec::new();
        }
        Err(error) => {
            eprintln!("Warning: could not read the MCP servers: {error}");
            return Vec::new();
        }
    };
    let connections = servers.into_iter().map(|(name, value)| async move {
        let config: ServerConfig = match serde_json::from_value(value) {
            Ok(config) => config,
            Err(error) => {
                eprintln!("Warning: MCP server {name}: {error}");
                return None;
            }
        };
        if config.enabled == Some(false)
            || matches!(config.exposure.as_deref(), Some("hidden" | "off"))
        {
            return None;
        }
        match McpExtension::connect(&name, &config, workspace).await {
            Ok(server) => Some(server),
            Err(error) => {
                eprintln!("Warning: MCP server {name}: {error}");
                None
            }
        }
    });
    futures_util::future::join_all(connections)
        .await
        .into_iter()
        .flatten()
        .collect()
}

/// A server's effects are unknown, so an interrupted call is never repeated.
fn add_mcp_tools(tools: &mut Vec<RegisteredTool>, servers: &[McpExtension]) {
    let mut names: BTreeSet<String> = tools.iter().map(|tool| tool.tool.spec().name).collect();
    for server in servers {
        for tool in Extension::tools(server) {
            if tool.is_model_declarable() && names.insert(tool.spec().name) {
                tools.push(RegisteredTool {
                    tool,
                    replay: ReplayPolicy::Unsafe,
                });
            }
        }
    }
}

/// Without a database this is `pi` itself, so `pi` composes the prompt, with
/// its tool list, context files and skills.
async fn system_prompt(
    args: &Args,
    base: &Path,
    tools: &[ToolSpec],
    pi: Option<&BridgeModel>,
) -> Result<String, Box<dyn std::error::Error>> {
    let Some(pi) = pi.filter(|_| args.db.is_none()) else {
        return instructions(args, base);
    };
    let mut flags: Vec<OsString> = vec!["--workspace".into(), base.into()];
    if let Some(prompt) = &args.system_prompt {
        flags.extend(["--system-prompt".into(), prompt.into()]);
    }
    for prompt in &args.append_system_prompt {
        flags.extend(["--append-system-prompt".into(), prompt.into()]);
    }
    if args.no_context_files {
        flags.push("--no-context-files".into());
    }
    let request = Request::Prompt {
        tools: tools.to_vec(),
    };
    Ok(pi.prepare(&request, &flags).await?)
}

/// What to submit for the command line: `pi` reads `@file` parts and expands
/// skill and template commands. An --endpoint run submits the text as it is.
async fn message(
    parts: &[String],
    pi: Option<&BridgeModel>,
) -> Result<String, Box<dyn std::error::Error>> {
    match pi {
        Some(pi) if parts.iter().any(|part| part.starts_with(['@', '/'])) => {
            let request = Request::Input {
                parts: parts.to_vec(),
            };
            Ok(pi.prepare(&request, &[]).await?)
        }
        _ => Ok(parts.join(" ")),
    }
}

/// `--system-prompt`, then `--append-system-prompt`, then the context files of
/// the agent directory and of `base` and its parents.
fn instructions(args: &Args, base: &Path) -> Result<String, Box<dyn std::error::Error>> {
    let text = |input: &String| -> std::io::Result<String> {
        if Path::new(input).is_file() {
            std::fs::read_to_string(input)
        } else {
            Ok(input.clone())
        }
    };
    let mut parts = Vec::new();
    for input in args.system_prompt.iter().chain(&args.append_system_prompt) {
        parts.push(text(input)?);
    }
    if !args.no_context_files {
        let mut directories = vec![pi_rs_coding_agent::agent_dir()];
        let mut ancestors: Vec<_> = base.ancestors().map(Path::to_path_buf).collect();
        ancestors.reverse();
        directories.extend(ancestors);
        parts.push(ContextReadGrants { directories }.load()?.render());
    }
    parts.retain(|part| !part.is_empty());
    Ok(parts.join("\n\n"))
}

async fn run(
    scheduler: &mut Scheduler,
    id: Uuid,
    model: &RoutedModel,
    args: Args,
) -> Result<(), Box<dyn std::error::Error>> {
    let Args {
        request_id,
        prompt,
        json: json_output,
        rpc,
        ..
    } = args;
    if rpc {
        return text_rpc::run(scheduler, id, model).await;
    }
    if prompt.is_empty() {
        return Err("a prompt is required".into());
    }
    let prompt = message(&prompt, model.target().pi.as_deref()).await?;
    if json_output {
        emit(&json!({"type": "conversation", "id": id}))?;
    } else {
        eprintln!("Conversation {id}");
    }

    let mut tool_events = json_output
        .then(|| text_rpc::JsonToolEvents::new(scheduler, id))
        .transpose()?;
    let submission = scheduler.submit(id, request_id, prompt)?;
    if json_output {
        let interrupt = tokio::signal::ctrl_c();
        tokio::pin!(interrupt);
        let mut poll = tokio::time::interval(Duration::from_millis(50));
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_text = String::new();
        while scheduler
            .worker_activity()
            .snapshot()
            .iter()
            .any(|worker| worker.kind == WorkerKind::Conversation && worker.id == id)
        {
            tokio::select! {
                result = &mut interrupt => {
                    result?;
                    return Err("interrupted".into());
                }
                _ = poll.tick() => {
                    if let Some(events) = &mut tool_events {
                        events.publish(scheduler)?;
                    }
                    let view = scheduler.view_status(id)?;
                    if view.state.model_request_id(submission).is_some()
                        && let Some(progress::State::Running(partial)) = view.live
                        && partial.text != last_text
                    {
                        last_text = partial.text;
                        emit(&json!({"type": "progress", "text": last_text}))?;
                    }
                }
            }
        }
        scheduler.wait(id).await?;
        if let Some(events) = &mut tool_events {
            events.publish(scheduler)?;
        }
    } else {
        tokio::select! {
            result = scheduler.wait(id) => result?,
            result = tokio::signal::ctrl_c() => {
                result?;
                return Err("interrupted".into());
            }
        }
    }
    let state = scheduler.conversation(id)?;
    match &state
        .submissions
        .iter()
        .find(|entry| entry.id == submission)
        .ok_or("submission is missing")?
        .status
    {
        Status::Done { answer } if json_output => {
            emit(&json!({"type": "result", "submission": submission, "text": answer}))?
        }
        Status::Done { answer } => writeln!(io::stdout().lock(), "{answer}")?,
        Status::Unanswered { reason } => return Err(reason.clone().into()),
        _ => return Err("submission has no settled result".into()),
    }
    Ok(())
}

fn emit(object: &impl serde::Serialize) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, object)?;
    writeln!(stdout)?;
    stdout.flush()
}
