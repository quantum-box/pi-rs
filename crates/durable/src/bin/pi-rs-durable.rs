use std::collections::BTreeSet;
use std::process::ExitCode;
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use clap::{Parser, ValueEnum};
use pi_rs_core::{
    HostAuthBuilder, HostCredential, HostCredentialKind, Model, ModelRequest, ModelStream,
};
use pi_rs_durable::{
    anthropic_messages::AnthropicAdapter,
    coding_tools::DEFAULT_TOOLS,
    model::ProviderAdapter,
    openai_responses::OpenAiResponsesAdapter,
    progress,
    recovery::UncertainPolicy,
    runtime::{Config, Conversation, Options, Scheduler, Status},
    worker_activity::WorkerKind,
};
use pi_rs_workbench::model_factory::{ModelClientFactory, NativeModelApi};
use pi_rs_workbench::{coding::create_local_bash_operations, prompt_resources::ContextReadGrants};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod text_rpc;

/// The API the endpoint speaks. A saved conversation keeps the one it started with.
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
    /// SQLite database for durable conversations.
    #[arg(long)]
    db: PathBuf,
    /// Model API. Pass the same value again when resuming.
    #[arg(long, value_enum, default_value = "openai")]
    provider: Provider,
    /// Exact Responses or Messages endpoint. The API key comes from
    /// OPENAI_API_KEY or ANTHROPIC_API_KEY, according to --provider.
    #[arg(long)]
    endpoint: String,
    #[arg(
        long,
        required_unless_present_any = ["conversation", "session_id"],
        conflicts_with = "conversation"
    )]
    model: Option<String>,
    /// Enable local read, write, edit and bash in this workspace. Use the same directory on resume.
    #[arg(long, value_name = "WORKSPACE")]
    coding_tools: Option<PathBuf>,
    /// Comma-separated coding tools to enable, replacing the default
    /// read,write,edit,bash. Use the same selection on resume.
    #[arg(
        long,
        short = 't',
        value_name = "TOOLS",
        value_delimiter = ',',
        value_parser = pi_rs_durable::coding_tools::TOOLS,
        requires = "coding_tools"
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
    /// Output token limit per model request (default 4096).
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
    #[arg(long, value_parser = pi_rs_durable::coding_tools::TOOLS, requires = "coding_tools")]
    foreground_child_tool: Vec<String>,
    /// Run bash commands as `PROGRAM -c COMMAND` instead of the local shell.
    #[arg(long, value_name = "PROGRAM", requires = "coding_tools")]
    bash_executor: Option<PathBuf>,
    /// Allow the validated foreground RPC host to resume explicitly deferred inputs.
    #[cfg(feature = "experimental-compaction-deferred")]
    #[arg(long, requires = "rpc")]
    resume_deferred_compaction_inputs: bool,
    #[arg(required_unless_present = "rpc")]
    prompt: Option<String>,
}

struct RoutedModel {
    provider: Provider,
    client: Arc<dyn Model>,
    suffix: String,
    has_image_adapter: bool,
    has_coding_tools: bool,
    #[cfg(feature = "experimental-compaction-deferred")]
    resume_deferred_compaction_inputs: bool,
}

impl RoutedModel {
    fn provider_model<'a>(&self, configured: &'a str) -> pi_rs_core::Result<&'a str> {
        configured
            .strip_suffix(&self.suffix)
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
        self.client
            .context_window(self.provider_model(model).ok()?)
            .await
    }

    async fn stream(&self, mut request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        request.model = self.provider_model(&request.model)?.to_owned();
        self.client.stream(request).await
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
    let args = Args::parse();
    let provider = args.provider;
    let key = std::env::var(provider.key_variable())
        .map_err(|_| format!("set {}", provider.key_variable()))?;
    let mut credentials = HostAuthBuilder::new();
    credentials.register(
        provider.name(),
        &args.endpoint,
        HostCredential::new(HostCredentialKind::ApiKey, key.clone())?,
    )?;
    let client = ModelClientFactory::new(credentials.build()).client(
        provider.native_api(),
        provider.name(),
        &args.endpoint,
    )?;
    // Persist only a route fingerprint in the model identifier. Recovery checks
    // it on every request before forwarding the original model name.
    let mut suffix = format!(
        "|{}:{:x}",
        provider.api(),
        Sha256::digest(args.endpoint.as_bytes())
    );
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
    let adapter: Option<Arc<dyn ProviderAdapter>> = match provider {
        Provider::Openai => OpenAiResponsesAdapter::new(&args.endpoint, key)
            .ok()
            .map(|adapter| Arc::new(adapter.with_model_route_suffix(suffix.clone())) as _),
        Provider::Anthropic => AnthropicAdapter::new(&args.endpoint, key)
            .ok()
            .map(|adapter| Arc::new(adapter.with_model_route_suffix(suffix.clone())) as _),
    };
    let model = Arc::new(RoutedModel {
        provider,
        client,
        suffix,
        has_image_adapter: adapter.is_some(),
        has_coding_tools: !tools.is_empty(),
        #[cfg(feature = "experimental-compaction-deferred")]
        resume_deferred_compaction_inputs: args.resume_deferred_compaction_inputs,
    });
    let session = args.session_id.as_deref().map(session_uuid).transpose()?;
    // Instructions are read at creation, and again for a saved conversation
    // only when this run passes its own prompt.
    let base = match &args.coding_tools {
        Some(workspace) => workspace.canonicalize()?,
        None => std::env::current_dir()?,
    };
    let options = Options {
        model: model.clone(),
        tools,
        restart_limit: 3,
        max_turns: args.max_turns.unwrap_or(u32::MAX),
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let check = |state: &Conversation| {
        model
            .provider_model(&state.config.model)
            .map(|_| ())
            .map_err(|error| pi_rs_durable::runtime::Error::Invalid(error.to_string()))
    };
    let mut scheduler = match (args.conversation, session, adapter) {
        (Some(id), _, adapter) => {
            Scheduler::open_paused_validating_conversation(&args.db, options, adapter, id, check)?
        }
        (None, Some(id), adapter) => {
            Scheduler::open_paused_validating_session(&args.db, options, adapter, id, check)?
        }
        (None, None, Some(adapter)) => {
            Scheduler::open_paused_with_provider_adapter(&args.db, options, adapter)?
        }
        (None, None, None) => Scheduler::open_paused(&args.db, options)?,
    };

    let requested = args.model.as_deref().filter(|name| !name.trim().is_empty());
    let saved = match (args.conversation, session) {
        (Some(id), _) => Some(id),
        (None, Some(id)) if scheduler.has_conversation(id)? => Some(id),
        _ => None,
    };
    let id = match saved {
        Some(id) => {
            let config = scheduler.conversation(id)?.config;
            if requested.is_some_and(|name| format!("{name}{}", model.suffix) != config.model) {
                return Err("a saved conversation keeps its model".into());
            }
            let prompt = (args.system_prompt.is_some() || !args.append_system_prompt.is_empty())
                .then(|| instructions(&args, &base))
                .transpose()?;
            if !scheduler.set_instructions(id, prompt, args.max_output_tokens)? {
                eprintln!("Warning: a run is unfinished; keeping its saved instructions");
            }
            id
        }
        None => {
            let config = Config {
                model: format!(
                    "{}{}",
                    requested.ok_or("a model is required")?,
                    model.suffix
                ),
                system_prompt: instructions(&args, &base)?,
                max_output_tokens: args.max_output_tokens.unwrap_or(4096),
            };
            match session {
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
    result?;
    shutdown?;
    driver_shutdown?;
    Ok(())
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
        let mut directories = vec![pi_rs_workbench::agent_dir()];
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
    let prompt = prompt.ok_or("a prompt is required")?;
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
