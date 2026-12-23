use std::collections::BTreeSet;
use std::{
    io::{self, Write},
    path::PathBuf,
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
    runtime::{Config, Options, Scheduler, Status},
    worker_activity::WorkerKind,
};
use pi_rs_workbench::model_factory::{ModelClientFactory, NativeModelApi};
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
        required_unless_present = "conversation",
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
    async fn stream(&self, mut request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        request.model = self.provider_model(&request.model)?.to_owned();
        self.client.stream(request).await
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
        let selected: Vec<&str> = selected.into_iter().collect();
        pi_rs_durable::coding_tools::local_selected(&workspace, &selected)?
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
    let options = Options {
        model: model.clone(),
        tools,
        restart_limit: 3,
        // Restored foreground subagents also need multiple turns; coding tools need more.
        max_turns: if model.has_coding_tools { 32 } else { 4 },
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut scheduler = match (args.conversation, adapter) {
        (Some(id), adapter) => Scheduler::open_paused_validating_conversation(
            &args.db,
            options,
            adapter,
            id,
            |state| {
                model
                    .provider_model(&state.config.model)
                    .map(|_| ())
                    .map_err(|error| pi_rs_durable::runtime::Error::Invalid(error.to_string()))
            },
        )?,
        (None, Some(adapter)) => {
            Scheduler::open_paused_with_provider_adapter(&args.db, options, adapter)?
        }
        (None, None) => Scheduler::open_paused(&args.db, options)?,
    };

    let id = match args.conversation {
        Some(id) => id,
        None => {
            let provider_model = args
                .model
                .as_deref()
                .filter(|name| !name.trim().is_empty())
                .ok_or("a model is required")?;
            scheduler.create_conversation(Config {
                model: format!("{provider_model}{}", model.suffix),
                system_prompt: String::new(),
                max_output_tokens: 4096,
            })?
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
