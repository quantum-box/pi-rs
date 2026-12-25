//! Shared subprocess transport for terminal and RPC frontends.
use super::Cli;
use pi_rs::{
    Error, InputKind, QueuedMessage, Result, Session, SessionShutdownReason, SessionStartReason,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) const REFRESH_BARRIER_ENV: &str = "PI_RS_WORKER_REFRESH_BARRIER";
pub(super) const LIVE_CONTROLS_ENV: &str = "PI_RS_WORKER_LIVE_CONTROLS";
pub(super) const SESSION_TRANSITION_ENV: &str = "PI_RS_WORKER_SESSION_TRANSITION";
pub(super) const SELECTION_PROVENANCE_ENV: &str = "PI_RS_WORKER_SELECTION_PROVENANCE";
pub(super) const MODEL_PROFILE_REVISION_ENV: &str = "PI_RS_WORKER_MODEL_PROFILE_REVISION";
const MAX_SETTINGS_BOOTSTRAP: usize = 16 * 1024 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct WorkerSessionTransition {
    pub(super) reason: SessionStartReason,
    pub(super) previous_session_file: Option<std::path::PathBuf>,
    pub(super) expected_session_id: Option<Uuid>,
}

// Send the already normalized account catalog with the settings. The cache
// on disk can change between selecting a model and launching a worker.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct SettingsBootstrap {
    #[serde(flatten)]
    pub(super) settings: super::config::Settings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) openrouter_catalog: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "super::project_trust::Registrations::is_empty"
    )]
    pub(super) trust_registrations: super::project_trust::Registrations,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) project_workspace: Option<super::project_trust::WorkspaceIdentity>,
}

pub(super) fn read_settings_bootstrap() -> Result<SettingsBootstrap> {
    read_settings_frame(&mut std::io::stdin().lock())
}

fn read_settings_frame(input: &mut impl std::io::Read) -> Result<SettingsBootstrap> {
    let mut length = [0_u8; 8];
    input.read_exact(&mut length)?;
    let length = usize::try_from(u64::from_be_bytes(length))
        .map_err(|_| Error::Config("invalid worker settings length".into()))?;
    if length > MAX_SETTINGS_BOOTSTRAP {
        return Err(Error::Config(
            "worker settings snapshot is too large".into(),
        ));
    }
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::Config("invalid worker settings snapshot".into()))
}

pub(super) static TERMINAL_INTERRUPTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
pub(super) static RPC_INTERRUPTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
pub(super) static TERMINAL_SIGNAL_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
fn terminal_signal_enabled() -> bool {
    TERMINAL_SIGNAL_ENABLED.load(std::sync::atomic::Ordering::SeqCst)
}

static IN_FLIGHT_REFRESH: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(super) struct RefreshBarrier {
    _process: std::sync::MutexGuard<'static, ()>,
    _worker: Option<std::fs::File>,
}

/// The auth lock must be released before the worker barrier: once the barrier
/// becomes available, a supervisor may immediately kill the worker.
pub(super) struct RefreshAuthGuard {
    auth: super::auth_lock::Guard,
    _barrier: RefreshBarrier,
}

impl std::ops::Deref for RefreshAuthGuard {
    type Target = super::auth_lock::Guard;

    fn deref(&self) -> &Self::Target {
        &self.auth
    }
}

pub(super) fn guard_refresh_auth(
    barrier: RefreshBarrier,
    auth: super::auth_lock::Guard,
) -> RefreshAuthGuard {
    RefreshAuthGuard {
        auth,
        _barrier: barrier,
    }
}

pub(super) fn stop_new_refreshes() -> std::sync::MutexGuard<'static, ()> {
    IN_FLIGHT_REFRESH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(super) fn refresh_barrier() -> Result<RefreshBarrier> {
    let process = stop_new_refreshes();
    let worker = std::env::var_os(REFRESH_BARRIER_ENV)
        .map(|path| {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
        })
        .transpose()?;
    if let Some(file) = &worker {
        file.lock()?;
    }
    Ok(RefreshBarrier {
        _process: process,
        _worker: worker,
    })
}

// Used for operations that remain cancellable until their irreversible step.
pub(super) fn refresh_barrier_cancellable(
    cancelled: impl Fn() -> bool,
) -> Result<Option<RefreshBarrier>> {
    let process = loop {
        if cancelled() {
            return Ok(None);
        }
        match IN_FLIGHT_REFRESH.try_lock() {
            Ok(guard) => break guard,
            Err(std::sync::TryLockError::Poisoned(error)) => break error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                std::thread::sleep(Duration::from_millis(25))
            }
        }
    };
    let worker = std::env::var_os(REFRESH_BARRIER_ENV)
        .map(|path| {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
        })
        .transpose()?;
    if let Some(file) = &worker {
        loop {
            if cancelled() {
                return Ok(None);
            }
            match file.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    std::thread::sleep(Duration::from_millis(25))
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(Error::Io(error)),
            }
        }
    }
    Ok(Some(RefreshBarrier {
        _process: process,
        _worker: worker,
    }))
}

fn shutdown_reason(reason: SessionStartReason) -> SessionShutdownReason {
    match reason {
        SessionStartReason::Startup => SessionShutdownReason::Quit,
        SessionStartReason::Reload => SessionShutdownReason::Reload,
        SessionStartReason::New => SessionShutdownReason::New,
        SessionStartReason::Resume => SessionShutdownReason::Resume,
        SessionStartReason::Fork => SessionShutdownReason::Fork,
    }
}

const RPC_PHASE_ENV: &str = "PI_RS_RPC_WORKER_PHASE";

#[derive(Clone, Copy, Default, serde::Deserialize, serde::Serialize)]
pub(super) struct RpcModelRun {
    pub(super) generation: u64,
    pub(super) started: bool,
}

/// Shared state lets the controller observe the worker's lifecycle
/// boundary without waiting for its stdout reader to deliver an event.
/// The first word stores the current operation and its phase. The second
/// allocates unique operation and model run IDs. The third identifies the
/// model run accepting commands and whether the host has accepted its start.
/// The fourth publishes the immutable command names written after the mapped prefix.
pub(super) struct RpcPhase {
    mapping: memmap2::MmapMut,
    _file: Option<tempfile::NamedTempFile>,
}

impl RpcPhase {
    const LENGTH: usize = 4 * std::mem::size_of::<u64>();

    pub(super) fn create() -> Result<Self> {
        let file = tempfile::NamedTempFile::new()?;
        file.as_file().set_len(Self::LENGTH as u64)?;
        // Neither process truncates the file. The worker appends the catalog
        // outside the mapped prefix.
        let mapping = unsafe {
            memmap2::MmapOptions::new()
                .len(Self::LENGTH)
                .map_mut(file.as_file())?
        };
        Ok(Self {
            mapping,
            _file: Some(file),
        })
    }

    pub(super) fn open(commands: &[String]) -> Result<Option<Self>> {
        std::env::var_os(RPC_PHASE_ENV)
            .map(|path| Self::open_with_commands(path.as_ref(), commands))
            .transpose()
    }

    fn open_with_commands(path: &std::path::Path, commands: &[String]) -> Result<Self> {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;
        if file.metadata()?.len() != Self::LENGTH as u64 {
            return Err(Error::Config("invalid RPC worker phase file".into()));
        }
        file.seek(SeekFrom::Start(Self::LENGTH as u64))?;
        serde_json::to_writer(&mut file, commands)?;
        // The controller maps only the fixed prefix. Both processes access
        // that prefix through atomics and the catalog is written only once.
        let mapping = unsafe {
            memmap2::MmapOptions::new()
                .len(Self::LENGTH)
                .map_mut(&file)?
        };
        let phase = Self {
            mapping,
            _file: None,
        };
        phase.word(3).store(1, std::sync::atomic::Ordering::Release);
        Ok(phase)
    }

    fn extension_commands(&self) -> Result<Option<BTreeSet<String>>> {
        if self.word(3).load(std::sync::atomic::Ordering::Acquire) == 0 {
            return Ok(None);
        }
        // The temporary path may disappear while the worker is still running.
        let mut file = self._file.as_ref().expect("owned phase file").as_file();
        file.seek(SeekFrom::Start(Self::LENGTH as u64))?;
        Ok(Some(serde_json::from_reader(BufReader::new(file))?))
    }

    fn word(&self, index: usize) -> &std::sync::atomic::AtomicU64 {
        // These words are aligned, zero-initialized, and both processes
        // access them exclusively through AtomicU64.
        unsafe {
            &*self
                .mapping
                .as_ptr()
                .cast::<std::sync::atomic::AtomicU64>()
                .add(index)
        }
    }

    fn next_id(&self) -> u64 {
        self.word(1)
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1
    }

    pub(super) fn reserve(&self) -> u64 {
        let operation = self.next_id();
        // A concurrently starting automatic run must keep its own active state.
        let _ = self.word(0).fetch_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |state| ((state & 3) == 0).then_some((operation << 2) | 1),
        );
        operation
    }

    pub(super) fn begin(&self) -> u64 {
        let operation = self.next_id();
        self.activate(operation);
        operation
    }

    pub(super) fn activate(&self, operation: u64) {
        self.word(1)
            .fetch_max(operation, std::sync::atomic::Ordering::SeqCst);
        self.word(0)
            .store((operation << 2) | 1, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn set_phase(&self, operation: u64, phase: u64) {
        let _ = self.word(0).fetch_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |state| ((state >> 2) == operation).then_some((operation << 2) | phase),
        );
    }

    pub(super) fn snapshot(&self) -> (u64, u64) {
        let state = self.word(0).load(std::sync::atomic::Ordering::SeqCst);
        (state >> 2, state & 3)
    }

    pub(super) fn begin_model_run(&self) -> u64 {
        let generation = self.next_id();
        self.word(2)
            .store(generation << 1, std::sync::atomic::Ordering::SeqCst);
        generation
    }

    pub(super) fn mark_model_run_started(&self, generation: u64) {
        self.word(2)
            .store((generation << 1) | 1, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn clear_model_run(&self) {
        self.word(2).store(0, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn model_run(&self) -> RpcModelRun {
        let word = self.word(2).load(std::sync::atomic::Ordering::SeqCst);
        RpcModelRun {
            generation: word >> 1,
            started: word & 1 != 0,
        }
    }
}

/// What extensions say about a session change.
pub(super) enum TransitionCheck {
    Proceed,
    Cancelled,
    /// An extension opened a dialog. The answer carries this ID.
    Asking(Value),
}

pub(super) struct Worker {
    pub(super) compacting: bool,
    pub(super) bashing: bool,
    pub(super) steering_mode: pi_rs::QueueMode,
    pub(super) follow_up_mode: pi_rs::QueueMode,
    session: std::path::PathBuf,
    pub(super) busy: bool,
    rpc_phase: Option<RpcPhase>,
    rpc_submitted_operation: u64,
    rpc_pending_submission: Option<u64>,
    rpc_settled_operation: u64,
    persistent: bool,
    prompt_shutdown: bool,
    shutdown: Option<(SessionShutdownReason, Option<std::path::PathBuf>)>,
    configuration: Value,
    model_profiles: super::model_profiles::Profiles,
    pub(super) child: Child,
    stdin: Option<ChildStdin>,
    refresh_barrier: tempfile::NamedTempFile,
    events: Receiver<Value>,
    pending_events: Vec<Value>,
    /// The session change whose answer waits on a dialog.
    awaited_transition: Option<Value>,
    pub(super) chrome_renderers: [Option<uuid::Uuid>; 2],
    pub(super) pending_widget_renders: std::collections::BTreeMap<String, uuid::Uuid>,
    pub(super) pending_chrome_renders: [Option<uuid::Uuid>; 2],
    pub(super) pending_theme_requests: std::collections::BTreeSet<Uuid>,
    extension_sources: std::collections::BTreeMap<String, Value>,
    extension_commands: Option<BTreeSet<String>>,
    pub(super) message_renderer_types: std::collections::BTreeSet<String>,
    pub(super) entry_renderer_types: std::collections::BTreeSet<String>,
    pub(super) tool_rendering: bool,
    pub(super) markdown_transformers: bool,
    pub(super) custom_markdown_transformers: bool,
    settings_snapshot: super::config::Settings,
    workspace: std::path::PathBuf,
    trusted: bool,
    pub(super) readers: Vec<JoinHandle<()>>,
}
fn retain_warning_on_start_error(error: Error, pending: &[Value]) -> Error {
    let warnings: Vec<_> = pending
        .iter()
        .filter(|event| event["type"] == "warning")
        .filter_map(|event| event["message"].as_str())
        .collect();
    if warnings.is_empty() {
        error
    } else {
        Error::Config(format!("{}\n{}", warnings.join("\n"), error))
    }
}
impl Worker {
    pub(super) fn settings_for<'a>(
        slot: &'a Option<Self>,
        args: &Cli,
    ) -> Option<&'a super::config::Settings> {
        let worker = slot.as_ref()?;
        let same_workspace = worker.workspace == args.workspace
            || matches!((worker.workspace.canonicalize(), args.workspace.canonicalize()), (Ok(a), Ok(b)) if a == b);
        (same_workspace && worker.trusted == args.trusted).then_some(&worker.settings_snapshot)
    }
    pub(super) fn start(args: &Cli, operation: &[&str]) -> Result<Self> {
        Self::start_with_transition(args, operation, None, None)
    }

    fn start_with_transition(
        args: &Cli,
        operation: &[&str],
        transition: Option<WorkerSessionTransition>,
        fallback: Option<&super::config::Settings>,
    ) -> Result<Self> {
        args.verify_project_workspace()?;
        if args.trusted && super::program_resume::needs_fresh_approval(args) {
            return Err(Error::Config(
                "terminal resume requires fresh project approval".into(),
            ));
        }
        let history = args.settings.worker_fallback(&args.workspace, args.trusted);
        let settings = args.settings.reload_with_fallback(
            &args.workspace,
            args.trusted,
            history.as_ref().or(fallback).unwrap_or(&args.settings),
            args.project_workspace.as_ref(),
        )?;
        let mut snapshot_args = args.clone();
        snapshot_args.settings = settings.clone();
        let steering_mode = session_queue_mode(&snapshot_args, pi_rs::InputKind::Steer)?;
        let follow_up_mode = session_queue_mode(&snapshot_args, pi_rs::InputKind::FollowUp)?;
        let refresh_barrier = tempfile::NamedTempFile::new()?;
        let executable = std::env::current_exe()?;
        // The PTY harness runs the worker in a test subprocess so callbacks
        // can use fixture deadlines.
        #[cfg(all(test, unix))]
        let executable = std::env::var_os("PI_RS_TEST_TERMINAL_WORKER")
            .map(std::path::PathBuf::from)
            .unwrap_or(executable);
        let mut command = Command::new(executable);
        let rpc_phase = (args.mode == Some(super::OutputMode::Rpc))
            .then(RpcPhase::create)
            .transpose()?;
        if let Some(phase) = &rpc_phase {
            command.env(
                RPC_PHASE_ENV,
                phase._file.as_ref().expect("owned phase file").path(),
            );
        } else {
            command.env_remove(RPC_PHASE_ENV);
        }
        if args.mode != Some(super::OutputMode::Rpc) {
            command.arg("--terminal-managed-worker");
            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt;
                // Protect the startup interval before the worker installs its
                // listener; a caught disposition is installed immediately in
                // run_cli, before starting any child processes.
                unsafe {
                    command.pre_exec(|| {
                        if libc::signal(libc::SIGINT, libc::SIG_IGN) == libc::SIG_ERR {
                            return Err(std::io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
            }
        }
        if args.resume_requires_existing() {
            command.arg("--terminal-resume-worker");
            if args.terminal_resume_approved {
                command.arg("--terminal-resume-approved");
            }
        }
        command.env(REFRESH_BARRIER_ENV, refresh_barrier.path());
        command.env(MODEL_PROFILE_REVISION_ENV, args.model_profiles.revision());
        command.env_remove("PI_RS_MODEL_TOKEN");
        command.env_remove(SESSION_TRANSITION_ENV);
        command.env(
            SELECTION_PROVENANCE_ENV,
            serde_json::to_string(&(
                args.model_explicit,
                args.thinking_explicit,
                &args.model_profiles.relay_model_override,
            ))?,
        );
        command.env(
            LIVE_CONTROLS_ENV,
            serde_json::to_string(&args.settings.live_controls())?,
        );
        let rpc_replacement = rpc_phase.is_some() && transition.is_some();
        if let Some(transition) = transition {
            command.env(SESSION_TRANSITION_ENV, serde_json::to_string(&transition)?);
        }
        let endpoint = args.model_endpoint_for(&args.provider, Some(&args.model));
        if let Some(token) = args.model_override_token(&args.provider, endpoint) {
            command.env("PI_RS_MODEL_TOKEN", token);
        }

        let mut startup_warnings = Vec::new();
        let bootstrap = if operation.first() == Some(&"serve") {
            startup_warnings.extend(
                settings
                    .diagnostics()
                    .iter()
                    .filter(|warning| !args.settings.diagnostics().contains(warning))
                    .map(|warning| json!({"type":"warning", "message":warning})),
            );
            let bytes = serde_json::to_vec(&SettingsBootstrap {
                settings: settings.clone(),
                openrouter_catalog: args.model_profiles.openrouter_snapshot().cloned(),
                trust_registrations: args.trust_registrations.clone(),
                project_workspace: args.project_workspace.clone(),
            })?;

            if bytes.len() > MAX_SETTINGS_BOOTSTRAP {
                return Err(Error::Config(
                    "worker settings snapshot is too large".into(),
                ));
            }
            command.arg("--worker-settings-stdin");
            Some(bytes)
        } else {
            None
        };
        command
            .arg("--session")
            .arg(&args.session)
            .arg("--workspace")
            .arg(&args.workspace)
            .args([
                "--provider",
                args.provider.id(),
                "--model",
                &args.model,
                "--trace",
                "--stdin-control",
            ])
            .arg("--max-requests")
            .arg(args.max_requests.to_string())
            .arg("--output-budget")
            .arg(args.output_budget.to_string())
            .arg("--model-timeout-secs")
            .arg(args.model_timeout_secs.to_string());
        if let Some(limit) = args.max_output_tokens {
            command.arg("--max-output-tokens").arg(limit.to_string());
        }
        if let Some(endpoint) = args.explicit_endpoint_for(&args.provider) {
            command.arg("--endpoint").arg(endpoint);
        }
        if args.no_session || args.ephemeral_worker_session {
            command.arg("--ephemeral-worker-session");
        }
        if let Some(timeout) = args.tool_timeout_secs {
            command.arg("--tool-timeout-secs").arg(timeout.to_string());
        }
        if let Some(thinking) = &args.thinking
            && super::thinking::LEVELS.contains(&thinking.as_str())
        {
            command.arg("--thinking").arg(thinking);
        }
        if args.trusted {
            command.arg("--trust");
        } else {
            command.arg("--no-trust");
        }
        if args.allow_commands {
            command.arg("--allow-commands");
        }
        if args.coding_tools {
            command.arg("--coding-tools");
        }
        if args.no_tools {
            command.arg("--no-tools");
        }
        if args.no_builtin_tools {
            command.arg("--no-builtin-tools");
        }
        if let Some(tools) = &args.tools {
            command.arg("--tools").arg(tools);
        }
        if let Some(tools) = &args.exclude_tools {
            command.arg("--exclude-tools").arg(tools);
        }
        for (disabled, flag) in [
            (args.no_extensions, "--no-extensions"),
            (args.no_themes, "--no-themes"),
            (args.no_skills, "--no-skills"),
            (args.no_prompt_templates, "--no-prompt-templates"),
            (args.no_context_files, "--no-context-files"),
            (args.no_mcp, "--no-mcp"),
            (args.offline, "--offline"),
        ] {
            if disabled {
                command.arg(flag);
            }
        }
        for path in &args.themes {
            command.arg("--theme").arg(path);
        }
        for path in &args.prompt_template {
            command.arg("--prompt-template").arg(path);
        }
        for extension in &args.extensions {
            command.arg("--extension").arg(extension);
        }
        if let Some(path) = &args.project {
            command.arg("--project").arg(path);
        }
        for skill in &args.skill {
            command.arg("--skill").arg(skill);
        }
        if let Some(url) = &args.orders {
            command.arg("--orders").arg(url);
        }
        if let Some(path) = &args.system_prompt {
            command.arg("--system-prompt").arg(path);
        }
        for argument in &args.append_system_prompt {
            command.arg("--append-system-prompt").arg(argument);
        }
        if let Some(text) = &args.instruction {
            command.arg("--instruction").arg(text);
        }
        if let Some(limit) = args.context_window {
            command.arg("--context-window").arg(limit.to_string());
        }
        for extension in &args.disable_extension {
            command.arg("--disable-extension").arg(extension);
        }
        #[cfg(feature = "evaluation-fixtures")]
        if let Some(url) = &args.fixtures {
            command.arg("--fixtures").arg(url);
        }
        if args.mode == Some(super::OutputMode::Rpc) {
            command.args(["--mode", "rpc"]);
            if args.acp_permissions {
                command.arg("--acp-permissions");
            }
        }
        if args.remote_approvals {
            command.arg("--remote-approvals");
        }
        for (name, value) in args.ordered_extension_flags() {
            match value {
                pi_rs::ExtensionFlagValue::Boolean(true) => command.arg(format!("--{name}")),
                pi_rs::ExtensionFlagValue::Boolean(false) => command.arg(format!("--{name}=false")),
                pi_rs::ExtensionFlagValue::String(value) => {
                    command.arg(format!("--{name}={value}"))
                }
            };
        }

        command
            .args(operation)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        args.verify_project_workspace()?;
        if args.mode != Some(super::OutputMode::Rpc) && operation.first() == Some(&"serve") {
            // Recover a torn tail before the replacement worker or terminal writes.
            drop(Session::open(&args.session)?);
        }
        args.verify_project_workspace()?;
        let mut child = command.spawn()?;
        let mut stdin = child.stdin.take();
        if let Some(bytes) = bootstrap {
            let input = stdin.as_mut().expect("piped stdin");
            let sent = input
                .write_all(&(bytes.len() as u64).to_be_bytes())
                .and_then(|()| input.write_all(&bytes));
            if let Err(error) = sent {
                let _ = child.kill();
                let _ = child.wait();
                return Err(error.into());
            }
        }
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let (sender, events) = mpsc::channel();
        let errors = sender.clone();
        let readers = vec![
            std::thread::spawn(move || {
                // These events describe the destination journal. Publish them
                // only after the replacement finishes starting. Keep UI and
                // diagnostics live so startup callbacks can still progress.
                let mut startup_events = rpc_replacement.then(Vec::new);
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    let Ok(event) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    if event["type"] == "worker_session_started" {
                        for pending in startup_events.take().into_iter().flatten() {
                            if sender.send(pending).is_err() {
                                return;
                            }
                        }
                    } else if let Some(pending) = &mut startup_events
                        && matches!(
                            event["type"].as_str(),
                            Some("record" | "entry_appended" | "session_info_changed")
                        )
                    {
                        pending.push(event);
                        continue;
                    }
                    if sender.send(event).is_err() {
                        break;
                    }
                }
            }),
            std::thread::spawn(move || {
                for line in BufReader::new(stderr).lines() {
                    let Ok(line) = line else { break };
                    let _ = errors.send(json!({"type":"error", "message":line}));
                }
            }),
        ];
        let persistent = operation.first() == Some(&"serve");
        if persistent {
            args.settings
                .remember_worker_snapshot(&args.workspace, args.trusted, &settings);
        }
        Ok(Self {
            compacting: operation.first() == Some(&"compact"),
            bashing: false,
            steering_mode,
            follow_up_mode,
            session: args.session.clone(),
            busy: !persistent,
            rpc_phase,
            rpc_submitted_operation: 0,
            rpc_pending_submission: None,
            rpc_settled_operation: 0,
            persistent,
            prompt_shutdown: false,
            shutdown: None,
            configuration: configuration(args),
            model_profiles: args.model_profiles.clone(),
            child,
            stdin,
            refresh_barrier,
            events,
            pending_events: startup_warnings,
            awaited_transition: None,
            chrome_renderers: [None; 2],
            pending_widget_renders: Default::default(),
            pending_chrome_renders: [None; 2],
            pending_theme_requests: Default::default(),
            extension_sources: Default::default(),
            extension_commands: Default::default(),
            message_renderer_types: Default::default(),
            markdown_transformers: false,
            custom_markdown_transformers: false,
            entry_renderer_types: Default::default(),
            tool_rendering: false,
            settings_snapshot: settings,
            workspace: args.workspace.clone(),
            trusted: args.trusted,
            readers,
        })
    }
    pub(super) fn submit(slot: &mut Option<Self>, args: &Cli, request: Value) -> Result<()> {
        if let Some(active) = slot.as_mut().filter(|worker| worker.matches(args)) {
            if active.operation_busy() {
                return Err(Error::Config("worker is still running".into()));
            }
            active.request(args, request)
        } else {
            if slot.as_ref().is_some_and(|worker| worker.bashing) {
                return Err(Error::Config(
                    "cannot change the worker while a shell command is running".into(),
                ));
            }
            let previous = Self::settings_for(slot, args).cloned();
            let pending = slot
                .take()
                .map(|mut worker| worker.take_events_for_replacement())
                .unwrap_or_default();
            let mut next = Self::start_with_transition(args, &["serve"], None, previous.as_ref())
                .map_err(|error| retain_warning_on_start_error(error, &pending))?;
            next.pending_events.splice(0..0, pending);
            next.request(args, request)
                .map_err(|error| retain_warning_on_start_error(error, &next.pending_events))?;
            *slot = Some(next);
            Ok(())
        }
    }
    pub(super) fn control(slot: &mut Option<Self>, args: &Cli, mut request: Value) -> Result<()> {
        prepare_images(args, &mut request)?;
        Self::send_control(slot, args, request)
    }

    pub(super) fn queue_streaming_input(
        slot: &mut Option<Self>,
        args: &Cli,
        image_model: &Cli,
        mut message: QueuedMessage,
    ) -> Result<()> {
        if let Some(profile) = image_model.model_image_resize() {
            message.images = message
                .images
                .into_iter()
                .map(|image| pi_rs_workbench::image_profile::normalize_content(image, profile))
                .collect::<Result<Vec<_>>>()?;
        }
        message.validate()?;
        let kind = match message.input.kind {
            InputKind::Steer => "steer",
            InputKind::FollowUp => "followup",
        };
        Self::send_control(
            slot,
            args,
            json!({"type":kind,"content":message.input.content,"images":message.images}),
        )
    }

    fn send_control(slot: &mut Option<Self>, args: &Cli, request: Value) -> Result<()> {
        args.verify_project_workspace()?;
        if slot
            .as_ref()
            .is_none_or(|worker| !worker.matches_control(args))
        {
            if slot
                .as_ref()
                .is_some_and(|worker| worker.operation_busy() || worker.bashing)
            {
                return Err(Error::Config(
                    "cannot redirect controls for an active session".into(),
                ));
            }
            let previous = Self::settings_for(slot, args).cloned();
            let pending = slot
                .take()
                .map(|mut worker| worker.take_events_for_replacement())
                .unwrap_or_default();
            let mut next = Self::start_with_transition(args, &["serve"], None, previous.as_ref())
                .map_err(|error| retain_warning_on_start_error(error, &pending))?;
            next.pending_events.splice(0..0, pending);
            *slot = Some(next);
        }
        slot.as_mut().expect("queue worker").send(request)
    }
    pub(super) fn queue_mode_control(
        slot: &mut Option<Self>,
        args: &Cli,
        request: Value,
    ) -> Result<()> {
        if let Some(active) = slot.as_mut()
            && (active.operation_busy() || active.bashing)
            && active.session == args.session
        {
            return active.send(request);
        }
        Self::control(slot, args, request)
    }
    pub(super) fn start_bash(slot: &mut Option<Self>, args: &Cli, request: Value) -> Result<()> {
        if slot.as_ref().is_some_and(|worker| worker.bashing) {
            return Err(Error::Config("a shell command is already running".into()));
        }
        Self::control(slot, args, request)?;
        slot.as_mut().expect("shell worker").bashing = true;
        Ok(())
    }
    pub(super) fn adopt_live_model(&mut self, args: &Cli) {
        let route = configuration(args);
        for key in ["provider", "endpoint", "token_fingerprint", "image_profile"] {
            self.configuration[key] = route[key].clone();
        }
    }

    pub(super) fn matches(&self, args: &Cli) -> bool {
        self.persistent && self.configuration == configuration(args)
    }

    fn matches_control(&self, args: &Cli) -> bool {
        if self.session != args.session {
            return false;
        }
        if (self.operation_busy() || self.bashing)
            && self.model_profiles.base_revision() == args.model_profiles.base_revision()
            && self.model_profiles.revision() != args.model_profiles.revision()
        {
            // A catalog refresh can finish during a reply. Compare the active
            // worker against the catalog it started with until it can be replaced.
            let mut pinned = args.clone();
            pinned.model_profiles = self.model_profiles.clone();
            return self.matches(&pinned);
        }
        self.matches(args)
    }
    pub(super) fn queue_mode(
        &self,
        args: &Cli,
        kind: pi_rs::InputKind,
    ) -> Option<pi_rs::QueueMode> {
        (self.session == args.session).then_some(if kind == pi_rs::InputKind::Steer {
            self.steering_mode
        } else {
            self.follow_up_mode
        })
    }
    /// The session change whose answer this worker still owes.
    pub(super) fn awaited_transition(&self) -> Option<&Value> {
        self.awaited_transition.as_ref()
    }

    pub(super) fn drain_events(&mut self) -> Vec<Value> {
        let awaited = self.awaited_transition.clone();
        let mut events = std::mem::take(&mut self.pending_events);
        events.extend(
            self.events
                .try_iter()
                .filter(|event| {
                    event["type"] != "session_transition_checked"
                        || awaited.as_ref() == Some(&event["id"])
                }),
        );
        if events.iter().any(|event| {
            event["type"] == "session_transition_checked" && awaited.as_ref() == Some(&event["id"])
        }) {
            self.awaited_transition = None;
        }
        events
            .into_iter()
            .filter_map(|mut event| {
                if event["type"] == "worker_extension_sources" {
                    self.extension_sources = event["sources"]
                        .as_object()
                        .into_iter()
                        .flat_map(|sources| sources.iter())
                        .map(|(id, path)| (id.clone(), path.clone()))
                        .collect();
                    return None;
                }
                if event["type"] == "extension_error"
                    && let Some(source) = event["extension"]
                        .as_str()
                        .and_then(|id| self.extension_sources.get(id))
                {
                    if event.get("extensionPath").is_some() {
                        event["nativeExtensionPath"] = source.clone();
                    } else {
                        event["extensionPath"] = source.clone();
                    }
                }
                Some(event)
            })
            .collect()
    }

    pub(super) fn take_pending_warnings(&mut self) -> Vec<String> {
        let mut warnings = Vec::new();
        self.pending_events.retain(|event| {
            if event["type"] == "warning" {
                if let Some(message) = event["message"].as_str() {
                    warnings.push(message.to_owned());
                }
                false
            } else {
                true
            }
        });
        warnings
    }

    pub(super) fn interrupt_shutdown(&mut self) {
        self.prompt_shutdown = true;
    }

    pub(super) fn check_session_transition(
        slot: Option<&mut Option<Self>>,
        args: &Cli,
        event: pi_rs::BeforeSessionTransition,
    ) -> Result<bool> {
        Self::check_session_transition_cancellable(None, slot, args, event)
    }

    /// Check a transition for a host that serves dialogs. An extension that
    /// asks something leaves the check running: the dialog and then the
    /// `session_transition_checked` answer arrive through `drain_events`.
    pub(super) fn ask_session_transition(
        slot: Option<&mut Option<Self>>,
        args: &Cli,
        event: pi_rs::BeforeSessionTransition,
    ) -> Result<TransitionCheck> {
        Self::run_session_transition(None, slot, args, event, true)
    }

    pub(super) fn check_session_transition_cancellable(
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        slot: Option<&mut Option<Self>>,
        args: &Cli,
        event: pi_rs::BeforeSessionTransition,
    ) -> Result<bool> {
        match Self::run_session_transition(cancelled, slot, args, event, false)? {
            TransitionCheck::Proceed => Ok(false),
            TransitionCheck::Cancelled => Ok(true),
            TransitionCheck::Asking(_) => Err(Error::Config(
                "session transition asked without a dialog host".into(),
            )),
        }
    }

    fn run_session_transition(
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        slot: Option<&mut Option<Self>>,
        args: &Cli,
        event: pi_rs::BeforeSessionTransition,
        dialogs: bool,
    ) -> Result<TransitionCheck> {
        let Some(slot) = slot else {
            return Ok(TransitionCheck::Proceed);
        };
        let Some(active) = Self::extension_worker(slot, args)? else {
            return Ok(TransitionCheck::Proceed);
        };
        let id = json!(uuid::Uuid::new_v4());
        active.awaited_transition = None;
        active.send(
            json!({"type":"check_session_transition","id":id,"event":event,"dialogs":dialogs}),
        )?;
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
                || cancelled.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
            {
                active.interrupt_shutdown();
                return Err(Error::Cancelled);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Config("session transition check timed out".into()));
            }
            let wait = if cancelled.is_some() || terminal_signal_enabled() {
                remaining.min(Duration::from_millis(50))
            } else {
                remaining
            };
            let event = match active.events.recv_timeout(wait) {
                Ok(event) => event,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(error) => {
                    return Err(Error::Config(format!(
                        "could not check the session transition: {error}"
                    )));
                }
            };
            if event["type"] == "session_transition_checked" {
                if event["id"] != id {
                    continue;
                }
                if let Some(error) = event["error"].as_str() {
                    return Err(Error::Config(error.to_owned()));
                }
                return Ok(if event["cancelled"] == true {
                    TransitionCheck::Cancelled
                } else {
                    TransitionCheck::Proceed
                });
            }
            let asks = dialogs
                && event["type"] == "extension_ui_request"
                && matches!(
                    event["method"].as_str(),
                    Some("select" | "confirm" | "input" | "editor" | "custom")
                );
            active.pending_events.push(event);
            if asks {
                active.awaited_transition = Some(id.clone());
                return Ok(TransitionCheck::Asking(id));
            }
        }
    }
    pub(super) fn extension_worker<'a>(
        slot: &'a mut Option<Self>,
        args: &Cli,
    ) -> Result<Option<&'a mut Self>> {
        args.verify_project_workspace()?;
        if slot.is_none() && Self::has_extensions(args)? {
            *slot = Some(Self::start(args, &["serve"])?);
        }
        Ok(slot.as_mut())
    }

    fn has_extensions(args: &Cli) -> Result<bool> {
        let explicit = args
            .extensions
            .iter()
            .any(|extension| !super::resource_paths::named_extension(extension));
        // A built-in that hears about session changes needs its worker too.
        let watching = args
            .extensions
            .iter()
            .any(|name| pi_rs_extension_pack::watches_sessions(name))
            || !args.no_extensions
                && args
                    .settings
                    .strings("extensions")
                    .iter()
                    .any(|name| pi_rs_extension_pack::watches_sessions(name));
        Ok(explicit || watching || !super::resources::Resources::load(args)?.extensions.is_empty())
    }

    pub(super) fn transition_rpc(
        slot: &mut Option<Self>,
        previous: &Cli,
        next: &Cli,
        reason: SessionStartReason,
        expected_session_id: Option<Uuid>,
    ) -> Result<bool> {
        // A switch can enter a workspace with its own extensions even though
        // no worker was needed in the source workspace.
        if slot.is_none() && previous.session != next.session && Self::has_extensions(next)? {
            *slot = Some(Self::start_with_transition(
                next,
                &["serve"],
                Some(WorkerSessionTransition {
                    reason,
                    previous_session_file: Some(previous.session.clone()),
                    expected_session_id,
                }),
                None,
            )?);
            return Ok(true);
        }
        Self::transition_worker(slot, next, reason, expected_session_id)
    }

    pub(super) fn request_share_context(slot: &mut Option<Self>, args: &Cli) -> Result<uuid::Uuid> {
        args.verify_project_workspace()?;
        let mut previous = None;
        let mut pending = Vec::new();
        if slot.as_ref().is_some_and(|worker| {
            !worker.operation_busy() && !worker.bashing && !worker.matches(args)
        }) {
            previous = Self::settings_for(slot, args).cloned();
            if let Some(mut worker) = slot.take() {
                pending = worker.take_events_for_replacement();
            }
        }
        if slot.is_none() {
            let mut next = Self::start_with_transition(args, &["serve"], None, previous.as_ref())
                .map_err(|error| retain_warning_on_start_error(error, &pending))?;
            next.pending_events.splice(0..0, pending);
            *slot = Some(next);
        }
        let worker = slot.as_mut().expect("share worker");
        if worker.session != args.session || !worker.persistent {
            return Err(Error::Config(
                "The active worker belongs to another session".into(),
            ));
        }
        let id = uuid::Uuid::new_v4();
        worker.send(json!({"type":"get_share_context", "id":id, "session":worker.session}))?;
        Ok(id)
    }

    pub(super) fn notify_session_name(
        slot: &mut Option<Self>,
        args: &Cli,
        name: Option<String>,
    ) -> Result<()> {
        if let Some(active) = Self::extension_worker(slot, args)?
            && active.session == args.session
        {
            active
                .send(json!({"type":"session_info_changed","session":args.session,"name":name}))?;
        }
        Ok(())
    }
    pub(super) fn notify_selection_cancellable(
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        slot: &mut Option<Self>,
        args: &Cli,
        event: &pi_rs::LifecycleEvent,
    ) -> Result<()> {
        if let Some((active, id)) = Self::begin_selection(slot, args, event)? {
            // The RPC worker starts the completion timeout when model
            // selection reaches the head of its native notification queue.
            let worker_times_model = args.mode == Some(super::OutputMode::Rpc)
                && matches!(event, pi_rs::LifecycleEvent::ModelSelect { .. });
            active.wait_selection_until(id, cancelled, !worker_times_model, |_, _| Ok(false))?;
        }
        Ok(())
    }

    pub(super) fn begin_selection<'a>(
        slot: &'a mut Option<Self>,
        args: &Cli,
        event: &pi_rs::LifecycleEvent,
    ) -> Result<Option<(&'a mut Self, Uuid)>> {
        let Some(active) = Self::extension_worker(slot, args)? else {
            return Ok(None);
        };
        if active.session != args.session {
            return Ok(None);
        }
        let id = Uuid::new_v4();
        active.send(
            json!({"type":"selection_changed", "id":id, "session":args.session, "event":event}),
        )?;
        Ok(Some((active, id)))
    }

    pub(super) fn wait_selection(
        &mut self,
        id: Uuid,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        handle: impl FnMut(&mut Self, &Value) -> Result<bool>,
    ) -> Result<()> {
        self.wait_selection_until(id, cancelled, true, handle)
    }

    fn wait_selection_until(
        &mut self,
        id: Uuid,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        frontend_timeout: bool,
        mut handle: impl FnMut(&mut Self, &Value) -> Result<bool>,
    ) -> Result<()> {
        let id = json!(id);
        let deadline = frontend_timeout.then(|| Instant::now() + Duration::from_secs(15));
        for event in std::mem::take(&mut self.pending_events) {
            if !handle(self, &event)? {
                self.pending_events.push(event);
            }
        }
        loop {
            if TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
                || cancelled.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
            {
                self.interrupt_shutdown();
                return Err(Error::Cancelled);
            }
            let remaining = deadline.map_or(Duration::from_millis(50), |deadline| {
                deadline.saturating_duration_since(Instant::now())
            });
            if remaining.is_zero() {
                return Err(Error::Config(
                    "model selection notification timed out".into(),
                ));
            }
            let wait = if terminal_signal_enabled() || cancelled.is_some() {
                remaining.min(Duration::from_millis(50))
            } else {
                remaining
            };
            let received = match self.events.recv_timeout(wait) {
                Ok(value) => value,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(error) => {
                    return Err(Error::Config(format!(
                        "could not notify model selection: {error}"
                    )));
                }
            };
            if received["type"] == "selection_notified" && received["id"] == id {
                return match received["error"].as_str() {
                    Some(error) => Err(Error::Config(error.into())),
                    None => Ok(()),
                };
            }
            if !handle(self, &received)? {
                self.pending_events.push(received);
            }
        }
    }
    /// Returns true if a replacement worker was started.
    pub(super) fn transition(
        slot: &mut Option<Self>,
        args: &Cli,
        reason: SessionStartReason,
    ) -> Result<bool> {
        Self::transition_worker(slot, args, reason, None)
    }

    fn transition_worker(
        slot: &mut Option<Self>,
        args: &Cli,
        reason: SessionStartReason,
        expected_session_id: Option<Uuid>,
    ) -> Result<bool> {
        let Some(active) = slot.as_mut() else {
            return Ok(false);
        };
        if active.session == args.session && !matches!(reason, SessionStartReason::Reload) {
            return Ok(false);
        }
        if active.operation_busy() || active.bashing {
            return Err(Error::Config(
                "wait for the current operation before changing sessions".into(),
            ));
        }
        let replacing_session = active.session != args.session;
        let previous = replacing_session.then(|| active.session.clone());
        active.shutdown = Some((
            shutdown_reason(reason),
            replacing_session.then(|| args.session.clone()),
        ));
        let mut pending_events = active.take_events_for_replacement();
        let extension_sources = std::mem::take(&mut active.extension_sources);
        let fallback = Self::settings_for(slot, args).cloned();
        let mut retiring = slot.take().expect("active worker");
        if replacing_session && args.mode == Some(super::OutputMode::Rpc) {
            // Publish the outgoing session's entries in commit order.
            for event in rpc_replacement_entries(&mut pending_events, retiring.finish()) {
                super::rpc::emit(event)?;
            }
        }
        drop(retiring);
        let mut next = Self::start_with_transition(
            args,
            &["serve"],
            Some(WorkerSessionTransition {
                reason,
                previous_session_file: previous,
                expected_session_id,
            }),
            fallback.as_ref(),
        )
        .map_err(|error| retain_warning_on_start_error(error, &pending_events))?;
        pending_events.append(&mut next.pending_events);
        next.pending_events = pending_events;
        next.extension_sources = extension_sources;
        *slot = Some(next);
        Ok(true)
    }

    fn take_events_for_replacement(&mut self) -> Vec<Value> {
        let mut events = std::mem::take(&mut self.pending_events);
        events.retain(|event| {
            !(matches!(
                event["type"].as_str(),
                Some("chrome_renderer_changed" | "chrome_renderer_invalidated" | "chrome_rendered")
            ) || event["type"] == "extension_ui_request"
                && matches!(
                    event["method"].as_str(),
                    Some("setHeader" | "setFooter" | "setStatus" | "setWidget")
                ))
        });
        events
    }

    pub(super) fn rpc_phase(&self) -> (u64, u64) {
        self.rpc_phase.as_ref().map_or((0, 0), RpcPhase::snapshot)
    }

    pub(super) fn operation_busy(&self) -> bool {
        self.busy || self.rpc_phase().1 != 0 || self.rpc_pending_submission.is_some()
    }

    pub(super) fn active_extension_command(&mut self, input: &str) -> Result<Option<RpcModelRun>> {
        let Some((name, _)) = pi_rs::split_extension_command(input) else {
            return Ok(None);
        };
        let Some(phase) = self.rpc_phase.as_ref().filter(|_| self.operation_busy()) else {
            return Ok(None);
        };
        let submitted = phase.model_run();
        if self.extension_commands.is_none() {
            self.extension_commands = phase.extension_commands()?;
        }
        Ok(self
            .extension_commands
            .as_ref()
            .is_some_and(|commands| commands.contains(name))
            .then_some(submitted))
    }

    pub(super) fn send_active_prompt(&mut self, args: &Cli, mut request: Value) -> Result<()> {
        args.verify_project_workspace()?;
        prepare_images(args, &mut request)?;
        self.send(request)
    }

    pub(super) fn rpc_pending_submission(&self) -> Option<u64> {
        self.rpc_pending_submission
    }

    pub(super) fn observe_rpc_settlement(&mut self, operation: u64) {
        self.rpc_settled_operation = operation;
        if self.rpc_pending_submission == Some(operation) {
            self.rpc_pending_submission = None;
        }
    }

    pub(super) fn rpc_settlement_pending(&self, operation: u64) -> bool {
        operation != 0 && operation != self.rpc_settled_operation
    }

    pub(super) fn rpc_submitted_operation(&self) -> u64 {
        self.rpc_submitted_operation
    }

    pub(super) fn request(&mut self, args: &Cli, mut request: Value) -> Result<()> {
        args.verify_project_workspace()?;
        prepare_images(args, &mut request)?;
        if self.bashing && self.session != args.session {
            return Err(Error::Config(
                "cannot change sessions while a shell command is running".into(),
            ));
        }
        self.send(json!({"type":"configure","model":args.model,"relay_model_override":args.model_profiles.relay_model_override,"thinking":args.thinking,"reported_thinking":super::thinking::reported(args).is_some(),"reported_reasoning":super::thinking::adopted_reasoning(args),"session":args.session}))?;
        self.compacting = request["type"] == "compact";
        if let Some(phase) = &self.rpc_phase {
            self.rpc_submitted_operation = phase.reserve();
            request["_rpc_operation"] = json!(self.rpc_submitted_operation);
        }
        if let Err(error) = self.send(request) {
            if let Some(phase) = &self.rpc_phase {
                phase.set_phase(self.rpc_submitted_operation, 0);
                self.rpc_settled_operation = self.rpc_submitted_operation;
            }
            return Err(error);
        }
        self.session = args.session.clone();
        self.rpc_pending_submission = self
            .rpc_phase
            .as_ref()
            .map(|_| self.rpc_submitted_operation);
        self.busy = true;
        Ok(())
    }
    pub(super) fn send(&mut self, value: Value) -> Result<()> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| Error::Config("agent input is closed".into()))?;
        serde_json::to_writer(&mut *stdin, &value)?;
        writeln!(stdin)?;
        stdin.flush()?;
        Ok(())
    }
}

pub(super) fn session_queue_mode(args: &Cli, kind: pi_rs::InputKind) -> Result<pi_rs::QueueMode> {
    if !args.no_session && !args.ephemeral_worker_session
        && let Ok(session) = pi_rs::Session::snapshot(&args.session)
        && session.branch().iter().any(|record| matches!(record.event, pi_rs::Event::QueueModeSelected { kind: selected, .. } if selected == kind))
    {
        return Ok(session.queue_mode(kind));
    }
    super::backend::configured_queue_mode(
        args,
        if kind == pi_rs::InputKind::Steer {
            "steeringMode"
        } else {
            "followUpMode"
        },
    )
}

fn rpc_replacement_entries<'a>(
    pending: &'a mut Vec<Value>,
    shutdown: impl Iterator<Item = Value> + 'a,
) -> impl Iterator<Item = Value> + 'a {
    let is_entry = |event: &Value| event["type"] == "entry_appended";
    pending
        .extract_if(.., move |event| is_entry(event))
        .chain(shutdown.filter(is_entry))
}

fn prepare_images(args: &Cli, request: &mut Value) -> Result<()> {
    let Some(profile) = args.model_image_resize() else {
        return Ok(());
    };
    // As in Pi, an extension command is matched before images are prepared. Only
    // the worker knows the commands, so it prepares a slash prompt's images after
    // that match. An active prompt is always a command and discards its images.
    let slash_prompt = request["type"] == "prompt"
        && request
            .get("_terminal_command_probe")
            .and_then(Value::as_str)
            .or_else(|| request["content"].as_str())
            .is_some_and(|input| input.starts_with('/'));
    let images = match request["type"].as_str() {
        Some("prompt") if slash_prompt => None,
        Some("prompt" | "steer" | "followup") => request.get_mut("images"),
        Some("queue_input") => request
            .get_mut("message")
            .and_then(|message| message.get_mut("images")),
        _ => None,
    };
    if let Some(Value::Array(images)) = images {
        for image in images {
            let content = serde_json::from_value(std::mem::take(image))?;
            let prepared = pi_rs_workbench::image_profile::normalize_content(content, profile)?;
            *image = serde_json::to_value(prepared)?;
        }
    }
    Ok(())
}

fn configuration(args: &Cli) -> Value {
    use sha2::{Digest, Sha256};
    let token_fingerprint = args
        .model_token()
        .map(|token| format!("{:x}", Sha256::digest(token.as_bytes())));
    let extension_flags = json!({
        "values": args.extension_flags,
        "order": args.extension_flag_order,
    });
    let theme_paths = args
        .themes
        .iter()
        .map(|path| path.as_os_str().as_encoded_bytes())
        .collect::<Vec<_>>();
    let theme_inputs = json!({"disabled":args.no_themes,"paths":theme_paths});
    let workspace_scope = (
        &args.workspace,
        args.resume_requires_existing(),
        args.resume_requires_existing() && args.terminal_resume_approved,
    );
    let mut configuration = json!({
        "workspace":workspace_scope,
        "provider":args.provider.id(),"endpoint":args.model_endpoint_for(&args.provider, Some(&args.model)),"token_fingerprint":token_fingerprint,"extensions":args.extensions,"disabled":args.disable_extension,
        "extension_flags":extension_flags,
        "model_profiles":args.model_profiles.revision(),"model_keys":args.model_keys.revision(),
        "block_images":args.settings.block_model_images(),"resize_images":args.settings.resize_model_images(),"image_profile":args.model_image_resize(),
        "project":args.project,"skills":args.skill,"trusted":args.trusted,"orders":args.orders,
        "system_prompt":args.system_prompt,"append_system_prompt":args.append_system_prompt,"instruction":args.instruction,"commands":args.allow_commands,
        "tools":args.tools,"exclude_tools":args.exclude_tools,"no_tools":args.no_tools,"no_builtin_tools":args.no_builtin_tools,
        "no_extensions":args.no_extensions,"theme_inputs":theme_inputs,"no_skills":args.no_skills,"no_prompt_templates":args.no_prompt_templates,
        "no_context_files":args.no_context_files,"no_mcp":args.no_mcp,"prompt_templates":args.prompt_template,
        "coding_tools":args.coding_tools,"requests":args.max_requests,"output_tokens":args.max_output_tokens,
        "output_budget":args.output_budget,"context_window":args.context_window,
        "model_timeout":args.model_timeout_secs,"http_idle_timeout":args.settings.http_idle_timeout_ms(),"tool_timeout":args.tool_timeout_secs,
        "proxy_fingerprint":super::http_proxy::fingerprint(&args.settings)
    });
    configuration["project_workspace"] = json!(args.project_workspace);
    configuration
}

impl Worker {
    pub(super) fn shutdown_responses(mut self, command: &str) -> Vec<Value> {
        self.finish()
            .filter(|event| event["type"] == "response" && event["command"] == command)
            .collect()
    }

    pub(super) fn stop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let force = self.prompt_shutdown
                || TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
                || RPC_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst);
            let message = if let Some((reason, target)) = &self.shutdown {
                json!({"type":"shutdown","reason":reason,"target_session_file":target,"force":force})
            } else if self.persistent {
                json!({"type":"shutdown","force":force})
            } else {
                json!({"type":"cancel"})
            };
            let _ = self.send(message);
            self.stdin.take();
            let deadline = Instant::now()
                + Duration::from_secs(if force {
                    2
                } else if self.persistent {
                    30
                } else {
                    5
                });
            terminate_after_grace(&mut self.child, self.refresh_barrier.as_file(), deadline);
        }
        let _ = self.child.wait();
    }

    fn finish(&mut self) -> impl Iterator<Item = Value> + '_ {
        self.stop();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
        self.pending_events
            .drain(..)
            .chain(self.events.try_iter())
            .filter(|event| {
                if event["type"] == "selection_shutdown_warning"
                    && let Some(message) = event["message"].as_str()
                {
                    eprintln!("Extension selection notifications: {message}");
                    return false;
                }
                true
            })
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.finish().for_each(drop);
    }
}

fn terminate_after_grace(child: &mut Child, barrier: &std::fs::File, deadline: Instant) {
    let mut deadline = deadline;
    #[cfg(unix)]
    let mut forwarded_rpc_interrupt = false;
    while child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
        #[cfg(unix)]
        if !forwarded_rpc_interrupt && RPC_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst) {
            // A signal can arrive after graceful shutdown was sent and stdin
            // was closed. Let the owned worker cancel its drain before the kill grace.
            unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
            forwarded_rpc_interrupt = true;
        }
        if TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
            || RPC_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
        {
            deadline = deadline.min(Instant::now() + Duration::from_secs(2));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    if child.try_wait().ok().flatten().is_none() {
        // The child locks this file before the token exchange. Holding it while
        // killing prevents a new exchange from starting after the grace period.
        if barrier.lock().is_ok() {
            let _ = child.kill();
            let _ = child.wait();
            let _ = barrier.unlock();
        } else {
            let _ = child.wait();
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    #[test]
    fn rpc_replacement_preserves_buffered_entry_commit_order() {
        use super::{json, rpc_replacement_entries};

        let custom = json!({"type":"entry_appended","entry":{"type":"custom","id":"1"}});
        let usage = json!({"type":"entry_appended","entry":{"type":"usage","id":"2"}});
        let shutdown_usage = json!({"type":"entry_appended","entry":{"type":"usage","id":"3"}});
        let buffered_warning = json!({"type":"warning","message":"transition warning"});
        let mut pending = vec![custom.clone(), buffered_warning.clone(), usage.clone()];
        let outgoing: Vec<_> =
            rpc_replacement_entries(&mut pending, [shutdown_usage.clone()].into_iter()).collect();

        assert_eq!(outgoing, [custom, usage, shutdown_usage]);
        assert_eq!(pending, [buffered_warning]);
    }

    #[cfg(unix)]
    #[test]
    fn worker_theme_identity_preserves_distinct_non_utf8_arguments() {
        use clap::Parser;
        use std::ffi::{OsStr, OsString};
        use std::os::unix::ffi::OsStrExt;

        let args_for = |path: &[u8]| {
            super::super::Cli::parse_from([
                OsString::from("pi"),
                OsString::from("--theme"),
                OsStr::from_bytes(path).to_owned(),
            ])
        };
        let first = super::configuration(&args_for(b"theme-\xff.json"));
        let second = super::configuration(&args_for(b"theme-\xfe.json"));
        assert_ne!(first["theme_inputs"], second["theme_inputs"]);
    }

    #[test]
    fn rpc_phase_preserves_generation_across_lifecycle_changes() {
        let phase = super::RpcPhase::create().unwrap();
        assert_eq!(phase.snapshot(), (0, 0));
        assert_eq!(phase.begin(), 1);
        assert_eq!(phase.snapshot(), (1, 1));
        phase.set_phase(1, 2);
        assert_eq!(phase.snapshot(), (1, 2));
        phase.set_phase(1, 0);
        assert_eq!(phase.snapshot(), (1, 0));
        assert_eq!(phase.begin(), 2);
        assert_eq!(phase.snapshot(), (2, 1));
        let reserved = phase.reserve();
        assert_eq!(reserved, 3);
        assert_eq!(phase.snapshot(), (2, 1));
        let automatic = phase.begin();
        assert_eq!(automatic, 4);
        phase.set_phase(automatic, 0);
        phase.activate(reserved);
        phase.set_phase(automatic, 0);
        assert_eq!(phase.snapshot(), (3, 1));
        assert_eq!(phase.begin(), 5);
    }

    #[test]
    fn worker_bootstrap_preserves_parent_openrouter_revision_across_refreshes() {
        use crate::model_profiles::Profiles;
        let original = Profiles::default();
        let parent = original.with_openrouter_catalog(Some(&serde_json::json!({
            "openai/gpt-6.2-sol": {"maxTokens": 8192}
        }))).unwrap();
        let bootstrap = super::SettingsBootstrap {
            settings: crate::config::Settings::default(),
            openrouter_catalog: parent.openrouter_snapshot().cloned(),
            trust_registrations: Default::default(),
            project_workspace: None,
        };
        let bytes = serde_json::to_vec(&bootstrap).unwrap();
        let mut wire = (bytes.len() as u64).to_be_bytes().to_vec();
        wire.extend_from_slice(&bytes);
        let frame = super::read_settings_frame(&mut std::io::Cursor::new(wire)).unwrap();
        let newer = original.with_openrouter_catalog(Some(&serde_json::json!({}))).unwrap();
        let worker = newer.with_openrouter_catalog(frame.openrouter_catalog.as_ref()).unwrap();
        assert_ne!(parent.revision(), newer.revision());
        assert_eq!(worker.revision(), parent.revision());
        assert_eq!(newer.with_openrouter_catalog(None).unwrap().revision(), original.revision());
    }

    #[test]
    fn rpc_command_catalog_is_available_before_stdout_events() {
        let controller = super::RpcPhase::create().unwrap();
        assert!(controller.extension_commands().unwrap().is_none());

        let path = controller._file.as_ref().unwrap().path();
        let worker = super::RpcPhase::open_with_commands(path, &["send".into()]).unwrap();
        let generation = worker.begin_model_run();

        let run = controller.model_run();
        assert_eq!(run.generation, generation);
        assert!(!run.started);
        let commands = controller.extension_commands().unwrap().unwrap();
        assert!(commands.contains("send"));
        assert!(!commands.contains("unregistered"));
    }

    #[cfg(unix)]
    #[test]
    fn rpc_command_catalog_survives_unlink_after_worker_open() {
        let controller = super::RpcPhase::create().unwrap();
        let path = controller._file.as_ref().unwrap().path();
        let worker = super::RpcPhase::open_with_commands(path, &["send".into()]).unwrap();

        std::fs::remove_file(path).unwrap();
        let generation = worker.begin_model_run();

        assert_eq!(controller.model_run().generation, generation);
        let commands = controller.extension_commands().unwrap().unwrap();
        assert_eq!(
            commands,
            std::collections::BTreeSet::from(["send".to_owned()])
        );
    }

    #[test]
    fn settings_bootstrap_frame_preserves_following_input_and_rejects_invalid_lengths() {
        use std::io::Read;
        let settings = super::super::config::Settings::default();
        let bytes = serde_json::to_vec(&settings).unwrap();
        let mut wire = (bytes.len() as u64).to_be_bytes().to_vec();
        wire.extend_from_slice(&bytes);
        wire.extend_from_slice(b"next-control-line\n");
        let mut input = std::io::Cursor::new(wire);
        assert!(super::read_settings_frame(&mut input).unwrap().openrouter_catalog.is_none());
        let mut rest = String::new();
        input.read_to_string(&mut rest).unwrap();
        assert_eq!(rest, "next-control-line\n");
        assert!(
            super::read_settings_frame(&mut std::io::Cursor::new(u64::MAX.to_be_bytes())).is_err()
        );
        assert!(
            super::read_settings_frame(&mut std::io::Cursor::new(100_u64.to_be_bytes())).is_err()
        );
    }
    use clap::Parser;

    #[cfg(unix)]
    pub(crate) fn test_worker(
        args: &super::Cli,
        mut child: super::Child,
        events: super::Receiver<super::Value>,
    ) -> super::Worker {
        let stdin = child.stdin.take();
        super::Worker {
            compacting: false,
            bashing: false,
            steering_mode: pi_rs::QueueMode::All,
            follow_up_mode: pi_rs::QueueMode::All,
            session: args.session.clone(),
            busy: false,
            rpc_phase: None,
            rpc_submitted_operation: 0,
            rpc_pending_submission: None,
            rpc_settled_operation: 0,
            persistent: true,
            prompt_shutdown: false,
            shutdown: None,
            configuration: super::configuration(args),
            model_profiles: args.model_profiles.clone(),
            child,
            stdin,
            events,
            pending_events: Vec::new(),
            awaited_transition: None,
            chrome_renderers: [None; 2],
            pending_widget_renders: Default::default(),
            pending_chrome_renders: [None; 2],
            pending_theme_requests: Default::default(),
            extension_sources: Default::default(),
            extension_commands: Default::default(),
            message_renderer_types: Default::default(),
            markdown_transformers: false,
            custom_markdown_transformers: false,
            entry_renderer_types: Default::default(),
            tool_rendering: false,
            settings_snapshot: args.settings.clone(),
            workspace: args.workspace.clone(),
            trusted: args.trusted,
            readers: Vec::new(),
            refresh_barrier: tempfile::NamedTempFile::new().unwrap(),
        }
    }

    #[cfg(unix)]
    #[test]
    fn worker_shutdown_collects_late_retry_response_once() {
        use super::{BufRead, BufReader, Command, Stdio, Value, json, mpsc};

        let args = super::Cli::parse_from(["pi", "--offline"]);
        let mut child = Command::new("sh")
            .args([
                "-c",
                r#"read -r abort && read -r shutdown || exit 1
case "$abort" in *'"type":"abort_retry"'*) ;; *) exit 1 ;; esac
case "$shutdown" in *'"type":"shutdown"'*) ;; *) exit 1 ;; esac
printf '%s\n' '{"type":"agent_settled","aborted":true}' \
    '{"type":"response","command":"abort_retry","id":"late","success":true}'
"#,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = child.stdout.take().unwrap();
        let (sender, events) = mpsc::channel();
        let early = json!({"type":"response","command":"abort_retry","id":"early","success":true});
        sender.send(early.clone()).unwrap();
        let mut worker = test_worker(&args, child, events);
        worker.readers.push(std::thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let event = serde_json::from_str::<Value>(&line.unwrap()).unwrap();
                sender.send(event).unwrap();
            }
        }));

        assert_eq!(worker.drain_events(), [early]);
        worker
            .send(json!({"type":"abort_retry","id":"late"}))
            .unwrap();
        // The fixture produces the late reply only after reading shutdown.
        assert_eq!(
            worker.shutdown_responses("abort_retry"),
            [json!({"type":"response","command":"abort_retry","id":"late","success":true})]
        );
    }

    #[cfg(unix)]
    #[test]
    fn rpc_transition_wait_and_worker_shutdown_respond_to_cancellation() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
            mpsc,
        };
        use std::time::{Duration, Instant};
        let root = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.session = root.path().join("session.jsonl");
        let child = std::process::Command::new("sleep")
            .arg("30")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let (sender, events) = mpsc::channel();
        let mut worker = test_worker(&args, child, events);
        worker.rpc_pending_submission = Some(1);
        worker.observe_rpc_settlement(2);
        assert!(worker.operation_busy());
        worker.observe_rpc_settlement(1);
        assert!(!worker.operation_busy());

        let cancelled = Arc::new(AtomicBool::new(false));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let flag = cancelled.clone();
            let task = tokio::task::spawn_blocking(move || {
                let _sender = sender;
                let mut slot = Some(worker);
                let result = super::Worker::check_session_transition_cancellable(
                    Some(&flag),
                    Some(&mut slot),
                    &args,
                    pi_rs::BeforeSessionTransition::Switch {
                        reason: pi_rs::SessionSwitchReason::New,
                        target_session_file: None,
                    },
                );
                assert!(matches!(result, Err(pi_rs::Error::Cancelled)));
            });
            tokio::time::sleep(Duration::from_millis(150)).await;
            cancelled.store(true, Ordering::SeqCst);
            drop(task);
        });
        let start = Instant::now();
        drop(runtime);
        assert!(
            start.elapsed() < Duration::from_secs(4),
            "RPC transition delayed runtime shutdown"
        );
    }

    #[test]
    fn process_shutdown_waits_for_detached_refresh() {
        use std::sync::mpsc;
        use std::time::Duration;
        let active = super::refresh_barrier().unwrap();
        let (sender, receiver) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let _shutdown = super::stop_new_refreshes();
            sender.send(()).unwrap();
        });
        assert!(receiver.recv_timeout(Duration::from_millis(150)).is_err());
        drop(active);
        receiver.recv_timeout(Duration::from_secs(3)).unwrap();
        waiter.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn worker_teardown_waits_for_refresh_barrier_after_grace() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        let barrier = tempfile::NamedTempFile::new().unwrap();
        let held = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(barrier.path())
            .unwrap();
        held.lock().unwrap();
        let mut child = std::process::Command::new("sleep")
            .arg("10")
            .spawn()
            .unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            super::terminate_after_grace(&mut child, barrier.as_file(), Instant::now());
            done_tx.send(()).unwrap();
        });
        assert!(done_rx.recv_timeout(Duration::from_millis(150)).is_err());
        held.unlock().unwrap();
        done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        waiter.join().unwrap();
    }

    #[tokio::test]
    async fn worker_teardown_waits_for_child_anthropic_refresh_to_persist() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Reap(std::process::Child);
        impl Drop for Reap {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        std::fs::write(&path, serde_json::json!({"anthropic":{"type":"oauth","access":"old","refresh":"old-refresh","expires":0}}).to_string()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let barrier = tempfile::NamedTempFile::new().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "anthropic_auth::tests::share_barrier_refresh_fixture",
                "--nocapture",
            ])
            .env("PI_RS_TEST_SHARE_BARRIER_AUTH", &path)
            .env(
                "PI_RS_TEST_SHARE_BARRIER_URL",
                format!("http://{}/v1/oauth/token", listener.local_addr().unwrap()),
            )
            .env(super::REFRESH_BARRIER_ENV, barrier.path())
            .env("PI_RS_TEST_PAUSE_AUTH_UNLOCK", dir.path())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let mut release = child.stdin.take().unwrap();
        let mut child = Reap(child);
        let (mut socket, _) =
            tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
                .await
                .unwrap()
                .unwrap();
        let request = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut bytes = Vec::new();
            let mut buffer = [0; 4096];
            loop {
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
                if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&bytes[..end]);
                    let length: usize = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length: ")
                                .map(|value| value.parse().unwrap())
                        })
                        .unwrap();
                    if bytes.len() >= end + 4 + length {
                        break bytes[end + 4..].to_vec();
                    }
                }
            }
        })
        .await
        .unwrap();
        let request: serde_json::Value = serde_json::from_slice(&request).unwrap();
        assert_eq!(request["refresh_token"], "old-refresh");
        let body = r#"{"access_token":"new-access","refresh_token":"rotated","expires_in":3600}"#;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !dir.path().join("unlock-entered").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let probe = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(barrier.path())
            .unwrap();
        assert!(
            matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
            "worker barrier was released before auth unlock"
        );
        let mut termination = tokio::task::spawn_blocking(move || {
            super::terminate_after_grace(
                &mut child.0,
                barrier.as_file(),
                std::time::Instant::now(),
            );
            child.0.wait().unwrap()
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(150), &mut termination)
                .await
                .is_err(),
            "worker terminated before releasing the auth lock"
        );
        std::io::Write::write_all(&mut release, b"x").unwrap();
        drop(release);
        let status = tokio::time::timeout(std::time::Duration::from_secs(15), termination)
            .await
            .unwrap()
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(libc::SIGKILL));
        }
        #[cfg(windows)]
        assert_eq!(status.code(), Some(1));
        let guard = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            super::super::auth_lock::acquire_async(&path),
        )
        .await
        .unwrap()
        .unwrap();
        let stored = super::super::config::read_object_unlocked(&path).unwrap();
        assert_eq!(stored["anthropic"]["access"], "new-access");
        assert_eq!(stored["anthropic"]["refresh"], "rotated");
        drop(guard);
    }

    #[test]
    fn queue_mode_uses_current_branch_even_when_session_is_locked() {
        let root = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.session = root.path().join("session.jsonl");
        let mut session = pi_rs::Session::open(&args.session).unwrap();
        session
            .set_queue_mode(pi_rs::InputKind::Steer, pi_rs::QueueMode::All)
            .unwrap();
        assert_eq!(
            super::session_queue_mode(&args, pi_rs::InputKind::Steer).unwrap(),
            pi_rs::QueueMode::All
        );
        assert_eq!(
            super::session_queue_mode(&args, pi_rs::InputKind::FollowUp).unwrap(),
            pi_rs::QueueMode::OneAtATime
        );
    }
}
