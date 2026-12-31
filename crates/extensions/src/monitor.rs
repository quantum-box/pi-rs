//! A Claude Code `Monitor`-style background watcher for pi-rs.
//!
//! The `monitor` tool starts a shell command through a spool directory shared
//! with the session service. The service runs the command, batches output
//! lines and sends them to the open terminal session as extension user
//! messages. Watches end at their deadline, when the command exits, or when
//! the model stops them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pi_rs_core::{
    Extension, ExtensionResult, Outcome, SessionAction, SessionServiceHost, Tool, ToolContext,
    ToolSpec,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Child;
use tokio::sync::mpsc;

use crate::SESSION_FILE_ENV;

const DEFAULT_TIMEOUT_MS: u64 = 5 * 60 * 1000;
const MIN_TIMEOUT_MS: u64 = 1_000;
const MAX_TIMEOUT_MS: u64 = 30 * 60 * 1000;
const MAX_MONITORS: usize = 16;
const MAX_COMMAND_BYTES: usize = 32 * 1024;
const MAX_DESCRIPTION_BYTES: usize = 512;
const MAX_LINE_BYTES: usize = 4 * 1024;
const FLUSH_BYTES: usize = 2 * 1024;
const HEARTBEAT_FRESH: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_millis(100);
const READER_GRACE_MS: u64 = 1_000;

static REQUEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Native extension entry point. Load the example executable built from this
/// crate; it needs the terminal session service to deliver monitor events.
pub struct Monitor;

#[async_trait::async_trait]
impl Extension for Monitor {
    fn id(&self) -> &str {
        "monitor"
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(MonitorTool)]
    }

    fn handles_session_service(&self) -> bool {
        true
    }

    async fn session_service(&self, host: SessionServiceHost) -> ExtensionResult<()> {
        run_service(host).await
    }
}

struct MonitorTool;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    #[serde(default = "default_action")]
    action: String,
    command: Option<String>,
    description: Option<String>,
    id: Option<String>,
    timeout_ms: Option<u64>,
}

fn default_action() -> String {
    "start".into()
}

#[async_trait::async_trait]
impl Tool for MonitorTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "monitor".into(),
            description: "Watch a shell command in the background. Each output line is delivered back to you as a message while the interactive session stays open, so you can react to logs, CI jobs, file changes, or long-running scripts. The watch ends at timeout_ms (default 300000, maximum 1800000) or when the command exits. Use action=stop with an id to stop a watch early, or action=list to inspect active watches.".into(),
            parameters: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["start", "stop", "list"],
                        "default": "start",
                        "description": "start (default), stop, or list monitors"
                    },
                    "command": {
                        "type": "string",
                        "description": "Shell command to run for action=start"
                    },
                    "description": {
                        "type": "string",
                        "description": "Short label shown on monitor messages"
                    },
                    "id": {
                        "type": "string",
                        "description": "Monitor id for action=stop"
                    },
                    "timeout_ms": {
                        "type": "integer",
                        "minimum": 1000,
                        "maximum": 1800000,
                        "default": 300000,
                        "description": "Deadline for the watch in milliseconds"
                    }
                }
            }),
        }
    }

    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        let session = match std::env::var_os(SESSION_FILE_ENV) {
            Some(path) if !path.is_empty() => PathBuf::from(path),
            _ => {
                return Outcome::Failed(format!(
                    "monitor requires {SESSION_FILE_ENV}; load this extension in an interactive pi-rs session"
                ));
            }
        };
        let operation = context.operation_id.to_string().replace('-', "");
        invoke_at(arguments, &operation, &session)
    }
}

fn invoke_at(arguments: Value, operation: &str, session: &Path) -> Outcome {
    let arguments: Arguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    let spool = spool_dir(session);
    match arguments.action.as_str() {
        "list" => {
            let status = read_status(&spool);
            Outcome::Succeeded(
                json!({
                    "monitors": status.monitors,
                })
                .to_string(),
            )
        }
        "stop" => {
            let Some(id) = arguments.id.filter(|id| !id.trim().is_empty()) else {
                return Outcome::Failed("action=stop requires id".into());
            };
            if id.len() > 128 {
                return Outcome::Failed("monitor id is too long".into());
            }
            if !service_alive(&spool) {
                return Outcome::Failed(no_service_message());
            }
            match write_request(&spool, &Request::Stop { id: id.clone() }) {
                Ok(()) => {
                    Outcome::Succeeded(json!({"id": id, "status": "stop_requested"}).to_string())
                }
                Err(error) => Outcome::Failed(format!("could not stop monitor: {error}")),
            }
        }
        "start" => {
            let Some(command) = arguments.command else {
                return Outcome::Failed("action=start requires command".into());
            };
            if command.trim().is_empty() {
                return Outcome::Failed("monitor command must not be empty".into());
            }
            if command.len() > MAX_COMMAND_BYTES {
                return Outcome::Failed(format!(
                    "monitor command exceeds {MAX_COMMAND_BYTES} bytes"
                ));
            }
            let description = arguments.description;
            if description
                .as_deref()
                .is_some_and(|description| description.len() > MAX_DESCRIPTION_BYTES)
            {
                return Outcome::Failed(format!(
                    "monitor description exceeds {MAX_DESCRIPTION_BYTES} bytes"
                ));
            }
            let timeout_ms = arguments
                .timeout_ms
                .unwrap_or(DEFAULT_TIMEOUT_MS)
                .clamp(MIN_TIMEOUT_MS, MAX_TIMEOUT_MS);
            if !service_alive(&spool) {
                return Outcome::Failed(no_service_message());
            }
            let status = read_status(&spool);
            if status.monitors.len() >= MAX_MONITORS {
                return Outcome::Failed(format!("at most {MAX_MONITORS} monitors can run at once"));
            }
            let base = format!("mon-{}", &operation[..operation.len().min(12)]);
            let mut id = base.clone();
            let mut suffix = 1;
            while status.monitors.iter().any(|monitor| monitor.id == id) {
                id = format!("{base}-{suffix}");
                suffix += 1;
            }
            let cwd = std::env::current_dir()
                .ok()
                .map(|path| path.to_string_lossy().into_owned());
            let request = Request::Start {
                id: id.clone(),
                command,
                description: description.clone(),
                timeout_ms,
                cwd,
            };
            match write_request(&spool, &request) {
                Ok(()) => Outcome::Succeeded(
                    json!({
                        "id": id,
                        "status": "started",
                        "timeout_ms": timeout_ms,
                        "description": description,
                    })
                    .to_string(),
                ),
                Err(error) => Outcome::Failed(format!("could not start monitor: {error}")),
            }
        }
        other => Outcome::Failed(format!("unknown monitor action: {other}")),
    }
}

fn no_service_message() -> String {
    "monitor session service is not running; load this extension in interactive terminal mode"
        .into()
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum Request {
    Start {
        id: String,
        command: String,
        #[serde(default)]
        description: Option<String>,
        timeout_ms: u64,
        #[serde(default)]
        cwd: Option<String>,
    },
    Stop {
        id: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
struct MonitorStatus {
    id: String,
    command: String,
    #[serde(default)]
    description: Option<String>,
    pid: Option<u32>,
    started_ms: u64,
    deadline_ms: u64,
}

#[derive(Default, Serialize, Deserialize)]
struct Status {
    #[serde(default)]
    monitors: Vec<MonitorStatus>,
}

fn read_status(spool: &Path) -> Status {
    std::fs::read(spool.join("status.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn write_request(spool: &Path, request: &Request) -> std::io::Result<()> {
    let inbox = spool.join("inbox");
    create_private_dir(&inbox)?;
    let sequence = REQUEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let name = format!("{:020}-{:020}.json", now_ms(), sequence);
    let bytes = serde_json::to_vec(request).map_err(std::io::Error::other)?;
    write_atomic(&inbox.join(name), &bytes)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn user_part() -> u32 {
    #[cfg(unix)]
    // SAFETY: getuid has no preconditions and cannot fail.
    unsafe {
        libc::getuid()
    }
    #[cfg(not(unix))]
    {
        0
    }
}

fn spool_dir(session: &Path) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(session.as_os_str().as_encoded_bytes());
    let digest = hasher.finalize();
    let hash: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    std::env::temp_dir()
        .join(format!("pi-rs-monitor-{}", user_part()))
        .join(hash)
}

fn create_private_dir(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        create_private_dir(parent)?;
    }
    let sequence = REQUEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let temporary = path.with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), sequence));
    std::fs::write(&temporary, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(&temporary, path)
}

fn service_alive(spool: &Path) -> bool {
    let metadata = match std::fs::metadata(spool.join("heartbeat")) {
        Ok(metadata) => metadata,
        Err(_) => return false,
    };
    metadata
        .modified()
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .is_some_and(|elapsed| elapsed <= HEARTBEAT_FRESH)
}

struct Running {
    command: String,
    description: Option<String>,
    timeout_ms: u64,
    started_ms: u64,
    deadline_ms: u64,
    child: Child,
    pid: Option<u32>,
    readers: Vec<tokio::task::JoinHandle<()>>,
    exit: Option<std::process::ExitStatus>,
    exit_error: Option<String>,
    exited_at_ms: Option<u64>,
}

struct LineEvent {
    id: String,
    text: String,
}

async fn run_service(host: SessionServiceHost) -> ExtensionResult<()> {
    let SessionServiceHost {
        mut events,
        actions,
    } = host;
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<LineEvent>();
    let mut spool: Option<PathBuf> = None;
    let mut monitors: HashMap<String, Running> = HashMap::new();
    let mut buffers: HashMap<String, String> = HashMap::new();
    let mut action_id = 1u64;
    let mut last_status = String::new();
    let mut ticker = tokio::time::interval(TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            event = events.recv() => match event {
                Some(event) => {
                    if event["type"] == "session_opened"
                        && let Some(path) = event["path"].as_str()
                    {
                        cleanup(&mut monitors, spool.as_deref());
                        buffers.clear();
                        let dir = spool_dir(Path::new(path));
                        if init_spool(&dir).is_ok() {
                            spool = Some(dir);
                        } else {
                            spool = None;
                        }
                        last_status.clear();
                    }
                }
                None => break,
            },
            Some(line) = line_rx.recv() => {
                let text = truncate_line(&line.text);
                let buffer = buffers.entry(line.id.clone()).or_default();
                if !buffer.is_empty() {
                    buffer.push('\n');
                }
                buffer.push_str(&text);
                if buffer.len() >= FLUSH_BYTES {
                    flush_one(&line.id, &mut buffers, &monitors, &actions, &mut action_id);
                }
            }
            _ = ticker.tick() => {
                if let Some(dir) = spool.as_deref() {
                    poll_inbox(
                        dir,
                        &mut monitors,
                        &mut buffers,
                        &actions,
                        &mut action_id,
                        &line_tx,
                    );
                    check_monitors(
                        &mut monitors,
                        &mut buffers,
                        &actions,
                        &mut action_id,
                    );
                    flush_all(&mut buffers, &monitors, &actions, &mut action_id);
                    let status = serialize_status(&monitors);
                    if status != last_status {
                        let _ = write_atomic(&dir.join("status.json"), status.as_bytes());
                        last_status = status;
                    }
                    let _ = write_atomic(&dir.join("heartbeat"), b"");
                }
            }
        }
    }
    cleanup(&mut monitors, spool.as_deref());
    Ok(())
}

fn init_spool(dir: &Path) -> std::io::Result<()> {
    create_private_dir(dir)?;
    let inbox = dir.join("inbox");
    create_private_dir(&inbox)?;
    if let Ok(entries) = std::fs::read_dir(&inbox) {
        for entry in entries.flatten() {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    let _ = std::fs::remove_file(dir.join("status.json"));
    write_atomic(&dir.join("heartbeat"), b"")
}

fn cleanup(monitors: &mut HashMap<String, Running>, spool: Option<&Path>) {
    for (_, mut monitor) in monitors.drain() {
        kill_monitor(&mut monitor);
    }
    if let Some(dir) = spool {
        let _ = std::fs::remove_dir_all(dir);
    }
}

fn serialize_status(monitors: &HashMap<String, Running>) -> String {
    let mut rows: Vec<MonitorStatus> = monitors
        .iter()
        .map(|(id, monitor)| MonitorStatus {
            id: id.clone(),
            command: monitor.command.clone(),
            description: monitor.description.clone(),
            pid: monitor.pid,
            started_ms: monitor.started_ms,
            deadline_ms: monitor.deadline_ms,
        })
        .collect();
    rows.sort_by(|left, right| left.id.cmp(&right.id));
    serde_json::to_string(&Status { monitors: rows }).unwrap_or_else(|_| "{\"monitors\":[]}".into())
}

fn poll_inbox(
    dir: &Path,
    monitors: &mut HashMap<String, Running>,
    buffers: &mut HashMap<String, String>,
    actions: &mpsc::UnboundedSender<SessionAction>,
    action_id: &mut u64,
    line_tx: &mpsc::UnboundedSender<LineEvent>,
) {
    let inbox = dir.join("inbox");
    let mut paths: Vec<PathBuf> = match std::fs::read_dir(&inbox) {
        Ok(entries) => entries
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "json")
            })
            .collect(),
        Err(_) => return,
    };
    paths.sort();
    for path in paths {
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(_) => continue,
        };
        let _ = std::fs::remove_file(&path);
        let request: Request = match serde_json::from_slice(&bytes) {
            Ok(request) => request,
            Err(_) => continue,
        };
        match request {
            Request::Start {
                id,
                command,
                description,
                timeout_ms,
                cwd,
            } => start_monitor(
                id,
                command,
                description,
                timeout_ms,
                cwd,
                monitors,
                buffers,
                actions,
                action_id,
                line_tx,
            ),
            Request::Stop { id } => stop_monitor(&id, monitors, buffers, actions, action_id),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn start_monitor(
    id: String,
    command: String,
    description: Option<String>,
    timeout_ms: u64,
    cwd: Option<String>,
    monitors: &mut HashMap<String, Running>,
    buffers: &mut HashMap<String, String>,
    actions: &mpsc::UnboundedSender<SessionAction>,
    action_id: &mut u64,
    line_tx: &mpsc::UnboundedSender<LineEvent>,
) {
    let label = header(&id, description.as_deref());
    if monitors.len() >= MAX_MONITORS {
        send_action(
            actions,
            format!("{label} not started: at most {MAX_MONITORS} monitors can run at once"),
            action_id,
        );
        return;
    }
    if monitors.contains_key(&id) {
        send_action(
            actions,
            format!("{label} not started: id is already active"),
            action_id,
        );
        return;
    }
    let mut command_builder = tokio::process::Command::new(shell());
    command_builder.arg(shell_flag()).arg(&command);
    command_builder
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(cwd) = cwd.filter(|cwd| !cwd.is_empty()) {
        command_builder.current_dir(cwd);
    }
    #[cfg(unix)]
    command_builder.process_group(0);
    let mut child = match command_builder.spawn() {
        Ok(child) => child,
        Err(error) => {
            send_action(
                actions,
                format!("{label} failed to start: {error}"),
                action_id,
            );
            return;
        }
    };
    let pid = child.id();
    let mut readers = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        readers.push(tokio::spawn(read_stream(
            id.clone(),
            stdout,
            line_tx.clone(),
        )));
    }
    if let Some(stderr) = child.stderr.take() {
        readers.push(tokio::spawn(read_stream(
            id.clone(),
            stderr,
            line_tx.clone(),
        )));
    }
    let started_ms = now_ms();
    monitors.insert(
        id.clone(),
        Running {
            command,
            description,
            timeout_ms,
            started_ms,
            deadline_ms: started_ms.saturating_add(timeout_ms),
            child,
            pid,
            readers,
            exit: None,
            exit_error: None,
            exited_at_ms: None,
        },
    );
    buffers.entry(id.clone()).or_default();
}

fn stop_monitor(
    id: &str,
    monitors: &mut HashMap<String, Running>,
    buffers: &mut HashMap<String, String>,
    actions: &mpsc::UnboundedSender<SessionAction>,
    action_id: &mut u64,
) {
    let Some(description) = monitors.get(id).map(|monitor| monitor.description.clone()) else {
        send_action(
            actions,
            format!("{} is not running", header(id, None)),
            action_id,
        );
        return;
    };
    let label = header(id, description.as_deref());
    flush_one(id, buffers, monitors, actions, action_id);
    let Some(mut monitor) = monitors.remove(id) else {
        return;
    };
    kill_monitor(&mut monitor);
    send_action(actions, format!("{label} stopped by request"), action_id);
}

fn check_monitors(
    monitors: &mut HashMap<String, Running>,
    buffers: &mut HashMap<String, String>,
    actions: &mpsc::UnboundedSender<SessionAction>,
    action_id: &mut u64,
) {
    let now = now_ms();
    let ids: Vec<String> = monitors.keys().cloned().collect();
    for id in ids {
        let (finished, timed_out) = {
            let Some(monitor) = monitors.get_mut(&id) else {
                continue;
            };
            if monitor.exit.is_none() && monitor.exit_error.is_none() {
                match monitor.child.try_wait() {
                    Ok(Some(status)) => {
                        monitor.exit = Some(status);
                        monitor.exited_at_ms = Some(now);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        monitor.exit_error = Some(error.to_string());
                        monitor.exited_at_ms = Some(now);
                    }
                }
            }
            let readers_done = monitor.readers.iter().all(|reader| reader.is_finished());
            let grace_elapsed = monitor
                .exited_at_ms
                .is_some_and(|exited| now.saturating_sub(exited) >= READER_GRACE_MS);
            let exited = monitor.exit.is_some() || monitor.exit_error.is_some();
            if exited && !readers_done && grace_elapsed {
                for reader in &monitor.readers {
                    reader.abort();
                }
            }
            (
                exited && (readers_done || grace_elapsed),
                now >= monitor.deadline_ms,
            )
        };
        if finished {
            let label = monitors
                .get(&id)
                .map(|monitor| header(&id, monitor.description.as_deref()))
                .unwrap_or_else(|| header(&id, None));
            flush_one(&id, buffers, monitors, actions, action_id);
            let Some(monitor) = monitors.remove(&id) else {
                continue;
            };
            for reader in &monitor.readers {
                reader.abort();
            }
            let notice = if let Some(error) = monitor.exit_error {
                format!("{label} process status unavailable: {error}")
            } else if let Some(status) = monitor.exit {
                format!("{label} exited with {status}")
            } else {
                format!("{label} ended")
            };
            send_action(actions, notice, action_id);
        } else if timed_out {
            let label = monitors
                .get(&id)
                .map(|monitor| header(&id, monitor.description.as_deref()))
                .unwrap_or_else(|| header(&id, None));
            flush_one(&id, buffers, monitors, actions, action_id);
            let Some(mut monitor) = monitors.remove(&id) else {
                continue;
            };
            let timeout_ms = monitor.timeout_ms;
            kill_monitor(&mut monitor);
            send_action(
                actions,
                format!("{label} stopped after {timeout_ms} ms deadline"),
                action_id,
            );
        }
    }
}

fn kill_monitor(monitor: &mut Running) {
    #[cfg(unix)]
    if let Some(pid) = monitor.child.id() {
        // SAFETY: the child was spawned as its own process-group leader.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    let _ = monitor.child.start_kill();
    for reader in &monitor.readers {
        reader.abort();
    }
    let _ = monitor.child.try_wait();
}

async fn read_stream<R: AsyncRead + Unpin>(
    id: String,
    stream: R,
    sender: mpsc::UnboundedSender<LineEvent>,
) {
    let mut reader = BufReader::new(stream);
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        match reader.read_until(b'\n', &mut buffer).await {
            Ok(0) => break,
            Ok(_) => {
                while buffer
                    .last()
                    .is_some_and(|byte| *byte == b'\n' || *byte == b'\r')
                {
                    buffer.pop();
                }
                let text = String::from_utf8_lossy(&buffer).into_owned();
                if sender
                    .send(LineEvent {
                        id: id.clone(),
                        text,
                    })
                    .is_err()
                {
                    break;
                }
            }
            Err(_) => break,
        }
    }
}

fn shell() -> &'static str {
    #[cfg(windows)]
    {
        "cmd"
    }
    #[cfg(not(windows))]
    {
        "sh"
    }
}

fn shell_flag() -> &'static str {
    #[cfg(windows)]
    {
        "/C"
    }
    #[cfg(not(windows))]
    {
        "-c"
    }
}

fn header(id: &str, description: Option<&str>) -> String {
    match description.filter(|description| !description.trim().is_empty()) {
        Some(description) => {
            let description: String = description
                .chars()
                .map(|character| {
                    if character.is_control() {
                        ' '
                    } else {
                        character
                    }
                })
                .take(160)
                .collect();
            format!("[monitor {id}: {}]", description.trim())
        }
        None => format!("[monitor {id}]"),
    }
}

fn truncate_line(text: &str) -> String {
    if text.len() <= MAX_LINE_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_LINE_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{} …[truncated]", &text[..end])
}

fn flush_one(
    id: &str,
    buffers: &mut HashMap<String, String>,
    monitors: &HashMap<String, Running>,
    actions: &mpsc::UnboundedSender<SessionAction>,
    action_id: &mut u64,
) {
    let Some(text) = buffers.remove(id) else {
        return;
    };
    if text.trim().is_empty() {
        return;
    }
    let description = monitors
        .get(id)
        .and_then(|monitor| monitor.description.as_deref());
    let content = format!("{}\n{text}", header(id, description));
    send_action(actions, content, action_id);
}

fn flush_all(
    buffers: &mut HashMap<String, String>,
    monitors: &HashMap<String, Running>,
    actions: &mpsc::UnboundedSender<SessionAction>,
    action_id: &mut u64,
) {
    let ids: Vec<String> = buffers.keys().cloned().collect();
    for id in ids {
        flush_one(&id, buffers, monitors, actions, action_id);
    }
}

fn send_action(
    actions: &mpsc::UnboundedSender<SessionAction>,
    content: String,
    action_id: &mut u64,
) {
    let id = *action_id;
    *action_id = action_id.saturating_add(1);
    let _ = actions.send(SessionAction::SendUserMessage {
        id: json!(id),
        content,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn wait_until(mut ready: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while !ready() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for monitor"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[test]
    fn tool_actions_validate_and_require_the_session_service() {
        let root = tempfile::tempdir().unwrap();
        let session = root.path().join("session.jsonl");
        let outcome = invoke_at(
            json!({"action":"start","command":"echo hi"}),
            "abc123",
            &session,
        );
        assert!(matches!(outcome, Outcome::Failed(message) if message.contains("session service")));
        let outcome = invoke_at(
            json!({"action":"start","command":"   "}),
            "abc123",
            &session,
        );
        assert!(matches!(outcome, Outcome::Failed(message) if message.contains("empty")));
        let outcome = invoke_at(json!({"action":"stop"}), "abc123", &session);
        assert!(matches!(outcome, Outcome::Failed(message) if message.contains("requires id")));
    }

    #[test]
    fn headers_and_lines_are_bounded_and_single_line() {
        let header = header("mon-1", Some("build\nlog"));
        assert_eq!(header, "[monitor mon-1: build log]");
        let long = "x".repeat(MAX_LINE_BYTES + 100);
        let truncated = truncate_line(&long);
        assert!(truncated.ends_with("…[truncated]"));
        assert!(truncated.len() < long.len());
    }

    #[tokio::test]
    async fn service_streams_output_ends_on_exit_and_cleans_up() {
        let root = tempfile::tempdir().unwrap();
        let session = root.path().join("session.jsonl");
        let spool = spool_dir(&session);
        let _ = std::fs::remove_dir_all(&spool);
        let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (action_tx, mut action_rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(run_service(SessionServiceHost {
            events: event_rx,
            actions: action_tx,
        }));
        event_tx
            .send(json!({"type":"session_opened","path":session}))
            .unwrap();
        wait_until(|| service_alive(&spool)).await;
        let outcome = invoke_at(
            json!({
                "action":"start",
                "command":"printf 'hello\\nworld\\n'; sleep 0.2; printf 'bye\\n'",
                "description":"demo",
                "timeout_ms":5000
            }),
            "monitorstart1",
            &session,
        );
        let Outcome::Succeeded(started) = outcome else {
            panic!("start failed: {outcome:?}");
        };
        let started: Value = serde_json::from_str(&started).unwrap();
        let id = started["id"].as_str().unwrap().to_owned();
        let mut contents = Vec::new();
        wait_until(|| {
            while let Ok(action) = action_rx.try_recv() {
                if let SessionAction::SendUserMessage { content, .. } = action {
                    contents.push(content);
                }
            }
            contents.iter().any(|content| content.contains("bye"))
                && contents.iter().any(|content| content.contains("exited"))
        })
        .await;
        let joined = contents.join("\n");
        assert!(joined.contains(&format!("[monitor {id}: demo]")));
        assert!(joined.contains("hello"));
        assert!(joined.contains("world"));
        assert!(joined.contains("bye"));
        assert!(joined.contains("exited with"));
        drop(event_tx);
        task.await.unwrap().unwrap();
        assert!(!spool.exists());
    }

    #[tokio::test]
    async fn service_stops_a_running_monitor_and_lists_it() {
        let root = tempfile::tempdir().unwrap();
        let session = root.path().join("session.jsonl");
        let spool = spool_dir(&session);
        let _ = std::fs::remove_dir_all(&spool);
        let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (action_tx, mut action_rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(run_service(SessionServiceHost {
            events: event_rx,
            actions: action_tx,
        }));
        event_tx
            .send(json!({"type":"session_opened","path":session}))
            .unwrap();
        wait_until(|| service_alive(&spool)).await;
        let Outcome::Succeeded(started) = invoke_at(
            json!({"command":"sleep 30","timeout_ms":60000}),
            "monitorstop1",
            &session,
        ) else {
            panic!("start failed");
        };
        let started: Value = serde_json::from_str(&started).unwrap();
        let id = started["id"].as_str().unwrap().to_owned();
        wait_until(|| read_status(&spool).monitors.iter().any(|row| row.id == id)).await;
        let Outcome::Succeeded(list) = invoke_at(json!({"action":"list"}), "list1", &session)
        else {
            panic!("list failed");
        };
        assert!(list.contains(&id));
        let Outcome::Succeeded(_) =
            invoke_at(json!({"action":"stop","id":id}), "monitorstop2", &session)
        else {
            panic!("stop failed");
        };
        let mut stopped = false;
        wait_until(|| {
            while let Ok(action) = action_rx.try_recv() {
                if let SessionAction::SendUserMessage { content, .. } = action
                    && content.contains("stopped by request")
                {
                    stopped = true;
                }
            }
            stopped
        })
        .await;
        wait_until(|| read_status(&spool).monitors.is_empty()).await;
        drop(event_tx);
        task.await.unwrap().unwrap();
    }
}
