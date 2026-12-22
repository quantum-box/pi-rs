//! `--mode acp`: an Agent Client Protocol (version 1) agent on stdio.
//!
//! Each ACP session owns one `--mode rpc` child of this executable, so prompts,
//! tools, models and persistence behave exactly as they do over RPC. This module
//! only translates between the two protocols. Stdout carries ACP messages only.
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use pi_rs::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

pub(super) mod permission;

const PROTOCOL_VERSION: u64 = 1;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(80);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const INTERNAL_ERROR: i64 = -32603;
const RESOURCE_NOT_FOUND: i64 = -32002;

type Failure = (i64, String);

/// Serialized writer for the client. Sends never block the session pumps.
#[derive(Clone)]
struct Client {
    /// `None` tells the writer that the connection is over.
    output: std::sync::mpsc::Sender<Option<Value>>,
    next_request: Arc<AtomicU64>,
}

impl Client {
    fn send(&self, message: Value) {
        // A closed client is noticed by the stdin reader.
        let _ = self.output.send(Some(message));
    }

    fn respond(&self, id: &Value, result: std::result::Result<Value, Failure>) {
        self.send(match result {
            Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
            Err((code, message)) => {
                json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
            }
        });
    }

    fn update(&self, session: &str, update: Value) {
        self.send(json!({
            "jsonrpc":"2.0","method":"session/update",
            "params":{"sessionId":session,"update":update}
        }));
    }
}

/// The prompt request that has not been answered yet.
struct Turn {
    request: Value,
    rpc_id: String,
    abort_id: Option<String>,
    cancelled: bool,
    failed: bool,
    stop_reason: Option<String>,
    error: Option<String>,
}

struct ToolCall {
    name: String,
    args: Value,
    /// Edit previews stay visible after the tool finishes.
    has_diff: bool,
}

struct Permission {
    ui_id: Value,
    call_id: String,
    tool: String,
}

#[derive(Default)]
struct State {
    turn: Option<Turn>,
    calls: HashMap<String, ToolCall>,
    /// Native operation IDs, which the pre-tool hook sees, to model call IDs.
    operations: HashMap<String, String>,
    permissions: HashMap<u64, Permission>,
    always_allowed: HashSet<String>,
    context_window: Option<u64>,
    message: Option<Uuid>,
    prompted: bool,
}

struct Session {
    id: String,
    cwd: PathBuf,
    input: Mutex<Option<mpsc::UnboundedSender<Value>>>,
    pending: Mutex<HashMap<String, oneshot::Sender<Value>>>,
    child: tokio::sync::Mutex<Child>,
    next_rpc: AtomicU64,
    state: Mutex<State>,
    /// Remove this file on close if no prompt was ever sent.
    unused_file: Mutex<Option<PathBuf>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Session {
    fn rpc_id(&self) -> String {
        format!("acp-{}", self.next_rpc.fetch_add(1, Ordering::Relaxed))
    }

    fn write(&self, command: Value) -> bool {
        lock(&self.input)
            .as_ref()
            .is_some_and(|input| input.send(command).is_ok())
    }

    async fn call(&self, mut command: Value) -> std::result::Result<Value, Failure> {
        let id = self.rpc_id();
        command["id"] = json!(id);
        let (sender, receiver) = oneshot::channel();
        lock(&self.pending).insert(id, sender);
        let stopped = || {
            (
                INTERNAL_ERROR,
                "the pi-rs session process stopped; see its stderr output".to_owned(),
            )
        };
        if !self.write(command) {
            return Err(stopped());
        }
        let response = tokio::time::timeout(STARTUP_TIMEOUT, receiver)
            .await
            .map_err(|_| (INTERNAL_ERROR, "pi-rs did not answer in time".to_owned()))?
            .map_err(|_| stopped())?;
        if response["success"] == true {
            Ok(response["data"].clone())
        } else {
            Err((
                INVALID_PARAMS,
                response["error"]
                    .as_str()
                    .unwrap_or("the request failed")
                    .to_owned(),
            ))
        }
    }

    async fn close(&self) {
        self.write(json!({"type":"shutdown"}));
        lock(&self.input).take();
        let mut child = self.child.lock().await;
        if tokio::time::timeout(SHUTDOWN_TIMEOUT, child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
        if let Some(path) = lock(&self.unused_file).take()
            && !lock(&self.state).prompted
        {
            let _ = std::fs::remove_file(path);
        }
    }
}

type Sessions = Arc<Mutex<HashMap<String, Arc<Session>>>>;

struct Server {
    client: Client,
    sessions: Sessions,
    /// The user's own arguments, repeated for every session child.
    arguments: Vec<OsString>,
}

pub(super) async fn run(
    arguments: Vec<OsString>,
    interrupted: &mut oneshot::Receiver<()>,
) -> Result<()> {
    if arguments.iter().any(|argument| argument == "--") {
        return Err(Error::Config("ACP accepts prompts through stdin".into()));
    }
    let (output, messages) = std::sync::mpsc::channel::<Option<Value>>();
    let writer = std::thread::spawn(move || {
        let stdout = std::io::stdout();
        for message in messages.into_iter().map_while(|message| message) {
            let mut stdout = stdout.lock();
            if writeln!(stdout, "{message}")
                .and_then(|()| stdout.flush())
                .is_err()
            {
                break;
            }
        }
    });
    let (lines, mut incoming) = mpsc::unbounded_channel::<Vec<u8>>();
    std::thread::spawn(move || {
        let mut input = std::io::stdin().lock();
        loop {
            let mut line = Vec::new();
            match input.read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if lines.send(line).is_err() {
                        break;
                    }
                }
            }
        }
    });
    let server = Arc::new(Server {
        client: Client {
            output,
            next_request: Arc::new(AtomicU64::new(1)),
        },
        sessions: Sessions::default(),
        arguments,
    });
    #[cfg(unix)]
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        #[cfg(unix)]
        let terminated = terminate.recv();
        #[cfg(not(unix))]
        let terminated = std::future::pending::<Option<()>>();
        let line = tokio::select! {
            line = incoming.recv() => line,
            _ = &mut *interrupted => None,
            _ = terminated => None,
        };
        let Some(line) = line else { break };
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        match serde_json::from_slice::<Value>(&line) {
            Ok(message) => dispatch(&server, message, &mut tasks),
            Err(error) => server
                .client
                .respond(&Value::Null, Err((-32700, error.to_string()))),
        }
        while tasks.try_join_next().is_some() {}
    }
    // Let sessions that are still starting finish, so they are closed below.
    while tasks.join_next().await.is_some() {}
    let sessions: Vec<_> = lock(&server.sessions).drain().map(|(_, s)| s).collect();
    futures_util::future::join_all(sessions.iter().map(|session| session.close())).await;
    let _ = server.client.output.send(None);
    let _ = writer.join();
    Ok(())
}

fn dispatch(server: &Arc<Server>, message: Value, tasks: &mut tokio::task::JoinSet<()>) {
    let id = message.get("id").cloned();
    let Some(method) = message["method"].as_str().map(str::to_owned) else {
        permission_answered(server, &message);
        return;
    };
    let params = message["params"].clone();
    let Some(id) = id else {
        if method == "session/cancel"
            && let Ok(session) = find(server, &params)
        {
            cancel(&session, &mut lock(&session.state));
        }
        return;
    };
    let client = &server.client;
    match method.as_str() {
        "initialize" => client.respond(&id, Ok(initialize_result())),
        "session/prompt" => {
            if let Err(error) = prompt(server, &id, &params) {
                client.respond(&id, Err(error));
            }
        }
        "session/new" | "session/resume" | "session/close" | "session/set_config_option" => {
            let server = server.clone();
            tasks.spawn(async move {
                match method.as_str() {
                    "session/new" => start_session(&server, &id, &params, false).await,
                    "session/resume" => start_session(&server, &id, &params, true).await,
                    "session/close" => close_session(&server, &id, &params).await,
                    _ => {
                        let result = set_config_option(&server, &params).await;
                        server.client.respond(&id, result);
                    }
                }
            });
        }
        _ => client.respond(
            &id,
            Err((METHOD_NOT_FOUND, format!("unsupported method {method}"))),
        ),
    }
}

fn initialize_result() -> Value {
    json!({
        "protocolVersion": PROTOCOL_VERSION,
        "agentCapabilities": {
            "loadSession": false,
            "promptCapabilities": {"image": true, "embeddedContext": true},
            "sessionCapabilities": {"resume": {}, "close": {}}
        },
        "agentInfo": {"name": "pi-rs", "title": "pi-rs", "version": env!("CARGO_PKG_VERSION")},
        "authMethods": []
    })
}

fn find(server: &Server, params: &Value) -> std::result::Result<Arc<Session>, Failure> {
    let id = params["sessionId"].as_str().unwrap_or_default();
    lock(&server.sessions)
        .get(id)
        .cloned()
        .ok_or_else(|| (RESOURCE_NOT_FOUND, format!("unknown session {id}")))
}

async fn start_session(server: &Arc<Server>, request: &Value, params: &Value, resume: bool) {
    if resume {
        let open = params["sessionId"]
            .as_str()
            .and_then(|id| lock(&server.sessions).remove(id));
        if let Some(open) = open {
            lock(&open.unused_file).take();
            open.close().await;
        }
    }
    let session = match spawn_session(server, params, resume).await {
        Ok(session) => session,
        Err(error) => return server.client.respond(request, Err(error)),
    };
    match describe_session(&session, resume).await {
        Ok((mut result, commands)) => {
            if !resume {
                result["sessionId"] = json!(session.id);
            }
            lock(&server.sessions).insert(session.id.clone(), session.clone());
            server.client.respond(request, Ok(result));
            server.client.update(
                &session.id,
                json!({"sessionUpdate":"available_commands_update","availableCommands":commands}),
            );
        }
        Err(error) => {
            session.close().await;
            server.client.respond(request, Err(error));
        }
    }
}

async fn spawn_session(
    server: &Arc<Server>,
    params: &Value,
    resume: bool,
) -> std::result::Result<Arc<Session>, Failure> {
    let cwd = params["cwd"]
        .as_str()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            (
                INVALID_PARAMS,
                "cwd must be an existing absolute directory".to_owned(),
            )
        })?;
    let id = if resume {
        // Only full IDs: a prefix or a path must not select another file.
        params["sessionId"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
            .ok_or_else(|| (RESOURCE_NOT_FOUND, "unknown session".to_owned()))?
            .to_string()
    } else {
        Uuid::new_v4().to_string()
    };
    if params["mcpServers"]
        .as_array()
        .is_some_and(|servers| !servers.is_empty())
    {
        eprintln!(
            "Warning: ACP mcpServers are ignored; configure MCP servers in pi-rs settings instead"
        );
    }
    let executable = std::env::current_exe().map_err(internal)?;
    let mut command = Command::new(executable);
    command
        .args(&server.arguments)
        .args(["--mode", "rpc", "--acp-permissions", "--workspace"])
        .arg(&cwd);
    if resume {
        command.arg(format!("--resume={id}"));
    } else {
        command.arg("--session-id").arg(&id);
    }
    let mut child = command
        .current_dir(&cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .map_err(internal)?;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let (input, mut commands) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            let line = format!("{command}\n");
            if stdin.write_all(line.as_bytes()).await.is_err() || stdin.flush().await.is_err() {
                break;
            }
        }
    });
    let session = Arc::new(Session {
        id,
        cwd,
        input: Mutex::new(Some(input)),
        pending: Mutex::default(),
        child: tokio::sync::Mutex::new(child),
        next_rpc: AtomicU64::new(1),
        state: Mutex::default(),
        unused_file: Mutex::new(None),
    });
    tokio::spawn(pump(
        session.clone(),
        server.client.clone(),
        server.sessions.clone(),
        BufReader::new(stdout),
    ));
    Ok(session)
}

/// Read what `session/new` and `session/resume` report about a fresh child.
async fn describe_session(
    session: &Session,
    resume: bool,
) -> std::result::Result<(Value, Vec<Value>), Failure> {
    let state = session.call(json!({"type":"get_state"})).await.map_err(
        |error| {
            if resume {
                (
                    RESOURCE_NOT_FOUND,
                    format!("could not resume session {}: {}", session.id, error.1),
                )
            } else {
                error
            }
        },
    )?;
    if !resume {
        *lock(&session.unused_file) = state["sessionFile"].as_str().map(PathBuf::from);
    }
    let options = config_options(session, &state).await?;
    let commands = session.call(json!({"type":"get_commands"})).await?["commands"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|command| {
            let name = command["name"].as_str()?;
            Some(json!({
                "name": name,
                "description": command["description"].as_str().unwrap_or(name)
            }))
        })
        .collect();
    Ok((json!({"configOptions": options}), commands))
}

fn internal(error: impl std::fmt::Display) -> Failure {
    (INTERNAL_ERROR, error.to_string())
}

async fn config_options(
    session: &Session,
    state: &Value,
) -> std::result::Result<Vec<Value>, Failure> {
    lock(&session.state).context_window = state["model"]["contextWindow"].as_u64();
    let value = |model: &Value| {
        Some(format!(
            "{}/{}",
            model["provider"].as_str()?,
            model["id"].as_str()?
        ))
    };
    let option = |model: &Value| {
        Some(json!({
            "value": value(model)?,
            "name": model["name"].as_str().or(model["id"].as_str())?,
            "description": model["provider"]
        }))
    };
    let available = session
        .call(json!({"type":"get_available_models"}))
        .await?;
    let mut models: Vec<Value> = available["models"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(option)
        .collect();
    let mut options = Vec::new();
    if let Some(current) = value(&state["model"]) {
        if !models.iter().any(|model| model["value"] == current.as_str()) {
            models.extend(option(&state["model"]));
        }
        name_providers(&mut models);
        options.push(json!({
            "type":"select","id":"model","name":"Model","category":"model",
            "currentValue":current,"options":models
        }));
    }
    let levels = session
        .call(json!({"type":"get_available_thinking_levels"}))
        .await?;
    let levels: Vec<Value> = levels["levels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|level| json!({"value":level,"name":level}))
        .collect();
    if let Some(current) = state["thinkingLevel"].as_str()
        && levels.len() > 1
    {
        options.push(json!({
            "type":"select","id":"thought_level","name":"Thinking","category":"thought_level",
            "currentValue":current,"options":levels
        }));
    }
    Ok(options)
}

/// Clients list models by name alone, so tell repeated names apart.
fn name_providers(models: &mut [Value]) {
    let mut counts = HashMap::<String, usize>::new();
    for model in models.iter() {
        if let Some(name) = model["name"].as_str() {
            *counts.entry(name.to_owned()).or_default() += 1;
        }
    }
    for model in models {
        if let Some(name) = model["name"].as_str()
            && counts.get(name) > Some(&1)
        {
            model["name"] = json!(format!(
                "{name} ({})",
                model["description"].as_str().unwrap_or_default()
            ));
        }
    }
}

async fn set_config_option(
    server: &Server,
    params: &Value,
) -> std::result::Result<Value, Failure> {
    let session = find(server, params)?;
    let invalid = || (INVALID_PARAMS, "unsupported config option".to_owned());
    let value = params["value"].as_str().ok_or_else(invalid)?;
    let command = match params["configId"].as_str() {
        Some("model") => {
            let (provider, model) = value.split_once('/').ok_or_else(invalid)?;
            json!({"type":"set_model","provider":provider,"modelId":model})
        }
        Some("thought_level") => json!({"type":"set_thinking_level","level":value}),
        _ => return Err(invalid()),
    };
    session.call(command).await?;
    let state = session.call(json!({"type":"get_state"})).await?;
    Ok(json!({"configOptions": config_options(&session, &state).await?}))
}

async fn close_session(server: &Server, request: &Value, params: &Value) {
    let removed = params["sessionId"]
        .as_str()
        .and_then(|id| lock(&server.sessions).remove(id));
    if let Some(session) = removed {
        {
            let mut state = lock(&session.state);
            cancel(&session, &mut state);
            finish_turn(&session, &server.client, &mut state, false);
        }
        session.close().await;
    }
    server.client.respond(request, Ok(json!({})));
}

/// Split ACP content blocks into the RPC message text and images.
fn prompt_content(blocks: &Value) -> std::result::Result<(String, Vec<Value>), Failure> {
    let invalid = |message: &str| (INVALID_PARAMS, message.to_owned());
    let mut text = Vec::new();
    let mut images = Vec::new();
    for block in blocks
        .as_array()
        .ok_or_else(|| invalid("prompt must be an array"))?
    {
        match block["type"].as_str() {
            Some("text") => text.push(block["text"].as_str().unwrap_or_default().to_owned()),
            Some("image") => images.push(
                json!({"type":"image","data":block["data"],"mimeType":block["mimeType"]}),
            ),
            Some("resource_link") => {
                text.push(block["uri"].as_str().unwrap_or_default().to_owned());
            }
            Some("resource") => {
                let resource = &block["resource"];
                let uri = resource["uri"].as_str().unwrap_or_default();
                let body = resource["text"]
                    .as_str()
                    .ok_or_else(|| invalid("only text resources are supported"))?;
                text.push(format!("<file name=\"{uri}\">\n{body}\n</file>"));
            }
            _ => return Err(invalid("unsupported prompt content")),
        }
    }
    let text = text.join("\n\n");
    if text.is_empty() && images.is_empty() {
        return Err(invalid("prompt is empty"));
    }
    Ok((text, images))
}

fn prompt(
    server: &Server,
    request: &Value,
    params: &Value,
) -> std::result::Result<(), Failure> {
    let session = find(server, params)?;
    let (message, images) = prompt_content(&params["prompt"])?;
    let mut state = lock(&session.state);
    if state.turn.is_some() {
        return Err((INVALID_REQUEST, "a prompt is already running".into()));
    }
    let rpc_id = session.rpc_id();
    state.prompted = true;
    state.turn = Some(Turn {
        request: request.clone(),
        rpc_id: rpc_id.clone(),
        abort_id: None,
        cancelled: false,
        failed: false,
        stop_reason: None,
        error: None,
    });
    if !session.write(json!({"type":"prompt","id":rpc_id,"message":message,"images":images})) {
        state.turn = None;
        return Err((INTERNAL_ERROR, "the pi-rs session process stopped".into()));
    }
    Ok(())
}

fn cancel(session: &Session, state: &mut State) {
    let Some(turn) = &mut state.turn else { return };
    turn.cancelled = true;
    let id = session.rpc_id();
    turn.abort_id = Some(id.clone());
    // Aborting also cancels the hook that is waiting for an answer.
    state.permissions.clear();
    session.write(json!({"type":"abort","id":id}));
}

fn finish_turn(session: &Session, client: &Client, state: &mut State, aborted: bool) {
    let Some(turn) = state.turn.take() else { return };
    // Clients keep a spinner on every call that never reaches a final status.
    for (id, _) in state.calls.drain() {
        client.update(
            &session.id,
            json!({"sessionUpdate":"tool_call_update","toolCallId":id,"status":"failed"}),
        );
    }
    state.operations.clear();
    state.permissions.clear();
    let stop = turn.stop_reason.as_deref();
    let result = if turn.cancelled || aborted {
        Ok(json!({"stopReason":"cancelled"}))
    } else if turn.failed || stop == Some("error") {
        Err((
            INTERNAL_ERROR,
            turn.error.unwrap_or_else(|| "the agent run failed".into()),
        ))
    } else if stop == Some("length") {
        Ok(json!({"stopReason":"max_tokens"}))
    } else {
        Ok(json!({"stopReason":"end_turn"}))
    };
    client.respond(&turn.request, result);
}

async fn pump(
    session: Arc<Session>,
    client: Client,
    sessions: Sessions,
    mut output: BufReader<tokio::process::ChildStdout>,
) {
    let mut line = Vec::new();
    loop {
        line.clear();
        if !matches!(output.read_until(b'\n', &mut line).await, Ok(1..)) {
            break;
        }
        let Ok(event) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        observe(&session, &client, event);
    }
    // Waiting callers see their channel close.
    lock(&session.input).take();
    lock(&session.pending).clear();
    let mut state = lock(&session.state);
    if let Some(turn) = &mut state.turn {
        turn.failed = true;
        turn.error
            .get_or_insert_with(|| "the pi-rs session process stopped".into());
        finish_turn(&session, &client, &mut state, false);
    }
    let mut sessions = lock(&sessions);
    if sessions
        .get(&session.id)
        .is_some_and(|current| Arc::ptr_eq(current, &session))
    {
        sessions.remove(&session.id);
    }
}

fn text_content(text: &str) -> Value {
    json!({"type":"content","content":{"type":"text","text":text}})
}

fn result_text(result: &Value) -> String {
    result["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn observe(session: &Session, client: &Client, event: Value) {
    if event["type"] == "response" {
        let id = event["id"].as_str().unwrap_or_default();
        if let Some(waiter) = lock(&session.pending).remove(id) {
            let _ = waiter.send(event);
            return;
        }
        let mut state = lock(&session.state);
        let Some(turn) = &mut state.turn else { return };
        if turn.rpc_id == id {
            if event["success"] != true {
                turn.failed = true;
                turn.error = event["error"].as_str().map(str::to_owned);
                finish_turn(session, client, &mut state, false);
            } else if event["data"]["disposition"] == "handled" {
                // A command that never starts the agent.
                finish_turn(session, client, &mut state, false);
            }
        } else if turn.abort_id.as_deref() == Some(id) {
            // The run had not started, so no settlement will follow.
            finish_turn(session, client, &mut state, true);
        }
        return;
    }
    let mut state = lock(&session.state);
    let state = &mut *state;
    match event["type"].as_str() {
        Some("record") => {
            for invocation in event["record"]["event"]["invocations"]
                .as_array()
                .into_iter()
                .flatten()
            {
                if let (Some(operation), Some(call)) = (
                    invocation["operation_id"].as_str(),
                    invocation["call"]["id"].as_str(),
                ) {
                    state.operations.insert(operation.into(), call.into());
                }
            }
        }
        Some("message_start") if event["message"]["role"] == "assistant" => {
            state.message = Some(Uuid::new_v4());
        }
        Some("message_update") => {
            let delta = &event["assistantMessageEvent"];
            let kind = match delta["type"].as_str() {
                Some("text_delta") => "agent_message_chunk",
                Some("thinking_delta") => "agent_thought_chunk",
                _ => return,
            };
            client.update(
                &session.id,
                json!({
                    "sessionUpdate":kind,
                    "messageId":state.message,
                    "content":{"type":"text","text":delta["delta"]}
                }),
            );
        }
        Some("message_end") => message_end(session, client, state, &event["message"]),
        Some("tool_execution_start" | "tool_execution_update" | "tool_execution_end") => {
            tool_event(session, client, state, &event);
        }
        Some("agent_end") => {
            if let Some(turn) = &mut state.turn {
                turn.failed = event["success"] == false;
            }
        }
        Some("error") => {
            if let Some(turn) = &mut state.turn {
                turn.error = event["message"].as_str().map(str::to_owned);
            }
        }
        Some("agent_settled") => {
            finish_turn(session, client, state, event["aborted"] == true);
        }
        Some("extension_ui_request") => ui_request(session, client, state, &event),
        _ => {}
    }
}

fn message_end(session: &Session, client: &Client, state: &mut State, message: &Value) {
    match message["role"].as_str() {
        Some("assistant") => {
            if let Some(turn) = &mut state.turn {
                turn.stop_reason = message["stopReason"].as_str().map(str::to_owned);
                if let Some(error) = message["errorMessage"].as_str() {
                    turn.error = Some(error.into());
                }
            }
            if message["stopReason"] == "toolUse" {
                for block in message["content"].as_array().into_iter().flatten() {
                    if block["type"] == "toolCall"
                        && let (Some(id), Some(name)) =
                            (block["id"].as_str(), block["name"].as_str())
                    {
                        announce(session, client, state, id, name, &block["arguments"]);
                    }
                }
            }
            if let (Some(used), Some(size)) = (
                message["usage"]["totalTokens"]
                    .as_u64()
                    .filter(|tokens| *tokens > 0),
                state.context_window,
            ) {
                client.update(
                    &session.id,
                    json!({"sessionUpdate":"usage_update","used":used,"size":size}),
                );
            }
        }
        Some("custom") if message["display"] != false => {
            let text = match &message["content"] {
                Value::String(text) => text.clone(),
                _ => result_text(message),
            };
            notice(session, client, &text);
        }
        _ => {}
    }
}

fn notice(session: &Session, client: &Client, text: &str) {
    if !text.is_empty() {
        client.update(
            &session.id,
            json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":text}}),
        );
    }
}

fn tool_kind(name: &str) -> &'static str {
    match name {
        "read" | "read_text" | "ls" => "read",
        "grep" | "find" => "search",
        "write" | "edit" => "edit",
        "bash" | "powershell" => "execute",
        _ => "other",
    }
}

fn absolute(cwd: &Path, path: &str) -> PathBuf {
    match path.strip_prefix("~/").zip(std::env::var_os("HOME")) {
        Some((rest, home)) => PathBuf::from(home).join(rest),
        None => cwd.join(path),
    }
}

/// The fields that describe a tool call, shared by updates and permission requests.
fn describe(session: &Session, id: &str, name: &str, args: &Value) -> Value {
    let command = args["command"].as_str();
    let path = args["path"].as_str().map(|path| absolute(&session.cwd, path));
    let title = match (command, args["path"].as_str()) {
        (Some(command), _) => command.lines().next().unwrap_or(name).chars().take(120).collect(),
        (None, Some(path)) => format!("{name} {path}"),
        (None, None) => name.to_owned(),
    };
    let mut call = json!({
        "toolCallId":id,"title":title,"kind":tool_kind(name),"rawInput":args
    });
    if let Some(path) = path {
        call["locations"] = json!([{"path":path}]);
        let diffs: Vec<Value> = match name {
            "write" => args["content"]
                .as_str()
                .map(|content| json!({"type":"diff","path":path,"newText":content}))
                .into_iter()
                .collect(),
            "edit" => {
                let single = std::slice::from_ref(args);
                args["edits"]
                    .as_array()
                    .map_or(single, Vec::as_slice)
                    .iter()
                    .filter_map(|edit| {
                        Some(json!({
                            "type":"diff","path":path,
                            "oldText":edit["oldText"].as_str()?,
                            "newText":edit["newText"].as_str()?
                        }))
                    })
                    .collect()
            }
            _ => Vec::new(),
        };
        if !diffs.is_empty() {
            call["content"] = json!(diffs);
        }
    }
    call
}

fn announce(
    session: &Session,
    client: &Client,
    state: &mut State,
    id: &str,
    name: &str,
    args: &Value,
) {
    if state.calls.contains_key(id) {
        return;
    }
    let mut update = describe(session, id, name, args);
    state.calls.insert(
        id.into(),
        ToolCall {
            name: name.into(),
            args: args.clone(),
            has_diff: update.get("content").is_some(),
        },
    );
    update["sessionUpdate"] = json!("tool_call");
    update["status"] = json!("pending");
    client.update(&session.id, update);
}

fn tool_event(session: &Session, client: &Client, state: &mut State, event: &Value) {
    let (Some(id), Some(name)) = (event["toolCallId"].as_str(), event["toolName"].as_str()) else {
        return;
    };
    // A finished event may repeat for a call that was already closed.
    announce(session, client, state, id, name, &event["args"]);
    let has_diff = state.calls.get(id).is_some_and(|call| call.has_diff);
    let mut update = json!({"sessionUpdate":"tool_call_update","toolCallId":id});
    match event["type"].as_str() {
        Some("tool_execution_end") => {
            let failed = event["isError"] == true;
            update["status"] = json!(if failed { "failed" } else { "completed" });
            let text = result_text(&event["result"]);
            if !text.is_empty() && (failed || !has_diff) {
                update["content"] = json!([text_content(&text)]);
            }
            state.calls.remove(id);
        }
        Some("tool_execution_update") => {
            update["status"] = json!("in_progress");
            let text = result_text(&event["partialResult"]);
            if !text.is_empty() {
                update["content"] = json!([text_content(&text)]);
            }
        }
        // Starting precedes authorization, so the call is still pending.
        _ => return,
    }
    client.update(&session.id, update);
}

fn ui_request(session: &Session, client: &Client, state: &mut State, event: &Value) {
    let ui_id = event["id"].clone();
    match event["method"].as_str() {
        Some("confirm") if event["title"] == permission::DIALOG_TITLE => {
            ask_permission(session, client, state, ui_id, &event["message"]);
        }
        Some("notify") => notice(
            session,
            client,
            event["message"].as_str().unwrap_or_default(),
        ),
        // ACP has no counterpart for other extension dialogs.
        Some("select" | "confirm" | "input" | "editor" | "custom") => {
            session.write(json!({"type":"extension_ui_response","id":ui_id,"cancelled":true}));
        }
        _ => {}
    }
}

fn ask_permission(
    session: &Session,
    client: &Client,
    state: &mut State,
    ui_id: Value,
    message: &Value,
) {
    let answer = |allowed: bool| {
        session.write(
            json!({"type":"extension_ui_response","id":ui_id.clone(),"confirmed":allowed}),
        );
    };
    let Some(request) = message
        .as_str()
        .and_then(|message| serde_json::from_str::<Value>(message).ok())
    else {
        answer(false);
        return;
    };
    if state.turn.as_ref().is_some_and(|turn| turn.cancelled) {
        return;
    }
    let name = request["toolName"].as_str().unwrap_or("tool").to_owned();
    let args = &request["args"];
    if state.always_allowed.contains(&name) {
        answer(true);
        return;
    }
    let operation = request["operationId"].as_str().unwrap_or_default();
    let call_id = state
        .operations
        .get(operation)
        .cloned()
        .or_else(|| {
            state
                .calls
                .iter()
                .find(|(_, call)| call.name == name && call.args == *args)
                .map(|(id, _)| id.clone())
        })
        .unwrap_or_else(|| operation.to_owned());
    announce(session, client, state, &call_id, &name, args);
    let id = client.next_request.fetch_add(1, Ordering::Relaxed);
    let call = describe(session, &call_id, &name, args);
    state.permissions.insert(
        id,
        Permission {
            ui_id,
            call_id,
            tool: name.clone(),
        },
    );
    client.send(json!({
        "jsonrpc":"2.0","id":id,"method":"session/request_permission",
        "params":{
            "sessionId":session.id,
            "toolCall":call,
            "options":[
                {"optionId":"allow_once","name":"Allow once","kind":"allow_once"},
                {"optionId":"allow_always","name":format!("Always allow {name} in this session"),"kind":"allow_always"},
                {"optionId":"reject_once","name":"Reject","kind":"reject_once"}
            ]
        }
    }));
}

fn permission_answered(server: &Server, response: &Value) {
    let Some(id) = response["id"].as_u64() else {
        return;
    };
    let sessions: Vec<_> = lock(&server.sessions).values().cloned().collect();
    for session in sessions {
        let mut state = lock(&session.state);
        let Some(permission) = state.permissions.remove(&id) else {
            continue;
        };
        let outcome = &response["result"]["outcome"];
        if outcome["outcome"] == "cancelled" {
            // The client is stopping the turn; do not let the model continue.
            cancel(&session, &mut state);
            return;
        }
        let option = (outcome["outcome"] == "selected")
            .then(|| outcome["optionId"].as_str())
            .flatten();
        let allowed = matches!(option, Some("allow_once" | "allow_always"));
        if option == Some("allow_always") {
            state.always_allowed.insert(permission.tool);
        }
        if allowed {
            server.client.update(
                &session.id,
                json!({
                    "sessionUpdate":"tool_call_update",
                    "toolCallId":permission.call_id,"status":"in_progress"
                }),
            );
        }
        session.write(
            json!({"type":"extension_ui_response","id":permission.ui_id,"confirmed":allowed}),
        );
        return;
    }
}
