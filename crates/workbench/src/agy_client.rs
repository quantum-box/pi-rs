//! Native workbench model adapter backed by the official Google Antigravity CLI (`agy`).
//!
//! Upstream Pi has no corresponding provider. This adapter runs the unmodified
//! `agy` binary in `--input-format stream-json --output-format stream-json` mode
//! so Antigravity handles its own authentication, execution history, and tool
//! loops while pi-rs streams text, reasoning, and usage into a normal session.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use async_stream::try_stream;
use pi_rs::{Error, Message, Model, ModelEvent, ModelRequest, ModelStream, Result, Usage};
use serde::Deserialize;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

pub const AGY_PROVIDER_ID: &str = "agy";
pub const AGY_PROVIDER_NAME: &str = "Google Antigravity (CLI)";
pub const AGY_DEFAULT_MODEL: &str = "gemini-4-neon-high";
pub const AGY_CONTEXT_WINDOW: u32 = 1_048_576;
pub const AGY_MAX_TOKENS: u32 = 65_536;

const AGY_BIN_ENV: &str = "PI_AGY_BIN";
const AGY_MODE_ENV: &str = "PI_AGY_MODE";
const VALID_EFFORTS: &[&str] = &["none", "low", "medium", "high", "xhigh", "max"];
const VALID_MODES: &[&str] = &["plan", "accept-edits", "auto"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgyModel {
    pub id: &'static str,
    pub name: &'static str,
    pub thinking_levels: &'static [&'static str],
}

const NEON_LEVELS: &[&str] = &["low", "medium", "high", "xhigh"];
const CARBON_LEVELS: &[&str] = &["low", "medium", "high"];
const HELIUM_LEVELS: &[&str] = &["low", "medium", "high", "xhigh"];
const CLAUDE_LEVELS: &[&str] = &["low", "medium", "high"];

const AGY_MODELS: &[AgyModel] = &[
    AgyModel {
        id: AGY_DEFAULT_MODEL,
        name: "Gemini Neon (High)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-neon-xhigh",
        name: "Gemini Neon (XHigh)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-neon-medium",
        name: "Gemini Neon (Medium)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-neon-low",
        name: "Gemini Neon (Low)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-carbon-high",
        name: "Gemini Carbon (High)",
        thinking_levels: CARBON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-carbon-medium",
        name: "Gemini Carbon (Medium)",
        thinking_levels: CARBON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-carbon-low",
        name: "Gemini Carbon (Low)",
        thinking_levels: CARBON_LEVELS,
    },
    AgyModel {
        id: "gemini-helium-high",
        name: "Gemini Helium (High)",
        thinking_levels: HELIUM_LEVELS,
    },
    AgyModel {
        id: "gemini-helium-xhigh",
        name: "Gemini Helium (XHigh)",
        thinking_levels: HELIUM_LEVELS,
    },
    AgyModel {
        id: "gemini-helium-medium",
        name: "Gemini Helium (Medium)",
        thinking_levels: HELIUM_LEVELS,
    },
    AgyModel {
        id: "gemini-helium-low",
        name: "Gemini Helium (Low)",
        thinking_levels: HELIUM_LEVELS,
    },
    AgyModel {
        id: "gemini-4-hydrogen-high",
        name: "Gemini Hydrogen (High)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-hydrogen-xhigh",
        name: "Gemini Hydrogen (XHigh)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-hydrogen-medium",
        name: "Gemini Hydrogen (Medium)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-4-hydrogen-low",
        name: "Gemini Hydrogen (Low)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-pro-orchestrator-neon",
        name: "Orchestrator (Neon)",
        thinking_levels: NEON_LEVELS,
    },
    AgyModel {
        id: "gemini-pro-orchestrator",
        name: "Orchestrator (Carbon)",
        thinking_levels: CARBON_LEVELS,
    },
    AgyModel {
        id: "claude-opus-5-5-high",
        name: "Claude Opus 5.5 (High)",
        thinking_levels: CLAUDE_LEVELS,
    },
    AgyModel {
        id: "claude-opus-5-5-medium",
        name: "Claude Opus 5.5 (Medium)",
        thinking_levels: CLAUDE_LEVELS,
    },
    AgyModel {
        id: "claude-opus-5-5-low",
        name: "Claude Opus 5.5 (Low)",
        thinking_levels: CLAUDE_LEVELS,
    },
    AgyModel {
        id: "claude-sonnet-5-5-high",
        name: "Claude Sonnet 5.5 (High)",
        thinking_levels: CLAUDE_LEVELS,
    },
    AgyModel {
        id: "claude-sonnet-5-5-medium",
        name: "Claude Sonnet 5.5 (Medium)",
        thinking_levels: CLAUDE_LEVELS,
    },
    AgyModel {
        id: "claude-sonnet-5-5-low",
        name: "Claude Sonnet 5.5 (Low)",
        thinking_levels: CLAUDE_LEVELS,
    },
];

pub fn agy_models() -> &'static [AgyModel] {
    AGY_MODELS
}

/// Enable the `agy` provider when `PI_AGY_BIN` is explicitly set to a non-empty
/// path, or when the `agy` executable is installed and the user's home has an
/// Antigravity CLI/session state directory. Setting `PI_AGY_BIN=""` disables it.
pub fn enabled(env: impl Fn(&str) -> Option<String>) -> bool {
    if let Some(explicit) = env(AGY_BIN_ENV) {
        return !explicit.trim().is_empty();
    }
    let home = env("HOME")
        .or_else(|| env("USERPROFILE"))
        .map(PathBuf::from);
    let Some(home) = home else {
        return false;
    };
    let has_state = home
        .join(".gemini")
        .join("antigravity-unified-session")
        .exists()
        || home.join(".gemini").join("antigravity-cli").exists();
    if !has_state {
        return false;
    }
    resolve_program_with(env).is_some()
}

pub fn resolve_program() -> Result<PathBuf> {
    resolve_program_with(|name| std::env::var(name).ok()).ok_or_else(|| {
        Error::Config(
            "Antigravity CLI (`agy`) was not found on PATH or at ~/.local/bin/agy. \
             Install it with `curl -fsSL https://antigravity.google/cli/install.sh | bash` \
             and run `agy login` (or set PI_AGY_BIN)."
                .into(),
        )
    })
}

fn resolve_program_with(env: impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if let Some(explicit) = env(AGY_BIN_ENV) {
        let trimmed = explicit.trim();
        return (!trimmed.is_empty()).then(|| PathBuf::from(trimmed));
    }
    if let Some(path) = env("PATH") {
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join("agy");
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }
    let home = env("HOME")
        .or_else(|| env("USERPROFILE"))
        .map(PathBuf::from)?;
    let candidate = home.join(".local").join("bin").join("agy");
    is_executable_file(&candidate).then_some(candidate)
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[derive(Clone, Debug)]
struct SessionState {
    conversation_id: String,
    message_count: usize,
    system_instructions: String,
}

#[derive(Clone)]
pub struct AgyClient {
    program: PathBuf,
    workspace: PathBuf,
    thinking: Option<String>,
    mode: Option<String>,
    sessions: Arc<Mutex<HashMap<String, SessionState>>>,
}

impl AgyClient {
    pub fn new(workspace: PathBuf, trusted: bool) -> Result<Self> {
        let program = resolve_program()?;
        let mode = std::env::var(AGY_MODE_ENV)
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| VALID_MODES.contains(&value.as_str()))
            .or_else(|| trusted.then(|| "auto".to_owned()));
        Ok(Self {
            program,
            workspace,
            thinking: None,
            mode,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn with_thinking(mut self, thinking: Option<&str>) -> Self {
        self.thinking = thinking.and_then(|level| {
            let mapped = if level.eq_ignore_ascii_case("off") {
                "none"
            } else {
                level
            };
            VALID_EFFORTS.contains(&mapped).then(|| mapped.to_owned())
        });
        self
    }

    pub fn models(&self) -> Vec<String> {
        agy_models().iter().map(|model| model.id.to_owned()).collect()
    }

    pub fn thinking_levels_for(&self, model: &str) -> Option<Vec<String>> {
        let normalized = normalize_model_id(model);
        agy_models()
            .iter()
            .find(|entry| entry.id.eq_ignore_ascii_case(normalized))
            .map(|entry| {
                entry
                    .thinking_levels
                    .iter()
                    .map(|level| (*level).to_owned())
                    .collect()
            })
    }

    pub async fn stream_with_session(
        &self,
        request: ModelRequest,
        summary: bool,
        session_key: Option<&str>,
    ) -> Result<ModelStream> {
        let requested_model = normalize_model_id(&request.model);
        if requested_model.is_empty() {
            return Err(Error::Config("agy model ID must not be empty".into()));
        }
        let (model, effort) = resolve_model_and_effort(requested_model, self.thinking.as_deref());
        let session_key = (!summary).then(|| session_key.unwrap_or("default").to_owned());
        let (prompt, conversation_id, system_instructions) =
            self.build_prompt(&request.messages, session_key.as_deref())?;
        let message_count = request.messages.len();

        let mut args = vec![
            "--model".to_owned(),
            model,
            "--input-format".to_owned(),
            "stream-json".to_owned(),
            "--output-format".to_owned(),
            "stream-json".to_owned(),
        ];
        if let Some(effort) = effort {
            args.extend(["--effort".to_owned(), effort]);
        }
        if let Some(mode) = &self.mode {
            args.extend(["--mode".to_owned(), mode.clone()]);
        }
        if let Some(id) = &conversation_id {
            args.extend(["--conversation".to_owned(), id.clone()]);
        }

        let input_line = format!(
            "{}\n",
            json!({
                "event": "user",
                "message": { "content": prompt },
            })
        );

        let program = self.program.clone();
        let workspace = self.workspace.clone();
        let sessions = self.sessions.clone();

        let mut command = Command::new(&program);
        command
            .args(&args)
            .current_dir(&workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|error| Error::Model(format!("failed to start agy CLI: {error}")))?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::Model("failed to capture agy stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::Model("failed to capture agy stdout".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| Error::Model("failed to capture agy stderr".into()))?;

        // Write the prompt asynchronously over stdin and close it to signal EOF,
        // avoiding OS argv size limits (E2BIG) and pipe backpressure deadlocks.
        let stdin_task = tokio::spawn(async move {
            let result = stdin.write_all(input_line.as_bytes()).await;
            let _ = stdin.shutdown().await;
            result
        });

        let stderr_task = tokio::spawn(async move {
            let mut reader = stderr;
            let mut buf = Vec::new();
            let _ = reader.read_to_end(&mut buf).await;
            String::from_utf8_lossy(&buf).into_owned()
        });

        let stream = try_stream! {
            let mut lines = BufReader::new(stdout).lines();
            let mut emitted_text = false;
            let mut active_conversation_id = conversation_id;
            let mut final_usage: Option<Usage> = None;
            let mut result_error: Option<String> = None;
            let mut raw_fallback = Vec::new();

            while let Some(line) = lines
                .next_line()
                .await
                .map_err(|error| Error::Model(format!("failed reading agy output: {error}")))?
            {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(event) = serde_json::from_str::<AgyStreamEvent>(trimmed) else {
                    raw_fallback.push(trimmed.to_owned());
                    continue;
                };
                if let Some(id) = event
                    .conversation_id
                    .as_deref()
                    .filter(|value| !value.is_empty())
                {
                    active_conversation_id = Some(id.to_owned());
                }
                match event.event.as_str() {
                    "step_update" => {
                        if let Some(update) = event.step_update {
                            if let Some(id) = update
                                .conversation_id
                                .as_deref()
                                .filter(|value| !value.is_empty())
                            {
                                active_conversation_id = Some(id.to_owned());
                            }
                            if let Some(thinking) = update
                                .thought_delta
                                .or(update.thinking_delta)
                                .filter(|delta| !delta.is_empty())
                            {
                                yield ModelEvent::Reasoning(thinking);
                            }
                            if update.step_type.as_deref() == Some("agent_response")
                                && let Some(delta) = update.text_delta.filter(|d| !d.is_empty())
                            {
                                emitted_text = true;
                                yield ModelEvent::Text(delta);
                            }
                            if let Some(usage) = update.usage {
                                final_usage = Some(Usage {
                                    input_tokens: usage.input_tokens,
                                    output_tokens: usage.output_tokens,
                                });
                            }
                        }
                    }
                    "result" => {
                        if let Some(result) = event.result {
                            if let Some(id) = result
                                .conversation_id
                                .as_deref()
                                .filter(|value| !value.is_empty())
                            {
                                active_conversation_id = Some(id.to_owned());
                            }
                            if let Some(usage) = result.usage {
                                final_usage = Some(Usage {
                                    input_tokens: usage.input_tokens,
                                    output_tokens: usage.output_tokens,
                                });
                            }
                            let status_ok = result
                                .status
                                .as_deref()
                                .is_none_or(|s| s.eq_ignore_ascii_case("SUCCESS"));
                            if !status_ok {
                                let detail = result
                                    .error
                                    .or(result.response)
                                    .map(|s| s.trim().to_owned())
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or_else(|| {
                                        format!(
                                            "agy returned status {}",
                                            result.status.as_deref().unwrap_or("ERROR")
                                        )
                                    });
                                result_error = Some(detail);
                            } else if !emitted_text
                                && let Some(response) =
                                    result.response.filter(|value| !value.is_empty())
                            {
                                emitted_text = true;
                                yield ModelEvent::Text(response);
                            }
                        }
                    }
                    _ => {}
                }
            }

            let stdin_result = stdin_task.await.ok();
            let status = child
                .wait()
                .await
                .map_err(|error| Error::Model(format!("failed waiting for agy CLI: {error}")))?;
            let stderr_text = stderr_task.await.unwrap_or_default();

            if let Some(error) = result_error {
                Err(Error::Model(append_login_hint(error)))?;
            }
            if !status.success() {
                let detail = if !stderr_text.trim().is_empty() {
                    stderr_text.trim().to_owned()
                } else if !raw_fallback.is_empty() {
                    raw_fallback.join("\n")
                } else if let Some(Err(error)) = stdin_result {
                    format!("failed writing prompt to agy stdin: {error}")
                } else {
                    format!("agy exited with {status}")
                };
                Err(Error::Model(append_login_hint(format!(
                    "agy CLI failed: {detail}"
                ))))?;
            }
            if !emitted_text && !raw_fallback.is_empty() {
                yield ModelEvent::Text(raw_fallback.join("\n"));
            }
            if let (Some(key), Some(id)) = (session_key, active_conversation_id) {
                sessions.lock().expect("agy sessions").insert(
                    key,
                    SessionState {
                        conversation_id: id,
                        // Account for the assistant turn that pi-rs will append.
                        message_count: message_count.saturating_add(1),
                        system_instructions,
                    },
                );
            }
            yield ModelEvent::Complete {
                calls: Vec::new(),
                usage: final_usage,
            };
        };

        Ok(Box::pin(stream))
    }

    fn build_prompt(
        &self,
        messages: &[Message],
        session_key: Option<&str>,
    ) -> Result<(String, Option<String>, String)> {
        let system_instructions = collect_system_instructions(messages);
        let existing = session_key.and_then(|key| {
            self.sessions
                .lock()
                .expect("agy sessions")
                .get(key)
                .cloned()
        });

        // Continue the existing agy conversation when all newly appended entries
        // since the previous reply are user (or system) messages. Forward every
        // unseen user message (e.g. QueueMode::All batches) and any updated
        // system instructions.
        if let Some(previous) = existing
            && messages.len() > previous.message_count
        {
            let unseen = &messages[previous.message_count..];
            let only_user_or_system = unseen.iter().all(|message| {
                matches!(
                    message,
                    Message::User { .. } | Message::UserWithImages { .. } | Message::System { .. }
                )
            });
            if only_user_or_system {
                let unseen_users: Vec<String> = unseen
                    .iter()
                    .filter_map(format_user_message)
                    .filter(|text| !text.is_empty())
                    .collect();
                if !unseen_users.is_empty() {
                    let mut prompt = String::new();
                    if system_instructions != previous.system_instructions
                        && !system_instructions.is_empty()
                    {
                        prompt.push_str("Updated system instructions:\n");
                        prompt.push_str(&system_instructions);
                        prompt.push_str("\n\n");
                    }
                    prompt.push_str(&unseen_users.join("\n\n"));
                    return Ok((prompt, Some(previous.conversation_id), system_instructions));
                }
            }
        }

        let conversation: Vec<(&str, String)> = messages
            .iter()
            .filter_map(format_history_entry)
            .filter(|(_, text)| !text.is_empty())
            .collect();

        if conversation.is_empty() {
            if system_instructions.is_empty() {
                return Err(Error::Config("agy request has no message content".into()));
            }
            return Ok((system_instructions.clone(), None, system_instructions));
        }

        let mut prompt = String::new();
        if !system_instructions.is_empty() {
            prompt.push_str("System instructions:\n");
            prompt.push_str(&system_instructions);
            prompt.push_str("\n\n");
        }
        if conversation.len() == 1 && conversation[0].0 == "User" {
            prompt.push_str(&conversation[0].1);
            return Ok((prompt, None, system_instructions));
        }

        prompt.push_str("Previous conversation context from this session:\n\n");
        for (index, (role, text)) in conversation.iter().enumerate() {
            if index + 1 == conversation.len() && *role == "User" {
                prompt.push_str("\nCurrent request:\n");
                prompt.push_str(text);
            } else {
                prompt.push_str(role);
                prompt.push_str(": ");
                prompt.push_str(text);
                prompt.push_str("\n\n");
            }
        }
        Ok((prompt, None, system_instructions))
    }
}

fn collect_system_instructions(messages: &[Message]) -> String {
    messages
        .iter()
        .filter_map(|message| match message {
            Message::System { content } => {
                let trimmed = content.trim();
                (!trimmed.is_empty()).then_some(trimmed)
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn format_user_message(message: &Message) -> Option<String> {
    match message {
        Message::User { content } => Some(content.trim().to_owned()),
        Message::UserWithImages { content, images } => {
            let mut text = content.trim().to_owned();
            if !images.is_empty() {
                if !text.is_empty() {
                    text.push_str("\n\n");
                }
                text.push_str(&format!(
                    "[Note: {} image attachment(s) omitted by agy CLI bridge]",
                    images.len()
                ));
            }
            Some(text)
        }
        _ => None,
    }
}

fn format_history_entry(message: &Message) -> Option<(&'static str, String)> {
    match message {
        Message::System { .. } => None,
        Message::User { .. } | Message::UserWithImages { .. } => {
            format_user_message(message).map(|text| ("User", text))
        }
        Message::Assistant { content, calls, .. } => {
            let mut parts = Vec::new();
            let trimmed = content.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_owned());
            }
            for call in calls {
                parts.push(format!(
                    "[Tool call {}: {}({})]",
                    call.id, call.name, call.arguments
                ));
            }
            (!parts.is_empty()).then(|| ("Assistant", parts.join("\n")))
        }
        Message::Tool {
            call_id,
            content,
            is_error,
            ..
        } => {
            let status = if *is_error { ", error" } else { "" };
            let trimmed = content.trim();
            Some((
                "Tool",
                format!("[Tool result {call_id}{status}]: {trimmed}"),
            ))
        }
    }
}

fn normalize_model_id(model: &str) -> &str {
    let model = model.trim();
    model
        .strip_prefix("agy/")
        .or_else(|| model.strip_prefix("AGY/"))
        .unwrap_or(model)
}

/// Resolve the effective `(model_id, optional --effort)` pair for `agy`.
///
/// Effort-suffixed models (e.g. `gemini-4-neon-high`) reject an explicit
/// `--effort` flag in `agy`. When the user selects another thinking level
/// (e.g. `low`), map to the matching sibling suffixed model if present in the
/// catalog; otherwise pass `--effort` only for unsuffixed models.
fn resolve_model_and_effort(model: &str, thinking: Option<&str>) -> (String, Option<String>) {
    if let Some((base, _current_suffix)) = split_effort_suffix(model) {
        if let Some(level) = thinking {
            let candidate = format!("{base}-{level}");
            if let Some(entry) = agy_models()
                .iter()
                .find(|entry| entry.id.eq_ignore_ascii_case(&candidate))
            {
                return (entry.id.to_owned(), None);
            }
        }
        return (model.to_owned(), None);
    }
    (model.to_owned(), thinking.map(str::to_owned))
}

fn split_effort_suffix(model: &str) -> Option<(&str, &str)> {
    let lower = model.to_ascii_lowercase();
    for suffix in ["-none", "-low", "-medium", "-high", "-xhigh", "-max"] {
        if lower.ends_with(suffix) {
            let split = model.len() - suffix.len();
            return Some((&model[..split], &model[split + 1..]));
        }
    }
    None
}

fn append_login_hint(mut message: String) -> String {
    let lower = message.to_ascii_lowercase();
    if lower.contains("not signed in")
        || lower.contains("not authenticated")
        || lower.contains("login")
        || lower.contains("credentials")
        || lower.contains("unauthorized")
    {
        message.push_str("\nRun `agy login` in a terminal to sign in.");
    }
    message
}

#[derive(Deserialize)]
struct AgyStreamEvent {
    #[serde(default)]
    event: String,
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    step_update: Option<AgyStepUpdate>,
    #[serde(default)]
    result: Option<AgyResult>,
}

#[derive(Deserialize)]
struct AgyStepUpdate {
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    step_type: Option<String>,
    #[serde(default)]
    text_delta: Option<String>,
    #[serde(default)]
    thought_delta: Option<String>,
    #[serde(default)]
    thinking_delta: Option<String>,
    #[serde(default)]
    usage: Option<AgyUsage>,
}

#[derive(Deserialize)]
struct AgyResult {
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    response: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    usage: Option<AgyUsage>,
}

#[derive(Deserialize)]
struct AgyUsage {
    #[serde(default)]
    input_tokens: u64,
    #[serde(default)]
    output_tokens: u64,
}

#[async_trait::async_trait]
impl Model for AgyClient {
    fn context_identity(&self) -> Option<String> {
        pi_rs::protected_model_fingerprint(&(
            "agy-cli-v2",
            self.program.to_string_lossy().as_ref(),
            self.workspace.to_string_lossy().as_ref(),
            &self.thinking,
            &self.mode,
        ))
    }

    async fn context_window(&self, _model: &str) -> Option<u32> {
        Some(AGY_CONTEXT_WINDOW)
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        self.stream_with_session(request, false, None).await
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use pi_rs::ToolCall;
    use std::os::unix::fs::PermissionsExt;

    fn fake_agy(dir: &Path, script: &str) -> PathBuf {
        let path = dir.join("agy");
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[tokio::test]
    async fn streams_over_stdin_preserves_system_and_batches_new_user_messages() {
        let root = tempfile::tempdir().unwrap();
        let args_log = root.path().join("args.log");
        let stdin_log = root.path().join("stdin.log");
        let program = fake_agy(
            root.path(),
            &format!(
                "#!/bin/sh\n\
                 printf 'ARGS:%s\\n' \"$*\" >> '{}'\n\
                 cat >> '{}'\n\
                 printf '%s\\n' '{{\"event\":\"init\",\"conversation_id\":\"conv-1\"}}'\n\
                 printf '%s\\n' '{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"conv-1\",\"step_type\":\"agent_response\",\"text_delta\":\"Hel\"}}}}'\n\
                 printf '%s\\n' '{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"conv-1\",\"step_type\":\"agent_response\",\"text_delta\":\"lo\"}}}}'\n\
                 printf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"conversation_id\":\"conv-1\",\"status\":\"SUCCESS\",\"response\":\"Hello\",\"usage\":{{\"input_tokens\":10,\"output_tokens\":2}}}}}}'\n",
                args_log.display(),
                stdin_log.display()
            ),
        );
        let client = AgyClient {
            program,
            workspace: root.path().to_path_buf(),
            thinking: Some("low".into()),
            mode: Some("auto".into()),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        };

        let mut stream = client
            .stream_with_session(
                ModelRequest {
                    model: "agy/gemini-4-neon-high".into(),
                    messages: vec![
                        Message::System {
                            content: "Always answer briefly.".into(),
                        },
                        Message::User {
                            content: "first".into(),
                        },
                    ],
                    tools: vec![],
                    max_output_tokens: 1024,
                },
                false,
                Some("sess-1"),
            )
            .await
            .unwrap();
        let mut text = String::new();
        let mut usage = None;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelEvent::Text(chunk) => text.push_str(&chunk),
                ModelEvent::Complete { usage: u, .. } => usage = u,
                _ => {}
            }
        }
        assert_eq!(text, "Hello");
        assert_eq!(usage.unwrap().input_tokens, 10);

        // Next turn has updated system instructions and two queued user messages.
        let mut stream2 = client
            .stream_with_session(
                ModelRequest {
                    model: "gemini-4-neon-high".into(),
                    messages: vec![
                        Message::System {
                            content: "Now answer in JSON.".into(),
                        },
                        Message::User {
                            content: "first".into(),
                        },
                        Message::Assistant {
                            content: "Hello".into(),
                            calls: vec![],
                            replay: None,
                        },
                        Message::User {
                            content: "second-a".into(),
                        },
                        Message::User {
                            content: "second-b".into(),
                        },
                    ],
                    tools: vec![],
                    max_output_tokens: 1024,
                },
                false,
                Some("sess-1"),
            )
            .await
            .unwrap();
        while let Some(event) = stream2.next().await {
            event.unwrap();
        }

        let recorded_args = std::fs::read_to_string(&args_log).unwrap();
        let arg_lines: Vec<_> = recorded_args.lines().collect();
        assert_eq!(arg_lines.len(), 2);
        // Selecting `low` on `gemini-4-neon-high` maps to `gemini-4-neon-low` without `--effort`.
        assert!(arg_lines[0].contains("--model gemini-4-neon-low"), "{}", arg_lines[0]);
        assert!(arg_lines[0].contains("--input-format stream-json"));
        assert!(arg_lines[0].contains("--output-format stream-json"));
        assert!(!arg_lines[0].contains("--effort"));
        assert!(!arg_lines[0].contains("--print"));
        assert!(!arg_lines[0].contains("--conversation"));
        assert!(arg_lines[1].contains("--conversation conv-1"));

        let recorded_stdin = std::fs::read_to_string(&stdin_log).unwrap();
        let stdin_lines: Vec<serde_json::Value> = recorded_stdin
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(stdin_lines.len(), 2);
        let first_content = stdin_lines[0]["message"]["content"].as_str().unwrap();
        assert!(first_content.contains("Always answer briefly."), "{first_content}");
        assert!(first_content.contains("first"), "{first_content}");

        let second_content = stdin_lines[1]["message"]["content"].as_str().unwrap();
        assert!(second_content.contains("Now answer in JSON."), "{second_content}");
        assert!(second_content.contains("second-a"), "{second_content}");
        assert!(second_content.contains("second-b"), "{second_content}");
    }

    #[test]
    fn preserves_tool_calls_and_results_when_reconstructing_history() {
        let client = AgyClient {
            program: PathBuf::from("/bin/true"),
            workspace: PathBuf::from("."),
            thinking: None,
            mode: None,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        };
        let messages = vec![
            Message::System {
                content: "Stay accurate.".into(),
            },
            Message::User {
                content: "Check version".into(),
            },
            Message::Assistant {
                content: "Checking".into(),
                calls: vec![ToolCall {
                    id: "call-1".into(),
                    name: "read".into(),
                    arguments: json!({"path": "Cargo.toml"}).to_string(),
                }],
                replay: None,
            },
            Message::Tool {
                call_id: "call-1".into(),
                content: "version = \"0.1.4\"".into(),
                is_error: false,
                is_structured: None,
            },
            Message::User {
                content: "What version was that?".into(),
            },
        ];
        let (prompt, conv, system) = client.build_prompt(&messages, Some("s")).unwrap();
        assert!(conv.is_none());
        assert_eq!(system, "Stay accurate.");
        assert!(prompt.contains("System instructions:\nStay accurate."));
        assert!(prompt.contains("[Tool call call-1: read("));
        assert!(prompt.contains("[Tool result call-1]: version = \"0.1.4\""));
        assert!(prompt.contains("Current request:\nWhat version was that?"));
    }

    #[test]
    fn maps_thinking_levels_to_suffixed_models_or_effort_flag() {
        assert_eq!(
            resolve_model_and_effort("gemini-4-neon-high", Some("low")),
            ("gemini-4-neon-low".into(), None)
        );
        assert_eq!(
            resolve_model_and_effort("gemini-4-neon-high", Some("xhigh")),
            ("gemini-4-neon-xhigh".into(), None)
        );
        assert_eq!(
            resolve_model_and_effort("gemini-4-carbon-high", Some("xhigh")),
            ("gemini-4-carbon-high".into(), None)
        );
        assert_eq!(
            resolve_model_and_effort("gemini-pro-orchestrator-neon", Some("high")),
            ("gemini-pro-orchestrator-neon".into(), Some("high".into()))
        );
    }

    #[test]
    fn enabled_respects_explicit_env_and_isolated_home() {
        assert!(enabled(|name| {
            (name == "PI_AGY_BIN").then(|| "/tmp/fake-agy".into())
        }));
        assert!(!enabled(|name| (name == "PI_AGY_BIN").then(String::new)));
        assert!(!enabled(|_| None));
    }
}
