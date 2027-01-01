//! pi-rs extension: delegate tasks to the official Google Antigravity CLI (`agy`).
//!
//! Upstream Pi has no corresponding extension. Running the unmodified `agy`
//! binary in print mode (`--print --output-format json`) lets users with a
//! Google AI Pro/Ultra or Workspace Antigravity subscription use Gemini models
//! without extracting OAuth tokens for third-party API calls.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    CancellationToken, Extension, ExtensionCommandEffects, ExtensionProvider, ExtensionResult,
    ExtensionState, Message, Outcome, Tool, ToolContext, ToolHost, ToolSpec,
};
use pi_rs_extensions::{ExecOptions, exec_command};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::Host;
use crate::agy_provider::AgyProvider;
use crate::ask::notify;

/// Override the `agy` executable path (useful for custom installs and tests).
const AGY_BIN_ENV: &str = "PI_AGY_BIN";
/// Each reply is capped before it enters the parent conversation context.
const OUTPUT_CAP: usize = 50 * 1024;
/// A prompt travels as one command-line argument.
const PROMPT_CAP: usize = 100 * 1024;

const VALID_EFFORTS: &[&str] = &["none", "low", "medium", "high", "xhigh", "max"];
const VALID_MODES: &[&str] = &["plan", "accept-edits", "auto"];

const USAGE: &str = "Usage:\n\
  /agy <prompt>\n\
  /agy [--model <id>] [--effort <none|low|medium|high|xhigh|max>] [--mode <plan|accept-edits|auto>] [--conversation <id>] [--sandbox] <prompt>\n\
  /agy models\n\
  /agy status";

pub struct Agy {
    tool: Arc<AgyTool>,
    provider: Arc<AgyProvider>,
}

impl Agy {
    pub fn new(host: &Host) -> Self {
        Self {
            tool: Arc::new(AgyTool {
                workspace: host.workspace.clone(),
                program_override: None,
            }),
            provider: Arc::new(AgyProvider::new(None)),
        }
    }

    #[cfg(test)]
    fn with_program(workspace: PathBuf, program: PathBuf) -> Self {
        Self {
            tool: Arc::new(AgyTool {
                workspace,
                program_override: Some(program.clone()),
            }),
            provider: Arc::new(AgyProvider::new(Some(program))),
        }
    }
}

#[async_trait]
impl Extension for Agy {
    fn id(&self) -> &str {
        "agy"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn providers(&self) -> Vec<Arc<dyn ExtensionProvider>> {
        vec![self.provider.clone()]
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![self.tool.clone()]
    }

    fn commands(&self) -> &[&str] {
        &["agy"]
    }

    fn command_description(&self, _: &str) -> Option<&str> {
        Some("Run the Google Antigravity CLI (agy) in this workspace")
    }

    fn handles_conversation_command(&self, _: &str) -> bool {
        true
    }

    async fn conversation_command(
        &self,
        _: &str,
        arguments: &str,
        _: &[Message],
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<ExtensionCommandEffects> {
        if !host.has_ui() {
            return Err("agy command needs an interactive session".into());
        }
        let trimmed = arguments.trim();
        if trimmed.is_empty() || trimmed == "help" || trimmed == "--help" {
            notify(&host, USAGE, "info").await;
            return Ok(ExtensionCommandEffects::default());
        }
        let cancellation = CancellationToken::new();
        if trimmed == "status" {
            notify(&host, "Checking agy login status...", "info").await;
            match self.tool.run_status(cancellation).await {
                Ok(output) => notify(&host, &output, "info").await,
                Err(error) => notify(&host, &error, "error").await,
            }
            return Ok(ExtensionCommandEffects::default());
        }
        if trimmed == "models" {
            notify(&host, "Fetching agy models...", "info").await;
            match self.tool.run_models(cancellation).await {
                Ok(output) => notify(&host, &output, "info").await,
                Err(error) => notify(&host, &error, "error").await,
            }
            return Ok(ExtensionCommandEffects::default());
        }
        let request = match parse_command_arguments(trimmed) {
            Ok(request) => request,
            Err(error) => {
                notify(&host, &format!("{error}\n\n{USAGE}"), "error").await;
                return Ok(ExtensionCommandEffects::default());
            }
        };
        let label = match &request.model {
            Some(model) => format!("Running agy ({model})..."),
            None => "Running agy...".into(),
        };
        notify(&host, &label, "info").await;
        match self.tool.run_prompt(request, cancellation).await {
            Ok(output) => notify(&host, &output, "info").await,
            Err(error) => notify(&host, &error, "error").await,
        }
        Ok(ExtensionCommandEffects::default())
    }
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
struct AgyRequest {
    prompt: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    conversation: Option<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    sandbox: bool,
}

#[derive(Deserialize)]
struct AgyJsonOutput {
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    response: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

struct AgyTool {
    workspace: PathBuf,
    program_override: Option<PathBuf>,
}

impl AgyTool {
    fn resolve_program(&self) -> Result<String, String> {
        if let Some(program) = &self.program_override {
            return Ok(program.to_string_lossy().into_owned());
        }
        if let Ok(value) = std::env::var(AGY_BIN_ENV) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_owned());
            }
        }
        if let Some(found) = find_in_path("agy") {
            return Ok(found.to_string_lossy().into_owned());
        }
        if let Some(home) = home_dir() {
            let candidate = home.join(".local").join("bin").join("agy");
            if is_executable_file(&candidate) {
                return Ok(candidate.to_string_lossy().into_owned());
            }
        }
        Err(
            "Antigravity CLI (`agy`) was not found on PATH or at ~/.local/bin/agy. \
             Install it with `curl -fsSL https://antigravity.google/cli/install.sh | bash` \
             and run `agy login` (or set PI_AGY_BIN)."
                .into(),
        )
    }

    fn build_prompt_arguments(request: &AgyRequest) -> Result<Vec<String>, String> {
        let prompt = request.prompt.trim();
        if prompt.is_empty() {
            return Err("prompt must not be empty".into());
        }
        if prompt.len() > PROMPT_CAP {
            return Err(format!("prompt exceeds {PROMPT_CAP} bytes"));
        }
        let mut args = Vec::new();
        if let Some(model) = request
            .model
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            args.extend(["--model".into(), model.to_owned()]);
        }
        if let Some(effort) = request
            .effort
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            if !VALID_EFFORTS.contains(&effort) {
                return Err(format!(
                    "invalid effort {effort:?}; expected one of: {}",
                    VALID_EFFORTS.join(", ")
                ));
            }
            args.extend(["--effort".into(), effort.to_owned()]);
        }
        if let Some(mode) = request
            .mode
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            if !VALID_MODES.contains(&mode) {
                return Err(format!(
                    "invalid mode {mode:?}; expected one of: {}",
                    VALID_MODES.join(", ")
                ));
            }
            args.extend(["--mode".into(), mode.to_owned()]);
        }
        if let Some(conversation) = request
            .conversation
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            args.extend(["--conversation".into(), conversation.to_owned()]);
        }
        if request.sandbox {
            args.push("--sandbox".into());
        }
        args.extend([
            "--output-format".into(),
            "json".into(),
            format!("--print={prompt}"),
        ]);
        Ok(args)
    }

    async fn exec(
        &self,
        args: Vec<String>,
        cwd: PathBuf,
        cancellation: CancellationToken,
    ) -> Result<pi_rs_extensions::ExecResult, String> {
        let program = self.resolve_program()?;
        // The host drops this future on cancellation. Run the child in its own
        // task so SIGINT still reaches `agy` when dropped.
        let stop = cancellation.child_token();
        let _stop_on_drop = stop.clone().drop_guard();
        let run = tokio::spawn(async move {
            let options = ExecOptions {
                cancellation: Some(stop),
                max_buffer: Some(8 * 1024 * 1024),
                interrupt: true,
                ..Default::default()
            };
            exec_command(&program, &args, &cwd, &options).await
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
        if run.killed {
            return Err("agy was aborted".into());
        }
        Ok(run)
    }

    async fn run_prompt(
        &self,
        request: AgyRequest,
        cancellation: CancellationToken,
    ) -> Result<String, String> {
        let args = Self::build_prompt_arguments(&request)?;
        let cwd = match request
            .cwd
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            Some(path) => self.workspace.join(path),
            None => self.workspace.clone(),
        };
        let run = self.exec(args, cwd, cancellation).await?;
        format_prompt_result(&run.stdout, &run.stderr, run.code)
    }

    async fn run_status(&self, cancellation: CancellationToken) -> Result<String, String> {
        let args = vec!["login".into(), "--status".into()];
        let run = self
            .exec(args, self.workspace.clone(), cancellation)
            .await?;
        let text = clean_cli_text(if !run.stdout.trim().is_empty() {
            &run.stdout
        } else {
            &run.stderr
        });
        if run.code != 0 {
            let detail = if text.is_empty() {
                "Not signed in.".to_owned()
            } else {
                text
            };
            return Err(capped(format!(
                "{detail}\nRun `agy login` in a terminal to sign in."
            )));
        }
        Ok(capped(text))
    }

    async fn run_models(&self, cancellation: CancellationToken) -> Result<String, String> {
        let args = vec!["models".into()];
        let run = self
            .exec(args, self.workspace.clone(), cancellation)
            .await?;
        if run.code != 0 {
            return Err(format_process_error(&run.stdout, &run.stderr, run.code));
        }
        let cleaned = clean_cli_text(&run.stdout);
        if cleaned.is_empty() {
            return Err("agy models returned no models".into());
        }
        Ok(capped(cleaned))
    }
}

#[async_trait]
impl Tool for AgyTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "agy".into(),
            description: "Delegate a task to the official Google Antigravity CLI (`agy`) using \
                 the user's signed-in Antigravity account (for example Google AI Ultra with \
                 Gemini 4 Neon, Carbon, Hydrogen, or Helium). Returns the response and a \
                 conversation_id you can pass back to continue the same agy session."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "prompt": {
                        "type": "string",
                        "description": "Task or prompt to run in `agy --print`"
                    },
                    "model": {
                        "type": "string",
                        "description": "Optional agy model ID (for example gemini-4-neon-high, gemini-4-carbon-high, gemini-helium-high, gemini-4-hydrogen-high)"
                    },
                    "effort": {
                        "type": "string",
                        "enum": VALID_EFFORTS,
                        "description": "Optional reasoning effort level"
                    },
                    "mode": {
                        "type": "string",
                        "enum": VALID_MODES,
                        "description": "Optional agy execution mode (plan, accept-edits, auto)"
                    },
                    "conversation": {
                        "type": "string",
                        "description": "Optional agy conversation_id from a previous call to continue that conversation"
                    },
                    "cwd": {
                        "type": "string",
                        "description": "Optional working directory relative to the workspace"
                    },
                    "sandbox": {
                        "type": "boolean",
                        "description": "Run agy with --sandbox enabled"
                    }
                },
                "required": ["prompt"]
            }),
        }
    }

    /// An external coding agent can run longer than a regular tool timeout.
    fn use_default_timeout(&self) -> bool {
        false
    }

    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        let request: AgyRequest = match serde_json::from_value(arguments) {
            Ok(request) => request,
            Err(error) => return Outcome::Failed(format!("Invalid parameters: {error}")),
        };
        match self.run_prompt(request, context.cancellation).await {
            Ok(output) => Outcome::Succeeded(output),
            Err(error) => Outcome::Failed(error),
        }
    }
}

fn format_prompt_result(stdout: &str, stderr: &str, code: i32) -> Result<String, String> {
    if let Some(parsed) = parse_json_output(stdout) {
        let status_ok = parsed
            .status
            .as_deref()
            .is_none_or(|status| status.eq_ignore_ascii_case("SUCCESS"));
        if code == 0 && status_ok {
            let mut body = parsed.response.unwrap_or_default().trim().to_owned();
            if body.is_empty() {
                body = "(empty response)".into();
            }
            if let Some(id) = parsed
                .conversation_id
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                body.push_str(&format!("\n\n[agy conversation_id: {id}]"));
            }
            return Ok(capped(body));
        }
        if let Some(error) = parsed.error.as_deref().filter(|v| !v.trim().is_empty()) {
            return Err(append_login_hint(capped(error.trim().to_owned())));
        }
        if let Some(status) = parsed.status.as_deref()
            && !status.eq_ignore_ascii_case("SUCCESS")
        {
            let detail = parsed
                .response
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .or_else(|| {
                    let s = stderr.trim();
                    (!s.is_empty()).then_some(s)
                })
                .unwrap_or("request did not succeed");
            return Err(append_login_hint(capped(format!(
                "agy returned status {status}: {detail}"
            ))));
        }
    }
    if code != 0 {
        return Err(format_process_error(stdout, stderr, code));
    }
    let text = clean_cli_text(stdout);
    if text.is_empty() {
        return Ok("(empty response)".into());
    }
    Ok(capped(text))
}

fn format_process_error(stdout: &str, stderr: &str, code: i32) -> String {
    let raw = if !stderr.trim().is_empty() {
        stderr
    } else {
        stdout
    };
    let detail = clean_cli_text(raw);
    let message = if detail.is_empty() {
        format!("agy exited with status {code}")
    } else {
        format!("agy exited with status {code}: {detail}")
    };
    append_login_hint(capped(message))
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

/// Extract the final JSON object emitted by `agy --output-format json`,
/// ignoring any leading warning lines or spinner frames.
fn parse_json_output(stdout: &str) -> Option<AgyJsonOutput> {
    let trimmed = stdout.trim();
    if let Ok(parsed) = serde_json::from_str::<AgyJsonOutput>(trimmed) {
        return Some(parsed);
    }
    for line in trimmed.lines().rev() {
        let candidate = line.trim();
        if candidate.starts_with('{')
            && candidate.ends_with('}')
            && let Ok(parsed) = serde_json::from_str::<AgyJsonOutput>(candidate)
        {
            return Some(parsed);
        }
    }
    None
}

/// Strip carriage-return spinner frames (keeping the final segment of each
/// line) and basic ANSI CSI sequences from CLI output.
fn clean_cli_text(raw: &str) -> String {
    let mut lines = Vec::new();
    for line in raw.lines() {
        let last = line.rsplit('\r').next().unwrap_or(line);
        let stripped = strip_ansi(last);
        let trimmed = stripped.trim_end();
        if !trimmed.is_empty() {
            lines.push(trimmed.to_owned());
        }
    }
    lines.join("\n")
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn capped(mut output: String) -> String {
    if output.len() <= OUTPUT_CAP {
        return output;
    }
    let mut end = OUTPUT_CAP;
    while !output.is_char_boundary(end) {
        end -= 1;
    }
    let dropped = output.len() - end;
    output.truncate(end);
    output.push_str(&format!("\n\n[Output truncated: {dropped} bytes omitted.]"));
    output
}

fn find_in_path(name: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    std::env::split_paths(&paths)
        .map(|dir| dir.join(name))
        .find(|candidate| is_executable_file(candidate))
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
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

/// Parse leading flags from `/agy [--model ...] [--effort ...] [--mode ...] [--conversation ...] [--sandbox] <prompt>`.
/// Once the first non-flag token is seen, the rest of the input is preserved verbatim as the prompt.
fn parse_command_arguments(input: &str) -> Result<AgyRequest, String> {
    let mut request = AgyRequest::default();
    let mut rest = input.trim_start();
    while rest.starts_with("--") {
        let (token, after_token) = take_token(rest)?;
        if token == "--" {
            rest = after_token.trim_start();
            break;
        }
        if token == "--sandbox" {
            request.sandbox = true;
            rest = after_token.trim_start();
            continue;
        }
        let (flag, inline_value) = match token.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_owned())),
            None => (token.as_str(), None),
        };
        let target = match flag {
            "--model" => &mut request.model,
            "--effort" => &mut request.effort,
            "--mode" => &mut request.mode,
            "--conversation" => &mut request.conversation,
            "--cwd" => &mut request.cwd,
            _ => return Err(format!("Unknown option: {flag}")),
        };
        let (value, next) = match inline_value {
            Some(value) => (value, after_token),
            None => {
                let after = after_token.trim_start();
                if after.is_empty() {
                    return Err(format!("Option {flag} requires a value"));
                }
                take_token(after)?
            }
        };
        *target = Some(value);
        rest = next.trim_start();
    }
    let prompt = rest.trim();
    if prompt.is_empty() {
        return Err("Missing prompt".into());
    }
    request.prompt = prompt.to_owned();
    Ok(request)
}

fn take_token(input: &str) -> Result<(String, &str), String> {
    let mut out = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (index, ch) in input.char_indices() {
        if escaped {
            out.push(ch);
            escaped = false;
            continue;
        }
        if let Some(q) = quote {
            if ch == '\\' && q == '"' {
                escaped = true;
            } else if ch == q {
                quote = None;
            } else {
                out.push(ch);
            }
            continue;
        }
        match ch {
            '"' | '\'' => quote = Some(ch),
            '\\' => escaped = true,
            c if c.is_whitespace() => return Ok((out, &input[index..])),
            _ => out.push(ch),
        }
    }
    if quote.is_some() {
        return Err("Unterminated quote in /agy arguments".into());
    }
    if escaped {
        out.push('\\');
    }
    Ok((out, ""))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::testing::{Host as Dialogs, context};
    use pi_rs_core::{UiRequest, UiResponse};
    use std::os::unix::fs::PermissionsExt;

    fn write_fake_agy(dir: &Path, body: &str) -> PathBuf {
        let program = dir.join("agy");
        std::fs::write(&program, body).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        program
    }

    fn notices(host: &Dialogs) -> Vec<(String, Option<String>)> {
        host.requests()
            .into_iter()
            .filter_map(|request| match request {
                UiRequest::Notify { message, level } => Some((message, level)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn parses_command_flags_and_preserves_prompt() {
        let parsed = parse_command_arguments(
            r#"--model "Gemini Neon (High)" --effort high --mode plan --sandbox Summarize the diff --with flags"#,
        )
        .unwrap();
        assert_eq!(parsed.model.as_deref(), Some("Gemini Neon (High)"));
        assert_eq!(parsed.effort.as_deref(), Some("high"));
        assert_eq!(parsed.mode.as_deref(), Some("plan"));
        assert!(parsed.sandbox);
        assert_eq!(parsed.prompt, "Summarize the diff --with flags");

        let inline = parse_command_arguments("--model=gemini-4-neon-high -- --weird").unwrap();
        assert_eq!(inline.model.as_deref(), Some("gemini-4-neon-high"));
        assert_eq!(inline.prompt, "--weird");

        assert!(parse_command_arguments("--unknown foo").is_err());
        assert!(parse_command_arguments("--model").is_err());
        assert!(parse_command_arguments("--sandbox").is_err());
    }

    #[test]
    fn cleans_spinner_frames_and_extracts_json_after_warnings() {
        let cleaned = clean_cli_text("\r⠋ Fetching...\r⠙ Fetching...\rgemini-4-neon-high\n");
        assert_eq!(cleaned, "gemini-4-neon-high");

        let out = format_prompt_result(
            "warning: something\n{\"conversation_id\":\"conv-1\",\"status\":\"SUCCESS\",\"response\":\"OK\\n\"}\n",
            "",
            0,
        )
        .unwrap();
        assert_eq!(out, "OK\n\n[agy conversation_id: conv-1]");
    }

    #[tokio::test]
    async fn tool_invokes_agy_with_flags_and_returns_response_and_conversation_id() {
        let root = tempfile::tempdir().unwrap();
        let args_file = root.path().join("args.txt");
        let program = write_fake_agy(
            root.path(),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n\
                 printf '%s\\n' '{{\"conversation_id\":\"c-42\",\"status\":\"SUCCESS\",\"response\":\"Hello from agy\\n\"}}'\n",
                args_file.display()
            ),
        );
        let extension = Agy::with_program(root.path().to_path_buf(), program);
        let tool = &extension.tools()[0];
        let outcome = tool
            .invoke(
                json!({
                    "prompt": "-starts with dash",
                    "model": "gemini-4-neon-high",
                    "effort": "high",
                    "mode": "plan",
                    "conversation": "prev-1",
                    "sandbox": true
                }),
                context(),
            )
            .await;
        assert!(
            matches!(&outcome, Outcome::Succeeded(text) if text == "Hello from agy\n\n[agy conversation_id: c-42]"),
            "{outcome:?}"
        );
        let recorded = std::fs::read_to_string(&args_file).unwrap();
        let lines: Vec<_> = recorded.lines().collect();
        assert_eq!(
            lines,
            [
                "--model",
                "gemini-4-neon-high",
                "--effort",
                "high",
                "--mode",
                "plan",
                "--conversation",
                "prev-1",
                "--sandbox",
                "--output-format",
                "json",
                "--print=-starts with dash",
            ]
        );
    }

    #[tokio::test]
    async fn tool_rejects_invalid_effort_and_mode() {
        let root = tempfile::tempdir().unwrap();
        let program = write_fake_agy(root.path(), "#!/bin/sh\nexit 0\n");
        let extension = Agy::with_program(root.path().to_path_buf(), program);
        let tool = &extension.tools()[0];

        let bad_effort = tool
            .invoke(json!({"prompt": "hi", "effort": "ultra"}), context())
            .await;
        assert!(matches!(bad_effort, Outcome::Failed(msg) if msg.contains("invalid effort")));

        let bad_mode = tool
            .invoke(json!({"prompt": "hi", "mode": "yolo"}), context())
            .await;
        assert!(matches!(bad_mode, Outcome::Failed(msg) if msg.contains("invalid mode")));
    }

    #[tokio::test]
    async fn command_supports_status_models_and_prompt() {
        let root = tempfile::tempdir().unwrap();
        let program = write_fake_agy(
            root.path(),
            "#!/bin/sh\n\
             if [ \"$1\" = \"login\" ] && [ \"$2\" = \"--status\" ]; then\n\
               echo 'Signed in as user@example.com'\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"models\" ]; then\n\
               printf '\\rFetching...\\rgemini-4-neon-high  Gemini Neon (High)\\n'\n\
               exit 0\n\
             fi\n\
             printf '%s\\n' '{\"conversation_id\":\"c-9\",\"status\":\"SUCCESS\",\"response\":\"Done\\n\"}'\n",
        );
        let extension = Agy::with_program(root.path().to_path_buf(), program);

        let dialogs = Arc::new(Dialogs::answering(UiResponse::Cancelled));
        extension
            .conversation_command("agy", "status", &[], None, dialogs.clone())
            .await
            .unwrap();
        assert_eq!(
            notices(&dialogs).last().unwrap().0,
            "Signed in as user@example.com"
        );

        let dialogs = Arc::new(Dialogs::answering(UiResponse::Cancelled));
        extension
            .conversation_command("agy", "models", &[], None, dialogs.clone())
            .await
            .unwrap();
        assert_eq!(
            notices(&dialogs).last().unwrap().0,
            "gemini-4-neon-high  Gemini Neon (High)"
        );

        let dialogs = Arc::new(Dialogs::answering(UiResponse::Cancelled));
        extension
            .conversation_command(
                "agy",
                "--model gemini-4-neon-high Say hi",
                &[],
                None,
                dialogs.clone(),
            )
            .await
            .unwrap();
        assert_eq!(
            notices(&dialogs).last().unwrap().0,
            "Done\n\n[agy conversation_id: c-9]"
        );
    }

    #[tokio::test]
    async fn dropped_tool_call_interrupts_agy_process() {
        let root = tempfile::tempdir().unwrap();
        let marker = root.path().join("interrupted");
        let program = write_fake_agy(
            root.path(),
            &format!(
                "#!/bin/sh\ntrap 'echo yes > {}; exit 130' INT\nsleep 30 >/dev/null 2>&1 &\nwait\n",
                marker.display()
            ),
        );
        let extension = Agy::with_program(root.path().to_path_buf(), program);
        let tool = &extension.tools()[0];
        let call = tool.invoke(json!({"prompt": "wait"}), context());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), call)
                .await
                .is_err()
        );
        for _ in 0..100 {
            if marker.exists() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("agy child process was not interrupted");
    }
}
