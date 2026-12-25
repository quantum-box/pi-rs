//! Port of Pi's `inline-bash.ts`: `!{command}` in a prompt is replaced with the
//! command's output before the model sees it.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use pi_rs_core::{
    Extension, ExtensionResult, ExtensionState, InputAction, InputEvent, InputSource, ToolHost,
    UiRequest,
};
use pi_rs_extensions::{ExecOptions, exec_command};
use regex::Regex;

const TIMEOUT: Duration = Duration::from_secs(30);
const PREVIEW_CHARS: usize = 50;

pub struct InlineBash {
    workspace: PathBuf,
    pattern: Regex,
}

impl InlineBash {
    pub fn new(workspace: &Path) -> Self {
        Self {
            workspace: workspace.to_owned(),
            pattern: Regex::new(r"!\{([^}]+)\}").expect("static pattern"),
        }
    }

    /// Only words a person sent are expanded, not messages other extensions
    /// submit. A whole-line `!command` keeps its own meaning.
    fn applies(&self, event: &InputEvent) -> bool {
        if matches!(event.source, InputSource::Extension) {
            return false;
        }
        let line = event.text.trim_start();
        if line.starts_with('!') && !line.starts_with("!{") {
            return false;
        }
        self.pattern.is_match(&event.text)
    }

    /// The new text, and one line for each command to show the user.
    async fn expand(&self, text: &str) -> (String, Vec<String>) {
        let mut result = String::with_capacity(text.len());
        let mut notes = Vec::new();
        let mut end = 0;
        for captures in self.pattern.captures_iter(text) {
            let matched = captures.get(0).expect("whole match");
            let command = &captures[1];
            let run = exec_command(
                "bash",
                &["-c".into(), command.into()],
                &self.workspace,
                &ExecOptions {
                    timeout: Some(TIMEOUT),
                    max_buffer: Some(1024 * 1024),
                    ..Default::default()
                },
            )
            .await;
            let (output, failure) = match run {
                Ok(run) => {
                    let output = if run.stdout.is_empty() {
                        run.stderr.trim()
                    } else {
                        run.stdout.trim()
                    };
                    let failure = if run.killed {
                        Some("timed out".to_owned())
                    } else {
                        (run.code != 0 && !run.stderr.is_empty())
                            .then(|| format!("exit code {}", run.code))
                    };
                    (output.to_owned(), failure)
                }
                Err(error) => (format!("[error: {error}]"), Some(error.to_string())),
            };
            result.push_str(&text[end..matched.start()]);
            result.push_str(&output);
            end = matched.end();
            let mut preview: String = output.chars().take(PREVIEW_CHARS).collect();
            if preview.len() < output.len() {
                preview.push_str("...");
            }
            let status = failure.map(|why| format!(" ({why})")).unwrap_or_default();
            notes.push(format!("!{{{command}}}{status} -> \"{preview}\""));
        }
        result.push_str(&text[end..]);
        (result, notes)
    }
}

#[async_trait]
impl Extension for InlineBash {
    fn id(&self) -> &str {
        "inline-bash"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn handles_input(&self) -> bool {
        true
    }

    async fn input(
        &self,
        event: &InputEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<InputAction> {
        if !self.applies(event) {
            return Ok(InputAction::Continue);
        }
        let (text, _) = self.expand(&event.text).await;
        Ok(InputAction::Transform { text, images: None })
    }

    async fn input_with_host(
        &self,
        event: &InputEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<InputAction> {
        if !self.applies(event) {
            return Ok(InputAction::Continue);
        }
        let (text, notes) = self.expand(&event.text).await;
        if host.has_ui() {
            let _ = host
                .ui(UiRequest::Notify {
                    message: format!(
                        "Expanded {} inline command(s):\n{}",
                        notes.len(),
                        notes.join("\n")
                    ),
                    level: Some("info".into()),
                })
                .await;
        }
        Ok(InputAction::Transform { text, images: None })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn event(text: &str, source: InputSource) -> InputEvent {
        InputEvent {
            text: text.into(),
            images: Vec::new(),
            source,
            streaming_behavior: None,
        }
    }

    async fn transformed(text: &str, source: InputSource) -> Option<String> {
        let workspace = tempfile::tempdir().unwrap();
        std::fs::write(workspace.path().join("name"), "pi\n").unwrap();
        match InlineBash::new(workspace.path())
            .input(&event(text, source), None)
            .await
            .unwrap()
        {
            InputAction::Transform { text, .. } => Some(text),
            _ => None,
        }
    }

    #[tokio::test]
    async fn each_pattern_is_replaced_in_the_workspace() {
        let text = transformed("a !{cat name} b !{echo two} c", InputSource::Interactive).await;
        assert_eq!(text.as_deref(), Some("a pi b two c"));
    }

    #[tokio::test]
    async fn shell_lines_plain_text_and_extension_input_are_left_alone() {
        for (text, source) in [
            ("!echo !{echo x}", InputSource::Interactive),
            ("no command", InputSource::Rpc),
            ("!{echo x}", InputSource::Extension),
        ] {
            assert_eq!(transformed(text, source).await, None, "{text}");
        }
    }
}
