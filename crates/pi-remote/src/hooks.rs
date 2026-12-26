//! What pi-rs starts: a hook that asks before a tool runs in a session where
//! the phone spoke, and the service beside each open terminal session.
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use pi_rs_core::{
    Decision, Extension, ExtensionResult, ExtensionState, InputAction, InputEvent, InputSource,
    SessionServiceHost, ToolContext, ToolHost, UiRequest, UiResponse,
};
use serde_json::{Value, json};

use crate::gate::Gate;
use crate::{hub, service, store};

/// Tools that only read local state run without asking.
const READ_ONLY_TOOLS: &[&str] = &["read", "read_text", "grep", "find", "ls"];
/// The phone gets the arguments up to this size, or none of them.
const MAX_ARGUMENT_BYTES: usize = 256 * 1024;
/// What fits above the answers in a terminal of the usual 80 by 24.
const SHOWN_ROWS: usize = 12;
const SHOWN_COLUMNS: usize = 72;

/// The only two answers. The words say what the person at the Mac has seen.
pub(crate) const NO: &str = "No";
const YES: &str = "Yes";
const YES_UNSEEN: &str = "Yes, although only the start is shown here";

/// Set for the processes that the hub runs. They ask before every tool.
pub(crate) const CHILD_ENV: &str = "PI_REMOTE_CHILD";

pub(crate) struct Remote;

fn session() -> Option<PathBuf> {
    if std::env::var_os(CHILD_ENV).is_some() {
        return None;
    }
    std::env::var_os(pi_rs_extensions::SESSION_FILE_ENV).map(PathBuf::from)
}

/// The part of `text` that takes up to `SHOWN_ROWS` rows once it is wrapped.
fn first_rows(text: &str) -> &str {
    let (mut row, mut column) = (1, 0);
    for (index, character) in text.char_indices() {
        // Anything but ASCII may be two columns wide; a tab is wider still.
        let width = match character {
            '\t' => 8,
            character if character.is_ascii() => 1,
            _ => 2,
        };
        if character == '\n' || column + width > SHOWN_COLUMNS {
            row += 1;
            column = 0;
        }
        if row > SHOWN_ROWS {
            return &text[..index];
        }
        if character != '\n' {
            column += width;
        }
    }
    text
}

/// The question for the terminal, and whether it shows the whole call.
fn question(tool: &str, args: &Value, code: &str) -> (String, bool) {
    let call = crate::transcript::describe(tool, args, |_| None);
    let text = match call.diff {
        Some(diff) => format!("{}\n\n{diff}", call.detail),
        None => call.detail,
    };
    let start = first_rows(&text);
    let whole = start.len() == text.len();
    let text = if whole {
        text
    } else {
        format!("{start}\n… There is more. The phone shows all of it.")
    };
    (
        format!("Your phone asks to run {tool} ({code})\n\n{text}"),
        whole,
    )
}

/// Tell the hub what the coming dialog is about. `Some(true)` when the phone
/// allowed file changes for the whole session.
fn announce(directory: &Path, value: &Value) -> Option<bool> {
    let mut stream = std::os::unix::net::UnixStream::connect(hub::socket(directory)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    service::say(&mut stream, value).ok()?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).ok()?;
    Some(serde_json::from_str::<Value>(&line).ok()?["allowed"] == true)
}

#[async_trait::async_trait]
impl Extension for Remote {
    fn id(&self) -> &str {
        "remote"
    }

    fn handles_session_service(&self) -> bool {
        true
    }

    async fn session_service(&self, host: SessionServiceHost) -> ExtensionResult<()> {
        if std::env::var_os(CHILD_ENV).is_none() {
            service::run(host).await;
        }
        Ok(())
    }

    fn handles_input(&self) -> bool {
        true
    }

    async fn input(
        &self,
        event: &InputEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<InputAction> {
        // What joins a running turn does not start one.
        if event.source == InputSource::Interactive
            && event.streaming_behavior.is_none()
            && let Some(session) = session()
        {
            // On failure the session keeps asking.
            let _ = Gate::new(&store::directory(), &session)
                .typed_locally(std::os::unix::process::parent_id());
        }
        Ok(InputAction::Continue)
    }

    /// Reached only where the host offers no UI to hooks.
    async fn before_tool(
        &self,
        name: &str,
        _: &Value,
        _: &ToolContext,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        Ok(if must_ask(name).is_some() {
            Decision::Deny("Tool permission could not be requested.".into())
        } else {
            Decision::Allow
        })
    }

    fn handles_before_tool_host(&self) -> bool {
        true
    }

    async fn before_tool_with_host(
        &self,
        name: &str,
        args: &Value,
        context: &ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Decision> {
        let Some(session) = must_ask(name) else {
            return Ok(Decision::Allow);
        };
        if !host.has_ui() {
            return Ok(Decision::Deny(
                "Tool permission could not be requested.".into(),
            ));
        }
        // The code ties the dialog to this call: two calls may look alike.
        let code = context.operation_id.simple().to_string();
        let (title, whole) = question(name, args, &code[code.len() - 8..]);
        let shown = if args.to_string().len() > MAX_ARGUMENT_BYTES {
            json!({"truncated": "arguments are too large to display"})
        } else {
            args.clone()
        };
        let ask = json!({
            "type":"ask","path":session,"title":title,
            "request":{"toolName":name,"args":shown}
        });
        // Without the hub, the person at the Mac still decides.
        if announce(&store::directory(), &ask) == Some(true) {
            return Ok(Decision::Allow);
        }
        let yes = if whole { YES } else { YES_UNSEEN };
        let response = host
            .ui(UiRequest::Select {
                title,
                // The first option is selected, so a stray Enter refuses.
                options: vec![NO.into(), yes.into()],
                timeout: None,
            })
            .await?;
        Ok(match response {
            UiResponse::Text(answer) if answer == yes => Decision::Allow,
            _ => Decision::Deny("The user did not allow this tool call.".into()),
        })
    }
}

/// The session in which this tool may not run unasked.
fn must_ask(tool: &str) -> Option<PathBuf> {
    if READ_ONLY_TOOLS.contains(&tool) {
        return None;
    }
    session().filter(|session| Gate::new(&store::directory(), session).asks())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_terminal_shows_words_and_says_when_there_is_more() {
        let (text, whole) = question("bash", &json!({"command":"make test"}), "1a2b3c4d");
        assert!(whole);
        assert_eq!(text, "Your phone asks to run bash (1a2b3c4d)\n\nmake test");
        for command in ["a".repeat(900), "あ".repeat(450), "a\n".repeat(13)] {
            let (text, whole) = question("bash", &json!({"command":command}), "1");
            assert!(!whole && text.contains("There is more"));
        }
    }
}
