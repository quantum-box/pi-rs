//! Port of Pi's `permission-gate.ts`: ask before a dangerous shell command.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    Decision, Extension, ExtensionResult, ExtensionState, ToolContext, ToolHost, UiRequest,
    UiResponse,
};
use regex::{Regex, RegexSet};
use serde_json::Value;

/// The dialog stays readable and below the UI request limit.
const MAX_SHOWN_CHARS: usize = 4000;

pub struct PermissionGate {
    dangerous: RegexSet,
    /// PowerShell's recursive delete, under its aliases too.
    powershell: Regex,
}

impl Default for PermissionGate {
    fn default() -> Self {
        Self {
            dangerous: RegexSet::new([
                r"(?i)\brm\s+(-rf?|--recursive)",
                r"(?i)\bsudo\b",
                r"(?i)\b(chmod|chown)\b.*777",
            ])
            .expect("static patterns"),
            powershell: Regex::new(
                r"(?i)\b(Remove-Item|ri|rm|rmdir|rd|del|erase)\b[^\n|;]*\s-r(e(c(u(r(se?)?)?)?)?)?\b",
            )
            .expect("static pattern"),
        }
    }
}

impl PermissionGate {
    fn dangerous_command<'a>(&self, tool: &str, args: &'a Value) -> Option<&'a str> {
        // `powershell` is pi-rs's default shell tool on Windows.
        matches!(tool, "bash" | "powershell")
            .then(|| args["command"].as_str())
            .flatten()
            .filter(|command| {
                self.dangerous.is_match(command)
                    || (tool == "powershell" && self.powershell.is_match(command))
            })
    }
}

fn no_ui() -> Decision {
    Decision::Deny("Dangerous command blocked (no UI for confirmation)".into())
}

fn shown(command: &str) -> String {
    match command.char_indices().nth(MAX_SHOWN_CHARS) {
        Some((end, _)) => format!(
            "{}\n  … ({} more characters)",
            &command[..end],
            command[end..].chars().count()
        ),
        None => command.to_owned(),
    }
}

#[async_trait]
impl Extension for PermissionGate {
    fn id(&self) -> &str {
        "permission-gate"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    /// Reached only where the host offers no UI to hooks.
    async fn before_tool(
        &self,
        name: &str,
        args: &Value,
        _: &ToolContext,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        Ok(match self.dangerous_command(name, args) {
            Some(_) => no_ui(),
            None => Decision::Allow,
        })
    }

    fn handles_before_tool_host(&self) -> bool {
        true
    }

    async fn before_tool_with_host(
        &self,
        name: &str,
        args: &Value,
        _: &ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<Decision> {
        let Some(command) = self.dangerous_command(name, args) else {
            return Ok(Decision::Allow);
        };
        if !host.has_ui() {
            return Ok(no_ui());
        }
        let response = host
            .ui(UiRequest::Select {
                title: format!("⚠️ Dangerous command:\n\n  {}\n\nAllow?", shown(command)),
                options: vec!["Yes".into(), "No".into()],
                timeout: None,
            })
            .await?;
        Ok(match response {
            UiResponse::Text(choice) if choice == "Yes" => Decision::Allow,
            UiResponse::Text(_) => Decision::Deny("Blocked by user".into()),
            // A host that cannot show the dialog cancels it.
            _ => Decision::Deny("Dangerous command blocked (not confirmed)".into()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Host, context};
    use serde_json::json;

    async fn decide(host: Host, tool: &str, command: &str) -> (Decision, Vec<UiRequest>) {
        let host = Arc::new(host);
        let decision = PermissionGate::default()
            .before_tool_with_host(
                tool,
                &json!({ "command": command }),
                &context(),
                None,
                host.clone(),
            )
            .await
            .unwrap();
        (decision, host.requests())
    }

    #[tokio::test]
    async fn ordinary_commands_and_other_tools_run_without_asking() {
        for (tool, command) in [
            ("bash", "ls -la"),
            ("bash", "rm notes.txt"),
            ("read", "sudo"),
        ] {
            let (decision, requests) = decide(Host::headless(), tool, command).await;
            assert_eq!(decision, Decision::Allow, "{tool} {command}");
            assert!(requests.is_empty());
        }
    }

    #[tokio::test]
    async fn dangerous_commands_are_blocked_without_a_ui() {
        for command in [
            "rm -rf build",
            "RM -r build",
            "rm --recursive build",
            "sudo true",
            "chmod -R 777 .",
            "chown 777 file",
        ] {
            let (decision, _) = decide(Host::headless(), "bash", command).await;
            assert_eq!(decision, no_ui(), "{command}");
        }
    }

    #[tokio::test]
    async fn only_yes_allows() {
        let (decision, requests) = decide(
            Host::answering(UiResponse::Text("Yes".into())),
            "bash",
            "sudo true",
        )
        .await;
        assert_eq!(decision, Decision::Allow);
        assert!(matches!(&requests[..],
            [UiRequest::Select { title, .. }] if title.contains("sudo true")));

        for (answer, reason) in [
            (UiResponse::Text("No".into()), "Blocked by user"),
            (
                UiResponse::Cancelled,
                "Dangerous command blocked (not confirmed)",
            ),
        ] {
            let (decision, _) = decide(Host::answering(answer), "bash", "sudo true").await;
            assert_eq!(decision, Decision::Deny(reason.into()));
        }
    }

    #[tokio::test]
    async fn powershell_recursive_deletes_are_dangerous_too() {
        for command in [
            "Remove-Item build -Recurse -Force",
            "del build -r",
            "rm -Recurse x",
        ] {
            let (decision, _) = decide(Host::headless(), "powershell", command).await;
            assert_eq!(decision, no_ui(), "{command}");
        }
        for command in ["Remove-Item notes.txt", "Get-ChildItem -Recurse"] {
            let (decision, _) = decide(Host::headless(), "powershell", command).await;
            assert_eq!(decision, Decision::Allow, "{command}");
        }
    }

    #[test]
    fn long_commands_are_cut_on_a_character_boundary() {
        let command = "é".repeat(MAX_SHOWN_CHARS + 3);
        assert!(shown(&command).ends_with("(3 more characters)"));
    }
}
