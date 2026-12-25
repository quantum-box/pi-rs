//! Port of Pi's `protected-paths.ts`: block writes to sensitive paths.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    Decision, Extension, ExtensionResult, ExtensionState, ToolContext, ToolHost, UiRequest,
};
use serde_json::Value;

const PROTECTED: &[&str] = &[".env", ".git/", "node_modules/"];

/// Blocks `write` and `edit` only, as upstream does. A shell command can still
/// change these paths.
pub struct ProtectedPaths;

/// The requested path, when `tool` would change a protected one.
fn protected<'a>(tool: &str, args: &'a Value) -> Option<&'a str> {
    let path = matches!(tool, "write" | "edit")
        .then(|| args["path"].as_str())
        .flatten()?;
    // Windows paths name the same directories with backslashes.
    let normal = path.replace('\\', "/");
    PROTECTED
        .iter()
        .any(|part| normal.contains(part))
        .then_some(path)
}

fn deny(path: &str) -> Decision {
    Decision::Deny(format!("Path \"{path}\" is protected"))
}

#[async_trait]
impl Extension for ProtectedPaths {
    fn id(&self) -> &str {
        "protected-paths"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    async fn before_tool(
        &self,
        name: &str,
        args: &Value,
        _: &ToolContext,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        Ok(protected(name, args).map_or(Decision::Allow, deny))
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
        let Some(path) = protected(name, args) else {
            return Ok(Decision::Allow);
        };
        if host.has_ui() {
            // The block stands even if the notice cannot be shown.
            let _ = host
                .ui(UiRequest::Notify {
                    message: format!("Blocked write to protected path: {path}"),
                    level: Some("warning".into()),
                })
                .await;
        }
        Ok(deny(path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Host, context};
    use pi_rs_core::UiResponse;
    use serde_json::json;

    #[test]
    fn only_writes_to_protected_paths_match() {
        for path in [
            ".env",
            "app/.env.local",
            ".git/config",
            "a\\node_modules\\x.js",
        ] {
            for tool in ["write", "edit"] {
                assert!(
                    protected(tool, &json!({ "path": path })).is_some(),
                    "{path}"
                );
            }
        }
        for (tool, path) in [
            ("read", ".env"),
            ("write", "src/env.rs"),
            ("edit", ".gitignore"),
        ] {
            assert!(
                protected(tool, &json!({ "path": path })).is_none(),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn a_block_is_announced_and_denied() {
        let host = Arc::new(Host::answering(UiResponse::Cancelled));
        let decision = ProtectedPaths
            .before_tool_with_host(
                "write",
                &json!({ "path": ".env" }),
                &context(),
                None,
                host.clone(),
            )
            .await
            .unwrap();
        assert_eq!(decision, deny(".env"));
        assert!(matches!(&host.requests()[..], [UiRequest::Notify { .. }]));
    }
}
