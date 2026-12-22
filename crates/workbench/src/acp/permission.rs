//! Pre-tool permission gate for the RPC child that backs an ACP session.
//!
//! Loaded only with the hidden `--acp-permissions` flag. The hook asks through
//! the extension UI channel; the ACP adapter recognizes the title and turns
//! the dialog into `session/request_permission`.
use std::sync::{Arc, OnceLock};

use pi_rs::{
    Decision, Extension, ExtensionResult, ExtensionState, ExtensionUi, ToolContext, UiRequest,
    UiResponse,
};
use serde_json::{Value, json};

pub(crate) const DIALOG_TITLE: &str = "pi-rs:acp-permission";

/// Tools that only read local state run without asking.
const READ_ONLY_TOOLS: &[&str] = &["read", "read_text", "grep", "find", "ls"];

/// Keep the dialog below the extension UI request limit.
const MAX_ARGUMENT_BYTES: usize = 256 * 1024;

/// The worker's UI channel. Pre-tool hosts carry no UI, and a worker process
/// serves a single broker.
static UI: OnceLock<Arc<dyn ExtensionUi>> = OnceLock::new();

pub(crate) fn connect(ui: Arc<dyn ExtensionUi>) {
    let _ = UI.set(ui);
}

pub(crate) struct Permissions;

#[async_trait::async_trait]
impl Extension for Permissions {
    fn id(&self) -> &str {
        "acp-permissions"
    }

    async fn before_tool(
        &self,
        name: &str,
        args: &Value,
        context: &ToolContext,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        if READ_ONLY_TOOLS.contains(&name) {
            return Ok(Decision::Allow);
        }
        // Without a UI there is no one to ask.
        let Some(ui) = UI.get() else {
            return Ok(Decision::Deny("Tool permission could not be requested.".into()));
        };
        let arguments = if args.to_string().len() > MAX_ARGUMENT_BYTES {
            json!({"truncated": "arguments are too large to display"})
        } else {
            args.clone()
        };
        let request = UiRequest::Confirm {
            title: DIALOG_TITLE.into(),
            message: json!({
                "operationId": context.operation_id,
                "toolName": name,
                "args": arguments,
            })
            .to_string(),
            timeout: None,
        };
        Ok(
            match ui.request(request, context.cancellation.clone()).await? {
                UiResponse::Confirmed(true) => Decision::Allow,
                _ => Decision::Deny("The user did not allow this tool call.".into()),
            },
        )
    }
}
