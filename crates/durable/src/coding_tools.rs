//! Opt-in host adapters for the workbench's local coding tools.
//!
//! These registrations use the workbench implementations directly. They do not
//! provide a sandbox, exactly-once effects, or filesystem isolation. In
//! particular, shell commands can access resources outside the workspace.

use std::{path::Path, sync::Arc};

use pi_rs_coding_agent::coding::{BashOperations, CodingTools};
use pi_rs_core::Extension;

use crate::{recovery::ReplayPolicy, runtime::RegisteredTool};

/// The tools registered when the host does not select its own.
pub const DEFAULT_TOOLS: [&str; 4] = ["read", "write", "edit", "bash"];

/// Every tool [`local_selected`] can register.
pub const TOOLS: [&str; 7] = ["read", "write", "edit", "bash", "grep", "find", "ls"];

/// Register read, write, edit and bash using the local Pi workbench profile.
///
/// The workspace sets the working directory, not an access boundary. `read`,
/// `grep`, `find` and `ls` are safe to replay: a call cut off by a restart runs
/// again, possibly seeing files that changed meanwhile. `write`, `edit` and
/// `bash` can have external effects and are never run again. Hosts must persist
/// the intent and result through the durable runtime.
///
/// On Windows, the local profile also exposes bash; its availability depends
/// on the configured system shell. PowerShell is intentionally not registered.
pub fn local(workspace: &Path) -> pi_rs_core::Result<Vec<RegisteredTool>> {
    local_selected(workspace, &DEFAULT_TOOLS)
}

/// Like [`local`], registering the named tools from [`TOOLS`]. `grep`, `find`
/// and `ls` are opt-in, as in upstream pi.
pub fn local_selected(
    workspace: &Path,
    names: &[impl AsRef<str>],
) -> pi_rs_core::Result<Vec<RegisteredTool>> {
    local_selected_with_bash(workspace, names, None)
}

/// Like [`local_selected`], running `bash` through `bash` instead of the local
/// shell. The host must save which executor a conversation uses and refuse to
/// resume it with another one.
pub fn local_selected_with_bash(
    workspace: &Path,
    names: &[impl AsRef<str>],
    bash: Option<Arc<dyn BashOperations>>,
) -> pi_rs_core::Result<Vec<RegisteredTool>> {
    let mut coding = CodingTools::local(workspace)?;
    if let Some(bash) = bash {
        coding = coding.with_bash_operations(bash)?;
    }
    Ok(coding
        .tools()
        .into_iter()
        .filter(|tool| {
            let name = tool.spec().name;
            TOOLS.contains(&name.as_str()) && names.iter().any(|n| n.as_ref() == name)
        })
        .map(|tool| RegisteredTool {
            replay: replay_policy(&tool.spec().name),
            tool,
        })
        .collect())
}

fn replay_policy(name: &str) -> ReplayPolicy {
    match name {
        "read" | "grep" | "find" | "ls" => ReplayPolicy::Safe,
        _ => ReplayPolicy::Unsafe,
    }
}
