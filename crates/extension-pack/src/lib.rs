//! Rust ports of the example extensions in upstream Pi
//! (`packages/coding-agent/examples/extensions`).
//!
//! None of them is on by default. A host selects one by the same name as the
//! upstream file, for example `pi --extension permission-gate`.
mod agy;
mod agy_provider;
mod ask;
mod claude_rules;
mod confirm_destructive;
#[cfg(all(test, unix))]
mod conversation_tests;
mod dirty_repo_guard;
mod git;
mod git_checkpoint;
mod handoff;
mod inline_bash;
mod model;
mod notify;
mod permission_gate;
mod protected_paths;
mod qna;
mod question;
mod questionnaire;
mod subagent;
mod summarize;

#[cfg(test)]
mod testing;

use std::path::PathBuf;
use std::sync::Arc;

use pi_rs_core::Extension;

pub use agy::Agy;
pub use claude_rules::ClaudeRules;
pub use confirm_destructive::ConfirmDestructive;
pub use dirty_repo_guard::DirtyRepoGuard;
pub use git_checkpoint::GitCheckpoint;
pub use handoff::Handoff;
pub use inline_bash::InlineBash;
pub use notify::Notify;
pub use permission_gate::PermissionGate;
pub use protected_paths::ProtectedPaths;
pub use qna::Qna;
pub use question::Question;
pub use questionnaire::Questionnaire;
pub use subagent::Subagent;
pub use summarize::Summarize;

/// What the host tells an extension about the session it joins.
#[derive(Clone, Debug, Default)]
pub struct Host {
    /// The `pi` executable, for extensions that start child agents.
    pub program: PathBuf,
    pub workspace: PathBuf,
    /// Pi's per-user configuration directory.
    pub agent_dir: PathBuf,
    pub provider: String,
    pub model: String,
    /// Set only when the user chose an endpoint for `provider`.
    pub endpoint: Option<String>,
    pub trusted: bool,
    /// The session's `--tools` selection, for agents that name no tools.
    pub tools: Option<String>,
    /// Further options a child agent inherits from this session.
    pub arguments: Vec<String>,
}

type Constructor = fn(&Host) -> Arc<dyn Extension>;

const EXTENSIONS: &[(&str, Constructor)] = &[
    ("agy", |host| Arc::new(Agy::new(host))),
    ("claude-rules", |host| {
        Arc::new(ClaudeRules::new(&host.workspace))
    }),
    ("confirm-destructive", |_| Arc::new(ConfirmDestructive)),
    ("dirty-repo-guard", |host| {
        Arc::new(DirtyRepoGuard::new(&host.workspace))
    }),
    ("git-checkpoint", |host| {
        Arc::new(GitCheckpoint::new(&host.workspace))
    }),
    ("handoff", |host| Arc::new(Handoff::new(host))),
    ("inline-bash", |host| {
        Arc::new(InlineBash::new(&host.workspace))
    }),
    ("notify", |_| Arc::new(Notify)),
    ("permission-gate", |_| Arc::new(PermissionGate::default())),
    ("protected-paths", |_| Arc::new(ProtectedPaths)),
    ("qna", |host| Arc::new(Qna::new(host))),
    ("question", |_| Arc::new(Question)),
    ("questionnaire", |_| Arc::new(Questionnaire)),
    ("subagent", |host| Arc::new(Subagent::new(host))),
    ("summarize", |host| Arc::new(Summarize::new(host))),
];

/// Whether `id` names an extension that vets tool calls. A host runs these
/// after every extension that can still rewrite the arguments.
pub fn is_gate(id: &str) -> bool {
    matches!(id, "permission-gate" | "protected-paths")
}

/// Whether `name` selects an extension that hears about session changes. A
/// host has to run it before the first prompt too.
pub fn watches_sessions(name: &str) -> bool {
    matches!(
        name,
        "confirm-destructive" | "dirty-repo-guard" | "git-checkpoint"
    )
}

/// Whether `name` selects an extension of this pack.
pub fn contains(name: &str) -> bool {
    EXTENSIONS.iter().any(|(candidate, _)| *candidate == name)
}

/// Build the extension selected by `name` for the session `host` describes.
pub fn load(name: &str, host: &Host) -> Option<Arc<dyn Extension>> {
    EXTENSIONS
        .iter()
        .find(|(candidate, _)| *candidate == name)
        .map(|(_, constructor)| constructor(host))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_name_loads_the_extension_with_that_id() {
        for (name, _) in EXTENSIONS {
            assert_eq!(load(name, &Host::default()).unwrap().id(), *name);
        }
        assert!(!contains("notes"));
        assert!(load("unknown", &Host::default()).is_none());
    }
}
