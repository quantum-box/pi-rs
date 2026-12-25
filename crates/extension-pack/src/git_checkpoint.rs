//! Port of Pi's `git-checkpoint.ts`: keep the code each prompt started from, and
//! offer it back when the conversation is forked from that prompt.
//!
//! A checkpoint is the commit `git stash create` makes from the tracked files,
//! or `HEAD` where nothing had changed. Untracked files are not in it.
//! Checkpoints live as long as the session's worker.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_rs_core::{
    BeforeSessionTransition, Extension, ExtensionResult, ExtensionState, ForkPosition,
    LifecycleEvent, Message, SessionStartReason, ToolHost, UiRequest, UiResponse,
};
use uuid::Uuid;

use crate::git::git;

const RESTORE: &str = "Yes, restore code to that point";

pub struct GitCheckpoint {
    workspace: PathBuf,
    checkpoints: Mutex<Checkpoints>,
}

#[derive(Default)]
struct Checkpoints {
    /// Taken as a run started, until the run's prompt has a record ID.
    running: HashMap<Uuid, String>,
    /// By the record ID of the prompt that started the run.
    prompts: HashMap<u64, String>,
}

impl GitCheckpoint {
    pub fn new(workspace: &Path) -> Self {
        Self {
            workspace: workspace.to_owned(),
            checkpoints: Mutex::default(),
        }
    }

    fn checkpoints(&self) -> std::sync::MutexGuard<'_, Checkpoints> {
        self.checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl Extension for GitCheckpoint {
    fn id(&self) -> &str {
        "git-checkpoint"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_session_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        match event {
            LifecycleEvent::TurnStart {
                run_id,
                turn_index: 0,
                recovered: false,
                ..
            } => {
                // Outside a repository there is nothing to keep.
                if let Ok(commit) = snapshot(&self.workspace).await {
                    self.checkpoints().running.insert(*run_id, commit);
                }
            }
            LifecycleEvent::AgentEnd {
                run_id, messages, ..
            } => {
                let prompt = messages
                    .iter()
                    .find(|entry| matches!(entry.message, Message::User { .. }));
                let mut checkpoints = self.checkpoints();
                if let Some(commit) = checkpoints.running.remove(run_id)
                    && let Some(prompt) = prompt
                {
                    checkpoints.prompts.insert(prompt.record_id, commit);
                }
            }
            // Another session numbers its records from the start again.
            LifecycleEvent::SessionStart {
                reason: SessionStartReason::New | SessionStartReason::Resume,
                ..
            } => *self.checkpoints() = Checkpoints::default(),
            _ => {}
        }
        Ok(())
    }

    fn handles_session_transitions(&self) -> bool {
        true
    }

    async fn before_session_transition_with_host(
        &self,
        event: &BeforeSessionTransition,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<bool> {
        let BeforeSessionTransition::Fork {
            entry_id,
            position: ForkPosition::Before,
        } = event
        else {
            return Ok(false);
        };
        let commit = self.checkpoints().prompts.get(entry_id).cloned();
        let Some(commit) = commit.filter(|_| host.has_ui()) else {
            return Ok(false);
        };
        // The code is already as it was, so there is nothing to offer.
        if git(&self.workspace, &["diff", "--quiet", &commit, "--"])
            .await
            .is_ok()
        {
            return Ok(false);
        }
        let answer = host
            .ui(UiRequest::Select {
                title: "Restore code state?".into(),
                options: vec![RESTORE.into(), "No, keep current code".into()],
                timeout: None,
            })
            .await?;
        if answer != UiResponse::Text(RESTORE.into()) {
            return Ok(false);
        }
        match restore(&self.workspace, &commit).await {
            Ok(saved) => {
                let message = match saved {
                    true => {
                        "Code restored to checkpoint. The code it replaced is in `git stash list`"
                    }
                    false => "Code restored to checkpoint",
                };
                crate::ask::notify(&host, message, "info").await;
                Ok(false)
            }
            // Staying keeps the conversation that matches the code on disk.
            Err(error) => {
                let message = format!("Could not restore the checkpoint: {error}");
                crate::ask::notify(&host, &message, "error").await;
                Ok(true)
            }
        }
    }
}

/// A commit holding the tracked files as they are now.
async fn snapshot(workspace: &Path) -> ExtensionResult<String> {
    let created = git(workspace, &["stash", "create"]).await?;
    let commit = match created.trim() {
        "" => git(workspace, &["rev-parse", "--verify", "HEAD"]).await?,
        _ => created,
    };
    Ok(commit.trim().to_owned())
}

/// Make the tracked files what they were in `commit`. What that replaces is
/// stashed first, and `true` says there was something to stash.
async fn restore(workspace: &Path, commit: &str) -> ExtensionResult<bool> {
    // Git would overwrite an untracked file that the checkpoint also holds.
    let kept = git(
        workspace,
        &["ls-tree", "-r", "-z", "--name-only", "--full-tree", commit],
    )
    .await?;
    let kept: std::collections::HashSet<&str> =
        kept.split('\0').filter(|path| !path.is_empty()).collect();
    let untracked = git(
        workspace,
        &["ls-files", "--others", "--full-name", "-z", "--", ":/"],
    )
    .await?;
    if let Some(path) = untracked.split('\0').find(|path| kept.contains(path)) {
        return Err(format!("{path} is untracked now and would be overwritten"));
    }
    let current = git(workspace, &["stash", "create"]).await?;
    let current = current.trim();
    if !current.is_empty() {
        git(
            workspace,
            &[
                "stash",
                "store",
                "-m",
                "before git-checkpoint restore",
                current,
            ],
        )
        .await?;
    }
    let source = format!("--source={commit}");
    git(workspace, &["restore", &source, "--worktree", "--", ":/"]).await?;
    Ok(!current.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::tests::repository;
    use crate::testing::Host;
    use pi_rs_core::{LifecycleMessage, RunState};

    async fn run(extension: &GitCheckpoint, prompt: u64) {
        let run_id = Uuid::new_v4();
        let start = LifecycleEvent::TurnStart {
            run_id,
            turn_index: 0,
            timestamp: 0,
            recovered: false,
        };
        extension.lifecycle(&start, None).await.unwrap();
        let message = serde_json::from_value(serde_json::json!({"role":"user","content":"go"}));
        let end = LifecycleEvent::AgentEnd {
            session_id: Uuid::new_v4(),
            run_id,
            state: RunState::Completed,
            messages: vec![LifecycleMessage {
                record_id: prompt,
                message: message.unwrap(),
            }],
        };
        extension.lifecycle(&end, None).await.unwrap();
    }

    async fn fork(extension: &GitCheckpoint, entry_id: u64, host: Arc<Host>) -> bool {
        let event = BeforeSessionTransition::Fork {
            entry_id,
            position: ForkPosition::Before,
        };
        extension
            .before_session_transition_with_host(&event, None, host)
            .await
            .unwrap()
    }

    fn restoring() -> Arc<Host> {
        Arc::new(Host::answering(UiResponse::Text(RESTORE.into())))
    }

    #[tokio::test]
    async fn a_fork_from_a_prompt_offers_the_code_it_started_from() {
        let repository = repository().await;
        let path = repository.path();
        let file = path.join("tracked.txt");
        let extension = GitCheckpoint::new(path);
        std::fs::write(&file, "before the prompt\n").unwrap();
        run(&extension, 4).await;
        // The run edits the same file and commits it.
        std::fs::write(&file, "after\n").unwrap();
        git(path, &["commit", "--quiet", "-am", "second"])
            .await
            .unwrap();
        std::fs::write(&file, "later edit\n").unwrap();

        let keep = Arc::new(Host::answering(UiResponse::Cancelled));
        assert!(!fork(&extension, 4, keep.clone()).await);
        assert_eq!(keep.requests().len(), 1);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "later edit\n");

        assert!(!fork(&extension, 4, restoring()).await);
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            "before the prompt\n"
        );
        let stashed = git(path, &["show", "stash@{0}:tracked.txt"]).await;
        assert_eq!(stashed.unwrap(), "later edit\n");
    }

    #[tokio::test]
    async fn a_clean_start_is_the_commit_the_prompt_saw() {
        let repository = repository().await;
        let path = repository.path();
        let extension = GitCheckpoint::new(path);
        run(&extension, 2).await;
        let host = restoring();
        assert!(!fork(&extension, 2, host.clone()).await);
        assert!(host.requests().is_empty(), "nothing has changed yet");
        std::fs::write(path.join("tracked.txt"), "changed\n").unwrap();
        assert!(!fork(&extension, 2, host).await);
        assert_eq!(
            std::fs::read_to_string(path.join("tracked.txt")).unwrap(),
            "one\n"
        );
    }

    #[tokio::test]
    async fn an_untracked_file_in_the_way_stops_the_fork() {
        let repository = repository().await;
        let path = repository.path();
        let extension = GitCheckpoint::new(path);
        run(&extension, 2).await;
        git(path, &["rm", "--quiet", "tracked.txt"]).await.unwrap();
        std::fs::write(path.join("tracked.txt"), "mine\n").unwrap();
        let host = restoring();
        assert!(fork(&extension, 2, host.clone()).await);
        assert_eq!(
            std::fs::read_to_string(path.join("tracked.txt")).unwrap(),
            "mine\n"
        );
        assert!(matches!(
            host.requests().last(),
            Some(UiRequest::Notify { message, .. }) if message.contains("untracked")
        ));
    }

    #[tokio::test]
    async fn a_new_session_drops_the_checkpoints() {
        let repository = repository().await;
        let extension = GitCheckpoint::new(repository.path());
        run(&extension, 6).await;
        std::fs::write(repository.path().join("tracked.txt"), "changed\n").unwrap();
        let reset = LifecycleEvent::SessionStart {
            reason: SessionStartReason::New,
            previous_session_file: None,
        };
        extension.lifecycle(&reset, None).await.unwrap();
        let host = restoring();
        assert!(!fork(&extension, 6, host.clone()).await);
        assert!(host.requests().is_empty());
    }
}
