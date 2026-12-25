//! Port of Pi's `git-checkpoint.ts`: keep the code each prompt started from, and
//! offer it back when the conversation is forked from that prompt.
//!
//! A checkpoint is `git stash create`: it records changes to tracked files
//! without touching the working tree. Untracked files are not in it, and a clean
//! tree has nothing to record.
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
                let Ok(created) = git(&self.workspace, &["stash", "create"]).await else {
                    return Ok(());
                };
                let commit = created.trim();
                if !commit.is_empty() {
                    self.checkpoints()
                        .running
                        .insert(*run_id, commit.to_owned());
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
            // Another session numbers its records from the start again. A fork
            // keeps the numbers of the history it copied.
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
        let answer = host
            .ui(UiRequest::Select {
                title: "Restore code state?".into(),
                options: vec![RESTORE.into(), "No, keep current code".into()],
                timeout: None,
            })
            .await?;
        if answer == UiResponse::Text(RESTORE.into()) {
            match git(&self.workspace, &["stash", "apply", &commit]).await {
                Ok(_) => crate::ask::notify(&host, "Code restored to checkpoint", "info").await,
                Err(error) => {
                    let message = format!("Could not restore the checkpoint: {error}");
                    crate::ask::notify(&host, &message, "error").await;
                }
            }
        }
        Ok(false)
    }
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

    #[tokio::test]
    async fn a_fork_from_a_prompt_offers_the_code_it_started_from() {
        let repository = repository().await;
        let file = repository.path().join("tracked.txt");
        let extension = GitCheckpoint::new(repository.path());
        std::fs::write(&file, "before the prompt\n").unwrap();
        run(&extension, 4).await;
        std::fs::write(&file, "one\n").unwrap();

        let keep = Arc::new(Host::answering(UiResponse::Cancelled));
        assert!(!fork(&extension, 4, keep.clone()).await);
        assert_eq!(keep.requests().len(), 1);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "one\n");

        let restore = Arc::new(Host::answering(UiResponse::Text(RESTORE.into())));
        assert!(!fork(&extension, 4, restore).await);
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            "before the prompt\n"
        );
    }

    #[tokio::test]
    async fn nothing_is_offered_for_a_clean_start_or_a_new_session() {
        let repository = repository().await;
        let extension = GitCheckpoint::new(repository.path());
        run(&extension, 2).await;
        let host = Arc::new(Host::answering(UiResponse::Cancelled));
        assert!(!fork(&extension, 2, host.clone()).await);
        std::fs::write(repository.path().join("tracked.txt"), "changed\n").unwrap();
        run(&extension, 6).await;
        let reset = LifecycleEvent::SessionStart {
            reason: SessionStartReason::New,
            previous_session_file: None,
        };
        extension.lifecycle(&reset, None).await.unwrap();
        assert!(!fork(&extension, 6, host.clone()).await);
        assert!(host.requests().is_empty());
    }
}
