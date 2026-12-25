//! Port of Pi's `dirty-repo-guard.ts`: ask before leaving uncommitted changes.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    BeforeSessionTransition, Extension, ExtensionResult, ExtensionState, SessionSwitchReason,
    ToolHost, UiRequest, UiResponse,
};

use crate::git::git;

const PROCEED: &str = "Yes, proceed anyway";

pub struct DirtyRepoGuard {
    workspace: PathBuf,
}

impl DirtyRepoGuard {
    pub fn new(workspace: &Path) -> Self {
        Self {
            workspace: workspace.to_owned(),
        }
    }
}

#[async_trait]
impl Extension for DirtyRepoGuard {
    fn id(&self) -> &str {
        "dirty-repo-guard"
    }

    fn source_is_builtin(&self) -> bool {
        true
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
        // Not a repository, or no git: there is nothing to guard.
        let Ok(status) = git(&self.workspace, &["status", "--porcelain"]).await else {
            return Ok(false);
        };
        let changed = status.lines().filter(|line| !line.is_empty()).count();
        if changed == 0 {
            return Ok(false);
        }
        if !host.has_ui() {
            return Ok(true);
        }
        let action = match event {
            BeforeSessionTransition::Switch {
                reason: SessionSwitchReason::New,
                ..
            } => "new session",
            BeforeSessionTransition::Switch { .. } => "switch session",
            BeforeSessionTransition::Fork { .. } => "fork",
        };
        let answer = host
            .ui(UiRequest::Select {
                title: format!("You have {changed} uncommitted file(s). {action} anyway?"),
                options: vec![PROCEED.into(), "No, let me commit first".into()],
                timeout: None,
            })
            .await?;
        if answer == UiResponse::Text(PROCEED.into()) {
            return Ok(false);
        }
        crate::ask::notify(&host, "Commit your changes first", "warning").await;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::tests::repository;
    use crate::testing::Host;

    async fn cancelled(workspace: &Path, host: Arc<Host>) -> bool {
        let event = BeforeSessionTransition::Switch {
            reason: SessionSwitchReason::New,
            target_session_file: None,
        };
        DirtyRepoGuard::new(workspace)
            .before_session_transition_with_host(&event, None, host)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_clean_tree_or_no_repository_passes_without_asking() {
        let repository = repository().await;
        let plain = tempfile::tempdir().unwrap();
        for workspace in [repository.path(), plain.path()] {
            let host = Arc::new(Host::headless());
            assert!(!cancelled(workspace, host.clone()).await);
            assert!(host.requests().is_empty());
        }
    }

    #[tokio::test]
    async fn changes_hold_the_session_until_the_person_proceeds() {
        let repository = repository().await;
        std::fs::write(repository.path().join("tracked.txt"), "two\n").unwrap();
        std::fs::write(repository.path().join("new.txt"), "new\n").unwrap();
        assert!(cancelled(repository.path(), Arc::new(Host::headless())).await);
        let host = Arc::new(Host::answering(UiResponse::Cancelled));
        assert!(cancelled(repository.path(), host.clone()).await);
        assert!(matches!(
            &host.requests()[0],
            UiRequest::Select { title, .. }
                if title == "You have 2 uncommitted file(s). new session anyway?"
        ));
        let host = Arc::new(Host::answering(UiResponse::Text(PROCEED.into())));
        assert!(!cancelled(repository.path(), host).await);
    }
}
