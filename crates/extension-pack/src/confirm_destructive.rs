//! Port of Pi's `confirm-destructive.ts`: ask before the session is replaced.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    BeforeSessionTransition, Extension, ExtensionResult, ExtensionState, SessionSwitchReason,
    ToolHost, UiRequest, UiResponse,
};

pub struct ConfirmDestructive;

const FORK: &str = "Yes, create fork";

#[async_trait]
impl Extension for ConfirmDestructive {
    fn id(&self) -> &str {
        "confirm-destructive"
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
        if !host.has_ui() {
            return Ok(false);
        }
        let (confirmed, cancelled) = match event {
            BeforeSessionTransition::Switch { reason, .. } => {
                let (title, message, cancelled) = match reason {
                    SessionSwitchReason::New => (
                        "Start a new session?",
                        "The conversation starts over. This session stays saved.",
                        "Clear cancelled",
                    ),
                    SessionSwitchReason::Resume => (
                        "Switch session?",
                        "You are leaving the current session. Switch anyway?",
                        "Switch cancelled",
                    ),
                };
                let answer = host
                    .ui(UiRequest::Confirm {
                        title: title.into(),
                        message: message.into(),
                        timeout: None,
                    })
                    .await?;
                (answer == UiResponse::Confirmed(true), cancelled)
            }
            BeforeSessionTransition::Fork { entry_id, .. } => {
                let answer = host
                    .ui(UiRequest::Select {
                        title: format!("Fork from entry {entry_id}?"),
                        options: vec![FORK.into(), "No, stay in current session".into()],
                        timeout: None,
                    })
                    .await?;
                (answer == UiResponse::Text(FORK.into()), "Fork cancelled")
            }
        };
        if !confirmed {
            crate::ask::notify(&host, cancelled, "info").await;
        }
        Ok(!confirmed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Host;
    use pi_rs_core::ForkPosition;

    fn new_session() -> BeforeSessionTransition {
        BeforeSessionTransition::Switch {
            reason: SessionSwitchReason::New,
            target_session_file: None,
        }
    }

    async fn cancelled(event: BeforeSessionTransition, host: Arc<Host>) -> bool {
        ConfirmDestructive
            .before_session_transition_with_host(&event, None, host)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn only_a_yes_lets_the_session_change() {
        let yes = Arc::new(Host::answering(UiResponse::Confirmed(true)));
        assert!(!cancelled(new_session(), yes).await);
        let no = Arc::new(Host::answering(UiResponse::Confirmed(false)));
        assert!(cancelled(new_session(), no.clone()).await);
        assert!(matches!(
            no.requests().last(),
            Some(UiRequest::Notify { message, .. }) if message == "Clear cancelled"
        ));
        let dismissed = Arc::new(Host::answering(UiResponse::Cancelled));
        assert!(cancelled(new_session(), dismissed).await);
    }

    #[tokio::test]
    async fn a_fork_asks_with_the_entry_it_starts_from() {
        let fork = BeforeSessionTransition::Fork {
            entry_id: 7,
            position: ForkPosition::Before,
        };
        let host = Arc::new(Host::answering(UiResponse::Text(FORK.into())));
        assert!(!cancelled(fork, host.clone()).await);
        assert!(matches!(
            &host.requests()[0],
            UiRequest::Select { title, .. } if title == "Fork from entry 7?"
        ));
    }

    #[tokio::test]
    async fn nothing_is_asked_without_a_ui() {
        let host = Arc::new(Host::headless());
        assert!(!cancelled(new_session(), host.clone()).await);
        assert!(host.requests().is_empty());
    }
}
