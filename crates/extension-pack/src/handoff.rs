//! Port of Pi's `handoff.ts`: `/handoff <goal>` writes a prompt that carries
//! this conversation into a new session, for the person to edit and send there.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    Extension, ExtensionCommandEffects, ExtensionResult, ExtensionState, LifecycleEvent, Message,
    ToolHost, UiRequest, UiResponse,
};

use crate::Host;
use crate::ask::notify;
use crate::model::{Model, transcript};

const INSTRUCTIONS: &str = "You are a context transfer assistant. Given a conversation history and the user's goal for a new thread, generate a focused prompt that:

1. Summarizes relevant context from the conversation (decisions made, approaches taken, key findings)
2. Lists any relevant files that were discussed or modified
3. Clearly states the next task based on the user's goal
4. Is self-contained - the new thread should be able to proceed without the old conversation

Format your response as a prompt the user can send to start the new thread. Be concise but include all necessary context. Do not include any preamble like \"Here's the prompt\" - just output the prompt itself.

Example output format:
## Context
We've been working on X. Key decisions:
- Decision 1
- Decision 2

Files involved:
- path/to/file1
- path/to/file2

## Task
[Clear description of what to do next based on user's goal]";

pub struct Handoff {
    model: Model,
}

impl Handoff {
    pub fn new(host: &Host) -> Self {
        Self {
            model: Model::new(host),
        }
    }

    async fn run(
        &self,
        goal: &str,
        conversation: &str,
        host: &Arc<dyn ToolHost>,
    ) -> ExtensionResult<()> {
        notify(host, "Generating handoff prompt...", "info").await;
        let material = format!(
            "## Conversation History\n\n{conversation}\n\n## User's Goal for New Thread\n\n{goal}"
        );
        let prompt = self.model.answer(INSTRUCTIONS, &material).await?;
        let edited = host
            .ui(UiRequest::Editor {
                title: "Edit handoff prompt".into(),
                initial_value: Some(prompt.clone()),
                timeout: None,
            })
            .await?;
        let UiResponse::Text(draft) = edited else {
            // Some hosts cannot show an editor. The prompt was paid for, so
            // it is still shown.
            notify(
                host,
                &format!("Cancelled. The prompt was:\n\n{prompt}"),
                "info",
            )
            .await;
            return Ok(());
        };
        let started = host
            .ui(UiRequest::NewSession {
                draft: draft.clone(),
            })
            .await?;
        if started != UiResponse::Confirmed(true) {
            // This host cannot start a session for us.
            host.ui(UiRequest::SetEditorText { text: draft }).await?;
            notify(host, "Start a new session, then send the prompt", "info").await;
        }
        Ok(())
    }
}

#[async_trait]
impl Extension for Handoff {
    fn id(&self) -> &str {
        "handoff"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn commands(&self) -> &[&str] {
        &["handoff"]
    }

    fn command_description(&self, _: &str) -> Option<&str> {
        Some("Carry this conversation into a new session")
    }

    fn handles_conversation_command(&self, _: &str) -> bool {
        true
    }

    async fn conversation_command(
        &self,
        _: &str,
        arguments: &str,
        conversation: &[Message],
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<ExtensionCommandEffects> {
        if !host.has_ui() {
            return Err("handoff needs an interactive session".into());
        }
        let goal = arguments.trim();
        let conversation = transcript(conversation);
        if goal.is_empty() {
            notify(&host, "Usage: /handoff <goal for new thread>", "error").await;
        } else if conversation.is_empty() {
            notify(&host, "No conversation to hand off", "error").await;
        } else {
            self.run(goal, &conversation, &host).await?;
        }
        Ok(ExtensionCommandEffects::default())
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_model_selection(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        self.model.follow(event);
        Ok(())
    }
}
