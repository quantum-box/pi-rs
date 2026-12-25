//! Port of Pi's `qna.ts`: `/qna` puts the questions from the last reply into the
//! editor, ready for answers.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    Extension, ExtensionCommandEffects, ExtensionResult, ExtensionState, LifecycleEvent, Message,
    ToolHost, UiRequest,
};

use crate::Host;
use crate::ask::notify;
use crate::model::Model;

const INSTRUCTIONS: &str = "You are a question extractor. Given text from a conversation, extract any questions that need answering and format them for the user to fill in.

Output format:
- List each question on its own line, prefixed with \"Q: \"
- After each question, add a blank line for the answer prefixed with \"A: \"
- If no questions are found, output \"No questions found in the last message.\"

Example output:
Q: What is your preferred database?
A: 

Q: Should we use TypeScript or JavaScript?
A: 

Keep questions in the order they appeared. Be concise.";

pub struct Qna {
    model: Model,
}

impl Qna {
    pub fn new(host: &Host) -> Self {
        Self {
            model: Model::new(host),
        }
    }
}

#[async_trait]
impl Extension for Qna {
    fn id(&self) -> &str {
        "qna"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn commands(&self) -> &[&str] {
        &["qna"]
    }

    fn command_description(&self, _: &str) -> Option<&str> {
        Some("Put the last reply's questions into the editor")
    }

    fn handles_conversation_command(&self, _: &str) -> bool {
        true
    }

    async fn conversation_command(
        &self,
        _: &str,
        _: &str,
        conversation: &[Message],
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<ExtensionCommandEffects> {
        if !host.has_ui() {
            return Err("qna needs an interactive session".into());
        }
        let reply = conversation.iter().rev().find_map(|message| match message {
            Message::Assistant { content, .. } if !content.trim().is_empty() => Some(content),
            _ => None,
        });
        let Some(reply) = reply else {
            notify(&host, "No assistant messages found", "error").await;
            return Ok(ExtensionCommandEffects::default());
        };
        notify(&host, "Extracting questions...", "info").await;
        let questions = self.model.answer(INSTRUCTIONS, reply).await?;
        // Shown as well, for a host that has no editor to set.
        let message = format!(
            "Questions from the last reply. Edit them in the editor and submit; \
             undo brings back anything they replaced.\n\n{questions}"
        );
        host.ui(UiRequest::SetEditorText { text: questions })
            .await?;
        notify(&host, &message, "info").await;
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
