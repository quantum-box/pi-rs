//! Port of Pi's `summarize.ts`: `/summarize` shows a summary of the
//! conversation without adding it to the conversation.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{
    Extension, ExtensionCommandEffects, ExtensionResult, ExtensionState, LifecycleEvent, Message,
    ToolHost,
};

use crate::Host;
use crate::ask::notify;
use crate::model::{Model, transcript};

const INSTRUCTIONS: &str = "Summarize this conversation so I can resume it later.
Include goals, key decisions, progress, open questions, and next steps.
Keep it concise and structured with headings.";

pub struct Summarize {
    model: Model,
}

impl Summarize {
    pub fn new(host: &Host) -> Self {
        Self {
            model: Model::new(host),
        }
    }
}

#[async_trait]
impl Extension for Summarize {
    fn id(&self) -> &str {
        "summarize"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn commands(&self) -> &[&str] {
        &["summarize"]
    }

    fn command_description(&self, _: &str) -> Option<&str> {
        Some("Summarize the current conversation")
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
            return Err("summarize needs an interactive session".into());
        }
        let conversation = transcript(conversation);
        if conversation.is_empty() {
            notify(&host, "No conversation text found", "warning").await;
            return Ok(ExtensionCommandEffects::default());
        }
        notify(&host, "Preparing summary...", "info").await;
        let summary = self.model.answer(INSTRUCTIONS, &conversation).await?;
        notify(&host, &format!("Conversation summary\n\n{summary}"), "info").await;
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
