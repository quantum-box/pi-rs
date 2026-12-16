use serde::{Deserialize, Serialize};

use crate::{
    ContentBlock, ContextContent, Error, ImageContent, InputEvent, InputKind, InputSource, Result,
    Session,
};

/// User input submitted by an extension. Content is interpreted literally.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionUserMessage {
    pub content: ContextContent,
    /// Required when submitting during an active run. Ignored for an idle command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deliver_as: Option<UserMessageDelivery>,
}

/// Delivery of extension user input during an active run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UserMessageDelivery {
    Steer,
    FollowUp,
}

impl From<UserMessageDelivery> for InputKind {
    fn from(value: UserMessageDelivery) -> Self {
        match value {
            UserMessageDelivery::Steer => Self::Steer,
            UserMessageDelivery::FollowUp => Self::FollowUp,
        }
    }
}

impl ExtensionUserMessage {
    /// Normalize text and image blocks into the input event observed by extensions.
    pub fn into_input(self, active: bool) -> Result<InputEvent> {
        let streaming_behavior = if active {
            Some(
                self.deliver_as
                    .ok_or_else(|| {
                        Error::Config(
                            "active extension user input requires steer or followUp delivery"
                                .into(),
                        )
                    })?
                    .into(),
            )
        } else {
            None
        };
        let mut images = Vec::new();
        let text = match self.content {
            ContextContent::Text(text) => text,
            ContextContent::Blocks(blocks) => {
                let mut text = Vec::new();
                for block in blocks {
                    match block {
                        ContentBlock::Text { text: value, .. } => text.push(value),
                        ContentBlock::Image { data, mime_type } => {
                            images.push(ImageContent { data, mime_type })
                        }
                        _ => {
                            return Err(Error::Config(
                                "extension user input only accepts text and images".into(),
                            ));
                        }
                    }
                }
                text.join("\n")
            }
        };
        Session::user_input_event(text.clone(), images.clone(), None)?;
        Ok(InputEvent {
            text,
            images,
            source: InputSource::Extension,
            streaming_behavior,
        })
    }
}

/// The work requested by a successfully dispatched extension command.
#[derive(Debug)]
pub enum ExtensionCommandSubmission {
    Handled,
    TriggerCustomMessage,
    UserMessage(InputEvent),
}

pub(crate) struct UserMessageRequest {
    pub(crate) input: InputEvent,
    pub(crate) cancellation: crate::CancellationToken,
    pub(crate) reply: tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
}

impl UserMessageRequest {
    pub(crate) async fn submit(
        sender: &tokio::sync::mpsc::Sender<Self>,
        message: ExtensionUserMessage,
        cancellation: &crate::CancellationToken,
    ) -> crate::ExtensionResult<()> {
        let input = message
            .into_input(true)
            .map_err(|error| error.to_string())?;
        let (reply, response) = tokio::sync::oneshot::channel();
        let request = Self {
            input,
            cancellation: cancellation.clone(),
            reply,
        };
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err("user message delivery cancelled".into()),
            sent = sender.send(request) => sent.map_err(|_| "user message callback has finished".to_owned())?,
        }
        tokio::select! {
            biased;
            result = response => result.map_err(|_| "user message acknowledgement was lost".to_owned())?,
            _ = cancellation.cancelled() => Err("user message delivery cancelled".into()),
        }
    }
}

impl UserMessageRequest {
    pub(crate) async fn prepare(
        mut self,
        registry: crate::Registry,
        states: crate::ExtensionStates,
        timeout: std::time::Duration,
        host: std::sync::Arc<dyn crate::ToolHost>,
    ) -> Option<PreparedUserMessage> {
        let kind = self
            .input
            .streaming_behavior
            .expect("active extension input has a delivery kind");
        let timeout = timeout.min(std::time::Duration::from_secs(10));
        let prepared = tokio::select! {
            biased;
            _ = self.reply.closed() => return None,
            _ = self.cancellation.cancelled() => return None,
            result = crate::runtime::time::timeout(timeout, registry.prepare_input_with_host_scoped(self.input, &states, host, &self.cancellation)) => result,
        };
        match prepared {
            Ok(Ok(Some(input))) => {
                let message = crate::QueuedMessage {
                    input: crate::QueuedInput {
                        id: uuid::Uuid::new_v4(),
                        kind,
                        content: input.text,
                    },
                    images: input.images,
                };
                if let Err(error) = message.validate() {
                    let _ = self.reply.send(Err(error.to_string()));
                    return None;
                }
                Some(PreparedUserMessage {
                    message,
                    cancellation: self.cancellation,
                    reply: self.reply,
                })
            }
            result => {
                let result = match result {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(error)) => Err(error.to_string()),
                    Err(_) => Err("extension user input preparation timed out".into()),
                };
                let _ = self.reply.send(result);
                None
            }
        }
    }
}

pub(crate) struct PreparedUserMessage {
    message: crate::QueuedMessage,
    cancellation: crate::CancellationToken,
    reply: tokio::sync::oneshot::Sender<crate::ExtensionResult<()>>,
}

impl PreparedUserMessage {
    pub(crate) fn commit(self, session: &mut Session, observer: &mut crate::Observer<'_>) {
        if !self.reply.is_closed() && !self.cancellation.is_cancelled() {
            // Keep the original attachments queued until the host prepares them for delivery.
            let prepare_images = session.supports_record_metadata();
            let result =
                crate::agent::queue_message(session, self.message, prepare_images, observer)
                    .map_err(|error| error.to_string());
            let _ = self.reply.send(result);
        }
    }
}
