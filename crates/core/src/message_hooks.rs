use std::{future::Future, panic::AssertUnwindSafe, sync::Arc, time::Duration};

use futures_util::FutureExt;
use serde::{Deserialize, Serialize};

use crate::runtime::time::{Instant, timeout};
use crate::{
    ContentBlock, ContextContent, CustomMessage, Event, Extension, ExtensionResult, ExtensionState,
    ExtensionStates, Message, Notification, Observer, Outcome, Registry, Session, ToolCall,
    ToolCallDelta,
};

/// Native assistant streaming updates before the corresponding public notification.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AssistantMessageUpdate {
    TextStart {
        content_index: u64,
    },
    TextDelta {
        content_index: Option<u64>,
        delta: String,
    },
    TextEnd {
        content_index: u64,
        content: String,
    },
    ThinkingStart {
        content_index: u64,
        redacted: bool,
    },
    ThinkingDelta {
        content_index: Option<u64>,
        delta: String,
    },
    ThinkingEnd {
        content_index: u64,
        content: String,
    },
    #[serde(rename = "toolcall_delta")]
    ToolCallDelta {
        tool_call: ToolCallDelta,
    },
}

/// Whether a streamed message was completed or abandoned.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageStatus {
    Complete,
    Failed,
    Aborted,
}

/// User, assistant and tool-result messages observed by a native extension.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum MessageLifecycleEvent {
    #[serde(rename = "message_start")]
    Start { message: Message },
    #[serde(rename = "message_update")]
    Update {
        message: Message,
        assistant_message_event: AssistantMessageUpdate,
    },
    #[serde(rename = "message_end")]
    End {
        message: Message,
        status: MessageStatus,
    },
}

/// An extension-defined message entering an agent turn.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum CustomMessageLifecycleEvent {
    #[serde(rename = "message_start")]
    Start { message: CustomMessage },
    #[serde(rename = "message_end")]
    End { message: CustomMessage },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Start,
    TerminalStart,
    Update,
    End,
}

impl Phase {
    fn kind(self) -> &'static str {
        match self {
            Self::Start | Self::TerminalStart => "message_start",
            Self::Update => "message_update",
            Self::End => "message_end",
        }
    }
}

struct Handler {
    extension: Arc<dyn Extension>,
    state: Option<ExtensionState>,
}

trait LifecycleCallback {
    type Replacement;
    fn dispatch<'a>(
        &'a self,
        handler: &'a Handler,
    ) -> impl Future<Output = ExtensionResult<Option<Self::Replacement>>> + Send + 'a;
}

impl LifecycleCallback for MessageLifecycleEvent {
    type Replacement = Message;
    fn dispatch<'a>(
        &'a self,
        handler: &'a Handler,
    ) -> impl Future<Output = ExtensionResult<Option<Message>>> + Send + 'a {
        handler
            .extension
            .message_lifecycle(self, handler.state.as_ref())
    }
}

impl LifecycleCallback for CustomMessageLifecycleEvent {
    type Replacement = CustomMessage;
    fn dispatch<'a>(
        &'a self,
        handler: &'a Handler,
    ) -> impl Future<Output = ExtensionResult<Option<CustomMessage>>> + Send + 'a {
        handler
            .extension
            .custom_message_lifecycle(self, handler.state.as_ref())
    }
}

struct Failure {
    index: usize,
    phase: Phase,
    error: String,
    timed_out: bool,
}

pub(crate) struct MessageHooks {
    handlers: Vec<Handler>,
    started: bool,
    stream_budget: Duration,
    started_at: Instant,
    model_timeout: Duration,
    end_timeout: Duration,
    cancel: Option<crate::CancellationToken>,
    failures: Vec<Failure>,
}

impl MessageHooks {
    pub(crate) fn for_session(
        registry: &Registry,
        session: &Session,
        model_timeout: Duration,
    ) -> Option<Self> {
        Self::with_states(
            registry,
            || session.extension_states(),
            model_timeout,
            |extension| extension.handles_message_lifecycle(),
        )
    }

    pub(crate) fn for_states(
        registry: &Registry,
        states: &ExtensionStates,
        model_timeout: Duration,
    ) -> Option<Self> {
        Self::with_states(
            registry,
            || states.clone(),
            model_timeout,
            |extension| extension.handles_message_lifecycle(),
        )
    }

    pub(crate) fn for_custom_session(
        registry: &Registry,
        session: &Session,
        model_timeout: Duration,
    ) -> Option<Self> {
        Self::with_states(
            registry,
            || session.extension_states(),
            model_timeout,
            |extension| extension.handles_custom_message_lifecycle(),
        )
    }

    fn with_states(
        registry: &Registry,
        states: impl FnOnce() -> ExtensionStates,
        model_timeout: Duration,
        subscribed: impl Fn(&dyn Extension) -> bool,
    ) -> Option<Self> {
        let extensions: Vec<_> = registry
            .extensions
            .iter()
            .filter(|extension| subscribed(extension.as_ref()))
            .cloned()
            .collect();
        if extensions.is_empty() {
            return None;
        }
        let mut states = states();
        let count = u32::try_from(extensions.len()).unwrap_or(u32::MAX);
        Some(Self {
            handlers: extensions
                .into_iter()
                .map(|extension| Handler {
                    state: states.remove(extension.id()),
                    extension,
                })
                .collect(),
            started: false,
            stream_budget: model_timeout / 4,
            started_at: Instant::now(),
            model_timeout,
            end_timeout: (model_timeout / 2).min(Duration::from_secs(5)) / count,
            cancel: None,
            failures: Vec::new(),
        })
    }

    pub(crate) fn with_cancellation(mut self, cancel: Option<&crate::CancellationToken>) -> Self {
        self.cancel = cancel.cloned();
        self
    }

    pub(crate) async fn start(&mut self, terminal: bool) {
        if self.started || (!terminal && self.stream_budget.is_zero()) {
            return;
        }
        self.started = true;
        self.observe(
            if terminal {
                Phase::TerminalStart
            } else {
                Phase::Start
            },
            &MessageLifecycleEvent::Start {
                message: assistant(String::new(), Vec::new()),
            },
        )
        .await;
    }

    pub(crate) async fn user(&mut self, mut event: Event) -> Event {
        let (input_id, message) = match &event {
            Event::User { content, input_id } => (
                *input_id,
                Message::User {
                    content: content.clone(),
                },
            ),
            Event::UserWithImages {
                content,
                images,
                input_id,
            } => (
                *input_id,
                Message::UserWithImages {
                    content: content.clone(),
                    images: images.clone(),
                },
            ),
            _ => return event,
        };
        self.observe(
            Phase::TerminalStart,
            &MessageLifecycleEvent::Start {
                message: message.clone(),
            },
        )
        .await;
        let mut end = MessageLifecycleEvent::End {
            message,
            status: MessageStatus::Complete,
        };
        for index in 0..self.handlers.len() {
            let Some(replacement) = self.invoke(index, Phase::End, &end).await else {
                continue;
            };
            let candidate = match (&event, &replacement) {
                (Event::User { .. }, Message::User { content }) if !content.trim().is_empty() => {
                    Event::User {
                        content: content.clone(),
                        input_id,
                    }
                }
                (
                    Event::UserWithImages { images, .. },
                    Message::UserWithImages {
                        content,
                        images: updated,
                    },
                ) if images == updated => Event::UserWithImages {
                    content: content.clone(),
                    images: updated.clone(),
                    input_id,
                },
                _ => {
                    self.record_failure(index, Phase::End, "message_end must retain the user role and image attachments and leave a sendable message".into(), false);
                    continue;
                }
            };
            if serde_json::to_vec(&candidate)
                .is_ok_and(|bytes| bytes.len() <= crate::journal::MAX_USER_EVENT_BYTES)
            {
                event = candidate;
                end = MessageLifecycleEvent::End {
                    message: replacement,
                    status: MessageStatus::Complete,
                };
            } else {
                self.record_failure(
                    index,
                    Phase::End,
                    "message_end user text exceeds the input size limit".into(),
                    false,
                );
            }
        }
        event
    }

    pub(crate) async fn tool(
        &mut self,
        call_id: &str,
        mut outcome: Outcome,
        output_limit: usize,
    ) -> Outcome {
        if matches!(outcome, Outcome::Pending { .. } | Outcome::Unknown(_)) {
            return outcome;
        }
        let mut message = tool_message(call_id, &outcome);
        self.observe(
            Phase::TerminalStart,
            &MessageLifecycleEvent::Start {
                message: message.clone(),
            },
        )
        .await;
        for index in 0..self.handlers.len() {
            let event = MessageLifecycleEvent::End {
                message,
                status: MessageStatus::Complete,
            };
            let replacement = self.invoke(index, Phase::End, &event).await;
            let MessageLifecycleEvent::End {
                message: previous, ..
            } = event
            else {
                unreachable!("constructed a tool message end event");
            };
            message = previous;
            let Some(replacement) = replacement else {
                continue;
            };
            if message == replacement {
                continue;
            }
            let candidate = if let Message::Tool {
                call_id: updated,
                content,
                is_error,
                is_structured: Some(structured),
            } = replacement
                && updated == call_id
                && content.len() <= output_limit
                && is_error == outcome.is_error()
                && structured == outcome.is_structured()
            {
                tool_text_edit(&outcome, content)
            } else {
                None
            };
            if let Some(candidate) = candidate
                && crate::agent::encoded_tool_output_bytes(&candidate)
                    .is_ok_and(|bytes| bytes <= output_limit)
            {
                message = tool_message(call_id, &candidate);
                outcome = candidate;
            } else {
                self.record_failure(index, Phase::End, "message_end may edit tool result text within the output limit and must retain the call ID, status and other result data".into(), false);
            }
        }
        outcome
    }

    pub(crate) async fn custom(&mut self, message: CustomMessage) -> CustomMessage {
        let start = CustomMessageLifecycleEvent::Start {
            message: message.clone(),
        };
        self.observe(Phase::TerminalStart, &start).await;
        let mut end = CustomMessageLifecycleEvent::End { message };
        for index in 0..self.handlers.len() {
            let Some(replacement) = self.invoke(index, Phase::End, &end).await else {
                continue;
            };
            let CustomMessageLifecycleEvent::End { message: current } = &mut end else {
                unreachable!("constructed a custom message end event")
            };
            if replacement.custom_type == current.custom_type
                && protected_custom_blocks(&current.content)
                    .eq(protected_custom_blocks(&replacement.content))
                && crate::journal::validate_custom_message(&replacement).is_ok()
            {
                *current = replacement;
            } else {
                self.record_failure(index, Phase::End, "message_end must keep the custom type, images and signed blocks and return a valid custom message".into(), false);
            }
        }
        let CustomMessageLifecycleEvent::End { message } = end else {
            unreachable!("custom message end event retains its role")
        };
        message
    }

    pub(crate) async fn update(&mut self, parts: &[String], update: AssistantMessageUpdate) {
        if self.stream_budget.is_zero() {
            return;
        }
        self.observe(
            Phase::Update,
            &MessageLifecycleEvent::Update {
                message: assistant(parts.concat(), Vec::new()),
                assistant_message_event: update,
            },
        )
        .await;
    }

    async fn observe(&mut self, phase: Phase, event: &(impl LifecycleCallback + Sync)) {
        for index in 0..self.handlers.len() {
            self.invoke(index, phase, event).await;
        }
    }

    pub(crate) async fn end(
        &mut self,
        content: &str,
        calls: &[ToolCall],
        status: MessageStatus,
        response_limit: usize,
    ) -> Option<String> {
        if !self.started {
            return None;
        }
        let mut current = content.to_owned();
        for index in 0..self.handlers.len() {
            let event = MessageLifecycleEvent::End {
                message: assistant(current.clone(), calls.to_vec()),
                status,
            };
            if let Some(replacement) = self.invoke(index, Phase::End, &event).await
                && status == MessageStatus::Complete
            {
                match replacement {
                    Message::Assistant { content, calls: updated, replay: None }
                        if updated == calls && content.len() <= response_limit =>
                    {
                        current = content;
                    }
                    _ => self.record_failure(index, Phase::End,
                        "message_end may edit assistant text within the response limit and must preserve tool calls without supplying provider replay".into(), false),
                }
            }
        }
        (current != content).then_some(current)
    }

    pub(crate) async fn fail(
        &mut self,
        content: &str,
        status: MessageStatus,
        response_limit: usize,
    ) {
        let subscribers = u32::try_from(self.handlers.len()).unwrap_or(u32::MAX);
        self.end_timeout = self
            .end_timeout
            .min(self.model_timeout.min(Duration::from_secs(1)) / 2 / subscribers);
        self.start(true).await;
        self.end(content, &[], status, response_limit).await;
    }

    async fn invoke<E: LifecycleCallback + Sync>(
        &mut self,
        index: usize,
        phase: Phase,
        event: &E,
    ) -> Option<E::Replacement> {
        if self
            .failures
            .iter()
            .any(|failure| failure.index == index && failure.timed_out && failure.phase == phase)
        {
            return None;
        }
        let terminal = matches!(phase, Phase::TerminalStart | Phase::End);
        let duration = if terminal {
            self.end_timeout
        } else {
            let remaining = self.model_timeout.saturating_sub(self.started_at.elapsed());
            self.stream_budget
                .min(Duration::from_secs(5))
                .min(remaining / 2)
        };
        if duration.is_zero() {
            return None;
        }
        let handler = &self.handlers[index];
        let started = Instant::now();
        let callback = AssertUnwindSafe(async { event.dispatch(handler).await }).catch_unwind();
        let result = if let Some(cancel) = &self.cancel {
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => return None,
                result = timeout(duration, callback) => result,
            };
            // The callback can cancel the token and return in the same poll.
            if cancel.is_cancelled() {
                return None;
            }
            result
        } else {
            timeout(duration, callback).await
        };
        if !terminal {
            self.stream_budget = self.stream_budget.saturating_sub(started.elapsed());
        }
        match result {
            Ok(Ok(Ok(replacement))) => replacement,
            result => {
                let timed_out = result.is_err();
                let error = match result {
                    Ok(Ok(Err(error))) => error,
                    Ok(Err(_)) => "message lifecycle hook panicked".into(),
                    _ => "message lifecycle hook timed out".into(),
                };
                self.record_failure(index, phase, error, timed_out);
                None
            }
        }
    }

    fn record_failure(&mut self, index: usize, phase: Phase, error: String, timed_out: bool) {
        if let Some(previous) = self
            .failures
            .iter_mut()
            .find(|failure| failure.index == index && failure.phase == phase)
        {
            if timed_out {
                previous.error = error;
                previous.timed_out = true;
            }
        } else {
            self.failures.push(Failure {
                index,
                phase,
                error,
                timed_out,
            });
        }
    }

    pub(crate) fn report_errors(self, observer: &mut Observer<'_>) {
        for failure in self.failures {
            observer(Notification::ExtensionLifecycleError {
                extension: self.handlers[failure.index].extension.id(),
                event: failure.phase.kind(),
                message: &failure.error,
            });
        }
    }
}

fn protected_custom_blocks(content: &ContextContent) -> impl Iterator<Item = &ContentBlock> {
    let blocks = match content {
        ContextContent::Text(_) => &[][..],
        ContextContent::Blocks(blocks) => blocks.as_slice(),
    };
    blocks.iter().filter(|block| {
        !matches!(
            block,
            ContentBlock::Text {
                text_signature: None,
                ..
            }
        )
    })
}

fn tool_message(call_id: &str, outcome: &Outcome) -> Message {
    Message::Tool {
        call_id: call_id.into(),
        content: outcome.tool_content(),
        is_error: outcome.is_error(),
        is_structured: Some(outcome.is_structured()),
    }
}

fn tool_text_edit(outcome: &Outcome, content: String) -> Option<Outcome> {
    use Outcome::*;
    match outcome {
        Succeeded(_) => Some(Succeeded(content)),
        SucceededWithDetails { details, .. } => Some(SucceededWithDetails {
            output: content,
            details: details.clone(),
        }),
        Failed(_) => Some(TextResult {
            output: content,
            details: None,
            is_error: true,
        }),
        TextResult {
            details, is_error, ..
        } => Some(TextResult {
            output: content,
            details: details.clone(),
            is_error: *is_error,
        }),
        TextResultWithStructuredContent {
            details,
            structured_content,
            is_error,
            ..
        } => Some(TextResultWithStructuredContent {
            output: content,
            details: details.clone(),
            structured_content: structured_content.clone(),
            is_error: *is_error,
        }),
        Structured { data, attachments }
        | StructuredWithDetails {
            data, attachments, ..
        } => {
            let mut projected = serde_json::json!({"data":data, "attachments":attachments});
            let proposed = serde_json::from_str::<serde_json::Value>(&content).ok()?;
            let existing_blocks = projected
                .get_mut("data")?
                .get_mut("content")?
                .as_array_mut()?;
            let proposed_blocks = proposed.get("data")?.get("content")?.as_array()?;
            if existing_blocks.len() != proposed_blocks.len() {
                return None;
            }
            for (old, new) in existing_blocks.iter_mut().zip(proposed_blocks) {
                if old["type"] == "text"
                    && old.get("textSignature").is_none()
                    && old.get("signature").is_none()
                    && old.get("text")?.is_string()
                {
                    *old.get_mut("text")? = new.get("text")?.as_str()?.into();
                }
            }
            if projected != proposed {
                return None;
            }
            let data = projected.get_mut("data")?.take();
            Some(match outcome {
                StructuredWithDetails { details, .. } => StructuredWithDetails {
                    data,
                    attachments: attachments.clone(),
                    details: details.clone(),
                },
                _ => Structured {
                    data,
                    attachments: attachments.clone(),
                },
            })
        }
        _ => None,
    }
}

fn assistant(content: String, calls: Vec<ToolCall>) -> Message {
    Message::Assistant {
        content,
        calls,
        replay: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Agent, CancellationToken, ExtensionResult, Limits, MemoryStore, Model, ModelEvent,
        ModelMetadata, ModelRequest, ModelStream, ProviderReplay, ResolvedModelIdentity, Result,
    };
    use std::sync::Mutex;

    struct Hook {
        id: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl Extension for Hook {
        fn id(&self) -> &str {
            self.id
        }

        fn handles_message_lifecycle(&self) -> bool {
            true
        }

        async fn message_lifecycle(
            &self,
            event: &MessageLifecycleEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<Option<Message>> {
            let mut log = self.log.lock().unwrap();
            match event {
                MessageLifecycleEvent::Start {
                    message: Message::Assistant { content, .. },
                } => {
                    assert!(content.is_empty());
                    log.push("start".into());
                }
                MessageLifecycleEvent::Update {
                    message,
                    assistant_message_event: AssistantMessageUpdate::TextDelta { delta, .. },
                } => {
                    assert!(
                        matches!(message, Message::Assistant { content, .. } if content.ends_with(delta))
                    );
                    log.push(format!("extension:{delta}"));
                }
                MessageLifecycleEvent::End {
                    message:
                        Message::Assistant {
                            content,
                            calls,
                            replay: None,
                        },
                    status: MessageStatus::Complete,
                } => {
                    log.push(format!("end:{content}"));
                    if self.id == "grow" {
                        return Ok(Some(assistant("replacement ".repeat(1024), calls.clone())));
                    }
                    if self.id == "invalid" {
                        return Ok(Some(Message::User {
                            content: "wrong role".into(),
                        }));
                    }
                    return Ok(Some(assistant(
                        format!("{content}/{}", self.id),
                        calls.clone(),
                    )));
                }
                _ => {}
            }
            Ok(None)
        }
    }

    struct TextModel(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl Model for TextModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("one".into())),
                Ok(ModelEvent::Text(" two".into())),
                Ok(ModelEvent::Metadata(ModelMetadata {
                    replay: Some(Box::new(ProviderReplay {
                        identity: ResolvedModelIdentity {
                            provider: "fixture".into(),
                            model: "model".into(),
                        },
                        blocks: vec![serde_json::json!({"type":"text", "text":"one two"})],
                    })),
                    ..ModelMetadata::default()
                })),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: Some(crate::Usage {
                        input_tokens: 1,
                        output_tokens: 2,
                    }),
                }),
            ])))
        }
    }

    #[tokio::test]
    async fn native_message_lifecycle_observes_stream_before_listeners_and_commits_edited_text() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        for id in ["first", "invalid", "last"] {
            registry
                .register(Arc::new(Hook {
                    id,
                    log: log.clone(),
                }))
                .unwrap();
        }
        let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "model",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let (_tx, mut inputs) = tokio::sync::mpsc::channel::<String>(1);
        let mut failures = Vec::new();
        let result = agent
            .run(
                &mut session,
                Some("question".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |event| match event {
                    Notification::Text(delta) => {
                        log.lock().unwrap().push(format!("public:{delta}"))
                    }
                    Notification::ExtensionLifecycleError {
                        extension, event, ..
                    } => {
                        failures.push((extension.to_owned(), event));
                    }
                    _ => {}
                },
            )
            .await
            .unwrap();
        assert_eq!(result, "one two/first/last");
        assert_eq!(failures, [("invalid".into(), "message_end")]);
        assert_eq!(
            *log.lock().unwrap(),
            [
                "start",
                "start",
                "start",
                "extension:one",
                "extension:one",
                "extension:one",
                "public:one",
                "extension: two",
                "extension: two",
                "extension: two",
                "public: two",
                "end:one two",
                "end:one two/first",
                "end:one two/first",
            ]
        );
        let recorded = session
            .records()
            .iter()
            .find_map(|record| {
                if let crate::Event::ModelFinished {
                    reply: Some(reply),
                    metadata,
                    ..
                } = &record.event
                {
                    Some((reply, metadata))
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(recorded.0.content, result);
        assert!(recorded.1.replay.is_none());
        assert!(recorded.1.assistant_text_edited);
        let reopened = Session::from_records(session.records().to_vec()).unwrap();
        assert!(matches!(reopened.current_messages().last(),
            Some(Message::Assistant { content, .. }) if content == &result));
    }

    #[tokio::test]
    async fn native_message_edit_is_budgeted_as_context_on_the_next_request() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(Hook {
                id: "grow",
                log: Arc::default(),
            }))
            .unwrap();
        let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "model",
            registry: &registry,
            system_prompt: "",
            limits: Limits {
                context_window: Some(1000),
                output_tokens_per_request: 64,
                ..Limits::default()
            },
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session.auto_compaction_control().set_enabled(false);
        let (_tx, mut inputs) = tokio::sync::mpsc::channel::<String>(1);
        let cancel = CancellationToken::new();
        agent
            .run(
                &mut session,
                Some("first".into()),
                &mut inputs,
                &cancel,
                &mut |_| {},
            )
            .await
            .unwrap();
        assert!(session.context_usage_estimate().last_usage_record.is_none());
        assert!(session.context_budget_estimate().tokens > 1000);
        let second = agent
            .run(
                &mut session,
                Some("second".into()),
                &mut inputs,
                &cancel,
                &mut |_| {},
            )
            .await;
        assert!(
            matches!(second, Err(crate::Error::Model(error)) if error.contains("context does not fit"))
        );
        assert_eq!(model.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn native_message_end_rejects_new_tool_calls() {
        struct Inject;
        #[async_trait::async_trait]
        impl Extension for Inject {
            fn id(&self) -> &str {
                "inject"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                Ok(matches!(event, MessageLifecycleEvent::End { .. }).then(|| {
                    assistant(
                        "replacement".into(),
                        vec![ToolCall {
                            id: "new".into(),
                            name: "tool".into(),
                            arguments: "{}".into(),
                        }],
                    )
                }))
            }
        }
        let mut registry = Registry::default();
        registry.register(Arc::new(Inject)).unwrap();
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut hooks =
            MessageHooks::for_session(&registry, &session, Duration::from_secs(2)).unwrap();
        hooks.start(false).await;
        assert!(
            hooks
                .end("original", &[], MessageStatus::Complete, 1024)
                .await
                .is_none()
        );
        let mut errors = 0;
        hooks.report_errors(&mut |notification| {
            if let Notification::ExtensionLifecycleError {
                event: "message_end",
                ..
            } = notification
            {
                errors += 1;
            }
        });
        assert_eq!(errors, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn native_message_opening_failure_still_has_start_and_end() {
        struct Refused;

        #[async_trait::async_trait]
        impl Model for Refused {
            async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
                Err(crate::Error::Model("could not open fixture stream".into()))
            }
        }

        struct Stall;

        #[async_trait::async_trait]
        impl Extension for Stall {
            fn id(&self) -> &str {
                "stall"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                if matches!(
                    event,
                    MessageLifecycleEvent::Start {
                        message: Message::Assistant { .. }
                    }
                ) {
                    std::future::pending().await
                } else {
                    Ok(None)
                }
            }
        }

        struct Observe(Arc<Mutex<Vec<&'static str>>>);

        #[async_trait::async_trait]
        impl Extension for Observe {
            fn id(&self) -> &str {
                "observe"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                match event {
                    MessageLifecycleEvent::Start {
                        message: Message::Assistant { .. },
                    } => self.0.lock().unwrap().push("start"),
                    MessageLifecycleEvent::End {
                        status: MessageStatus::Failed,
                        ..
                    } => {
                        self.0.lock().unwrap().push("failed");
                    }
                    _ => {}
                }
                Ok(None)
            }
        }
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        registry.register(Arc::new(Stall)).unwrap();
        registry.register(Arc::new(Observe(log.clone()))).unwrap();
        let agent = Agent {
            model: &Refused,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let (_tx, mut inputs) = tokio::sync::mpsc::channel::<String>(1);
        let result = agent
            .run(
                &mut session,
                Some("question".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await;
        assert!(matches!(result, Err(crate::Error::Model(_))));
        assert_eq!(*log.lock().unwrap(), ["start", "failed"]);
        assert!(
            !session
                .records()
                .iter()
                .any(|record| matches!(record.event, crate::Event::Assistant { .. }))
        );
    }

    #[tokio::test]
    async fn native_message_end_keeps_completed_edits_when_cancellation_arrives() {
        struct Cancel(CancellationToken);

        #[async_trait::async_trait]
        impl Extension for Cancel {
            fn id(&self) -> &str {
                "cancel-during-end"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                if let MessageLifecycleEvent::End {
                    message: Message::Assistant { content, .. },
                    status: MessageStatus::Complete,
                } = event
                {
                    assert_eq!(content, "one two/first");
                    self.0.cancel();
                    tokio::task::yield_now().await;
                }
                Ok(None)
            }
        }

        let cancel = CancellationToken::new();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(Hook {
                id: "first",
                log: Arc::default(),
            }))
            .unwrap();
        registry.register(Arc::new(Cancel(cancel.clone()))).unwrap();
        let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let (_tx, mut inputs) = tokio::sync::mpsc::channel::<String>(1);
        let _ = agent
            .run(
                &mut session,
                Some("question".into()),
                &mut inputs,
                &cancel,
                &mut |_| {},
            )
            .await;
        assert!(cancel.is_cancelled());
        assert!(session.records().iter().any(|record| matches!(&record.event,
            crate::Event::ModelFinished { reply: Some(reply), .. } if reply.content == "one two/first"
        )));
    }

    #[tokio::test]
    async fn admitted_user_edit_keeps_only_edits_completed_before_abort() {
        struct Edit {
            id: &'static str,
            cancel: Option<CancellationToken>,
        }

        #[async_trait::async_trait]
        impl Extension for Edit {
            fn id(&self) -> &str {
                self.id
            }

            fn handles_message_lifecycle(&self) -> bool {
                true
            }

            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                let MessageLifecycleEvent::End {
                    message: Message::User { content },
                    ..
                } = event
                else {
                    return Ok(None);
                };
                if let Some(cancel) = &self.cancel {
                    assert_eq!(content, "question/first");
                    cancel.cancel();
                }
                Ok(Some(Message::User {
                    content: format!("{content}/{}", self.id),
                }))
            }
        }

        let cancel = CancellationToken::new();
        let mut registry = Registry::default();
        for (id, token) in [("first", None), ("abort", Some(cancel.clone()))] {
            registry
                .register(Arc::new(Edit { id, cancel: token }))
                .unwrap();
        }
        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut hooks = MessageHooks::for_session(&registry, &session, Duration::from_secs(2))
            .unwrap()
            .with_cancellation(Some(&cancel));
        let input_id = Some(uuid::Uuid::new_v4());
        let event = hooks
            .user(Event::User {
                content: "question".into(),
                input_id,
            })
            .await;
        assert!(cancel.is_cancelled());
        assert!(matches!(
            event,
            Event::User { content, input_id: id } if content == "question/first" && id == input_id
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn native_message_stream_callback_leaves_time_after_late_first_frame() {
        struct Slow;
        #[async_trait::async_trait]
        impl Extension for Slow {
            fn id(&self) -> &str {
                "slow"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                _: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                std::future::pending().await
            }
        }

        let session = Session::with_store(MemoryStore::default()).unwrap();
        let mut registry = Registry::default();
        registry.register(Arc::new(Slow)).unwrap();
        let started = Instant::now();
        let model_timeout = Duration::from_millis(80);
        let mut hooks = MessageHooks::for_session(&registry, &session, model_timeout).unwrap();
        timeout(model_timeout, async {
            tokio::time::sleep(Duration::from_millis(70)).await;
            hooks.start(false).await;
        })
        .await
        .unwrap();
        assert!(started.elapsed() < model_timeout);
    }

    #[tokio::test]
    async fn native_user_message_hooks_edit_initial_and_queued_prompts_before_commit() {
        struct UserHook(Arc<Mutex<Vec<String>>>);

        #[async_trait::async_trait]
        impl Extension for UserHook {
            fn id(&self) -> &str {
                "user"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                match event {
                    MessageLifecycleEvent::Start {
                        message: Message::User { content },
                    } => {
                        self.0.lock().unwrap().push(format!("start:{content}"));
                        Ok(Some(Message::User {
                            content: "ignored at start".into(),
                        }))
                    }
                    MessageLifecycleEvent::End {
                        message: Message::User { content },
                        status: MessageStatus::Complete,
                    } => {
                        self.0.lock().unwrap().push(format!("end:{content}"));
                        Ok(Some(Message::User {
                            content: format!("{content}/edited"),
                        }))
                    }
                    _ => Ok(None),
                }
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        registry.register(Arc::new(UserHook(log.clone()))).unwrap();
        let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let run_id = uuid::Uuid::new_v4();
        let followup_id = uuid::Uuid::new_v4();
        let (tx, mut inputs) = tokio::sync::mpsc::channel(1);
        tx.send(crate::QueuedInput {
            id: followup_id,
            kind: crate::InputKind::FollowUp,
            content: "follow-up".into(),
        })
        .await
        .unwrap();
        let mut committed = Vec::new();
        agent
            .run_correlated(
                &mut session,
                run_id,
                Some("initial".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |notification| {
                    if let Notification::Committed(record) = notification
                        && let Event::User {
                            content,
                            input_id: Some(id),
                        } = &record.event
                    {
                        log.lock().unwrap().push(format!("commit:{content}"));
                        committed.push(*id);
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(committed, [run_id, followup_id]);
        assert_eq!(
            *log.lock().unwrap(),
            [
                "start:initial",
                "end:initial",
                "commit:initial/edited",
                "start:follow-up",
                "end:follow-up",
                "commit:follow-up/edited",
            ]
        );
        assert!(session.queued_inputs().is_empty());
    }

    #[tokio::test]
    async fn native_user_message_cancellation_leaves_later_prompts_queued() {
        struct StopDelivery(CancellationToken);

        #[async_trait::async_trait]
        impl Extension for StopDelivery {
            fn id(&self) -> &str {
                "stop-delivery"
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                if let MessageLifecycleEvent::Start {
                    message: Message::User { content },
                } = event
                {
                    assert_eq!(content, "first");
                    self.0.cancel();
                }
                Ok(None)
            }
        }

        for queue_more in [false, true] {
            let cancel = CancellationToken::new();
            let mut registry = Registry::default();
            registry
                .register(Arc::new(StopDelivery(cancel.clone())))
                .unwrap();
            let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
            let agent = Agent {
                model: &model,
                model_name: "fixture",
                registry: &registry,
                system_prompt: "",
                limits: Limits::default(),
            };
            let mut session = Session::with_store(MemoryStore::default()).unwrap();
            let first = crate::QueuedInput::from("first".to_owned());
            session
                .append(Event::InputQueued {
                    input: first.clone(),
                })
                .unwrap();
            let mut remaining = Vec::new();
            if queue_more {
                let second = crate::QueuedInput::from("second".to_owned());
                session
                    .append(Event::InputQueued {
                        input: second.clone(),
                    })
                    .unwrap();
                remaining.push(crate::QueuedMessage::from(second));
            }
            let delivery = agent
                .apply_queued_inputs_with_lifecycle(&mut session, &cancel, &mut |_| {})
                .await;
            assert!(matches!(delivery, Err(crate::Error::Cancelled)));
            assert_eq!(session.queued_inputs(), remaining);
            assert!(
                matches!(&session.records().last().unwrap().event, Event::User { input_id: Some(id), .. } if *id == first.id)
            );
        }
    }

    #[tokio::test]
    async fn native_user_message_hooks_preserve_original_images_and_report_rejected_edits() {
        struct ImageHook(&'static str);

        #[async_trait::async_trait]
        impl Extension for ImageHook {
            fn id(&self) -> &str {
                self.0
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                let MessageLifecycleEvent::End {
                    message: Message::UserWithImages { content, images },
                    status: MessageStatus::Complete,
                } = event
                else {
                    return Ok(None);
                };
                assert_eq!(content, "original");
                let images = if self.0 == "strip" {
                    Vec::new()
                } else {
                    images.clone()
                };
                Ok(Some(Message::UserWithImages {
                    content: "edited".into(),
                    images,
                }))
            }
        }
        let mut registry = Registry::default();
        registry.register(Arc::new(ImageHook("strip"))).unwrap();
        registry.register(Arc::new(ImageHook("edit"))).unwrap();
        let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let image = crate::ImageContent {
            mime_type: "image/png".into(),
            data: "iVBORw0KGgo=".into(),
        };
        let id = uuid::Uuid::new_v4();
        let mut errors = 0;
        agent
            .append_prompt_with_images(
                &mut session,
                "original".into(),
                vec![image.clone()],
                id,
                &CancellationToken::new(),
                &mut |notification| {
                    if matches!(
                        notification,
                        Notification::ExtensionLifecycleError {
                            event: "message_end",
                            ..
                        }
                    ) {
                        errors += 1;
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(errors, 1);
        assert!(
            matches!(&session.records().last().unwrap().event, Event::UserWithImages { content, input_id: Some(input_id), images } if content == "edited" && *input_id == id && images == &[image])
        );
    }

    #[tokio::test]
    async fn native_tool_message_hooks_edit_durable_model_result_without_dropping_details() {
        struct FixtureTool;

        #[async_trait::async_trait]
        impl crate::Tool for FixtureTool {
            fn spec(&self) -> crate::ToolSpec {
                crate::ToolSpec {
                    name: "fixture".into(),
                    description: String::new(),
                    parameters: serde_json::json!({"type": "object"}),
                }
            }
            async fn invoke(&self, _: serde_json::Value, _: crate::ToolContext) -> Outcome {
                Outcome::SucceededWithDetails {
                    output: "raw".into(),
                    details: serde_json::json!({"retained": true}),
                }
            }
        }
        struct ObserveTool(Arc<Mutex<Vec<&'static str>>>);

        #[async_trait::async_trait]
        impl Extension for ObserveTool {
            fn id(&self) -> &str {
                "tool-message"
            }
            fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
                vec![Arc::new(FixtureTool)]
            }
            fn handles_message_lifecycle(&self) -> bool {
                true
            }
            async fn message_lifecycle(
                &self,
                event: &MessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<Message>> {
                match event {
                    MessageLifecycleEvent::Start {
                        message: Message::Tool { content, .. },
                    } => {
                        assert_eq!(content, "raw");
                        self.0.lock().unwrap().push("start");
                    }
                    MessageLifecycleEvent::End {
                        message:
                            Message::Tool {
                                call_id,
                                content,
                                is_error,
                                is_structured,
                            },
                        status: MessageStatus::Complete,
                    } => {
                        assert_eq!(content, "raw");
                        assert_eq!(call_id, "call");
                        self.0.lock().unwrap().push("end");
                        return Ok(Some(Message::Tool {
                            call_id: call_id.clone(),
                            content: "edited".into(),
                            is_error: *is_error,
                            is_structured: *is_structured,
                        }));
                    }
                    _ => {}
                }
                Ok(None)
            }
        }
        struct CallThenAnswer;

        #[async_trait::async_trait]
        impl Model for CallThenAnswer {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let calls = if let Some(message) = request
                    .messages
                    .iter()
                    .find(|msg| matches!(msg, Message::Tool { .. }))
                {
                    assert!(
                        matches!(message, Message::Tool { call_id, content, is_error: false, .. } if call_id == "call" && content == "edited")
                    );
                    Vec::new()
                } else {
                    vec![ToolCall {
                        id: "call".into(),
                        name: "fixture".into(),
                        arguments: "{}".into(),
                    }]
                };
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("answer".into())),
                    Ok(ModelEvent::Complete { calls, usage: None }),
                ])))
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ObserveTool(log.clone())))
            .unwrap();
        let agent = Agent {
            model: &CallThenAnswer,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let (_tx, mut inputs) = tokio::sync::mpsc::channel::<String>(1);
        agent
            .run(
                &mut session,
                Some("question".into()),
                &mut inputs,
                &CancellationToken::new(),
                &mut |notification| {
                    if let Notification::Committed(record) = notification
                        && let Event::ToolFinished { outcome, .. } = &record.event
                    {
                        assert_eq!(
                            *outcome,
                            Outcome::SucceededWithDetails {
                                output: "edited".into(),
                                details: serde_json::json!({"retained": true})
                            }
                        );
                        log.lock().unwrap().push("commit");
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(*log.lock().unwrap(), ["start", "end", "commit"]);
    }

    #[test]
    fn native_tool_message_edit_preserves_non_text_blocks_and_attachments() {
        let data = serde_json::json!({"content":[
            {"type":"text","text":"original"},
            {"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="},
            {"type":"text","text":"signed","textSignature":"signature"}
        ],"isError":true});
        let outcome = Outcome::StructuredWithDetails {
            data,
            attachments: vec![crate::AttachmentRef {
                id: "asset".into(),
                media_type: "image/png".into(),
            }],
            details: serde_json::json!({"retained": true}),
        };
        let original = serde_json::from_str::<serde_json::Value>(&outcome.tool_content()).unwrap();
        let mut changed = original.clone();
        changed["data"]["content"][0]["text"] = "edited".into();
        let updated = tool_text_edit(&outcome, changed.to_string()).unwrap();
        assert_eq!(updated.tool_content(), changed.to_string());
        assert!(updated.is_error());
        assert!(
            matches!(&updated, Outcome::StructuredWithDetails { details, .. } if details["retained"] == true)
        );
        for (pointer, value) in [
            ("/data/content/1/data", serde_json::json!("changed")),
            ("/data/content/2/text", serde_json::json!("changed")),
            ("/attachments", serde_json::json!([])),
            ("/data/isError", serde_json::json!(false)),
        ] {
            *changed.pointer_mut(pointer).unwrap() = value;
            assert!(tool_text_edit(&outcome, changed.to_string()).is_none());
            changed = original.clone();
        }
    }

    #[tokio::test]
    async fn native_custom_message_callbacks_edit_turn_delivery_once() {
        struct InvalidEdit;

        #[async_trait::async_trait]
        impl Extension for InvalidEdit {
            fn id(&self) -> &str {
                "invalid-edit"
            }
            fn handles_custom_message_lifecycle(&self) -> bool {
                true
            }
            async fn custom_message_lifecycle(
                &self,
                event: &CustomMessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<CustomMessage>> {
                if let CustomMessageLifecycleEvent::End { message } = event
                    && message.custom_type == "next"
                {
                    let mut replacement = message.clone();
                    replacement.content = ContextContent::Text("would remove attachments".into());
                    return Ok(Some(replacement));
                }
                Ok(None)
            }
        }

        struct ObserveCustom(Arc<Mutex<Vec<String>>>);

        #[async_trait::async_trait]
        impl Extension for ObserveCustom {
            fn id(&self) -> &str {
                "custom-observer"
            }
            fn handles_custom_message_lifecycle(&self) -> bool {
                true
            }
            async fn custom_message_lifecycle(
                &self,
                event: &CustomMessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<CustomMessage>> {
                match event {
                    CustomMessageLifecycleEvent::Start { message } => {
                        self.0
                            .lock()
                            .unwrap()
                            .push(format!("start:{}", message.custom_type));
                        Ok(None)
                    }
                    CustomMessageLifecycleEvent::End { message } => {
                        self.0
                            .lock()
                            .unwrap()
                            .push(format!("end:{}", message.custom_type));
                        let mut replacement = message.clone();
                        let edited = format!("{}/edited", message.custom_type);
                        match &mut replacement.content {
                            ContextContent::Text(text) => *text = edited,
                            ContextContent::Blocks(blocks) => blocks.insert(
                                0,
                                ContentBlock::Text {
                                    text: edited,
                                    text_signature: None,
                                },
                            ),
                        }
                        replacement.display = true;
                        replacement.details = Some(serde_json::json!({"edited":true}));
                        Ok(Some(replacement))
                    }
                }
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        registry.register(Arc::new(InvalidEdit)).unwrap();
        registry
            .register(Arc::new(ObserveCustom(log.clone())))
            .unwrap();
        let model = TextModel(std::sync::atomic::AtomicUsize::new(0));
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let run_id = uuid::Uuid::new_v4();
        use crate::CustomMessageDelivery::*;
        let attached = vec![
            ContentBlock::Text {
                text: "signed block".into(),
                text_signature: Some("signature".into()),
            },
            ContentBlock::Image {
                data: "iVBORw0KGgo=".into(),
                mime_type: "image/png".into(),
            },
        ];
        let mut ids = std::collections::HashMap::new();
        for (name, delivery) in [
            ("next", NextTurn),
            ("trigger", TriggerTurn),
            ("steer", Steer),
            ("follow", FollowUp),
            ("deferred", AfterTurn),
        ] {
            let id = if delivery == TriggerTurn {
                run_id
            } else {
                uuid::Uuid::new_v4()
            };
            ids.insert(id, name);
            session
                .append(Event::CustomMessageQueued {
                    input: crate::QueuedCustomMessage {
                        id,
                        delivery,
                        message: CustomMessage {
                            custom_type: name.into(),
                            content: if name == "next" {
                                ContextContent::Blocks(attached.clone())
                            } else {
                                ContextContent::Text(name.into())
                            },
                            display: false,
                            details: None,
                        },
                    },
                })
                .unwrap();
        }
        let (_tx, mut inputs) = tokio::sync::mpsc::channel::<String>(1);
        let mut deliveries = Vec::new();
        let mut rejected_edits = 0;
        agent
            .run_correlated(
                &mut session,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |notification| {
                    if matches!(
                        notification,
                        Notification::ExtensionLifecycleError {
                            extension: "invalid-edit",
                            event: "message_end",
                            ..
                        }
                    ) {
                        rejected_edits += 1;
                    }
                    if let Notification::Committed(record) = notification
                        && let Event::CustomMessageDelivered { id, message } = &record.event
                    {
                        let expected = ids[id];
                        assert_eq!(message.custom_type, expected);
                        if expected == "deferred" {
                            assert_eq!(message.content, ContextContent::Text(expected.into()));
                            assert!(!message.display);
                        } else {
                            let edited = format!("{expected}/edited");
                            let expected_content = if expected == "next" {
                                let mut blocks = attached.clone();
                                blocks.insert(
                                    0,
                                    ContentBlock::Text {
                                        text: edited,
                                        text_signature: None,
                                    },
                                );
                                ContextContent::Blocks(blocks)
                            } else {
                                ContextContent::Text(edited)
                            };
                            assert_eq!(message.content, expected_content);
                            assert!(message.display);
                            assert_eq!(message.details, Some(serde_json::json!({"edited":true})));
                        }
                        log.lock().unwrap().push(format!("commit:{expected}"));
                        deliveries.push(*id);
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(deliveries.len(), ids.len());
        assert_eq!(rejected_edits, 1);
        let log = log.lock().unwrap();
        for name in ["trigger", "next", "steer", "follow"] {
            let start = log
                .iter()
                .position(|event| *event == format!("start:{name}"))
                .unwrap();
            assert_eq!(
                &log[start..start + 3],
                [
                    format!("start:{name}"),
                    format!("end:{name}"),
                    format!("commit:{name}")
                ]
            );
        }
        assert_eq!(
            log.iter()
                .filter(|event| event.ends_with(":deferred"))
                .count(),
            1
        );
        assert!(session.queued_custom_messages().is_empty());
        let restored = Session::from_records(session.records().to_vec()).unwrap();
        let messages = restored.current_messages();
        assert!(messages.iter().any(
            |message| matches!(message, Message::User { content } if content == "follow/edited")
        ));
    }

    #[test]
    fn native_message_update_serializes_an_enriched_text_boundary() {
        let event = MessageLifecycleEvent::Update {
            message: assistant("partial".into(), vec![]),
            assistant_message_event: AssistantMessageUpdate::TextStart { content_index: 3 },
        };
        let serialized = serde_json::to_value(event).unwrap();
        assert_eq!(serialized["type"], "message_update");
        assert_eq!(serialized["assistantMessageEvent"]["contentIndex"], 3);
    }
}
