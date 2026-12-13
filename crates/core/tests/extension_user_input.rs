use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_rs_core::{
    ContentBlock, ContextContent, Event, Extension, ExtensionCommandAction,
    ExtensionCommandEffects, ExtensionResult, ExtensionState, ExtensionUserMessage, ImageContent,
    InputAction, InputEvent, InputKind, InputSource, Message, Model, ModelEvent, ModelRequest,
    ModelStream, Outcome, Registry, SessionBuilder, Tool, ToolCall, ToolContext, ToolHost,
    ToolSpec, UsageRecord, UserMessageDelivery,
};
use serde_json::{Value, json};

#[derive(Default)]
struct FixtureModel(Mutex<Vec<Vec<Message>>>, bool);

#[async_trait::async_trait]
impl Model for FixtureModel {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let mut requests = self.0.lock().unwrap();
        let call_tool = self.1 && requests.is_empty();
        requests.push(request.messages);
        let events = if call_tool {
            vec![Ok(ModelEvent::Complete {
                calls: vec![ToolCall {
                    id: "call".into(),
                    name: "send_input".into(),
                    arguments: "{}".into(),
                }],
                usage: None,
            })]
        } else {
            vec![
                Ok(ModelEvent::Text("answer".into())),
                Ok(ModelEvent::Complete {
                    calls: Vec::new(),
                    usage: None,
                }),
            ]
        };
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[derive(Default)]
struct InputExtension(Mutex<Vec<InputEvent>>, Mutex<Option<Arc<dyn ToolHost>>>);

fn image() -> ImageContent {
    ImageContent {
        data: "aW1hZ2U=".into(),
        mime_type: "image/png".into(),
    }
}

fn text(content: &str, deliver_as: Option<UserMessageDelivery>) -> ExtensionUserMessage {
    ExtensionUserMessage {
        content: ContextContent::Text(content.into()),
        deliver_as,
    }
}

fn fixture_usage(note: &str) -> UsageRecord {
    serde_json::from_value(json!({
        "kind":"classifier", "provider":"fixture", "model":"input-check", "note":note,
        "usage":{"input":2,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":2,
                 "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
    }))
    .unwrap()
}

#[async_trait::async_trait]
impl Extension for InputExtension {
    fn id(&self) -> &str {
        "user-input"
    }

    fn command_names(&self) -> Vec<&str> {
        vec!["ask", "followup"]
    }

    fn supports_command_effects(&self) -> bool {
        true
    }

    fn command_accepts_active_input(&self, name: &str) -> bool {
        name == "followup"
    }

    fn command_effects(
        &self,
        name: &str,
        args: &str,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<ExtensionCommandEffects> {
        let message = if name == "followup" {
            text(args, Some(UserMessageDelivery::FollowUp))
        } else if args == "bad" {
            text("", None)
        } else {
            let ImageContent { data, mime_type } = image();
            ExtensionUserMessage {
                content: ContextContent::Blocks(vec![
                    ContentBlock::Text {
                        text: format!("/ask {args}"),
                        text_signature: None,
                    },
                    ContentBlock::Image { data, mime_type },
                    ContentBlock::Text {
                        text: "second line".into(),
                        text_signature: None,
                    },
                ]),
                deliver_as: Some(UserMessageDelivery::Steer),
            }
        };
        let mut actions = Vec::new();
        if name == "ask" {
            let mut record = fixture_usage("command input");
            if args == "oversize" {
                record.note = Some("\0".repeat(3 * 1024 * 1024));
            }
            actions.push(ExtensionCommandAction::Usage { record });
        }
        actions.push(ExtensionCommandAction::SendUserMessage { message });
        Ok(ExtensionCommandEffects {
            state: (name == "ask").then(|| ExtensionState {
                version: 1,
                data: json!(args),
            }),
            actions,
        })
    }

    fn handles_input(&self) -> bool {
        true
    }

    async fn input(
        &self,
        event: &InputEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<InputAction> {
        self.0.lock().unwrap().push(event.clone());
        Ok(match event.text.as_str() {
            "handled" => InputAction::Handled,
            "invalid after hook" => InputAction::Transform {
                text: String::new(),
                images: None,
            },
            _ => InputAction::Transform {
                text: format!("{}!", event.text),
                images: None,
            },
        })
    }

    async fn input_with_host(
        &self,
        event: &InputEvent,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<InputAction> {
        if event.source == InputSource::Extension
            && matches!(
                event.text.as_str(),
                "steering" | "/ask literal\nsecond line"
            )
        {
            assert!(!host.supports_user_messages());
            host.append_usage(fixture_usage("prepared extension input"))
                .await?;
            *self.1.lock().unwrap() = Some(host);
        }
        self.input(event, state).await
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(InputTool)]
    }
}

struct InputTool;

#[async_trait::async_trait]
impl Tool for InputTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "send_input".into(),
            description: "fixture".into(),
            parameters: json!({"type":"object"}),
        }
    }

    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!("the tool needs its session host")
    }

    async fn invoke_with_host(
        &self,
        _: Value,
        _: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        use UserMessageDelivery::{FollowUp, Steer};
        assert!(host.supports_user_messages());
        assert!(host.supports_usage_records());
        host.append_usage(fixture_usage("active input"))
            .await
            .unwrap();
        assert!(
            host.send_user_message(text("missing delivery", None))
                .await
                .unwrap_err()
                .contains("requires")
        );
        for (message, kind) in [
            ("follow-up", FollowUp),
            ("handled", Steer),
            ("steering", Steer),
        ] {
            host.send_user_message(text(message, Some(kind)))
                .await
                .unwrap();
        }
        assert!(
            host.send_user_message(text("invalid after hook", Some(Steer)))
                .await
                .unwrap_err()
                .contains("empty")
        );
        Outcome::Succeeded("sent".into())
    }
}

fn assert_fixture_usage(session: &pi_rs_core::Session, notes: &[&str]) {
    let usage = session
        .records()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::UsageRecorded { record } => Some(record),
            _ => None,
        })
        .collect::<Vec<_>>();
    let expected: Vec<_> = notes.iter().map(|note| fixture_usage(note)).collect();
    assert_eq!(usage, expected.iter().collect::<Vec<_>>());
}

#[tokio::test]
async fn idle_extension_user_input_is_literal_and_persists_as_user_with_images() {
    let model = Arc::new(FixtureModel::default());
    let hook = Arc::new(InputExtension::default());
    let directory = tempfile::tempdir().unwrap();
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hook.clone())
        .unwrap()
        .open(directory.path().join("session.jsonl"))
        .unwrap();
    assert!(
        session
            .extension_command("user-input", "ask", "no host")
            .unwrap_err()
            .to_string()
            .contains("supports user input")
    );
    assert!(
        session
            .invoke_registered_command("ask", "bad")
            .await
            .unwrap_err()
            .to_string()
            .contains("empty")
    );
    assert!(
        session
            .invoke_registered_command("ask", "oversize")
            .await
            .unwrap_err()
            .to_string()
            .contains("journal record exceeds size limit")
    );
    {
        let journal = session.journal().unwrap();
        assert_eq!(journal.extension_states().get("user-input"), None);
        assert!(
            !journal
                .records()
                .iter()
                .any(|entry| matches!(entry.event, Event::UsageRecorded { .. }))
        );
    }
    assert!(model.0.lock().unwrap().is_empty());
    assert_eq!(
        session
            .invoke_registered_command("ask", "literal")
            .await
            .unwrap()
            .as_deref(),
        Some("answer")
    );
    assert_fixture_usage(
        &session.journal().unwrap(),
        &["command input", "prepared extension input"],
    );
    let requests = model.0.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].iter().any(|message| matches!(message,
        Message::UserWithImages { content, images } if content == "/ask literal\nsecond line!" && images == &[image()]
    )));
    let seen = hook.0.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].source, InputSource::Extension);
    assert_eq!(seen[0].streaming_behavior, None);
}

#[tokio::test]
async fn active_extension_user_input_reuses_user_queues_and_input_hooks() {
    let model = Arc::new(FixtureModel(Mutex::default(), true));
    let hook = Arc::new(InputExtension::default());
    let directory = tempfile::tempdir().unwrap();
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hook.clone())
        .unwrap()
        .open(directory.path().join("session.jsonl"))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), session.prompt("start"))
        .await
        .unwrap()
        .unwrap();
    {
        let requests = model.0.lock().unwrap();
        let user_texts = |i: usize| {
            requests[i]
                .iter()
                .filter_map(|message| match message {
                    Message::User { content } => Some(content.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(requests.len(), 3);
        assert_eq!(user_texts(0), ["start!"]);
        assert_eq!(user_texts(1), ["start!", "steering!"]);
        assert_eq!(user_texts(2), ["start!", "steering!", "follow-up!"]);
    }
    let expired = hook.1.lock().unwrap().take().expect("prepared input host");
    assert!(
        expired
            .append_usage(fixture_usage("too late"))
            .await
            .is_err()
    );
    let journal = session.journal().unwrap();
    assert_fixture_usage(&journal, &["active input", "prepared extension input"]);
    let queued = journal
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            Event::InputQueued { input } => Some((input.content.as_str(), input.kind)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        queued,
        [
            ("follow-up!", InputKind::FollowUp),
            ("steering!", InputKind::Steer)
        ]
    );
    let seen = hook.0.lock().unwrap();
    assert_eq!(seen.len(), 5);
    assert!(
        seen[1..]
            .iter()
            .all(|event| event.source == InputSource::Extension
                && event.streaming_behavior.is_some())
    );
}

#[tokio::test]
async fn agent_activity_ends_between_runs_without_lifecycle_hooks() {
    let mut session = pi_rs_core::Session::with_store(pi_rs_core::MemoryStore::default()).unwrap();
    let model = FixtureModel::default();
    let registry = Registry::default();
    let agent = pi_rs_core::Agent {
        model: &model,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "",
        limits: pi_rs_core::Limits::default(),
    };
    let (_inputs, mut queued) = tokio::sync::mpsc::channel(1);
    let cancel = pi_rs_core::CancellationToken::new();
    let activity = Arc::new(Mutex::new(Vec::new()));
    let observed = activity.clone();
    pi_rs_core::with_agent_activity_callback(
        move |active| observed.lock().unwrap().push(active),
        async {
            for input in ["first", "second"] {
                agent
                    .run(
                        &mut session,
                        Some(input.into()),
                        &mut queued,
                        &cancel,
                        &mut |_| {},
                    )
                    .await
                    .unwrap();
            }
        },
    )
    .await;
    assert_eq!(*activity.lock().unwrap(), [true, false, true, false]);
}

#[test]
fn only_opted_in_commands_submit_during_a_run() {
    let mut registry = Registry::default();
    registry
        .register(Arc::new(InputExtension::default()))
        .unwrap();
    assert!(registry.has_active_input_commands());
    assert!(
        registry
            .active_input_command("/ask literal", &Default::default())
            .unwrap()
            .is_none()
    );
    let inputs = registry
        .active_input_command("/followup later", &Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].text, "later");
    assert_eq!(inputs[0].source, InputSource::Extension);
    assert_eq!(inputs[0].streaming_behavior, Some(InputKind::FollowUp));
    assert!(
        registry
            .active_input_command("/followup", &Default::default())
            .is_err()
    );
}
