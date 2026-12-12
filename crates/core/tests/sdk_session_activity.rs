use std::{fmt::Debug, future::Future, pin::Pin, sync::Arc, time::Duration};

use pi_rs_core::{
    AgentBeforeSettle, BeforeAgentStartEvent, BeforeAgentStartResult, BoundaryDecision,
    CompactionTokens, Extension, ExtensionResult, ExtensionState, ImageContent, LifecycleEvent,
    Limits, Message, MessageLifecycleEvent, Model, ModelEvent, ModelRequest, ModelStream, Session,
    SessionBuilder, SessionControl, Usage,
};
use tokio::{sync::Notify, time::timeout};

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn pause(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }

    async fn wait<T: Debug>(&self, operation: Pin<&mut impl Future<Output = T>>) {
        timeout(TIMEOUT, async {
            tokio::select! {
                result = operation => panic!("finished before the expected gate: {result:?}"),
                () = self.entered.notified() => {},
            }
        })
        .await
        .expect("operation did not reach the expected gate");
    }
}

fn assert_status(control: &SessionControl, streaming: bool, compacting: bool) {
    assert_eq!(control.is_streaming().unwrap(), streaming);
    assert_eq!(control.is_compacting().unwrap(), compacting);
    assert_eq!(control.is_idle().unwrap(), !streaming && !compacting);
}

#[derive(Default)]
struct FixtureModel {
    answer: Gate,
    summary: Gate,
}

#[async_trait::async_trait]
impl Model for FixtureModel {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let content = match request.messages.last().unwrap() {
            Message::User { content } | Message::UserWithImages { content, .. } => content,
            _ => panic!("fixture expects a user input or a summary instruction"),
        };
        let text = if content.starts_with("Summarize only this older conversation.") {
            self.summary.pause().await;
            "summary"
        } else {
            if content == "blocked" {
                self.answer.pause().await;
            }
            "answer"
        };
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text(text.into())),
            Ok(ModelEvent::Complete {
                calls: Vec::new(),
                usage: Some(Usage {
                    input_tokens: 12,
                    output_tokens: 2,
                }),
            }),
        ])))
    }
}

#[tokio::test]
async fn control_status_clears_after_completion_drop_and_close() {
    for drop_prompt in [false, true] {
        let model = Arc::new(FixtureModel::default());
        let mut active = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let other = SessionBuilder::new(model.clone(), "fixture")
            .in_memory()
            .unwrap();
        let control = active.controls();
        let records = active.journal().unwrap().records().to_vec();
        let mut original = std::mem::replace(
            &mut *active.journal().unwrap(),
            Session::from_records(records).unwrap(),
        );
        assert_status(&control, false, false);
        {
            let prompt = active.prompt("blocked");
            tokio::pin!(prompt);
            model.answer.wait(prompt.as_mut()).await;
            assert_status(&control, true, false);
            assert_status(&other.controls(), false, false);

            let registry = pi_rs_core::Registry::default();
            let agent = pi_rs_core::Agent {
                model: model.as_ref(),
                model_name: "fixture",
                registry: &registry,
                system_prompt: "",
                limits: Limits::default(),
            };
            let (_input, mut inputs) = tokio::sync::mpsc::channel(1);
            assert_eq!(
                agent
                    .run(
                        &mut original,
                        Some("independent original".into()),
                        &mut inputs,
                        &pi_rs_core::CancellationToken::new(),
                        &mut |_| {},
                    )
                    .await
                    .unwrap(),
                "answer"
            );
            assert_status(&control, true, false);
            if !drop_prompt {
                model.answer.release.notify_one();
                assert_eq!(timeout(TIMEOUT, prompt).await.unwrap().unwrap(), "answer");
            }
        }
        assert_status(&control, false, false);
        active.close().await.unwrap();
        assert!(control.is_streaming().is_err());
        assert!(control.is_idle().is_err());
    }
}

#[tokio::test]
async fn a_direct_agent_run_is_independent_of_the_sdk_controls() {
    let model = Arc::new(FixtureModel::default());
    let session = SessionBuilder::new(model.clone(), "fixture")
        .in_memory()
        .unwrap();
    let control = session.controls();
    let registry = pi_rs_core::Registry::default();
    let agent = pi_rs_core::Agent {
        model: model.as_ref(),
        model_name: "fixture",
        registry: &registry,
        system_prompt: "",
        limits: Limits::default(),
    };
    let mut journal = session.journal().unwrap();
    let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
    let cancel = pi_rs_core::CancellationToken::new();
    let mut observer = |_: pi_rs_core::Notification<'_>| {};
    {
        let prompt = agent.run(
            &mut journal,
            Some("blocked".into()),
            &mut inputs,
            &cancel,
            &mut observer,
        );
        tokio::pin!(prompt);
        model.answer.wait(prompt.as_mut()).await;
        assert_status(&control, false, false);
        model.answer.release.notify_one();
        assert_eq!(timeout(TIMEOUT, prompt).await.unwrap().unwrap(), "answer");
    }

    let summary = agent.summarize(&mut journal, 0, &cancel, &mut observer);
    tokio::pin!(summary);
    model.summary.wait(summary.as_mut()).await;
    assert_status(&control, false, false);
    control.abort_compaction();
    model.summary.release.notify_one();
    timeout(TIMEOUT, summary).await.unwrap().unwrap();
}

#[tokio::test]
async fn manual_and_automatic_compaction_have_distinct_streaming_status() {
    let model = Arc::new(FixtureModel::default());
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .limits(Limits {
            context_window: Some(16_384),
            ..Default::default()
        })
        .in_memory()
        .unwrap();
    session.prompt("first history").await.unwrap();
    session.prompt("second history").await.unwrap();
    let control = session.controls();
    {
        let mut journal = session.journal().unwrap();
        let mut restored = Session::from_records(journal.records().to_vec()).unwrap();
        restored.set_auto_compaction_control(journal.auto_compaction_control());
        *journal = restored;
    }
    {
        let summary = session.summarize(0);
        tokio::pin!(summary);
        model.summary.wait(summary.as_mut()).await;
        assert_status(&control, false, true);
    }
    assert_status(&control, false, false);
    control
        .set_compaction_tokens(CompactionTokens {
            reserve_tokens: Some(16_384),
            keep_recent_tokens: Some(0),
        })
        .unwrap();
    let prompt = session.prompt("blocked");
    tokio::pin!(prompt);
    model.summary.wait(prompt.as_mut()).await;
    assert_status(&control, true, true);
    model.summary.release.notify_one();

    model.answer.wait(prompt.as_mut()).await;
    assert_status(&control, true, false);
    model.answer.release.notify_one();
    timeout(TIMEOUT, prompt).await.unwrap().unwrap();
    assert_status(&control, false, false);
}

#[derive(Default)]
struct BoundaryFixture {
    image_start: Gate,
    preparation: Gate,
    before_settle: Gate,
    settled: Gate,
}

#[async_trait::async_trait]
impl Extension for BoundaryFixture {
    fn id(&self) -> &str {
        "activity-boundaries"
    }

    fn handles_before_agent_start(&self) -> bool {
        true
    }

    async fn before_agent_start(
        &self,
        _: &BeforeAgentStartEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<BeforeAgentStartResult> {
        self.preparation.pause().await;
        Ok(BeforeAgentStartResult::default())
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
                message: Message::UserWithImages { .. },
            }
        ) {
            self.image_start.pause().await;
        }
        Ok(None)
    }

    fn handles_agent_before_settle(&self) -> bool {
        true
    }

    async fn agent_before_settle(
        &self,
        _: &AgentBeforeSettle,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<BoundaryDecision> {
        self.before_settle.pause().await;
        Ok(BoundaryDecision::default())
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        if matches!(event, LifecycleEvent::AgentSettled { .. }) {
            self.settled.pause().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn status_tracks_the_run_through_the_settled_boundary() {
    for with_image in [false, true] {
        let extension = Arc::new(BoundaryFixture::default());
        let mut session = SessionBuilder::new(Arc::new(FixtureModel::default()), "fixture")
            .extension(extension.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        let control = session.controls();
        let prompt = async {
            if with_image {
                let attachment = ImageContent {
                    mime_type: "image/png".into(),
                    data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jV1sAAAAASUVORK5CYII=".into(),
                };
                session
                    .prompt_with_images("finish promptly", vec![attachment])
                    .await
            } else {
                session.prompt("finish promptly").await
            }
        };
        tokio::pin!(prompt);

        if with_image {
            extension.image_start.wait(prompt.as_mut()).await;
            assert_status(&control, true, false);
            extension.image_start.release.notify_one();
        }
        extension.preparation.wait(prompt.as_mut()).await;
        assert_status(&control, true, false);
        extension.preparation.release.notify_one();

        extension.before_settle.wait(prompt.as_mut()).await;
        assert_status(&control, true, false);
        extension.before_settle.release.notify_one();

        extension.settled.wait(prompt.as_mut()).await;
        assert_status(&control, false, false);
        extension.settled.release.notify_one();
        assert_eq!(timeout(TIMEOUT, prompt).await.unwrap().unwrap(), "answer");
    }
}
