use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_rs_core::{
    Error, Event, Extension, ExtensionResult, ExtensionState, ImageContent, InputAction,
    InputEvent, InputKind, InputSource, Message, Model, ModelEvent, ModelRequest, ModelStream,
    QueueMode, SessionBuilder, SessionControl, SessionEvent, SessionQueueSnapshot,
};
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Default)]
struct RecordingInput(Mutex<Vec<InputEvent>>);

#[async_trait::async_trait]
impl Extension for RecordingInput {
    fn id(&self) -> &str {
        "record-input-source"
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
        Ok(if event.text == "handled" {
            InputAction::Handled
        } else {
            InputAction::Transform {
                text: format!("{}!", event.text),
                images: None,
            }
        })
    }
}

struct FixtureModel {
    stall: bool,
}

#[async_trait::async_trait]
impl Model for FixtureModel {
    async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        if self.stall {
            return Ok(Box::pin(futures_util::stream::pending()));
        }
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text("answer".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])))
    }
}

fn image() -> ImageContent {
    ImageContent {
        data: "aW1hZ2U=".into(),
        mime_type: "image/png".into(),
    }
}

#[tokio::test]
async fn sdk_input_source_reaches_direct_prompt_hooks() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("prompts.jsonl");
    let hook = Arc::new(RecordingInput::default());
    let model = Arc::new(FixtureModel { stall: false });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hook.clone())
        .unwrap()
        .open(&path)
        .unwrap();
    let attachment = image();
    session.prompt("legacy").await.unwrap();
    session
        .prompt_with_images("legacy image", vec![attachment.clone()])
        .await
        .unwrap();
    session
        .prompt_with_observer("legacy observer", &mut |_| {})
        .await
        .unwrap();
    let mut events = session.subscribe();
    assert_eq!(
        session
            .prompt_with_source("host", vec![attachment.clone()], InputSource::Interactive)
            .await
            .unwrap(),
        "answer"
    );
    let mut committed = false;
    let mut finished = false;
    while let Ok(event) = events.try_recv() {
        match event {
            SessionEvent::Record(record)
                if matches!(
                    &record.event,
                    Event::UserWithImages { content, images, .. }
                        if content == "host!" && images.as_slice() == std::slice::from_ref(&attachment)
                ) =>
            {
                committed = true
            }
            SessionEvent::RunEnded {
                succeeded: true, ..
            } => {
                assert!(committed);
                finished = true;
            }
            _ => {}
        }
    }
    assert!(finished);
    assert_eq!(
        session
            .prompt_with_source("host text", Vec::new(), InputSource::Rpc)
            .await
            .unwrap(),
        "answer"
    );
    while events.try_recv().is_ok() {}
    let head = session.journal().unwrap().head();
    assert_eq!(
        session
            .prompt_with_source("handled", Vec::new(), InputSource::Rpc)
            .await
            .unwrap(),
        ""
    );
    assert_eq!(session.journal().unwrap().head(), head);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    let messages = session.messages().unwrap();
    assert!(messages.contains(&Message::User {
        content: "host text!".into()
    }));
    session.close().await.unwrap();
    let mut reopened = SessionBuilder::new(model, "fixture").open(path).unwrap();
    assert_eq!(reopened.messages().unwrap(), messages);
    assert!(messages.contains(&Message::UserWithImages {
        content: "host!".into(),
        images: vec![attachment.clone()],
    }));
    reopened.close().await.unwrap();

    let seen = hook.0.lock().unwrap();
    assert_eq!(
        seen.iter().map(|event| event.source).collect::<Vec<_>>(),
        [
            InputSource::Extension,
            InputSource::Extension,
            InputSource::Extension,
            InputSource::Interactive,
            InputSource::Rpc,
            InputSource::Rpc,
        ]
    );
    assert!(seen.iter().all(|event| event.streaming_behavior.is_none()));
    assert_eq!(seen[1].images.as_slice(), std::slice::from_ref(&attachment));
    assert_eq!(seen[3].images, [attachment]);
}

async fn submit_queue(control: &SessionControl) -> [Uuid; 4] {
    let old_steer = control.steer("old steer").await.unwrap();
    let old_follow_up = control
        .follow_up_with_images("old follow-up", vec![image()])
        .await
        .unwrap();
    let steer = control
        .steer_with_source("new steer", vec![image()], InputSource::Interactive)
        .await
        .unwrap();
    let follow_up = control
        .follow_up_with_source("new follow-up", Vec::new(), InputSource::Rpc)
        .await
        .unwrap();
    control
        .follow_up_with_source("handled", Vec::new(), InputSource::Interactive)
        .await
        .unwrap();
    [old_steer, old_follow_up, steer, follow_up]
}

fn assert_queue_publications(
    events: &mut broadcast::Receiver<SessionEvent>,
    snapshot: &SessionQueueSnapshot,
    active: bool,
) {
    let mut committed = Vec::new();
    let mut published = 0;
    while let Ok(event) = events.try_recv() {
        match event {
            SessionEvent::Record(record) => match &record.event {
                Event::InputQueued { input } => committed.push(input.id),
                Event::InputQueuedWithImages { input } => committed.push(input.input.id),
                _ => {}
            },
            SessionEvent::QueueUpdated {
                steering,
                follow_up,
            } => {
                published += 1;
                assert_eq!(published, committed.len());
                let texts = |kind| {
                    snapshot.inputs[..published]
                        .iter()
                        .filter(|message| message.input.kind == kind)
                        .map(|message| message.input.content.clone())
                        .collect::<Vec<_>>()
                };
                assert_eq!(steering, texts(InputKind::Steer));
                assert_eq!(follow_up, texts(InputKind::FollowUp));
            }
            _ => {}
        }
    }
    // The idle control drain publishes committed records. The active run
    // also reports the queue after each commit.
    assert_eq!(published, if active { snapshot.inputs.len() } else { 0 });
    assert_eq!(
        committed,
        snapshot
            .inputs
            .iter()
            .map(|input| input.input.id)
            .collect::<Vec<_>>()
    );
}

async fn check_queue_source(active: bool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("queue.jsonl");
    let hook = Arc::new(RecordingInput::default());
    let model = Arc::new(FixtureModel { stall: active });
    let mut session = SessionBuilder::new(model.clone(), "fixture")
        .extension(hook.clone())
        .unwrap()
        .open(&path)
        .unwrap();
    session
        .set_queue_mode(InputKind::Steer, QueueMode::All)
        .unwrap();
    session
        .set_queue_mode(InputKind::FollowUp, QueueMode::OneAtATime)
        .unwrap();
    let control = session.controls();
    let mut events = session.subscribe();
    let ids = if active {
        let mut started = session.subscribe();
        let submit = async {
            while !matches!(started.recv().await.unwrap(), SessionEvent::Request(_)) {}
            let ids = submit_queue(&control).await;
            // The acknowledged control passes through the same channel after the inputs.
            control
                .set_queue_mode(InputKind::FollowUp, QueueMode::OneAtATime)
                .await
                .unwrap();
            assert_eq!(control.queue_snapshot().unwrap().inputs.len(), ids.len());
            control.abort();
            ids
        };
        // Keep both SDK futures out of the nested join and timeout frames on
        // the default test-thread stack.
        let prompt = Box::pin(session.prompt("start"));
        let submit = Box::pin(submit);
        let (result, ids) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(prompt, submit)
        })
        .await
        .expect("active queue did not finish");
        assert!(matches!(result, Err(Error::Cancelled)));
        ids
    } else {
        submit_queue(&control).await
    };
    let snapshot = control.queue_snapshot().unwrap();
    assert_eq!(snapshot.steering_mode, QueueMode::All);
    assert_eq!(snapshot.follow_up_mode, QueueMode::OneAtATime);
    let expected = [
        ("old steer!", InputKind::Steer, vec![]),
        ("old follow-up!", InputKind::FollowUp, vec![image()]),
        ("new steer!", InputKind::Steer, vec![image()]),
        ("new follow-up!", InputKind::FollowUp, vec![]),
    ];
    assert_eq!(snapshot.inputs.len(), expected.len());
    for ((message, id), (text, kind, images)) in snapshot.inputs.iter().zip(ids).zip(expected) {
        assert_eq!(message.input.id, id);
        assert_eq!(message.input.content, text);
        assert_eq!(message.input.kind, kind);
        assert_eq!(message.images, images);
    }
    assert_queue_publications(&mut events, &snapshot, active);
    session.close().await.unwrap();
    let mut reopened = SessionBuilder::new(model, "fixture").open(path).unwrap();
    assert_eq!(reopened.queue_snapshot().unwrap(), snapshot);
    reopened.close().await.unwrap();

    let seen = hook.0.lock().unwrap();
    let queued = if active {
        assert_eq!(seen[0].source, InputSource::Extension);
        assert_eq!(seen[0].streaming_behavior, None);
        &seen[1..]
    } else {
        &seen[..]
    };
    assert_eq!(
        queued
            .iter()
            .map(|event| (event.source, event.streaming_behavior))
            .collect::<Vec<_>>(),
        [
            (InputSource::Extension, active.then_some(InputKind::Steer)),
            (
                InputSource::Extension,
                active.then_some(InputKind::FollowUp)
            ),
            (InputSource::Interactive, active.then_some(InputKind::Steer)),
            (InputSource::Rpc, active.then_some(InputKind::FollowUp)),
            (
                InputSource::Interactive,
                active.then_some(InputKind::FollowUp)
            ),
        ]
    );
    assert_eq!(queued[1].images, [image()]);
    assert_eq!(queued[2].images, [image()]);
}

#[tokio::test]
async fn sdk_input_source_reaches_idle_queue_hooks() {
    check_queue_source(false).await;
}

#[tokio::test]
async fn sdk_input_source_reaches_active_queue_hooks() {
    check_queue_source(true).await;
}
