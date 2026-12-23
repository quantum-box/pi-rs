//! A conversation whose tool call was aborted or cut off can go on.

use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{
    Error, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool, ToolCall,
    ToolContext, ToolSpec,
};
use pi_rs_durable::{
    recovery::{ReplayPolicy, UncertainPolicy},
    runtime::{Config, Options, RegisteredTool, Scheduler, Status},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

struct CallsOnce;
#[async_trait]
impl Model for CallsOnce {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
        let calls = if matches!(request.messages.last(), Some(Message::User { content }) if content == "run it")
        {
            vec![ToolCall {
                id: "call".into(),
                name: "hang".into(),
                arguments: "{}".into(),
            }]
        } else {
            vec![]
        };
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("ok".into())),
            Ok(ModelEvent::Complete { calls, usage: None }),
        ])
        .boxed())
    }
}

struct Hang {
    started: Semaphore,
    runs: AtomicUsize,
}
#[async_trait]
impl Tool for Hang {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "hang".into(),
            description: "hang".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        std::future::pending().await
    }
}

fn options(tool: Arc<Hang>, uncertain_policy: UncertainPolicy) -> Options {
    Options {
        model: Arc::new(CallsOnce),
        tools: vec![RegisteredTool {
            tool,
            replay: ReplayPolicy::Unsafe,
        }],
        restart_limit: 3,
        max_turns: 5,
        uncertain_policy,
    }
}

async fn wait(scheduler: &mut Scheduler, id: uuid::Uuid) {
    tokio::time::timeout(Duration::from_secs(10), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
}

/// Leave a conversation inside the tool call: aborted, or cut off by shutdown.
async fn interrupt(
    path: &std::path::Path,
    tool: Arc<Hang>,
    policy: UncertainPolicy,
    abort: bool,
) -> uuid::Uuid {
    let mut scheduler = Scheduler::open(path, options(tool.clone(), policy)).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "run it".into()).unwrap();
    tool.started.acquire().await.unwrap().forget();
    if abort {
        // A strict host ends up blocked, which `abort_and_wait` reports as an
        // error, so abort and wait separately.
        scheduler.abort(id).unwrap();
        wait(&mut scheduler, id).await;
    }
    scheduler.shutdown().await.unwrap();
    id
}

/// Reopen with the default policy and check that the next question is answered.
async fn continues(path: &std::path::Path, tool: Arc<Hang>, id: uuid::Uuid) {
    let mut scheduler = Scheduler::open(
        path,
        options(tool.clone(), UncertainPolicy::InterruptedResult),
    )
    .unwrap();
    wait(&mut scheduler, id).await;
    let next = scheduler.submit(id, None, "next question".into()).unwrap();
    wait(&mut scheduler, id).await;
    let state = scheduler.conversation(id).unwrap();
    let submission = state.submissions.iter().find(|s| s.id == next).unwrap();
    assert!(
        matches!(submission.status, Status::Done { .. }),
        "{:?}",
        submission.status
    );
    assert!(state.messages.iter().any(|message| matches!(
        message,
        Message::Tool { content, .. } if content.contains("may have partially run")
    )));
    assert_eq!(tool.runs.load(Ordering::SeqCst), 1);
    scheduler.shutdown().await.unwrap();
}

async fn check(saved_with: UncertainPolicy, abort: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(Hang {
        started: Semaphore::new(0),
        runs: AtomicUsize::new(0),
    });
    let id = interrupt(&path, tool.clone(), saved_with, abort).await;
    continues(&path, tool, id).await;
}

#[tokio::test]
async fn abort_settles_the_call() {
    check(UncertainPolicy::InterruptedResult, true).await;
}

#[tokio::test]
async fn a_cut_off_call_is_settled_on_reopen() {
    check(UncertainPolicy::InterruptedResult, false).await;
}

#[tokio::test]
async fn a_saved_abort_block_is_closed_on_reopen() {
    check(UncertainPolicy::RequireReconciliation, true).await;
}

#[tokio::test]
async fn a_saved_restart_block_is_closed_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let tool = Arc::new(Hang {
        started: Semaphore::new(0),
        runs: AtomicUsize::new(0),
    });
    let id = interrupt(
        &path,
        tool.clone(),
        UncertainPolicy::RequireReconciliation,
        false,
    )
    .await;
    // A strict host turns the cut-off call into a saved block, and keeps it.
    let scheduler = Scheduler::open(
        &path,
        options(tool.clone(), UncertainPolicy::RequireReconciliation),
    )
    .unwrap();
    assert!(
        !scheduler
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|message| matches!(message, Message::Tool { .. }))
    );
    scheduler.shutdown().await.unwrap();
    continues(&path, tool, id).await;
}
