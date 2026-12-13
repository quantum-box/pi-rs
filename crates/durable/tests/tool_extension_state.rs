//! The ordinary adapter must keep ToolReply.state out of the model and commit
//! it with the task result. Use a real scheduler, task driver and SQLite store.
use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{
    Error, ExtensionState, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool,
    ToolCall, ToolContext, ToolHost, ToolReply, ToolSpec,
};
use pi_rs_durable::{
    async_task_tool::{
        ReplaySafeAuthorization, StatefulToolRegistration,
        register_conversation_replay_safe_tool_with_state,
    },
    recovery::UncertainPolicy,
    runtime::{Config, Options, Scheduler},
    task_driver::Driver,
    task_scheduler::Registry,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(20);
struct UseTool;
#[async_trait]
impl Model for UseTool {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
        assert!(
            !serde_json::to_string(&request.messages)
                .unwrap()
                .contains("private value")
        );
        let calls = match request.messages.last() {
            Some(Message::User { content }) => vec![ToolCall {
                id: format!("call-{}", request.messages.len()),
                name: "counter".into(),
                arguments: json!({"command":content}).to_string(),
            }],
            _ => vec![],
        };
        Ok(stream::iter([Ok(ModelEvent::Complete { calls, usage: None })]).boxed())
    }
}

struct Counter {
    name: &'static str,
    entered: Semaphore,
    release: Semaphore,
    invocations: AtomicUsize,
}

impl Counter {
    fn new() -> Arc<Self> {
        Self::named("counter")
    }
    fn named(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            invocations: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl Tool for Counter {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: String::new(),
            parameters: json!({"type":"object","required":["command"]}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        panic!("expected invoke_transaction")
    }
    async fn invoke_transaction(
        &self,
        args: Value,
        context: ToolContext,
        state: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        let call = self.invocations.fetch_add(1, Ordering::SeqCst);
        let n = state.map_or(0, |s| {
            assert_eq!(s.version, 7);
            s.data["count"].as_u64().unwrap()
        }) + 1;
        assert!(host.supports_progress());
        host.report_progress(json!({"content":[{"type":"text","text":"updating"}]}))
            .await
            .unwrap();
        let command = args["command"].as_str().unwrap();
        if command == "with-child" {
            let outcome = host
                .call_with_key(
                    "named",
                    "child",
                    json!({"command":"increment"}),
                    context.cancellation.child_token(),
                )
                .await;
            assert_eq!(outcome, Outcome::Succeeded("result 1".into()));
        }
        if matches!(command, "pause" | "with-child") && call == 0 {
            self.entered.add_permits(1);
            tokio::select! {
                permit=self.release.acquire()=>permit.unwrap().forget(),
                _=context.cancellation.cancelled()=>{}
            }
        }
        let outcome = match command {
            "unknown" => Outcome::Unknown("unconfirmed".into()),
            "pending" => Outcome::Pending {
                reference: "pending".into(),
            },
            _ => Outcome::Succeeded(format!("result {n}")),
        };
        let state = match command {
            "unchanged" => None,
            "oversized" => Some(ExtensionState {
                version: 7,
                data: json!({"count":n,"value":"\n".repeat(33*1024)}),
            }),
            _ => Some(ExtensionState {
                version: 7,
                data: json!({"count":n,"value":"private value"}),
            }),
        };
        ToolReply { outcome, state }
    }
}

fn start(
    path: &Path,
    counter: Arc<Counter>,
    version: u32,
) -> (Scheduler, Driver, StatefulToolRegistration) {
    let mut registry = Registry::default();
    let registration = register_conversation_replay_safe_tool_with_state(
        &mut registry,
        counter,
        "stateful-counter",
        version,
        vec![],
        Duration::from_secs(5),
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let scheduler = Scheduler::open(
        path,
        Options {
            model: Arc::new(UseTool),
            tools: vec![registration.tool().register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
    )
    .unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    (scheduler, driver, registration)
}
fn create(scheduler: &mut Scheduler) -> Uuid {
    scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 10,
        })
        .unwrap()
}
async fn finish(scheduler: &mut Scheduler, id: Uuid) {
    tokio::time::timeout(TIMEOUT, scheduler.wait(id))
        .await
        .expect("tool completion")
        .unwrap();
}
async fn run(scheduler: &mut Scheduler, id: Uuid, command: &str, expected: u64) {
    scheduler.submit(id, None, command.into()).unwrap();
    finish(scheduler, id).await;
    let state = scheduler.conversation(id).unwrap();
    let output = state.messages.iter().rev().find_map(|m| match m {
        Message::Tool { content, .. } => Some(content),
        _ => None,
    });
    assert_eq!(output, Some(&format!("result {expected}")));
    assert!(
        !serde_json::to_string(&state.messages)
            .unwrap()
            .contains("private value")
    );
}
fn check(scheduler: &Scheduler, reg: &StatefulToolRegistration, id: Uuid, n: u64) {
    let doc = scheduler
        .document(&reg.address(id))
        .unwrap()
        .expect("saved state");
    assert_eq!(
        Value::Object(doc.value),
        json!({"version":7,"data":{"count":n,"value":"private value"}})
    );
}

#[tokio::test]
async fn state_reopens_forks_and_stays_out_of_model_messages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (mut scheduler, driver, reg) = start(&path, Counter::new(), 1);
    let id = create(&mut scheduler);
    run(&mut scheduler, id, "first", 1).await;
    check(&scheduler, &reg, id, 1);
    check_receipt(&path, "result 1", &reg.address(id));
    let fork = scheduler.fork(id).unwrap();
    check(&scheduler, &reg, fork, 1);
    run(&mut scheduler, id, "unchanged", 2).await;
    check(&scheduler, &reg, id, 1);
    run(&mut scheduler, id, "second", 2).await;
    check(&scheduler, &reg, id, 2);
    check(&scheduler, &reg, fork, 1);
    let original = reg.address(id);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    let (mut scheduler, driver, reg) = start(&path, Counter::new(), 1);
    assert_eq!(original, reg.address(id));
    run(&mut scheduler, id, "again", 3).await;
    run(&mut scheduler, fork, "branch", 2).await;
    check(&scheduler, &reg, id, 3);
    check(&scheduler, &reg, fork, 2);
    let other = create(&mut scheduler);
    run(&mut scheduler, other, "fresh", 1).await;
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    let (mut scheduler, driver, reg) = start(&path, Counter::new(), 2);
    assert_ne!(original, reg.address(id));
    run(&mut scheduler, id, "new registration", 1).await;
    assert_eq!(
        scheduler.document(&original).unwrap().unwrap().value["data"]["count"],
        3
    );
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_state_is_never_visible_on_abort() {
    let dir = tempfile::tempdir().unwrap();
    let counter = Counter::new();
    let (mut scheduler, driver, reg) = start(&dir.path().join("db"), counter.clone(), 1);
    let id = create(&mut scheduler);
    scheduler.submit(id, None, "pause".into()).unwrap();
    tokio::time::timeout(TIMEOUT, counter.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(scheduler.document(&reg.address(id)).unwrap().is_none());
    scheduler.abort(id).unwrap();
    counter.release.add_permits(1);
    finish(&mut scheduler, id).await;
    driver.shutdown().unwrap();
    assert!(scheduler.document(&reg.address(id)).unwrap().is_none());
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_update_cannot_be_overwritten_by_an_old_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let counter = Counter::new();
    let mut registry = Registry::default();
    let child_counter = Counter::named("child");
    let child = register_conversation_replay_safe_tool_with_state(
        &mut registry,
        child_counter.clone(),
        "stateful-child",
        1,
        vec![],
        TIMEOUT,
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let reg = register_conversation_replay_safe_tool_with_state(
        &mut registry,
        counter.clone(),
        "stateful-parent",
        1,
        vec![child.tool().clone()],
        TIMEOUT,
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let mut scheduler = Scheduler::open(
        &path,
        Options {
            model: Arc::new(UseTool),
            tools: vec![reg.tool().register(), child.tool().register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
    )
    .unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = create(&mut scheduler);
    scheduler.submit(id, None, "with-child".into()).unwrap();
    tokio::time::timeout(TIMEOUT, counter.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    check(&scheduler, &child, id, 1);
    assert!(scheduler.document(&reg.address(id)).unwrap().is_none());
    check_receipt(&path, "result 1", &child.address(id));
    let mut tx = pi_rs_durable::document::Transaction::new();
    tx.put(
        &reg.address(id),
        durable_store::Expected::Missing,
        json!({"version":7,"data":{"count":40}})
            .as_object()
            .unwrap(),
    )
    .unwrap();
    tx.commit(&durable_store::Store::open(&path).unwrap())
        .unwrap();
    counter.release.add_permits(1);
    finish(&mut scheduler, id).await;
    check(&scheduler, &reg, id, 41);
    assert_eq!(counter.invocations.load(Ordering::SeqCst), 2);
    assert_eq!(child_counter.invocations.load(Ordering::SeqCst), 1);
    check(&scheduler, &child, id, 1);
    check_receipt(&path, "result 41", &reg.address(id));
    let state = scheduler.conversation(id).unwrap();
    let tools: Vec<_> = state
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::Tool { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(tools, ["result 41"]);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_or_uncertain_replies_do_not_publish_state() {
    for command in ["oversized", "unknown", "pending"] {
        let dir = tempfile::tempdir().unwrap();
        let counter = Counter::new();
        let (mut scheduler, driver, reg) = start(&dir.path().join("db"), counter.clone(), 1);
        let id = create(&mut scheduler);
        scheduler.submit(id, None, command.into()).unwrap();
        finish(&mut scheduler, id).await;
        assert!(counter.invocations.load(Ordering::SeqCst) > 0);
        assert!(scheduler.document(&reg.address(id)).unwrap().is_none());
        assert!(
            !scheduler
                .conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|m| matches!(m,Message::Tool{content,..} if content=="result 1"))
        );
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_saved_state_is_preserved_without_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let counter = Counter::new();
    let (mut scheduler, driver, reg) = start(&path, counter.clone(), 1);
    let id = create(&mut scheduler);
    let address = reg.address(id);
    // A newer schema might be readable as ExtensionState while dropping fields.
    let future = json!({"version":7,"data":{"count":3},"future":"private value"});
    let mut tx = pi_rs_durable::document::Transaction::new();
    tx.put(
        &address,
        durable_store::Expected::Missing,
        future.as_object().unwrap(),
    )
    .unwrap();
    tx.commit(&durable_store::Store::open(&path).unwrap())
        .unwrap();
    let before = scheduler.document(&address).unwrap().unwrap();
    scheduler.submit(id, None, "unchanged".into()).unwrap();
    finish(&mut scheduler, id).await;
    driver.shutdown().unwrap();
    assert_eq!(counter.invocations.load(Ordering::SeqCst), 0);
    let after = scheduler.document(&address).unwrap().unwrap();
    assert_eq!(after.version, before.version);
    assert_eq!(Value::Object(after.value), future);
    assert!(
        !serde_json::to_string(&scheduler.conversation(id).unwrap().messages)
            .unwrap()
            .contains("private value")
    );
    scheduler.shutdown().await.unwrap();
}

fn check_receipt(path: &Path, output: &str, address: &pi_rs_durable::document::Address) {
    let store = durable_store::Store::open(path).unwrap();
    let key = [
        b"durable/document/".as_slice(),
        serde_json::to_vec(&[&address.scope, &address.name, &address.key])
            .unwrap()
            .as_slice(),
    ]
    .concat();
    let doc = store.get(&key).unwrap().unwrap();
    let sequence = store
        .commit_for_version(&key, doc.version)
        .unwrap()
        .unwrap();
    let results: Vec<_> = store
        .list(b"durable/replay-safe-async/")
        .unwrap()
        .into_iter()
        .filter(|(k, v)| {
            k.ends_with(b"/intent/result")
                && serde_json::from_slice::<pi_rs_durable::async_task_tool::DurableToolStep>(
                    &v.value,
                )
                .unwrap()
                    == pi_rs_durable::async_task_tool::DurableToolStep::Complete(
                        Outcome::Succeeded(output.to_owned()),
                    )
        })
        .map(|(k, v)| store.commit_for_version(&k, v.version).unwrap().unwrap())
        .collect();
    assert_eq!(
        results,
        [sequence],
        "result and replacement must share a commit"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn process_exit_during_tool_or_after_result_reopens_once() {
    const ENV: &str = "PI_TEST_CHECKPOINTABLE_EXTENSION_STATE";
    const CUT: &str = "PI_TEST_CHECKPOINTABLE_EXIT_BEFORE_RESULT";
    if let Some(root) = std::env::var_os(ENV) {
        let root = Path::new(&root);
        let counter = Counter::new();
        let (mut scheduler, _driver, reg) = start(&root.join("db"), counter.clone(), 1);
        let id = create(&mut scheduler);
        std::fs::write(root.join("id"), id.to_string()).unwrap();
        scheduler.submit(id, None, "pause".into()).unwrap();
        tokio::time::timeout(TIMEOUT, counter.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        // Keep the conversation on this thread. Only the task driver can
        // advance between releasing the tool and the parent's hard kill.
        if std::env::var_os(CUT).is_none() {
            counter.release.add_permits(1);
            let deadline = std::time::Instant::now() + TIMEOUT;
            while scheduler.document(&reg.address(id)).unwrap().is_none() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "task result not committed"
                );
                std::thread::sleep(Duration::from_millis(8));
            }
            check(&scheduler, &reg, id, 1);
            check_receipt(&root.join("db"), "result 1", &reg.address(id));
        } else {
            assert!(scheduler.document(&reg.address(id)).unwrap().is_none());
        }
        assert!(
            !scheduler
                .conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { .. }))
        );
        std::fs::File::create(root.join("ready")).unwrap();
        loop {
            std::thread::park();
        }
    }
    for before in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "process_exit_during_tool_or_after_result_reopens_once",
            ])
            .env(ENV, dir.path())
            .env_remove(CUT);
        if before {
            command.env(CUT, "1");
        }
        let mut child = command.kill_on_drop(true).spawn().unwrap();
        let ready = tokio::time::timeout(TIMEOUT + TIMEOUT, async {
            while !dir.path().join("ready").exists() {
                if let Some(status) = child.try_wait().unwrap() {
                    panic!("worker exited before checkpoint: {status}");
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await;
        child.kill().await.unwrap();
        ready.expect("worker checkpoint");
        let id = std::fs::read_to_string(dir.path().join("id"))
            .unwrap()
            .parse()
            .unwrap();
        let counter = Counter::new();
        counter.release.add_permits(1);
        let (mut scheduler, driver, reg) = start(&path, counter.clone(), 1);
        if before {
            assert!(scheduler.document(&reg.address(id)).unwrap().is_none());
        } else {
            check(&scheduler, &reg, id, 1);
        }
        scheduler.schedule(id);
        finish(&mut scheduler, id).await;
        check(&scheduler, &reg, id, 1);
        check_receipt(&path, "result 1", &reg.address(id));
        assert_eq!(
            counter.invocations.load(Ordering::SeqCst),
            usize::from(before)
        );
        run(&mut scheduler, id, "next", 2).await;
        check(&scheduler, &reg, id, 2);
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
    }
}
