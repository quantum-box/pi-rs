use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{
    Error, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool, ToolCall,
    ToolContext, ToolSpec,
};
use pi_rs_durable::task::TaskState;
use pi_rs_durable::{
    async_task_tool::{
        AsyncTaskCall, AsyncTaskResult, DurableAsyncTool, DurableTaskHost, DurableToolProgress,
        DurableToolResume, DurableToolStep, DurableWait, ReplaySafeAuthorization,
        ReplaySafeConversationHooksAuthorization, UnsafeDurableAuthorization,
        register_conversation_replay_safe_durable_tool,
        register_conversation_replay_safe_durable_tool_with_selected_hooks,
        register_conversation_unsafe_durable_tool,
    },
    extension::{self, Context, Extension, ExtensionIdentity, Hook, ToolBlockResult},
    recovery::UncertainPolicy,
    runtime::{Config, Options, Scheduler},
    task_scheduler::Registry,
};
use serde_json::{Value, json};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

#[derive(Clone)]
enum LiveChildrenControl {
    Normal,
    CountSubjects(Arc<std::sync::atomic::AtomicUsize>),
    InitialRestore(Arc<std::sync::atomic::AtomicUsize>),
    RestartLimit {
        pause_subject: bool,
        park_before_retry: bool,
    },
    HoldAfterUnsafeReceipt,
    HoldDuringReceiptRecovery,
    ExpectUnsafeReceipt,
    FailParent,
    FailParentDuringAfter,
    ObserveAfterSubject(AfterSubjectChild),
    FinishParentWithCancellation,
    ParkGrandchildren,
    ParkChildren {
        park_parent: bool,
    },
    #[cfg(feature = "test-hooks")]
    PausePreparation {
        reached: Arc<tokio::sync::Semaphore>,
        resume: Arc<tokio::sync::Semaphore>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AfterSubjectChild {
    Leaf,
    CompleteAfterAdmission,
    ParkAfterAdmission,
}

struct LiveChildrenTool {
    control: LiveChildrenControl,
    name: &'static str,
    entered: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
    journal: Option<std::path::PathBuf>,
    hold_after_results: bool,
    expect_uncertain_child: bool,
    expected_outputs: [String; 2],
}

#[async_trait]
impl Tool for LiveChildrenTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }

    async fn prepare_arguments(&self, mut arguments: Value) -> pi_rs_core::ExtensionResult<Value> {
        if self.name == "leaf" {
            if matches!(
                self.control,
                LiveChildrenControl::InitialRestore(_) | LiveChildrenControl::RestartLimit { .. }
            ) && arguments["value"] == "left"
                && let Some(dir) = &self.journal
            {
                std::fs::write(dir.join("left-preparing"), b"ready").unwrap();
                std::future::pending::<()>().await;
            }
            arguments["path"] = json!("normalized/path");
            #[cfg(feature = "test-hooks")]
            if let LiveChildrenControl::PausePreparation { reached, resume } = &self.control {
                reached.add_permits(1);
                resume.acquire().await.unwrap().forget();
            }
        }
        Ok(arguments)
    }

    fn nested_call_subject(
        &self,
        arguments: &Value,
    ) -> pi_rs_core::ExtensionResult<Option<serde_json::Map<String, Value>>> {
        if matches!(self.name, "middle" | "grandchild") {
            return Ok(None);
        }
        assert_eq!(self.name, "leaf");
        if let LiveChildrenControl::RestartLimit { pause_subject, .. } = &self.control {
            use std::io::Write;
            let value = arguments["value"].as_str().unwrap();
            let journal = self.journal.as_ref().unwrap();
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(journal.join(format!("subject-{value}")))
                .unwrap()
                .write_all(b"x")
                .unwrap();
            if *pause_subject {
                loop {
                    std::thread::park();
                }
            }
        }
        if matches!(self.control, LiveChildrenControl::HoldAfterUnsafeReceipt) {
            // The executor captures the unsafe receipt before computing the
            // subject or staging the task result.
            let value = arguments["value"].as_str().unwrap();
            let journal = self.journal.as_ref().unwrap();
            std::fs::write(journal.join(format!("receipt-{value}")), b"ready").unwrap();
            loop {
                std::thread::park();
            }
        }
        if matches!(self.control, LiveChildrenControl::HoldDuringReceiptRecovery)
            && arguments["value"] == "left"
        {
            let journal = self.journal.as_ref().unwrap();
            std::fs::write(journal.join("recovery-subject"), b"ready").unwrap();
            loop {
                std::thread::park();
            }
        }
        if let LiveChildrenControl::CountSubjects(calls)
        | LiveChildrenControl::InitialRestore(calls) = &self.control
        {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        match arguments["path"].as_str() {
            Some("normalized/path") if arguments["value"] == "left" => {
                Err("leaf subject unavailable".into())
            }
            Some(path) => Ok(Some(serde_json::Map::from_iter([(
                "path".into(),
                json!(path),
            )]))),
            None => Err("missing normalized path".into()),
        }
    }

    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        panic!("ordinary invoke")
    }
}

#[async_trait]
impl DurableAsyncTool for LiveChildrenTool {
    async fn execute_durable(
        &self,
        args: Value,
        context: ToolContext,
        resume: DurableToolResume,
        host: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        if self.name == "grandchild" {
            if matches!(
                self.control,
                LiveChildrenControl::ObserveAfterSubject(AfterSubjectChild::ParkAfterAdmission)
            ) {
                context.cancellation.cancelled().await;
                return Err("aborted grandchild".into());
            }
            return Ok(DurableToolStep::Complete(Outcome::Succeeded("done".into())));
        }
        if self.name == "leaf" {
            if matches!(
                self.control,
                LiveChildrenControl::RestartLimit {
                    park_before_retry: true,
                    ..
                }
            ) && resume.checkpoint.is_none()
            {
                return Ok(DurableToolStep::Park {
                    checkpoint: json!("before interrupted wake"),
                    wait: DurableWait::RegistryChange {
                        observed: host.registry_epoch()?,
                        until_millis: 0,
                    },
                });
            }
            if matches!(self.control, LiveChildrenControl::ParkChildren { .. }) {
                let parked_again = resume.checkpoint.is_some();
                let until_millis = if parked_again {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as i64
                        + 60_000
                } else {
                    0
                };
                return Ok(DurableToolStep::Park {
                    checkpoint: json!({"parked_again": parked_again}),
                    wait: DurableWait::RegistryChange {
                        observed: host.registry_epoch()?,
                        until_millis,
                    },
                });
            }
            if let Some(dir) = &self.journal {
                use std::io::Write;
                let value = args["value"].as_str().unwrap();
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join(value))
                    .unwrap()
                    .write_all(b"x")
                    .unwrap();
            }
            if !matches!(self.control, LiveChildrenControl::FailParentDuringAfter) {
                self.entered.add_permits(1);
                tokio::select! {
                    _ = context.cancellation.cancelled() => return Err("aborted child".into()),
                    permit = self.release.acquire() => permit.unwrap().forget(),
                }
            }
            if let LiveChildrenControl::ObserveAfterSubject(mode) = &self.control
                && *mode != AfterSubjectChild::Leaf
            {
                let grandchild = host
                    .start_child_now("grandchild", "grandchild", json!({}))
                    .await?;
                if *mode == AfterSubjectChild::ParkAfterAdmission {
                    return Ok(DurableToolStep::Park {
                        checkpoint: json!("waiting for grandchild"),
                        wait: DurableWait::All(vec![grandchild]),
                    });
                }
            }
            return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                args["value"].as_str().unwrap().into(),
            )));
        }
        if matches!(self.control, LiveChildrenControl::ObserveAfterSubject(_)) {
            if let Some(checkpoint) = resume.checkpoint {
                let child: AsyncTaskCall =
                    serde_json::from_value(checkpoint).map_err(|error| error.to_string())?;
                let result = match host.child_result(&child).await? {
                    Some(AsyncTaskResult::Rich(result)) if result.extra["isError"] == false => {
                        "succeeded".into()
                    }
                    Some(AsyncTaskResult::Failed(reason)) => reason,
                    Some(AsyncTaskResult::Cancelled) => "cancelled".into(),
                    other => panic!("unexpected child result: {other:?}"),
                };
                let observation = json!({
                    "result": result,
                    "subject": host.child_subject(&child).await?,
                });
                std::fs::write(
                    self.journal.as_ref().unwrap().join("parent-observation"),
                    serde_json::to_vec(&observation).unwrap(),
                )
                .unwrap();
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    "observed".into(),
                )));
            }
            let child = host
                .start_child("right", "leaf", json!({"value":"right"}))
                .await?;
            return Ok(DurableToolStep::Park {
                checkpoint: serde_json::to_value(&child).unwrap(),
                wait: DurableWait::All(vec![child]),
            });
        }
        if self.name == "middle" {
            let left = host
                .start_child("left", "leaf", json!({"value":"left"}))
                .await?;
            let right = host
                .start_child("right", "leaf", json!({"value":"right"}))
                .await?;
            return Ok(DurableToolStep::Park {
                checkpoint: json!({"waiting_on_children": true}),
                wait: DurableWait::All(vec![left, right]),
            });
        }
        if let Some(dir) = &self.journal {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("parent-effects"))
                .unwrap()
                .write_all(b"x")
                .unwrap();
        }
        if matches!(self.control, LiveChildrenControl::ParkGrandchildren) {
            host.start_child_now("middle", "middle", json!({})).await?;
            return std::future::pending().await;
        }
        if matches!(
            self.control,
            LiveChildrenControl::ParkChildren { park_parent: true }
                | LiveChildrenControl::InitialRestore(_)
                | LiveChildrenControl::RestartLimit { .. }
        ) {
            if resume.checkpoint.is_some() {
                return Ok(DurableToolStep::Complete(Outcome::Succeeded("done".into())));
            }
            let left = host
                .start_child("left", "leaf", json!({"value":"left"}))
                .await?;
            let right = host
                .start_child("right", "leaf", json!({"value":"right"}))
                .await?;
            return Ok(DurableToolStep::Park {
                checkpoint: json!({"waiting_on_children": true}),
                wait: DurableWait::All(vec![left, right]),
            });
        }
        let (left, right) = tokio::try_join!(
            host.start_child_now("left", "leaf", json!({"value":"left"})),
            host.start_child_now("right", "leaf", json!({"value":"right"})),
        )?;
        let duplicate = host
            .start_child_now("left", "leaf", json!({"value":"left"}))
            .await?;
        assert_eq!(duplicate.task_id(), left.task_id());
        assert!(
            host.start_child_now("left", "leaf", json!({"value":"changed"}))
                .await
                .is_err()
        );
        if matches!(
            self.control,
            LiveChildrenControl::FailParent
                | LiveChildrenControl::FailParentDuringAfter
                | LiveChildrenControl::FinishParentWithCancellation
        ) {
            self.entered.acquire_many(2).await.unwrap().forget();
            if matches!(
                self.control,
                LiveChildrenControl::FinishParentWithCancellation
            ) {
                host.cancel_code_mode_children_on_completion().await?;
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    "parent finished while children were running".into(),
                )));
            }
            return Err("parent failed while children were running".into());
        }
        for (child, expected) in [&left, &right].into_iter().zip(&self.expected_outputs) {
            let result = host
                .wait_child_result(child, Duration::from_secs(15))
                .await?
                .ok_or("child did not settle")?;
            if matches!(
                self.control,
                LiveChildrenControl::ExpectUnsafeReceipt
                    | LiveChildrenControl::HoldDuringReceiptRecovery
            ) {
                assert_eq!(
                    result,
                    AsyncTaskResult::Uncertain(Outcome::Succeeded(expected.clone()))
                );
            } else if self.expect_uncertain_child {
                assert!(matches!(
                    result,
                    AsyncTaskResult::Uncertain(Outcome::Unknown(_))
                ));
            } else {
                assert_eq!(
                    result,
                    AsyncTaskResult::Outcome(Outcome::Succeeded(expected.clone()))
                );
            }
        }
        if self.hold_after_results
            || matches!(self.control, LiveChildrenControl::HoldDuringReceiptRecovery)
        {
            let marker = self.journal.as_ref().unwrap().join("results-observed");
            std::fs::write(marker, b"ready").unwrap();
            if self.hold_after_results {
                std::future::pending::<()>().await;
            }
        }
        let summary = if self.expect_uncertain_child {
            "children need reconciliation"
        } else {
            "left+right"
        };
        Ok(DurableToolStep::Complete(Outcome::Succeeded(
            summary.into(),
        )))
    }
}

struct CrashOrdinaryRoot {
    journal: std::path::PathBuf,
    keyed: bool,
    hold_after_results: bool,
}
#[async_trait]
impl Tool for CrashOrdinaryRoot {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
    async fn invoke_with_host(
        &self,
        _: Value,
        context: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        host: Arc<dyn pi_rs_core::ToolHost>,
    ) -> Outcome {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.journal.join("parent-effects"))
            .unwrap()
            .write_all(b"x")
            .unwrap();
        let results = if self.keyed {
            let mut results = Vec::with_capacity(2);
            let keys = if self.hold_after_results {
                ["left", "right"]
            } else {
                ["right", "left"]
            };
            for key in keys {
                results.push(
                    host.call_with_key(
                        key,
                        "leaf",
                        json!({"value":key}),
                        context.cancellation.child_token(),
                    )
                    .await,
                );
            }
            if !self.hold_after_results {
                results.reverse();
            }
            results
        } else {
            host.call_batch(vec![
                ("leaf".into(), json!({"value":"left"})),
                ("leaf".into(), json!({"value":"right"})),
            ])
            .await
        };
        assert_eq!(
            results,
            [
                Outcome::Succeeded("left".into()),
                Outcome::Succeeded("right".into())
            ]
        );
        if self.hold_after_results {
            std::fs::write(self.journal.join("results-observed"), b"ready").unwrap();
            std::future::pending::<()>().await;
        }
        Outcome::Succeeded("left+right".into())
    }
}

enum LiveChildrenParent {
    Checkpointable { unsafe_parent: bool },
    UnsafeWithParkedChild,
    Ordinary { unsafe_parent: bool },
    Controlled(LiveChildrenControl),
    FailDuringAfter(extension::Snapshot),
    ObserveAfterSubject(extension::Snapshot, AfterSubjectChild),
}

const AFTER_GATE_EXTENSION: &str = "child-after-gate";

struct HoldChildAfter(Arc<tokio::sync::Semaphore>);

#[async_trait]
impl Hook for HoldChildAfter {
    async fn after_tool_blocks(
        &self,
        call: &extension::ToolCall,
        _: &ToolBlockResult,
        nested: bool,
        _: &Context<'_>,
    ) -> Result<Option<ToolBlockResult>, String> {
        if nested && call.name == "leaf" {
            self.0.add_permits(1);
            std::future::pending().await
        } else {
            Ok(None)
        }
    }
}

fn live_children_setup(
    entered: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
    journal: Option<std::path::PathBuf>,
    hold_after_results: bool,
    unsafe_children: bool,
    parent: LiveChildrenParent,
    expect_uncertain_child: bool,
) -> (Options, Registry) {
    let ordinary_root = matches!(parent, LiveChildrenParent::Ordinary { .. });
    let grandchildren = matches!(parent, LiveChildrenParent::UnsafeWithParkedChild);
    let (unsafe_parent, control, hooks) = match parent {
        LiveChildrenParent::Checkpointable { unsafe_parent }
        | LiveChildrenParent::Ordinary { unsafe_parent } => {
            (unsafe_parent, LiveChildrenControl::Normal, None)
        }
        LiveChildrenParent::UnsafeWithParkedChild => {
            (true, LiveChildrenControl::ParkGrandchildren, None)
        }
        LiveChildrenParent::Controlled(control) => (false, control, None),
        LiveChildrenParent::FailDuringAfter(hooks) => (
            false,
            LiveChildrenControl::FailParentDuringAfter,
            Some(hooks),
        ),
        LiveChildrenParent::ObserveAfterSubject(hooks, child) => (
            false,
            LiveChildrenControl::ObserveAfterSubject(child),
            Some(hooks),
        ),
    };
    let mut registry = Registry::default();
    let mut adapters = Vec::new();
    let mut children = Vec::new();
    let names: &[&str] = if matches!(
        control,
        LiveChildrenControl::ObserveAfterSubject(
            AfterSubjectChild::CompleteAfterAdmission | AfterSubjectChild::ParkAfterAdmission
        )
    ) {
        &["grandchild", "leaf", "root"]
    } else if grandchildren {
        &["leaf", "middle", "root"]
    } else {
        &["leaf", "root"]
    };
    for &name in names {
        let tool: Arc<dyn DurableAsyncTool> = if ordinary_root && name == "root" {
            pi_rs_durable::async_task_tool::checkpointable_tool(
                Arc::new(CrashOrdinaryRoot {
                    journal: journal.clone().unwrap(),
                    keyed: !unsafe_parent,
                    hold_after_results,
                }),
                Duration::from_secs(15),
            )
        } else {
            Arc::new(LiveChildrenTool {
                control: control.clone(),
                name,
                entered: entered.clone(),
                release: release.clone(),
                journal: journal.clone(),
                hold_after_results,
                expect_uncertain_child,
                expected_outputs: ["left".into(), "right".into()],
            })
        };
        let adapter = if (name == "leaf" && unsafe_children) || (name == "root" && unsafe_parent) {
            register_conversation_unsafe_durable_tool(
                &mut registry,
                tool,
                name,
                1,
                children,
                UnsafeDurableAuthorization::interruption_requires_reconciliation(),
            )
        } else if let Some(hooks) = &hooks {
            register_conversation_replay_safe_durable_tool_with_selected_hooks(
                &mut registry,
                tool,
                name,
                1,
                children,
                hooks,
                &[AFTER_GATE_EXTENSION.into()],
                ReplaySafeAuthorization::host_attests_replay_safe(),
                ReplaySafeConversationHooksAuthorization::host_attests_hooks_replay_safe(),
            )
        } else {
            register_conversation_replay_safe_durable_tool(
                &mut registry,
                tool,
                name,
                1,
                children,
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
        }
        .unwrap();
        adapters.push(adapter.register());
        children = vec![adapter];
    }
    (
        Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: adapters,
            restart_limit: if unsafe_parent { 2 } else { 4 },
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
    )
}

#[tokio::test]
async fn immediately_admitted_siblings_run_and_settle_while_parent_is_running() {
    exercise_immediately_admitted_siblings(false, false, false, false).await;
}

#[tokio::test]
async fn immediately_admitted_siblings_are_cancelled_with_their_parent() {
    exercise_immediately_admitted_siblings(true, false, false, false).await;
}

#[tokio::test]
async fn immediately_admitted_unsafe_siblings_publish_committed_results() {
    exercise_immediately_admitted_siblings(false, true, false, false).await;
}

#[tokio::test]
async fn replay_safe_checkpointable_parent_awaits_live_generic_task_tools() {
    use pi_rs_durable::{
        task::Task,
        task_scheduler::{Handler, Step},
        task_tool::TaskTool,
    };
    struct Generic;
    fn payload(status: &str) -> Value {
        json!({"status":status,"detail":"application data"})
    }
    impl Handler for Generic {
        fn run(&self, task: &Task) -> Result<Step, String> {
            let status = if task.input()["value"] == "left" {
                "failed"
            } else {
                "unknown"
            };
            Ok(Step::Succeed(payload(status)))
        }
    }

    let mut registry = Registry::default();
    let generic = Arc::new(Generic);
    assert!(registry.register_shared("test.generic", true, generic.clone()));
    let leaf = Arc::new(TaskTool::new(
        ToolSpec {
            name: "leaf".into(),
            description: String::new(),
            parameters: json!({"type": "object"}),
        },
        "test.generic",
        true,
        1,
        generic,
    ));
    exercise_registered_leaf(
        registry,
        leaf,
        [
            payload("failed").to_string(),
            payload("unknown").to_string(),
        ],
        false,
        None,
        false,
        None,
    )
    .await;
}

#[tokio::test]
async fn replay_safe_checkpointable_parent_calls_an_ordinary_registered_leaf() {
    struct Plain;
    #[async_trait]
    impl Tool for Plain {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "leaf".into(),
                description: String::new(),
                parameters: json!({"type":"object","required":["value","normalized"]}),
            }
        }

        async fn prepare_arguments(
            &self,
            mut arguments: Value,
        ) -> pi_rs_core::ExtensionResult<Value> {
            arguments["normalized"] = json!(true);
            Ok(arguments)
        }

        async fn invoke(&self, arguments: Value, _: ToolContext) -> Outcome {
            assert_eq!(arguments["normalized"], true);
            Outcome::Succeeded(arguments["value"].as_str().unwrap().to_owned())
        }

        async fn invoke_with_host(
            &self,
            arguments: Value,
            context: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            assert!(host.supports_progress());
            host.report_progress(json!({
                "content":[{"type":"text","text":"starting"},{"type":"text","text":"processing"}],
                "details":{"input":arguments["value"]},
            }))
            .await
            .unwrap();
            self.invoke(arguments, context).await
        }
    }

    let mut registry = Registry::default();
    let leaf = register_conversation_unsafe_durable_tool(
        &mut registry,
        pi_rs_durable::async_task_tool::checkpointable_leaf(Arc::new(Plain)),
        "live-ordinary-leaf",
        1,
        Vec::new(),
        UnsafeDurableAuthorization::interruption_requires_reconciliation(),
    )
    .unwrap();
    exercise_registered_leaf(
        registry,
        leaf,
        ["left".into(), "right".into()],
        true,
        None,
        false,
        None,
    )
    .await;
}

#[tokio::test]
async fn ordinary_tool_host_calls_registered_children_in_order() {
    exercise_ordinary_tool_host(false).await;
}

#[tokio::test]
async fn unsafe_ordinary_tool_host_calls_registered_children_in_order() {
    exercise_ordinary_tool_host(true).await;
}

async fn exercise_ordinary_tool_host(unsafe_parent: bool) {
    struct OrdinaryParent {
        entered: Arc<tokio::sync::Semaphore>,
        release: Arc<tokio::sync::Semaphore>,
    }
    #[async_trait]
    impl Tool for OrdinaryParent {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "root".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            panic!("the ordinary adapter must pass a host")
        }

        async fn invoke_with_host(
            &self,
            _: Value,
            context: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            assert_eq!(
                host.tools()
                    .into_iter()
                    .map(|tool| tool.name)
                    .collect::<Vec<_>>(),
                ["leaf"]
            );
            assert!(matches!(
                host.call("other", json!({})).await,
                Outcome::Skipped(_)
            ));
            let key = "ordinary-tool-call-0";
            let named = json!({"value":"named"});
            let stop_waiting = context.cancellation.child_token();
            let first = host.call_with_key(key, "leaf", named.clone(), stop_waiting.clone());
            let cancel_after_admission = async {
                self.entered.acquire().await.unwrap().forget();
                stop_waiting.cancel();
            };
            let (outcome, ()) = tokio::join!(first, cancel_after_admission);
            assert!(matches!(outcome, Outcome::Unknown(_)));
            self.release.add_permits(3);
            let call = |key, arguments| {
                host.call_with_key(key, "leaf", arguments, context.cancellation.child_token())
            };
            assert_eq!(
                call(key, named.clone()).await,
                Outcome::Succeeded("named".into())
            );
            assert_eq!(
                call(key, named.clone()).await,
                Outcome::Succeeded("named".into())
            );
            assert!(matches!(
                call(key, json!({"value":"changed"})).await,
                Outcome::Failed(reason) if reason.contains("different child identity")
            ));
            assert!(matches!(call("bad/key", named).await, Outcome::Failed(_)));
            let results = host
                .call_batch(vec![
                    ("leaf".into(), json!({"value":"left"})),
                    ("leaf".into(), json!({"value":"right"})),
                ])
                .await;
            assert_eq!(
                results,
                [
                    Outcome::Succeeded("left".into()),
                    Outcome::Succeeded("right".into())
                ]
            );
            Outcome::Succeeded("left+right".into())
        }
    }

    let mut registry = Registry::default();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let leaf = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(LiveChildrenTool {
            control: LiveChildrenControl::Normal,
            name: "leaf",
            entered: entered.clone(),
            release: release.clone(),
            journal: None,
            hold_after_results: false,
            expect_uncertain_child: false,
            expected_outputs: ["left".into(), "right".into()],
        }),
        "ordinary-host-child",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let parent = pi_rs_durable::async_task_tool::checkpointable_tool(
        Arc::new(OrdinaryParent {
            entered: entered.clone(),
            release: release.clone(),
        }),
        Duration::from_secs(10),
    );
    exercise_registered_leaf(
        registry,
        leaf,
        ["left".into(), "right".into()],
        false,
        Some(parent),
        unsafe_parent,
        None,
    )
    .await;
    assert_eq!(entered.available_permits(), 2);
    assert_eq!(release.available_permits(), 0);
}

async fn exercise_registered_leaf(
    mut registry: Registry,
    leaf: Arc<pi_rs_durable::task_tool::TaskTool>,
    expected_outputs: [String; 2],
    reports_progress: bool,
    parent: Option<Arc<dyn DurableAsyncTool>>,
    unsafe_parent: bool,
    extensions: Option<extension::Registry>,
) {
    let dir = tempfile::tempdir().unwrap();
    let leaf_registration = leaf.register();
    let parent = parent.unwrap_or_else(|| {
        Arc::new(LiveChildrenTool {
            control: LiveChildrenControl::Normal,
            name: "root",
            entered: Arc::new(tokio::sync::Semaphore::new(0)),
            release: Arc::new(tokio::sync::Semaphore::new(0)),
            journal: None,
            hold_after_results: false,
            expect_uncertain_child: false,
            expected_outputs,
        })
    });
    let parent = if unsafe_parent {
        register_conversation_unsafe_durable_tool(
            &mut registry,
            parent,
            "live-generic-parent",
            1,
            vec![leaf],
            UnsafeDurableAuthorization::interruption_requires_reconciliation(),
        )
    } else if let Some(extensions) = &extensions {
        register_conversation_replay_safe_durable_tool_with_selected_hooks(
            &mut registry,
            parent,
            "live-generic-parent",
            1,
            vec![leaf],
            &extensions.snapshot(),
            &[INVALID_PARK_EXTENSION.into()],
            ReplaySafeAuthorization::host_attests_replay_safe(),
            ReplaySafeConversationHooksAuthorization::host_attests_hooks_replay_safe(),
        )
    } else {
        register_conversation_replay_safe_durable_tool(
            &mut registry,
            parent,
            "live-generic-parent",
            1,
            vec![leaf],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
    }
    .unwrap();
    let selected_after = extensions.is_some();
    let mut scheduler = Scheduler::open_with_extensions(
        dir.path().join("db"),
        Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: vec![parent.register(), leaf_registration],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        extensions.unwrap_or_default(),
    )
    .unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    if selected_after {
        scheduler
            .select_extensions(conversation, vec![INVALID_PARK_EXTENSION.into()])
            .unwrap();
    }
    let progress_cursor = scheduler.progress_history_from_now(conversation).unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
        .await
        .unwrap()
        .unwrap();
    assert!(
        scheduler
            .conversation(conversation)
            .unwrap()
            .messages
            .iter()
            .any(|message| {
                matches!(message, Message::Tool { content, .. } if content == "left+right")
            })
    );
    if reports_progress {
        let mut reported: Vec<_> = scheduler
            .progress_history(&progress_cursor, NonZeroUsize::new(256).unwrap())
            .unwrap()
            .records
            .into_iter()
            .flat_map(|record| record.changes)
            .filter_map(|change| match change {
                pi_rs_durable::runtime::ProgressHistoryChange::CheckpointableTool {
                    progress,
                    ..
                } => Some(progress),
                _ => None,
            })
            .map(|progress| {
                assert_eq!(progress.text, "starting\nprocessing");
                progress.details.unwrap()["input"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        reported.sort();
        assert_eq!(reported, ["left", "right"]);
    }
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_nested_child_keeps_the_subject_of_its_validated_arguments() {
    exercise_failed_nested_child(
        FailedChildStep::ExecutionError,
        "validated/target",
        None,
        false,
    )
    .await;
}

#[tokio::test]
async fn invalid_nested_park_keeps_the_subject_of_its_validated_arguments() {
    // The path and the JSON object syntax total exactly 1,024 UTF-16 code units.
    exercise_failed_nested_child(FailedChildStep::EmptyWait, &"界".repeat(1013), None, false).await;
}

#[tokio::test]
async fn invalid_nested_park_keeps_the_warning_for_an_oversized_subject() {
    exercise_failed_nested_child(
        FailedChildStep::EmptyWait,
        &"界".repeat(1014),
        Some("tool subject exceeded 1,024 UTF-16 code units"),
        false,
    )
    .await;
}

#[tokio::test]
async fn empty_nested_wait_runs_selected_after_with_invalid_park() {
    exercise_failed_nested_child(FailedChildStep::EmptyWait, "validated/target", None, true).await;
}

#[tokio::test]
async fn empty_nested_wait_preserves_reported_metadata_for_selected_after_and_parent() {
    exercise_failed_nested_child(
        FailedChildStep::EmptyWaitWithProgress,
        "validated/target",
        None,
        true,
    )
    .await;
}

#[tokio::test]
async fn empty_nested_wait_after_wake_preserves_parked_metadata() {
    exercise_failed_nested_child(
        FailedChildStep::EmptyWaitAfterPark,
        "validated/target",
        None,
        true,
    )
    .await;
}

#[tokio::test]
async fn empty_nested_wait_after_silent_repark_combines_progress_once() {
    exercise_failed_nested_child(
        FailedChildStep::EmptyWaitAfterReparkWithProgress,
        "validated/target",
        None,
        true,
    )
    .await;
}

#[tokio::test]
async fn empty_nested_wait_after_wake_accepts_progress_at_diagnostic_limit() {
    exercise_failed_nested_child(
        FailedChildStep::EmptyWaitAfterParkAtDiagnosticLimit,
        "validated/target",
        None,
        true,
    )
    .await;
}

#[tokio::test]
async fn missing_nested_wait_target_runs_selected_after_with_invalid_park() {
    exercise_failed_nested_child(
        FailedChildStep::MissingWaitTarget,
        "validated/target",
        None,
        true,
    )
    .await;
}

#[tokio::test]
async fn foreign_nested_any_wait_target_runs_selected_after_with_invalid_park() {
    exercise_failed_nested_child(
        FailedChildStep::ForeignWaitTarget,
        "validated/target",
        None,
        true,
    )
    .await;
}

#[tokio::test]
async fn invalid_nested_registry_wait_runs_selected_after_and_keeps_subject_warning() {
    exercise_failed_nested_child(
        FailedChildStep::InvalidRegistryWait,
        &"界".repeat(1014),
        Some("tool subject exceeded 1,024 UTF-16 code units"),
        true,
    )
    .await;
}

#[cfg(unix)]
fn invalid_park_foreground_fixture(
    directory: &std::path::Path,
    pause_abort: bool,
) -> (Options, Registry, extension::Registry) {
    use pi_rs_durable::async_task_tool::ForegroundSubagentRequest;
    use std::path::PathBuf;

    struct ForegroundModel {
        directory: PathBuf,
        pause_abort: bool,
    }

    struct PauseForegroundAbort(PathBuf);

    impl Drop for PauseForegroundAbort {
        fn drop(&mut self) {
            std::fs::File::create_new(&self.0).unwrap();
            // The parent test kills this process while the foreground cancellation drains.
            loop {
                std::thread::park();
            }
        }
    }

    #[async_trait]
    impl Model for ForegroundModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
            if request.model == "foreground" {
                std::fs::File::create_new(self.directory.join("foreground-running")).unwrap();
                let _pause = self
                    .pause_abort
                    .then(|| PauseForegroundAbort(self.directory.join("foreground-aborting")));
                return std::future::pending().await;
            }
            ModelStub {
                arguments: "{}".into(),
            }
            .stream(request)
            .await
        }
    }

    struct InvalidParkHook(PathBuf);

    #[async_trait]
    impl Hook for InvalidParkHook {
        async fn after_tool_blocks(
            &self,
            call: &extension::ToolCall,
            result: &ToolBlockResult,
            nested: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            if call.name != "leaf" {
                return Ok(None);
            }
            assert!(nested);
            assert_eq!(result.extra["isError"], true);
            assert_eq!(result.diagnostics[0].code.as_deref(), Some("invalid_park"));
            std::fs::File::create_new(self.0.join("leaf-after")).unwrap();
            let mut result = result.clone();
            result.output = vec![json!({"type":"text", "text":"invalid park from afterTool"})];
            Ok(Some(result))
        }
    }

    struct InvalidParkTool {
        name: &'static str,
        directory: PathBuf,
    }

    #[async_trait]
    impl Tool for InvalidParkTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.name.into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        fn nested_call_subject(
            &self,
            arguments: &Value,
        ) -> pi_rs_core::ExtensionResult<Option<serde_json::Map<String, Value>>> {
            Ok(Some(serde_json::Map::from_iter([(
                "path".into(),
                arguments["path"].clone(),
            )])))
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("checkpointable fixture")
        }
    }

    #[async_trait]
    impl DurableAsyncTool for InvalidParkTool {
        async fn execute_durable(
            &self,
            _: Value,
            _: ToolContext,
            resume: DurableToolResume,
            host: &dyn DurableTaskHost,
        ) -> Result<DurableToolStep, String> {
            if self.name == "leaf" {
                std::fs::File::create_new(self.directory.join("leaf-ran")).unwrap();
                let foreground = host
                    .start_foreground_subagent(ForegroundSubagentRequest {
                        key: "foreground".into(),
                        config: Config {
                            model: "foreground".into(),
                            system_prompt: String::new(),
                            max_output_tokens: 100,
                        },
                        prompt: "start foreground work".into(),
                        allowed_tools: vec![],
                    })
                    .await?;
                std::fs::write(
                    self.directory.join("foreground"),
                    foreground.child.to_string(),
                )
                .unwrap();
                let running = self.directory.join("foreground-running");
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !running.exists() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("foreground model did not start");
                return Ok(DurableToolStep::Park {
                    checkpoint: Value::Null,
                    wait: DurableWait::All(vec![]),
                });
            }

            let Some(checkpoint) = resume.checkpoint else {
                let child = host
                    .start_child("invalid-park", "leaf", json!({"path":"fixture/file"}))
                    .await?;
                return Ok(DurableToolStep::Park {
                    checkpoint: serde_json::to_value(&child).unwrap(),
                    wait: DurableWait::All(vec![child]),
                });
            };
            let child: AsyncTaskCall = serde_json::from_value(checkpoint).unwrap();
            let Some(AsyncTaskResult::Rich(result)) = host.child_result(&child).await? else {
                panic!("parent did not receive the hook-processed failure");
            };
            assert_eq!(result.extra["isError"], true);
            assert_eq!(result.diagnostics[0].code.as_deref(), Some("invalid_park"));
            assert_eq!(
                result.output,
                vec![json!({"type":"text", "text":"invalid park from afterTool"})]
            );
            assert_eq!(
                host.child_subject(&child).await?,
                Some(Ok(serde_json::Map::from_iter([(
                    "path".into(),
                    json!("fixture/file"),
                )])))
            );
            Ok(DurableToolStep::Complete(Outcome::Succeeded(
                "parent received invalid park".into(),
            )))
        }
    }

    let mut extensions = extension::Registry::default();
    extensions
        .install_identified(
            Extension {
                name: INVALID_PARK_EXTENSION.into(),
                hooks: vec![Arc::new(InvalidParkHook(directory.to_owned()))],
                ..Default::default()
            },
            ExtensionIdentity::new(
                1,
                "invalid-park-foreground-v1".into(),
                vec!["after-v1".into()],
            )
            .unwrap(),
        )
        .unwrap();
    let mut registry = Registry::default();
    let mut register = |name, children| {
        register_conversation_replay_safe_durable_tool_with_selected_hooks(
            &mut registry,
            Arc::new(InvalidParkTool {
                name,
                directory: directory.to_owned(),
            }),
            "invalid-park-foreground",
            1,
            children,
            &extensions.snapshot(),
            &[INVALID_PARK_EXTENSION.into()],
            ReplaySafeAuthorization::host_attests_replay_safe(),
            ReplaySafeConversationHooksAuthorization::host_attests_hooks_replay_safe(),
        )
        .unwrap()
    };
    let leaf = register("leaf", vec![]);
    let root = register("root", vec![leaf.clone()]);
    (
        Options {
            model: Arc::new(ForegroundModel {
                directory: directory.to_owned(),
                pause_abort,
            }),
            tools: vec![root.register(), leaf.register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
        extensions,
    )
}

#[cfg(unix)]
#[tokio::test]
async fn invalid_park_foreground_worker() {
    let Some(directory) = std::env::var_os("PI_INVALID_PARK_FOREGROUND_DIR") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let (options, registry, extensions) = invalid_park_foreground_fixture(&directory, true);
    let mut scheduler =
        Scheduler::open_with_extensions(directory.join("db"), options, extensions).unwrap();
    let _driver = scheduler.start_tasks(registry).unwrap();
    let root = scheduler
        .create_conversation(Config {
            model: "root".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler
        .select_extensions(root, vec![INVALID_PARK_EXTENSION.into()])
        .unwrap();
    std::fs::write(directory.join("root"), root.to_string()).unwrap();
    scheduler
        .submit(root, None, "start nested tool".into())
        .unwrap();
    std::future::pending::<()>().await;
}

#[cfg(unix)]
#[tokio::test]
async fn invalid_park_cancels_running_foreground_and_preserves_after_result_on_reopen() {
    use pi_rs_durable::{runtime::Status, task::TaskOwner, task_store::TaskStore};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let mut worker = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "invalid_park_foreground_worker"])
        .env("PI_INVALID_PARK_FOREGROUND_DIR", path)
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    // Stop after the hook result is durable and cancellation has reached the
    // foreground model, before that model can return from cancellation.
    tokio::time::timeout(Duration::from_secs(15), async {
        while !path.join("foreground-aborting").exists() {
            assert!(worker.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("invalid park did not cancel the running foreground");
    worker.kill().await.unwrap();

    let root = std::fs::read_to_string(path.join("root"))
        .unwrap()
        .parse()
        .unwrap();
    let foreground = std::fs::read_to_string(path.join("foreground"))
        .unwrap()
        .parse()
        .unwrap();
    {
        let store = durable_store::Store::open(path.join("db")).unwrap();
        let children = TaskStore::new(&store).list().unwrap();
        let child = children
            .iter()
            .find(|item| matches!(item.task.owner(), TaskOwner::Task(_)))
            .unwrap();
        assert!(matches!(
            child.task.state(),
            TaskState::CompletingFailed(reason) | TaskState::Failed(reason)
                if reason.contains("invalid park")
        ));
        let saved = serde_json::to_value(&child.task).unwrap();
        assert_eq!(
            saved["nested_tool_failure_result"]["task_content_v1"]["output"][0]["text"],
            "invalid park from afterTool"
        );
    }

    let (options, registry, extensions) = invalid_park_foreground_fixture(path, false);
    let mut scheduler =
        Scheduler::open_with_extensions(path.join("db"), options, extensions).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    scheduler.schedule(root);
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(root))
        .await
        .unwrap()
        .unwrap();
    assert!(
        scheduler
            .conversation(root)
            .unwrap()
            .messages
            .iter()
            .any(|message| matches!(
                message,
                Message::Tool { content, .. } if content == "parent received invalid park"
            ))
    );
    {
        let store = durable_store::Store::open(path.join("db")).unwrap();
        assert!(TaskStore::new(&store).list().unwrap().iter().any(|item| {
            matches!(item.task.owner(), TaskOwner::Task(_))
                && matches!(item.task.state(), TaskState::Failed(reason) if reason.contains("invalid park"))
        }));
    }
    let foreground = scheduler.conversation(foreground).unwrap();
    assert_eq!(foreground.submissions.len(), 1);
    assert!(matches!(
        &foreground.submissions[0].status,
        Status::Unanswered { reason } if reason == "aborted"
    ));
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

const INVALID_PARK_EXTENSION: &str = "invalid-park-after";

#[derive(Clone, Copy)]
enum FailedChildStep {
    ExecutionError,
    EmptyWait,
    EmptyWaitWithProgress,
    EmptyWaitAfterPark,
    EmptyWaitAfterParkAtDiagnosticLimit,
    EmptyWaitAfterReparkWithProgress,
    MissingWaitTarget,
    ForeignWaitTarget,
    InvalidRegistryWait,
}

impl FailedChildStep {
    fn reason(self) -> &'static str {
        match self {
            Self::ExecutionError => "fixture execution failed",
            Self::EmptyWait
            | Self::EmptyWaitWithProgress
            | Self::EmptyWaitAfterPark
            | Self::EmptyWaitAfterParkAtDiagnosticLimit
            | Self::EmptyWaitAfterReparkWithProgress => "invalid wait size",
            Self::MissingWaitTarget => "owned child missing",
            Self::ForeignWaitTarget => "task is not a direct child",
            Self::InvalidRegistryWait => "invalid registry wait",
        }
    }

    fn expects_progress(self) -> bool {
        matches!(
            self,
            Self::EmptyWaitWithProgress
                | Self::EmptyWaitAfterPark
                | Self::EmptyWaitAfterParkAtDiagnosticLimit
                | Self::EmptyWaitAfterReparkWithProgress
        )
    }
}

async fn exercise_failed_nested_child(
    step: FailedChildStep,
    validated_path: &str,
    subject_warning: Option<&'static str>,
    selected_after: bool,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn reported_progress() -> DurableToolProgress {
        DurableToolProgress {
            details: Some(json!({"stage": "before park"})),
            diagnostics: vec![pi_rs_durable::runtime::ToolDiagnostic {
                severity: pi_rs_durable::runtime::DiagnosticSeverity::Warn,
                code: Some("fixture_warning".into()),
                message: "warning before park".into(),
            }],
            ..Default::default()
        }
    }

    fn woken_progress() -> DurableToolProgress {
        DurableToolProgress {
            details: Some(json!({"stage": "after wake"})),
            diagnostics: vec![pi_rs_durable::runtime::ToolDiagnostic {
                severity: pi_rs_durable::runtime::DiagnosticSeverity::Warn,
                code: Some("woken_warning".into()),
                message: "warning after wake".into(),
            }],
            ..Default::default()
        }
    }

    fn initial_report(step: FailedChildStep) -> DurableToolProgress {
        let mut progress = reported_progress();
        if matches!(step, FailedChildStep::EmptyWaitAfterParkAtDiagnosticLimit) {
            let diagnostic = progress.diagnostics[0].clone();
            progress.diagnostics.extend((1..30).map(|index| {
                pi_rs_durable::runtime::ToolDiagnostic {
                    message: format!("warning before park {index}"),
                    ..diagnostic.clone()
                }
            }));
        }
        progress
    }

    fn assert_reported_metadata(result: &ToolBlockResult, step: FailedChildStep) {
        let DurableToolProgress {
            mut details,
            mut diagnostics,
            ..
        } = initial_report(step);
        let at_limit = matches!(step, FailedChildStep::EmptyWaitAfterParkAtDiagnosticLimit);
        if at_limit || matches!(step, FailedChildStep::EmptyWaitAfterReparkWithProgress) {
            let woken = woken_progress();
            details = woken.details;
            diagnostics.extend(woken.diagnostics);
        }
        assert_eq!(result.extra.get("details"), details.as_ref());
        let (invalid_park, mut reported) = result.diagnostics.split_last().unwrap();
        if at_limit {
            diagnostics.remove(0);
            let (truncation, retained) = reported.split_last().unwrap();
            assert_eq!(truncation.code.as_deref(), Some("truncated"));
            assert_eq!(
                truncation.severity,
                pi_rs_durable::runtime::DiagnosticSeverity::Warn
            );
            assert_eq!(result.diagnostics.len(), 32);
            reported = retained;
        }
        assert_eq!(reported, diagnostics.as_slice());
        assert_eq!(invalid_park.code.as_deref(), Some("invalid_park"));
    }

    struct ObserveInvalidPark {
        validated_path: String,
        step: FailedChildStep,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Hook for ObserveInvalidPark {
        async fn after_tool_blocks(
            &self,
            call: &extension::ToolCall,
            result: &ToolBlockResult,
            nested: bool,
            _: &Context<'_>,
        ) -> Result<Option<ToolBlockResult>, String> {
            if call.name != "leaf" {
                return Ok(None);
            }
            assert!(nested);
            assert_eq!(call.arguments["path"], self.validated_path.as_str());
            assert_eq!(result.extra["isError"], true);
            assert!(result.diagnostics.iter().any(|diagnostic| {
                diagnostic.code.as_deref() == Some("invalid_park")
                    && matches!(
                        diagnostic.severity,
                        pi_rs_durable::runtime::DiagnosticSeverity::Error
                    )
                    && diagnostic.message.contains(self.step.reason())
            }));
            if self.step.expects_progress() {
                assert_reported_metadata(result, self.step);
            }
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut result = result.clone();
            result.output = vec![json!({"type": "text", "text": "invalid park observed"})];
            Ok(Some(result))
        }
    }

    #[derive(Clone)]
    struct SubjectTool {
        name: &'static str,
        step: FailedChildStep,
        validated_path: String,
        subject_warning: Option<&'static str>,
        selected_after: bool,
        subject_calls: Arc<AtomicUsize>,
        execution_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Tool for SubjectTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.name.into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn prepare_arguments(
            &self,
            mut arguments: Value,
        ) -> pi_rs_core::ExtensionResult<Value> {
            if self.name == "leaf" {
                arguments["path"] = json!(self.validated_path);
            }
            Ok(arguments)
        }

        fn nested_call_subject(
            &self,
            arguments: &Value,
        ) -> pi_rs_core::ExtensionResult<Option<serde_json::Map<String, Value>>> {
            self.subject_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(serde_json::Map::from_iter([(
                "path".into(),
                arguments["path"].clone(),
            )])))
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("checkpointable tool")
        }
    }

    fn restore_call(parent: uuid::Uuid, task_id: uuid::Uuid) -> AsyncTaskCall {
        serde_json::from_value(json!({"parent": parent, "task_id": task_id})).unwrap()
    }

    #[async_trait]
    impl DurableAsyncTool for SubjectTool {
        async fn execute_durable(
            &self,
            mut args: Value,
            context: ToolContext,
            resume: DurableToolResume,
            host: &dyn DurableTaskHost,
        ) -> Result<DurableToolStep, String> {
            if self.name == "leaf" {
                self.execution_calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(args["path"], self.validated_path.as_str());
                let wait = match self.step {
                    FailedChildStep::ExecutionError => return Err(self.step.reason().into()),
                    FailedChildStep::EmptyWait => DurableWait::All(vec![]),
                    FailedChildStep::EmptyWaitWithProgress => {
                        host.report_progress(reported_progress()).await?;
                        DurableWait::All(vec![])
                    }
                    FailedChildStep::EmptyWaitAfterPark
                    | FailedChildStep::EmptyWaitAfterParkAtDiagnosticLimit
                    | FailedChildStep::EmptyWaitAfterReparkWithProgress => {
                        let repark =
                            matches!(self.step, FailedChildStep::EmptyWaitAfterReparkWithProgress);
                        let next_checkpoint = match resume.checkpoint.as_ref() {
                            None => {
                                host.report_progress(initial_report(self.step)).await?;
                                Some("first park")
                            }
                            Some(checkpoint) if checkpoint == "first park" && repark => {
                                Some("silent repark")
                            }
                            Some(checkpoint) if checkpoint == "silent repark" && repark => {
                                // Replacing the same snapshot twice contributes one warning.
                                host.report_progress(woken_progress()).await?;
                                host.report_progress(woken_progress()).await?;
                                None
                            }
                            Some(checkpoint) => {
                                assert!(!repark);
                                assert_eq!(checkpoint, "first park");
                                if matches!(
                                    self.step,
                                    FailedChildStep::EmptyWaitAfterParkAtDiagnosticLimit
                                ) {
                                    host.report_progress(woken_progress()).await?;
                                }
                                None
                            }
                        };
                        if let Some(checkpoint) = next_checkpoint {
                            return Ok(DurableToolStep::Park {
                                checkpoint: json!(checkpoint),
                                wait: DurableWait::RegistryChange {
                                    observed: host.registry_epoch()?,
                                    until_millis: 0,
                                },
                            });
                        }
                        DurableWait::All(vec![])
                    }
                    FailedChildStep::MissingWaitTarget => DurableWait::All(vec![restore_call(
                        context.operation_id,
                        uuid::Uuid::new_v4(),
                    )]),
                    FailedChildStep::ForeignWaitTarget => {
                        let target =
                            serde_json::from_value(args["parent_task_id"].clone()).unwrap();
                        DurableWait::Any(vec![restore_call(context.operation_id, target)])
                    }
                    FailedChildStep::InvalidRegistryWait => {
                        if resume.checkpoint.is_none() {
                            return Ok(DurableToolStep::Park {
                                checkpoint: json!("before invalid registry wait"),
                                wait: DurableWait::RegistryChange {
                                    observed: host.registry_epoch()?,
                                    until_millis: 0,
                                },
                            });
                        }
                        assert_eq!(
                            resume.checkpoint,
                            Some(json!("before invalid registry wait"))
                        );
                        DurableWait::RegistryChange {
                            observed: uuid::Uuid::nil(),
                            until_millis: 0,
                        }
                    }
                };
                args["path"] = json!("modified by execution");
                return Ok(DurableToolStep::Park {
                    checkpoint: args,
                    wait,
                });
            }
            if let Some(checkpoint) = resume.checkpoint {
                let child: AsyncTaskCall = serde_json::from_value(checkpoint).unwrap();
                let result = host.child_result(&child).await?;
                if self.selected_after {
                    let Some(AsyncTaskResult::Rich(result)) = result else {
                        panic!("expected the selected after result");
                    };
                    assert_eq!(result.extra["isError"], true);
                    assert_eq!(
                        result.output,
                        vec![json!({"type": "text", "text": "invalid park observed"})]
                    );
                    assert!(result.diagnostics.iter().any(|diagnostic| {
                        diagnostic.code.as_deref() == Some("invalid_park")
                            && diagnostic.message.contains(self.step.reason())
                    }));
                    if self.step.expects_progress() {
                        assert_reported_metadata(&result, self.step);
                    }
                } else {
                    assert_eq!(
                        result,
                        Some(AsyncTaskResult::Failed(self.step.reason().into()))
                    );
                }
                let expected_subject = match self.subject_warning {
                    Some(warning) => Err(warning.into()),
                    None => Ok(serde_json::Map::from_iter([(
                        "path".into(),
                        json!(self.validated_path),
                    )])),
                };
                assert_eq!(host.child_subject(&child).await?, Some(expected_subject));
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    "left+right".into(),
                )));
            }
            let mut child_args = json!({"path":"requested"});
            if matches!(self.step, FailedChildStep::ForeignWaitTarget) {
                child_args["parent_task_id"] = json!(context.operation_id);
            }
            let child = host
                .start_child("failing-child", "leaf", child_args)
                .await?;
            Ok(DurableToolStep::Park {
                checkpoint: serde_json::to_value(&child).unwrap(),
                wait: DurableWait::All(vec![child]),
            })
        }
    }

    let subject_calls = Arc::new(AtomicUsize::new(0));
    let execution_calls = Arc::new(AtomicUsize::new(0));
    let after_calls = Arc::new(AtomicUsize::new(0));
    let root = SubjectTool {
        name: "root",
        step,
        validated_path: validated_path.into(),
        subject_warning,
        selected_after,
        subject_calls: subject_calls.clone(),
        execution_calls: execution_calls.clone(),
    };
    let leaf = Arc::new(SubjectTool {
        name: "leaf",
        ..root.clone()
    });
    let mut registry = Registry::default();
    let (leaf, extensions) = if selected_after {
        let mut extensions = extension::Registry::default();
        extensions
            .install_identified(
                Extension {
                    name: INVALID_PARK_EXTENSION.into(),
                    hooks: vec![Arc::new(ObserveInvalidPark {
                        validated_path: validated_path.into(),
                        step,
                        calls: after_calls.clone(),
                    })],
                    ..Default::default()
                },
                ExtensionIdentity::new(1, "invalid-park-after-v1".into(), vec!["hook-v1".into()])
                    .unwrap(),
            )
            .unwrap();
        let adapter = register_conversation_replay_safe_durable_tool_with_selected_hooks(
            &mut registry,
            leaf,
            "failed-subject-child",
            1,
            vec![],
            &extensions.snapshot(),
            &[INVALID_PARK_EXTENSION.into()],
            ReplaySafeAuthorization::host_attests_replay_safe(),
            ReplaySafeConversationHooksAuthorization::host_attests_hooks_replay_safe(),
        )
        .unwrap();
        (adapter, Some(extensions))
    } else {
        let adapter = register_conversation_replay_safe_durable_tool(
            &mut registry,
            leaf,
            "failed-subject-child",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        (adapter, None)
    };
    exercise_registered_leaf(
        registry,
        leaf,
        ["left".into(), "right".into()],
        false,
        Some(Arc::new(root)),
        false,
        extensions,
    )
    .await;
    let expected_executions = match step {
        FailedChildStep::EmptyWaitAfterPark
        | FailedChildStep::EmptyWaitAfterParkAtDiagnosticLimit
        | FailedChildStep::InvalidRegistryWait => 2,
        FailedChildStep::EmptyWaitAfterReparkWithProgress => 3,
        _ => 1,
    };
    assert_eq!(execution_calls.load(Ordering::SeqCst), expected_executions);
    assert_eq!(subject_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        after_calls.load(Ordering::SeqCst),
        if selected_after { 1 } else { 0 }
    );
}

#[tokio::test]
async fn immediately_admitted_children_can_settle_under_an_unsafe_parent() {
    exercise_immediately_admitted_siblings(false, true, true, false).await;
}

#[tokio::test]
async fn aborting_an_unsafe_parent_cancels_immediately_admitted_children() {
    exercise_immediately_admitted_siblings(true, true, true, false).await;
}

#[tokio::test]
async fn failed_parent_keeps_running_child_subjects_and_warning() {
    exercise_parent_cancellation_subjects(LiveChildrenControl::FailParent).await;
}

#[tokio::test]
async fn failed_parent_keeps_child_subjects_while_after_hooks_are_running() {
    exercise_parent_cancellation_subjects(LiveChildrenControl::FailParentDuringAfter).await;
}

#[tokio::test]
async fn successful_parent_keeps_subjects_of_children_it_cancels() {
    exercise_parent_cancellation_subjects(LiveChildrenControl::FinishParentWithCancellation).await;
}

async fn exercise_parent_cancellation_subjects(control: LiveChildrenControl) {
    use pi_rs_durable::{task::TaskOwner, task_store::TaskStore};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let during_after = matches!(control, LiveChildrenControl::FailParentDuringAfter);
    let successful = matches!(control, LiveChildrenControl::FinishParentWithCancellation);
    let mut extensions = extension::Registry::default();
    let parent = if during_after {
        extensions
            .install_identified(
                Extension {
                    name: AFTER_GATE_EXTENSION.into(),
                    hooks: vec![Arc::new(HoldChildAfter(entered.clone()))],
                    ..Default::default()
                },
                ExtensionIdentity::new(1, "child-after-gate-v1".into(), vec!["hook-v1".into()])
                    .unwrap(),
            )
            .unwrap();
        LiveChildrenParent::FailDuringAfter(extensions.snapshot())
    } else {
        LiveChildrenParent::Controlled(control)
    };
    let (options, registry) = live_children_setup(
        entered,
        Arc::new(tokio::sync::Semaphore::new(0)),
        None,
        false,
        false,
        parent,
        false,
    );
    let mut scheduler = Scheduler::open_with_extensions(&path, options, extensions).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    if during_after {
        scheduler
            .select_extensions(conversation, vec![AFTER_GATE_EXTENSION.into()])
            .unwrap();
    }
    let driver = scheduler.start_tasks(registry).unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
        .await
        .unwrap()
        .unwrap();

    let store = durable_store::Store::open(&path).unwrap();
    let records = TaskStore::new(&store).list().unwrap();
    let parent = records
        .iter()
        .find(|record| record.task.owner() == &TaskOwner::Conversation(conversation))
        .unwrap();
    if successful {
        assert!(matches!(parent.task.state(), TaskState::Succeeded(_)));
    } else {
        assert!(matches!(
            parent.task.state(),
            TaskState::Failed(reason) if reason == "parent failed while children were running"
        ));
    }
    let children: Vec<_> = records
        .iter()
        .filter(|record| record.task.owner() == &TaskOwner::Task(parent.task.id()))
        .collect();
    assert_eq!(children.len(), 2);
    for child in &children {
        assert_eq!(child.task.state(), &TaskState::Cancelled);
        if during_after {
            assert_eq!(child.task.checkpoint().phase, "replay-safe-async-after");
        }
        let saved = serde_json::to_value(&child.task).unwrap();
        if child.task.input()["value"] == "left" {
            assert_eq!(
                saved["nested_tool_subject"],
                json!({"Err":"leaf subject unavailable"})
            );
        } else {
            assert_eq!(
                saved["nested_tool_subject"],
                json!({"Ok":{"path":"normalized/path"}})
            );
        }
        assert!(saved["nested_cancel_subject"].is_null());
    }
    let left = children
        .iter()
        .find(|child| child.task.input()["value"] == "left")
        .unwrap();
    let reports: Vec<_> = scheduler
        .subscribe_extension_reports()
        .unwrap()
        .read(0, 16)
        .unwrap()
        .into_iter()
        .filter(|delivery| delivery.batch.phase == "subject_dropped")
        .collect();
    let [warning] = reports.as_slice() else {
        panic!("expected exactly one subject warning: {reports:?}");
    };
    assert_eq!(warning.batch.operation_id, left.task.id());
    assert_eq!(warning.batch.conversation_id, conversation);
    assert_eq!(warning.batch.reports[0].error, "leaf subject unavailable");
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

struct ObserveChildAfter {
    dir: std::path::PathBuf,
    pause: bool,
}

#[async_trait]
impl Hook for ObserveChildAfter {
    async fn after_tool_blocks(
        &self,
        call: &extension::ToolCall,
        _: &ToolBlockResult,
        nested: bool,
        _: &Context<'_>,
    ) -> Result<Option<ToolBlockResult>, String> {
        if nested && call.name == "leaf" {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.dir.join("after-entered"))
                .unwrap()
                .write_all(b"x")
                .unwrap();
            if self.pause {
                std::future::pending::<()>().await;
            }
        }
        Ok(None)
    }
}

fn after_subject_setup(
    dir: &std::path::Path,
    pause: bool,
    restart_limit: u32,
    child: AfterSubjectChild,
) -> (Options, Registry, extension::Registry) {
    let mut extensions = extension::Registry::default();
    extensions
        .install_identified(
            Extension {
                name: AFTER_GATE_EXTENSION.into(),
                hooks: vec![Arc::new(ObserveChildAfter {
                    dir: dir.to_path_buf(),
                    pause,
                })],
                ..Default::default()
            },
            ExtensionIdentity::new(1, "observe-after-subject-v1".into(), vec!["hook-v1".into()])
                .unwrap(),
        )
        .unwrap();
    let (mut options, registry) = live_children_setup(
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(1)),
        Some(dir.to_path_buf()),
        false,
        false,
        LiveChildrenParent::ObserveAfterSubject(extensions.snapshot(), child),
        false,
    );
    options.restart_limit = restart_limit;
    (options, registry, extensions)
}

fn submit_after_subject_call(scheduler: &mut Scheduler) -> uuid::Uuid {
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler
        .select_extensions(conversation, vec![AFTER_GATE_EXTENSION.into()])
        .unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    conversation
}

fn assert_after_subject_observation(dir: &std::path::Path, result: &str, has_subject: bool) {
    let observation: Value =
        serde_json::from_slice(&std::fs::read(dir.join("parent-observation")).unwrap()).unwrap();
    let subject = if has_subject {
        json!({"Ok":{"path":"normalized/path"}})
    } else {
        Value::Null
    };
    assert_eq!(observation, json!({"result":result, "subject":subject}));
    assert_eq!(std::fs::read(dir.join("right")).unwrap(), b"x");
}

#[tokio::test]
async fn normal_after_subject_is_visible_to_the_parent() {
    let dir = tempfile::tempdir().unwrap();
    let (options, registry, extensions) =
        after_subject_setup(dir.path(), false, 1, AfterSubjectChild::Leaf);
    let mut scheduler =
        Scheduler::open_with_extensions(dir.path().join("db"), options, extensions).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = submit_after_subject_call(&mut scheduler);
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
        .await
        .unwrap()
        .unwrap();
    assert_after_subject_observation(dir.path(), "succeeded", true);
    assert_eq!(
        std::fs::read(dir.path().join("after-entered")).unwrap(),
        b"x"
    );
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn after_subject_is_visible_after_immediate_grandchild_admission() {
    exercise_subject_after_grandchild_admission(AfterSubjectChild::CompleteAfterAdmission).await;
}

#[tokio::test]
async fn cancelled_park_subject_is_visible_after_immediate_grandchild_admission() {
    exercise_subject_after_grandchild_admission(AfterSubjectChild::ParkAfterAdmission).await;
}

async fn exercise_subject_after_grandchild_admission(mode: AfterSubjectChild) {
    use pi_rs_durable::{task::TaskOwner, task_store::TaskStore};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (options, registry, extensions) = after_subject_setup(dir.path(), false, 2, mode);
    let mut scheduler = Scheduler::open_with_extensions(&path, options, extensions).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = submit_after_subject_call(&mut scheduler);
    let store = durable_store::Store::open(&path).unwrap();
    let tasks = TaskStore::new(&store);
    let parked = mode == AfterSubjectChild::ParkAfterAdmission;
    if parked {
        let child = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(child) = tasks.list().unwrap().into_iter().find(|record| {
                    record.task.input()["value"] == "right"
                        && matches!(record.task.state(), TaskState::Waiting(_))
                        && record.task.checkpoint().phase == "replay-safe-async-wait"
                }) {
                    break child.task.id();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("child did not park after admitting its grandchild");
        scheduler.abort_task(child).unwrap();
    }
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
        .await
        .unwrap()
        .unwrap();
    assert_after_subject_observation(
        dir.path(),
        if parked { "cancelled" } else { "succeeded" },
        true,
    );
    let records = tasks.list().unwrap();
    let child = records
        .iter()
        .find(|record| record.task.input()["value"] == "right")
        .unwrap();
    assert!(records.iter().any(|record| {
        record.task.owner() == &TaskOwner::Task(child.task.id()) && record.task.is_terminal()
    }));
    let after = dir.path().join("after-entered");
    if parked {
        assert!(!after.exists());
    } else {
        assert_eq!(std::fs::read(after).unwrap(), b"x");
    }
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupted_after_subject_worker() {
    let Some(dir) = std::env::var_os("PI_AFTER_SUBJECT_CRASH_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let restart_limit = std::env::var("PI_AFTER_SUBJECT_RESTART_LIMIT")
        .unwrap()
        .parse()
        .unwrap();
    let (options, registry, extensions) =
        after_subject_setup(&dir, true, restart_limit, AfterSubjectChild::Leaf);
    let mut scheduler =
        Scheduler::open_with_extensions(dir.join("db"), options, extensions).unwrap();
    let _driver = scheduler.start_tasks(registry).unwrap();
    let conversation = submit_after_subject_call(&mut scheduler);
    std::fs::write(dir.join("conversation"), conversation.to_string()).unwrap();
    std::future::pending::<()>().await;
}

#[derive(Clone, Copy, Debug)]
enum AfterSubjectRewrite {
    None,
    Checkpoint,
    Result,
    MissingDispatch,
}

#[tokio::test]
async fn interrupted_after_subject_requires_the_original_execution() {
    use durable_store::{Check, Expected, Mutation};
    use pi_rs_durable::{runtime::Harness, task::TaskOwner, task_store::TaskStore};

    for (result, rewrite) in [
        ("cancelled", AfterSubjectRewrite::None),
        ("cancelled", AfterSubjectRewrite::Checkpoint),
        ("restart limit", AfterSubjectRewrite::None),
        ("restart limit", AfterSubjectRewrite::Result),
        ("restart limit", AfterSubjectRewrite::MissingDispatch),
        ("succeeded", AfterSubjectRewrite::MissingDispatch),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let restart_limit = if result == "restart limit" { 1 } else { 2 };
        let mut worker = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "interrupted_after_subject_worker"])
            .env("PI_AFTER_SUBJECT_CRASH_DIR", dir.path())
            .env("PI_AFTER_SUBJECT_RESTART_LIMIT", restart_limit.to_string())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !dir.path().join("conversation").exists()
                || !std::fs::metadata(dir.path().join("after-entered"))
                    .is_ok_and(|marker| marker.len() == 1)
            {
                assert!(worker.try_wait().unwrap().is_none());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        worker.kill().await.unwrap();

        let store = durable_store::Store::open(&path).unwrap();
        let tasks = TaskStore::new(&store);
        let child = tasks
            .list()
            .unwrap()
            .into_iter()
            .find(|row| matches!(row.task.owner(), TaskOwner::Task(_)))
            .unwrap()
            .task;
        assert_eq!(child.state(), &TaskState::Running);
        assert_eq!(child.checkpoint().phase, "replay-safe-async-after");
        let id = child.id();
        let arguments = store
            .get(format!("durable/checkpointable-cancel-subject/{id}/arguments").as_bytes())
            .unwrap()
            .unwrap();
        let arguments: Value = serde_json::from_slice(&arguments.value).unwrap();
        let execution = arguments["attempt"].as_str().unwrap();
        let reservation = serde_json::to_value(&child).unwrap();
        assert_ne!(reservation["attempt_id"], arguments["attempt"]);

        let (options, registry, extensions) =
            after_subject_setup(dir.path(), false, restart_limit, AfterSubjectChild::Leaf);
        if result == "cancelled" {
            let mut harness =
                Harness::open_paused_with_extensions(&path, options.clone(), extensions.clone())
                    .unwrap();
            let attached = harness.attach_tasks(registry.clone()).unwrap();
            let ready = tasks.load(id).unwrap().unwrap().task;
            assert_eq!(ready.state(), &TaskState::Ready);
            assert_eq!(ready.checkpoint(), child.checkpoint());
            if matches!(rewrite, AfterSubjectRewrite::Checkpoint) {
                let mut key = b"durable/task/".to_vec();
                key.extend_from_slice(id.as_bytes());
                let entry = store.get(&key).unwrap().unwrap();
                let mut record: Value = serde_json::from_slice(&entry.value).unwrap();
                record["checkpoint"]["data"]["arguments"]["path"] = json!("forged");
                store
                    .commit(
                        &[Check {
                            key: key.clone(),
                            expected: Expected::Version(entry.version),
                        }],
                        &[Mutation::Put {
                            key,
                            value: serde_json::to_vec(&record).unwrap(),
                        }],
                    )
                    .unwrap();
            }
            harness.request_abort_task(id).unwrap();
            drop(attached);
        } else if matches!(
            rewrite,
            AfterSubjectRewrite::Result | AfterSubjectRewrite::MissingDispatch
        ) {
            let key = if matches!(rewrite, AfterSubjectRewrite::Result) {
                format!("durable/replay-safe-async/{id}/{execution}/intent/result")
            } else {
                format!("durable/checkpointable-cancel-subject/{id}/{execution}/dispatch")
            }
            .into_bytes();
            let entry = store.get(&key).unwrap().unwrap();
            let mutation = if matches!(rewrite, AfterSubjectRewrite::Result) {
                Mutation::Put {
                    key: key.clone(),
                    value: entry.value,
                }
            } else {
                Mutation::Delete { key: key.clone() }
            };
            let mut mutations = vec![mutation];
            if matches!(rewrite, AfterSubjectRewrite::Result) {
                // A later write can put both keys together but cannot turn the
                // replacement into the original execution result.
                let mut task_key = b"durable/task/".to_vec();
                task_key.extend_from_slice(id.as_bytes());
                let task = store.get(&task_key).unwrap().unwrap();
                mutations.push(Mutation::Put {
                    key: task_key,
                    value: task.value,
                });
            }
            store
                .commit(
                    &[Check {
                        key,
                        expected: Expected::Version(entry.version),
                    }],
                    &mutations,
                )
                .unwrap();
        }

        let conversation = std::fs::read_to_string(dir.path().join("conversation"))
            .unwrap()
            .parse()
            .unwrap();
        let mut scheduler = Scheduler::open_with_extensions(&path, options, extensions).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        scheduler.schedule(conversation);
        tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
            .await
            .unwrap()
            .unwrap();
        assert_after_subject_observation(
            dir.path(),
            result,
            matches!(rewrite, AfterSubjectRewrite::None),
        );
        // The ordinary after may resume below the limit. Cancellation and
        // restart-limit metadata recovery never enter afterTool again.
        let calls = std::fs::read(dir.path().join("after-entered")).unwrap();
        assert_eq!(
            calls,
            if result == "succeeded" {
                &b"xx"[..]
            } else {
                &b"x"[..]
            },
            "{rewrite:?}"
        );
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn abort_retains_subjects_of_replay_safe_children_still_parked() {
    exercise_parked_child_subjects(ParkAbortTiming::Parked, false).await;
}

#[tokio::test]
async fn abort_rejects_an_older_park_attempt_and_a_replaced_park_result() {
    exercise_parked_child_subjects(ParkAbortTiming::Parked, true).await;
}

#[tokio::test]
async fn abort_retains_subjects_of_replay_safe_children_woken_before_reservation() {
    exercise_parked_child_subjects(ParkAbortTiming::Woken, false).await;
}

#[tokio::test]
async fn abort_after_wake_rejects_an_older_park_attempt_and_a_replaced_park_result() {
    exercise_parked_child_subjects(ParkAbortTiming::Woken, true).await;
}

#[tokio::test]
async fn abort_after_wake_reservation_retains_the_last_proven_park_subject() {
    exercise_parked_child_subjects(ParkAbortTiming::Reserved, false).await;
}

#[tokio::test]
async fn abort_after_wake_reservation_rejects_an_older_park_and_a_replaced_result() {
    exercise_parked_child_subjects(ParkAbortTiming::Reserved, true).await;
}

#[tokio::test]
async fn abort_after_interrupted_wake_retains_subject_before_and_after_reserving_again() {
    exercise_parked_child_subjects(ParkAbortTiming::RecoveredWake, false).await;
}

#[tokio::test]
async fn abort_after_interrupted_wake_rejects_rewritten_wake_arguments() {
    exercise_parked_child_subjects(ParkAbortTiming::RecoveredWake, true).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ParkAbortTiming {
    Parked,
    Woken,
    Reserved,
    RecoveredWake,
}

async fn exercise_parked_child_subjects(timing: ParkAbortTiming, replace_evidence: bool) {
    use durable_store::{Check, Expected, Mutation};
    use pi_rs_durable::{
        runtime::Harness,
        task::{TaskOwner, WaitFor},
        task_scheduler::TickReservation,
        task_store::{TaskStore, WakeResult},
    };

    let wake_before_abort = timing != ParkAbortTiming::Parked;
    let reserve_before_abort = matches!(
        timing,
        ParkAbortTiming::Reserved | ParkAbortTiming::RecoveredWake
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (options, registry) = live_children_setup(
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(0)),
        None,
        false,
        false,
        LiveChildrenParent::Controlled(LiveChildrenControl::ParkChildren {
            park_parent: wake_before_abort,
        }),
        false,
    );
    let mut scheduler = Scheduler::open(&path, options.clone()).unwrap();
    let driver = scheduler.start_tasks(registry.clone()).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();

    let store = durable_store::Store::open(&path).unwrap();
    let tasks = TaskStore::new(&store);
    let children = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let records = tasks.list().unwrap();
            if let Some(parent) = records
                .iter()
                .find(|record| record.task.owner() == &TaskOwner::Conversation(conversation))
            {
                let children: Vec<_> = records
                    .iter()
                    .filter(|record| record.task.owner() == &TaskOwner::Task(parent.task.id()))
                    .filter(|record| {
                        matches!(record.task.state(), TaskState::Waiting(_))
                            && record.task.checkpoint().phase == "replay-safe-async-wait"
                            && record.task.checkpoint().data["checkpoint"]["parked_again"] == true
                    })
                    .cloned()
                    .collect();
                if children.len() == 2 {
                    break children;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("both children should have woken once and parked again");

    if replace_evidence && timing != ParkAbortTiming::RecoveredWake {
        for record in &children {
            let id = record.task.id();
            let arguments_key = format!("durable/checkpointable-cancel-subject/{id}/arguments");
            let arguments = store.get(arguments_key.as_bytes()).unwrap().unwrap();
            let mut proof: Value = serde_json::from_slice(&arguments.value).unwrap();
            let current_attempt = proof["attempt"].as_str().unwrap();
            let (key, entry, value) = if record.task.input()["value"] == "left" {
                let prefix = format!("durable/replay-safe-async/{id}/");
                let current_key = format!("{prefix}{current_attempt}/intent");
                let (old_key, _) = store
                    .list(prefix.as_bytes())
                    .unwrap()
                    .into_iter()
                    .find(|(key, _)| {
                        key.ends_with(b"/intent") && key.as_slice() != current_key.as_bytes()
                    })
                    .expect("the first park should have a separate execution intent");
                let old_key = std::str::from_utf8(&old_key).unwrap();
                let old_attempt = old_key
                    .strip_prefix(prefix.as_str())
                    .unwrap()
                    .strip_suffix("/intent")
                    .unwrap();
                proof["attempt"] = json!(old_attempt);
                (
                    arguments_key.into_bytes(),
                    arguments,
                    serde_json::to_vec(&proof).unwrap(),
                )
            } else {
                let key = format!("durable/replay-safe-async/{id}/{current_attempt}/intent/result")
                    .into_bytes();
                let entry = store.get(&key).unwrap().unwrap();
                let same_result = entry.value.clone();
                (key, entry, same_result)
            };
            store
                .commit(
                    &[Check {
                        key: key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put { key, value }],
                )
                .unwrap();
        }
    }

    let mut interrupted_reservations = Vec::new();
    let deliveries = if wake_before_abort {
        // With the driver stopped, control exactly when the next reservation
        // commits and leave its handler undispatched.
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        let mut harness = Harness::open_paused(&path, options.clone()).unwrap();
        for child in &children {
            let id = child.task.id();
            let parked = tasks.load(id).unwrap().unwrap();
            let TaskState::Waiting(WaitFor::RegistryChange { until_millis, .. }) =
                parked.task.state()
            else {
                panic!("expected the second park");
            };
            let saved = serde_json::to_value(&parked.task).unwrap();
            let park_attempt = &saved["retired_attempt_id"];
            assert!(park_attempt.is_string());
            assert!(matches!(
                tasks.poll_wait(&parked, *until_millis).unwrap(),
                WakeResult::Woken { signal: None }
            ));
            let ready = tasks.load(id).unwrap().unwrap().task;
            assert_eq!(ready.state(), &TaskState::Ready);
            assert_eq!(ready.checkpoint(), parked.task.checkpoint());
            assert!(!ready.abort_requested());

            if timing == ParkAbortTiming::Woken {
                harness.request_abort_task(id).unwrap();
                let aborted = tasks.load(id).unwrap().unwrap().task;
                assert_eq!(aborted.state(), &TaskState::Ready);
                assert_eq!(aborted.checkpoint(), parked.task.checkpoint());
                assert!(aborted.abort_requested());
                let saved = serde_json::to_value(&aborted).unwrap();
                assert_eq!(&saved["aborted_park_attempt"], park_attempt);
            }
        }

        if reserve_before_abort {
            let mut task_scheduler = harness.attach_tasks(registry.clone()).unwrap();
            let mut reserved = Vec::with_capacity(children.len());
            for _ in &children {
                let TickReservation::Invocation(invocation) =
                    task_scheduler.reserve_tick(0).unwrap()
                else {
                    panic!("expected a woken child reservation");
                };
                let id = invocation.task_id();
                let parked = children.iter().find(|child| child.task.id() == id).unwrap();
                let running = tasks.load(id).unwrap().unwrap().task;
                assert_eq!(running.state(), &TaskState::Running);
                assert_eq!(running.checkpoint(), parked.task.checkpoint());
                assert!(!running.abort_requested());
                let running = serde_json::to_value(&running).unwrap();
                let attempt = running["attempt_id"].as_str().unwrap();
                let park = serde_json::to_value(&parked.task).unwrap();
                assert_ne!(running["attempt_id"], park["retired_attempt_id"]);
                let dispatch =
                    format!("durable/checkpointable-cancel-subject/{id}/{attempt}/dispatch");
                assert!(store.get(dispatch.as_bytes()).unwrap().is_none());
                reserved.push(invocation);
            }

            if timing == ParkAbortTiming::RecoveredWake {
                // Execute both wakes so they record arguments. Reopen with
                // both reservations still running and their results uncommitted.
                let completed = tokio::task::spawn_blocking(move || {
                    reserved
                        .into_iter()
                        .map(|invocation| invocation.execute().unwrap())
                        .collect::<Vec<_>>()
                })
                .await
                .unwrap();
                for parked in &children {
                    let id = parked.task.id();
                    let running = tasks.load(id).unwrap().unwrap().task;
                    assert_eq!(running.state(), &TaskState::Running);
                    assert_eq!(running.checkpoint(), parked.task.checkpoint());
                    let wake = serde_json::to_value(&running).unwrap();
                    let park = serde_json::to_value(&parked.task).unwrap();
                    let key = format!("durable/checkpointable-cancel-subject/{id}/arguments")
                        .into_bytes();
                    let entry = store.get(&key).unwrap().unwrap();
                    let arguments: Value = serde_json::from_slice(&entry.value).unwrap();
                    assert_eq!(arguments["attempt"], wake["attempt_id"]);
                    assert_ne!(arguments["attempt"], park["retired_attempt_id"]);
                    if replace_evidence {
                        store
                            .commit(
                                &[Check {
                                    key: key.clone(),
                                    expected: Expected::Version(entry.version),
                                }],
                                &[Mutation::Put {
                                    key,
                                    value: entry.value,
                                }],
                            )
                            .unwrap();
                    }
                }
                drop(completed);
                drop(task_scheduler);
                drop(harness);
                harness = Harness::open_paused(&path, options.clone()).unwrap();
                task_scheduler = harness.attach_tasks(registry.clone()).unwrap();
                for parked in &children {
                    let recovered = tasks.load(parked.task.id()).unwrap().unwrap().task;
                    assert_eq!(recovered.state(), &TaskState::Ready);
                    assert_eq!(recovered.restarts(), 1);
                }
                // Leave one child ready and reserve the other without dispatch.
                let TickReservation::Invocation(invocation) =
                    task_scheduler.reserve_tick(0).unwrap()
                else {
                    panic!("expected to reserve a recovered wake");
                };
                reserved = vec![invocation];
            }

            for parked in &children {
                let id = parked.task.id();
                let expected = if reserved.iter().any(|invocation| invocation.task_id() == id) {
                    interrupted_reservations.push(id);
                    TaskState::Running
                } else {
                    TaskState::Ready
                };
                harness.request_abort_task(id).unwrap();
                let marked = tasks.load(id).unwrap().unwrap().task;
                assert_eq!(marked.state(), &expected);
                assert!(marked.abort_requested());
            }

            // Reopen with the committed marks and no live wake executor.
            drop(reserved);
            drop(task_scheduler);
            drop(harness);
            harness = Harness::open_paused(&path, options).unwrap();
        }

        let driver = harness.start_tasks(registry).unwrap();
        let cancel = pi_rs_core::CancellationToken::new();
        tokio::time::timeout(Duration::from_secs(15), async {
            for child in &children {
                driver
                    .wait_for_task(child.task.id(), &cancel)
                    .await
                    .unwrap();
            }
        })
        .await
        .unwrap();
        let deliveries = harness
            .subscribe_extension_reports()
            .unwrap()
            .read(0, 16)
            .unwrap();
        driver.shutdown().unwrap();
        deliveries
    } else {
        tokio::time::timeout(
            Duration::from_secs(15),
            scheduler.abort_and_wait(conversation),
        )
        .await
        .unwrap()
        .unwrap();
        let deliveries = scheduler
            .subscribe_extension_reports()
            .unwrap()
            .read(0, 16)
            .unwrap();
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        deliveries
    };
    let mut left_id = None;
    for record in children {
        let child = tasks.load(record.task.id()).unwrap().unwrap().task;
        assert_eq!(child.state(), &TaskState::Cancelled);
        assert_eq!(
            child.restarts(),
            u32::from(interrupted_reservations.contains(&child.id())),
            "an interrupted wake reservation without its own dispatch consumes a retry"
        );
        let left = child.input()["value"] == "left";
        if left {
            left_id = Some(child.id());
        }
        let expected = if replace_evidence {
            Value::Null
        } else if left {
            json!({"Err":"leaf subject unavailable"})
        } else {
            json!({"Ok":{"path":"normalized/path"}})
        };
        let saved = serde_json::to_value(&child).unwrap();
        assert_eq!(saved["nested_tool_subject"], expected);
    }
    let reports: Vec<_> = deliveries
        .into_iter()
        .filter(|delivery| delivery.batch.phase == "subject_dropped")
        .collect();
    if replace_evidence {
        assert!(reports.is_empty());
    } else {
        let [report] = reports.as_slice() else {
            panic!("expected the parked child's subject warning: {reports:?}");
        };
        assert_eq!(report.batch.operation_id, left_id.unwrap());
        assert_eq!(report.batch.conversation_id, conversation);
        assert_eq!(report.batch.reports[0].error, "leaf subject unavailable");
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn nested_execution_arguments_retry_without_waiting_for_sqlite_writer() {
    exercise_execution_arguments_writer_contention(false).await;
    exercise_execution_arguments_writer_contention(true).await;
}

#[cfg(feature = "test-hooks")]
async fn exercise_execution_arguments_writer_contention(cancel_during_retry: bool) {
    use pi_rs_durable::{
        task::TaskOwner, task_scheduler::hook_fence_test_hook, task_store::TaskStore,
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let reached = Arc::new(tokio::sync::Semaphore::new(0));
    let resume = Arc::new(tokio::sync::Semaphore::new(0));
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let (options, registry) = live_children_setup(
        entered.clone(),
        release.clone(),
        Some(dir.path().to_owned()),
        false,
        false,
        LiveChildrenParent::Controlled(LiveChildrenControl::PausePreparation {
            reached: reached.clone(),
            resume: resume.clone(),
        }),
        false,
    );
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), reached.acquire_many(2))
        .await
        .unwrap()
        .unwrap()
        .forget();

    let store = durable_store::Store::open(&path).unwrap();
    let records = TaskStore::new(&store).list().unwrap();
    let left = records
        .iter()
        .find(|record| {
            matches!(record.task.owner(), TaskOwner::Task(_))
                && record.task.input()["value"] == "left"
        })
        .unwrap();
    let left_id = left.task.id();
    let (busy_tx, busy_rx) = tokio::sync::oneshot::channel();
    let (resume_retry, wait_for_abort) = std::sync::mpsc::channel();
    hook_fence_test_hook::install(left_id, "execution-arguments-busy", move || {
        if cancel_during_retry {
            // Pause the retry after the SQLite busy result has released the task gate.
            hook_fence_test_hook::install(left_id, "execution-arguments-retry", move || {
                let _ = busy_tx.send(());
                wait_for_abort
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            });
        } else {
            let _ = busy_tx.send(());
        }
    });
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    resume.add_permits(2);
    let busy = tokio::time::timeout(Duration::from_secs(2), busy_rx).await;
    let started_while_locked = entered.available_permits();
    writer.execute_batch("ROLLBACK").unwrap();
    busy.expect("the argument record waited for SQLite's busy timeout")
        .unwrap();
    assert_eq!(started_while_locked, 0);

    let key = format!("durable/checkpointable-cancel-subject/{left_id}/arguments");
    if cancel_during_retry {
        let abort = scheduler.abort(conversation);
        resume_retry.send(()).unwrap();
        abort.unwrap();
        tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
            .await
            .unwrap()
            .unwrap();
        let left = TaskStore::new(&store).load(left_id).unwrap().unwrap();
        assert_eq!(left.task.state(), &TaskState::Cancelled);
        assert!(store.get(key.as_bytes()).unwrap().is_none());
        assert!(!dir.path().join("left").exists());
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        return;
    }

    tokio::time::timeout(Duration::from_secs(10), entered.acquire_many(2))
        .await
        .unwrap()
        .unwrap()
        .forget();
    let entry = store.get(key.as_bytes()).unwrap().unwrap();
    let proof: Value = serde_json::from_slice(&entry.value).unwrap();
    let reservation = serde_json::to_value(&left.task).unwrap();
    assert!(!reservation["attempt_id"].is_null());
    assert_eq!(proof["attempt"], reservation["attempt_id"]);
    assert_eq!(proof["arguments"]["path"], "normalized/path");

    release.add_permits(2);
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
        .await
        .unwrap()
        .unwrap();
    assert!(scheduler.conversation(conversation).unwrap().messages.iter().any(
        |message| matches!(message, Message::Tool { content, .. } if content == "left+right")
    ));
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn final_abort_skips_the_nested_subject_callback_and_warning() {
    use pi_rs_durable::{task::TaskOwner, task_store::TaskStore};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let (mut options, registry) = live_children_setup(
        entered.clone(),
        Arc::new(tokio::sync::Semaphore::new(0)),
        None,
        false,
        false,
        LiveChildrenParent::Controlled(LiveChildrenControl::CountSubjects(calls.clone())),
        false,
    );
    options.restart_limit = 1;
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), entered.acquire_many(2))
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::timeout(
        Duration::from_secs(15),
        scheduler.abort_and_wait(conversation),
    )
    .await
    .unwrap()
    .unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let tasks = TaskStore::new(&store).list().unwrap();
    let children: Vec<_> = tasks
        .iter()
        .filter(|row| matches!(row.task.owner(), TaskOwner::Task(_)))
        .collect();
    assert_eq!(children.len(), 2);
    for child in children {
        assert_eq!(child.task.state(), &TaskState::Cancelled);
        let record = serde_json::to_value(&child.task).unwrap();
        assert!(record["nested_tool_subject"].is_null());
        assert!(record["nested_cancel_subject"].is_null());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        !scheduler
            .extension_reports()
            .unwrap()
            .iter()
            .any(|batch| batch.phase == "subject_dropped")
    );
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn abort_ignores_replaced_execution_arguments() {
    exercise_immediately_admitted_siblings(true, false, false, true).await;
}

async fn exercise_immediately_admitted_siblings(
    abort: bool,
    unsafe_children: bool,
    unsafe_parent: bool,
    replaced_arguments: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let (options, registry) = live_children_setup(
        entered.clone(),
        release.clone(),
        None,
        false,
        unsafe_children,
        LiveChildrenParent::Checkpointable { unsafe_parent },
        false,
    );
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    match tokio::time::timeout(Duration::from_secs(6), entered.acquire_many(2)).await {
        Ok(permit) => permit.unwrap().forget(),
        Err(error) => panic!(
            "children did not enter: {error}; tasks: {:?}; conversation: {:?}",
            pi_rs_durable::task_store::TaskStore::new(&store).list(),
            scheduler.conversation(conversation)
        ),
    }
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let root = tasks
        .iter()
        .find(|entry| {
            entry.task.owner() == &pi_rs_durable::task::TaskOwner::Conversation(conversation)
        })
        .unwrap();
    assert_eq!(root.task.state(), &TaskState::Running);
    assert_eq!(
        tasks
            .iter()
            .filter(|entry| {
                entry.task.owner() == &pi_rs_durable::task::TaskOwner::Task(root.task.id())
                    && entry.task.state() == &TaskState::Running
            })
            .count(),
        2
    );
    if replaced_arguments {
        let right = tasks
            .iter()
            .find(|entry| entry.task.input()["value"] == "right")
            .unwrap();
        let key = format!(
            "durable/checkpointable-cancel-subject/{}/arguments",
            right.task.id()
        )
        .into_bytes();
        let entry = store.get(&key).unwrap().unwrap();
        let mut proof: Value = serde_json::from_slice(&entry.value).unwrap();
        proof["arguments"]["path"] = json!("substituted/path");
        store
            .commit(
                &[durable_store::Check {
                    key: key.clone(),
                    expected: durable_store::Expected::Version(entry.version),
                }],
                &[durable_store::Mutation::Put {
                    key,
                    value: serde_json::to_vec(&proof).unwrap(),
                }],
            )
            .unwrap();
    }
    if abort {
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            scheduler.abort_and_wait(conversation),
        )
        .await
        .unwrap();
        if unsafe_parent {
            assert!(matches!(
                result,
                Err(pi_rs_durable::runtime::Error::Invalid(reason))
                    if reason.contains("abort cleanup remains pending")
            ));
            assert!(
                scheduler
                    .conversation(conversation)
                    .unwrap()
                    .tool_results
                    .is_empty()
            );
        } else {
            result.unwrap();
        }
        let store = pi_rs_durable::task_store::TaskStore::new(&store);
        for child in tasks.iter().filter(|entry| {
            entry.task.owner() == &pi_rs_durable::task::TaskOwner::Task(root.task.id())
        }) {
            let cancelled = store.load(child.task.id()).unwrap().unwrap();
            assert_eq!(cancelled.task.state(), &TaskState::Cancelled);
            let task = serde_json::to_value(&cancelled.task).unwrap();
            let expected = if child.task.input()["value"] == "left" {
                json!({"Err":"leaf subject unavailable"})
            } else if replaced_arguments {
                Value::Null
            } else {
                json!({"Ok":{"path":"normalized/path"}})
            };
            assert_eq!(task["nested_tool_subject"], expected);
            assert!(task["nested_cancel_subject"].is_null());
        }
        let root = store.load(root.task.id()).unwrap().unwrap();
        assert!(serde_json::to_value(&root.task).unwrap()["nested_tool_subject"].is_null());
    } else {
        release.add_permits(2);
        tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
            .await
            .unwrap()
            .unwrap();
        assert!(scheduler.conversation(conversation).unwrap().messages.iter().any(
            |message| matches!(message, Message::Tool { content, .. } if content == "left+right")
        ));
    }
    let reports: Vec<_> = scheduler
        .extension_reports()
        .unwrap()
        .into_iter()
        .filter(|batch| batch.phase == "subject_dropped")
        .collect();
    let [batch] = reports.as_slice() else {
        panic!("expected a single nested subject report: {reports:?}");
    };
    assert_eq!(batch.conversation_id, conversation);
    assert!(tasks.iter().any(|entry| {
        entry.task.id() == batch.operation_id
            && entry.task.input()["value"] == "left"
            && entry.task.owner() == &pi_rs_durable::task::TaskOwner::Task(root.task.id())
    }));
    let [report] = batch.reports.as_slice() else {
        panic!("expected one subject diagnostic: {batch:?}");
    };
    assert_eq!(report.extension, "leaf");
    assert_eq!(report.operation, "subject");
    assert_eq!(report.error, "leaf subject unavailable");
    if !abort {
        let marker = format!(
            "runtime/extension-report-index/{conversation}/{}/subject_dropped",
            batch.operation_id
        );
        assert!(store.get(marker.as_bytes()).unwrap().is_some());
    }
    let indexed: Vec<_> = scheduler
        .subscribe_extension_reports()
        .unwrap()
        .read(0, 16)
        .unwrap()
        .into_iter()
        .filter(|delivery| delivery.batch.phase == "subject_dropped")
        .map(|delivery| delivery.batch)
        .collect();
    assert_eq!(indexed, reports);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    if abort {
        let (options, _) = live_children_setup(
            Arc::new(tokio::sync::Semaphore::new(0)),
            Arc::new(tokio::sync::Semaphore::new(0)),
            None,
            false,
            unsafe_children,
            LiveChildrenParent::Checkpointable { unsafe_parent },
            false,
        );
        let reopened = Scheduler::open(&path, options).unwrap();
        let indexed: Vec<_> = reopened
            .subscribe_extension_reports()
            .unwrap()
            .read(0, 16)
            .unwrap()
            .into_iter()
            .filter(|delivery| delivery.batch.phase == "subject_dropped")
            .map(|delivery| delivery.batch)
            .collect();
        assert_eq!(indexed, reports);
        reopened.shutdown().await.unwrap();
    }
}

fn restart_limit_setup(
    dir: &std::path::Path,
    pause_subject: bool,
    restore: Option<&str>,
) -> (Options, Registry) {
    let (mut options, registry) = live_children_setup(
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(0)),
        Some(dir.to_path_buf()),
        false,
        false,
        LiveChildrenParent::Controlled(LiveChildrenControl::RestartLimit {
            pause_subject,
            park_before_retry: restore == Some("wake"),
        }),
        false,
    );
    options.restart_limit = if restore.is_some() { 2 } else { 1 };
    (options, registry)
}

#[tokio::test]
async fn replay_safe_child_restart_limit_worker() {
    let Some(dir) = std::env::var_os("PI_CHILD_RESTART_LIMIT_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let stage = std::env::var("PI_CHILD_RESTART_LIMIT_STAGE").unwrap();
    let restore = std::env::var("PI_CHILD_RESTART_LIMIT_RESTORE").ok();
    let (options, registry) = restart_limit_setup(&dir, stage == "subject", restore.as_deref());
    let path = dir.join("db");
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    #[cfg(feature = "test-hooks")]
    if matches!(
        stage.as_str(),
        "resume-busy" | "resume-graph-conflict" | "resume-evidence-conflict"
    ) {
        use durable_store::{Check, Expected, Mutation};
        use pi_rs_durable::{
            task::TaskOwner, task_scheduler::hook_fence_test_hook, task_store::TaskStore,
        };

        let store = durable_store::Store::open(&path).unwrap();
        let child = TaskStore::new(&store)
            .list()
            .unwrap()
            .into_iter()
            .find(|record| {
                matches!(record.task.owner(), TaskOwner::Task(_))
                    && record.task.input()["value"] == "right"
            })
            .unwrap()
            .task
            .id();
        if stage == "resume-busy" {
            let observed = dir.join("subject-settlement-busy");
            hook_fence_test_hook::install(child, "interrupted-subject-settlement", move || {
                let writer = rusqlite::Connection::open(path).unwrap();
                writer.execute_batch("BEGIN IMMEDIATE").unwrap();
                hook_fence_test_hook::install(child, "interrupted-subject-busy", move || {
                    writer.execute_batch("ROLLBACK").unwrap();
                    std::fs::write(observed, b"busy").unwrap();
                });
            });
        } else {
            let other = scheduler
                .create_conversation(Config {
                    model: "test".into(),
                    system_prompt: String::new(),
                    max_output_tokens: 100,
                })
                .unwrap();
            let mut keys = vec![format!("runtime/conversation/{other}").into_bytes()];
            if stage == "resume-evidence-conflict" {
                keys.push(
                    format!("durable/checkpointable-cancel-subject/{child}/arguments").into_bytes(),
                );
            }
            let observed = dir.join("subject-settlement-conflict");
            hook_fence_test_hook::install(child, "interrupted-subject-settlement", move || {
                let mut checks = Vec::new();
                let mut changes = Vec::new();
                for key in keys {
                    let entry = store.get(&key).unwrap().unwrap();
                    checks.push(Check {
                        key: key.clone(),
                        expected: Expected::Version(entry.version),
                    });
                    changes.push(Mutation::Put {
                        key,
                        value: entry.value,
                    });
                }
                store.commit(&checks, &changes).unwrap();
                std::fs::write(observed, b"conflict").unwrap();
            });
        }
    }
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation_file = dir.join("conversation");
    if stage == "initial" {
        let conversation = scheduler
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 100,
            })
            .unwrap();
        std::fs::write(&conversation_file, conversation.to_string()).unwrap();
        scheduler.submit(conversation, None, "work".into()).unwrap();
        std::future::pending::<()>().await;
    }
    let conversation = std::fs::read_to_string(conversation_file)
        .unwrap()
        .parse()
        .unwrap();
    scheduler.schedule(conversation);
    scheduler.wait(conversation).await.unwrap();
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn replay_safe_child_at_restart_limit_uses_recorded_arguments_once() {
    exercise_restart_limit_subject(&[(false, "resume"), (true, "resume")]).await;
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn replay_safe_child_at_restart_limit_retries_busy_settlement_without_recomputing_subject() {
    exercise_restart_limit_subject(&[(false, "resume-busy")]).await;
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn replay_safe_child_at_restart_limit_retries_only_unchanged_evidence_after_graph_conflict() {
    exercise_restart_limit_subject(&[
        (false, "resume-graph-conflict"),
        (false, "resume-evidence-conflict"),
    ])
    .await;
}

async fn exercise_restart_limit_subject(cases: &[(bool, &str)]) {
    use pi_rs_durable::{task::TaskOwner, task_store::TaskStore};

    for &(interrupt_subject, resume) in cases {
        let dir = tempfile::tempdir().unwrap();
        let spawn = |stage: &str| {
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "replay_safe_child_restart_limit_worker"])
                .env("PI_CHILD_RESTART_LIMIT_DIR", dir.path())
                .env("PI_CHILD_RESTART_LIMIT_STAGE", stage)
                .kill_on_drop(true)
                .spawn()
                .unwrap()
        };
        let cuts: &[(&str, &[&str])] = if interrupt_subject {
            &[
                ("initial", &["left-preparing", "right"]),
                ("subject", &["subject-right"]),
            ]
        } else {
            &[("initial", &["left-preparing", "right"])]
        };
        for &(stage, markers) in cuts {
            let mut worker = spawn(stage);
            tokio::time::timeout(Duration::from_secs(15), async {
                while !markers.iter().all(|name| {
                    std::fs::metadata(dir.path().join(name)).is_ok_and(|file| file.len() > 0)
                }) {
                    assert!(worker.try_wait().unwrap().is_none());
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("worker did not reach the expected crash boundary");
            worker.kill().await.unwrap();
        }

        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = TaskStore::new(&store);
        let children: Vec<_> = tasks
            .list()
            .unwrap()
            .into_iter()
            .filter(|row| matches!(row.task.owner(), TaskOwner::Task(_)))
            .collect();
        assert_eq!(children.len(), 2);
        let mut worker = spawn(resume);
        let status = tokio::time::timeout(Duration::from_secs(15), worker.wait())
            .await
            .expect("restart-limit settlement did not finish")
            .unwrap();
        assert!(status.success());
        match resume {
            "resume-busy" => assert_eq!(
                std::fs::read(dir.path().join("subject-settlement-busy")).unwrap(),
                b"busy"
            ),
            "resume-graph-conflict" | "resume-evidence-conflict" => assert_eq!(
                std::fs::read(dir.path().join("subject-settlement-conflict")).unwrap(),
                b"conflict"
            ),
            _ => {}
        }

        for child in children {
            let task = tasks.load(child.task.id()).unwrap().unwrap().task;
            assert!(task.replay_safe());
            assert_eq!(task.restart_limit(), 1);
            assert!(matches!(
                task.state(),
                TaskState::Failed(reason) if reason == "restart limit"
            ));
            let right = task.input()["value"] == "right";
            let expected = if right && !interrupt_subject && resume != "resume-evidence-conflict" {
                json!({"Ok":{"path":"normalized/path"}})
            } else {
                Value::Null
            };
            assert_eq!(
                serde_json::to_value(&task).unwrap()["nested_tool_subject"],
                expected
            );
        }
        assert_eq!(std::fs::read(dir.path().join("right")).unwrap(), b"x");
        assert_eq!(
            std::fs::read(dir.path().join("subject-right")).unwrap(),
            b"x"
        );
        assert!(!dir.path().join("left").exists());
        assert!(!dir.path().join("subject-left").exists());
    }
}

#[tokio::test]
async fn replay_safe_child_at_restart_limit_after_an_undispatched_retry() {
    use durable_store::{Check, Expected, Mutation};
    use pi_rs_durable::{
        runtime::Harness, task::TaskOwner, task_scheduler::TickReservation, task_store::TaskStore,
    };

    for (restore, tamper) in [
        ("initial", None),
        ("initial", Some("rewrite")),
        ("initial", Some("forge")),
        ("wake", None),
        ("wake", Some("rewrite")),
        ("wake", Some("park-result")),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let spawn = |stage: &str| {
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "replay_safe_child_restart_limit_worker"])
                .env("PI_CHILD_RESTART_LIMIT_DIR", dir.path())
                .env("PI_CHILD_RESTART_LIMIT_STAGE", stage)
                .env("PI_CHILD_RESTART_LIMIT_RESTORE", restore)
                .kill_on_drop(true)
                .spawn()
                .unwrap()
        };
        let mut worker = spawn("initial");
        tokio::time::timeout(Duration::from_secs(15), async {
            while !["left-preparing", "right"].iter().all(|name| {
                std::fs::metadata(dir.path().join(name)).is_ok_and(|file| file.len() > 0)
            }) {
                assert!(worker.try_wait().unwrap().is_none());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("worker did not reach the execution boundary");
        worker.kill().await.unwrap();

        let store = durable_store::Store::open(&path).unwrap();
        let tasks = TaskStore::new(&store);
        let (options, registry) = restart_limit_setup(dir.path(), false, Some(restore));
        let harness = Harness::open_paused(&path, options).unwrap();
        let mut scheduler = harness.attach_tasks(registry).unwrap();
        let children: Vec<_> = tasks
            .list()
            .unwrap()
            .into_iter()
            .filter(|row| matches!(row.task.owner(), TaskOwner::Task(_)))
            .map(|row| {
                let task = row.task;
                assert_eq!(task.state(), &TaskState::Ready);
                assert_eq!(task.restarts(), 1);
                task
            })
            .collect();
        assert_eq!(children.len(), 2);

        let mut reservations = Vec::new();
        for _ in &children {
            let TickReservation::Invocation(reservation) = scheduler.reserve_tick(0).unwrap()
            else {
                panic!("expected an undispatched retry for a recovered child");
            };
            let id = reservation.task_id();
            let prior = children.iter().find(|child| child.id() == id).unwrap();
            let task = tasks.load(id).unwrap().unwrap().task;
            assert_eq!(task.state(), &TaskState::Running);
            assert_eq!(task.checkpoint(), prior.checkpoint());
            let state = serde_json::to_value(&task).unwrap();
            let attempt = state["attempt_id"].as_str().unwrap();
            let dispatch = format!("durable/checkpointable-cancel-subject/{id}/{attempt}/dispatch");
            assert!(store.get(dispatch.as_bytes()).unwrap().is_none());
            let arguments_key =
                format!("durable/checkpointable-cancel-subject/{id}/arguments").into_bytes();
            let arguments = store.get(&arguments_key).unwrap();

            if task.input()["value"] == "right" {
                let arguments = arguments.unwrap();
                let mut record: Value = serde_json::from_slice(&arguments.value).unwrap();
                assert_ne!(record["attempt"], state["attempt_id"]);
                assert_eq!(record["arguments"]["path"], "normalized/path");
                let change = match tamper {
                    Some("rewrite") => Some((arguments_key, arguments)),
                    Some("forge") => {
                        record["arguments"]["path"] = json!("forged");
                        let mut forged = arguments;
                        forged.value = serde_json::to_vec(&record).unwrap();
                        Some((arguments_key, forged))
                    }
                    Some("park-result") => {
                        let park = state["waking_park_attempt"].as_str().unwrap();
                        let key = format!("durable/replay-safe-async/{id}/{park}/intent/result")
                            .into_bytes();
                        let result = store.get(&key).unwrap().unwrap();
                        Some((key, result))
                    }
                    _ => None,
                };
                if let Some((key, entry)) = change {
                    store
                        .commit(
                            &[Check {
                                key: key.clone(),
                                expected: Expected::Version(entry.version),
                            }],
                            &[Mutation::Put {
                                key,
                                value: entry.value,
                            }],
                        )
                        .unwrap();
                }
            } else {
                assert!(arguments.is_none());
            }
            reservations.push(reservation);
        }
        // Leave the persisted retry reservations running without executing them.
        drop(reservations);
        drop(scheduler);
        drop(harness);

        let mut worker = spawn("resume");
        let status = tokio::time::timeout(Duration::from_secs(15), worker.wait())
            .await
            .expect("restart-limit settlement did not finish")
            .unwrap();
        assert!(status.success(), "{restore}, {tamper:?}");
        for child in children {
            let task = tasks.load(child.id()).unwrap().unwrap().task;
            assert_eq!(task.state(), &TaskState::Failed("restart limit".into()));
            let expected = if task.input()["value"] == "right" && tamper.is_none() {
                json!({"Ok":{"path":"normalized/path"}})
            } else {
                Value::Null
            };
            assert_eq!(
                serde_json::to_value(task).unwrap()["nested_tool_subject"],
                expected,
                "{restore}, {tamper:?}"
            );
        }
        assert_eq!(std::fs::read(dir.path().join("right")).unwrap(), b"x");
        assert!(!dir.path().join("left").exists());
        assert!(!dir.path().join("subject-left").exists());
        if tamper.is_none() {
            assert_eq!(
                std::fs::read(dir.path().join("subject-right")).unwrap(),
                b"x"
            );
        } else {
            assert!(!dir.path().join("subject-right").exists());
        }
    }
}

const RECEIPT_RECOVERY_RESTART_LIMIT: u32 = 2;

#[tokio::test]
async fn immediately_admitted_siblings_crash_worker() {
    let Some(dir) = std::env::var_os("PI_IMMEDIATE_CHILD_CRASH_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let unsafe_children = std::env::var_os("PI_IMMEDIATE_CHILD_UNSAFE").is_some();
    let unsafe_parent = std::env::var_os("PI_IMMEDIATE_PARENT_UNSAFE").is_some();
    let ordinary_root = std::env::var_os("PI_IMMEDIATE_ORDINARY_PARENT").is_some();
    let grandchildren = std::env::var_os("PI_IMMEDIATE_GRANDCHILDREN").is_some();
    let stop_after_receipt = std::env::var_os("PI_IMMEDIATE_CHILD_STOP_AFTER_RECEIPT").is_some();
    let receipt_recovery = std::env::var("PI_IMMEDIATE_CHILD_RECEIPT_RECOVERY").ok();
    let resume_receipt_recovery = receipt_recovery.as_deref() == Some("resume");
    let initial_restore = std::env::var_os("PI_IMMEDIATE_CHILD_INITIAL_RESTORE").is_some();
    let (mut options, registry) = live_children_setup(
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(
            if initial_restore || (unsafe_children || unsafe_parent) && !stop_after_receipt {
                0
            } else {
                2
            },
        )),
        Some(dir.clone()),
        !resume_receipt_recovery,
        unsafe_children,
        if resume_receipt_recovery {
            LiveChildrenParent::Controlled(LiveChildrenControl::HoldDuringReceiptRecovery)
        } else if initial_restore {
            LiveChildrenParent::Controlled(LiveChildrenControl::InitialRestore(Arc::new(
                std::sync::atomic::AtomicUsize::new(0),
            )))
        } else if stop_after_receipt {
            LiveChildrenParent::Controlled(LiveChildrenControl::HoldAfterUnsafeReceipt)
        } else if grandchildren {
            LiveChildrenParent::UnsafeWithParkedChild
        } else if ordinary_root {
            LiveChildrenParent::Ordinary { unsafe_parent }
        } else {
            LiveChildrenParent::Checkpointable { unsafe_parent }
        },
        resume_receipt_recovery,
    );
    if receipt_recovery.is_some() {
        options.restart_limit = RECEIPT_RECOVERY_RESTART_LIMIT;
    }
    let mut scheduler = Scheduler::open(dir.join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    if resume_receipt_recovery {
        let conversation = std::fs::read_to_string(dir.join("conversation"))
            .unwrap()
            .parse()
            .unwrap();
        scheduler.schedule(conversation);
        scheduler.wait(conversation).await.unwrap();
        assert!(
            scheduler
                .conversation(conversation)
                .unwrap()
                .tool_results
                .is_empty()
        );
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        return;
    }
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    std::fs::write(dir.join("conversation"), conversation.to_string()).unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    std::future::pending::<()>().await;
}

#[tokio::test]
async fn abort_of_recovered_initial_children_uses_only_verified_execution_arguments() {
    use durable_store::{Check, Expected, Mutation};
    use pi_rs_durable::{
        runtime::Harness, task::TaskOwner, task_scheduler::TickReservation, task_store::TaskStore,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    for (reserve_again, replace_arguments) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut worker = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "immediately_admitted_siblings_crash_worker"])
            .env("PI_IMMEDIATE_CHILD_CRASH_DIR", dir.path())
            .env("PI_IMMEDIATE_CHILD_INITIAL_RESTORE", "1")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !dir.path().join("left-preparing").exists() || !dir.path().join("right").exists()
            {
                assert!(worker.try_wait().unwrap().is_none());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("left should be preparing while right is executing");
        worker.kill().await.unwrap();

        let store = durable_store::Store::open(&path).unwrap();
        let tasks = TaskStore::new(&store);
        let children: Vec<_> = tasks
            .list()
            .unwrap()
            .into_iter()
            .filter(|record| matches!(record.task.owner(), TaskOwner::Task(_)))
            .map(|record| {
                let task = record.task;
                let dispatched = task.input()["value"] == "right";
                assert_eq!(task.state(), &TaskState::Running);
                assert_eq!(task.checkpoint().phase, "initial");
                let key = format!(
                    "durable/checkpointable-cancel-subject/{}/arguments",
                    task.id()
                )
                .into_bytes();
                assert_eq!(store.get(&key).unwrap().is_some(), dispatched);
                (task.id(), dispatched, key)
            })
            .collect();
        assert_eq!(children.len(), 2);
        let calls = Arc::new(AtomicUsize::new(0));
        let (options, registry) = live_children_setup(
            Arc::new(tokio::sync::Semaphore::new(0)),
            Arc::new(tokio::sync::Semaphore::new(0)),
            None,
            false,
            false,
            LiveChildrenParent::Controlled(LiveChildrenControl::InitialRestore(calls.clone())),
            false,
        );
        let mut harness = Harness::open_paused(&path, options.clone()).unwrap();
        let mut scheduler = harness.attach_tasks(registry.clone()).unwrap();
        for (id, _, _) in &children {
            let recovered = tasks.load(*id).unwrap().unwrap().task;
            assert_eq!(recovered.state(), &TaskState::Ready);
            assert_eq!(recovered.restarts(), 1);
        }

        let mut reservations = Vec::new();
        if reserve_again {
            for _ in &children {
                let TickReservation::Invocation(reservation) = scheduler.reserve_tick(0).unwrap()
                else {
                    panic!("expected to reserve a recovered child");
                };
                let id = reservation.task_id();
                assert!(children.iter().any(|(child, _, _)| *child == id));
                let task = tasks.load(id).unwrap().unwrap().task;
                assert_eq!(task.state(), &TaskState::Running);
                let snapshot = serde_json::to_value(&task).unwrap();
                let attempt = snapshot["attempt_id"].as_str().unwrap();
                let intent = format!("durable/replay-safe-async/{id}/{attempt}/intent");
                assert!(store.get(intent.as_bytes()).unwrap().is_none());
                reservations.push(reservation);
            }
        }
        for (id, dispatched, key) in &children {
            if *dispatched && replace_arguments {
                let entry = store.get(key).unwrap().unwrap();
                store
                    .commit(
                        &[Check {
                            key: key.clone(),
                            expected: Expected::Version(entry.version),
                        }],
                        &[Mutation::Put {
                            key: key.clone(),
                            value: entry.value,
                        }],
                    )
                    .unwrap();
            }
            harness.request_abort_task(*id).unwrap();
        }
        drop(reservations);
        drop(scheduler);
        drop(harness);

        let harness = Harness::open_paused(&path, options).unwrap();
        let driver = harness.start_tasks(registry).unwrap();
        let cancel = pi_rs_core::CancellationToken::new();
        for (id, dispatched, _) in children {
            tokio::time::timeout(Duration::from_secs(15), driver.wait_for_task(id, &cancel))
                .await
                .unwrap()
                .unwrap();
            let task = tasks.load(id).unwrap().unwrap().task;
            assert_eq!(task.state(), &TaskState::Cancelled);
            assert_eq!(task.restarts(), u32::from(reserve_again));
            let expected = if dispatched && !replace_arguments {
                json!({"Ok":{"path":"normalized/path"}})
            } else {
                Value::Null
            };
            let record = serde_json::to_value(&task).unwrap();
            assert_eq!(record["nested_tool_subject"], expected);
            assert!(record["nested_cancel_subject"].is_null());
            assert!(record["aborted_park_attempt"].is_null());
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            usize::from(!replace_arguments)
        );
        driver.shutdown().unwrap();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CrashEvidence {
    Original,
    ChangedArguments,
    MissingLeftDispatch,
    SavedReceipts,
    UnprovenReceipts,
}

#[tokio::test]
async fn immediately_admitted_siblings_reuse_results_after_process_loss() {
    exercise_live_children_recovery(false, false, false, false, CrashEvidence::Original).await;
}

#[tokio::test]
async fn interrupted_unsafe_live_children_are_never_replayed() {
    exercise_live_children_recovery(true, false, false, false, CrashEvidence::Original).await;
}

#[tokio::test]
async fn interrupted_unsafe_children_omit_subject_without_original_argument_evidence() {
    exercise_live_children_recovery(true, false, false, false, CrashEvidence::ChangedArguments)
        .await;
}

#[tokio::test]
async fn interrupted_unsafe_children_keep_subjects_after_receipt_before_settlement() {
    exercise_live_children_recovery(true, false, false, false, CrashEvidence::SavedReceipts).await;
}

#[tokio::test]
async fn repeatedly_interrupted_unsafe_child_receipt_recovery_stops_calling_subject() {
    use pi_rs_durable::{
        async_task_tool::read_unsafe_durable_receipts, task::TaskOwner, task_store::TaskStore,
    };

    let dir = tempfile::tempdir().unwrap();
    let spawn = |stage: &str| {
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "immediately_admitted_siblings_crash_worker"])
            .env("PI_IMMEDIATE_CHILD_CRASH_DIR", dir.path())
            .env("PI_IMMEDIATE_CHILD_UNSAFE", "1")
            .env("PI_IMMEDIATE_CHILD_STOP_AFTER_RECEIPT", "1")
            .env("PI_IMMEDIATE_CHILD_RECEIPT_RECOVERY", stage)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let recovery_marker = dir.path().join("recovery-subject");
    for interruption in 0..=RECEIPT_RECOVERY_RESTART_LIMIT {
        let (stage, markers): (&str, &[&str]) = if interruption == 0 {
            ("initial", &["receipt-left", "receipt-right"])
        } else {
            ("resume", &["recovery-subject"])
        };
        let mut worker = spawn(stage);
        tokio::time::timeout(Duration::from_secs(15), async {
            while !markers.iter().all(|name| dir.path().join(name).exists()) {
                assert!(worker.try_wait().unwrap().is_none());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("worker did not enter subject at the expected crash boundary");
        worker.kill().await.unwrap();
        if interruption > 0 {
            std::fs::remove_file(&recovery_marker).unwrap();
        }
    }

    let mut worker = spawn("resume");
    let status = tokio::time::timeout(Duration::from_secs(15), worker.wait())
        .await
        .expect("receipt recovery called subject past the restart limit")
        .unwrap();
    assert!(status.success());
    assert!(!recovery_marker.exists());
    assert!(dir.path().join("results-observed").exists());

    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = TaskStore::new(&store).list().unwrap();
    let children: Vec<_> = tasks
        .iter()
        .filter(|row| matches!(row.task.owner(), TaskOwner::Task(_)))
        .collect();
    assert_eq!(children.len(), 2);
    for child in children {
        let value = child.task.input()["value"].as_str().unwrap();
        assert_eq!(std::fs::read(dir.path().join(value)).unwrap(), b"x");
        assert!(matches!(
            child.task.state(),
            TaskState::Failed(reason) if reason.contains("requires reconciliation")
        ));
        let receipts = read_unsafe_durable_receipts(&store, child.task.id()).unwrap();
        let [receipt] = receipts.as_slice() else {
            panic!("expected exactly one saved receipt for {value}");
        };
        assert_eq!(receipt.outcome, Outcome::Succeeded(value.into()));
        let stored = serde_json::to_value(&child.task).unwrap();
        if value == "left" {
            assert!(stored["nested_tool_subject"].is_null());
        } else {
            assert_eq!(
                stored["nested_tool_subject"],
                json!({"Ok":{"path":"normalized/path"}})
            );
        }
    }
}

#[tokio::test]
async fn interrupted_unsafe_children_omit_subjects_for_unproven_receipts() {
    exercise_live_children_recovery(true, false, false, false, CrashEvidence::UnprovenReceipts)
        .await;
}

#[tokio::test]
async fn interrupted_unsafe_parent_does_not_restart_its_immediate_children() {
    exercise_live_children_recovery(false, true, false, false, CrashEvidence::Original).await;
}

#[tokio::test]
async fn interrupted_unsafe_parent_preserves_subjects_below_its_parked_child() {
    exercise_live_children_recovery(false, true, false, true, CrashEvidence::Original).await;
}

#[tokio::test]
async fn interrupted_unsafe_ordinary_parent_does_not_replay_children_or_parent() {
    exercise_live_children_recovery(false, true, true, false, CrashEvidence::Original).await;
}

#[tokio::test]
async fn interrupted_unsafe_parents_do_not_restore_unverified_child_subjects() {
    for ordinary_root in [false, true] {
        exercise_live_children_recovery(
            false,
            true,
            ordinary_root,
            false,
            CrashEvidence::ChangedArguments,
        )
        .await;
    }
}

#[tokio::test]
async fn interrupted_siblings_account_for_dispatch_evidence_independently() {
    exercise_live_children_recovery(
        false,
        true,
        false,
        false,
        CrashEvidence::MissingLeftDispatch,
    )
    .await;
}

#[tokio::test]
async fn keyed_ordinary_parent_reuses_child_results_after_process_loss() {
    exercise_live_children_recovery(false, false, true, false, CrashEvidence::Original).await;
}

async fn exercise_live_children_recovery(
    unsafe_children: bool,
    unsafe_parent: bool,
    ordinary_root: bool,
    grandchildren: bool,
    evidence: CrashEvidence,
) {
    use durable_store::{Check, Expected, Mutation};
    use pi_rs_durable::{
        async_task_tool::read_unsafe_durable_receipts, task::TaskOwner, task_store::TaskStore,
    };
    use std::process::{Child, Command};
    struct Kill(Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "immediately_admitted_siblings_crash_worker"])
        .env("PI_IMMEDIATE_CHILD_CRASH_DIR", dir.path());
    if unsafe_children {
        command.env("PI_IMMEDIATE_CHILD_UNSAFE", "1");
    }
    if unsafe_parent {
        command.env("PI_IMMEDIATE_PARENT_UNSAFE", "1");
    }
    if ordinary_root {
        command.env("PI_IMMEDIATE_ORDINARY_PARENT", "1");
    }
    if grandchildren {
        command.env("PI_IMMEDIATE_GRANDCHILDREN", "1");
    }
    let stop_after_receipt = matches!(
        evidence,
        CrashEvidence::SavedReceipts | CrashEvidence::UnprovenReceipts
    );
    if stop_after_receipt {
        command.env("PI_IMMEDIATE_CHILD_STOP_AFTER_RECEIPT", "1");
    }
    let mut worker = Kill(command.spawn().unwrap());
    let reached_boundary = || {
        if stop_after_receipt {
            ["receipt-left", "receipt-right"]
                .iter()
                .all(|key| dir.path().join(key).exists())
        } else if unsafe_children || unsafe_parent {
            ["left", "right"].iter().all(|key| {
                std::fs::metadata(dir.path().join(key)).is_ok_and(|file| file.len() == 1)
            })
        } else {
            dir.path().join("results-observed").exists()
        }
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        while !reached_boundary() {
            assert!(worker.0.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("children did not reach the expected crash boundary");
    worker.0.kill().unwrap();
    worker.0.wait().unwrap();
    let conversation: uuid::Uuid = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    let reports_before_restart: Vec<pi_rs_durable::runtime::ExtensionReportBatch> =
        durable_store::Store::open(dir.path().join("db"))
            .unwrap()
            .list(b"runtime/extension-report/")
            .unwrap()
            .iter()
            .map(|(_, entry)| serde_json::from_slice(&entry.value).unwrap())
            .filter(|batch: &pi_rs_durable::runtime::ExtensionReportBatch| {
                batch.phase == "subject_dropped"
            })
            .collect();
    assert_eq!(
        reports_before_restart.len(),
        usize::from(!unsafe_children && !unsafe_parent)
    );
    if stop_after_receipt {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = TaskStore::new(&store).list().unwrap();
        let children: Vec<_> = tasks
            .iter()
            .filter(|record| matches!(record.task.owner(), TaskOwner::Task(_)))
            .collect();
        assert_eq!(children.len(), 2);
        for record in children {
            let task = &record.task;
            let id = task.id();
            let attempt: uuid::Uuid =
                serde_json::from_value(serde_json::to_value(task).unwrap()["attempt_id"].clone())
                    .unwrap();
            let value = task.input()["value"].as_str().unwrap();
            assert_eq!(task.state(), &TaskState::Running);
            assert_eq!(task.checkpoint().phase, "initial");
            let receipts = read_unsafe_durable_receipts(&store, id).unwrap();
            let [receipt] = receipts.as_slice() else {
                panic!("expected exactly one saved receipt");
            };
            assert_eq!(receipt.attempt_id, attempt);
            assert_eq!(receipt.outcome, Outcome::Succeeded(value.into()));
            if evidence == CrashEvidence::UnprovenReceipts {
                let mutation = if value == "left" {
                    // Identical content still has a different commit provenance.
                    let key = format!("durable/unsafe-park-async/{id}/{attempt}/intent/receipt")
                        .into_bytes();
                    let original = store.get(&key).unwrap().unwrap();
                    Mutation::Put {
                        key,
                        value: original.value,
                    }
                } else {
                    // An older receipt can be valid reconciliation evidence
                    // without a proof binding it to the executed arguments.
                    let key =
                        format!("durable/checkpointable-cancel-subject/{id}/{attempt}/receipt")
                            .into_bytes();
                    assert!(store.contains_key(&key).unwrap());
                    Mutation::Delete { key }
                };
                store.commit(&[], &[mutation]).unwrap();
            }
        }
    }
    if matches!(
        evidence,
        CrashEvidence::ChangedArguments | CrashEvidence::MissingLeftDispatch
    ) {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        for record in TaskStore::new(&store).list().unwrap() {
            if !matches!(record.task.owner(), TaskOwner::Task(_))
                || (evidence == CrashEvidence::MissingLeftDispatch
                    && record.task.input()["value"] != "left")
            {
                continue;
            }
            let id = record.task.id();
            let arguments =
                format!("durable/checkpointable-cancel-subject/{id}/arguments").into_bytes();
            let entry = store.get(&arguments).unwrap().unwrap();
            let mut evidence: Value = serde_json::from_slice(&entry.value).unwrap();
            let checks = [Check {
                key: arguments.clone(),
                expected: Expected::Version(entry.version),
            }];
            let mutations = if record.task.input()["value"] == "left" {
                // Simulate a database written before separate argument evidence existed.
                let attempt = evidence["attempt"].as_str().unwrap();
                let dispatch =
                    format!("durable/checkpointable-cancel-subject/{id}/{attempt}/dispatch")
                        .into_bytes();
                assert!(store.contains_key(&dispatch).unwrap());
                vec![
                    Mutation::Delete { key: arguments },
                    Mutation::Delete { key: dispatch },
                ]
            } else {
                evidence["arguments"]["path"] = json!("replaced/path");
                vec![Mutation::Put {
                    key: arguments,
                    value: serde_json::to_vec(&evidence).unwrap(),
                }]
            };
            store.commit(&checks, &mutations).unwrap();
        }
    }
    let prior_ids = if unsafe_parent {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let records = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(records.len(), if grandchildren { 4 } else { 3 });
        let roots: Vec<_> = records
            .iter()
            .filter(|record| record.task.owner() == &TaskOwner::Conversation(conversation))
            .collect();
        assert_eq!(roots.len(), 1);
        let root = &roots[0].task;
        assert!(!root.replay_safe());
        assert_eq!(root.state(), &TaskState::Running);
        let root_id = root.id();
        let leaf_parent = if grandchildren {
            let middle = records
                .iter()
                .find(|record| record.task.owner() == &TaskOwner::Task(root_id))
                .expect("parked intermediate task");
            assert!(matches!(middle.task.state(), TaskState::Waiting(_)));
            middle.task.id()
        } else {
            root_id
        };
        let children: Vec<_> = records
            .iter()
            .filter(|record| record.task.owner() == &TaskOwner::Task(leaf_parent))
            .collect();
        assert_eq!(children.len(), 2);
        let mut values: Vec<_> = children
            .iter()
            .map(|record| {
                assert!(record.task.replay_safe());
                assert_eq!(record.task.state(), &TaskState::Running);
                record.task.input()["value"].as_str().unwrap().to_owned()
            })
            .collect();
        values.sort();
        assert_eq!(values, ["left", "right"]);
        let mut child_ids: Vec<_> = children.iter().map(|record| record.task.id()).collect();
        child_ids.sort();
        Some((root_id, leaf_parent, child_ids))
    } else {
        None
    };
    let (options, registry) = live_children_setup(
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(2)),
        Some(dir.path().to_owned()),
        false,
        unsafe_children,
        if stop_after_receipt {
            LiveChildrenParent::Controlled(LiveChildrenControl::ExpectUnsafeReceipt)
        } else if grandchildren {
            LiveChildrenParent::UnsafeWithParkedChild
        } else if ordinary_root {
            LiveChildrenParent::Ordinary { unsafe_parent }
        } else {
            LiveChildrenParent::Checkpointable { unsafe_parent }
        },
        unsafe_children,
    );
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    scheduler.schedule(conversation);
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(conversation))
        .await
        .unwrap()
        .unwrap();
    let state = scheduler.conversation(conversation).unwrap();
    let mut warned_child = None;
    if unsafe_parent {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let records = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(records.len(), if grandchildren { 4 } else { 3 });
        let (root_id, leaf_parent, child_ids) = prior_ids.unwrap();
        let root = records
            .iter()
            .find(|record| record.task.id() == root_id)
            .unwrap();
        assert_eq!(
            root.task.owner(),
            &pi_rs_durable::task::TaskOwner::Conversation(conversation)
        );
        assert!(!root.task.replay_safe());
        assert!(
            matches!(root.task.state(), TaskState::Failed(reason) if reason.contains("requires reconciliation"))
        );
        if grandchildren {
            let middle = records
                .iter()
                .find(|record| record.task.id() == leaf_parent)
                .unwrap();
            assert_eq!(middle.task.state(), &TaskState::Cancelled);
        }
        for id in child_ids {
            let child = records
                .iter()
                .find(|record| record.task.id() == id)
                .unwrap();
            assert_eq!(child.task.owner(), &TaskOwner::Task(leaf_parent));
            assert!(child.task.replay_safe());
            assert_eq!(child.task.state(), &TaskState::Cancelled);
            assert_eq!(child.task.restart_limit(), 2);
            let stored = serde_json::to_value(&child.task).unwrap();
            // Only a dispatch recorded with the original arguments proves
            // that this attempt ran the tool rather than an abort handler.
            let (restarts, expected) = match (evidence, child.task.input()["value"].as_str()) {
                (CrashEvidence::ChangedArguments, Some("left" | "right"))
                | (CrashEvidence::MissingLeftDispatch, Some("left")) => (1, Value::Null),
                (CrashEvidence::Original, Some("left")) => {
                    warned_child = Some(child.task.id());
                    (0, json!({"Err":"leaf subject unavailable"}))
                }
                (CrashEvidence::Original | CrashEvidence::MissingLeftDispatch, Some("right")) => {
                    (0, json!({"Ok":{"path":"normalized/path"}}))
                }
                (_, value) => panic!("unexpected child input or recovery evidence: {value:?}"),
            };
            assert_eq!(child.task.restarts(), restarts);
            assert_eq!(stored["nested_tool_subject"], expected);
            assert!(stored["nested_cancel_subject"].is_null());
        }
        assert!(state.tool_results.is_empty());
    } else if unsafe_children {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(tasks.len(), 3);
        assert!(tasks.iter().all(|stored| matches!(
            stored.task.state(), TaskState::Failed(reason) if reason.contains("requires reconciliation")
        )));
        for child in tasks
            .iter()
            .filter(|child| matches!(child.task.owner(), TaskOwner::Task(_)))
        {
            let receipts = read_unsafe_durable_receipts(&store, child.task.id()).unwrap();
            assert_eq!(receipts.len(), usize::from(stop_after_receipt));
            let stored = serde_json::to_value(&child.task).unwrap();
            let expected = match (evidence, child.task.input()["value"].as_str()) {
                (CrashEvidence::ChangedArguments | CrashEvidence::UnprovenReceipts, _) => {
                    Value::Null
                }
                (_, Some("left")) => {
                    warned_child = Some(child.task.id());
                    json!({"Err":"leaf subject unavailable"})
                }
                (_, Some("right")) => json!({"Ok":{"path":"normalized/path"}}),
                (_, value) => panic!("unexpected child input: {value:?}"),
            };
            assert_eq!(stored["nested_tool_subject"], expected);
            assert!(stored["nested_cancel_subject"].is_null());
        }
        assert!(
            state.tool_results.is_empty(),
            "published success for a child that requires reconciliation"
        );
    } else {
        assert!(state.messages.iter().any(|message| {
            matches!(message, Message::Tool { content, .. } if content == "left+right")
        }));
    }
    let reports_after_restart: Vec<_> = scheduler
        .subscribe_extension_reports()
        .unwrap()
        .read(0, 16)
        .unwrap()
        .into_iter()
        .map(|delivery| delivery.batch)
        .filter(|batch| batch.phase == "subject_dropped")
        .collect();
    if let Some(child) = warned_child {
        let [warning] = reports_after_restart.as_slice() else {
            panic!("expected exactly one recovery subject warning: {reports_after_restart:?}");
        };
        assert_eq!(warning.conversation_id, conversation);
        assert_eq!(warning.operation_id, child);
        let [report] = warning.reports.as_slice() else {
            panic!("expected one subject diagnostic: {warning:?}");
        };
        assert_eq!(report.extension, "leaf");
        assert_eq!(report.operation, "subject");
        assert_eq!(report.error, "leaf subject unavailable");
    } else {
        assert_eq!(reports_after_restart, reports_before_restart);
    }
    for key in ["left", "right"] {
        assert_eq!(std::fs::read(dir.path().join(key)).unwrap(), b"x");
    }
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    for key in ["left", "right"] {
        assert_eq!(std::fs::read(dir.path().join(key)).unwrap(), b"x");
    }
    if unsafe_parent || ordinary_root {
        let expected_attempts = if unsafe_parent { 1 } else { 2 };
        assert_eq!(
            std::fs::read(dir.path().join("parent-effects")).unwrap(),
            b"x".repeat(expected_attempts)
        );
    }
    if ordinary_root {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let records = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(records.len(), 3);
    }
}

struct StreamingTool {
    name: &'static str,
    advance: Arc<tokio::sync::Semaphore>,
    rejected_late: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Tool for StreamingTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }

    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        panic!("ordinary invoke")
    }
}

#[async_trait]
impl DurableAsyncTool for StreamingTool {
    fn output_limits(&self) -> pi_rs_durable::output::OutputLimits {
        use pi_rs_durable::output::{OutputLimits, Retain};
        if self.name == "leaf" {
            OutputLimits {
                max_bytes: 1024,
                max_lines: 1,
                retain: Retain::Tail,
            }
        } else {
            OutputLimits {
                max_bytes: 4096,
                max_lines: 2000,
                retain: Retain::Head,
            }
        }
    }

    async fn execute_durable(
        &self,
        args: Value,
        context: ToolContext,
        resume: DurableToolResume,
        host: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        if args["mode"] == "nested" {
            host.append_output("old line\nnested output").await?;
            self.advance.acquire().await.unwrap().forget();
            return host.complete_from_progress().await;
        }
        if let Some(checkpoint) = resume.checkpoint {
            let child: AsyncTaskCall =
                serde_json::from_value(checkpoint).map_err(|error| error.to_string())?;
            assert!(resume.ended.contains(&child.task_id()));
            self.advance.acquire().await.unwrap().forget();
            host.append_output("second attempt").await?;
            self.advance.acquire().await.unwrap().forget();
            return host.complete_from_progress().await;
        }
        host.report_progress(DurableToolProgress {
            details: Some(json!({"source":"stream"})),
            diagnostics: if args["mode"] == "diagnostics" {
                vec![pi_rs_durable::runtime::ToolDiagnostic {
                    severity: pi_rs_durable::runtime::DiagnosticSeverity::Warn,
                    code: Some("fixture".into()),
                    message: "checkpointable warning".into(),
                }]
            } else {
                Vec::new()
            },
            ..Default::default()
        })
        .await?;
        host.append_output("first").await?;
        if args["mode"] == "abort" {
            context.cancellation.cancelled().await;
            self.rejected_late.store(
                host.append_output("late").await.is_err(),
                std::sync::atomic::Ordering::SeqCst,
            );
            return Err("aborted".into());
        }
        self.advance.acquire().await.unwrap().forget();
        if args["mode"] == "wake" {
            let child = host
                .start_child("child", "leaf", json!({"mode":"nested"}))
                .await?;
            return Ok(DurableToolStep::Park {
                checkpoint: serde_json::to_value(&child).unwrap(),
                wait: DurableWait::All(vec![child]),
            });
        }
        host.append_output(" second").await?;
        if args["mode"] == "bounded" {
            host.append_output(&"猫".repeat(2_000)).await?;
            host.append_output(" after limit").await?;
        }
        self.advance.acquire().await.unwrap().forget();
        if args["mode"] == "explicit" {
            Ok(DurableToolStep::Complete(Outcome::Succeeded(String::new())))
        } else {
            host.complete_from_progress().await
        }
    }
}

async fn wait_for_stream_text(
    watch: &mut pi_rs_durable::runtime::ViewWatch,
    predicate: impl Fn(&DurableToolProgress) -> bool,
) -> DurableToolProgress {
    use pi_rs_durable::tool_progress::State;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let view = watch.next().await.unwrap().unwrap();
            if let Some(State::Running(Some(value))) = view.tool_progress {
                let progress: DurableToolProgress = serde_json::from_value(value).unwrap();
                if predicate(&progress) {
                    return progress;
                }
            }
        }
    })
    .await
    .expect("the live view did not show the expected committed output")
}

#[tokio::test]
async fn checkpointable_stream_is_live_and_fills_only_omitted_success_output() {
    for mode in [
        "inherited",
        "explicit",
        "bounded",
        "published-retention",
        "abort",
        "wake",
        "diagnostics",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let advance = Arc::new(tokio::sync::Semaphore::new(0));
        let rejected_late = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut registry = Registry::default();
        let leaf = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(StreamingTool {
                name: "leaf",
                advance: advance.clone(),
                rejected_late: rejected_late.clone(),
            }),
            "leaf",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        let adapter = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(StreamingTool {
                name: "root",
                advance: advance.clone(),
                rejected_late: rejected_late.clone(),
            }),
            "root",
            1,
            vec![leaf.clone()],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        let options = Options {
            model: Arc::new(ModelStub {
                arguments: json!({"mode":mode}).to_string(),
            }),
            tools: vec![adapter.register(), leaf.register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut scheduler = Scheduler::open(&path, options.clone()).unwrap();
        if mode == "published-retention" {
            scheduler
                .start_published_checkpointable_progress_retention(
                    Duration::from_millis(75),
                    Duration::from_millis(10),
                )
                .unwrap();
        }
        let driver = scheduler.start_tasks(registry).unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 100,
            })
            .unwrap();
        let mut watch = scheduler
            .watch_view(id, NonZeroUsize::MIN, Duration::from_millis(5))
            .unwrap();
        let progress_cursor = scheduler.progress_history_from_now(id).unwrap();
        let unified_cursor = scheduler.unified_history_from_now(id).unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        let first = wait_for_stream_text(&mut watch, |p| p.text == "first").await;
        let store = durable_store::Store::open(&path).unwrap();
        let task = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap()
            .into_iter()
            .find(|stored| stored.task.state() == &TaskState::Running)
            .unwrap()
            .task
            .id();
        assert_eq!(
            driver.checkpointable_tool_progress(task).unwrap(),
            Some(first)
        );
        assert!(
            scheduler
                .prune_finished_checkpointable_progress(task, NonZeroUsize::MIN)
                .is_err()
        );
        if mode == "published-retention" {
            assert!(
                scheduler
                    .progress_history(&progress_cursor, NonZeroUsize::new(32).unwrap())
                    .unwrap()
                    .records
                    .iter()
                    .flat_map(|record| &record.changes)
                    .any(|change| matches!(
                        change,
                        pi_rs_durable::runtime::ProgressHistoryChange::CheckpointableTool {
                            task: reported, progress, ..
                        } if *reported == task && progress.text == "first"
                    ))
            );
        }
        if mode == "abort" {
            tokio::time::timeout(Duration::from_secs(15), scheduler.abort_and_wait(id))
                .await
                .unwrap()
                .unwrap();
            assert!(rejected_late.load(std::sync::atomic::Ordering::SeqCst));
        } else {
            advance.add_permits(1);
            if mode == "wake" {
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        let tasks = pi_rs_durable::task_store::TaskStore::new(&store);
                        let child = tasks.list().unwrap().into_iter().find(|stored| {
                            stored.task.owner() == &pi_rs_durable::task::TaskOwner::Task(task)
                        });
                        if let Some(child) = child
                            && let Some(progress) = driver
                                .checkpointable_tool_progress(child.task.id())
                                .unwrap()
                        {
                            assert_eq!(progress.text, "nested output");
                            assert_eq!(progress.dropped_bytes, 9);
                            assert_eq!(progress.dropped_lines, 1);
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("nested progress did not become visible");
                assert!(driver.checkpointable_tool_progress(task).unwrap().is_none());
                advance.add_permits(1);
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        let current = driver.get(task).unwrap().unwrap();
                        if current.state() == &TaskState::Running
                            && current.checkpoint().phase == "replay-safe-async-wait"
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                assert!(driver.checkpointable_tool_progress(task).unwrap().is_none());
                assert!(
                    scheduler
                        .view(id, NonZeroUsize::MIN)
                        .unwrap()
                        .tool_progress
                        .is_none()
                );
                advance.add_permits(1);
            }
            let second = wait_for_stream_text(&mut watch, |p| {
                if mode == "bounded" {
                    p.text.len() as u64 + p.dropped_bytes
                        == ("first second".len() + "猫".len() * 2_000 + " after limit".len()) as u64
                } else if mode == "wake" {
                    p.text == "second attempt"
                } else {
                    p.text == "first second"
                }
            })
            .await;
            if mode == "wake" {
                assert_eq!(second.details, None);
            } else {
                assert_eq!(second.details, Some(json!({"source":"stream"})));
            }
            if mode == "bounded" {
                assert!(second.text.starts_with("first second猫"));
                assert!(second.text.len() <= 4_096);
                assert!(!second.text.contains("after limit"));
            }
            advance.add_permits(1);
            tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
                .await
                .unwrap()
                .unwrap();
            let conversation = scheduler.conversation(id).unwrap();
            let content = conversation
                .messages
                .iter()
                .find_map(|message| match message {
                    Message::Tool { content, .. } => Some(content.as_str()),
                    _ => None,
                })
                .unwrap();
            if mode == "explicit" {
                assert_eq!(content, "");
            } else if mode == "diagnostics" {
                assert!(content.starts_with(&second.text));
                assert!(content.contains("[warn] checkpointable warning"));
                assert_eq!(conversation.tool_results[0].diagnostics, second.diagnostics);
                assert!(!conversation.tool_results[0].is_error);
            } else {
                assert_eq!(content, second.text);
                assert_eq!(conversation.tool_results[0].details, second.details);
            }
        }
        assert!(driver.checkpointable_tool_progress(task).unwrap().is_none());
        assert!(
            scheduler
                .view(id, NonZeroUsize::MIN)
                .unwrap()
                .tool_progress
                .is_none()
        );
        let published = scheduler.conversation(id).unwrap().messages;
        let fork = matches!(mode, "bounded" | "published-retention").then(|| {
            let id = scheduler.fork(id).unwrap();
            (id, scheduler.conversation(id).unwrap().messages)
        });
        let mut preserved_markers = None;
        if mode == "bounded" {
            use durable_store::Mutation;
            let prefix = format!("durable/checkpointable-progress/{task}/");
            let entries = store.list(prefix.as_bytes()).unwrap();
            assert_eq!(entries.len(), 1);
            let orphan_progress = format!("{prefix}{}", uuid::Uuid::new_v4()).into_bytes();
            let observation = |key: &[u8]| [b"runtime/retention/".as_slice(), key].concat();
            let orphan_marker = observation(&orphan_progress);
            let malformed = b"runtime/retention/durable/checkpointable-progress/00000000-0000-0000-0000-000000000000/00000000-0000-0000-0000-000000000000".to_vec();
            let oversized_value = b"runtime/retention/durable/checkpointable-progress/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000000".to_vec();
            let mut oversized_key = malformed.clone();
            oversized_key.extend_from_slice(&[b'x'; 100]);
            let published_marker = b"runtime/expired-progress-payload/unrelated".to_vec();
            let put = |key, value| Mutation::Put { key, value };
            store
                .commit(
                    &[],
                    &[
                        put(orphan_progress.clone(), entries[0].1.value.clone()),
                        put(malformed.clone(), b"not json".to_vec()),
                        put(oversized_key.clone(), b"unknown".to_vec()),
                        put(oversized_value.clone(), vec![b'x'; 257]),
                        put(published_marker.clone(), b"keep".to_vec()),
                    ],
                )
                .unwrap();
            scheduler
                .start_checkpointable_progress_retention(
                    Duration::from_secs(2),
                    Duration::from_millis(10),
                )
                .unwrap();
            // Wait for the real worker to persist the observation, then mimic
            // old prune, which removed progress without removing this marker.
            tokio::time::timeout(Duration::from_secs(15), async {
                while store.get(&orphan_marker).unwrap().is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("worker did not observe the terminal progress");
            let marker_version = store.get(&orphan_marker).unwrap().unwrap().version;
            let progress_version = store.get(&orphan_progress).unwrap().unwrap().version;
            store
                .commit(
                    &[
                        durable_store::Check {
                            key: orphan_marker.clone(),
                            expected: durable_store::Expected::Version(marker_version),
                        },
                        durable_store::Check {
                            key: orphan_progress.clone(),
                            expected: durable_store::Expected::Version(progress_version),
                        },
                    ],
                    &[Mutation::Delete {
                        key: orphan_progress,
                    }],
                )
                .unwrap();
            tokio::time::timeout(Duration::from_secs(15), async {
                while !store.list(prefix.as_bytes()).unwrap().is_empty()
                    || store.get(&orphan_marker).unwrap().is_some()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("worker did not expire progress and reclaim the old-prune orphan");
            for marker in [
                &malformed,
                &oversized_key,
                &oversized_value,
                &published_marker,
            ] {
                assert!(store.contains_key(marker).unwrap());
            }
            preserved_markers = Some((
                malformed,
                oversized_key,
                oversized_value,
                published_marker,
                orphan_marker,
            ));
        } else {
            let mut deleted = 0;
            loop {
                let count = scheduler
                    .prune_finished_checkpointable_progress(task, NonZeroUsize::MIN)
                    .unwrap();
                if count == 0 {
                    break;
                }
                assert_eq!(count, 1);
                deleted += count;
            }
            assert_eq!(deleted, if mode == "wake" { 2 } else { 1 });
        }
        if mode == "published-retention" {
            let is_expired = |change: &pi_rs_durable::runtime::ProgressHistoryChange| {
                matches!(
                    change,
                    pi_rs_durable::runtime::ProgressHistoryChange::ExpiredCheckpointableTool {
                        task: reported, ..
                    } if *reported == task
                )
            };
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let page = scheduler
                        .progress_history(&progress_cursor, NonZeroUsize::new(32).unwrap())
                        .unwrap();
                    if page
                        .records
                        .iter()
                        .flat_map(|record| &record.changes)
                        .filter(|change| is_expired(change))
                        .count()
                        >= 2
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the retention worker expired both published reports");
            assert_eq!(scheduler.conversation(id).unwrap().messages, published);
            watch.close();
            driver.shutdown().unwrap();
            scheduler.shutdown().await.unwrap();
            let (fork, messages) = fork.unwrap();
            let reopened = Scheduler::open(&path, options).unwrap();
            assert_eq!(reopened.conversation(fork).unwrap().messages, messages);
            assert!(
                reopened
                    .progress_history(&progress_cursor, NonZeroUsize::new(32).unwrap())
                    .unwrap()
                    .records
                    .iter()
                    .flat_map(|record| &record.changes)
                    .any(is_expired)
            );
            reopened.shutdown().await.unwrap();
            continue;
        }
        let recorded: Vec<_> = scheduler
            .progress_history(&progress_cursor, NonZeroUsize::new(100).unwrap())
            .unwrap()
            .records
            .into_iter()
            .flat_map(|record| record.changes)
            .filter_map(|change| {
                if let pi_rs_durable::runtime::ProgressHistoryChange::CheckpointableTool {
                    task: reported,
                    attempt,
                    progress,
                } = change
                {
                    Some((reported, attempt, progress))
                } else {
                    None
                }
            })
            .collect();
        assert!(
            recorded
                .iter()
                .any(|(reported, _, progress)| *reported == task && progress.text == "first")
        );
        if mode == "wake" {
            assert!(recorded.iter().any(|(reported, _, progress)| {
                *reported != task && progress.text == "nested output"
            }));
            assert_ne!(recorded.first().unwrap().1, recorded.last().unwrap().1);
            assert_eq!(recorded.last().unwrap().2.text, "second attempt");
        }
        assert_eq!(scheduler.conversation(id).unwrap().messages, published);
        let history = scheduler
            .watch_unified_history(
                &unified_cursor,
                NonZeroUsize::new(255).unwrap(),
                Duration::from_millis(1),
            )
            .await
            .unwrap();
        assert!(history.commits.iter().any(|commit| {
            commit.snapshots.is_empty() && commit.applications.is_none()
                && commit.progress.iter().any(|frame| {
                    assert_eq!(frame.commit_sequence, commit.sequence);
                    frame.changes.iter().any(|change| matches!(
                        change,
                        pi_rs_durable::runtime::ProgressHistoryChange::CheckpointableTool { task: reported, progress, .. }
                            if *reported == task && progress.text == "first"
                    ))
                })
        }));
        assert!(
            history
                .commits
                .windows(2)
                .all(|pair| pair[0].sequence < pair[1].sequence)
        );
        watch.close();
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        if let Some((child, history)) = fork {
            let reopened = Scheduler::open(&path, options).unwrap();
            assert_eq!(reopened.conversation(child).unwrap().messages, history);
            assert_eq!(reopened.conversation(id).unwrap().messages, published);
            if let Some((
                malformed,
                oversized_key,
                oversized_value,
                published_marker,
                orphan_marker,
            )) = preserved_markers
            {
                let reopened_store = durable_store::Store::open(&path).unwrap();
                for marker in [
                    &malformed,
                    &oversized_key,
                    &oversized_value,
                    &published_marker,
                ] {
                    assert!(reopened_store.contains_key(marker).unwrap());
                }
                assert!(reopened_store.get(&orphan_marker).unwrap().is_none());
                assert_eq!(
                    reopened_store
                        .get(&published_marker)
                        .unwrap()
                        .unwrap()
                        .value,
                    b"keep"
                );
            }
            reopened.shutdown().await.unwrap();
        }
    }
}

struct ModelStub {
    arguments: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ForegroundFixture {
    Checkpointable,
    Ordinary,
    CodeMode,
    CodeModeDeadline,
}

impl ForegroundFixture {
    fn code_mode(self) -> bool {
        matches!(self, Self::CodeMode | Self::CodeModeDeadline)
    }
}

#[tokio::test]
async fn checkpointable_tool_starts_and_reattaches_to_a_foreground_subagent() {
    let directory = tempfile::tempdir().unwrap();
    exercise_foreground_delegation(
        directory.path(),
        false,
        None,
        ForegroundFixture::Checkpointable,
        false,
    )
    .await;
}

#[tokio::test]
async fn ordinary_tool_publishes_live_foreground_child_before_answer() {
    let directory = tempfile::tempdir().unwrap();
    exercise_foreground_delegation(
        directory.path(),
        false,
        None,
        ForegroundFixture::Ordinary,
        true,
    )
    .await;
}

#[tokio::test]
async fn checkpointable_foreground_subagent_crash_fixture() {
    if let Some(directory) = std::env::var_os("PI_FOREGROUND_CHILD_RESTART_DIR") {
        let mode = match std::env::var("PI_FOREGROUND_FIXTURE").as_deref() {
            Ok("ordinary") => ForegroundFixture::Ordinary,
            Ok("code-mode") => ForegroundFixture::CodeMode,
            _ => ForegroundFixture::Checkpointable,
        };
        exercise_foreground_delegation(
            std::path::Path::new(&directory),
            true,
            None,
            mode,
            mode == ForegroundFixture::CodeMode,
        )
        .await;
    }
}

#[tokio::test]
async fn checkpointable_foreground_subagent_reuses_answer_after_process_loss() {
    exercise_foreground_process_loss(ForegroundFixture::Checkpointable).await;
}

#[tokio::test]
async fn ordinary_tool_foreground_subagent_reuses_answer_after_process_loss() {
    exercise_foreground_process_loss(ForegroundFixture::Ordinary).await;
}

#[tokio::test]
async fn code_mode_foreground_subagent_resumes_same_owned_submission_after_process_loss() {
    exercise_foreground_process_loss(ForegroundFixture::CodeMode).await;
}

#[tokio::test]
async fn code_mode_foreground_subagent_keeps_the_host_call_deadline() {
    let directory = tempfile::tempdir().unwrap();
    exercise_foreground_delegation(
        directory.path(),
        false,
        None,
        ForegroundFixture::CodeModeDeadline,
        true,
    )
    .await;
}

async fn exercise_foreground_process_loss(mode: ForegroundFixture) {
    let directory = tempfile::tempdir().unwrap();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.env(
        "PI_FOREGROUND_FIXTURE",
        match mode {
            ForegroundFixture::Checkpointable => "checkpointable",
            ForegroundFixture::Ordinary => "ordinary",
            ForegroundFixture::CodeMode => "code-mode",
            ForegroundFixture::CodeModeDeadline => unreachable!("deadline test stays in-process"),
        },
    );
    let mut process = command
        .args([
            "--exact",
            "checkpointable_foreground_subagent_crash_fixture",
        ])
        .env("PI_FOREGROUND_CHILD_RESTART_DIR", directory.path())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let ready = if mode == ForegroundFixture::CodeMode {
        "parent-parked"
    } else {
        "child-answered"
    };
    while !directory.path().join(ready).exists() {
        if std::time::Instant::now() >= deadline || process.try_wait().unwrap().is_some() {
            let _ = process.kill();
            let _ = process.wait();
            panic!("foreground tool did not reach its persisted restart boundary");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    process.kill().unwrap();
    process.wait().unwrap();
    let root = std::fs::read_to_string(directory.path().join("parent"))
        .unwrap()
        .parse()
        .unwrap();
    exercise_foreground_delegation(directory.path(), false, Some(root), mode, false).await;
}

async fn exercise_foreground_delegation(
    directory: &std::path::Path,
    hold_after_answer: bool,
    resume: Option<uuid::Uuid>,
    mode: ForegroundFixture,
    observe_live: bool,
) {
    use pi_rs_durable::{
        async_task_tool::{
            ForegroundSubagentRequest, checkpointable_tool_with_foreground_subagent,
        },
        runtime::Status,
    };

    struct Delegate {
        stop_after_answer: Option<std::path::PathBuf>,
        mode: ForegroundFixture,
    }

    impl Delegate {
        async fn run_code_mode(&self, host: &dyn pi_rs_core::ToolHost) -> Outcome {
            use pi_rs_core::{CodeModeCall, CodeModeNext, CodeModeRound, CodeModeStart};
            assert!(host.supports_code_mode_rounds());
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            host.code_mode_start(CodeModeStart {
                fingerprint: "foreground-fixture".into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: i64::try_from(now).unwrap(),
                random_seed: 1,
                timeout_millis: (self.mode != ForegroundFixture::CodeModeDeadline)
                    .then_some(120_000),
                max_output_tokens: 100,
                tools: host.tools(),
                namespaces: Vec::new(),
                output_schemas: Default::default(),
                store: json!({}),
            })
            .await
            .unwrap();

            let input = json!({"key": "delegate", "prompt": "child input"});
            let mut calls: Vec<_> = [
                input.clone(),
                input,
                json!({"key": "delegate", "prompt": "conflict"}),
            ]
            .into_iter()
            .map(|arguments| CodeModeCall {
                name: "foreground_subagent".into(),
                arguments,
            })
            .collect();
            if self.mode == ForegroundFixture::CodeModeDeadline {
                calls.push(CodeModeCall {
                    name: "wait_forever".into(),
                    arguments: json!({}),
                });
            }
            let expected_deliveries = calls.len();
            let mut delivered = Vec::new();
            loop {
                let round = host
                    .advance_code_mode(CodeModeRound {
                        delivered: delivered.len(),
                        calls: std::mem::take(&mut calls),
                        finished: delivered.len() == expected_deliveries,
                    })
                    .await;
                match round {
                    Ok(CodeModeNext::Running) => tokio::time::sleep(Duration::from_millis(5)).await,
                    Ok(CodeModeNext::Parked) => return Outcome::Skipped("parked".into()),
                    Ok(CodeModeNext::Deliver { id, reply, .. }) => {
                        delivered.push((id, reply.outcome))
                    }
                    Ok(CodeModeNext::Finished) => break,
                    Err(reason) => return Outcome::Failed(reason),
                }
            }
            if self.mode == ForegroundFixture::CodeModeDeadline {
                delivered.sort_by_key(|(id, _)| *id);
                assert!(matches!(delivered[2], (3, Outcome::Failed(_))));
                assert_eq!(delivered[0].1, delivered[1].1);
                assert_eq!(
                    delivered[0].1,
                    Outcome::Unknown(
                        "foreground subagent did not settle before its deadline".into()
                    )
                );
                assert_eq!(
                    delivered[3],
                    (
                        4,
                        Outcome::Unknown("nested tool did not settle before its deadline".into())
                    )
                );
                return Outcome::Succeeded("caught child deadline".into());
            }
            assert_eq!(
                delivered.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                [3, 1, 2]
            );
            assert!(matches!(delivered[0].1, Outcome::Failed(_)));
            assert_eq!(delivered[1].1, delivered[2].1);
            assert!(matches!(
                delivered[1].1,
                Outcome::SucceededWithDetails { .. }
            ));
            delivered.remove(1).1
        }
    }
    #[async_trait]
    impl Tool for Delegate {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "root".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!()
        }

        async fn invoke_with_host(
            &self,
            _: Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            assert_eq!(
                host.tools()
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                if self.mode == ForegroundFixture::CodeModeDeadline {
                    vec!["wait_forever", "foreground_subagent"]
                } else {
                    vec!["foreground_subagent"]
                }
            );
            if self.mode.code_mode() {
                return self.run_code_mode(host.as_ref()).await;
            }
            let input = json!({"key": "delegate", "prompt": "child input"});
            let outcome = host.call("foreground_subagent", input.clone()).await;
            assert!(matches!(outcome, Outcome::SucceededWithDetails { .. }));
            assert_eq!(host.call("foreground_subagent", input).await, outcome);
            assert!(matches!(
                host.call(
                    "foreground_subagent",
                    json!({"key": "delegate", "prompt": "different input"})
                )
                .await,
                Outcome::Failed(_)
            ));
            assert!(matches!(
                host.call("foreground_subagent", json!({"key": "forbidden", "prompt": "another input", "allowed_tools": ["shell"]})).await,
                Outcome::Failed(_)
            ));
            if let Some(dir) = &self.stop_after_answer {
                std::fs::write(dir.join("child-answered"), b"ready").unwrap();
                std::future::pending::<()>().await;
            }
            outcome
        }
    }

    #[async_trait]
    impl DurableAsyncTool for Delegate {
        async fn execute_durable(
            &self,
            _: Value,
            _: ToolContext,
            _: DurableToolResume,
            host: &dyn DurableTaskHost,
        ) -> Result<DurableToolStep, String> {
            let request = || ForegroundSubagentRequest {
                key: "delegate".into(),
                config: Config {
                    model: "child".into(),
                    system_prompt: String::new(),
                    max_output_tokens: 100,
                },
                prompt: "child input".into(),
                allowed_tools: vec![],
            };
            let child = host.start_foreground_subagent(request()).await?;
            assert_eq!(host.start_foreground_subagent(request()).await?, child);
            let mut different_request = request();
            different_request.prompt = "different input".into();
            assert!(
                host.start_foreground_subagent(different_request)
                    .await
                    .is_err()
            );
            let Some(Status::Done { answer }) = host
                .wait_foreground_subagent(&child, Duration::from_secs(15))
                .await?
            else {
                return Err("foreground subagent did not settle successfully".into());
            };
            if let Some(dir) = &self.stop_after_answer {
                std::fs::write(dir.join("child-answered"), b"ready").unwrap();
                std::future::pending::<()>().await;
            }
            Ok(DurableToolStep::Complete(Outcome::SucceededWithDetails {
                output: answer,
                details: json!({"conversationId": child.child}),
            }))
        }
    }

    struct DelegateModel {
        directory: std::path::PathBuf,
        answer_gate: Option<Arc<tokio::sync::Semaphore>>,
    }
    #[async_trait]
    impl Model for DelegateModel {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
            if request.model == "child" {
                if let Some(gate) = &self.answer_gate {
                    gate.acquire().await.unwrap().forget();
                }
                use std::io::Write;
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(self.directory.join("model-invocations"))
                    .unwrap()
                    .write_all(b"x")
                    .unwrap();
                assert!(request.messages.iter().any(|message| {
                    matches!(message, Message::User { content } if content == "child input")
                }));
                assert!(request.tools.is_empty());
                return Ok(stream::iter(vec![
                    Ok(ModelEvent::Text("child answer".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])
                .boxed());
            }
            ModelStub {
                arguments: "{}".into(),
            }
            .stream(request)
            .await
        }
    }

    let mut registry = Registry::default();
    let delegate = Arc::new(Delegate {
        stop_after_answer: hold_after_answer.then(|| directory.to_owned()),
        mode,
    });
    let delegate: Arc<dyn DurableAsyncTool> = if mode != ForegroundFixture::Checkpointable {
        checkpointable_tool_with_foreground_subagent(
            delegate,
            Duration::from_secs(if mode == ForegroundFixture::CodeModeDeadline {
                3
            } else {
                15
            }),
            Config {
                model: "child".into(),
                system_prompt: String::new(),
                max_output_tokens: 100,
            },
            vec![],
        )
    } else {
        delegate
    };
    let child_tools = if mode == ForegroundFixture::CodeModeDeadline {
        use pi_rs_durable::{
            task::{Checkpoint, Task, WaitFor},
            task_scheduler::{Handler, Step},
            task_tool::TaskTool,
        };
        let handler: Arc<dyn Handler> = Arc::new(|_: &Task| {
            Ok(Step::Wait {
                checkpoint: Checkpoint {
                    phase: "waiting".into(),
                    data: Value::Null,
                },
                condition: WaitFor::Signal("never_sent".into()),
                children: vec![],
            })
        });
        assert!(registry.register_shared("wait-forever", true, handler.clone()));
        vec![Arc::new(TaskTool::new(
            ToolSpec {
                name: "wait_forever".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            },
            "wait-forever",
            true,
            1,
            handler,
        ))]
    } else {
        vec![]
    };
    let tool = register_conversation_replay_safe_durable_tool(
        &mut registry,
        delegate,
        "delegate-v1",
        1,
        child_tools,
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let answer_gate = observe_live.then(|| Arc::new(tokio::sync::Semaphore::new(0)));
    let mut scheduler = Scheduler::open_paused(
        directory.join("db"),
        Options {
            model: Arc::new(DelegateModel {
                directory: directory.to_owned(),
                answer_gate: answer_gate.clone(),
            }),
            tools: vec![tool.register()],
            restart_limit: 3,
            max_turns: 2,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
    )
    .unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let root = if let Some(root) = resume {
        scheduler.schedule(root);
        root
    } else {
        let root = scheduler
            .create_conversation(Config {
                model: "root".into(),
                system_prompt: String::new(),
                max_output_tokens: 100,
            })
            .unwrap();
        std::fs::write(directory.join("parent"), root.to_string()).unwrap();
        let mut watch = answer_gate.as_ref().map(|_| {
            scheduler
                .watch_view(root, NonZeroUsize::MIN, Duration::from_millis(5))
                .unwrap()
        });
        scheduler
            .submit(root, None, "delegate work".into())
            .unwrap();
        if let Some(gate) = answer_gate {
            let watch = watch.as_mut().unwrap();
            assert!(watch.initial.foreground_subagents.is_empty());
            let child = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let snapshot = watch.next().await.unwrap().unwrap();
                    if let [child] = snapshot.foreground_subagents.as_slice() {
                        assert!(
                            snapshot
                                .state
                                .submissions
                                .iter()
                                .any(|entry| entry.status == Status::Running)
                        );
                        break *child;
                    }
                }
            })
            .await
            .unwrap();
            let child_view = scheduler
                .foreground_subagent_view(root, child, NonZeroUsize::MIN)
                .unwrap();
            assert_eq!(child_view.state.submissions.len(), 1);
            assert!(!matches!(
                child_view.state.submissions[0].status,
                Status::Done { .. }
            ));
            assert!(!directory.join("model-invocations").exists());
            if mode.code_mode() {
                use pi_rs_durable::{
                    task::{TaskOwner, TaskState, WaitFor},
                    task_store::TaskStore,
                };
                let store = durable_store::Store::open(directory.join("db")).unwrap();
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if TaskStore::new(&store).list().unwrap().iter().any(|stored| {
                            stored.task.owner() == &TaskOwner::Conversation(root)
                                && matches!(stored.task.state(), TaskState::Waiting(WaitFor::CodeModeWork {
                                    submissions, children,
                                    submission_until_millis: Some(_), ..
                                }) if submissions.len() == 1
                                    && children.len() == usize::from(mode == ForegroundFixture::CodeModeDeadline))
                        }) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }).await.expect("Code Mode parent did not park on the child submission");
                if hold_after_answer {
                    std::fs::write(directory.join("parent-parked"), b"ready").unwrap();
                    std::future::pending::<()>().await;
                }
            }
            if mode == ForegroundFixture::CodeModeDeadline {
                use pi_rs_durable::{
                    task::{TaskOwner, TaskState},
                    task_store::TaskStore,
                };
                let store = durable_store::Store::open(directory.join("db")).unwrap();
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if TaskStore::new(&store).list().unwrap().iter().any(|stored| {
                            stored.task.owner() == &TaskOwner::Conversation(root)
                                && matches!(stored.task.state(), TaskState::Completing(value)
                                    if value["detail"] == "caught child deadline")
                        }) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the script did not handle the child deadline before the child settled");
                assert!(!directory.join("model-invocations").exists());
            }
            gate.add_permits(1);
        }
        root
    };
    tokio::time::timeout(Duration::from_secs(20), scheduler.wait(root))
        .await
        .expect("foreground scheduler did not settle")
        .unwrap();
    if mode.code_mode() {
        let finished = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let state = scheduler.conversation(root).unwrap();
                if state.submissions.iter().all(|submission| {
                    matches!(
                        submission.status,
                        Status::Done { .. } | Status::Unanswered { .. }
                    )
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            finished.is_ok(),
            "Code Mode parent stayed parked: {:?}",
            scheduler.blocked(root)
        );
    }
    let result = scheduler.conversation(root).unwrap();
    assert!(
        scheduler
            .view(root, NonZeroUsize::MIN)
            .unwrap()
            .foreground_subagents
            .is_empty()
    );
    if mode == ForegroundFixture::CodeModeDeadline {
        assert!(result.messages.iter().any(|message| {
            matches!(message, Message::Tool { content, .. } if content == "caught child deadline")
        }), "{:?}", result.messages);
        assert_eq!(
            std::fs::read(directory.join("model-invocations")).unwrap(),
            b"x"
        );
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        return;
    }
    assert!(
        result.messages.iter().any(
            |message| matches!(message, Message::Tool { content, .. } if content == "child answer")
        ),
        "{:?}",
        result.messages
    );
    let child: uuid::Uuid = serde_json::from_value(
        result.tool_results[0].details.as_ref().unwrap()["conversationId"].clone(),
    )
    .unwrap();
    assert_eq!(scheduler.conversation(child).unwrap().submissions.len(), 1);
    let settled = scheduler
        .foreground_subagent_view(root, child, NonZeroUsize::MIN)
        .unwrap();
    assert_eq!(
        settled.state.submissions[0].status,
        Status::Done {
            answer: "child answer".into()
        }
    );
    assert!(
        scheduler
            .foreground_subagent_view(uuid::Uuid::new_v4(), child, NonZeroUsize::MIN)
            .is_err()
    );

    let page = scheduler
        .scan_task_owned_subagents(result.tool_results[0].operation_id, None, 16)
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].child, child);
    assert_eq!(
        std::fs::read(directory.join("model-invocations")).unwrap(),
        b"x"
    );
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

#[async_trait]
impl Model for ModelStub {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
        let done = request
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. }));
        Ok(stream::iter(vec![Ok(ModelEvent::Complete {
            calls: if done {
                vec![]
            } else {
                vec![ToolCall {
                    id: "call".into(),
                    name: "root".into(),
                    arguments: self.arguments.clone(),
                }]
            },
            usage: None,
        })])
        .boxed())
    }
}
struct AsyncTool {
    name: &'static str,
    child: Option<&'static str>,
    gate: Option<Arc<std::sync::atomic::AtomicBool>>,
    early: bool,
}
#[async_trait]
impl Tool for AsyncTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        panic!("ordinary invoke")
    }
}
#[async_trait]
impl DurableAsyncTool for AsyncTool {
    async fn execute_durable(
        &self,
        _: Value,
        context: ToolContext,
        resume: DurableToolResume,
        host: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        let Some(child_name) = self.child else {
            if let Some(gate) = &self.gate {
                gate.store(true, std::sync::atomic::Ordering::SeqCst);
                loop {
                    tokio::select! {
                        _ = context.cancellation.cancelled() => return Err("cancelled".into()),
                        _ = tokio::time::sleep(Duration::from_millis(10)) => if !gate.load(std::sync::atomic::Ordering::SeqCst) { break; },
                    }
                }
            }
            if let Some(path) = std::env::var_os("PI_CONV_ASYNC_KILL_READY") {
                std::fs::write(path, "leaf-running").unwrap();
                std::future::pending::<()>().await;
            }
            return Ok(DurableToolStep::Complete(Outcome::Succeeded("leaf".into())));
        };
        if let Some(checkpoint) = resume.checkpoint {
            if self.name == "root"
                && let Some(path) = std::env::var_os("PI_CONV_ASYNC_KILL_WAKE")
            {
                std::fs::write(path, "root-woken").unwrap();
                std::future::pending::<()>().await;
            }
            let child: AsyncTaskCall =
                serde_json::from_value(checkpoint).map_err(|e| e.to_string())?;
            if !resume.ended.contains(&child.task_id()) {
                return Err("missing wake".into());
            }
            if !matches!(
                host.child_result(&child).await?,
                Some(AsyncTaskResult::Outcome(Outcome::Succeeded(_)))
            ) {
                return Err("missing result".into());
            }
            Ok(DurableToolStep::Complete(Outcome::Succeeded(
                self.name.into(),
            )))
        } else {
            let child = host.start_child("key", child_name, json!({})).await?;
            if self.early {
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    self.name.into(),
                )));
            }
            Ok(DurableToolStep::Park {
                checkpoint: serde_json::to_value(&child).unwrap(),
                wait: DurableWait::All(vec![child]),
            })
        }
    }
}
fn setup() -> (Options, Registry) {
    setup_with_gate(None, false, "{}")
}
fn setup_with_gate(
    gate: Option<Arc<std::sync::atomic::AtomicBool>>,
    early: bool,
    arguments: &str,
) -> (Options, Registry) {
    let mut registry = Registry::default();
    let mut adapters = vec![];
    let mut child = None;
    for (name, next) in [
        ("leaf", None),
        ("middle", Some("leaf")),
        ("root", Some("middle")),
    ] {
        let adapter = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(AsyncTool {
                name,
                child: next,
                early: early && name == "root",
                gate: if next.is_none() { gate.clone() } else { None },
            }),
            name,
            1,
            child.into_iter().collect(),
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        adapters.push(adapter.register());
        child = Some(adapter);
    }
    (
        Options {
            model: Arc::new(ModelStub {
                arguments: arguments.into(),
            }),
            tools: adapters,
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
    )
}
fn setup_unsafe_tree(unsafe_leaf: bool) -> (Options, Registry) {
    setup_unsafe_tree_with_gate(unsafe_leaf, None)
}
fn setup_unsafe_tree_with_gate(
    unsafe_leaf: bool,
    gate: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> (Options, Registry) {
    setup_unsafe_tree_with_cancel(unsafe_leaf, gate, None)
}

struct CancelMarker(std::path::PathBuf);
#[async_trait]
impl pi_rs_durable::async_task_tool::DurableParkCancel for CancelMarker {
    async fn cancel(&self, _: Value, _: Value, _: ToolContext) -> Result<(), String> {
        std::fs::write(&self.0, b"called").map_err(|error| error.to_string())
    }
}

fn setup_unsafe_tree_with_cancel(
    unsafe_leaf: bool,
    gate: Option<Arc<std::sync::atomic::AtomicBool>>,
    cancel_marker: Option<std::path::PathBuf>,
) -> (Options, Registry) {
    let mut registry = Registry::default();
    let mut adapters = vec![];
    let mut child = None;
    for (name, next) in [
        ("leaf", None),
        ("middle", Some("leaf")),
        ("root", Some("middle")),
    ] {
        let tool = Arc::new(AsyncTool {
            name,
            child: next,
            gate: if name == "leaf" { gate.clone() } else { None },
            early: false,
        });
        let adapter = if name == "root" && cancel_marker.is_some() {
            let identity_tool: Arc<dyn Tool> = tool.clone();
            let _identity =
                pi_rs_durable::nested_identity::register(&identity_tool, Some("backend-v1".into()))
                    .unwrap();
            pi_rs_durable::async_task_tool::register_conversation_unsafe_durable_tool_with_at_most_once_park_cancel(
                &mut registry, tool, name, 1, child.into_iter().collect(), "cancel-v1",
                Arc::new(CancelMarker(cancel_marker.clone().unwrap())),
                UnsafeDurableAuthorization::interruption_requires_reconciliation(),
            ).unwrap()
        } else if name != "leaf" || unsafe_leaf {
            register_conversation_unsafe_durable_tool(
                &mut registry,
                tool,
                name,
                1,
                child.into_iter().collect(),
                UnsafeDurableAuthorization::interruption_requires_reconciliation(),
            )
            .unwrap()
        } else {
            register_conversation_replay_safe_durable_tool(
                &mut registry,
                tool,
                name,
                1,
                child.into_iter().collect(),
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap()
        };
        adapters.push(adapter.register());
        child = Some(adapter);
    }
    (
        Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: adapters,
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
    )
}
#[tokio::test]
async fn conversation_unsafe_tree_executes_two_park_levels() {
    let dir = tempfile::tempdir().unwrap();
    let (options, registry) = setup_unsafe_tree(true);
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), scheduler.wait(id)).await;
    if !matches!(result, Ok(Ok(_))) {
        let tasks = pi_rs_durable::task_store::TaskStore::new(
            &durable_store::Store::open(dir.path().join("db")).unwrap(),
        )
        .list()
        .unwrap();
        panic!("result: {result:?}, tasks: {tasks:?}");
    }
    let conversation = scheduler.conversation(id).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(
        &durable_store::Store::open(dir.path().join("db")).unwrap(),
    )
    .list()
    .unwrap();
    assert!(
        conversation
            .messages
            .iter()
            .any(|m| matches!(m,Message::Tool {content,..} if content == "root")),
        "{conversation:?}, {tasks:?}"
    );
    driver.shutdown().unwrap();
}
#[tokio::test]
async fn conversation_executes_two_park_levels() {
    let dir = tempfile::tempdir().unwrap();
    let (options, registry) = setup();
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let c = scheduler.conversation(id).unwrap();
            if c.messages
                .iter()
                .any(|m| matches!(m,Message::Tool { content,.. } if content == "root"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if let Err(error) = done {
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        let report = driver.shutdown_with_pending().unwrap();
        panic!("{error}: {tasks:?}; failure: {:?}", report.failure());
    }
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn unsafe_conversation_rejects_selected_extension_before_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registry = Registry::default();
    let adapter = register_conversation_unsafe_durable_tool(
        &mut registry,
        Arc::new(UncertainUnsafeTool {
            late: false,
            started: started.clone(),
        }),
        "unhooked-root",
        1,
        vec![],
        UnsafeDurableAuthorization::interruption_requires_reconciliation(),
    )
    .unwrap();
    let options = Options {
        model: Arc::new(ModelStub {
            arguments: "{}".into(),
        }),
        tools: vec![adapter.register()],
        restart_limit: 4,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut extensions = pi_rs_durable::extension::Registry::default();
    extensions
        .install(pi_rs_durable::extension::Extension {
            name: "policy".into(),
            ..Default::default()
        })
        .unwrap();
    let mut scheduler =
        Scheduler::open_with_extensions(dir.path().join("db"), options, extensions).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler
        .select_extensions(id, vec!["policy".into()])
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), scheduler.wait(id))
            .await
            .unwrap()
            .is_err()
    );
    assert!(!started.load(std::sync::atomic::Ordering::SeqCst));
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    assert!(
        pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap()
            .is_empty()
    );
    drop(store);
    let _ = driver.shutdown_with_pending().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn conversation_checkpointable_kill_worker() {
    let Some(directory) = std::env::var_os("PI_CONV_ASYNC_KILL_DIR") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let (options, registry) = match std::env::var("PI_CONV_UNSAFE_TREE").ok().as_deref() {
        Some("unsafe-cancel") => {
            setup_unsafe_tree_with_cancel(true, None, Some(directory.join("cancel-called")))
        }
        Some("unsafe-leaf") => setup_unsafe_tree(true),
        Some("safe-leaf") => setup_unsafe_tree(false),
        _ => setup(),
    };
    let mut scheduler = Scheduler::open(directory.join("db"), options).unwrap();
    let _driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    std::fs::write(directory.join("conversation"), id.to_string()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    std::future::pending::<()>().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unsafe_park_wakes_after_kill_but_interrupted_unsafe_leaf_is_not_replayed() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    for unsafe_leaf in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Kill(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "conversation_checkpointable_kill_worker"])
                .env("PI_CONV_ASYNC_KILL_DIR", dir.path())
                .env("PI_CONV_ASYNC_KILL_READY", dir.path().join("ready"))
                .env(
                    "PI_CONV_UNSAFE_TREE",
                    if unsafe_leaf {
                        "unsafe-leaf"
                    } else {
                        "safe-leaf"
                    },
                )
                .spawn()
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(15), async {
            while !dir.path().join("ready").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        let id = std::fs::read_to_string(dir.path().join("conversation"))
            .unwrap()
            .parse()
            .unwrap();
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(
            tasks
                .iter()
                .filter(|t| matches!(t.task.state(), TaskState::Waiting(_)))
                .count(),
            2
        );
        let leaf = tasks
            .iter()
            .find(|t| t.task.state() == &TaskState::Running)
            .unwrap()
            .task
            .id();
        drop(store);
        let (options, registry) = setup_unsafe_tree(unsafe_leaf);
        let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
            .await
            .unwrap()
            .unwrap();
        let conversation = scheduler.conversation(id).unwrap();
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        let leaf_task = tasks.iter().find(|t| t.task.id() == leaf).unwrap();
        if unsafe_leaf {
            assert!(
                matches!(leaf_task.task.state(), TaskState::Failed(reason) if reason.contains("reconciliation")),
                "{tasks:?}"
            );
            assert!(
                !conversation
                    .messages
                    .iter()
                    .any(|m| matches!(m, Message::Tool { .. })),
                "{conversation:?}"
            );
        } else {
            assert!(
                matches!(leaf_task.task.state(), TaskState::Succeeded(_)),
                "{tasks:?}"
            );
            assert!(
                conversation
                    .messages
                    .iter()
                    .any(|m| matches!(m, Message::Tool {content,..} if content == "root")),
                "{conversation:?}"
            );
        }
        drop(store);
        let _ = driver.shutdown_with_pending().unwrap();
        scheduler.shutdown().await.unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn interrupted_woken_unsafe_conversation_root_never_replays() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "conversation_checkpointable_kill_worker"])
            .env("PI_CONV_ASYNC_KILL_DIR", dir.path())
            .env("PI_CONV_ASYNC_KILL_WAKE", dir.path().join("wake"))
            .env("PI_CONV_UNSAFE_TREE", "unsafe-leaf")
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while !dir.path().join("wake").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    let (options, registry) = setup_unsafe_tree(true);
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert!(
        !conversation
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. })),
        "{conversation:?}"
    );
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let root = tasks
        .iter()
        .find(|t| {
            matches!(
                t.task.owner(),
                pi_rs_durable::task::TaskOwner::Conversation(_)
            )
        })
        .unwrap();
    assert!(
        matches!(root.task.state(), TaskState::Failed(reason) if reason.contains("reconciliation")),
        "{tasks:?}"
    );
    assert_eq!(
        pi_rs_durable::async_task_tool::read_unsafe_durable_receipts(&store, root.task.id())
            .unwrap()
            .len(),
        0
    );
    drop(store);
    let _ = driver.shutdown_with_pending().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn interrupted_woken_unsafe_root_preserves_late_receipt_on_reopen() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "conversation_checkpointable_kill_worker"])
            .env("PI_CONV_ASYNC_KILL_DIR", dir.path())
            .env("PI_CONV_ASYNC_KILL_WAKE", dir.path().join("wake"))
            .env("PI_CONV_UNSAFE_TREE", "unsafe-leaf")
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while !dir.path().join("wake").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    // Simulate a receipt committed by an executor after its woken attempt was
    // interrupted. Recovery must retain it and never treat cancellation as
    // proof that the external execution had no outcome.
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let running = tasks
        .iter()
        .find(|t| {
            matches!(
                t.task.owner(),
                pi_rs_durable::task::TaskOwner::Conversation(_)
            )
        })
        .unwrap();
    assert_eq!(running.task.state(), &TaskState::Running);
    let attempt: uuid::Uuid =
        serde_json::from_value(serde_json::to_value(&running.task).unwrap()["attempt_id"].clone())
            .unwrap();
    let receipt = pi_rs_durable::async_task_tool::UnsafeDurableReceipt {
        task_id: running.task.id(),
        attempt_id: attempt,
        outcome: Outcome::Pending {
            reference: "late-remote-job".into(),
        },
    };
    let key = format!(
        "durable/unsafe-park-async/{}/{attempt}/intent/receipt",
        running.task.id()
    )
    .into_bytes();
    store
        .commit(
            &[durable_store::Check {
                key: key.clone(),
                expected: durable_store::Expected::Missing,
            }],
            &[durable_store::Mutation::Put {
                key,
                value: serde_json::to_vec(&receipt).unwrap(),
            }],
        )
        .unwrap();
    drop(store);
    let (options, registry) = setup_unsafe_tree(true);
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert!(
        !conversation
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. })),
        "{conversation:?}"
    );
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let root = tasks
        .iter()
        .find(|t| {
            matches!(
                t.task.owner(),
                pi_rs_durable::task::TaskOwner::Conversation(_)
            )
        })
        .unwrap();
    assert!(
        matches!(root.task.state(), TaskState::Failed(reason) if reason.contains("reconciliation")),
        "{tasks:?}"
    );
    let receipts =
        pi_rs_durable::async_task_tool::read_unsafe_durable_receipts(&store, root.task.id())
            .unwrap();
    assert!(receipts.iter().any(|receipt| matches!(&receipt.outcome, Outcome::Pending { reference } if reference == "late-remote-job")));

    drop(store);
    let _ = driver.shutdown_with_pending().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn interrupted_woken_cancel_registration_fails_closed_on_late_receipt() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "conversation_checkpointable_kill_worker"])
            .env("PI_CONV_ASYNC_KILL_DIR", dir.path())
            .env("PI_CONV_ASYNC_KILL_WAKE", dir.path().join("wake"))
            .env("PI_CONV_UNSAFE_TREE", "unsafe-cancel")
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while !dir.path().join("wake").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    // Simulate a receipt committed by an executor after its woken attempt was
    // interrupted. Recovery must retain it and never treat cancellation as
    // proof that the external execution had no outcome.
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let running = tasks
        .iter()
        .find(|t| {
            matches!(
                t.task.owner(),
                pi_rs_durable::task::TaskOwner::Conversation(_)
            )
        })
        .unwrap();
    assert_eq!(running.task.state(), &TaskState::Running);
    let attempt: uuid::Uuid =
        serde_json::from_value(serde_json::to_value(&running.task).unwrap()["attempt_id"].clone())
            .unwrap();
    let receipt = pi_rs_durable::async_task_tool::UnsafeDurableReceipt {
        task_id: running.task.id(),
        attempt_id: attempt,
        outcome: Outcome::Pending {
            reference: "late-remote-job".into(),
        },
    };
    let key = format!(
        "durable/unsafe-park-async/{}/{attempt}/intent/receipt",
        running.task.id()
    )
    .into_bytes();
    store
        .commit(
            &[durable_store::Check {
                key: key.clone(),
                expected: durable_store::Expected::Missing,
            }],
            &[durable_store::Mutation::Put {
                key,
                value: serde_json::to_vec(&receipt).unwrap(),
            }],
        )
        .unwrap();
    drop(store);
    let (options, registry) =
        setup_unsafe_tree_with_cancel(true, None, Some(dir.path().join("cancel-called")));
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let conversation = scheduler.conversation(id).unwrap();
    assert!(
        !conversation
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. })),
        "{conversation:?}"
    );
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let root = tasks
        .iter()
        .find(|t| {
            matches!(
                t.task.owner(),
                pi_rs_durable::task::TaskOwner::Conversation(_)
            )
        })
        .unwrap();
    assert!(
        matches!(root.task.state(), TaskState::Failed(reason) if reason.contains("reconciliation")),
        "{tasks:?}"
    );
    let receipts =
        pi_rs_durable::async_task_tool::read_unsafe_durable_receipts(&store, root.task.id())
            .unwrap();
    assert!(receipts.iter().any(|receipt| matches!(&receipt.outcome, Outcome::Pending { reference } if reference == "late-remote-job")));

    drop(store);
    let _ = driver.shutdown_with_pending().unwrap();
    assert!(!dir.path().join("cancel-called").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn conversation_two_park_levels_survive_kill_and_reopen() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "conversation_checkpointable_kill_worker"])
            .env("PI_CONV_ASYNC_KILL_DIR", dir.path())
            .env("PI_CONV_ASYNC_KILL_READY", dir.path().join("ready"))
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while !dir.path().join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    assert!(
        tasks
            .iter()
            .filter(|t| matches!(t.task.state(), pi_rs_durable::task::TaskState::Waiting(_)))
            .count()
            >= 2
    );
    drop(store);
    let (options, registry) = setup();
    let scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let c = scheduler.conversation(id).unwrap();
            if c.messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content, .. } if content == "root"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn conversation_abort_cancels_running_child_and_drains_two_parks() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (options, registry) = setup_with_gate(Some(gate.clone()), false, "{}");
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), scheduler.abort_and_wait(id))
        .await
        .unwrap()
        .unwrap();
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    assert_eq!(tasks.len(), 3);
    assert!(tasks.iter().all(|t| t.task.is_terminal()));
    assert!(
        tasks
            .iter()
            .all(|t| !matches!(t.task.state(), pi_rs_durable::task::TaskState::Succeeded(_)))
    );
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn unsafe_conversation_abort_drains_children_without_publishing_success() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (options, registry) = setup_unsafe_tree_with_gate(true, Some(gate.clone()));
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let abort = tokio::time::timeout(Duration::from_secs(10), scheduler.abort_and_wait(id))
        .await
        .unwrap();
    assert!(
        abort.is_err(),
        "unsafe aborted work requires reconciliation"
    );
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    assert_eq!(tasks.len(), 3);
    assert!(tasks.iter().all(|t| t.task.is_terminal()), "{tasks:?}");
    assert!(
        tasks
            .iter()
            .all(|t| !matches!(t.task.state(), TaskState::Succeeded(_))),
        "{tasks:?}"
    );
    assert!(
        !scheduler
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool {content,..} if content == "root"))
    );
    driver.shutdown().unwrap();
}

struct UncertainUnsafeTool {
    late: bool,
    started: Arc<std::sync::atomic::AtomicBool>,
}
#[async_trait]
impl Tool for UncertainUnsafeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[async_trait]
impl DurableAsyncTool for UncertainUnsafeTool {
    async fn execute_durable(
        &self,
        _: Value,
        ctx: ToolContext,
        _: DurableToolResume,
        _: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        self.started
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if self.late {
            ctx.cancellation.cancelled().await;
            Ok(DurableToolStep::Complete(Outcome::Succeeded(
                "external-effect-id".into(),
            )))
        } else {
            Ok(DurableToolStep::Complete(Outcome::Pending {
                reference: "remote-job-id".into(),
            }))
        }
    }
}
#[tokio::test]
async fn unsafe_conversation_retains_pending_and_late_abort_receipts() {
    for late in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut registry = Registry::default();
        let adapter = register_conversation_unsafe_durable_tool(
            &mut registry,
            Arc::new(UncertainUnsafeTool {
                late,
                started: started.clone(),
            }),
            "uncertain-root",
            1,
            vec![],
            UnsafeDurableAuthorization::interruption_requires_reconciliation(),
        )
        .unwrap();
        let options = Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: vec![adapter.register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: String::new(),
                max_output_tokens: 100,
            })
            .unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !started.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if late {
            let _ = tokio::time::timeout(Duration::from_secs(10), scheduler.abort_and_wait(id))
                .await
                .unwrap();
        } else {
            tokio::time::timeout(Duration::from_secs(10), scheduler.wait(id))
                .await
                .unwrap()
                .unwrap();
        }
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(tasks.len(), 1);
        let receipts = pi_rs_durable::async_task_tool::read_unsafe_durable_receipts(
            &store,
            tasks[0].task.id(),
        )
        .unwrap();
        let expected = if late {
            Outcome::Succeeded("external-effect-id".into())
        } else {
            Outcome::Pending {
                reference: "remote-job-id".into(),
            }
        };
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].outcome, expected);
        assert!(
            !scheduler
                .conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { .. }))
        );
        drop(store);
        let _ = driver.shutdown_with_pending().unwrap();
    }
}

#[tokio::test]
async fn retained_children_complete_after_parent_success() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (options, registry) = setup_with_gate(Some(gate.clone()), true, "{}");
    let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let store = durable_store::Store::open(dir.path().join("db")).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    assert!(tasks.iter().any(|t| matches!(t.task.owner(), pi_rs_durable::task::TaskOwner::Conversation(owner) if *owner == id) && matches!(t.task.state(), pi_rs_durable::task::TaskState::Completing(_))));
    gate.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let c = scheduler.conversation(id).unwrap();
            if c.messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content, .. } if content == "root"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn invalid_arguments_return_failed_tool_result_without_task_execution() {
    for arguments in [
        "{",
        "[]",
        &format!("{{\"value\":\"{}\"}}", "x".repeat(16 * 1024 * 1024)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (options, registry) = setup_with_gate(None, false, arguments);
        let mut scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 100,
            })
            .unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        tokio::time::timeout(Duration::from_secs(15), async { loop { let c = scheduler.conversation(id).unwrap(); if let Some(position) = c.messages.iter().position(|m| matches!(m, Message::Tool { content, .. } if content.contains("invalid checkpointable arguments"))) && c.messages[position + 1..].iter().any(|m| matches!(m, Message::Assistant { .. })) { break; } tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        assert!(
            pi_rs_durable::task_store::TaskStore::new(&store)
                .list()
                .unwrap()
                .is_empty()
        );
        driver.shutdown().unwrap();
    }
}

struct InvalidPreparedTool(Arc<std::sync::atomic::AtomicUsize>, bool);
#[async_trait]
impl Tool for InvalidPreparedTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: "".into(),
            parameters: json!({"type":"object","required":["required"]}),
        }
    }
    async fn prepare_arguments(&self, _: Value) -> pi_rs_core::ExtensionResult<Value> {
        if let Some(path) = std::env::var_os("PI_UNSAFE_PREP_CUT") {
            std::fs::write(path, "entered").unwrap();
            std::future::pending::<()>().await;
        }
        if self.1 {
            Err("private preparation details".into())
        } else {
            Ok(json!({"wrong":true}))
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[async_trait]
impl DurableAsyncTool for InvalidPreparedTool {
    async fn execute_durable(
        &self,
        _: Value,
        _: ToolContext,
        _: DurableToolResume,
        _: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(DurableToolStep::Complete(Outcome::Succeeded(
            "must not execute".into(),
        )))
    }
}
fn invalid_prepared_setup(
    count: Arc<std::sync::atomic::AtomicUsize>,
    fail: bool,
) -> (Options, Registry) {
    let mut registry = Registry::default();
    let adapter = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(InvalidPreparedTool(count, fail)),
        "invalid-prepared",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    (
        Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: vec![adapter.register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
    )
}
#[tokio::test]
async fn invalid_prepared_arguments_fail_without_tool_execution_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (options, registry) = invalid_prepared_setup(count.clone(), false);
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10),async { loop { let c=scheduler.conversation(id).unwrap(); if let Some(pos)=c.messages.iter().position(|m| matches!(m,Message::Tool {content,..} if content.contains("normalized arguments do not match schema"))) && c.messages[pos+1..].iter().any(|m| matches!(m,Message::Assistant {..})) { break; } tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    let (options, registry) = invalid_prepared_setup(count.clone(), false);
    let scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    assert!(scheduler.conversation(id).unwrap().messages.iter().any(|m| matches!(m,Message::Tool {content,..} if content.contains("normalized arguments do not match schema"))));
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    driver.shutdown().unwrap();
}

struct ValidatingRoot(Arc<std::sync::atomic::AtomicUsize>);
#[async_trait]
impl Tool for ValidatingRoot {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: "".into(),
            parameters: json!({"type":"object","required":["required"]}),
        }
    }
    async fn prepare_arguments(&self, _: Value) -> pi_rs_core::ExtensionResult<Value> {
        Ok(json!({"required":true}))
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[async_trait]
impl DurableAsyncTool for ValidatingRoot {
    async fn execute_durable(
        &self,
        _: Value,
        _: ToolContext,
        resume: DurableToolResume,
        host: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if resume.checkpoint.is_some() {
            return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                "unexpected".into(),
            )));
        }
        let child = host.start_child("leaf", "leaf", json!({})).await?;
        Ok(DurableToolStep::Park {
            checkpoint: serde_json::to_value(&child).unwrap(),
            wait: DurableWait::All(vec![child]),
        })
    }
}
#[tokio::test]
async fn malformed_resumed_arguments_do_not_run_tool_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registry = Registry::default();
    let leaf = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(AsyncTool {
            name: "leaf",
            child: None,
            early: false,
            gate: Some(gate.clone()),
        }),
        "leaf",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let root = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(ValidatingRoot(count.clone())),
        "valid-root",
        1,
        vec![leaf.clone()],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let options = Options {
        model: Arc::new(ModelStub {
            arguments: "{}".into(),
        }),
        tools: vec![root.register(), leaf.register()],
        restart_limit: 4,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    let root=tasks.iter().find(|t| matches!(t.task.owner(),pi_rs_durable::task::TaskOwner::Conversation(owner) if *owner==id)).unwrap();
    assert!(matches!(root.task.state(), TaskState::Waiting(_)));
    let root_id = root.task.id();
    let mut value = serde_json::to_value(&root.task).unwrap();
    value["checkpoint"]["data"]["arguments"] = json!({});
    let mut key = b"durable/task/".to_vec();
    key.extend_from_slice(root_id.as_bytes());
    store
        .commit(
            &[durable_store::Check {
                key: key.clone(),
                expected: durable_store::Expected::Version(root.version),
            }],
            &[durable_store::Mutation::Put {
                key,
                value: serde_json::to_vec(&value).unwrap(),
            }],
        )
        .unwrap();
    gate.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let task = pi_rs_durable::task_store::TaskStore::new(&store)
                .load(root_id)
                .unwrap()
                .unwrap();
            if matches!(task.task.state(), TaskState::Failed(_)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn prepare_error_is_known_failure_without_execution_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (options, registry) = invalid_prepared_setup(count.clone(), true);
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10),async { loop { let c=scheduler.conversation(id).unwrap(); if let Some(pos)=c.messages.iter().position(|m| matches!(m,Message::Tool {content,..} if content.contains("argument preparation failed"))) && c.messages[pos+1..].iter().any(|m| matches!(m,Message::Assistant {..})) { break; } tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    let (options, registry) = invalid_prepared_setup(count.clone(), true);
    let scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let c = scheduler.conversation(id).unwrap();
    assert!(c.messages.iter().any(|m| matches!(m,Message::Tool {content,..} if content.contains("argument preparation failed") && !content.contains("private preparation details"))));
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    driver.shutdown().unwrap();
}

#[cfg(unix)]
struct CrashThenInvalid {
    directory: std::path::PathBuf,
    fail: bool,
}
#[cfg(unix)]
#[async_trait]
impl Tool for CrashThenInvalid {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: "".into(),
            parameters: json!({"type":"object","required":["valid"]}),
        }
    }
    async fn prepare_arguments(&self, _: Value) -> pi_rs_core::ExtensionResult<Value> {
        if self.directory.join("executed").exists() {
            if self.fail {
                Err("retry preparation error".into())
            } else {
                Ok(json!({"invalid":true}))
            }
        } else {
            Ok(json!({"valid":true}))
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[cfg(unix)]
#[async_trait]
impl DurableAsyncTool for CrashThenInvalid {
    async fn execute_durable(
        &self,
        _: Value,
        _: ToolContext,
        _: DurableToolResume,
        _: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        std::fs::write(self.directory.join("executed"), "started").unwrap();
        std::future::pending::<()>().await;
        unreachable!()
    }
}
#[cfg(unix)]
fn crash_then_invalid_setup(directory: &std::path::Path, fail: bool) -> (Options, Registry) {
    let mut registry = Registry::default();
    let root = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(CrashThenInvalid {
            directory: directory.to_owned(),
            fail,
        }),
        "crash-then-invalid",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    (
        Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: vec![root.register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
    )
}
#[cfg(unix)]
#[tokio::test]
async fn crash_then_invalid_prepare_worker() {
    let Some(path) = std::env::var_os("PI_CONV_PREPARE_CRASH_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(path);
    let fail = std::env::var_os("PI_CONV_PREPARE_CRASH_ERROR").is_some();
    let (options, registry) = crash_then_invalid_setup(&dir, fail);
    let mut scheduler = Scheduler::open(dir.join("db"), options).unwrap();
    let _driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    std::fs::write(dir.join("conversation"), id.to_string()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    std::future::pending::<()>().await;
}
#[cfg(unix)]
#[tokio::test]
async fn crash_after_execution_then_prepare_failure_remains_uncertain() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "crash_then_invalid_prepare_worker"])
            .env("PI_CONV_PREPARE_CRASH_DIR", dir.path());
        if fail {
            cmd.env("PI_CONV_PREPARE_CRASH_ERROR", "1");
        }
        let mut process = Kill(cmd.spawn().unwrap());
        tokio::time::timeout(Duration::from_secs(10), async {
            while !dir.path().join("executed").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        process.0.kill().unwrap();
        process.0.wait().unwrap();
        let id: uuid::Uuid = std::fs::read_to_string(dir.path().join("conversation"))
            .unwrap()
            .parse()
            .unwrap();
        let (options, registry) = crash_then_invalid_setup(dir.path(), fail);
        let scheduler = Scheduler::open(dir.path().join("db"), options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some((_, reason)) = scheduler.blocked(id).unwrap()
                    && !reason.starts_with("pending task:")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let c = scheduler.conversation(id).unwrap();
        assert!(
            !c.messages.iter().any(|m| matches!(m, Message::Tool { .. })),
            "previous external effect must not be reported as a known failure"
        );
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert!(matches!(tasks[0].task.state(), TaskState::Failed(_)));
        driver.shutdown().unwrap();
    }
}

fn unsafe_invalid_prepared_setup(
    count: Arc<std::sync::atomic::AtomicUsize>,
    fail: bool,
) -> (Options, Registry) {
    let mut registry = Registry::default();
    let adapter = register_conversation_unsafe_durable_tool(
        &mut registry,
        Arc::new(InvalidPreparedTool(count, fail)),
        "unsafe-invalid-prepared",
        1,
        vec![],
        UnsafeDurableAuthorization::interruption_requires_reconciliation(),
    )
    .unwrap();
    (
        Options {
            model: Arc::new(ModelStub {
                arguments: "{}".into(),
            }),
            tools: vec![adapter.register()],
            restart_limit: 4,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        },
        registry,
    )
}
#[tokio::test]
async fn unsafe_first_prepare_rejection_reaches_model_without_dispatch() {
    for (fail, expected) in [
        (true, "argument preparation failed"),
        (false, "normalized arguments do not match schema"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (options, registry) = unsafe_invalid_prepared_setup(calls.clone(), fail);
        let mut scheduler = Scheduler::open(&path, options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 100,
            })
            .unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let c = scheduler.conversation(id).unwrap();
                if let Some(i) = c.messages.iter().position(
                    |m| matches!(m, Message::Tool { content, .. } if content.contains(expected)),
                ) && c.messages[i + 1..]
                    .iter()
                    .any(|m| matches!(m, Message::Assistant { .. }))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let store = durable_store::Store::open(&path).unwrap();
        let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
            .list()
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert!(matches!(tasks[0].task.state(), TaskState::Succeeded(_)));
        assert!(
            pi_rs_durable::async_task_tool::read_unsafe_durable_receipts(
                &store,
                tasks[0].task.id()
            )
            .unwrap()
            .is_empty()
        );
        let entries = store
            .list(format!("durable/unsafe-park-async/{}/", tasks[0].task.id()).as_bytes())
            .unwrap();
        assert_eq!(
            entries
                .iter()
                .filter(|(k, _)| k.ends_with(b"/no-dispatch"))
                .count(),
            1
        );
        drop(store);
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
        let (options, registry) = unsafe_invalid_prepared_setup(calls.clone(), fail);
        let scheduler = Scheduler::open(&path, options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        assert!(
            scheduler
                .conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { content, .. } if content.contains(expected)))
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn unsafe_prepare_interruption_worker() {
    let Some(dir) = std::env::var_os("PI_UNSAFE_PREP_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let (options, registry) =
        unsafe_invalid_prepared_setup(Arc::new(std::sync::atomic::AtomicUsize::new(0)), true);
    let mut scheduler = Scheduler::open(dir.join("db"), options).unwrap();
    let _driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    std::fs::write(dir.join("conversation"), id.to_string()).unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    std::future::pending::<()>().await;
}
#[cfg(unix)]
#[tokio::test]
async fn unsafe_prepare_kill_with_existing_intent_remains_unknown() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "unsafe_prepare_interruption_worker"])
            .env("PI_UNSAFE_PREP_DIR", dir.path())
            .env("PI_UNSAFE_PREP_CUT", dir.path().join("entered"))
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while !dir.path().join("entered").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id: uuid::Uuid = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    assert_eq!(tasks.len(), 1);
    let task_id = tasks[0].task.id();
    assert!(
        store
            .list(format!("durable/unsafe-park-async/{task_id}/").as_bytes())
            .unwrap()
            .iter()
            .any(|(k, _)| k.ends_with(b"/intent"))
    );
    drop(store);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (options, registry) = unsafe_invalid_prepared_setup(calls.clone(), true);
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let store = durable_store::Store::open(&path).unwrap();
            let task = pi_rs_durable::task_store::TaskStore::new(&store)
                .load(task_id)
                .unwrap()
                .unwrap()
                .task;
            if task.is_terminal() {
                assert!(matches!(task.state(), TaskState::Failed(_)));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(15), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    assert!(
        scheduler
            .blocked(id)
            .unwrap()
            .is_some_and(|(_, reason)| reason.contains("reconciliation"))
    );
    let c = scheduler.conversation(id).unwrap();
    assert!(!c.messages.iter().any(|m| matches!(m, Message::Tool { .. })));
    let store = durable_store::Store::open(&path).unwrap();
    assert!(
        !store
            .list(format!("durable/unsafe-park-async/{task_id}/").as_bytes())
            .unwrap()
            .iter()
            .any(|(k, _)| k.ends_with(b"/no-dispatch"))
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    let _ = driver.shutdown_with_pending();
    let _ = scheduler.shutdown().await;
}

struct UnsafeBadChild(Arc<std::sync::atomic::AtomicUsize>);
#[async_trait]
impl Tool for UnsafeBadChild {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "bad".into(),
            description: "".into(),
            parameters: json!({"type":"object","required":["required"]}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[async_trait]
impl DurableAsyncTool for UnsafeBadChild {
    async fn execute_durable(
        &self,
        _: Value,
        _: ToolContext,
        _: DurableToolResume,
        _: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        unreachable!()
    }
}
struct ParentOfInvalid;
#[async_trait]
impl Tool for ParentOfInvalid {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[async_trait]
impl DurableAsyncTool for ParentOfInvalid {
    async fn execute_durable(
        &self,
        _: Value,
        _: ToolContext,
        resume: DurableToolResume,
        host: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        if let Some(checkpoint) = resume.checkpoint {
            let child: AsyncTaskCall =
                serde_json::from_value(checkpoint).map_err(|e| e.to_string())?;
            if !matches!(
                host.child_result(&child).await?,
                Some(AsyncTaskResult::Outcome(Outcome::Failed(_)))
            ) {
                return Err("expected known child rejection".into());
            }
            return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                "known-child-rejection".into(),
            )));
        }
        let child = host.start_child("bad", "bad", json!({})).await?;
        Ok(DurableToolStep::Park {
            checkpoint: serde_json::to_value(&child).unwrap(),
            wait: DurableWait::All(vec![child]),
        })
    }
}
#[tokio::test]
async fn unsafe_invalid_child_is_known_failure_to_parked_parent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut registry = Registry::default();
    let child = register_conversation_unsafe_durable_tool(
        &mut registry,
        Arc::new(UnsafeBadChild(calls.clone())),
        "bad-child",
        1,
        vec![],
        UnsafeDurableAuthorization::interruption_requires_reconciliation(),
    )
    .unwrap();
    let root = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(ParentOfInvalid),
        "parent-invalid",
        1,
        vec![child.clone()],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let options = Options {
        model: Arc::new(ModelStub {
            arguments: "{}".into(),
        }),
        tools: vec![root.register(), child.register()],
        restart_limit: 4,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), async { loop { if scheduler.conversation(id).unwrap().messages.iter().any(|m| matches!(m, Message::Tool { content, .. } if content == "known-child-rejection")) { break; } tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
}

struct BlockingUnsafePrepare {
    entered: Arc<std::sync::atomic::AtomicBool>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}
#[async_trait]
impl Tool for BlockingUnsafePrepare {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "root".into(),
            description: "".into(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn prepare_arguments(&self, _: Value) -> pi_rs_core::ExtensionResult<Value> {
        self.entered
            .store(true, std::sync::atomic::Ordering::SeqCst);
        std::future::pending::<pi_rs_core::ExtensionResult<Value>>().await
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!()
    }
}
#[async_trait]
impl DurableAsyncTool for BlockingUnsafePrepare {
    async fn execute_durable(
        &self,
        _: Value,
        _: ToolContext,
        _: DurableToolResume,
        _: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        unreachable!()
    }
}
#[tokio::test]
async fn abort_during_unsafe_preparation_does_not_publish_no_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut registry = Registry::default();
    let adapter = register_conversation_unsafe_durable_tool(
        &mut registry,
        Arc::new(BlockingUnsafePrepare {
            entered: entered.clone(),
            calls: calls.clone(),
        }),
        "blocking-prepare",
        1,
        vec![],
        UnsafeDurableAuthorization::interruption_requires_reconciliation(),
    )
    .unwrap();
    let options = Options {
        model: Arc::new(ModelStub {
            arguments: "{}".into(),
        }),
        tools: vec![adapter.register()],
        restart_limit: 4,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(id, None, "work".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !entered.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), scheduler.abort_and_wait(id))
        .await
        .unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store)
        .list()
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert!(
        !store
            .list(format!("durable/unsafe-park-async/{}/", tasks[0].task.id()).as_bytes())
            .unwrap()
            .iter()
            .any(|(key, _)| key.ends_with(b"/no-dispatch"))
    );
    assert!(
        !scheduler
            .conversation(id)
            .unwrap()
            .messages
            .iter()
            .any(|m| matches!(m, Message::Tool { .. }))
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    let _ = driver.shutdown_with_pending();
    let _ = scheduler.shutdown().await;
}

#[tokio::test]
async fn conversation_park_cancel_claim_does_not_dispatch_callback() {
    exercise_conversation_park_claim(false).await;
}

#[tokio::test]
async fn conversation_park_cancel_claim_rejects_changed_conversation_attempt() {
    exercise_conversation_park_claim(true).await;
}

async fn exercise_conversation_park_claim(replace_attempt: bool) {
    use pi_rs_durable::async_task_tool::{
        DurableParkCancel, register_conversation_unsafe_durable_tool_with_park_cancel,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    struct Cancel(Arc<AtomicUsize>);
    #[async_trait]
    impl DurableParkCancel for Cancel {
        async fn cancel(&self, _: Value, _: Value, _: ToolContext) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let gate = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::default();
    let leaf = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(AsyncTool {
            name: "leaf",
            child: None,
            gate: Some(gate),
            early: false,
        }),
        "leaf",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let root_tool = Arc::new(AsyncTool {
        name: "root",
        child: Some("leaf"),
        gate: None,
        early: false,
    });
    let identity_tool: Arc<dyn Tool> = root_tool.clone();
    let _identity_handle =
        pi_rs_durable::nested_identity::register(&identity_tool, Some("backend-v1".into()))
            .unwrap();
    let root = register_conversation_unsafe_durable_tool_with_park_cancel(
        &mut registry,
        root_tool,
        "root",
        1,
        vec![leaf.clone()],
        "cancel-v1",
        Arc::new(Cancel(calls.clone())),
        UnsafeDurableAuthorization::interruption_requires_reconciliation(),
    )
    .unwrap();
    let options = Options {
        model: Arc::new(ModelStub {
            arguments: "{}".into(),
        }),
        tools: vec![root.register(), leaf.register()],
        restart_limit: 4,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    };
    let mut scheduler = Scheduler::open(&path, options).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let conversation = scheduler
        .create_conversation(Config {
            model: "test".into(),
            system_prompt: "".into(),
            max_output_tokens: 100,
        })
        .unwrap();
    scheduler.submit(conversation, None, "work".into()).unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let tasks = pi_rs_durable::task_store::TaskStore::new(&store);
    let root_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(record) = tasks.list().unwrap().into_iter().find(|r| {
                r.task.owner() == &pi_rs_durable::task::TaskOwner::Conversation(conversation)
                    && matches!(r.task.state(), TaskState::Waiting(_))
            }) {
                break record.task.id();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if replace_attempt {
        let conversation_key = format!("runtime/conversation/{conversation}").into_bytes();
        let entry = store.get(&conversation_key).unwrap().unwrap();
        let mut record: Value = serde_json::from_slice(&entry.value).unwrap();
        record["tool_attempt"]["attempt_id"] = json!(uuid::Uuid::new_v4());
        store
            .commit(
                &[durable_store::Check {
                    key: conversation_key.clone(),
                    expected: durable_store::Expected::Version(entry.version),
                }],
                &[durable_store::Mutation::Put {
                    key: conversation_key,
                    value: serde_json::to_vec(&record).unwrap(),
                }],
            )
            .unwrap();
    }
    let abort = scheduler.abort_task(root_id);
    if let Err(error) = abort {
        assert!(
            replace_attempt && tasks.load(root_id).unwrap().unwrap().task.is_terminal(),
            "abort failed before the changed-identity task became terminal: {error}"
        );
    }
    let key = format!("durable/replay-safe-async/{root_id}/conversation-park-cancel-claim");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if store.get(key.as_bytes()).unwrap().is_some()
                || (replace_attempt && tasks.load(root_id).unwrap().unwrap().task.is_terminal())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        store.get(key.as_bytes()).unwrap().is_none(),
        replace_attempt
    );
    if replace_attempt {
        let state = tasks.load(root_id).unwrap().unwrap().task.state().clone();
        assert!(
            matches!(state, TaskState::Failed(_) | TaskState::Cancelled),
            "changed identity must not succeed: {state:?}"
        );
    }
    if !replace_attempt {
        let entry = store.get(key.as_bytes()).unwrap().unwrap();
        let claim: Value = serde_json::from_slice(&entry.value).unwrap();
        assert_eq!(claim["task"], json!(root_id));
        assert_eq!(claim["definition_version"], 1);
        assert_eq!(claim["version"], 2);
        assert_eq!(claim["policy"], "at_most_once");
        assert!(
            claim["claim_id"]
                .as_str()
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
                .is_some_and(|id| !id.is_nil())
        );
        assert!(claim["attempt"].as_str().is_some());
        assert!(claim["lease"].as_str().is_some());
        let final_state = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let state = tasks.load(root_id).unwrap().unwrap().task.state().clone();
                if matches!(state, TaskState::Failed(_)) {
                    break state;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            matches!(final_state, TaskState::Failed(reason) if reason.contains("reconciliation required"))
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let _ = driver.shutdown_with_pending().unwrap();
    if !replace_attempt {
        // A claim alone is evidence of an unresolved cleanup, never a callback
        // receipt. Reopening must not turn it into a completed callback.
        let reopened = durable_store::Store::open(&path).unwrap();
        assert!(reopened.get(key.as_bytes()).unwrap().is_some());
        let receipt_key = format!("durable/replay-safe-async/{root_id}/abort-after");
        assert!(reopened.get(receipt_key.as_bytes()).unwrap().is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
