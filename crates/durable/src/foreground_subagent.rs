//! Parent-bound foreground delegation backed by a durable tool task.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use pi_rs_core::ToolSpec;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    extension::Extension,
    runtime::{Config, Error, Harness, SubmissionNotify},
    task::{Checkpoint, Task, TaskOwner, TaskState, WaitFor},
    task_scheduler::{Handler, Step},
    task_store::TaskStore,
    task_tool::TaskTool,
};

pub(crate) const PREFIX: &str = "pi-rs.foreground-subagent/";
pub(crate) const KIND: &str = "pi-rs.foreground-subagent";
const SIGNAL: &str = "answered";
const CHILD_KEY: &str = "child";

/// Name of the foreground extension selected on its bound parent.
pub fn extension_name(parent: Uuid) -> String {
    format!("{PREFIX}{parent}")
}

pub(crate) fn waiting_child(
    harness: &Harness,
    parent: Uuid,
    task: Uuid,
) -> Result<Option<Uuid>, Error> {
    let store = harness.subagent_store()?;
    let Some(stored) = TaskStore::new(store)
        .load(task)
        .map_err(crate::task_scheduler::Error::from)?
    else {
        return Ok(None);
    };
    let owner = TaskOwner::Conversation(parent);
    if stored.task.owner() != &owner
        || stored.task.kind() != Some(KIND)
        || !stored.task.is_task_tool()
        || stored.task.abort_requested()
        || !matches!(
            stored.task.state(),
            TaskState::Waiting(WaitFor::TypedSignal(_))
        )
    {
        return Ok(None);
    }
    crate::owned_subagent::reserved_foreground_child(
        store,
        &owner,
        CHILD_KEY,
        &SubmissionNotify {
            task_id: task,
            key: SIGNAL.into(),
        },
    )
    .map(Some)
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct Binding {
    pub(crate) parent: Uuid,
    pub(crate) config: Config,
    pub(crate) allowed_tools: Option<Vec<String>>,
}

pub(crate) fn handler(
    harness: Harness,
    bindings: HashMap<Uuid, Binding>,
    active_parent: Option<Uuid>,
    schedule: tokio::sync::mpsc::UnboundedSender<Uuid>,
) -> Arc<dyn Handler> {
    Arc::new(Foreground {
        harness: Mutex::new(harness),
        bindings,
        active_parent,
        schedule,
    })
}

pub(crate) fn extension(binding: &Binding, handler: Arc<dyn Handler>) -> Extension {
    let adapter = Arc::new(
        TaskTool::new(
            ToolSpec {
                name: "subagent".into(),
                description: "Delegate a task to a foreground subagent and wait for its answer."
                    .into(),
                parameters: json!({"type":"object", "properties":{
                "task":{"type":"string","minLength":1,"maxLength":65536}
            },"required":["task"],"additionalProperties":false}),
            },
            KIND,
            true,
            1,
            handler,
        )
        .with_direct_binding(json!(binding)),
    );
    Extension {
        name: extension_name(binding.parent),
        tools: vec![adapter.register().tool],
        ..Extension::default()
    }
}

struct Foreground {
    harness: Mutex<Harness>,
    bindings: HashMap<Uuid, Binding>,
    active_parent: Option<Uuid>,
    schedule: tokio::sync::mpsc::UnboundedSender<Uuid>,
}

impl Handler for Foreground {
    fn run(&self, task: &Task) -> Result<Step, String> {
        let TaskOwner::Conversation(parent) = task.owner() else {
            return Err("foreground subagent task has a different owner".into());
        };
        let binding = self
            .bindings
            .get(parent)
            .ok_or("foreground subagent owner is not registered")?;
        let content = task
            .input()
            .get("task")
            .and_then(Value::as_str)
            .ok_or("invalid foreground subagent task")?;
        if content.trim().is_empty() {
            return Ok(Step::Succeed(json!({
                "foreground_error": "Subagent task must contain non-whitespace text"
            })));
        }
        let mut harness = self
            .harness
            .lock()
            .map_err(|_| "foreground harness lock poisoned")?;
        let admission = match harness.submit_task_owned_subagent_notified(
            task.id(),
            task.owner().clone(),
            CHILD_KEY,
            binding.config.clone(),
            content.into(),
            binding.allowed_tools.clone(),
            SIGNAL.into(),
        ) {
            Ok(admission) => admission,
            Err(crate::runtime::Error::TaskPublicationBusy) => {
                return Ok(Step::Wait {
                    checkpoint: Checkpoint {
                        phase: "retry-admission".into(),
                        data: Value::Null,
                    },
                    condition: WaitFor::DeadlineMillis(
                        crate::runtime::wall_time_millis().saturating_add(10),
                    ),
                    children: vec![],
                });
            }
            Err(e) => return Err(format!("foreground admission: {e}")),
        };
        let token = crate::runtime::submission_settled_signal();
        let receipt = TaskStore::new(harness.subagent_store().map_err(|e| e.to_string())?)
            .read_typed_signal(task.id(), &token, SIGNAL)
            .map_err(|e| e.to_string())?;
        if let Some(receipt) = receipt {
            let submission = admission
                .submission
                .as_ref()
                .ok_or("missing initial submission")?;
            if receipt["id"] != json!(submission.id)
                || receipt["conversationId"] != json!(admission.child)
            {
                return Err("foreground settlement identity mismatch".into());
            }
            if receipt["status"] == "done" {
                return Ok(Step::Succeed(Value::String(
                    receipt["answer"].as_str().ok_or("missing answer")?.into(),
                )));
            }
            return Ok(Step::Succeed(
                json!({"foreground_error": format!("Subagent ended: {}", receipt["status"].as_str().unwrap_or("unknown"))}),
            ));
        }
        if self.active_parent.is_none_or(|active| active == *parent) {
            self.schedule
                .send(admission.child)
                .map_err(|_| "foreground scheduler stopped")?;
        }
        Ok(Step::Wait {
            checkpoint: Checkpoint {
                phase: "waiting".into(),
                data: Value::Null,
            },
            condition: WaitFor::TypedSignal(token.key(SIGNAL).map_err(|e| e.to_string())?),
            children: vec![],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        recovery::UncertainPolicy,
        runtime::{Options, RuntimeOwner, Status},
        task_scheduler::Registry,
        task_store::Signal,
    };
    use async_trait::async_trait;
    use futures_util::{StreamExt, stream};
    use pi_rs_core::{Error, Message, Model, ModelEvent, ModelRequest, ModelStream, ToolCall};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct ModelStub {
        parent_dispatches: Arc<AtomicUsize>,
        child_dispatches: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Model for ModelStub {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
            let child = request
                .messages
                .iter()
                .any(|m| matches!(m, Message::User { content } if content == "child job"));
            let result = request.messages.iter().find_map(|m| match m {
                Message::Tool { content, .. } => Some(content.clone()),
                _ => None,
            });
            let (text, calls) = if let Some(result) = result {
                if child {
                    ("child answer".to_string(), vec![])
                } else {
                    (format!("parent saw: {result}"), vec![])
                }
            } else if child {
                self.child_dispatches.fetch_add(1, Ordering::SeqCst);
                (
                    String::new(),
                    vec![ToolCall {
                        id: "ask".into(),
                        name: "ask_person".into(),
                        arguments: "{}".into(),
                    }],
                )
            } else {
                self.parent_dispatches.fetch_add(1, Ordering::SeqCst);
                (
                    String::new(),
                    vec![ToolCall {
                        id: "delegate".into(),
                        name: "subagent".into(),
                        arguments: "{\"task\":\"child job\"}".into(),
                    }],
                )
            };
            Ok(stream::iter(vec![
                Ok(ModelEvent::Text(text)),
                Ok(ModelEvent::Complete { calls, usage: None }),
            ])
            .boxed())
        }
    }
    struct Ask {
        id: Arc<Mutex<Option<Uuid>>>,
        starts: Arc<AtomicUsize>,
    }
    impl Handler for Ask {
        fn run(&self, task: &Task) -> Result<Step, String> {
            if task.checkpoint().phase == "initial" {
                self.starts.fetch_add(1, Ordering::SeqCst);
                *self.id.lock().unwrap() = Some(task.id());
                Ok(Step::Wait {
                    checkpoint: Checkpoint {
                        phase: "waiting".into(),
                        data: Value::Null,
                    },
                    condition: WaitFor::Signal("go".into()),
                    children: vec![],
                })
            } else {
                Ok(Step::Succeed(json!("yes")))
            }
        }
    }
    fn config() -> Config {
        Config {
            model: "fake".into(),
            system_prompt: String::new(),
            max_output_tokens: 100,
        }
    }
    async fn until(mut predicate: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while !predicate() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn busy_publication_parks_before_retrying_owned_child_admission() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            model: Arc::new(ModelStub {
                parent_dispatches: Arc::new(AtomicUsize::new(0)),
                child_dispatches: Arc::new(AtomicUsize::new(0)),
            }),
            tools: vec![],
            restart_limit: 3,
            max_turns: 3,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut harness = Harness::open_paused(dir.path().join("db"), opts).unwrap();
        let parent = harness.create_conversation(config()).unwrap();
        let mut task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(parent),
            Checkpoint {
                phase: "start".into(),
                data: Value::Null,
            },
            3,
        )
        .unwrap();
        task = task
            .registered_versioned(KIND.into(), true, 1, json!({"task":"work"}))
            .unwrap();
        TaskStore::new(harness.subagent_store().unwrap())
            .save(&[crate::task_store::Save::Create(&task)])
            .unwrap();
        let scheduler = harness.attach_tasks(Registry::default()).unwrap();
        let publication = scheduler.failure_publication();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let handler = handler(
            harness.worker(),
            HashMap::from([(
                parent,
                Binding {
                    parent,
                    config: config(),
                    allowed_tools: Some(vec![]),
                },
            )]),
            Some(parent),
            sender,
        );
        publication.test_set_published(task.id(), true);
        assert!(matches!(
            handler.run(&task).unwrap(),
            Step::Wait {
                condition: WaitFor::DeadlineMillis(_),
                ..
            }
        ));
        assert!(receiver.try_recv().is_err());
        assert!(harness.owner.task_gate().try_lock().is_ok());
        publication.test_set_published(task.id(), false);
        assert!(matches!(
            handler.run(&task).unwrap(),
            Step::Wait {
                condition: WaitFor::TypedSignal(_),
                ..
            }
        ));
        let child = receiver.try_recv().unwrap();
        assert_eq!(harness.conversation(child).unwrap().submissions.len(), 1);
    }

    #[tokio::test]
    async fn paused_foreground_dispatch_skips_other_owner_until_selected() {
        use crate::task_store::Save;
        let dir = tempfile::tempdir().unwrap();
        let opts = || Options {
            model: Arc::new(ModelStub {
                parent_dispatches: Arc::new(AtomicUsize::new(0)),
                child_dispatches: Arc::new(AtomicUsize::new(0)),
            }),
            tools: vec![],
            restart_limit: 3,
            max_turns: 3,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut harness = Harness::open_paused(dir.path().join("db"), opts()).unwrap();
        let parent_a = harness.create_conversation(config()).unwrap();
        let parent_b = harness.create_conversation(config()).unwrap();
        // B sorts before A in the task store, so an unscoped driver would
        // attempt B before the positive-control A.
        let task = |parent, sequence| {
            Task::new(
                Uuid::from_u128(sequence),
                TaskOwner::Conversation(parent),
                Checkpoint {
                    phase: "start".into(),
                    data: Value::Null,
                },
                3,
            )
            .unwrap()
            .registered_versioned(KIND.into(), true, 1, json!({"task":"work"}))
            .unwrap()
        };
        let task_a = task(parent_a, 2);
        let task_b = task(parent_b, 1);
        let mut abort_b = task(parent_b, 3);
        abort_b.request_abort().unwrap();
        let other = Task::new(
            Uuid::from_u128(4),
            TaskOwner::Conversation(parent_b),
            Checkpoint {
                phase: "initial".into(),
                data: Value::Null,
            },
            3,
        )
        .unwrap()
        .registered("other.kind".into(), true);
        let store = TaskStore::new(harness.subagent_store().unwrap());
        store
            .save(&[
                Save::Create(&task_a),
                Save::Create(&task_b),
                Save::Create(&abort_b),
                Save::Create(&other),
            ])
            .unwrap();
        let before_b = store.load(task_b.id()).unwrap().unwrap();
        let bindings = HashMap::from([parent_a, parent_b].map(|parent| {
            (
                parent,
                Binding {
                    parent,
                    config: config(),
                    allowed_tools: Some(vec![]),
                },
            )
        }));
        let (send_a, mut receive_a) = tokio::sync::mpsc::unbounded_channel();
        let mut registry = Registry::default();
        assert!(registry.register_shared(
            KIND,
            true,
            handler(harness.worker(), bindings.clone(), Some(parent_a), send_a)
        ));
        assert!(registry.set_abort(KIND, |_: &Task| Ok(Step::Succeed(Value::Null))));
        assert!(
            registry.register("other.kind", true, |_: &Task| Ok(Step::Succeed(
                Value::Null
            )))
        );
        let mut scheduler = harness.attach_tasks(registry).unwrap();
        scheduler.restrict_foreground_dispatch(parent_a).unwrap();
        let driver = crate::task_driver::Driver::start(scheduler);
        let child_a = tokio::time::timeout(std::time::Duration::from_secs(5), receive_a.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(harness.conversation(child_a).unwrap().submissions.len(), 1);
        until(|| {
            matches!(
                driver.get(task_a.id()).unwrap().unwrap().state(),
                crate::task::TaskState::Waiting(_)
            )
        })
        .await;
        until(|| {
            driver.get(other.id()).unwrap().unwrap().is_terminal()
                && driver.get(abort_b.id()).unwrap().unwrap().is_terminal()
        })
        .await;
        assert_eq!(
            driver.get(abort_b.id()).unwrap().unwrap().state(),
            &crate::task::TaskState::Cancelled
        );
        assert!(
            !driver
                .wake_snapshot(crate::runtime::wall_time_millis())
                .unwrap()
                .active
        );
        driver.shutdown().unwrap();
        let after_b = store.load(task_b.id()).unwrap().unwrap();
        assert_eq!(after_b.version, before_b.version);
        assert_eq!(after_b.task, before_b.task);
        assert_eq!(
            harness
                .subagent_store()
                .unwrap()
                .list(b"runtime/conversation/")
                .unwrap()
                .len(),
            3
        );

        drop(store);
        drop(harness);
        let harness = Harness::open_paused(dir.path().join("db"), opts()).unwrap();
        let (send_b, mut receive_b) = tokio::sync::mpsc::unbounded_channel();
        let mut registry = Registry::default();
        assert!(registry.register_shared(
            KIND,
            true,
            handler(harness.worker(), bindings, Some(parent_b), send_b)
        ));
        let mut scheduler = harness.attach_tasks(registry).unwrap();
        scheduler.restrict_foreground_dispatch(parent_b).unwrap();
        let driver = crate::task_driver::Driver::start(scheduler);
        let child_b = tokio::time::timeout(std::time::Duration::from_secs(5), receive_b.recv())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(child_b, child_a);
        assert_eq!(harness.conversation(child_b).unwrap().submissions.len(), 1);
        until(|| {
            matches!(
                driver.get(task_b.id()).unwrap().unwrap().state(),
                crate::task::TaskState::Waiting(_)
            )
        })
        .await;
        driver.shutdown().unwrap();
    }

    #[tokio::test]
    async fn invalid_child_config_is_rejected_before_runtime_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let dispatches = Arc::new(AtomicUsize::new(0));
        let options = || Options {
            model: Arc::new(ModelStub {
                parent_dispatches: dispatches.clone(),
                child_dispatches: dispatches.clone(),
            }),
            tools: vec![],
            restart_limit: 5,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let mut initial = Harness::open_paused(&path, options()).unwrap();
        let parent = initial.create_conversation(config()).unwrap();
        drop(initial);
        for invalid in [
            Config {
                model: String::new(),
                ..config()
            },
            Config {
                max_output_tokens: 0,
                ..config()
            },
        ] {
            assert!(matches!(
                crate::runtime::Scheduler::open_with_foreground_subagent(
                    &path,
                    options(),
                    crate::extension::Registry::default(),
                    Registry::default(),
                    parent,
                    invalid.clone(),
                    Some(vec![]),
                ),
                Err(crate::runtime::Error::Invalid(_))
            ));
            assert!(matches!(
                RuntimeOwner::open_with_foreground_subagent(
                    &path,
                    options(),
                    crate::extension::Registry::default(),
                    Registry::default(),
                    parent,
                    invalid,
                    Some(vec![]),
                ),
                Err(crate::runtime::Error::Invalid(_))
            ));
        }
        let initial = Harness::open_paused(&path, options()).unwrap();
        assert!(initial.conversation(parent).unwrap().submissions.is_empty());
        assert!(
            TaskStore::new(initial.subagent_store().unwrap())
                .list()
                .unwrap()
                .is_empty()
        );
        assert_eq!(dispatches.load(Ordering::SeqCst), 0);
        drop(initial);
        let owner = RuntimeOwner::open_with_foreground_subagent(
            &path,
            options(),
            crate::extension::Registry::default(),
            Registry::default(),
            parent,
            config(),
            Some(vec![]),
        )
        .unwrap();
        owner.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn foreground_arguments_report_whitespace_and_accept_multibyte_boundaries() {
        struct ArgumentModel {
            input: String,
            children: Arc<Mutex<Vec<String>>>,
        }
        #[async_trait]
        impl Model for ArgumentModel {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
                let root = request.messages.iter().any(
                    |message| matches!(message, Message::User { content } if content == "root"),
                );
                let (text, calls) = if root
                    && !request
                        .messages
                        .iter()
                        .any(|message| matches!(message, Message::Tool { .. }))
                {
                    (
                        "",
                        vec![ToolCall {
                            id: "delegate".into(),
                            name: "subagent".into(),
                            arguments: json!({"task": self.input}).to_string(),
                        }],
                    )
                } else if root {
                    ("parent done", vec![])
                } else {
                    let input = request
                        .messages
                        .iter()
                        .find_map(|message| match message {
                            Message::User { content } => Some(content.clone()),
                            _ => None,
                        })
                        .unwrap();
                    self.children.lock().unwrap().push(input);
                    ("child done", vec![])
                };
                Ok(stream::iter(vec![
                    Ok(ModelEvent::Text(text.into())),
                    Ok(ModelEvent::Complete { calls, usage: None }),
                ])
                .boxed())
            }
        }

        let boundary = "あ".repeat(21_845) + "a";
        assert_eq!(boundary.len(), 65_536);
        for (input, is_error) in [
            ("  \t　".to_string(), true),
            (boundary.clone(), false),
            (boundary + "b", false),
            ("あ".repeat(65_536), false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let children = Arc::new(Mutex::new(Vec::new()));
            let options = || Options {
                model: Arc::new(ArgumentModel {
                    input: input.clone(),
                    children: children.clone(),
                }),
                tools: vec![],
                restart_limit: 5,
                max_turns: 4,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            };
            let mut initial = Harness::open_paused(&path, options()).unwrap();
            let parent = initial.create_conversation(config()).unwrap();
            drop(initial);
            let mut owner = RuntimeOwner::open_with_foreground_subagent(
                &path,
                options(),
                crate::extension::Registry::default(),
                Registry::default(),
                parent,
                config(),
                Some(vec![]),
            )
            .unwrap();
            owner
                .scheduler_mut()
                .select_extensions(parent, vec![extension_name(parent)])
                .unwrap();
            owner
                .scheduler_mut()
                .submit(parent, None, "root".into())
                .unwrap();
            until(|| {
                matches!(
                    owner.scheduler().conversation(parent).unwrap().submissions[0].status,
                    Status::Done { .. }
                )
            })
            .await;
            let state = owner.scheduler().conversation(parent).unwrap();
            let result = state
                .tool_results
                .iter()
                .find(|result| result.tool == "subagent")
                .unwrap();
            assert_eq!(result.is_error, is_error);
            if is_error {
                assert!(children.lock().unwrap().is_empty());
                assert!(state.messages.iter().any(|message| matches!(message, Message::Tool { content, .. } if content.contains("non-whitespace"))));
            } else {
                assert_eq!(&*children.lock().unwrap(), &[input]);
            }
            owner.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn foreground_extension_parks_reopens_and_returns_child_answer_without_redispatch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let parent_dispatches = Arc::new(AtomicUsize::new(0));
        let child_dispatches = Arc::new(AtomicUsize::new(0));
        let starts = Arc::new(AtomicUsize::new(0));
        let ask_id = Arc::new(Mutex::new(None));
        let handler: Arc<dyn Handler> = Arc::new(Ask {
            id: ask_id.clone(),
            starts: starts.clone(),
        });
        let adapter = Arc::new(TaskTool::new(
            ToolSpec {
                name: "ask_person".into(),
                description: "ask".into(),
                parameters: json!({"type":"object"}),
            },
            "test.ask",
            true,
            1,
            handler.clone(),
        ));
        let options = || Options {
            model: Arc::new(ModelStub {
                parent_dispatches: parent_dispatches.clone(),
                child_dispatches: child_dispatches.clone(),
            }),
            tools: vec![adapter.register()],
            restart_limit: 5,
            max_turns: 4,
            uncertain_policy: UncertainPolicy::RequireReconciliation,
        };
        let tasks = || {
            let mut registry = Registry::default();
            assert!(registry.register_shared("test.ask", true, handler.clone()));
            registry
        };
        let mut initial = Harness::open_paused(&path, options()).unwrap();
        let parent = initial.create_conversation(config()).unwrap();
        drop(initial);
        let mut owner = RuntimeOwner::open_with_foreground_subagent(
            &path,
            options(),
            crate::extension::Registry::default(),
            tasks(),
            parent,
            config(),
            Some(vec!["ask_person".into()]),
        )
        .unwrap();
        owner
            .scheduler_mut()
            .select_extensions(parent, vec![extension_name(parent)])
            .unwrap();
        let other = owner.scheduler_mut().create_conversation(config()).unwrap();
        assert!(
            owner
                .scheduler_mut()
                .select_extensions(other, vec![extension_name(parent)])
                .is_err()
        );
        owner
            .scheduler_mut()
            .submit(parent, None, "root".into())
            .unwrap();
        until(|| ask_id.lock().unwrap().is_some()).await;
        let ask = ask_id.lock().unwrap().unwrap();
        until(|| {
            matches!(
                owner.tasks().get(ask).unwrap().unwrap().state(),
                crate::task::TaskState::Waiting(_)
            )
        })
        .await;
        let parent_state = owner.scheduler().conversation(parent).unwrap();
        let caller = parent_state.tool_attempt().unwrap().operation_id;
        let caller_task = owner.tasks().get(caller).unwrap().unwrap();
        assert_eq!(caller_task.owner(), &TaskOwner::Conversation(parent));
        assert!(matches!(
            caller_task.state(),
            crate::task::TaskState::Waiting(_)
        ));
        let child = match owner.tasks().get(ask).unwrap().unwrap().owner() {
            TaskOwner::Conversation(child) => *child,
            _ => panic!("ask task must belong to the child conversation"),
        };
        assert_ne!(child, parent);
        let child_state = owner.scheduler().conversation(child).unwrap();
        assert!(child_state.extensions.is_empty());
        assert_eq!(
            child_state
                .submission_notification(child_state.submissions[0].id)
                .unwrap()
                .task_id,
            caller
        );
        owner.shutdown().await.unwrap();
        for invalid in [
            Config {
                model: String::new(),
                ..config()
            },
            Config {
                max_output_tokens: 0,
                ..config()
            },
        ] {
            assert!(matches!(
                RuntimeOwner::open_with_foreground_subagent(
                    &path,
                    options(),
                    crate::extension::Registry::default(),
                    tasks(),
                    parent,
                    invalid,
                    Some(vec!["ask_person".into()]),
                ),
                Err(crate::runtime::Error::Invalid(_))
            ));
        }
        assert_eq!(parent_dispatches.load(Ordering::SeqCst), 1);
        assert_eq!(child_dispatches.load(Ordering::SeqCst), 1);
        assert!(
            RuntimeOwner::open_with_foreground_subagent(
                &path,
                options(),
                crate::extension::Registry::default(),
                tasks(),
                parent,
                config(),
                Some(vec![])
            )
            .is_err()
        );
        let owner = RuntimeOwner::open_with_foreground_subagent(
            &path,
            options(),
            crate::extension::Registry::default(),
            tasks(),
            parent,
            config(),
            Some(vec!["ask_person".into()]),
        )
        .unwrap();
        owner
            .tasks()
            .signal(&Signal::new(Uuid::new_v4(), ask, "go".into(), json!(null)))
            .unwrap();
        until(|| {
            matches!(
                owner.scheduler().conversation(parent).unwrap().submissions[0].status,
                Status::Done { .. }
            )
        })
        .await;
        let conversation = owner.scheduler().conversation(parent).unwrap();
        assert!(
            matches!(&conversation.submissions[0].status, Status::Done { answer } if answer == "parent saw: child answer")
        );
        assert_eq!(parent_dispatches.load(Ordering::SeqCst), 1);
        assert_eq!(child_dispatches.load(Ordering::SeqCst), 1);
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        owner.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn child_abort_returns_known_tool_failure() {
        for abort_parent in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let ask_id = Arc::new(Mutex::new(None));
            let handler: Arc<dyn Handler> = Arc::new(Ask {
                id: ask_id.clone(),
                starts: Arc::new(AtomicUsize::new(0)),
            });
            let adapter = Arc::new(TaskTool::new(
                ToolSpec {
                    name: "ask_person".into(),
                    description: "ask".into(),
                    parameters: json!({"type":"object"}),
                },
                "test.ask",
                true,
                1,
                handler.clone(),
            ));
            let options = || Options {
                model: Arc::new(ModelStub {
                    parent_dispatches: Arc::new(AtomicUsize::new(0)),
                    child_dispatches: Arc::new(AtomicUsize::new(0)),
                }),
                tools: vec![adapter.register()],
                restart_limit: 5,
                max_turns: 4,
                uncertain_policy: UncertainPolicy::RequireReconciliation,
            };
            let mut tasks = Registry::default();
            assert!(tasks.register_shared("test.ask", true, handler));
            assert!(tasks.set_abort("test.ask", |_: &Task| Ok(Step::Succeed(Value::Null))));
            let mut h = Harness::open_paused(&path, options()).unwrap();
            let parent = h.create_conversation(config()).unwrap();
            drop(h);
            let mut owner = RuntimeOwner::open_with_foreground_subagent(
                &path,
                options(),
                crate::extension::Registry::default(),
                tasks,
                parent,
                config(),
                Some(vec!["ask_person".into()]),
            )
            .unwrap();
            owner
                .scheduler_mut()
                .select_extensions(parent, vec![extension_name(parent)])
                .unwrap();
            owner
                .scheduler_mut()
                .submit(parent, None, "root".into())
                .unwrap();
            until(|| ask_id.lock().unwrap().is_some()).await;
            let ask = ask_id.lock().unwrap().unwrap();
            until(|| {
                matches!(
                    owner.tasks().get(ask).unwrap().unwrap().state(),
                    crate::task::TaskState::Waiting(_)
                )
            })
            .await;
            let child = match owner.tasks().get(ask).unwrap().unwrap().owner() {
                TaskOwner::Conversation(child) => *child,
                _ => panic!("ask task must belong to child"),
            };
            if abort_parent {
                owner.scheduler_mut().abort_and_wait(parent).await.unwrap();
                let parent_state = owner.scheduler().conversation(parent).unwrap();
                let child_state = owner.scheduler().conversation(child).unwrap();
                assert!(matches!(
                    parent_state.submissions[0].status,
                    Status::Unanswered { .. }
                ));
                assert!(matches!(
                    child_state.submissions[0].status,
                    Status::Unanswered { .. }
                ));
                owner.shutdown().await.unwrap();
                continue;
            }
            owner.scheduler_mut().abort(child).unwrap();
            let finished = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if matches!(
                        owner.scheduler().conversation(parent).unwrap().submissions[0].status,
                        Status::Done { .. }
                    ) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            if finished.is_err() {
                let parent_state = owner.scheduler().conversation(parent).unwrap();
                let caller = parent_state
                    .tool_attempt()
                    .map(|attempt| attempt.operation_id);
                panic!(
                    "parent={parent_state:?} child={:?} caller={:?} ask={:?} reporter={:?}",
                    owner.scheduler().conversation(child),
                    caller.map(|id| owner.tasks().get(id)),
                    owner.tasks().get(ask),
                    owner.scheduler().reporter_error()
                );
            }
            let conversation = owner.scheduler().conversation(parent).unwrap();
            assert!(
                conversation
                    .tool_results
                    .iter()
                    .any(|result| result.tool == "subagent" && result.is_error)
            );
            assert!(
                matches!(&conversation.submissions[0].status, Status::Done { answer } if answer.contains("Subagent ended: unanswered"))
            );
            owner.shutdown().await.unwrap();
        }
    }
}
